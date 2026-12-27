"""Kraken Futures. PF_ linear perpetuals, one base unit per contract.

Guard prepares both legs before dispatch. A placement can prove its own
execution. Otherwise reconcile the same ID, retaining every proven fill.
"""

from __future__ import annotations

import time
import uuid
from collections import deque
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from typing import Any

from executor.adapters.credentials import TradingCredentials, credential_spec
from executor.adapters.dispatch import (
    checkpoint_dispatch,
    checkpoint_order,
    dispatch_details,
    execution_attempt_id,
    history_start_ms,
    note_interrupted_order,
    submit_request,
)
from executor.adapters.quant import (
    confirmed_fees,
    entry_validator,
    parse_nonnegative_quantity,
    parse_position_leverage,
    prepare_order,
    snap,
)
from executor.adapters.rest import (
    REQUEST_LIFETIME_SEC,
    KrakenRest,
    NotSentError,
    SendFn,
    TransportError,
)
from executor.adapters.verification import verify_kraken
from executor.budget import (
    KRAKEN_HISTORY_LIMIT,
    KRAKEN_HISTORY_PERIOD_SEC,
    Meter,
    VenueBudget,
)
from executor.cache import AsyncTTLCache
from executor.capacity import exact
from executor.command import command_deadline
from executor.execution import (
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_reject,
    preserve_execution_evidence,
)
from executor.instructions import LegMargin, PositionLeverage
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.retry import venue_iso_ms, venue_ms
from executor.settings import Settings

V3 = "/derivatives/api/v3"
HISTORY = "/api/history/v3"

# Kraken reports a refusal in sendStatus.status, error or updateReason.
# Classify a cancellation only when its final filled quantity is zero.
_REJECTS: dict[str, RejectClass] = {
    "invalidDomainConfiguration": RejectClass.PERMISSION,
    **dict.fromkeys(("insufficientAvailableFunds", "wouldCauseLiquidation", "INSUFFICIENT_MARGIN", "NOT_ENOUGH_MARGIN",
                     "WOULD_CAUSE_LIQUIDATION", "INSUFFICIENT_CLOSING_MARGIN"), RejectClass.INSUFFICIENT_FUNDS),
    **dict.fromkeys(("wouldNotReducePosition", "WOULD_NOT_REDUCE_POSITION"), RejectClass.NO_POSITION),
    **dict.fromkeys(("invalidPrice", "outsidePriceCollar", "wouldIncreasePriceDislocation",
                     "INVALID_PRICE", "PRICE_COLLAR", "PRICE_DISLOCATION"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys(("invalidSize", "INVALID_QUANTITY"), RejectClass.SIZE_INVALID),
    **dict.fromkeys(("maxPositionViolation", "fixedLeverageTooHigh",
                     "MAX_POSITION_EXCEEDED", "FIXED_LEVERAGE_TOO_HIGH"), RejectClass.POSITION_LIMIT),
    **dict.fromkeys(("marketSuspended", "marketInactive", "marketIsCancelOnly", "marketIsPostOnly", "contractNotFound",
                     "MARKET_SUSPENDED", "MARKET_NOT_FOUND", "MARKET_IS_POST_ONLY",
                     "MARKET_INACTIVE", "CONTRACT_EXPIRED"), RejectClass.VENUE_UNAVAILABLE),
    **dict.fromkeys(("wouldProcessAfterSpecifiedTime", "makerProtectionOrderLimitExceeded",
                     "invalidOrderType", "invalidSide", "selfFill", "tooManySmallOrders", "tooManyOrders",
                     "clientOrderIdTooBig", "clientOrderIdTooLong", "clientOrderIdInvalid",
                     "WOULD_EXECUTE_SELF", "WOULD_EXECUTE_SELF_REASON", "SMALL_ORDER_LIMIT_EXCEEDED", "ORDER_LIMIT_EXCEEDED",
                     "CLIENT_ORDER_ID_TOO_LONG"), RejectClass.OTHER),
}
_NO_MATCH = frozenset({"iocWouldNotExecute", "IOC_WOULD_NOT_EXECUTE", "IOC_WOULD_NOT_EXECUTE_REASON"})
_IOC_BLOCKERS = ("isExpired", "suspended", "postOnly")


def _ok(status: int, body: Any) -> bool:
    return status == 200 and isinstance(body, dict) and body.get("result") == "success"


def _error(status: int, body: Any) -> str:
    error = body.get("error") if isinstance(body, dict) else None
    return error if isinstance(error, str) and error.isidentifier() else f"HTTP {status}"


def _same(symbol: Any, leg: LegKey) -> bool:
    return isinstance(symbol, str) and symbol.upper() == leg.raw_symbol.upper()


def _positive(value: Any) -> float | None:
    parsed = parse_nonnegative_quantity(value)
    return parsed if parsed else None


def _order_total(order):
    """Kraken's quantity is the remaining amount, even in a final status."""
    remaining = parse_nonnegative_quantity(order.get("quantity"))
    filled = parse_nonnegative_quantity(order.get("filled"))
    if remaining is None or filled is None:
        return None
    return float(exact(remaining) + exact(filled))


def _record_volume(pending, volume):
    """Only unresolved orders can gain volume. Price and fees apply to an exact total."""
    if pending.unknown and exact(pending.filled_qty) < volume <= exact(pending.requested_qty):
        return replace(pending, filled_qty=float(volume), avg_price=None, filled_at_ms=None, fees=())
    return pending


def _order_size(order, removed, requested, current, reduce_only):
    """A reduction is an order-level fact, even when repeated on several trades."""
    # History serializes an absent reduction as an empty string.
    reduction = 0 if removed in (None, "") else parse_nonnegative_quantity(removed)
    if reduction == 0 and current == requested:
        return current
    if not reduce_only or not isinstance(order, dict) or order.get("reduceOnly") is not True:
        return None
    size = _order_total(order)
    if reduction == 0:
        return current if size == current else None
    if reduction and size and current in (requested, size) and exact(size) + exact(reduction) == exact(requested):
        return size
    return None


def _matches(order, leg, pending, side, reduce_only, *, since=None, size=None):
    if not isinstance(order, dict):
        return False
    # Before an exchange ID is known, a client ID alone cannot bind a
    # different-sized order. An already bound reduce-only order can be clipped.
    if pending.exchange_order_id is None and (
        _order_total(order) != (size or pending.requested_qty)
        or "reduceOnly" in order and order["reduceOnly"] is not reduce_only
    ):
        return False
    history = since is not None
    if history and venue_ms(order.get("timestamp")) < since:
        return False
    oid = order.get("uid" if history else "orderId")
    cid = order.get("clientId" if history else "cliOrdId")
    direction = order.get("direction" if history else "side")
    return (isinstance(oid, str) and bool(oid)
            and (pending.exchange_order_id is None or oid == pending.exchange_order_id)
            and (cid == pending.client_order_id or cid is None and oid == pending.exchange_order_id)
            and _same(order.get("tradeable" if history else "symbol"), leg)
            and (side is None or isinstance(direction, str) and direction.lower() == side))


def _awaiting_reduction(order, pending, reduce_only, *, history):
    """An earlier trade on a clipped close can be checked once we know the venue ID."""
    if not reduce_only or pending.exchange_order_id is not None or not isinstance(order, dict):
        return False
    return (order.get("reduceOnly") is True
            and order.get("clientId" if history else "cliOrdId") == pending.client_order_id
            and (size := _order_total(order)) is not None and 0 < size < pending.requested_qty)


def _replay(events, deferred, current):
    """Once the ID is known, process the original sequence, including the binding event."""
    deferred.append(current)
    events.extendleft(reversed(deferred))
    deferred.clear()


def _size_confirmed(fills, size, requested, *, history):
    """A clipped close needs consistent snapshots and a trade consuming its remainder."""
    if size is None:
        return False
    if size == requested:
        return True
    exhausted = False
    for row in fills.values():
        order = row["order" if history else "orderPriorExecution"]
        if order.get("reduceOnly") is not True or _order_total(order) != size:
            return False
        exhausted |= _positive(row.get("quantity" if history else "amount")) == _positive(order.get("quantity"))
    return exhausted


async def _checkpoint(pending: ExecutionResult) -> None:
    """Keep the same evidence across cancellation and process restart."""
    note_interrupted_order(pending)
    await checkpoint_order(pending)


def _status(pending, order, state=None, reason=None):
    """Merge a status or order event. The flag means a final total was proven."""
    oid = order.get("orderId") or order.get("uid")
    filled = parse_nonnegative_quantity(order.get("filled"))
    if (filled is None or filled > pending.requested_qty or filled < pending.filled_qty
            or reason == "CLIENT_ORDER_ID_IN_USE"
            or reason == "REJECTED_AFTER_EXECUTION" and not filled):
        return pending, False
    # A contradictory status cannot settle the order, but its positive
    # cumulative amount still rules out a later zero.
    if state == "FULLY_EXECUTED":
        terminal = filled == pending.requested_qty and parse_nonnegative_quantity(order.get("quantity")) == 0
    else:
        terminal = state in ("CANCELLED", "REJECTED")
    result = preserve_execution_evidence(pending, ExecutionResult(
        filled, None, requested_qty=pending.requested_qty, exchange_order_id=oid,
        client_order_id=pending.client_order_id))
    if not terminal or filled and not result.avg_price:
        return replace(result, unknown=True, reject_reason="unconfirmed execution"), terminal
    reason = str(reason or "")
    if not filled and reason not in _NO_MATCH and (state == "REJECTED" or reason in _REJECTS):
        result = replace(result, reject_class=classify_reject(reason, reason, _REJECTS), reject_reason=reason)
    elif not filled:
        result = replace(result, reject_reason="ioc_no_match" if reason in _NO_MATCH else "cancelled")
    return result, True


def _add_fill(fills, uid, row, qty, total, notional):
    """Count a trade once across a response or pages. A conflicting ID needs a fresh read."""
    if uid in fills:
        return (total, notional) if fills[uid] == row else None
    fills[uid] = row
    size = exact(qty)
    px = _positive(row.get("price"))
    return total + size, notional + size * exact(px) if notional is not None and px else None


def _execution(order, row, fills, total, notional, limit, *, history):
    """Separate volume proved by the pre-trade snapshot from trades we can price."""
    uid = row.get("uid" if history else "executionId")
    amount = _positive(row.get("quantity" if history else "amount"))
    added = None
    if isinstance(uid, str) and uid and amount:
        added = _add_fill(fills, uid, row, amount, total, notional)
        if added is None:
            # Never apply a conflicting repeat to the cumulative volume.
            return 0, None
    prior = parse_nonnegative_quantity(order.get("filled"))
    remaining = parse_nonnegative_quantity(order.get("quantity"))
    if prior is not None and remaining is not None and amount and amount <= remaining:
        observed = exact(prior) + exact(amount)
        if observed <= limit:
            return observed, added
    # On contradictions, the observations may overlap. Retain the larger
    # independently possible amount, without inferring a price or finality.
    return max((v for v in (exact(prior or 0), exact(amount or 0)) if v <= limit), default=0), None


class KrakenAdapter:
    exchange = "kraken"
    execution_mode = "ioc"
    setup_margin_modes = credential_spec(exchange).margin_modes

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs, send: SendFn, meter: Meter) -> None:
        self._catalogs = catalogs
        self._markets = AsyncTTLCache(self._load_markets, ttl_sec=INSTRUMENT_TTL_SEC,
                                      load_context=VenueBudget.cache_context)
        # Share one recent execution page across all fee lookups on this account.
        # Fresh recovery reads bypass the background cache.
        share = meter.budget.background_fraction
        self._fees = AsyncTTLCache(
            self._history_page,
            ttl_sec=KRAKEN_HISTORY_PERIOD_SEC / max(1, int(KRAKEN_HISTORY_LIMIT * share)),
            load_context=lambda: VenueBudget.context("background"))
        self._rest = KrakenRest(
            credentials.require("apiKey"), credentials.require("apiSecret"),
            send=send, meter=meter, base=settings.kraken_rest)

    async def close(self) -> None:
        await self._markets.close()
        await self._fees.close()
        await self._rest.close()

    async def verify_credentials(self) -> dict:
        return await verify_kraken(self._rest)

    async def _read(self, endpoint, params=None, *, method="GET"):
        status, body = await self._rest.signed(method, f"{V3}/{endpoint}", params)
        if not _ok(status, body):
            raise TransportError(f"kraken {endpoint}: {_error(status, body)}",
                                 reject_class=KrakenRest.refusal(status, body))
        return body

    @staticmethod
    def _by_symbol(body, field):
        rows = body.get(field)
        if not isinstance(rows, list):
            raise TransportError(f"kraken missing {field}")
        indexed = {}
        for row in rows:
            symbol = row.get("symbol") if isinstance(row, dict) else None
            if not isinstance(symbol, str) or not symbol or symbol.strip() != symbol or symbol.upper() in indexed:
                raise TransportError(f"kraken ambiguous {field}")
            indexed[symbol.upper()] = row
        return indexed

    async def _load_markets(self, _):
        # Account restrictions must never leak into the shared public catalog.
        # Kraken rejects the signed contractType filter. The public catalog
        # already limits lookups to linear PF_ contracts.
        body = await self._read("trading/instruments")
        # Keep only the account-specific fields. The public table is shared.
        return {
            symbol: (row.get("minimumTradeSize", 0), row.get("restricted") is not False)
            for symbol, row in self._by_symbol(body, "instruments").items()
            if all(row.get(flag) is False for flag in _IOC_BLOCKERS)
        }

    async def refresh_instruments(self, legs) -> None:
        for leg in legs:
            await self.instrument(leg, max_age=self.instrument_refresh_interval_sec)

    async def opening_instrument(self, leg: LegKey) -> InstrumentMeta:
        """Preview and setup use the same account rules as the actual entry."""
        return await self.instrument(leg, opening=True)

    async def instrument(self, leg: LegKey, *, opening=False, max_age=None) -> InstrumentMeta:
        try:
            row = await self._catalogs.row(leg, max_age=max_age)
            account = (await self._markets.get(None, max_age=max_age)).get(leg.raw_symbol)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        return self._rules(leg, row, account, opening=opening)

    def _rules(self, leg, row, account, *, opening) -> InstrumentMeta:
        if (account is None or row.get("tradeable") is not True
                or any(row.get(flag, False) is not False for flag in _IOC_BLOCKERS)):
            raise TransportError("kraken IOC unavailable", reject_class=RejectClass.VENUE_UNAVAILABLE)
        minimum_size, restricted = account
        if opening and restricted:
            raise TransportError("kraken restricted", reject_class=RejectClass.SYMBOL_REDUCE_ONLY)
        try:
            precision = row["contractValueTradePrecision"]
            if type(precision) is not int or row["contractSize"] != 1:
                raise ValueError("expected one-unit contract with integer precision")
            step = float(Decimal(1).scaleb(-precision))
            # Negative precision is valid (e.g. -3 means lots of 1000).
            minimum = parse_nonnegative_quantity(minimum_size)
            if minimum is None:
                raise ValueError("invalid minimum trade size")
            return InstrumentMeta(
                base_asset=row["base"], quote_asset=row["quote"],
                price_tick=float(row["tickSize"]), qty_step=step,
                min_qty=max(step, snap(minimum, step, "ceil")), min_notional=0.0,
                buy_price_floor_frac=None, buy_price_cap_frac=None,
                margin_modes=self.setup_margin_modes if opening else None,
            )
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        rows = self._by_symbol(await self._read("openpositions"), "openPositions")
        row = rows.get(leg.raw_symbol.upper())
        if row is None:
            return PositionSnapshot(0.0, None)
        size, side = _positive(row.get("size")), row.get("side")
        price = _positive(row.get("price"))
        if size is None or side not in ("long", "short") or price is None:
            raise TransportError("kraken returned an ambiguous position")
        return PositionSnapshot(size if side == "long" else -size, price)

    async def available_funds(self, leg: LegKey):
        return (await self._read("accounts"))["accounts"]["flex"]["availableMargin"]

    async def read_margin(self, leg: LegKey) -> PositionLeverage:
        body = await self._read("leveragepreferences")
        row = self._by_symbol(body, "leveragePreferences").get(leg.raw_symbol.upper())
        if row is None:
            return PositionLeverage("cross", None)
        mode = row.get("marginMode")
        if mode not in ("isolated", "cross"):
            raise TransportError("kraken returned an unknown margin mode")
        return PositionLeverage(mode, parse_position_leverage(row.get("maxLeverage")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        await self._read("leveragepreferences", {
            "symbol": leg.raw_symbol, "maxLeverage": leverage, "marginMode": mode}, method="PUT")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        if leg.market != MARKET_PERP or margin_mode is None:
            return None
        if margin_mode not in self.setup_margin_modes or not leverage:
            return f"{SETUP_ERROR_MARGIN_MODE_UNAVAILABLE}: kraken requires isolated margin and leverage"
        await self.set_leverage(leg, leverage, mode=margin_mode)
        if await self.read_margin(leg) != PositionLeverage(margin_mode, leverage):
            return "kraken did not confirm isolated margin and leverage"
        return None

    async def prepare_submission(self, leg, side, qty, planned_price, *, client_order_id, reduce_only, margin=None):
        """Run the account and grid checks before Guard admits the other leg."""
        try:
            meta = await self.instrument(leg, opening=not reduce_only)
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            return ExecutionResult.rejected(exc.reject_class or RejectClass.ROUTE_UNAVAILABLE, str(exc), client_order_id)
        qty_wire, price_wire, reject = prepare_order(
            meta, side, qty, planned_price, client_order_id, reduce_only=reduce_only, exact_entry=True)
        if reject is not None:
            return reject
        params = {"orderType": "ioc", "symbol": leg.raw_symbol, "side": side,
                  "size": qty_wire, "limitPrice": price_wire, "cliOrdId": client_order_id or uuid.uuid4().hex}
        submit = partial(self._send, leg, qty, params)
        if reduce_only:
            params["reduceOnly"] = "true"
        else:
            def cached_rules():
                row = self._catalogs.cached_row(leg)
                account = self._markets.require_fresh(None).get(leg.raw_symbol)
                return self._rules(leg, row, account, opening=True)

            submit.validate_opening = entry_validator(meta, cached_rules)
        return submit

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                          client_order_id: str | None = None, reduce_only: bool = False,
                          slippage_pct: float | None = None, margin: LegMargin | None = None,
                          *, submission=None) -> ExecutionResult:
        if submission is not None:
            return await submission()
        prepared = await self.prepare_submission(
            leg, side, qty, planned_price, client_order_id=client_order_id, reduce_only=reduce_only, margin=margin)
        return prepared if isinstance(prepared, ExecutionResult) else await prepared()

    async def _send(self, leg, qty, params):
        cid, side = params["cliOrdId"], params["side"]
        reduce_only = params.get("reduceOnly") == "true"
        pending = ExecutionResult(0, None, requested_qty=float(params["size"]), client_order_id=cid,
                                  unknown=True, reject_reason="unconfirmed placement")
        try:
            # Guard journals the requested quantity. Only rounding changes the
            # order identity, and the lot step can change before recovery.
            if pending.requested_qty != qty and execution_attempt_id() is not None:
                await checkpoint_dispatch({"size": params["size"]})
            lifetime = REQUEST_LIFETIME_SEC
            if (deadline := command_deadline()) is not None:
                lifetime = min(lifetime, deadline - time.monotonic())
            if lifetime <= 0:
                raise NotSentError("expired before placement")
            expires = datetime.fromtimestamp(time.time() + lifetime, UTC)
            params["processBefore"] = expires.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            reply = await submit_request(self._rest.signed, "POST", f"{V3}/sendorder", params)
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError:
            return await self._lookup(leg, pending, side, reduce_only=reduce_only)
        status, body = reply
        send = body.get("sendStatus") if _ok(status, body) else None
        if isinstance(send, dict):
            pending, terminal = self._sent(leg, pending, side, send, reduce_only=reduce_only)
            if terminal:
                return await self._price_terminal(leg, pending, side)
            if pending.exchange_order_id:
                await _checkpoint(pending)
        elif refusal := KrakenRest.refusal(status, body):
            return ExecutionResult.rejected(refusal, _error(status, body), cid,
                                            reply.retry_after_sec if refusal is RejectClass.RATE_LIMIT else None)
        return await self._lookup(leg, pending, side, reduce_only=reduce_only)

    @staticmethod
    def _sent(leg, pending, side, send, *, reduce_only) -> tuple[ExecutionResult, bool]:
        """Events are execution evidence even when the envelope is inconclusive."""
        oid, state = send.get("order_id"), send.get("status")
        if send.get("cliOrdId") not in (None, pending.client_order_id):
            return pending, False
        if isinstance(oid, str) and oid:
            pending = replace(pending, exchange_order_id=oid)
        events = send.get("orderEvents", [])
        if not isinstance(events, list):
            return pending, False
        fills = {}
        total = notional = cumulative = exact(0)
        target = requested = pending.requested_qty
        cancelled = None
        consistent = isinstance(state, str)
        deferred = []
        events = deque(events)
        while events:
            event = events.popleft()
            if not isinstance(event, dict):
                consistent = False
                continue
            kind = event.get("type")
            if kind not in ("PLACE", "EXECUTION", "CANCEL", "REJECT"):
                continue
            order = event.get("orderPriorExecution" if kind == "EXECUTION" else "order")
            removed = event.get("reducedQuantity" if kind == "PLACE" else "takerReducedQuantity")
            size = _order_size(order, removed, requested, target, reduce_only)
            if not _matches(order, leg, pending, side, reduce_only, size=size):
                if _awaiting_reduction(order, pending, reduce_only, history=False):
                    deferred.append(event)
                elif kind == "EXECUTION":
                    consistent = False
                continue
            if pending.exchange_order_id is None:
                pending = replace(pending, exchange_order_id=order["orderId"])
                if deferred:
                    _replay(events, deferred, event)
                    continue
            if size is None:
                consistent = False
            else:
                target = size
            if kind != "EXECUTION":
                if kind == "CANCEL":
                    cancelled = order
                pending, _ = _status(pending, order)
                continue
            observed, added = _execution(order, event, fills, total, notional, exact(target), history=False)
            cumulative = max(cumulative, observed)
            if added is None:
                consistent = False
                notional = None
                continue
            total, notional = added
        if total > exact(target):
            # Only the individual order snapshots remain usable.
            consistent = False
            total = 0
        filled = max(total, cumulative, exact(pending.filled_qty))
        if filled:
            pending = replace(pending, filled_qty=float(filled),
                              avg_price=float(notional / total) if notional is not None and total == filled else None)
        if cancelled is not None and state in ("placed", "partiallyFilled", "cancelled"):
            if (not consistent or state == "partiallyFilled") and not _positive(cancelled.get("filled")):
                return pending, False
            if not consistent:
                pending = replace(pending, avg_price=None)
            return _status(pending, cancelled, "CANCELLED", None)
        if not consistent or deferred:
            return pending, False
        if filled:
            terminal = (filled == exact(target) and (state == "filled" or state == "placed" and target == requested)
                        and _size_confirmed(fills, target, requested, history=False))
            if terminal and pending.avg_price is not None:
                pending = replace(pending, unknown=False, reject_reason=None)
            return pending, terminal
        if state in _NO_MATCH:
            return replace(pending, unknown=False, reject_reason="ioc_no_match"), True
        if state in _REJECTS:
            return replace(pending, unknown=False, reject_class=_REJECTS[state], reject_reason=state), True
        return pending, False

    async def reconcile_order(self, leg: LegKey, requested_qty: float, client_order_id: str, *,
                              exchange_order_id: str | None = None, created_at_ms: int | None = None,
                              known_fill: ExecutionResult | None = None, side=None,
                              reduce_only: bool = False, **_fingerprint) -> ExecutionResult:
        if dispatch := dispatch_details():
            requested_qty = float(dispatch["size"])
        pending = known_fill or ExecutionResult(0, None, client_order_id=client_order_id,
                                               exchange_order_id=exchange_order_id)
        return await self._lookup(leg, replace(pending, requested_qty=requested_qty, unknown=True),
                                  side, created_at_ms, reduce_only=reduce_only)

    async def _resolve_order(self, leg, pending, side, since, reduce_only):
        """Bind an order and establish its final quantity from status or history."""
        try:
            params = ({"orderIds": pending.exchange_order_id} if pending.exchange_order_id
                      else {"cliOrdIds": pending.client_order_id})
            body = await self._read("orders/status", params, method="POST")
            rows = body.get("orders")
        except TransportError:
            rows = None
        if isinstance(rows, list) and rows:
            row = rows[0]
            if len(rows) != 1 or not isinstance(row, dict) or not _matches(
                row.get("order"), leg, pending, side, reduce_only
            ):
                return replace(pending, reject_reason="kraken ambiguous order status"), False
            return _status(pending, row["order"], row.get("status"), row.get("error") or row.get("updateReason"))
        if since is None:
            return pending, False
        size = pending.requested_qty
        try:
            async for events, _ in self._history("orders", leg, since):
                before = pending
                for event in events:
                    placed = event.get("OrderPlaced")
                    if isinstance(placed, dict):
                        order = placed.get("order")
                        reported = _order_size(order, placed.get("reducedQuantity"), pending.requested_qty, size, reduce_only)
                        if reported and _matches(order, leg, pending, side, reduce_only, since=since, size=reported):
                            size = reported
                            pending, _ = _status(pending, order)
                        continue
                    state = "CANCELLED" if "OrderCancelled" in event else "REJECTED"
                    detail = event.get("OrderCancelled", event.get("OrderRejected"))
                    if isinstance(detail, dict) and _matches(
                        detail.get("order"), leg, pending, side, reduce_only, since=since
                    ):
                        reason = detail.get("orderError") or detail.get("reason")
                        return _status(pending, detail["order"], state, reason)
                if pending != before:
                    await _checkpoint(pending)
                # A full IOC has no remainder to cancel. Only its trades can
                # still supply the price and fees, even after a size reduction.
                if pending.exchange_order_id and pending.filled_qty == size:
                    break
        except TransportError as exc:
            # A later order page can fail after we have already bound a fill.
            if not pending.filled:
                pending = replace(pending, reject_reason=str(exc))
            return pending, False
        result = await self._executions(leg, pending, side, since, size=size, reduce_only=reduce_only)
        return result, not result.unknown

    async def _lookup(self, leg, pending, side, created_at_ms=None, *, reduce_only):
        """Only terminal evidence releases an IOC. Guard owns retry timing."""
        since = None
        if created_at_ms is not None and time.time() * 1000 - created_at_ms > REQUEST_LIFETIME_SEC * 1000:
            since = history_start_ms(created_at_ms, pending.exchange_order_id)
        pending, terminal = await self._resolve_order(leg, pending, side, since, reduce_only)
        if not terminal or not pending.unknown:
            return pending
        priced = await self._price_terminal(leg, pending, side)
        if not priced.unknown or since is None or priced.filled_qty != pending.filled_qty:
            return priced
        return await self._executions(leg, priced, side, since, reduce_only=reduce_only)

    async def _price_terminal(self, leg, pending, side):
        """An IOC with a final total may still need its execution price."""
        if not pending.unknown:
            return pending
        await _checkpoint(pending)
        try:
            rows = (await self._read("fills")).get("fills")
        except TransportError:
            return pending
        if not isinstance(rows, list):
            return pending
        total = notional = exact(0)
        fills = {}
        for fill in rows:
            if not isinstance(fill, dict) or fill.get("order_id") != pending.exchange_order_id:
                continue
            uid, qty = fill.get("fill_id"), _positive(fill.get("size"))
            if (not isinstance(uid, str) or not uid or not _same(fill.get("symbol"), leg)
                    or not qty or fill.get("cliOrdId") not in (None, pending.client_order_id)
                    or side and fill.get("side") != side):
                notional = None
                continue
            total, notional = _add_fill(fills, uid, fill, qty, total, notional) or (total, None)
        if notional is None or total != exact(pending.filled_qty):
            return _record_volume(pending, total)
        times = [venue_iso_ms(fill.get("fillTime")) for fill in fills.values()]
        return replace(pending, avg_price=float(notional / total), unknown=False, reject_reason=None,
                       filled_at_ms=max(times) if all(times) else None)

    async def _history_page(self, resource, params=None):
        reply = await self._rest.signed("GET", f"{HISTORY}/{resource}", params)
        status, body = reply
        if status != 200 or not isinstance(body, dict) or body.get("error") or not isinstance(body.get("elements"), list):
            raise TransportError(f"kraken {resource}: {_error(status, body)}",
                                 reject_class=KrakenRest.refusal(status, body))
        return body["elements"], body.get("continuationToken") or reply.continuation_token

    async def _history(self, resource, leg, since, *, shared=False):
        """Fee reads share the newest page. Recovery starts at the attempt."""
        params = {} if shared else {"tradeable": leg.raw_symbol, "since": since, "sort": "asc"}
        seen = set()
        while True:
            if shared and not params:
                rows, token = await self._fees.get(resource)
            else:
                rows, token = await self._history_page(resource, params)
            events = deque()
            for row in rows:
                if not isinstance(row, dict) or not isinstance(row.get("event"), dict):
                    raise TransportError("kraken invalid history event")
                if shared and row.get("timestamp") is not None and venue_ms(row["timestamp"]) < since:
                    token = None
                    break
                events.append(row["event"])
            yield events, token is not None
            if token is None:
                return
            if not isinstance(token, str) or not token or token in seen:
                raise TransportError("kraken invalid history cursor")
            seen.add(token)
            params["continuation_token"] = token

    async def _executions(self, leg, pending, side, since, *, size=None, reduce_only=False):
        """Without an outstanding order size, only price and fees need confirmation."""
        target = exact(pending.filled_qty if size is None else size)
        # A terminal response may understate a fill. It sets the volume to
        # price, while the submitted size still bounds independent evidence.
        limit = exact(pending.requested_qty) if pending.unknown else target
        pricing_only = size is None
        consistent = True
        fills = {}
        total = notional = exact(0)
        latest = 0
        deferred = []
        try:
            async for events, more in self._history("executions", leg, since, shared=not pending.unknown):
                before = pending
                boundary_match = not events
                while events:
                    event = events.popleft()
                    wrapper = event.get("execution")
                    fill = wrapper.get("execution") if isinstance(wrapper, dict) else None
                    if not isinstance(fill, dict):
                        continue
                    order = fill.get("order")
                    reported = None if size is None else _order_size(
                        order, wrapper.get("takerReducedQuantity"), pending.requested_qty, size, reduce_only)
                    if not _matches(order, leg, pending, side, reduce_only, since=since, size=reported):
                        if _awaiting_reduction(order, pending, reduce_only, history=True):
                            deferred.append(event)
                        continue
                    boundary_match |= not events
                    if pending.exchange_order_id is None:
                        pending = replace(pending, exchange_order_id=order["uid"])
                        if deferred:
                            _replay(events, deferred, event)
                            continue
                    cumulative, added = _execution(order, fill, fills, total, notional, limit, history=True)
                    pending = _record_volume(pending, cumulative)
                    stamp = venue_ms(fill.get("timestamp"))
                    if added is None or stamp < since:
                        consistent = False
                        continue
                    if size is not None:
                        size = reported
                        if size is not None:
                            target = exact(size)
                    total, notional = added
                    latest = max(latest, stamp)
                pending = _record_volume(pending, total)
                if total > target:
                    return pending
                # A fill on the page boundary may repeat on the next page.
                # Only volume can be journalled until the rows agree.
                covered = total == target and (pricing_only or _size_confirmed(
                    fills, size, pending.requested_qty, history=True))
                if not more or (covered and not boundary_match):
                    break
                if pending != before:
                    await _checkpoint(pending)
        except TransportError as exc:
            if not pending.unknown:
                raise
            return pending if pending.filled else replace(pending, reject_reason=str(exc))

        if not consistent or not total or total < exact(pending.filled_qty):
            return pending
        fees = confirmed_fees([fill.get("orderData") for fill in fills.values()],
                              amount_field="fee", currency_field="feeCurrency",
                              zero_currency="USD", default_currency="USD")
        avg = pending.avg_price if total == exact(pending.filled_qty) else None
        if notional is not None:
            avg = float(notional / total)
        complete = covered and avg is not None
        return replace(
            pending, filled_qty=float(total), avg_price=avg,
            filled_at_ms=latest, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            unknown=not complete, reject_reason=None if complete else "unconfirmed execution",
        )

    async def execution_fees(self, leg, result, *, side=None, created_at_ms=None, **_fingerprint):
        if not created_at_ms or not result.exchange_order_id or not result.filled:
            return result
        since = history_start_ms(created_at_ms, result.exchange_order_id)
        evidence = await self._executions(leg, result, side, since)
        return replace(result, fees=evidence.fees or result.fees,
                       filled_at_ms=evidence.filled_at_ms or result.filled_at_ms)
