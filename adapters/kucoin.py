"""KuCoin trade adapter (spot HF + USDT-M futures); futures native MARKET
probe-verified 2026-09-19.

Venue shapes:
- Two separate REST hosts with one credential set: api.kucoin.com (spot) and
  api-futures.kucoin.com (futures). Envelope everywhere: HTTP status + JSON
  {code, msg|data}; success is HTTP 200 AND code == "200000" — business
  rejects can arrive under HTTP 200.
- Spot uses the HF sync endpoint (POST /api/v1/hf/orders/sync): the response
  is TERMINAL (status done, dealSize) — Gate-style, no polling. avg price and
  the inline fee/feeCurrency come from the HF order detail when filled.
- Futures placement acks with orderId only — the terminal state comes from the
  order query (Bitget/Aster pattern). size is INTEGER CONTRACTS of
  `multiplier` base units each (DOGEUSDTM = 100) — the adapter owns the
  base↔contracts conversion and fails closed without the multiplier.
- Futures margin mode is per-symbol account state (probe: CROSS, x3);
  prepare_leg applies mode and cross leverage for the deal's setup. Isolated
  entries carry confirmed leverage on the order. Preparation checks the
  symbol's mode, which `/contract/marginMode` pushes keep current.
- clientOid is REQUIRED on futures orders; reconciliation is
  GET /api/v1/orders/byClientOid (fut) / /api/v1/hf/orders/client-order/{cid}
  (spot).
"""

from __future__ import annotations

import logging
import math
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from fractions import Fraction
from functools import partial
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials, requires_order_leverage
from executor.adapters.dispatch import submit_request
from executor.adapters.private import market_feed, placement_feed, private_order_result
from executor.adapters.quant import (
    confirmed_fees,
    fills_cover_quantity,
    parse_fees,
    parse_leverage,
    parse_nonnegative_quantity,
    zero_fill_reason,
    positive_filter_value,
    prepare_order,
    spot_funds,
)
from executor.adapters.rest import KucoinRest, NotSentError, SendFn, TransportError
from executor.adapters.verification import balance_read_error, verify_kucoin
from executor.budget import VenueBudget
from executor.cache import AsyncTTLCache
from executor.capacity import exact, scale_qty
from executor.common.public_errors import ORDER_LEVERAGE_REQUIRED
from executor.execution import (
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_reject,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.instructions import LegMargin, PositionLeverage
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.retry import BACKOFF_STEPS_SEC, venue_ms
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.kucoin")


def log_futures_short_fill(source: str, leg: LegKey, client_id: str, row: dict,
                           filled: float, requested: float) -> None:
    if filled >= requested:
        return
    log.info(
        "kucoin futures short fill: source=%s leg=%s client_order_id=%s exchange_order_id=%s "
        "status=%s event=%s contracts=%s filled_contracts=%s canceled_contracts=%s canceled=%s "
        "order_time=%s end_time=%s reason=%r",
        source, leg.id, client_id, row.get("id") or row.get("orderId"),
        row.get("status"), row.get("type"), row.get("size"),
        row.get("filledSize", row.get("dealSize")), row.get("canceledSize"), row.get("cancelExist"),
        row.get("orderTime"), row.get("endAt") or row.get("ts"), row.get("cancelReason"),
    )

MARGIN_MODES = frozenset({"CROSS", "ISOLATED"})
_SPOT_FILL_PAGE_SIZE = 100  # KuCoin HF fills maximum page size.
_RECENT_FUTURES_FILLS = 1000  # KuCoin recentFills response limit.


_CODES: dict[str, RejectClass] = {
    # KC auth/permission failures (shared code space on both hosts).
    **dict.fromkeys(("400001", "400002", "400003", "400004", "400005", "400006", "400007",
                     "400010", "411100", "401000", "403000"), RejectClass.PERMISSION),
    # 200004/330008 live-recorded 2026-07-21
    **dict.fromkeys(("200004", "330008", "300003"), RejectClass.INSUFFICIENT_FUNDS),
    "300005": RejectClass.POSITION_LIMIT,
    "300009": RejectClass.NO_POSITION,  # "No open positions to close." (live)
    "330011": RejectClass.POSITION_MODE,
    # 300011 "price cannot be higher than" (live)
    **dict.fromkeys(("300011", "300012"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys(("429000", "1015"), RejectClass.RATE_LIMIT),
}


def classify(code: Any, msg: str) -> RejectClass:
    return classify_reject(code, msg, _CODES)


def _ok(status: int, body: Any) -> bool:
    return status == 200 and isinstance(body, dict) and body.get("code") == "200000"


def _code_msg(status: int, body: Any) -> tuple[str, str]:
    if isinstance(body, dict):
        return str(body.get("code", status)), str(body.get("msg", ""))
    return str(status), str(body)[:200]


class KucoinAdapter:
    exchange = "kucoin"
    execution_mode = "market"

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 spot_rest: KucoinRest | None = None,
                 fut_rest: KucoinRest | None = None, send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._catalogs = catalogs
        self._closing = False
        api_key = credentials.require("apiKey")
        api_secret = credentials.require("apiSecret")
        passphrase = credentials.require("passphrase")
        self._spot = spot_rest or KucoinRest(
            settings.kucoin_rest_spot, api_key, api_secret, passphrase, send=send, meter=meter)
        self._fut = fut_rest or KucoinRest(
            settings.kucoin_rest_fut, api_key, api_secret, passphrase, send=send, meter=meter)
        self._multiplier: dict[str, float] = {}  # contract -> base units per contract
        self._fee_fills = AsyncTTLCache(self._recent_fee_fills, ttl_sec=BACKOFF_STEPS_SEC[0],
                                       load_context=lambda: VenueBudget.context("background"))

    async def close(self) -> None:
        self._closing = True
        await self._fee_fills.close()
        await self._spot.close()
        await self._fut.close()

    async def verify_credentials(self) -> dict:
        return await verify_kucoin(self._spot, self._fut)

    async def _active_position(self, leg: LegKey) -> dict | None:
        status, body = await self._fut.signed("GET", "/api/v2/position", {"symbol": leg.raw_symbol})
        rows = body.get("data") if _ok(status, body) else None
        if not isinstance(rows, list):
            raise TransportError(f"kucoin position query failed: HTTP {status}")
        active = [row for row in rows if float(row.get("currentQty") or 0.0) != 0.0]
        if len(active) > 1:
            raise TransportError("kucoin hedge-mode positions cannot be adopted as one leg")
        return active[0] if active else None

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            row = await self._active_position(leg)
            if row is None:
                return PositionSnapshot(0.0, None)
            multiplier = await self._require_multiplier(leg)
            qty = scale_qty(float(row.get("currentQty") or 0.0), multiplier)
            entry = float(row.get("avgEntryPrice") or 0.0)
            return PositionSnapshot(qty, entry if qty and entry > 0.0 else None,
                                    liquidation_price=parse_liquidation_price(row.get("liquidationPrice")) if qty else None)

        status, body = await self._spot.signed(
            "GET",
            "/api/v1/accounts",
            {"currency": leg.base_asset, "type": "trade"},
        )
        rows = body.get("data") if _ok(status, body) else None
        if not isinstance(rows, list):
            raise balance_read_error("kucoin spot balance", status,
                                     denied=classify(*_code_msg(status, body)) is RejectClass.PERMISSION)
        total = sum(float(row.get("balance") or 0.0) for row in rows)
        available = sum(float(row.get("available") or 0.0) for row in rows)
        return PositionSnapshot(total, None, available)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        status, body = await self._fut.signed("GET", "/api/v1/account-overview", {"currency": leg.quote_asset})
        if not _ok(status, body):
            raise TransportError(f"kucoin futures balance failed: HTTP {status}",
                                 reject_class=classify(*_code_msg(status, body)))
        return body["data"]["availableBalance"]

    # ---- metadata ----

    async def _row(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("kucoin adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("kucoin adapter is closed")
        return row

    async def refresh_instruments(self, legs) -> None:
        legs = tuple(legs)
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            await self._catalogs.refresh(legs)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        for leg in legs:
            await self.instrument(leg)


    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        try:
            return await (self._fut_meta(leg) if leg.market == MARKET_PERP else self._spot_meta(leg))
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc


    async def _spot_meta(self, leg: LegKey) -> InstrumentMeta:
        row = await self._row(leg)
        return InstrumentMeta(
            base_asset=row.get("baseCurrency"),
            quote_asset=row.get("quoteCurrency"),
            price_tick=float(row.get("priceIncrement") or 0.0),
            qty_step=float(row.get("baseIncrement") or 0.0),
            min_qty=float(row.get("baseMinSize") or 0.0),
            min_notional=float(row.get("minFunds") or 0.0),
            # Native market carries no submitted price. KuCoin applies its own
            # depth protection from priceLimitRate while matching.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=positive_filter_value(row, "baseMaxSize"),
        )

    async def _fut_meta(self, leg: LegKey) -> InstrumentMeta:
        row = await self._row(leg)
        multiplier = float(row.get("multiplier") or 0.0)
        if not math.isfinite(multiplier) or multiplier <= 0.0:
            raise TransportError(f"kucoin contract multiplier unavailable for {leg.raw_symbol}")
        market_max_contracts = positive_filter_value(row, "marketMaxOrderQty")
        meta = InstrumentMeta(
            base_asset=row.get("baseCurrency"),
            quote_asset=row.get("quoteCurrency"),
            price_tick=float(row.get("tickSize") or 0.0),
            qty_step=multiplier,  # one contract = multiplier base units
            min_qty=scale_qty(max(1.0, float(row.get("lotSize") or 1.0)), multiplier),
            min_notional=0.0,
            min_notional_reduce_only="exempt",
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=(
                scale_qty(market_max_contracts, multiplier)
                if market_max_contracts is not None else None
            ),
        )
        self._multiplier[leg.raw_symbol] = multiplier
        return meta

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    async def _require_multiplier(self, leg: LegKey) -> float:
        multiplier = self._multiplier.get(leg.raw_symbol, 0.0)
        if not math.isfinite(multiplier) or multiplier <= 0.0:
            await self.instrument(leg)
            multiplier = self._multiplier.get(leg.raw_symbol, 0.0)
        if not math.isfinite(multiplier) or multiplier <= 0.0:
            raise TransportError(f"kucoin contract multiplier unavailable for {leg.raw_symbol}")
        return multiplier

    # ---- account setup ----

    async def read_margin(self, leg: LegKey) -> LegMargin | PositionLeverage:
        mode = await self._margin_mode(leg, fresh=True)
        if mode == "CROSS":
            status, body = await self._fut.signed(
                "GET", "/api/v2/getCrossUserLeverage", {"symbol": leg.raw_symbol})
            row = body.get("data") if _ok(status, body) else None
            if not isinstance(row, dict) or row.get("symbol") != leg.raw_symbol:
                raise TransportError("kucoin cross leverage is unconfirmed")
            return LegMargin("cross", parse_leverage(row.get("leverage")))
        row = await self._active_position(leg)
        if row is not None and (row.get("symbol") != leg.raw_symbol or row.get("marginMode") != mode):
            raise TransportError("kucoin position margin mode changed during the read")
        effective = parse_nonnegative_quantity(row.get("realLeverage")) if row is not None else None
        return PositionLeverage("isolated", effective or None, effective=True)

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        if mode != "cross":
            raise TransportError("kucoin only exposes a configured leverage update for cross margin")
        status, body = await self._fut.signed(
            "POST", "/api/v2/changeCrossUserLeverage",
            body={"symbol": leg.raw_symbol, "leverage": str(leverage)})
        if not _ok(status, body) or body.get("data") is not True:
            raise TransportError("kucoin cross leverage not confirmed")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Perp setup: per-symbol margin mode + cross leverage. Orders echo
        marginMode (and leverage for isolated margin) from the deal's setup.
        A diagnostic return means the requested setup was not confirmed."""
        if leg.market != MARKET_PERP:
            return None
        mode = "ISOLATED" if margin_mode == "isolated" else "CROSS"
        symbol = leg.raw_symbol
        try:
            current = await self._margin_mode(leg, fresh=True)
            if current != mode:
                epoch = self._margin_epoch(market_feed(self, MARKET_PERP))
                acknowledged = False
                try:
                    status, resp = await self._fut.signed(
                        "POST", "/api/v2/position/changeMarginMode",
                        body={"symbol": symbol, "marginMode": mode})
                    acknowledged = _ok(status, resp)
                finally:
                    feed = market_feed(self, MARKET_PERP)
                    unchanged = self._margin_epoch(feed) == epoch
                    if feed is not None:
                        # An unacknowledged write may already have taken effect.
                        feed.protocol.set_margin_mode(symbol, mode if acknowledged and unchanged else None)
                if not acknowledged:
                    code, msg = _code_msg(status, resp)
                    return f"margin mode not set: {code} {msg}"
                if not unchanged:
                    # A push or new connection may know more than this ACK.
                    if await self._margin_mode(leg, fresh=True) != mode:
                        return "margin mode changed during setup"
            if leverage and mode == "CROSS":
                await self.set_leverage(leg, leverage, mode="cross")
        except NotSentError:
            raise
        except TransportError as exc:
            return f"venue unreachable during setup: {exc}"
        return None

    async def _margin_mode(self, leg: LegKey, *, fresh: bool = False) -> str:
        """The symbol's current margin mode.

        The account subscription tracking this order keeps one read current:
        the venue pushes every change. Without margin-mode pushes nothing
        reports a change, so each order reads the mode.
        """
        symbol = leg.raw_symbol
        while True:
            feed = placement_feed(self) or market_feed(self, MARKET_PERP)
            modes = self._pushed_margin_modes(feed)
            if not fresh and modes is not None and symbol in modes:
                return modes[symbol]
            epoch = self._margin_epoch(feed)
            mode = await self._symbol_margin_mode(leg)
            current_feed = placement_feed(self) or market_feed(self, MARKET_PERP)
            if self._margin_epoch(current_feed) != epoch:
                continue
            if modes is not None and modes.get(symbol) != mode:
                feed.protocol.set_margin_mode(symbol, mode)
            return mode

    @staticmethod
    def _pushed_margin_modes(feed) -> dict[str, str] | None:
        return feed.protocol.margin_modes if feed is not None and feed.connected else None

    @staticmethod
    def _margin_epoch(feed) -> tuple[int, int] | None:
        return (feed.generation, feed.protocol.margin_revision) if feed is not None else None

    async def _symbol_margin_mode(self, leg: LegKey) -> str:
        status, resp = await self._fut.signed(
            "GET", "/api/v2/position/getMarginMode", {"symbol": leg.raw_symbol})
        if not _ok(status, resp):
            raise TransportError(f"kucoin margin mode query failed: HTTP {status}")
        mode = (resp.get("data") or {}).get("marginMode")
        if mode not in MARGIN_MODES:
            raise TransportError("kucoin symbol margin mode is not confirmed")
        return mode

    # ---- orders ----

    def opening_margin_refusal(self, leg: LegKey, margin: LegMargin | None, *, mode: str | None = None) -> str | None:
        """Check the verified mode, or the latest subscription update without a REST read."""
        if leg.market != MARKET_PERP:
            return None
        if mode is None:
            modes = self._pushed_margin_modes(market_feed(self, MARKET_PERP))
            mode = modes.get(leg.raw_symbol) if modes is not None else None
        if mode is None:
            return None
        if margin is None:
            return ORDER_LEVERAGE_REQUIRED if requires_order_leverage(self.exchange, mode.lower()) else None
        return SETUP_ERROR_MARGIN_MODE_UNAVAILABLE if margin.mode.upper() != mode else None

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                          client_order_id: str | None = None,
                          reduce_only: bool = False,
                          slippage_pct: float | None = None,
                          margin: LegMargin | None = None, *,
                          submission: Callable[[], Awaitable[ExecutionResult]] | None = None) -> ExecutionResult:
        if submission is not None:
            return await submission()
        prepared = await self.prepare_submission(
            leg, side, qty, planned_price, client_order_id=client_order_id,
            reduce_only=reduce_only, margin=margin,
        )
        return prepared if isinstance(prepared, ExecutionResult) else await prepared()

    async def prepare_submission(
        self, leg: LegKey, side: str, qty: float, planned_price: float, *,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None = None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult:
        meta = await self._meta_or_none(leg)
        futures = leg.market == MARKET_PERP
        if futures and self._multiplier.get(leg.raw_symbol, 0.0) <= 0:
            # Without the contract size a wire `size` cannot be derived — fail
            # closed rather than guess a real order's quantity.
            return ExecutionResult.rejected(
                RejectClass.OTHER, "contract multiplier unavailable", client_order_id)
        qty_wire, _price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only)
        if local_reject is not None:
            return local_reject
        requested = float(qty_wire)  # what actually went on the wire, post-quantization
        cid = client_order_id or f"pt{uuid.uuid4().hex[:16]}"  # futures REQUIRES clientOid
        margin_epoch = None
        if futures:
            multiplier = self._multiplier[leg.raw_symbol]
            contracts = int(Fraction(qty_wire) / Fraction(str(multiplier)))
            if contracts <= 0:
                return ExecutionResult.rejected(
                    RejectClass.SIZE_LIMIT, f"qty {qty_wire} below one contract ({multiplier})",
                    client_order_id)
            requested = scale_qty(contracts, multiplier)
            try:
                margin_mode = await self._margin_mode(leg)
                margin_epoch = self._margin_epoch(placement_feed(self) or market_feed(self, MARKET_PERP))
            except NotSentError as exc:
                return exc.refusal(client_order_id)
            except TransportError as exc:
                return ExecutionResult.rejected(
                    RejectClass.POSITION_PENDING, f"margin mode unreadable: {exc}", client_order_id)
            if not reduce_only and (reason := self.opening_margin_refusal(leg, margin, mode=margin_mode)) is not None:
                return ExecutionResult.rejected(RejectClass.PERMISSION, reason, client_order_id)
            body: dict[str, Any] = {
                "clientOid": cid, "symbol": leg.raw_symbol, "side": side,
                "type": "market", "size": contracts, "marginMode": margin_mode,
            }
            if reduce_only:
                body["reduceOnly"] = True
            elif margin is not None:
                body["leverage"] = str(margin.leverage)
        else:
            body = {
                "clientOid": cid, "symbol": leg.raw_symbol, "side": side,
                "type": "market", "size": qty_wire,
            }
        return partial(self._submit_order, leg, requested, cid, body, margin_epoch)

    async def _submit_order(self, leg: LegKey, requested: float, cid: str, body: dict,
                            margin_epoch: tuple[int, int] | None) -> ExecutionResult:
        futures = leg.market == MARKET_PERP
        path, rest = ("/api/v1/orders", self._fut) if futures else ("/api/v1/hf/orders/sync", self._spot)
        tracked_feed = placement_feed(self) if futures else None

        def validate_margin_mode():
            feed = market_feed(self, MARKET_PERP) or tracked_feed
            modes = self._pushed_margin_modes(feed)
            mode = modes.get(leg.raw_symbol) if modes is not None else None
            if (mode != body["marginMode"] if mode is not None else self._margin_epoch(feed) != margin_epoch):
                raise NotSentError("KuCoin margin mode changed before order submission",
                                   reject_class=RejectClass.QUOTE_CHANGED)

        try:
            reply = await submit_request(rest.signed, "POST", path, body=body,
                                         validate=validate_margin_mode if futures else None)
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by client id", leg.id, exc)
            return await self._reconcile(leg, requested, cid, str(exc))
        if status == 429:
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP 429 {_code_msg(status, resp)[1]}",
                cid,
                reply.retry_after_sec,
            )
        if status >= 500 or not isinstance(resp, dict):
            # 5xx: the venue may have accepted the order before failing to
            # answer — only reconciliation by the clientOid can tell.
            log.warning("%s place HTTP %s, reconciling by client id", leg.id, status)
            return await self._reconcile(leg, requested, cid, f"HTTP {status}")
        if not _ok(status, resp):
            code, msg = _code_msg(status, resp)
            reject_class = classify(code, msg)
            return ExecutionResult.rejected(
                reject_class,
                f"{code} {msg}".strip(),
                cid,
                reply.retry_after_sec
                if reject_class is RejectClass.RATE_LIMIT else None,
            )
        data = resp.get("data")
        if not isinstance(data, dict):
            data = {}
        if futures:
            result = await self._fut_finalize(leg, requested, cid, data.get("orderId"))
            if not result.unknown and result.reject_class is None and result.filled_qty < requested:
                log.info("kucoin futures market order below requested size: leg=%s side=%s client_order_id=%s "
                         "contracts=%s requested=%s filled=%s reduce_only=%s",
                         leg.id, body["side"], cid, body["size"], requested, result.filled_qty,
                         body.get("reduceOnly", False))
            return result
        return await self._spot_result(leg, requested, cid, data)

    # ---- spot result path ----

    async def _spot_result(self, leg: LegKey, requested: float, cid: str,
                           sync_data: dict) -> ExecutionResult:
        """The sync ack is terminal (status done); fill economics need the HF
        order detail (dealFunds + inline fee/feeCurrency)."""
        order_id = str(sync_data.get("orderId") or "") or None
        initial = self._spot_row_result(requested, cid, sync_data, order_id)
        if str(sync_data.get("status") or "").lower() == "done" and not initial.unknown and (not initial.filled or initial.avg_price is not None):
            return initial
        return await self._spot_finalize(
            leg, requested, cid, "sync ack", initial=initial,
        )

    async def _spot_finalize(self, leg: LegKey, requested: float, cid: str,
                             cause: str, *, initial: ExecutionResult | None = None,
                             exchange_order_id: str | None = None) -> ExecutionResult:
        observed = await private_order_result(self, leg, requested, cid, (initial.exchange_order_id if initial is not None else None))
        if observed is not None:
            return observed
        pending = initial or ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid, unknown=True,
        )
        order_id = (initial.exchange_order_id if initial is not None else None) or exchange_order_id
        last_err = cause
        try:
            if order_id:
                status, resp = await self._spot.signed(
                    "GET", f"/api/v1/hf/orders/{order_id}", {"symbol": leg.raw_symbol})
            else:
                status, resp = await self._spot.signed(
                    "GET", f"/api/v1/hf/orders/client-order/{cid}",
                    {"symbol": leg.raw_symbol})
        except TransportError as exc:
            last_err = str(exc)
            return replace(pending, unknown=True, reject_reason=f"fill detail unavailable after {cause} ({last_err})")
        row = resp.get("data") if _ok(status, resp) else None
        if isinstance(row, dict) and row.get("id"):
            terminal = row.get("active") is False and row.get("inOrderBook") is False
            current = self._spot_row_result(requested, cid, row, order_id)
            pending = preserve_execution_evidence(
                pending, current if terminal else replace(current, unknown=True),
            )
            if terminal:
                return pending
            return replace(pending, unknown=True, reject_reason=f"fill detail unavailable after {cause} ({last_err})")
        code, msg = _code_msg(status, resp)
        last_err = f"{code} {msg}" if not _ok(status, resp) else "order not found"
        return replace(pending, unknown=True, reject_reason=f"fill detail unavailable after {cause} ({last_err})")

    def _spot_row_result(self, requested: float, cid: str, row: dict,
                         order_id: str | None) -> ExecutionResult:
        oid = order_id or str(row.get("id") or "") or None
        rcid = str(row.get("clientOid") or cid)
        filled = parse_nonnegative_quantity(row.get("dealSize"))
        if filled is None:
            return ExecutionResult(
                0.0,
                None,
                requested_qty=requested,
                client_order_id=rcid,
                exchange_order_id=oid,
                unknown=True,
                reject_reason="invalid terminal dealSize",
            )
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid,
                             reject_reason="cancelled" if row.get("cancelExist") is True else zero_fill_reason(row.get("type")))
        funds = float(row.get("dealFunds") or 0.0)
        avg = (funds / filled) if funds > 0 else None
        fees = parse_fees([row], amount_field="fee", currency_field="feeCurrency")
        return ExecutionResult(
            filled_qty=filled, avg_price=avg, requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=rcid, exchange_order_id=oid,
        )

    # ---- futures result path ----

    async def _fut_finalize(self, leg: LegKey, requested: float, cid: str,
                            order_id: str | None, note: str | None = None) -> ExecutionResult:
        observed = await private_order_result(self, leg, requested, cid, order_id)
        if observed is not None:
            return observed
        last_err: str | None = None
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        try:
            if order_id:
                status, resp = await self._fut.signed("GET", f"/api/v1/orders/{order_id}")
            else:
                status, resp = await self._fut.signed(
                    "GET", "/api/v1/orders/byClientOid", {"clientOid": cid})
        except TransportError as exc:
            last_err = str(exc)
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        if not _ok(status, resp) or not isinstance(resp.get("data"), dict):
            code, msg = _code_msg(status, resp)
            last_err = f"{code} {msg}"
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        row = resp["data"]
        terminal = row.get("status") == "done"
        current = await self._fut_row_result(leg, requested, cid, row, order_id)
        pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
        if terminal:
            if not pending.unknown:
                log_futures_short_fill("rest", leg, cid, row, pending.filled_qty, requested)
            return pending
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")

    async def _fut_row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                              order_id: str | None) -> ExecutionResult:
        multiplier = await self._require_multiplier(leg)
        # Current responses can carry both naming pairs; older live captures
        # differed by endpoint. Accept either, but never invent a zero.
        oid = order_id or str(row.get("id") or "") or None
        rcid = str(row.get("clientOid") or cid)
        filled_size = (
            parse_nonnegative_quantity(row.get("filledSize"))
            if "filledSize" in row else None
        )
        deal_size = (
            parse_nonnegative_quantity(row.get("dealSize"))
            if "dealSize" in row else None
        )
        quantities = [value for value in (filled_size, deal_size) if value is not None]
        if not quantities or any(value != quantities[0] for value in quantities[1:]):
            return ExecutionResult(
                0.0,
                None,
                requested_qty=requested,
                client_order_id=rcid,
                exchange_order_id=oid,
                unknown=True,
                reject_reason="invalid or conflicting terminal filledSize/dealSize",
            )
        contracts = quantities[0]
        filled = scale_qty(contracts, multiplier)
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid,
                             reject_reason="cancelled" if row.get("cancelExist") is True else zero_fill_reason(row.get("type")))
        avg = float(row.get("avgDealPrice") or 0.0)
        if avg <= 0:
            value = parse_nonnegative_quantity(row.get("filledValue"))
            if value is None:
                value = parse_nonnegative_quantity(row.get("dealValue")) or 0.0
            avg = value / filled if value > 0 else 0.0
        fees = {}
        return ExecutionResult(
            filled_qty=filled, avg_price=avg or None, requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=rcid, exchange_order_id=oid,
        )

    # ---- reconciliation after a lost place request ----

    async def _reconcile(self, leg: LegKey, requested: float, cid: str, cause: str, *,
                         exchange_order_id: str | None = None) -> ExecutionResult:
        if leg.market == MARKET_PERP:
            return await self._fut_finalize(leg, requested, cid, exchange_order_id,
                                            note=cause)
        return await self._spot_finalize(leg, requested, cid, cause, exchange_order_id=exchange_order_id)

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        **_fingerprint,
    ) -> ExecutionResult:
        if leg.market == MARKET_PERP:
            try:
                await self._require_multiplier(leg)
            except Exception as exc:
                log.warning("%s: multiplier unavailable during reconciliation: %s", leg.id, exc)
                return ExecutionResult(
                    0.0,
                    None,
                    requested_qty=requested_qty,
                    client_order_id=client_order_id,
                    unknown=True,
                    reject_reason=f"contract multiplier unavailable: {exc}",
                )
        return await self._reconcile(
            leg, requested_qty, client_order_id, "guard recovery",
            exchange_order_id=_fingerprint.get("exchange_order_id"),
        )

    async def _recent_fee_fills(self, key):
        self._fee_fills.prune_expired()
        market, symbol = key
        perp = market == MARKET_PERP
        if perp:
            status, body = await self._fut.signed("GET", "/api/v1/recentFills", {"symbol": symbol})
        else:
            status, body = await self._spot.signed("GET", "/api/v1/hf/fills",
                {"symbol": symbol, "limit": _SPOT_FILL_PAGE_SIZE})
        data = body.get("data") if _ok(status, body) else None
        rows = data if perp else data.get("items") if isinstance(data, dict) else None
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise TransportError("KuCoin commission history unavailable", reject_class=classify(*_code_msg(status, body)))
        grouped = {}
        for row in rows:
            if row.get("symbol") == symbol and row.get("orderId"):
                grouped.setdefault(str(row["orderId"]), []).append(row)
        limit = _RECENT_FUTURES_FILLS if perp else _SPOT_FILL_PAGE_SIZE
        oldest = min((venue_ms(row.get("createdAt")) for row in rows), default=0) if len(rows) >= limit else None
        return grouped, oldest

    async def execution_fees(self, leg, result, *, created_at_ms=None, **_fingerprint):
        order_id = result.exchange_order_id
        if not order_id:
            return result
        perp = leg.market == MARKET_PERP
        multiplier = await self._require_multiplier(leg) if perp else 1
        quantity = exact(result.filled_qty) / exact(multiplier)
        grouped, oldest = await self._fee_fills.get((leg.market, leg.raw_symbol))
        rows = grouped.get(order_id, [])

        def complete(fills):
            if not isinstance(fills, list) or any(not isinstance(row, dict) or not row.get("tradeId")
                    or row.get("symbol") != leg.raw_symbol for row in fills):
                return False
            return (len({str(row["tradeId"]) for row in fills}) == len(fills)
                    and fills_cover_quantity(fills, quantity, quantity_field="size", order_id=order_id))

        covered = complete(rows)
        if not covered and oldest is not None and (
            rows or oldest and created_at_ms is not None and created_at_ms <= oldest
        ):
            api, route = (self._fut, "/api/v1/fills") if perp else (self._spot, "/api/v1/hf/fills")
            params = {"symbol": leg.raw_symbol, "orderId": order_id}
            if not perp:
                params["limit"] = _SPOT_FILL_PAGE_SIZE
            rows, cursors = [], set()
            while True:
                status, body = await api.signed("GET", route, params)
                data = body.get("data") if _ok(status, body) else None
                page = data.get("items") if isinstance(data, dict) else None
                if not isinstance(page, list) or not page:
                    break
                rows.extend(page)
                covered = complete(rows)
                if covered or perp:
                    break
                cursor = str(data.get("lastId") or "")
                if not cursor.isascii() or not cursor.isdecimal() or cursor in cursors:
                    break
                cursors.add(cursor)
                params["lastId"] = cursor
        if not covered:
            return result
        fees = confirmed_fees(rows, amount_field="fee", currency_field="feeCurrency",
                              default_currency=leg.quote_asset if perp else None, zero_currency=leg.quote_asset)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()))
