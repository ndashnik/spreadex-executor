"""Aster trade adapter (V3 API, spot + USDT-M futures), market-order verified.

Venue shapes:
- The API is a Binance clone (endpoints, filters, error codes — a real -4164
  was recorded live) but auth is EIP-712 by the API wallet (AsterRest). Native
  ``MARKET`` carries no price or time-in-force; ``RESULT`` normally returns its
  terminal result. An unexpected non-terminal acknowledgement is reconciled by
  its client order id before the adapter returns.
- Fills: the order row carries executedQty/avgPrice; per-coin fees need
  userTrades (spot buys charged in the BASE coin, Binance-spot style).
- Market orders use their dedicated ``MARKET_LOT_SIZE`` grid and the venue
  evaluates their minimum notional at the current mark price.
- Spot gateway quirk: a GET carrying Content-Type with no body → HTML 500
  (handled in AsterRest, not here).
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from executor.adapters.binance import (
    BINANCE_COMPATIBLE_CODES,
    classify_binance_compatible,
    never_accepted,
    position_risk_liquidation_prices,
)
from executor.adapters.credentials import MARGIN_MODES, TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import private_order_result
from executor.adapters.quant import (
    confirmed_fees,
    fills_cover_quantity,
    last_fill_time,
    market_lot_filter,
    parse_fees,
    parse_leverage,
    parse_margin_settings,
    parse_nonnegative_quantity,
    zero_fill_reason,
    positive_filter_value,
    prepare_order,
    spot_funds,
    spot_market_min_notional,
)
from executor.adapters.rest import NotSentError, SendFn, TransportError
from executor.adapters.verification import balance_read_error, verify_aster
from executor.budget import VenueBudget
from executor.capacity import add_qty
from executor.execution import (
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
    SETUP_ERROR_POSITION_MODE_MISMATCH,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    preserve_execution_evidence,
    submission_http_error,
)
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.observability import diagnostic_output, record_timing
from executor.position_diagnostics import position_mode_error, report_position_refusal
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.adapters.evm import AsterRest
    from executor.budget import Meter
    from executor.instructions import LegMargin

log = logging.getLogger("executor.adapters.aster")

_TERMINAL = {"FILLED", "EXPIRED", "CANCELED", "REJECTED"}
_POSITION_LIMIT_CODE = -5018
_CODES = {**BINANCE_COMPATIBLE_CODES, str(_POSITION_LIMIT_CODE): RejectClass.POSITION_LIMIT}


@dataclass(slots=True)
class _RiskObservation:
    read_started: float
    values: tuple[float, float, float] | None = None  # signed base, mark, leverage-tier cap


def _record_position_limit(observation, leg, side, qty, client_order_id, submitted, status, body):
    with diagnostic_output():
        outcome = "other"
        if 400 <= status < 500 and _code(body) == _POSITION_LIMIT_CODE:
            outcome = f"rejected_{abs(_POSITION_LIMIT_CODE)}"
        elif status == 200 and isinstance(body, dict) and body.get("orderId"):
            outcome = "accepted"
        fields = {}
        if observation is not None:
            prior_qty, mark, cap = observation.values
            after_qty = prior_qty + (qty if side == "buy" else -qty)
            projected = abs(after_qty) * mark
            if math.isfinite(projected):
                fields.update(sample_age_ms=(submitted - observation.read_started) * 1000,
                              signed_position_qty=prior_qty, mark_price=mark, max_notional=cap,
                              projected_notional=projected,
                              predicted_over_limit=abs(after_qty) > abs(prior_qty) and projected > cap)
        record_timing("aster_position_limit_observation", submitted, client_order_id=client_order_id,
                      leg=leg.id, status=status, outcome=outcome, force=True, **fields)


def classify(code: Any, msg: str) -> RejectClass:
    return classify_binance_compatible(code, msg, _CODES)


def _position_time(value: object) -> int | None:
    if value is None or value == "":
        return None
    if type(value) is not int and not (isinstance(value, str) and value.isascii() and value.isdecimal()):
        raise TransportError("aster position time must be an integer")
    stamp = int(value)
    if stamp < 0:
        raise TransportError("aster position time must be nonnegative")
    return stamp or None


class AsterAdapter:
    exchange = "aster"
    execution_mode = "market"

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 spot_rest: AsterRest | None = None,
                 fut_rest: AsterRest | None = None, send: SendFn | None = None, meter: Meter | None = None) -> None:
        from executor.adapters.evm import AsterRest

        self._catalogs = catalogs
        self._closing = False
        self.user_address = credentials.require("userAddress")
        self._signer_address = credentials.require("signerAddress")
        signer_private_key = credentials.require("signerPrivateKey")
        self._spot = spot_rest or AsterRest(
            settings.aster_rest_spot, self._signer_address, signer_private_key, send=send, meter=meter)
        self._fut = fut_rest or AsterRest(
            settings.aster_rest_fut, self._signer_address, signer_private_key, send=send, meter=meter)
        self._position_batches: dict[tuple[str, str], asyncio.Task] = {}
        self._position_tasks: set[asyncio.Task] = set()
        self._risk_observations: dict[str, _RiskObservation] = {}
        self._orders_in_flight: Counter[str] = Counter()
        self._asset_mode_lock = asyncio.Lock()
        self._asset_mode: tuple[float, bool] | None = None
        # market -> (expiry, rows by symbol): exchangeInfo has no symbol filter,
        # so the whole catalog is fetched once per TTL, not per leg.

    async def close(self) -> None:
        self._closing = True
        tasks = tuple(self._position_tasks)
        try:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            try:
                await self._spot.close()
            finally:
                await self._fut.close()

    async def verify_credentials(self) -> dict:
        return await verify_aster(self._spot, self._fut, self.user_address, self._signer_address)

    def _rest(self, leg: LegKey) -> AsterRest:
        return self._fut if leg.market == MARKET_PERP else self._spot

    def _order_path(self, leg: LegKey) -> str:
        return "/fapi/v3/order" if leg.market == MARKET_PERP else "/api/v3/order"

    def _trades_path(self, leg: LegKey) -> str:
        return "/fapi/v3/userTrades" if leg.market == MARKET_PERP else "/api/v3/userTrades"

    async def _position_risk(self):
        return await self._fut.signed("GET", "/fapi/v3/positionRisk")

    async def _position_response(self, market: str):
        """Batch readers arriving before HTTP starts; never reuse an older read.

        A later reader has a later position/journal token, so joining an HTTP
        request already in flight would violate its freshness guarantee.
        Protective reads retain their own budget class.
        """
        if self._closing:
            raise TransportError("aster adapter is closed")
        key = market, VenueBudget.current_work()
        task = self._position_batches.get(key)
        if task is None:
            async def read():
                del self._position_batches[key]
                if market == MARKET_PERP:
                    return await self._position_risk()
                return await self._spot.signed("GET", "/api/v3/account")

            def finished(task):
                self._position_tasks.discard(task)
                if self._position_batches.get(key) is task:
                    del self._position_batches[key]
                if not task.cancelled():
                    task.exception()  # all readers may have been cancelled

            task = asyncio.create_task(read())
            self._position_batches[key] = task
            self._position_tasks.add(task)
            task.add_done_callback(finished)
        response = await asyncio.shield(task)
        if self._closing:
            raise TransportError("aster adapter is closed")
        return response

    async def liquidation_prices(self, quantities: Mapping[str, float]) -> dict[str, float]:
        status, body = await self._position_risk()
        return position_risk_liquidation_prices(status, body, quantities)

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            # Each read only fills its own observation. A newer read or an
            # intervening order can detach it while the response is in flight.
            observation = _RiskObservation(time.perf_counter())
            if not self._orders_in_flight[leg.raw_symbol]:
                self._risk_observations[leg.raw_symbol] = observation
        status, body = await self._position_response(leg.market)
        if leg.market == MARKET_PERP:
            # A complete account response includes flat symbols as well.
            if status != 200 or not isinstance(body, list) or any(not isinstance(row, dict) for row in body):
                raise TransportError(f"aster positionRisk failed: HTTP {status}")
            rows = [row for row in body if row.get("symbol") == leg.raw_symbol]
            if not rows:
                raise TransportError("aster account response omitted the requested position")
            if any(row.get("positionSide") in {"LONG", "SHORT"} for row in rows):
                raise position_mode_error("aster hedge-mode position requires one-way mode",
                    endpoint="/fapi/v3/positionRisk", rows=rows, http_status=status)
            if len(rows) != 1 or rows[0].get("positionSide") != "BOTH":
                raise TransportError("aster account response has ambiguous position data")
            row = rows[0]
            value = row.get("positionAmt")
            try:
                if value is None or isinstance(value, bool):
                    raise ValueError("missing quantity")
                qty = float(value)
                if not math.isfinite(qty):
                    raise ValueError("nonfinite quantity")
            except (TypeError, ValueError, OverflowError) as exc:
                raise TransportError("aster position quantity is invalid") from exc
            value = row.get("entryPrice")
            entry = None if value is None or value == "" else parse_nonnegative_quantity(value)
            if entry is None and value is not None and value != "":
                raise TransportError("aster position entry price is invalid")
            snapshot = PositionSnapshot(qty, entry if qty and entry else None,
                                        source_time_ms=_position_time(row.get("updateTime")))
            with diagnostic_output():
                mark = parse_nonnegative_quantity(row.get("markPrice"))
                cap = parse_nonnegative_quantity(row.get("maxNotionalValue"))
                if mark and cap:
                    observation.values = qty, mark, cap
            return snapshot

        balances = body.get("balances") if isinstance(body, dict) else None
        if (status != 200 or not isinstance(balances, list)
                or any(not isinstance(item, dict) or not isinstance(item.get("asset"), str)
                       or not item["asset"] or item["asset"] != item["asset"].strip() for item in balances)):
            raise balance_read_error("aster spot balance", status,
                                     denied=classify(_code(body), "") is RejectClass.PERMISSION)
        rows = [item for item in balances if item["asset"].upper() == leg.base_asset.upper()]
        source_time_ms = _position_time(body.get("updateTime"))
        if len(rows) > 1:
            raise TransportError("aster account response has ambiguous balance rows")
        if not rows:
            return PositionSnapshot(0.0, None, 0.0, source_time_ms=source_time_ms)
        row = rows[0]
        available = parse_nonnegative_quantity(row.get("free"))
        locked = parse_nonnegative_quantity(row.get("locked"))
        if available is None or locked is None:
            raise TransportError("aster spot balance quantity is invalid")
        total = add_qty(available, locked)
        return PositionSnapshot(total, None, available, source_time_ms=source_time_ms)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        status, rows = await self._fut.signed("GET", "/fapi/v3/balance")
        if status != 200 or not isinstance(rows, list):
            raise TransportError(f"aster futures balance failed: HTTP {status}", reject_class=classify(_code(rows), ""))
        return next((row["availableBalance"] for row in rows if row["asset"] == leg.quote_asset), 0)

    # ---- metadata ----

    async def _row(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("aster adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("aster adapter is closed")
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


    async def _fut_meta(self, leg: LegKey) -> InstrumentMeta:
        row = await self._row(leg)
        filters = {f["filterType"]: f for f in row["filters"]}
        lot, price = market_lot_filter(filters), filters.get("PRICE_FILTER", {})
        return InstrumentMeta(
            base_asset=row.get("baseAsset"),
            quote_asset=row.get("quoteAsset"),
            price_tick=float(price.get("tickSize", 0) or 0),
            qty_step=float(lot.get("stepSize", 0) or 0),
            min_qty=float(lot.get("minQty", 0) or 0),
            min_notional=float(filters.get("MIN_NOTIONAL", {}).get("notional", 0) or 0),
            min_notional_reduce_only="exempt",
            # Native MARKET carries no price. Aster's matching-engine market
            # protection remains authoritative for a displaced book.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=positive_filter_value(lot, "maxQty"),
        )

    async def _spot_meta(self, leg: LegKey) -> InstrumentMeta:
        row = await self._row(leg)
        filters = {f["filterType"]: f for f in row["filters"]}
        lot, price = market_lot_filter(filters), filters.get("PRICE_FILTER", {})
        return InstrumentMeta(
            base_asset=row.get("baseAsset"),
            quote_asset=row.get("quoteAsset"),
            price_tick=float(price.get("tickSize", 0) or 0),
            qty_step=float(lot.get("stepSize", 0) or 0),
            min_qty=float(lot.get("minQty", 0) or 0),
            min_notional=spot_market_min_notional(filters),
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=positive_filter_value(lot, "maxQty"),
        )

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    # ---- account setup ----

    async def account_margin_modes(self, requested: str, *, max_age: float) -> tuple[str, ...] | None:
        # Both asset modes allow cross. Only isolated needs the private read.
        if requested != "isolated":
            return None
        async with self._asset_mode_lock:
            now = time.monotonic()
            if self._asset_mode is None or now - self._asset_mode[0] >= max_age:
                status, body = await self._fut.signed("GET", "/fapi/v3/multiAssetsMargin")
                multi_assets = body.get("multiAssetsMargin") if isinstance(body, dict) else None
                if status != 200 or type(multi_assets) is not bool:
                    raise TransportError("aster asset mode is not confirmed",
                                         diagnostic_code=submission_http_error(status, body))
                if self._asset_mode is None or self._asset_mode[0] <= now:
                    self._asset_mode = now, multi_assets
            return ("cross",) if self._asset_mode[1] else MARGIN_MODES

    async def read_margin(self, leg: LegKey) -> LegMargin:
        if leg.market != MARKET_PERP:
            raise ValueError("margin settings require a perpetual instrument")
        status, body = await self._position_response(MARKET_PERP)
        if status != 200 or not isinstance(body, list) or any(not isinstance(row, dict) for row in body):
            raise TransportError("aster position configuration is not confirmed")
        rows = [row for row in body if row.get("symbol") == leg.raw_symbol]
        if len(rows) != 1 or rows[0].get("positionSide") != "BOTH":
            raise TransportError("aster one-way position configuration is missing or ambiguous")
        return parse_margin_settings(rows[0])

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        """Change this symbol's leverage only; margin/position mode stay untouched."""
        if leg.market != MARKET_PERP:
            raise ValueError("leverage requires a perpetual instrument")
        if type(leverage) is not int or leverage <= 0:
            raise ValueError("leverage must be a positive integer")
        status, body = await self._fut.signed(
            "POST", "/fapi/v3/leverage", {"symbol": leg.raw_symbol, "leverage": leverage})
        if status != 200:
            diagnostic = submission_http_error(status, body)
            raise TransportError(f"aster leverage not set: {diagnostic}", diagnostic_code=diagnostic)
        if (not isinstance(body, dict) or body.get("symbol") != leg.raw_symbol
                or parse_leverage(body.get("leverage")) != leverage):
            raise TransportError("aster leverage not confirmed by venue response", diagnostic_code="invalid_response:200")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Perp account setup on Binance-clone endpoints: one-way mode, margin
        type and leverage. A diagnostic return means setup was not confirmed."""
        if leg.market != MARKET_PERP:
            return None
        stage = "position_mode"
        try:
            status, body = await self._fut.signed("GET", "/fapi/v3/positionSide/dual")
            if status != 200 or not isinstance(body, dict):
                return f"position mode unknown: {_code_msg(body)}"
            dual_side = body.get("dualSidePosition")
            if type(dual_side) is not bool:
                return f"position mode unknown: {_code_msg(body)}"
            if dual_side:
                status, body = await self._fut.signed(
                    "POST", "/fapi/v3/positionSide/dual", {"dualSidePosition": "false"})
                if status != 200 or _code(body) != 200:
                    report_position_refusal(self, leg, position_mode_error(
                        "aster one-way setup refused", source="setup", check="mode_change_refused",
                        endpoint="/fapi/v3/positionSide/dual", rows=[{"dualSidePosition": dual_side}],
                        http_status=status, venue_code=_code(body)), source="setup")
                    return (
                        f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: one-way mode not set: "
                        f"{_code_msg(body)}"
                    )
            if margin_mode:
                stage = "margin_type"
                margin_type = "ISOLATED" if margin_mode == "isolated" else "CROSSED"
                status, body = await self._fut.signed(
                    "POST", "/fapi/v3/marginType", {"symbol": leg.raw_symbol, "marginType": margin_type})
                code = _code(body)
                if code == -4168:  # isolated margin is unavailable in Multi-Assets mode
                    self._asset_mode = time.monotonic(), True
                    return f"{SETUP_ERROR_MARGIN_MODE_UNAVAILABLE}: margin type not set: {_code_msg(body)}"
                if (
                    code != -4046  # -4046 = already set
                    and (status != 200 or code != 200)
                ):
                    return f"margin type not set: {_code_msg(body)}"
            if leverage is not None:
                stage = "leverage"
                await self.set_leverage(leg, leverage, mode=margin_mode or "cross")
        except NotSentError:
            raise
        except TransportError as exc:
            detail = exc.diagnostic_code or f"transport:{type(exc.__cause__ or exc).__name__}"
            return f"venue setup not confirmed at {stage}: {detail}"
        return None

    # ---- orders ----

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                        client_order_id: str | None = None, reduce_only: bool = False,
                        slippage_pct: float | None = None,
                        margin: LegMargin | None = None) -> ExecutionResult:
        meta = await self._meta_or_none(leg)
        qty_wire, _price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only)
        if local_reject is not None:
            return local_reject
        requested = float(qty_wire)  # what actually went on the wire, post-quantization
        params: dict[str, Any] = {
            "symbol": leg.raw_symbol,
            "side": side.upper(),
            "type": "MARKET",
            "quantity": qty_wire,
            "newOrderRespType": "RESULT",
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        if reduce_only and leg.market == MARKET_PERP:
            params["reduceOnly"] = "true"  # one-way mode; spot has no such flag
        observation = None
        if leg.market == MARKET_PERP:
            self._orders_in_flight[leg.raw_symbol] += 1
            observation = self._risk_observations.pop(leg.raw_symbol, None)
            if observation is not None and observation.values is None:
                observation = None  # a read completing after submit cannot predict this order
        submitted = time.perf_counter()
        try:
            reply = await submit_request(
                self._rest(leg).signed,
                "POST", self._order_path(leg), params,
            )
            status, body = reply
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            failure = f"transport:{type(exc.__cause__ or exc).__name__}"
            log.warning("%s place %s, reconciling by client id", leg.id, failure)
            return await self._finalize(leg, requested, client_order_id, None,
                                        note=failure, submission_error=failure)
        finally:
            if leg.market == MARKET_PERP:
                self._orders_in_flight[leg.raw_symbol] -= 1
                if not self._orders_in_flight[leg.raw_symbol]:
                    del self._orders_in_flight[leg.raw_symbol]
        if leg.market == MARKET_PERP and not reduce_only:
            _record_position_limit(observation, leg, side, requested, client_order_id, submitted, status, body)
        if status in (418, 429):
            msg = body.get("msg", "") if isinstance(body, dict) else ""
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP {status} {msg}",
                client_order_id,
                reply.retry_after_sec,
            )
        if status >= 500 or not isinstance(body, dict):
            # 5xx: the venue may have accepted the order before failing to answer —
            # only reconciliation by clientOrderId can tell (a reject here would
            # let balancing double the leg).
            log.warning("%s place HTTP %s, reconciling by client id", leg.id, status)
            return await self._finalize(leg, requested, client_order_id, None,
                                        note=f"HTTP {status}",
                                        submission_error=(submission_http_error(status, body) if status >= 500
                                                          else f"invalid_response:{status}"))
        if status != 200:
            code, msg = _code(body), body.get("msg", "")
            reject_class = classify(code, msg)
            if reject_class is RejectClass.POSITION_MODE:
                report_position_refusal(self, leg, position_mode_error(
                    "aster order position side mismatch", source="order", check="order_position_side_mismatch",
                    endpoint=self._order_path(leg), rows=[params], http_status=status, venue_code=code),
                    source="order", client_order_id=client_order_id)
            return ExecutionResult.rejected(
                reject_class,
                f"{code} {msg}".strip(),
                client_order_id,
                reply.retry_after_sec
                if reject_class is RejectClass.RATE_LIMIT else None,
            )
        # RESULT is terminal for a market order. Preserve the order-id recovery
        # path for a delayed venue acknowledgement rather than guessing a fill.
        order_id = body.get("orderId")
        initial = await self._build_result(leg, requested, body, include_fees=False)
        if initial.unknown:
            initial = replace(initial, submission_error="invalid_response:200")
        if (body.get("status") or "").upper() in _TERMINAL:
            return initial
        return await self._finalize(leg, requested, client_order_id, order_id, initial=initial)

    async def _finalize(self, leg: LegKey, requested: float, client_order_id: str | None,
                        order_id: Any | None, note: str | None = None,
                        initial: ExecutionResult | None = None,
                        submission_error: str | None = None,
                        created_at_ms: int | None = None) -> ExecutionResult:
        """Read the current order state once; Guard owns retries.

        A missing order remains unresolved, including after a lost placement,
        until Guard's lookup shows its attempt is past the absence horizon."""
        observed = await private_order_result(self, leg, requested, client_order_id)
        if observed is not None:
            return replace(observed, submission_error=observed.submission_error or submission_error)
        if client_order_id is None and order_id is None:
            return replace(
                initial or ExecutionResult(0.0, None, requested_qty=requested),
                unknown=True, reject_class=None, reject_reason=note or "no id to reconcile with",
                submission_error=(initial.submission_error if initial is not None else None) or submission_error,
            )
        params: dict[str, Any] = {"symbol": leg.raw_symbol}
        if order_id is not None:
            params["orderId"] = order_id
        else:
            params["origClientOrderId"] = client_order_id
        last_err: str | None = None
        pending = initial or ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=client_order_id,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        pending = replace(pending, submission_error=pending.submission_error or submission_error)
        try:
            status, body = await self._rest(leg).signed("GET", self._order_path(leg), params)
        except TransportError as exc:
            last_err = f"transport:{type(exc.__cause__ or exc).__name__}"
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        if status == 200 and isinstance(body, dict) and "orderId" in body:
            terminal = (body.get("status") or "").upper() in _TERMINAL
            current = await self._build_result(leg, requested, body, include_fees=False)
            pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
            if terminal:
                return pending
            last_err = f"status {body.get('status')}"
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        last_err = f"HTTP {status} {_code_msg(body)}"
        if never_accepted(status, body, created_at_ms):
            return replace(pending, unknown=False, reject_reason=f"never accepted ({last_err})")
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")

    async def _build_result(self, leg: LegKey, requested: float, row: dict, *, include_fees: bool = False) -> ExecutionResult:
        order_id = _oid(row.get("orderId"))
        cid = row.get("clientOrderId")
        executed = parse_nonnegative_quantity(row.get("executedQty"))
        if executed is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=cid,
                exchange_order_id=order_id, unknown=True,
                reject_reason="invalid terminal executedQty",
            )
        if executed <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=cid, exchange_order_id=order_id,
                             reject_reason=zero_fill_reason(row.get("status")))
        # The order row has avgPrice, but per-coin fees live in userTrades —
        # prefer it for both (Binance pattern), fall back to avgPrice.
        avg: float | None = float(row.get("avgPrice") or 0.0) or None
        fees: dict[str, float] = {}
        if include_fees or avg is None:
            try:
                st, trades = await self._rest(leg).signed(
                    "GET", self._trades_path(leg), {"symbol": leg.raw_symbol, "orderId": row["orderId"]})
                if st == 200 and isinstance(trades, list) and fills_cover_quantity(trades, executed):
                    fees = parse_fees(trades, amount_field="commission", currency_field="commissionAsset")
                    total_q = sum(float(t["qty"]) for t in trades)
                    if total_q > 0:
                        avg = sum(float(t["price"]) * float(t["qty"]) for t in trades) / total_q

            except (TransportError, KeyError, TypeError, ValueError, OverflowError):
                fees = {}
                log.warning("%s userTrades unavailable after fill, using order avgPrice", leg.id)
        # A futures order row has no fill time; ACCOUNT_UPDATE dates the
        # position by it, so the stream or the trades supply it.
        return ExecutionResult(
            filled_qty=executed, avg_price=avg, requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=cid, exchange_order_id=order_id,
            needs_fill_time=leg.market == MARKET_PERP,
        )

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        *,
        created_at_ms: int | None = None,
        **_fingerprint,
    ) -> ExecutionResult:
        return await self._finalize(
            leg, requested_qty, client_order_id, _fingerprint.get("exchange_order_id"),
            note="guard recovery", created_at_ms=created_at_ms,
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        status, trades = await self._rest(leg).signed("GET", self._trades_path(leg),
            {"symbol": leg.raw_symbol, "orderId": result.exchange_order_id})
        if status != 200 or not isinstance(trades, list) or not fills_cover_quantity(trades, result.filled_qty, order_id=result.exchange_order_id):
            return result
        fees = confirmed_fees(trades, amount_field="commission", currency_field="commissionAsset", zero_currency=leg.quote_asset)
        stamp = result.filled_at_ms or last_fill_time(trades)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            filled_at_ms=stamp, needs_fill_time=result.needs_fill_time and stamp is None)


def _code(body: Any) -> int | None:
    try:
        return int(body.get("code")) if isinstance(body, dict) else None
    except (TypeError, ValueError):
        return None


def _code_msg(body: Any) -> str:
    if isinstance(body, dict):
        return f"{body.get('code')} {body.get('msg', '')}".strip()
    return str(body)[:200]


def _oid(order_id: Any) -> str | None:
    return str(order_id) if order_id is not None else None
