"""Binance trade adapter (spot + USDT-M futures), market-order verified.

Venue shapes:
- Spot MARKET placement with newOrderRespType=FULL is synchronously terminal and
  carries fills[] with per-fill commission/commissionAsset (buy fees arrive in
  the BASE coin).
- Futures MARKET placement with newOrderRespType=RESULT is synchronously terminal but
  may carry no avgPrice and never any fee. The account stream usually
  supplies both; Guard resolves an incomplete result by client id.
- One-way position mode is the project standard: positionSide is omitted and
  closes send reduceOnly=true (exempt from min-notional on this venue).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import bind_private_terminal_qty, private_order_result
from executor.adapters.quant import (
    confirmed_fees,
    fills_cover_quantity,
    last_fill_time,
    parse_fees,
    parse_leverage,
    parse_margin_settings,
    parse_nonnegative_quantity,
    zero_fill_reason,
    prepare_order,
    spot_funds,
)
from executor.adapters.rest import (
    REQUEST_LIFETIME_SEC,
    BinanceRest,
    NotSentError,
    SendFn,
    TransportError,
)
from executor.adapters.verification import verify_binance
from executor.capacity import add_qty
from executor.execution import (
    SETUP_ERROR_POSITION_MODE_MISMATCH,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_reject_text,
    classify_size_reject_text,
    parse_liquidation_price,
    preserve_execution_evidence,
    submission_http_error,
)
from executor.models import MARKET_PERP, LegKey
from executor.position_control import BINANCE_INSTRUMENT_TTL_SEC, BinanceExchangeInfo
from executor.position_diagnostics import position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter
    from executor.instructions import LegMargin

log = logging.getLogger("executor.adapters.binance")

_TERMINAL = {"FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"}
# Binance-protocol venues keep every order with a fill queryable. A dispatch
# sends its order within three request lifetimes of the attempt's journal (the
# POST, a clock resync after -1021 and the retried POST), and no request can
# arrive after its lifetime. An order still unknown after that never executed.
_ORDER_DOES_NOT_EXIST = -2013
_ABSENCE_PROOF_MS = 3 * REQUEST_LIFETIME_SEC * 1000


def position_risk_liquidation_prices(status: int, rows: object, quantities: Mapping[str, float],
                                     *, allow_zero: bool = False) -> dict[str, float]:
    """Only read prices for watched positions whose signed size still agrees."""
    if status != 200 or not isinstance(rows, list):
        raise TransportError("account position risk is unavailable")
    prices: dict[str, float] = {}
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or not isinstance(symbol := row.get("symbol"), str) or symbol not in quantities:
            continue
        if symbol in seen:
            prices.pop(symbol, None)
            continue
        seen.add(symbol)
        qty = row.get("positionAmt")
        if row.get("positionSide") != "BOTH" or isinstance(qty, bool):
            continue
        try:
            if float(qty) != quantities[symbol]:
                continue
        except (TypeError, ValueError, OverflowError):
            continue
        if (price := parse_liquidation_price(row.get("liquidationPrice"), allow_zero=allow_zero)) is not None:
            prices[symbol] = price
    return prices


def never_accepted(status: int, body: Any, created_at_ms: int | None) -> bool:
    """The venue's proof that the attempt journaled at ``created_at_ms`` never executed."""
    return (created_at_ms is not None and status == 400 and isinstance(body, dict)
            and body.get("code") == _ORDER_DOES_NOT_EXIST
            and time.time() * 1000 - created_at_ms >= _ABSENCE_PROOF_MS)


BINANCE_COMPATIBLE_CODES = {
    **dict.fromkeys(("-4164", "-4004"), RejectClass.SIZE_LIMIT),  # notional/minQty below the venue minimum
    **dict.fromkeys(("-4003", "-4005", "-1111"), RejectClass.SIZE_INVALID),
    **dict.fromkeys(("-4016", "-4131"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys(("-2018", "-2019"), RejectClass.INSUFFICIENT_FUNDS),
    # -4118 is what USDT-M answers a reduce-only order with nothing to reduce
    # (live-recorded 2026-07-27); -2022 is the spot/Aster wording; -2024 means
    # the position is smaller than the order.
    **dict.fromkeys(("-2022", "-4118", "-2024"), RejectClass.NO_POSITION),
    **dict.fromkeys(("-2014", "-2015", "-1022", "-1021", "-1002"), RejectClass.PERMISSION),
    "-4061": RejectClass.POSITION_MODE,  # order position side does not match the account mode
    "-1015": RejectClass.RATE_LIMIT,
    "-4141": RejectClass.VENUE_UNAVAILABLE,
}
_CODES = {
    **BINANCE_COMPATIBLE_CODES,
    "-2027": RejectClass.POSITION_LIMIT,
    "-4411": RejectClass.PERMISSION,  # TradFi-Perps agreement requires account holder action.
}


def classify(code: Any, msg: str) -> RejectClass:
    return classify_binance_compatible(code, msg, _CODES)


def classify_binance_compatible(code: Any, msg: str, codes: Mapping[str, RejectClass]) -> RejectClass:
    """Only ambiguous replies need wording checks beyond the venue's code table."""
    code = str(code if code is not None else "").strip()
    if (known := codes.get(code)) is not None:
        return known
    text = (msg or "").lower()
    if code == "-1013":
        if "percent_price" in text or "price_filter" in text:
            return RejectClass.PRICE_LIMIT
        # NOTIONAL can also have a maximum, and LOT_SIZE is two-sided. Only a
        # message that proves the lower bound may become the user-facing
        # order_below_minimum stop.
        return classify_size_reject_text(text) or RejectClass.SIZE_INVALID
    if code == "-2010" and "insufficient" in text:
        return RejectClass.INSUFFICIENT_FUNDS
    # The legacy -4106 response is otherwise ambiguous, so require the exact
    # risk-control wording recorded from Binance before exposing this verdict.
    # This condition permits closing an existing position but rejects every
    # new entry for the affected symbol.
    if (
        code == "-4106"
        and "symbol is under position risk control" in text
        and "reduce-only" in text
    ):
        return RejectClass.SYMBOL_REDUCE_ONLY
    if "market is closed" in text:
        return RejectClass.VENUE_UNAVAILABLE
    return classify_reject_text(msg)


class BinanceAdapter:
    exchange = "binance"
    execution_mode = "market"
    instrument_refresh_interval_sec = BINANCE_INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 exchange_info: BinanceExchangeInfo | None = None,
                 spot_rest: BinanceRest | None = None,
                 fut_rest: BinanceRest | None = None, send: SendFn | None = None, meter: Meter | None = None) -> None:
        api_key = credentials.require("apiKey")
        api_secret = credentials.require("apiSecret")
        self._spot = spot_rest or BinanceRest(
            settings.binance_rest_spot, api_key, api_secret, send=send, meter=meter)
        self._fut = fut_rest or BinanceRest(
            settings.binance_rest_fut, api_key, api_secret, send=send, meter=meter)
        self._exchange_info = exchange_info
        self._closing = False

    async def close(self) -> None:
        self._closing = True
        await self._spot.close()
        await self._fut.close()

    async def verify_credentials(self) -> dict:
        return await verify_binance(self._spot, self._fut)

    def _rest(self, leg: LegKey) -> BinanceRest:
        return self._fut if leg.market == MARKET_PERP else self._spot

    async def _position_risk(self, symbol: str | None = None):
        return await self._fut.signed("GET", "/fapi/v3/positionRisk", {"symbol": symbol} if symbol else {})

    async def liquidation_prices(self, quantities: Mapping[str, float]) -> dict[str, float]:
        status, body = await self._position_risk()
        return position_risk_liquidation_prices(status, body, quantities, allow_zero=True)

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            status, body = await self._position_risk(leg.raw_symbol)
            if status != 200 or not isinstance(body, list):
                raise TransportError(
                    f"binance positionRisk failed: HTTP {status}",
                    reject_class=classify(body.get("code"), str(body.get("msg", ""))) if isinstance(body, dict) else None,
                )
            rows = [
                item
                for item in body
                if item.get("symbol") == leg.raw_symbol
            ]
            active = [
                row for row in rows
                if float(row.get("positionAmt") or 0.0) != 0.0
            ]
            if any(row.get("positionSide") in {"LONG", "SHORT"} for row in rows):
                raise position_mode_error("binance hedge-mode position requires one-way mode",
                    endpoint="/fapi/v3/positionRisk", rows=rows, http_status=status)
            if len(active) > 1:
                raise TransportError(
                    "binance hedge-mode positions cannot be adopted as one leg"
                )
            if not active:
                return PositionSnapshot(0.0, None, source_time_ms=max((int(row.get("updateTime") or 0) for row in rows), default=0) or None)
            row = active[0]
            qty = float(row["positionAmt"])
            entry = float(row.get("entryPrice") or 0.0)
            return PositionSnapshot(qty, entry if qty and entry > 0.0 else None, source_time_ms=int(row.get("updateTime") or 0) or None)

        status, body = await self._spot.signed("GET", "/api/v3/account")
        balances = body.get("balances") if isinstance(body, dict) else None
        row = next(
            (
                item for item in (balances or [])
                if str(item.get("asset") or "").upper()
                == leg.base_asset.upper()
            ),
            None,
        )
        if status != 200 or not isinstance(balances, list):
            raise TransportError(f"binance spot balance failed: HTTP {status}",
                                 reject_class=classify(body.get("code"), str(body.get("msg", ""))) if isinstance(body, dict) else None)
        if row is None:
            return PositionSnapshot(0.0, None, 0.0, source_time_ms=int(body.get("updateTime") or 0) or None)
        available = float(row.get("free") or 0.0)
        total = add_qty(available, float(row.get("locked") or 0.0))
        return PositionSnapshot(total, None, available, source_time_ms=int(body.get("updateTime") or 0) or None)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        status, rows = await self._fut.signed("GET", "/fapi/v3/balance")
        if status != 200 or not isinstance(rows, list):
            raise TransportError(f"binance futures balance failed: HTTP {status}",
                                 reject_class=classify(rows.get("code"), str(rows.get("msg", ""))) if isinstance(rows, dict) else None)
        return next((row["availableBalance"] for row in rows if row["asset"] == leg.quote_asset), 0)

    # ---- metadata ----

    async def refresh_instruments(self, legs: Iterable[LegKey]) -> None:
        await asyncio.gather(*(self._instrument(leg, max_age=self.instrument_refresh_interval_sec) for leg in legs))

    async def _instrument(self, leg: LegKey, *, max_age: float | None = None) -> InstrumentMeta:
        if self._closing:
            raise TransportError("Binance adapter is closed")
        if self._exchange_info is None:
            raise TransportError("Binance public exchangeInfo is not configured")
        try:
            value = await self._exchange_info.instrument(leg.market, leg.raw_symbol, max_age=max_age)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("Binance adapter is closed")
        return value

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        return await self._instrument(leg)

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    # ---- account setup ----

    async def read_margin(self, leg: LegKey) -> LegMargin:
        if leg.market != MARKET_PERP:
            raise ValueError("margin settings require a perpetual instrument")
        status, body = await self._fut.signed("GET", "/fapi/v1/symbolConfig", {"symbol": leg.raw_symbol})
        if status != 200 or not isinstance(body, list) or any(not isinstance(row, dict) for row in body):
            raise TransportError("binance symbol configuration is not confirmed")
        rows = [row for row in body if row.get("symbol") == leg.raw_symbol]
        if len(rows) != 1:
            raise TransportError("binance symbol configuration is missing or ambiguous")
        return parse_margin_settings(rows[0])

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        """Change this symbol's leverage only; margin/position mode stay untouched."""
        if leg.market != MARKET_PERP:
            raise ValueError("leverage requires a perpetual instrument")
        if type(leverage) is not int or leverage <= 0:
            raise ValueError("leverage must be a positive integer")
        status, body = await self._fut.signed(
            "POST", "/fapi/v1/leverage", {"symbol": leg.raw_symbol, "leverage": leverage})
        if status != 200:
            diagnostic = submission_http_error(status, body)
            raise TransportError(f"binance leverage not set: {diagnostic}", diagnostic_code=diagnostic)
        if (not isinstance(body, dict) or body.get("symbol") != leg.raw_symbol
                or parse_leverage(body.get("leverage")) != leverage):
            raise TransportError("binance leverage not confirmed by venue response", diagnostic_code="invalid_response:200")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Perp account setup: one-way mode, margin type and leverage.

        A diagnostic return means the requested setup was not confirmed.
        """
        if leg.market != MARKET_PERP:
            return None
        warnings: list[str] = []
        stage = "position_mode"
        try:
            status, body = await self._fut.signed("GET", "/fapi/v1/positionSide/dual")
            if status != 200 or not isinstance(body, dict):
                code = body.get("code") if isinstance(body, dict) else f"HTTP {status}"
                message = body.get("msg", "") if isinstance(body, dict) else ""
                return f"position mode unknown: {code} {message}".strip()
            dual_side = body.get("dualSidePosition")
            if dual_side is True:
                status, body = await self._fut.signed(
                    "POST", "/fapi/v1/positionSide/dual", {"dualSidePosition": "false"})
                if status != 200:
                    code = body.get("code") if isinstance(body, dict) else f"HTTP {status}"
                    message = body.get("msg", "") if isinstance(body, dict) else ""
                    return (
                        f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: one-way mode not set: "
                        f"{code} {message}"
                    ).strip()
            elif dual_side is not False:
                return "position mode unknown"
            if margin_mode:
                stage = "margin_type"
                margin_type = "ISOLATED" if margin_mode == "isolated" else "CROSSED"
                status, body = await self._fut.signed(
                    "POST", "/fapi/v1/marginType", {"symbol": leg.raw_symbol, "marginType": margin_type})
                if status != 200 and body.get("code") != -4046:  # -4046 = already set
                    warnings.append(f"margin type not set: {body.get('code')} {body.get('msg', '')}")
            if leverage is not None:
                stage = "leverage"
                await self.set_leverage(leg, leverage, mode=margin_mode or "cross")
        except NotSentError:
            raise
        except TransportError as exc:
            detail = exc.diagnostic_code or f"transport:{type(exc.__cause__ or exc).__name__}"
            warnings.append(f"venue setup not confirmed at {stage}: {detail}")
        return "; ".join(warnings) or None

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
        futures = leg.market == MARKET_PERP
        params: dict[str, Any] = {
            "symbol": leg.raw_symbol,
            "side": side.upper(),
            "type": "MARKET",
            "quantity": qty_wire,
            "newOrderRespType": "RESULT" if futures else "FULL",
        }
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        if futures and reduce_only:
            params["reduceOnly"] = "true"  # one-way mode; exempt from min-notional here
        path = "/fapi/v1/order" if futures else "/api/v3/order"
        try:
            reply = await submit_request(self._rest(leg).signed, "POST", path, params)
            status, body = reply
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            failure = f"transport:{type(exc.__cause__ or exc).__name__}"
            log.warning("%s place %s, reconciling by client id", leg.id, failure)
            return await self._reconcile(leg, requested, client_order_id, failure,
                                         submission_error=failure)
        if status == 200:
            if not futures:
                return await self._parse_spot(requested, body)
            result = self._parse_fut(requested, body)
            # Even an unpriced terminal RESULT fixes the cumulative fill.
            if result.unknown and result.needs_fill_time:
                bind_private_terminal_qty(self, result.filled_qty)
            return result
        if status >= 500:
            # Binance documents 5xx as "execution status UNKNOWN — it may have
            # succeeded". Treating it as a reject would let balancing double the
            # leg; only the venue can say whether the order exists.
            log.warning("%s place HTTP %s, reconciling by client id", leg.id, status)
            return await self._reconcile(leg, requested, client_order_id, f"HTTP {status}",
                                         submission_error=submission_http_error(status, body))
        return self._reject(status, body, client_order_id, reply.retry_after_sec)

    def _reject(
        self,
        status: int,
        body: Any,
        client_order_id: str | None,
        retry_after_sec: float | None = None,
    ) -> ExecutionResult:
        if status in (418, 429):
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP {status}",
                client_order_id,
                retry_after_sec,
            )
        code = body.get("code") if isinstance(body, dict) else None
        msg = body.get("msg", "") if isinstance(body, dict) else str(body)[:200]
        reject_class = classify(code, msg)
        return ExecutionResult.rejected(
            reject_class,
            f"{code} {msg}".strip(),
            client_order_id,
            retry_after_sec if reject_class is RejectClass.RATE_LIMIT else None,
        )

    async def _parse_spot(self, requested: float, body: dict) -> ExecutionResult:
        order_id = str(body.get("orderId", "")) or None
        cid = body.get("clientOrderId")
        terminal = str(body.get("status") or "").upper() in _TERMINAL
        executed = parse_nonnegative_quantity(body.get("executedQty"))
        if executed is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=cid,
                exchange_order_id=order_id, unknown=True,
                reject_reason="invalid executedQty",
            )
        quote = float(body.get("cummulativeQuoteQty") or 0.0)
        fees: dict[str, float] = {}
        fills = body.get("fills")
        if isinstance(fills, list) and fills_cover_quantity(fills, executed):
            fees = parse_fees(fills, amount_field="commission", currency_field="commissionAsset")
        return ExecutionResult(
            filled_qty=executed,
            avg_price=(quote / executed) if executed > 0 else None,
            requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=cid,
            exchange_order_id=order_id,
            unknown=not terminal,
            reject_reason=zero_fill_reason(body.get("status"), executed) if terminal else "spot order is not terminal",
            # The matching time of a placed order; an order query's updateTime
            # may be a later expiry, not a fill the balance reflects.
            filled_at_ms=int(body.get("transactTime") or 0) or None,
        )

    def _parse_fut(self, requested: float, body: dict) -> ExecutionResult:
        order_id = str(body.get("orderId", "")) or None
        cid = body.get("clientOrderId")
        terminal = str(body.get("status") or "").upper() in _TERMINAL
        executed = parse_nonnegative_quantity(body.get("executedQty"))
        if executed is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=cid,
                exchange_order_id=order_id, unknown=True,
                reject_reason="invalid executedQty",
            )
        avg = float(body.get("avgPrice") or 0.0) or None
        if terminal and executed > 0 and avg is not None:
            return ExecutionResult(executed, avg, requested_qty=requested,
                client_order_id=cid, exchange_order_id=order_id, needs_fill_time=True)
        # Preserve cumulative size even when the price is still missing.
        # The account stream or Guard's addressed lookup can complete it.
        return ExecutionResult(
            executed, avg if executed > 0 else None, requested_qty=requested,
            client_order_id=cid, exchange_order_id=order_id,
            unknown=not terminal or executed > 0,
            reject_reason=(zero_fill_reason(body.get("status")) if terminal and not executed
                           else "futures order price is not in the reply"),
            needs_fill_time=terminal and executed > 0,
        )

    async def _reconcile(self, leg: LegKey, requested: float,
                         client_order_id: str | None, cause: str, *,
                         submission_error: str | None = None,
                         created_at_ms: int | None = None) -> ExecutionResult:
        """The place request may or may not have reached the venue — ask it.

        A missing order stays unresolved unless its attempt is past the
        absence horizon: only Guard's lookup knows when that attempt began.
        """
        observed = await private_order_result(self, leg, requested, client_order_id)
        if observed is not None:
            return replace(observed, submission_error=observed.submission_error or submission_error)
        if not client_order_id:
            return ExecutionResult(0.0, None, requested_qty=requested, unknown=True,
                             reject_reason=f"transport error without client id: {cause}",
                             submission_error=submission_error)
        futures = leg.market == MARKET_PERP
        path = "/fapi/v1/order" if futures else "/api/v3/order"
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=client_order_id, unknown=True,
            submission_error=submission_error,
        )
        last_err = cause
        try:
            status, body = await self._rest(leg).signed(
                "GET", path, {"symbol": leg.raw_symbol, "origClientOrderId": client_order_id})
        except TransportError as exc:
            last_err = f"transport:{type(exc.__cause__ or exc).__name__}"
            return replace(
                pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
            )
        if status != 200 or not isinstance(body, dict) or "orderId" not in body:
            last_err = submission_http_error(status, body)
            if never_accepted(status, body, created_at_ms):
                return replace(pending, unknown=False, reject_reason=f"never accepted ({last_err})")
            return replace(
                pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
            )
        current = self._parse_fut(requested, body) if futures else await self._parse_spot(requested, body)
        pending = preserve_execution_evidence(pending, replace(current, client_order_id=client_order_id))
        if str(body.get("status") or "").upper() not in _TERMINAL:
            last_err = "order is not terminal"
            return replace(
                pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
            )
        return pending

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        *,
        created_at_ms: int | None = None,
        **_fingerprint,
    ) -> ExecutionResult:
        return await self._reconcile(
            leg, requested_qty, client_order_id, "guard recovery", created_at_ms=created_at_ms,
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        futures = leg.market == MARKET_PERP
        status, trades = await (self._fut if futures else self._spot).signed(
            "GET", "/fapi/v1/userTrades" if futures else "/api/v3/myTrades",
            {"symbol": leg.raw_symbol, "orderId": result.exchange_order_id})
        if status != 200 or not isinstance(trades, list) or not fills_cover_quantity(trades, result.filled_qty, order_id=result.exchange_order_id):
            return result
        fees = confirmed_fees(trades, amount_field="commission", currency_field="commissionAsset", zero_currency=leg.quote_asset)
        stamp = result.filled_at_ms or last_fill_time(trades)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            filled_at_ms=stamp, needs_fill_time=result.needs_fill_time and stamp is None)
