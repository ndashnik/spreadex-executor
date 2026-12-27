"""Phemex trade adapter (spot + USDT-M PerpetualV2 g-futures), native
MARKET probe-verified 2026-09-19.

Venue shapes:
- One host, but two dialects: spot speaks 10^-8 SCALED INTEGERS (priceEp /
  baseQtyEv / cumFeeEv), g-futures speaks real decimal strings (priceRp /
  orderQtyRq). Envelope: {code, msg, data}; success is code == 0 (integer);
  business rejects arrive under HTTP 200.
- Order create is PUT with QUERY params (/spot/orders/create, /g-orders/create).
  The ack is ASYNCHRONOUS (ordStatus=Created) — the terminal state comes from
  GET /api-data/{spots,g-futures}/orders/by-order-id, which answers by clOrdID
  and is fresh within ~0.4s (probe-verified).
- Spot by-order-id rows carry feeCurrency + cumFeeEv inline (buy fees in the
  BASE coin); g-futures rows carry no fees — they come from
  /api-data/g-futures/trades filtered by order id (USDT).
- Position mode is PER-SYMBOL; prepare_leg switches the symbol to OneWay
  (idempotent, probe-verified) and orders send posSide=Merged. Leverage sign
  picks the margin mode: negative leverageRr = cross, positive = isolated.
- An absent clOrdID returns code 0 + empty rows on by-order-id. After a lost
  placement response this does not prove zero execution; Guard bounds retries.
  The in-flight lists answer 10002 OM_ORDER_NOT_FOUND instead.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import private_order_result
from executor.adapters.quant import (
    confirmed_fees,
    fills_cover_quantity,
    parse_fees,
    parse_leverage,
    parse_nonnegative_quantity,
    zero_fill_reason,
    prepare_order,
    spot_funds,
)
from executor.adapters.rest import NotSentError, PhemexRest, SendFn, TransportError
from executor.adapters.verification import balance_read_error, verify_phemex
from executor.execution import (
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_reject,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.instructions import LegMargin
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.position_diagnostics import position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.phemex")


_SCALE = 10 ** 8  # global spot Ep/Ev scale (all spot symbols, probe-verified)

# Terminal states; Created/New/PartiallyFilled mean the venue is working.
_TERMINAL = {"Filled", "Canceled", "Rejected"}

_CODES: dict[str, RejectClass] = {
    "39100": RejectClass.SIZE_LIMIT,  # min order value check failed (at ORDER price, both markets)
    # TE_NO_ENOUGH_AVAILABLE_BALANCE / ..._INSUFFICIENT_QUOTE_BALANCE
    **dict.fromkeys(("11001", "11106"), RejectClass.INSUFFICIENT_FUNDS),
    "11011": RejectClass.NO_POSITION,  # TE_REDUCE_ONLY_ABORT
    "11150": RejectClass.SYMBOL_REDUCE_ONLY,  # open-interest limit: the symbol accepts reductions only
    # TE_PRICE_TOO_SMALL / TE_PRICE_TOO_LARGE (spot ±10% band)
    **dict.fromkeys(("11052", "11053"), RejectClass.PRICE_LIMIT),
}


def classify(code: Any, msg: str) -> RejectClass:
    return classify_reject(code, msg, _CODES)


def _ok(status: int, body: Any) -> bool:
    return status == 200 and isinstance(body, dict) and str(body.get("code")) == "0"


def _code_msg(status: int, body: Any) -> tuple[str, str]:
    if isinstance(body, dict):
        return str(body.get("code", status)), str(body.get("msg", ""))
    return str(status), str(body)[:200]


def _rows(body: Any) -> list:
    data = body.get("data") if isinstance(body, dict) else None
    if isinstance(data, dict):
        return data.get("rows") or []
    return data if isinstance(data, list) else []


def _to_ev(wire: str) -> int:
    """Exact decimal-string -> 10^-8 scaled integer (no float rounding)."""
    sign = -1 if wire.startswith("-") else 1
    whole, _, frac = wire.lstrip("+-").partition(".")
    frac = (frac + "0" * 8)[:8]
    return sign * (int(whole or "0") * _SCALE + int(frac or "0"))


def _from_ev(value: Any) -> float:
    return int(value or 0) / _SCALE


class PhemexAdapter:
    exchange = "phemex"
    execution_mode = "market"

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 rest: PhemexRest | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._catalogs = catalogs
        self._closing = False
        self._rest = rest or PhemexRest(
            credentials.require("apiKey"), credentials.require("apiSecret"),
            send=send, meter=meter, base=settings.phemex_rest)

    async def close(self) -> None:
        self._closing = True
        await self._rest.close()

    async def verify_credentials(self) -> dict:
        return await verify_phemex(self._rest)

    async def _perp_account(self, leg: LegKey) -> dict:
        status, body = await self._rest.signed("GET", "/g-accounts/accountPositions", {"currency": leg.quote_asset})
        data = body.get("data") if _ok(status, body) else None
        if not isinstance(data, dict) or not isinstance(data.get("positions"), list):
            raise balance_read_error("phemex position query", status, denied=status in (401, 403))
        return data

    async def _perp_positions(self, leg: LegKey) -> list[dict]:
        return [row for row in (await self._perp_account(leg))["positions"] if row.get("symbol") == leg.raw_symbol]

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            active: list[tuple[float, float | None, object]] = []
            for row in await self._perp_positions(leg):
                if row.get("posSide") in {"Long", "Short"}:
                    raise position_mode_error("phemex hedge-mode position requires one-way mode",
                        endpoint="/g-accounts/accountPositions", rows=[row], http_status=200)
                qty = float(row.get("size") or row.get("sizeRq") or 0.0)
                if qty == 0.0:
                    continue
                side = str(row.get("posSide") or "")
                if side == "Merged":
                    order_side = str(row.get("side") or "")
                    if order_side == "Sell":
                        qty = -abs(qty)
                    elif order_side == "Buy":
                        qty = abs(qty)
                    elif qty > 0.0:
                        raise TransportError(
                            "phemex returned an ambiguous merged position side"
                        )
                else:
                    raise TransportError(
                        "phemex returned an ambiguous position side"
                    )
                entry = float(
                    row.get("avgEntryPriceRp")
                    or row.get("avgEntryPrice")
                    or 0.0
                )
                active.append((qty, entry if entry > 0.0 else None, row.get("liquidationPriceRp")))
            if len(active) > 1:
                raise TransportError(
                    "phemex hedge-mode positions cannot be adopted as one leg"
                )
            if not active:
                return PositionSnapshot(0.0, None)
            qty, entry, liquidation = active[0]
            return PositionSnapshot(qty, entry, liquidation_price=parse_liquidation_price(liquidation))

        status, body = await self._rest.signed("GET", "/spot/wallets")
        rows = body.get("data") if _ok(status, body) else None
        if not isinstance(rows, list):
            raise balance_read_error("phemex spot balance", status, denied=status in (401, 403))
        row = next(
            (
                item for item in rows
                if str(item.get("currency") or "").upper()
                == leg.base_asset.upper()
            ),
            None,
        )
        if row is None:
            return PositionSnapshot(0.0, None, 0.0)
        total = _from_ev(row.get("balanceEv"))
        locked = _from_ev(row.get("lockedTradingBalanceEv"))
        return PositionSnapshot(total, None, max(0.0, total - locked))

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        account = (await self._perp_account(leg))["account"]
        return float(account["accountBalanceRv"]) - float(account["totalUsedBalanceRv"])

    # ---- metadata ----

    async def _row(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("phemex adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("phemex adapter is closed")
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
            row = await self._row(leg)
            if leg.market == MARKET_PERP:
                step = float(row.get("qtyStepSize") or 0.0)
                meta = InstrumentMeta(
                    base_asset=row.get("baseCurrency"),
                    quote_asset=row.get("quoteCurrency"),
                    price_tick=float(row.get("tickSize") or 0.0),
                    qty_step=step,
                    min_qty=step,
                    min_notional=float(row.get("minOrderValueRv") or 0.0),
                    min_notional_reduce_only="exempt",
                    # Native MARKET carries no user price. Phemex's matching
                    # engine remains authoritative for a displaced book.
                    buy_price_floor_frac=None,
                    buy_price_cap_frac=None,
                    max_qty=float(row.get("maxOrderQtyRq") or 0.0) or None,
                )
            else:
                meta = InstrumentMeta(
                    base_asset=row.get("baseCurrency"),
                    quote_asset=row.get("quoteCurrency"),
                    price_tick=_from_ev(row.get("quoteTickSizeEv")),
                    qty_step=_from_ev(row.get("baseTickSizeEv")),
                    min_qty=_from_ev(row.get("baseTickSizeEv")),
                    min_notional=_from_ev(row.get("minOrderValueEv")),
                    buy_price_floor_frac=None,
                    # Native MARKET carries no submitted price, so the former
                    # limit-price band cannot reject it locally.
                    buy_price_cap_frac=None,
                    max_qty=_from_ev(row.get("maxBaseOrderSizeEv")) or None,
                )
            return meta
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc


    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    # ---- account setup ----

    async def read_margin(self, leg: LegKey) -> LegMargin | None:
        rows = await self._perp_positions(leg)
        if not rows:
            return None
        if len(rows) != 1 or rows[0].get("posSide") != "Merged":
            raise TransportError("phemex margin settings require one-way mode")
        value = rows[0].get("leverageRr")
        if value in ("0", 0):
            return None
        if isinstance(value, str) and value.startswith("-"):
            return LegMargin("cross", parse_leverage(value[1:]))
        if type(value) is int and value < 0:
            return LegMargin("cross", -value)
        return LegMargin("isolated", parse_leverage(value))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        status, body = await self._rest.signed(
            "PUT", "/g-positions/leverage",
            {"symbol": leg.raw_symbol, "leverageRr": str(leverage if mode == "isolated" else -leverage)})
        if not _ok(status, body):
            raise TransportError("phemex leverage change was refused")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Perp setup: per-symbol OneWay mode (orders send posSide=Merged), then
        leverage — whose SIGN carries the margin mode (negative = cross,
        positive = isolated, Phemex gen2 convention)."""
        if leg.market != MARKET_PERP:
            return None
        warnings: list[str] = []
        try:
            status, resp = await self._rest.signed(
                "PUT", "/g-positions/switch-pos-mode-sync",
                {"symbol": leg.raw_symbol, "targetPosMode": "OneWay"})
            if not _ok(status, resp):
                warnings.append("OneWay mode not set: " + " ".join(_code_msg(status, resp)))
        except NotSentError:
            raise
        except TransportError as exc:
            warnings.append(f"venue unreachable during setup: {exc}")
        if leverage:
            try:
                await self.set_leverage(leg, leverage, mode=margin_mode or "cross")
            except NotSentError:
                raise
            except TransportError as exc:
                warnings.append(f"venue unreachable during setup: {exc}")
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
        requested = float(qty_wire)
        cid = client_order_id or f"pt{uuid.uuid4().hex[:16]}"
        is_perp = leg.market == MARKET_PERP
        if is_perp:
            path = "/g-orders/create"
            params: dict[str, Any] = {
                "symbol": leg.raw_symbol, "clOrdID": cid,
                "side": "Buy" if side == "buy" else "Sell", "posSide": "Merged",
                "ordType": "Market", "orderQtyRq": qty_wire,
            }
            if reduce_only:
                params["reduceOnly"] = "true"
        else:
            path = "/spot/orders/create"
            params = {
                "symbol": leg.raw_symbol, "clOrdID": cid,
                "side": "Buy" if side == "buy" else "Sell",
                "ordType": "Market",
                "qtyType": "ByBase",
                "baseQtyEv": _to_ev(qty_wire),
        }
        try:
            reply = await submit_request(self._rest.signed, "PUT", path, params)
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by clOrdID", leg.id, exc)
            return await self._finalize(leg, requested, cid, None,
                                        note=str(exc))
        if status == 429:
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP 429 {_code_msg(status, resp)[1]}",
                cid,
                reply.retry_after_sec,
            )
        if status in (401, 403):
            return ExecutionResult.rejected(RejectClass.PERMISSION,
                                      f"HTTP {status} {_code_msg(status, resp)[1]}", cid)
        if status >= 500 or not isinstance(resp, dict):
            # 5xx: the venue may have accepted the order before failing to
            # answer — only reconciliation by the clOrdID can tell.
            log.warning("%s place HTTP %s, reconciling by clOrdID", leg.id, status)
            return await self._finalize(leg, requested, cid, None,
                                        note=f"HTTP {status}")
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
        order_id = str((resp.get("data") or {}).get("orderID") or "") or None
        initial = await self._row_result(
            leg, requested, cid, resp.get("data") or {}, order_id,
        )
        if str((resp.get("data") or {}).get("ordStatus")) in _TERMINAL and not initial.unknown:
            return initial
        return await self._finalize(leg, requested, cid, order_id, initial=initial)

    # ---- terminal state (ack is async) + reconciliation ----

    async def _finalize(self, leg: LegKey, requested: float, cid: str,
                        order_id: str | None, note: str | None = None,
                        initial: ExecutionResult | None = None) -> ExecutionResult:
        observed = await private_order_result(self, leg, requested, cid, order_id)
        if observed is not None:
            return observed
        is_perp = leg.market == MARKET_PERP
        path = ("/api-data/g-futures/orders/by-order-id" if is_perp
                else "/api-data/spots/orders/by-order-id")
        params = {"symbol": leg.raw_symbol, "clOrdID": cid}
        last_err: str | None = None
        pending = initial or ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        try:
            status, resp = await self._rest.signed("GET", path, params)
        except TransportError as exc:
            last_err = str(exc)
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        if not _ok(status, resp):
            last_err = " ".join(_code_msg(status, resp))
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        rows = _rows(resp)
        row = rows[0] if rows and isinstance(rows[0], dict) else None
        if row is None:
            last_err = "order not found"
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        terminal = str(row.get("ordStatus")) in _TERMINAL
        current = await self._row_result(leg, requested, cid, row, order_id)
        pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
        if terminal:
            return pending
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")

    async def _row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                          order_id: str | None) -> ExecutionResult:
        is_perp = leg.market == MARKET_PERP
        oid = order_id or str(row.get("orderId") or row.get("orderID") or "") or None
        rcid = str(row.get("clOrdId") or row.get("clOrdID") or cid)
        if str(row.get("ordStatus")) == "Rejected":
            biz = str(row.get("bizError") or "")
            return replace(
                ExecutionResult.rejected(classify(biz, ""), f"rejected: bizError {biz}", rcid),
                exchange_order_id=oid,
            )
        if is_perp:
            filled = parse_nonnegative_quantity(row.get("cumQtyRq"))
            quantity_field = "cumQtyRq"
            value = float(row.get("cumValueRv") or 0.0)
        else:
            filled_ev = parse_nonnegative_quantity(row.get("cumBaseValueEv"))
            filled = (
                filled_ev / _SCALE
                if filled_ev is not None and filled_ev.is_integer()
                else None
            )
            quantity_field = "cumBaseValueEv"
        if filled is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=rcid,
                exchange_order_id=oid, unknown=True,
                reject_reason=f"invalid terminal {quantity_field}",
            )
        if is_perp:
            avg = value / filled if filled > 0 and value > 0 else 0.0
        else:
            # filled rows carry the average in avgPriceEp (avgTransactPriceEp
            # stays 0 there, live-recorded); keep both plus the value fallback
            avg = _from_ev(row.get("avgPriceEp")) or _from_ev(row.get("avgTransactPriceEp"))
            if avg <= 0 and filled > 0:
                quote = _from_ev(row.get("cumQuoteValueEv"))
                avg = quote / filled if quote > 0 else 0.0
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid,
                             reject_reason=zero_fill_reason(row.get("ordStatus")))
        if is_perp:
            fees = parse_fees([row], amount_field="cumFeeRv", currency_field="currency")
        else:
            fees = {coin: amount / _SCALE for coin, amount in
                    parse_fees([row], amount_field="cumFeeEv", currency_field="feeCurrency").items()}
        return ExecutionResult(
            filled_qty=filled, avg_price=avg or None, requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=rcid, exchange_order_id=oid,
        )

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        **_fingerprint,
    ) -> ExecutionResult:
        return await self._finalize(
            leg, requested_qty, client_order_id, _fingerprint.get("exchange_order_id"),
            note="guard recovery",
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        if leg.market != MARKET_PERP:
            status, body = await self._rest.signed("GET", "/api-data/spots/orders/by-order-id",
                {"symbol": leg.raw_symbol, "clOrdID": result.client_order_id})
            rows = _rows(body) if _ok(status, body) else []
            row = next((row for row in rows if str(row.get("orderId") or row.get("orderID")) == result.exchange_order_id
                        and str(row.get("ordStatus")) in _TERMINAL), None)
            if row is None:
                return result
            current = await self._row_result(leg, result.requested_qty, result.client_order_id, row, None)
            fees = confirmed_fees([row], amount_field="cumFeeEv", currency_field="feeCurrency", zero_currency=row.get("feeCurrency"))
            return replace(current, fees=tuple(ExecutionFee(coin, amount / _SCALE) for coin, amount in fees.items()))
        fees = await self._perp_fees(leg, result.exchange_order_id, result.filled_qty)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()))

    async def _perp_fees(self, leg: LegKey, order_id: str | None, filled: float) -> dict[str, float]:
        """g-futures fees come from the trades list (execFeeRv, USDT-settled).
        Missing or partial history uses the configured expense rate."""
        if not order_id:
            return {}
        try:
            status, resp = await self._rest.signed(
                "GET", "/api-data/g-futures/trades", {"symbol": leg.raw_symbol})
        except TransportError:
            log.warning("%s trades unavailable after fill, engine falls back to configured rate",
                        leg.id)
            return {}
        rows = [fill for fill in (_rows(resp) if _ok(status, resp) else [])
                if str(fill.get("orderId") or fill.get("orderID")) == order_id]
        if not fills_cover_quantity(rows, filled, quantity_field="execQtyRq"):
            return {}
        return confirmed_fees(rows, amount_field="execFeeRv", currency_field="currency", default_currency="USDT", zero_currency=leg.quote_asset)
