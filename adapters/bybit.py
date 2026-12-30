"""Bybit trade adapter (spot + linear perps via V5), native MARKET.
USDT execution was probe-verified 2026-09-19; quote identity comes from the catalog.

Venue shapes:
- One host, one endpoint family for both markets: POST /v5/order/create with
  category=spot|linear. Envelope: HTTP 200 + {retCode, retMsg, result};
  success is retCode == 0 — business rejects arrive under HTTP 200.
- The create ack is ASYNCHRONOUS (orderId/orderLinkId only) — the terminal
  state comes from GET /v5/order/realtime, falling back to /v5/order/history
  (Bitget/Aster/KuCoin-futures pattern).
- Account is UTA 2.0: spot and linear share one unified account. Setup uses
  its existing account-wide margin mode and configures leverage per symbol.
- qty is BASE units on both markets (no contract multiplier), one-way mode
  positionIdx=0 on linear; reduceOnly on closes.
- orderLinkId is the reconciliation key; a lost place request is resolved by
  querying realtime+history by orderLinkId. Empty lists leave the outcome
  unresolved until terminal evidence arrives; repeated absence is not zero.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import private_order_result
from executor.adapters.quant import (
    fills_cover_quantity,
    parse_nonnegative_quantity,
    parse_position_leverage,
    positive_filter_value,
    prepare_order,
    spot_funds,
)
from executor.adapters.rest import BybitRest, NotSentError, SendFn, TransportError
from executor.adapters.verification import verify_bybit
from executor.capacity import add_qty
from executor.common.public_errors import ACCOUNT_MARGIN_UNSUPPORTED
from executor.execution import (
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    UnsupportedAccountMargin,
    classify_reject,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.instructions import LegMargin, PositionLeverage
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.position_diagnostics import diagnostic_name, position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.bybit")

_EXECUTION_MAX_PAGES = 12
_ACCOUNT_MODES = {"REGULAR_MARGIN": "cross", "ISOLATED_MARGIN": "isolated", "PORTFOLIO_MARGIN": None}

# Market-order terminal states; New/PartiallyFilled mean the venue is still working.
TERMINAL_ORDER_STATUSES = frozenset({"Filled", "PartiallyFilledCanceled", "Cancelled", "Rejected", "Deactivated"})

_CODES: dict[str, RejectClass] = {
    **dict.fromkeys(("10003", "10004", "10005", "10010", "33004"), RejectClass.PERMISSION),  # key/sign/permission/IP/expired
    **dict.fromkeys(("429", "10006", "10018"), RejectClass.RATE_LIMIT),
    **dict.fromkeys(("110007", "170131"), RejectClass.INSUFFICIENT_FUNDS),
    # "orderQty will be truncated to zero": nothing is left to reduce, because
    # the position is smaller or other reduce-only orders already hold it.
    "110017": RejectClass.NO_POSITION,
    **dict.fromkeys(("110094", "170193", "170194"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys(("170136", "170140"), RejectClass.SIZE_LIMIT),  # documented lower qty/value bounds
}
# 10001 is Bybit's generic parameter error; only this wording names the mode.
_POSITION_MODE_TEXT = "position idx not match position mode"


def classify(code: Any, msg: str) -> RejectClass:
    if str(code or "") == "10001" and _POSITION_MODE_TEXT in (msg or "").lower():
        return RejectClass.POSITION_MODE
    return classify_reject(code, msg, _CODES)


def _ok(status: int, body: Any) -> bool:
    return status == 200 and isinstance(body, dict) and str(body.get("retCode")) == "0"


def _code_msg(status: int, body: Any) -> tuple[str, str]:
    if isinstance(body, dict):
        return str(body.get("retCode", status)), str(body.get("retMsg", ""))
    return str(status), str(body)[:200]


def _first_row(body: Any) -> dict | None:
    rows = ((body.get("result") or {}).get("list") or []) if isinstance(body, dict) else []
    return rows[0] if rows and isinstance(rows[0], dict) else None


def bybit_liquidation_price(value: object) -> float | None:
    # V5 explicitly returns an empty string for an unquoted threshold.
    return 0.0 if value == "" else parse_liquidation_price(value)


class BybitAdapter:
    exchange = "bybit"
    execution_mode = "market"

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 rest: BybitRest | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._rest = rest or BybitRest(
            credentials.require("apiKey"), credentials.require("apiSecret"),
            send=send, meter=meter, base=settings.bybit_rest)
        self._catalogs = catalogs
        self._closing = False
        self._mode_lock = asyncio.Lock()
        self._mode_refresh: object | None = None
        self._account_mode: str | None = None
        self._mode_read_at: float | None = None

    async def close(self) -> None:
        self._closing = True
        await self._rest.close()

    async def verify_credentials(self) -> dict:
        return await verify_bybit(self._rest)

    @staticmethod
    def _category(leg: LegKey) -> str:
        return "linear" if leg.market == MARKET_PERP else "spot"

    async def _linear_positions(self, leg: LegKey) -> tuple[list[dict], int | None]:
        status, body = await self._rest.signed(
            "GET", "/v5/position/list", {"category": "linear", "symbol": leg.raw_symbol})
        result = body.get("result") if _ok(status, body) else None
        rows = result.get("list") if isinstance(result, dict) else None
        if not isinstance(rows, list):
            raise TransportError(f"bybit position query failed: HTTP {status}",
                                 reject_class=classify(*_code_msg(status, body)))
        response_ms = body.get("time")
        return rows, response_ms if type(response_ms) is int and response_ms > 0 else None

    async def _wallet(self, coin: str) -> dict:
        status, body = await self._rest.signed(
            "GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED", "coin": coin})
        account = _first_row(body) if _ok(status, body) else None
        if account is None:
            raise TransportError(f"bybit wallet balance failed: HTTP {status}",
                                 reject_class=classify(*_code_msg(status, body)))
        return account

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            rows, response_ms = await self._linear_positions(leg)
            positions: list[tuple[float, float | None, object]] = []
            if any(str(row.get("positionIdx")) in {"1", "2"} for row in rows):
                raise position_mode_error("bybit hedge-mode position requires one-way mode",
                    endpoint="/v5/position/list", rows=rows, http_status=200)
            stamp = max((int(row.get("updatedTime") or 0) for row in rows), default=0) or None
            for row in rows:
                qty = float(row.get("size") or 0.0)
                if qty <= 0.0:
                    continue
                side = str(row.get("side") or "")
                if side not in {"Buy", "Sell"}:
                    raise TransportError("bybit returned an ambiguous position side")
                entry = float(row.get("avgPrice") or 0.0)
                positions.append((
                    qty if side == "Buy" else -qty,
                    entry if entry > 0.0 else None,
                    row.get("liqPrice"),
                ))
            if len(positions) > 1:
                raise TransportError(
                    "bybit hedge-mode positions cannot be adopted as one leg"
                )
            if not positions:
                return PositionSnapshot(0.0, None, source_time_ms=stamp)
            qty, entry, liquidation = positions[0]
            return PositionSnapshot(qty, entry, source_time_ms=stamp,
                                    liquidation_price=bybit_liquidation_price(liquidation),
                                    liquidation_stamp=response_ms)

        account = await self._wallet(leg.base_asset)
        row = next(
            (
                item for item in (account.get("coin") or [])
                if str(item.get("coin") or "").upper()
                == leg.base_asset.upper()
            ),
            None,
        )
        if row is None:
            return PositionSnapshot(0.0, None, 0.0)
        total = max(
            0.0,
            add_qty(float(row.get("walletBalance") or 0.0),
                    -float(row.get("spotBorrow") or 0.0)),
        )
        available = max(0.0, add_qty(total, -float(row.get("locked") or 0.0)))
        return PositionSnapshot(total, None, available)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        account = await self._wallet(leg.quote_asset)
        if account["totalAvailableBalance"] != "":
            return account["totalAvailableBalance"]
        # Isolated margin has no account-wide amount: the coin itself is spent.
        coin = next((row for row in account["coin"] if row["coin"] == leg.quote_asset), None)
        return 0 if coin is None else float(coin["walletBalance"]) - sum(
            float(coin[used] or 0) for used in ("totalPositionIM", "totalOrderIM", "locked", "bonus"))

    # ---- metadata ----

    async def _row(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("bybit adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("bybit adapter is closed")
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
        row = await self._row(leg)
        try:
            lot, price_filter = row.get("lotSizeFilter") or {}, row.get("priceFilter") or {}
            if leg.market == MARKET_PERP:
                return InstrumentMeta(
                    price_tick=float(price_filter.get("tickSize") or 0.0),
                    qty_step=float(lot.get("qtyStep") or 0.0),
                    min_qty=float(lot.get("minOrderQty") or 0.0),
                    min_notional=float(lot.get("minNotionalValue") or 0.0),
                    min_notional_reduce_only="exempt",
                    buy_price_floor_frac=None,
                    buy_price_cap_frac=None,
                    max_qty=positive_filter_value(lot, "maxMktOrderQty"),
                    base_asset=row.get("baseCoin"),
                    quote_asset=row.get("quoteCoin"),
                )
            return InstrumentMeta(
                price_tick=float(price_filter.get("tickSize") or 0.0),
                qty_step=float(lot.get("basePrecision") or 0.0),
                min_qty=float(lot.get("minOrderQty") or 0.0),
                min_notional=float(lot.get("minOrderAmt") or 0.0),
                buy_price_floor_frac=None,
                buy_price_cap_frac=None,
                max_qty=positive_filter_value(lot, "maxMarketOrderQty"),
                base_asset=row.get("baseCoin"),
                quote_asset=row.get("quoteCoin"),
            )
        except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    # ---- account setup ----

    async def _read_account_mode(self) -> str:
        status, body = await self._rest.signed("GET", "/v5/account/info")
        account = body.get("result") if _ok(status, body) else None
        mode = account.get("marginMode") if isinstance(account, dict) else None
        if not isinstance(mode, str) or mode not in _ACCOUNT_MODES:
            raise TransportError("bybit account margin mode is unconfirmed",
                                 reject_class=classify(*_code_msg(status, body)))
        return mode

    async def refresh_account_margin(self, interval: float) -> float:
        """Never hold the entry lock while refreshing another pair's account."""
        now = time.monotonic()
        if self._mode_read_at is not None and now < self._mode_read_at + interval:
            return self._mode_read_at + interval
        if self._mode_lock.locked() or self._mode_refresh is not None:
            return now + interval
        self._mode_refresh = token = object()
        try:
            mode = await self._read_account_mode()
            if self._mode_refresh is token:
                self._account_mode = mode
                self._mode_read_at = now
        finally:
            if self._mode_refresh is token:
                self._mode_refresh = None
        return now + interval

    async def account_margin_mode(self, *, max_age: float = 0) -> str:
        requested = time.monotonic()
        if self._mode_read_at is None or requested - self._mode_read_at >= max_age:
            async with self._mode_lock:
                now = time.monotonic()
                # Fresh checks can share only a read begun after their request.
                cutoff = now - max_age if max_age else requested
                if self._mode_read_at is None or self._mode_read_at <= cutoff:
                    # Supersede older reads even on failure, keeping a known
                    # conflict visible to a peer already awaiting dispatch.
                    self._mode_refresh = None
                    self._mode_read_at = None
                    self._account_mode = await self._read_account_mode()
                    self._mode_read_at = now
        current = _ACCOUNT_MODES[self._account_mode]
        if current is None:
            raise UnsupportedAccountMargin
        return current

    def opening_margin_refusal(self, leg: LegKey, margin: LegMargin | None) -> str | None:
        """Check the latest observation before changing leverage or placing an order."""
        if leg.market != MARKET_PERP:
            return None
        if self._account_mode is None:
            # A replacement adapter has no confirmation from the previous lease.
            return SETUP_ERROR_MARGIN_MODE_UNAVAILABLE
        mode = _ACCOUNT_MODES[self._account_mode]
        if mode is None:
            return ACCOUNT_MARGIN_UNSUPPORTED
        if margin is not None and margin.mode != mode:
            return SETUP_ERROR_MARGIN_MODE_UNAVAILABLE
        return None

    async def read_margin(self, leg: LegKey) -> PositionLeverage:
        mode = await self.account_margin_mode()
        rows, _ = await self._linear_positions(leg)
        matching = [row for row in rows if isinstance(row, dict) and row.get("symbol") == leg.raw_symbol]
        if len(matching) != 1 or str(matching[0].get("positionIdx")) != "0":
            raise TransportError("bybit margin settings require one matching one-way position")
        return PositionLeverage(mode, parse_position_leverage(matching[0].get("leverage")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        value = str(leverage)
        status, body = await self._rest.signed(
            "POST", "/v5/position/set-leverage",
            body={"category": "linear", "symbol": leg.raw_symbol, "buyLeverage": value, "sellLeverage": value})
        code, message = _code_msg(status, body)
        if status == 200 and code in {"0", "110043"}:
            return
        reason = classify(code, message)
        if status != 200 or reason is RejectClass.RATE_LIMIT:
            raise TransportError("bybit leverage change is unavailable", reject_class=reason)
        raise ValueError("bybit leverage change was refused")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Set linear leverage in the account's current margin mode."""
        if leg.market != MARKET_PERP or (margin_mode is None and leverage is None):
            return None
        try:
            mode = await self.account_margin_mode()
            if margin_mode is not None and margin_mode != mode:
                return f"{SETUP_ERROR_MARGIN_MODE_UNAVAILABLE}: bybit uses the account-wide margin mode"
            if leverage:
                await self.set_leverage(leg, leverage, mode=mode)
        except UnsupportedAccountMargin:
            return f"{SETUP_ERROR_MARGIN_MODE_UNAVAILABLE}: bybit portfolio margin"
        except NotSentError:
            raise
        except ValueError as exc:
            return str(exc)
        except TransportError as exc:
            return f"venue unreachable during setup: {exc}"
        return None

    # ---- orders ----

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                          client_order_id: str | None = None,
                          reduce_only: bool = False,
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
        category = self._category(leg)
        body: dict[str, Any] = {
            "category": category, "symbol": leg.raw_symbol,
            "side": "Buy" if side == "buy" else "Sell",
            "orderType": "Market", "qty": qty_wire, "orderLinkId": cid,
        }
        if category == "spot" and side == "buy":
            # V5 market buys otherwise interpret qty as quote currency. The
            # engine is base-sized on every venue, so keep that unit explicit.
            body["marketUnit"] = "baseCoin"
        if category == "linear":
            body["positionIdx"] = 0  # one-way mode (UTA 2.0 default, probe-verified)
            if reduce_only:
                body["reduceOnly"] = True
        try:
            reply = await submit_request(
                self._rest.signed, "POST", "/v5/order/create", body=body,
            )
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by orderLinkId", leg.id, exc)
            return await self._finalize(leg, requested, cid, None,
                                        note=str(exc))
        if status in (403, 429):
            # 403 is the WAF rate-limit ban, not an auth failure.
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP {status} {_code_msg(status, resp)[1]}",
                cid,
                reply.retry_after_sec,
            )
        if status >= 500 or not isinstance(resp, dict):
            # 5xx: the venue may have accepted the order before failing to
            # answer — only reconciliation by the orderLinkId can tell.
            log.warning("%s place HTTP %s, reconciling by orderLinkId", leg.id, status)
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
        order_id = str((resp.get("result") or {}).get("orderId") or "") or None
        return await self._finalize(leg, requested, cid, order_id)

    # ---- terminal state (ack is async) + reconciliation ----

    async def _finalize(self, leg: LegKey, requested: float, cid: str,
                        order_id: str | None, note: str | None = None) -> ExecutionResult:
        observed = await private_order_result(self, leg, requested, cid, order_id)
        if observed is not None:
            return observed
        category = self._category(leg)
        params = {"category": category, "symbol": leg.raw_symbol}
        if order_id:
            params["orderId"] = order_id
        else:
            params["orderLinkId"] = cid
        last_err: str | None = None
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        for path in ("/v5/order/realtime", "/v5/order/history"):
            try:
                status, resp = await self._rest.signed("GET", path, params)
            except TransportError as exc:
                last_err = str(exc)
                continue
            if not _ok(status, resp):
                last_err = " ".join(_code_msg(status, resp))
                continue
            row = _first_row(resp)
            if row is None:
                last_err = "order not found"
                continue
            terminal = str(row.get("orderStatus")) in TERMINAL_ORDER_STATUSES
            current = await self._row_result(leg, requested, cid, row, order_id)
            pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
            if terminal:
                return pending
            last_err = current.reject_reason or "order is not terminal"
            break
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")

    async def _row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                          order_id: str | None) -> ExecutionResult:
        oid = order_id or str(row.get("orderId") or "") or None
        rcid = str(row.get("orderLinkId") or cid)
        price_limited = row.get("rejectReason") == "EC_ReachMarketPriceLimit"
        if str(row.get("orderStatus")) == "Rejected":
            return replace(
                ExecutionResult.rejected(classify(None, str(row.get("rejectReason") or "")),
                                         "market_price_limit" if price_limited else f"rejected: {row.get('rejectReason')}", rcid),
                exchange_order_id=oid,
            )
        filled = parse_nonnegative_quantity(row.get("cumExecQty"))
        if filled is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=rcid,
                exchange_order_id=oid, unknown=True,
                reject_reason="invalid terminal cumExecQty",
            )
        if filled <= 0:
            reason = None
            if price_limited:
                reason = "market_price_limit"
            elif str(row.get("orderStatus")) in TERMINAL_ORDER_STATUSES:
                reason = " ".join(f"{key}={value}" for key in ("orderStatus", "cancelType", "rejectReason")
                                  if (value := diagnostic_name(row.get(key))))
            return ExecutionResult(0.0, None, requested_qty=requested,
                                   client_order_id=rcid, exchange_order_id=oid, reject_reason=reason)
        avg = float(row.get("avgPrice") or 0.0)
        if avg <= 0:
            value = float(row.get("cumExecValue") or 0.0)
            avg = value / filled if value > 0 else 0.0
        fees, filled_at = {}, None
        cumulative = row.get("cumFeeDetail")
        if isinstance(cumulative, dict) and cumulative:
            amounts = {coin: parse_nonnegative_quantity(amount) for coin, amount in cumulative.items()}
            if all(isinstance(coin, str) and coin and amount is not None for coin, amount in amounts.items()):
                fees = amounts
        return ExecutionResult(
            filled_qty=filled, avg_price=avg or None, requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=rcid, exchange_order_id=oid,
            filled_at_ms=filled_at,
            needs_fill_time=filled_at is None,
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        fees, stamp = await self._executions(leg, result.exchange_order_id, result.filled_qty)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
                       filled_at_ms=stamp or result.filled_at_ms)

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

    async def _executions(self, leg: LegKey, order_id: str | None, filled_qty: float) -> tuple[dict[str, float], int | None]:
        """Fees and the last actual fill time from the existing execution read.

        Order updatedTime may describe a later cancellation. A publication
        fence requires timestamps covering every fill, including fee-free ones.
        """
        if not order_id:
            return {}, None
        fees: dict[str, float] = {}
        params = {"category": self._category(leg), "symbol": leg.raw_symbol, "orderId": order_id}
        rows, cursors, executions = [], set(), set()
        for _ in range(_EXECUTION_MAX_PAGES):
            try:
                status, resp = await self._rest.signed("GET", "/v5/execution/list", params)
            except TransportError:
                log.warning("%s executions unavailable after fill", leg.id)
                return {}, None
            page = (resp.get("result") or {}) if _ok(status, resp) else {}
            batch = page.get("list")
            if not isinstance(batch, list):
                return {}, None
            for fill in batch:
                execution_id = fill.get("execId")
                if execution_id and execution_id in executions:
                    continue
                if execution_id:
                    executions.add(execution_id)
                rows.append(fill)
            if fills_cover_quantity(rows, filled_qty, quantity_field="execQty", order_id=order_id):
                break
            cursor = page.get("nextPageCursor")
            if not cursor or cursor in cursors:
                return {}, None
            cursors.add(cursor)
            params = {**params, "cursor": cursor}
        else:
            return {}, None
        latest = 0
        times_known = bool(rows)
        fees_known = True
        for fill in rows:
            qty = parse_nonnegative_quantity(fill.get("execQty"))
            if qty is not None and qty > 0:
                try:
                    stamp = int(fill.get("execTime") or 0)
                except (TypeError, ValueError):
                    stamp = 0
                times_known = times_known and stamp > 0
                latest = max(latest, stamp)
            fee = parse_nonnegative_quantity(fill.get("execFee"))
            if fee is None:
                fees_known = False
                continue
            coin = fill.get("feeCurrency") or ""
            if not coin:
                # Linear fees use the instrument's settlement quote. Spot
                # needs the venue's explicit currency (buy/sell may differ).
                if self._category(leg) != "linear" or not leg.quote_asset:
                    fees_known = False
                    continue
                coin = leg.quote_asset
            fees[coin] = add_qty(fees.get(coin, 0.0), fee)
        return fees if fees_known else {}, latest if times_known else None
