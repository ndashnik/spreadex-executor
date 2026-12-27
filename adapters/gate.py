"""Gate trade adapter (API v4, spot + USDT perpetuals).

Native MARKET on spot was probe-verified 2026-09-19. Gate Futures uses the
official native market wire form (price=0 + tif=ioc); its live round-trip
awaits a funded futures wallet.

Venue shapes:
- Placement answers HTTP 201 with a SYNCHRONOUS TERMINAL order object on both
  markets (spot status closed/cancelled, futures status finished) — no polling.
- Spot carries avg_deal_price + fee/fee_currency inline (buy fees in the BASE
  coin); futures carries fill_price (avg) but fees need my_trades.
- Futures size is SIGNED CONTRACTS (quanto_multiplier base units each, DOGE=10)
  — the adapter owns the base↔contracts conversion and fails closed when the
  multiplier is unavailable (a wrong guess would missize a real order). A
  contract with enable_decimal trades fractions down to order_size_min (BTW:
  0.1 of 100); every request opts in to decimal sizes (`GATE_DECIMAL_SIZE`),
  without which Gate truncates them to whole contracts.
- client id = the `text` field, must carry a "t-" prefix on the wire; queries
  accept it back, so reconciliation is a GET by text (404 label
  CLIENT_ID_NOT_FOUND / ORDER_NOT_FOUND leave the outcome unresolved).
- Rejects are string LABELS, not numeric codes (INVALID_PARAM_VALUE with the
  reason in the message, BALANCE_NOT_ENOUGH, INSUFFICIENT_AVAILABLE,
  INCREASE_POSITION for reduce-only on an empty position — all live-recorded).
- Spot BUY is quote-sized for native MARKET; its product metadata separately
  gives maximum base amount and maximum quote budget for market orders.
- Futures express native MARKET as price=0 with tif=ioc — Gate's required
  market wire encoding, not a user-supplied IOC price bound.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace
from fractions import Fraction
from functools import partial
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import (
    bind_private_contract_multiplier,
    private_order_result,
)
from executor.adapters.quant import (
    confirmed_fees,
    fills_cover_quantity,
    market_buy_quote,
    parse_fees,
    parse_leverage,
    parse_nonnegative_quantity,
    zero_fill_reason,
    positive_filter_value,
    prepare_order,
    spot_funds,
    to_wire,
)
from executor.adapters.rest import GateRest, NotSentError, SendFn, TransportError
from executor.adapters.verification import _raise_if_unavailable, verify_gate
from executor.capacity import add_qty, exact, scale_qty
from executor.execution import (
    SETUP_ERROR_POSITION_MODE_MISMATCH,
    SYMBOL_NOT_WHITELISTED,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_reject,
    parse_liquidation_price,
    preserve_execution_evidence,
    submission_http_error,
)
from executor.instructions import LegMargin
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, MARKET_SPOT, LegKey
from executor.position_diagnostics import position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.gate")

_HISTORY_MAX_PAGES = 12  # Bounded pagination of completed-order history, never retries.
_HISTORY_PAGE_SIZE = 100  # Gate's supported page size for both order histories.
_FUT = "/api/v4/futures/usdt"
# Gate values a base-sized MARKET sale independently of our slippage
# estimate. Leave 0.5% above its quote minimum when sizing the portion.
_SPOT_SELL_MIN_BUFFER_PCT = 0.5

_CODES: dict[str, RejectClass] = {
    **dict.fromkeys(("INVALID_KEY", "INVALID_SIGNATURE", "SIGNATURE_MISMATCH", "IP_FORBIDDEN",
                     "FORBIDDEN", "MISSING_REQUIRED_HEADER", "INVALID_CREDENTIALS", "KEY_EXPIRED",
                     "READ_ONLY", "ACCOUNT_LOCKED"), RejectClass.PERMISSION),
    **dict.fromkeys(("BALANCE_NOT_ENOUGH", "INSUFFICIENT_AVAILABLE", "MARGIN_NOT_ENOUGH",
                     "MARGIN_BALANCE_NOT_ENOUGH"), RejectClass.INSUFFICIENT_FUNDS),
    **dict.fromkeys(("INCREASE_POSITION", "POSITION_EMPTY", "POSITION_NOT_FOUND",
                     "REDUCE_EXCEEDED"), RejectClass.NO_POSITION),
    "POSITION_DUAL_MODE": RejectClass.POSITION_MODE,
    **dict.fromkeys(("PRICE_TOO_DEVIATED", "INVALID_PRICE"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys(("AMOUNT_TOO_LITTLE", "QUANTITY_NOT_ENOUGH", "SIZE_TOO_SMALL"), RejectClass.SIZE_LIMIT),
    **dict.fromkeys(("AMOUNT_TOO_MUCH", "SIZE_TOO_LARGE", "INVALID_PRECISION"), RejectClass.SIZE_INVALID),
    **dict.fromkeys(("SERVER_ERROR", "TOO_BUSY", "CONTRACT_IN_DELISTING", "TRADE_RESTRICTED",
                     "TRADING_SUSPENDED"), RejectClass.VENUE_UNAVAILABLE),
    "TOO_MANY_REQUESTS": RejectClass.RATE_LIMIT,
}


def classify(label: Any, msg: str) -> RejectClass:
    """Gate rejects carry string labels; live-verified ones first."""
    return classify_reject(label, msg, _CODES)


def _refusal_class(body: Any) -> RejectClass | None:
    """The venue's own verdict on a failed READ, so the boundary can tell a
    rejected key from a blip. Only a labelled error envelope carries one — a
    malformed 200 is our own invariant and stays unclassified."""
    if not isinstance(body, dict):
        return None
    return classify(body.get("label"), str(body.get("message") or ""))


def _wire_cid(client_order_id: str | None) -> str | None:
    if not client_order_id:
        return None
    return client_order_id if client_order_id.startswith("t-") else f"t-{client_order_id}"


def _echo_cid(text: Any) -> str | None:
    if not text or not isinstance(text, str):
        return None
    return text[2:] if text.startswith("t-") else text


class GateAdapter:
    exchange = "gate"
    execution_mode = "market"
    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs,
                 rest: GateRest | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._rest = rest or GateRest(
            credentials.require("apiKey"),
            credentials.require("apiSecret"),
            send=send, meter=meter,
            base=settings.gate_rest,
        )
        self._catalogs = catalogs
        self._closing = False

    async def close(self) -> None:
        self._closing = True
        await self._rest.close()

    async def verify_credentials(self) -> dict:
        return await verify_gate(self._rest)

    async def entry_pair_whitelist(self) -> frozenset[str] | None:
        """Read the trading-pair setting for this key during an owner recheck."""
        status, body = await self._rest.signed("GET", "/api/v4/account/detail")
        _raise_if_unavailable(status)
        if (status == 403 and isinstance(body, dict) and body.get("label") == "FORBIDDEN"
                and "account permission" in str(body.get("message") or "").lower()):
            # Trade-only keys commonly cannot read the account permission group.
            return None
        pairs = body.get("currency_pairs") if status == 200 and isinstance(body, dict) else None
        if not isinstance(pairs, list) or not all(isinstance(p, str) and p for p in pairs):
            raise TransportError("Gate trading-pair whitelist could not be verified")
        return frozenset(pairs)

    async def _perp_position(self, leg: LegKey) -> dict | None:
        endpoint = f"{_FUT}/positions/{leg.raw_symbol}"
        status, body = await self._rest.signed("GET", endpoint)
        if status == 400 and isinstance(body, dict) and body.get("label") == "POSITION_NOT_FOUND":
            return None
        # Hedge mode answers with one row per side, one-way mode with a single row.
        rows = body if isinstance(body, list) else [body]
        if status == 200 and any(isinstance(row, dict) and row.get("mode") in {"dual_long", "dual_short"}
                                 for row in rows):
            raise position_mode_error("gate hedge-mode position requires one-way mode",
                                      endpoint=endpoint, rows=rows, http_status=status)
        if status != 200 or not isinstance(body, dict):
            raise TransportError(f"gate position query failed: HTTP {status}",
                                 reject_class=_refusal_class(body), diagnostic_code=submission_http_error(status, body))
        return body

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            row = await self._perp_position(leg)
            if row is None:
                return PositionSnapshot(0.0, None, 0.0)
            contracts = float(row.get("size") or 0.0)
            qty = scale_qty(contracts, await self._require_multiplier(leg)) if contracts else 0.0
            entry = float(row.get("entry_price") or 0.0)
            return PositionSnapshot(qty, entry if qty and entry > 0.0 else None,
                                    liquidation_price=parse_liquidation_price(row.get("liq_price")) if qty else None)

        status, rows = await self._rest.signed(
            "GET", "/api/v4/spot/accounts", {"currency": leg.base_asset},
        )
        if status != 200 or not isinstance(rows, list):
            raise TransportError(
                f"gate spot balance failed: HTTP {status}",
                reject_class=_refusal_class(rows),
                diagnostic_code=submission_http_error(status, rows),
            )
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
        available = float(row.get("available") or 0.0)
        total = add_qty(available, float(row.get("locked") or 0.0))
        return PositionSnapshot(total, None, available)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        status, account = await self._rest.signed("GET", f"{_FUT}/accounts")
        if status != 200:
            raise TransportError(f"gate futures balance failed: HTTP {status}", reject_class=_refusal_class(account))
        return account["available"]

    # ---- metadata ----

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        meta, _ = await self._instrument(leg)
        return meta

    async def _instrument(self, leg: LegKey) -> tuple[InstrumentMeta, float | None]:
        """Read the lot grid and its contract multiplier from one catalog row."""
        if self._closing:
            raise TransportError("Gate adapter is closed")
        try:
            row = await self._catalogs.row(leg)
            instrument = self._fut_meta(row) if leg.market == MARKET_PERP else (self._spot_meta(row), None)
        except NotSentError:
            raise
        except (TransportError, RuntimeError, KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"{leg.id}: instrument metadata unavailable") from exc
        if self._closing:
            raise TransportError("Gate adapter is closed")
        return instrument

    async def refresh_instruments(self, legs) -> None:
        try:
            await self._catalogs.refresh(legs)
        except (RuntimeError, ValueError) as exc:
            raise TransportError("Gate instrument refresh failed") from exc

    @staticmethod
    def _spot_meta(row: dict) -> InstrumentMeta:
        return InstrumentMeta(
            price_tick=10.0 ** -int(row["precision"]),
            qty_step=10.0 ** -int(row["amount_precision"]),
            min_qty=float(row.get("min_base_amount") or 0.0),
            min_notional=float(row.get("min_quote_amount") or 0.0),
            market_sell_min_buffer_pct=_SPOT_SELL_MIN_BUFFER_PCT,
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=positive_filter_value(row, "market_order_max_stock"),
            market_buy_max_quote=positive_filter_value(row, "market_order_max_money"),
            base_asset=row.get("base"),
            quote_asset=row.get("quote"),
        )

    @staticmethod
    def _fut_meta(row: dict) -> tuple[InstrumentMeta, float]:
        multiplier, minimum = Fraction(str(row["quanto_multiplier"])), Fraction(str(row["order_size_min"]))
        if min(multiplier, minimum) <= 0:
            raise ValueError("Gate contract sizes must be positive")
        # A decimal contract trades in steps of its minimum, any other in whole contracts.
        lot = minimum if row.get("enable_decimal") is True else 1
        max_contracts = Fraction(str(row.get("order_size_max") or 0))
        return InstrumentMeta(
            price_tick=float(row.get("order_price_round") or 0.0),
            qty_step=float(lot * multiplier),
            min_qty=float(minimum * multiplier),
            min_notional=0.0,
            min_notional_reduce_only="exempt",
            # Native MARKET carries no submitted price; Gate validates its
            # price=0 market form against its matching engine instead.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=float(max_contracts * multiplier) if max_contracts > 0 else None,
            quote_asset=row["name"].rpartition("_")[2],
        ), float(multiplier)

    async def _require_multiplier(self, leg: LegKey) -> float:
        """Base units per contract, read with the contract's current grid."""
        _, multiplier = await self._instrument(leg)
        if multiplier is None:
            raise TransportError(f"{leg.id}: expected a futures contract")
        return multiplier

    # ---- account setup ----

    async def read_margin(self, leg: LegKey) -> LegMargin | None:
        row = await self._perp_position(leg)
        if row is None:
            return None
        if row.get("contract") != leg.raw_symbol:
            raise TransportError("gate position leverage is unconfirmed")
        if row.get("mode") != "single":
            raise TransportError("gate margin settings require one-way mode")
        if row.get("lever") is not None:
            mode = row.get("pos_margin_mode")
            if mode not in {"cross", "isolated"}:
                raise TransportError("gate position margin mode is unconfirmed")
            return LegMargin(mode, parse_leverage(row["lever"]))
        # Gate emits leverage and cross_leverage_limit for classic position rows.
        if row.get("leverage") in ("0", 0):
            return LegMargin("cross", parse_leverage(row.get("cross_leverage_limit")))
        return LegMargin("isolated", parse_leverage(row.get("leverage")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        status, _ = await self._rest.signed(
            "POST", f"{_FUT}/positions/{leg.raw_symbol}/set_leverage",
            {"leverage": str(leverage), "margin_mode": mode})
        if status != 200:
            raise TransportError("gate leverage change was refused")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Perp setup: one-way (dual_mode off), margin mode + leverage — which
        Gate merges into ONE per-contract setting: leverage=0 means cross
        (with cross_leverage_limit), a positive leverage means isolated.
        A diagnostic return means the requested setup was not confirmed."""
        if leg.market != MARKET_PERP:
            return None
        warnings: list[str] = []
        try:
            status, acct = await self._rest.signed("GET", f"{_FUT}/accounts")
            if status != 200 or not isinstance(acct, dict):
                return f"position mode unknown: {_label_msg(acct)}"
            dual_mode = acct.get("in_dual_mode")
            if dual_mode is True:
                status, body = await self._rest.signed(
                    "POST", f"{_FUT}/dual_mode", {"dual_mode": "false"})
                if status not in (200, 201):
                    return (
                        f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: one-way mode not set: "
                        f"{_label_msg(body)}"
                    )
                status, applied = await self._rest.signed("GET", f"{_FUT}/accounts")
                if status != 200 or not isinstance(applied, dict):
                    return f"position mode unknown: {_label_msg(applied)}"
                if applied.get("in_dual_mode") is True:
                    return f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: one-way mode not applied"
                if applied.get("in_dual_mode") is not False:
                    return "position mode unknown"
            elif dual_mode is not False:
                return "position mode unknown"
            if leverage:
                if margin_mode == "isolated":
                    params = {"leverage": str(int(leverage))}
                else:
                    params = {"leverage": "0", "cross_leverage_limit": str(int(leverage))}
                status, body = await self._rest.signed(
                    "POST", f"{_FUT}/positions/{leg.raw_symbol}/leverage", params)
                if status not in (200, 201):
                    warnings.append(f"leverage not set: {_label_msg(body)}")
        except NotSentError:
            raise
        except TransportError as exc:
            warnings.append(f"venue unreachable during setup: {exc}")
        return "; ".join(warnings) or None

    # ---- orders ----

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                        client_order_id: str | None = None, reduce_only: bool = False,
                        slippage_pct: float | None = None,
                        margin: LegMargin | None = None, *,
                        submission: Callable[[], Awaitable[ExecutionResult]] | None = None) -> ExecutionResult:
        if submission is not None:
            return await submission()
        prepared = await self.prepare_submission(
            leg, side, qty, planned_price, client_order_id=client_order_id,
            reduce_only=reduce_only,
        )
        return prepared if isinstance(prepared, ExecutionResult) else await prepared()

    async def prepare_submission(
        self, leg: LegKey, side: str, qty: float, planned_price: float, *,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None = None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult:
        try:
            meta, multiplier = await self._instrument(leg)
        except TransportError as exc:
            return ExecutionResult.rejected(RejectClass.ROUTE_UNAVAILABLE, str(exc), client_order_id)
        qty_wire, _price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only)
        if local_reject is not None:
            return local_reject
        requested = float(qty_wire)  # what actually went on the wire, post-quantization
        text = _wire_cid(client_order_id)
        if multiplier is not None:
            # `qty_wire` is on the lot grid read with `meta`, whole lots of
            # contracts or of their decimal minimum, so the count is exact.
            contracts = Fraction(qty_wire) / exact(multiplier)
            body: dict[str, Any] = {
                "contract": leg.raw_symbol,
                "size": to_wire(float(contracts if side == "buy" else -contracts)),
                # Gate defines native futures MARKET as price=0 + tif=ioc.
                "price": "0",
                "tif": "ioc",
            }
            if reduce_only:
                body["reduce_only"] = True
            path = f"{_FUT}/orders"
        else:
            wire_amount = qty_wire
            if side == "buy":
                # Gate spot MARKET buys spend quote currency. The engine stays
                # base-sized, so turn the planned base amount into a bounded
                # quote budget and use the real base fill for the other leg.
                wire_amount = market_buy_quote(qty_wire, planned_price)
                quote_amount = float(wire_amount)
                if quote_amount < meta.min_notional:
                    return ExecutionResult.rejected(
                        RejectClass.SIZE_LIMIT,
                        "gate spot market-buy quote amount is below venue minimum",
                        client_order_id,
                    )
                if (
                    meta.market_buy_max_quote is not None
                    and quote_amount > meta.market_buy_max_quote
                ):
                    return ExecutionResult.rejected(
                        RejectClass.SIZE_INVALID,
                        "gate spot market-buy quote amount is above venue maximum",
                        client_order_id,
                    )
            body = {
                "currency_pair": leg.raw_symbol, "type": "market", "account": "spot",
                "side": side, "amount": wire_amount,
                # Gate only permits IOC/FOK for a spot market order. IOC
                # preserves a partial fill for the engine to balance.
                "time_in_force": "ioc",
            }
            path = "/api/v4/spot/orders"
        if text:
            body["text"] = text
        return partial(self._submit_order, leg, side, requested, client_order_id, path, body, multiplier)

    async def _submit_order(self, leg: LegKey, side: str, requested: float, client_order_id: str | None,
                            path: str, body: dict, multiplier: float | None) -> ExecutionResult:
        if multiplier is not None:
            bind_private_contract_multiplier(self, multiplier)
        created_at_ms = int(time.time() * 1000)
        try:
            reply = await submit_request(self._rest.signed, "POST", path, body=body)
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by client id", leg.id, exc)
            return await self._reconcile(leg, requested, client_order_id, str(exc),
                                         side=side, created_at_ms=created_at_ms, multiplier=multiplier)
        if status == 429:
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP 429 {_label_msg(resp)}",
                client_order_id,
                reply.retry_after_sec,
            )
        if status >= 500 or not isinstance(resp, dict):
            # 5xx: the venue may have accepted the order before failing to answer —
            # only reconciliation by the client text can tell.
            log.warning("%s place HTTP %s, reconciling by client id", leg.id, status)
            return await self._reconcile(leg, requested, client_order_id, f"HTTP {status}",
                                         side=side, created_at_ms=created_at_ms, multiplier=multiplier)
        if status not in (200, 201):
            label, msg = resp.get("label"), resp.get("message", "")
            if (leg.market != MARKET_PERP and label == "INVALID_CURRENCY_PAIR" and isinstance(msg, str)
                    and re.search(rf"(?<![\w.]){re.escape(leg.raw_symbol)}['\"]? is not in (?:the )?whitelist\b",
                                  msg, re.IGNORECASE)):
                return ExecutionResult.rejected(RejectClass.PERMISSION, SYMBOL_NOT_WHITELISTED, client_order_id)
            reject_class = classify(label, msg)
            if leg.market == MARKET_SPOT and side == "sell" and reject_class is RejectClass.SIZE_LIMIT:
                # Gate quotes the failed minimum in the currency pair's own
                # quote asset. A base-lot refusal is a permanent size error.
                quote = leg.raw_symbol.rpartition("_")[2]
                if re.search(rf"\bminimum is\s+[\d.]+\s+{re.escape(quote)}\b", str(msg), re.IGNORECASE):
                    reject_class = RejectClass.MARKET_MIN_NOTIONAL
            return ExecutionResult.rejected(
                reject_class,
                f"{label} {msg}".strip(),
                client_order_id,
                reply.retry_after_sec
                if reject_class is RejectClass.RATE_LIMIT else None,
            )
        # 201 carries the terminal order object on both markets (probe finding).
        if multiplier is not None:
            return self._fut_result(requested, resp, multiplier)
        return await self._spot_result(requested, resp)

    async def _spot_result(self, requested: float, row: dict) -> ExecutionResult:
        order_id = str(row.get("id", "")) or None
        cid = _echo_cid(row.get("text"))
        terminal = str(row.get("status") or "").lower() in {"closed", "cancelled"}
        filled = parse_nonnegative_quantity(row.get("filled_amount"))
        if filled is None:
            if (
                str(row.get("type") or "").lower() == "market"
                and str(row.get("side") or "").lower() == "buy"
            ):
                return ExecutionResult(
                    0.0,
                    None,
                    requested_qty=requested,
                    client_order_id=cid,
                    exchange_order_id=order_id,
                    unknown=True,
                    reject_reason="invalid filled_amount for quote-sized market buy",
                )
            amount = parse_nonnegative_quantity(row.get("amount"))
            left = parse_nonnegative_quantity(row.get("left"))
            if amount is None or left is None or left > amount:
                return ExecutionResult(
                    0.0,
                    None,
                    requested_qty=requested,
                    client_order_id=cid,
                    exchange_order_id=order_id,
                    unknown=True,
                    reject_reason="invalid filled_amount/amount/left",
                )
            filled = amount - left
        fees = parse_fees([row], amount_field="fee", currency_field="fee_currency")
        return ExecutionResult(
            filled_qty=filled,
            avg_price=float(row.get("avg_deal_price") or 0.0) or None,
            requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=cid,
            exchange_order_id=order_id,
            unknown=not terminal,
            reject_reason=zero_fill_reason(row.get("status"), filled) if terminal else "spot order is not terminal",
            # A spot market BUY submits a quote budget, whereas `requested`
            # stays the engine's logical base target.  A cheaper fill can
            # therefore legitimately acquire more base than requested.
            allows_overfill=(
                str(row.get("type") or "").lower() == "market"
                and str(row.get("side") or "").lower() == "buy"
            ),
        )

    @staticmethod
    def _fut_result(requested: float, row: dict, multiplier: float) -> ExecutionResult:
        order_id = str(row.get("id", "")) or None
        cid = _echo_cid(row.get("text"))
        terminal = str(row.get("status") or "").lower() == "finished"
        try:
            size, left = abs(Fraction(str(row["size"]))), abs(Fraction(str(row["left"])))
            if left > size:
                raise ValueError
        except (KeyError, ValueError, ZeroDivisionError):
            return ExecutionResult(
                0.0,
                None,
                requested_qty=requested,
                client_order_id=cid,
                exchange_order_id=order_id,
                unknown=True,
                reject_reason="invalid size/left",
            )
        filled = float((size - left) * exact(multiplier))
        avg = float(row.get("fill_price") or 0.0) or None
        return ExecutionResult(
            filled, avg if filled > 0 else None, requested_qty=requested,
            client_order_id=cid, exchange_order_id=order_id,
            unknown=not terminal,
            reject_reason=zero_fill_reason(row.get("finish_as"), filled) if terminal else "futures order is not terminal",
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        if leg.market != MARKET_PERP:
            if not result.exchange_order_id:
                return result
            status, row = await self._rest.signed("GET", f"/api/v4/spot/orders/{result.exchange_order_id}",
                {"currency_pair": leg.raw_symbol})
            if status != 200 or not isinstance(row, dict) or str(row.get("status")) not in {"closed", "cancelled"}:
                return result
            current = await self._spot_result(result.requested_qty, row)
            # Discount-token charges can accompany a zero ordinary fee.
            if not any(float(row.get(field) or 0) for field in ("gt_fee", "point_fee")):
                fees = confirmed_fees([row], amount_field="fee", currency_field="fee_currency", zero_currency=row.get("fee_currency"))
                current = replace(current, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()))
            return current
        multiplier = await self._require_multiplier(leg)
        status, trades = await self._rest.signed("GET", f"{_FUT}/my_trades",
            {"contract": leg.raw_symbol, "order": result.exchange_order_id})
        if status != 200 or not isinstance(trades, list):
            log.warning("%s my_trades returned no usable fees (HTTP %s: %s)", leg.id, status, _label_msg(trades))
            return result
        rows = [{**trade, "size": abs(float(trade["size"]))} for trade in trades]
        if not fills_cover_quantity(rows, exact(result.filled_qty) / exact(multiplier), quantity_field="size", order_id=result.exchange_order_id, order_field="order_id"):
            return result
        fees = confirmed_fees(rows, amount_field="fee", currency_field="currency", default_currency="USDT", zero_currency=leg.quote_asset)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()))

    @staticmethod
    def _matches_order(row: dict, leg: LegKey, text: str, *, side: str | None,
                       exchange_order_id: str | None) -> bool:
        """Both lookup paths must identify the original order before using its fills."""
        futures = leg.market == MARKET_PERP
        order_id = str(row.get("id") or "")
        if (row.get("text") != text or not order_id.isdecimal()
                or (exchange_order_id is not None and order_id != exchange_order_id)
                or row.get("contract" if futures else "currency_pair") != leg.raw_symbol):
            return False
        if side is None:
            return True
        if not futures:
            return row.get("side") == side
        try:
            size = Fraction(str(row["size"]))
        except (KeyError, ValueError, ZeroDivisionError):
            return False
        return bool(size) and (size > 0) == (side == "buy")

    async def _history_order(self, leg: LegKey, text: str, *, side: str | None,
                             created_at_ms: int, exchange_order_id: str | None,
                             max_pages: int) -> tuple[int, dict | None]:
        """Find one exact identity in a complete, bounded history scan.

        Gate expires client-text lookup for completed orders. An absent or
        incomplete history remains unknown; quantity/price similarity is never
        an order identity. Futures time filtering has its own endpoint.
        """
        futures = leg.market == MARKET_PERP
        path = f"{_FUT}/orders_timerange" if futures else "/api/v4/spot/orders"
        params = {"contract" if futures else "currency_pair": leg.raw_symbol,
                  "from": max(0, created_at_ms // 1000 - 1), "to": int(time.time()) + 1,
                  "limit": _HISTORY_PAGE_SIZE}
        if not futures:
            params["status"] = "finished"
        found = None
        for page in range(max_pages):
            params["offset" if futures else "page"] = page * _HISTORY_PAGE_SIZE if futures else page + 1
            try:
                status, rows = await self._rest.signed("GET", path, params)
            except TransportError:
                return 503, None
            if status != 200 or not isinstance(rows, list):
                return status, None
            for row in rows:
                if not isinstance(row, dict) or row.get("text") != text:
                    continue
                order_id = str(row.get("id") or "")
                if not self._matches_order(row, leg, text, side=side, exchange_order_id=exchange_order_id):
                    return 200, None
                if found is not None and str(found["id"]) != order_id:
                    return 200, None
                found = row
            if len(rows) < _HISTORY_PAGE_SIZE:
                return 200, found
        return 200, None

    async def _reconcile(self, leg: LegKey, requested: float,
                         client_order_id: str | None, cause: str, *,
                         side: str | None = None, created_at_ms: int | None = None,
                         exchange_order_id: str | None = None,
                         multiplier: float | None = None) -> ExecutionResult:
        """Resolve by venue ID or client text, then completed-order history.

        A bounded history search may establish a terminal result, including
        zero. Failure to find an order never establishes a zero result.
        """
        observed = await private_order_result(self, leg, requested, client_order_id, exchange_order_id)
        if observed is not None:
            return observed
        text = _wire_cid(client_order_id)
        if not text:
            return ExecutionResult(0.0, None, requested_qty=requested, unknown=True,
                             reject_reason=f"transport error without client id: {cause}")
        futures = leg.market == MARKET_PERP
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=client_order_id,
            exchange_order_id=exchange_order_id, unknown=True,
        )
        if exchange_order_id is not None and not exchange_order_id.isdecimal():
            return replace(pending, reject_reason="invalid venue order identity")
        if futures and multiplier is None:
            try:
                multiplier = await self._require_multiplier(leg)
            except TransportError as exc:
                return replace(pending, reject_reason=f"contract multiplier unavailable: {exc}")
        last_err = cause
        try:
            identifier = pending.exchange_order_id or text
            path = f"{_FUT}/orders/{identifier}" if futures else f"/api/v4/spot/orders/{identifier}"
            params = None if futures else {"currency_pair": leg.raw_symbol}
            status, body = await self._rest.signed("GET", path, params)
            if (status == 404 and isinstance(body, dict)
                    and body.get("label") in {"ORDER_NOT_FOUND", "CLIENT_ID_NOT_FOUND"}):
                if type(created_at_ms) is int and created_at_ms > 0:
                    history_status, row = await self._history_order(
                        leg, text, side=side, created_at_ms=created_at_ms,
                        exchange_order_id=pending.exchange_order_id, max_pages=_HISTORY_MAX_PAGES)
                    if history_status != 200:
                        last_err = f"history query failed: HTTP {history_status}"
                        return replace(
                            pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
                        )
                    if row is not None:
                        status, body = history_status, row
                # Empty history can lag the matching engine; it proves no
                # terminal result. Guard owns any subsequent lookup.
        except TransportError as exc:
            last_err = str(exc)
            return replace(
                pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
            )
        if status != 200 or not isinstance(body, dict) or not body.get("id"):
            last_err = f"HTTP {status}: {body}"
            return replace(
                pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
            )
        if not self._matches_order(body, leg, text, side=side, exchange_order_id=pending.exchange_order_id):
            last_err = "venue order identity does not match the original request"
            return replace(
                pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
            )
        current = (self._fut_result(requested, body, multiplier) if multiplier is not None
                   else await self._spot_result(requested, body))
        pending = preserve_execution_evidence(pending, replace(current, client_order_id=client_order_id))
        terminal = str(body.get("status") or "").lower() in (
            {"finished"} if futures else {"closed", "cancelled"}
        )
        if terminal:
            return pending
        last_err = "order is not terminal"
        return replace(
            pending, unknown=True, reject_reason=f"unconfirmed after {cause} ({last_err})",
        )

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        *, side: str | None = None, created_at_ms: int | None = None,
        exchange_order_id: str | None = None, **_fingerprint,
    ) -> ExecutionResult:
        return await self._reconcile(
            leg, requested_qty, client_order_id, "guard recovery",
            side=side, created_at_ms=created_at_ms, exchange_order_id=exchange_order_id,
        )


def _label_msg(body: Any) -> str:
    if isinstance(body, dict):
        return f"{body.get('label')} {body.get('message', '')}".strip()
    return str(body)[:200]
