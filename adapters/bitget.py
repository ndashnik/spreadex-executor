"""Bitget trade adapter — Classic (V2) and Unified/UTA (V3) accounts.

The two account types are mutually exclusive dialects of one venue, proven by
live probes 2026-08-10: a classic account calling V3 answers 40084, a unified
account calling V2 answers 40085, and there is no compatibility mode. So the
adapter carries one shared shell (metadata cache, placement, terminal lookup,
reconciliation) and delegates the venue shapes to the dialect the account is
actually in — `_ClassicApi` or `_UnifiedApi`.

The mode is resolved from the venue, never configured: `verify_credentials`
re-resolves it on every run, and the Guard forces verification before each deal
opens, so a user who upgrades or reverts on the exchange is followed without a
restart. Any other entry point resolves lazily on first use.

Venue shapes:
- Classic V2: split /spot and /mix endpoint families. Native MARKET has no
  price or force field; a spot buy is quote-sized, whereas spot sells and both
  perp sides are base-sized. Spot fees need a separate fills call ({feeCoin,
  totalFee<0}); margin mode travels on every perp order.
- Unified V3: one endpoint family with a `category` field; status words and the
  "order does not exist" code are shared by both markets; fees arrive as an
  array on the order itself; margin mode and leverage are per-symbol account
  settings that read back, so the setup is verified rather than assumed.
- Both: placement returns only orderId/clientOid, the terminal state appears
  within ~0.5s — Guard owns bounded retries. One-way mode, closes send reduceOnly=YES.
- Reject codes are venue-global (a code means the same thing whichever family
  returned it), so one classifier serves both dialects.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import replace
from decimal import Decimal
from functools import partial
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import PrivateFeed, market_feed, private_order_result
from executor.adapters.quant import (
    confirmed_fees,
    fills_cover_quantity,
    market_buy_quote,
    parse_fees,
    parse_leverage,
    parse_nonnegative_quantity,
    zero_fill_reason,
    prepare_order,
    spot_funds,
)
from executor.adapters.rest import BitgetRest, HttpResult, NotSentError, SendFn, TransportError, check_catalog_limit
from executor.adapters.verification import (
    CredentialVerificationError,
    CredentialVerificationUnavailable,
    require_bitget_unified_permissions,
    verify_bitget_classic,
    verify_bitget_unified,
)
from executor.capacity import add_qty
from executor.execution import (
    SETUP_ERROR_POSITION_MODE_MISMATCH,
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
from executor.models import MARKET_PERP, LegKey
from executor.position_diagnostics import position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.bitget")

_META_TTL_SEC = 600.0
_PRODUCT_TYPE = "USDT-FUTURES"
_ONE_WAY = "one_way_mode"

MODE_CLASSIC = "classic"
MODE_UNIFIED = "unified"

# The account-type probe: /api/v3/account/info needs no key permission beyond
# trading (live-checked), so it answers for every unified key, while a classic
# account rejects the whole V3 family with 40084.
_MODE_PROBE_PATH = "/api/v3/account/info"
_CLASSIC_ON_UNIFIED_API = "40084"
_UNIFIED_ON_CLASSIC_API = "40085"

# Bitget requires a clientOid lookup for these placement errors: the order
# may have executed even though the API could not return its acknowledgement.
_UNCERTAIN_ORDER_CODES = frozenset({"40010", "40725", "45001"})

_NON_TERMINAL = frozenset({"live", "new", "init", "partially_filled", ""})

# Bitget codes are venue-global, so V2 and V3 share one table. A dialect
# mismatch is PERMISSION on purpose: the current instruction must end rather
# than retry, and verification re-resolves the mode before the next deal.
_CODES: dict[str, RejectClass] = {
    **dict.fromkeys(("40001", "40002", "40006", "40009", "40011", "40012", "40014", "40018",
                     "40025", "40036", "40037", "40038", "40199",
                     _CLASSIC_ON_UNIFIED_API, _UNIFIED_ON_CLASSIC_API), RejectClass.PERMISSION),
    **dict.fromkeys(("43006", "45110", "45111", "45114"), RejectClass.SIZE_LIMIT),
    **dict.fromkeys(("43007", "45112"), RejectClass.SIZE_INVALID),
    **dict.fromkeys(("41118", "22047", "43008", "43009", "40815", "40816",
                     "25205", "25206"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys(("43012", "40754", "40762", "40800", "45002",
                     "25202", "25203"), RejectClass.INSUFFICIENT_FUNDS),
    **dict.fromkeys(("22002", "25227"), RejectClass.NO_POSITION),
    "40774": RejectClass.POSITION_MODE,
    **dict.fromkeys(("40808", "25100"), RejectClass.VENUE_UNAVAILABLE),
}


def _quote_step(row: dict) -> float:
    """Published quote-amount grid for a Bitget spot MARKET buy."""
    try:
        precision = int(row["quotePrecision"])
    except (KeyError, TypeError, ValueError) as exc:
        raise TransportError("bitget spot quote precision is unavailable") from exc
    if precision < 0:
        raise TransportError("bitget spot quote precision is invalid")
    return float(Decimal(1).scaleb(-precision))


def _ok(status: int, body: Any) -> bool:
    return status == 200 and isinstance(body, dict) and body.get("code") == "00000"


def _instrument_row(reply: HttpResult, leg: LegKey) -> dict:
    check_catalog_limit(reply)
    status, body = reply
    if not _ok(status, body):
        raise TransportError(f"Bitget instrument lookup failed: HTTP {status}", reject_class=_refusal_class(body))
    rows = body.get("data")
    if (not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict)
            or rows[0].get("symbol") != leg.raw_symbol):
        raise TransportError(f"Bitget returned no unique instrument for {leg.id}")
    return rows[0]


def _code_msg(status: int, body: Any) -> str:
    if isinstance(body, dict):
        return f"{body.get('code')} {body.get('msg', '')}".strip()
    return f"HTTP {status}"


def _refusal_class(body: Any) -> RejectClass | None:
    """The venue's own verdict on a read it REFUSED (as opposed to a dropped
    wire), so the Guard can tell a dead key from a blip instead of inviting a
    retry that cannot heal."""
    if not isinstance(body, dict) or not body.get("code"):
        return None
    return classify(body.get("code"), str(body.get("msg") or ""))


def _active_margin_position(rows: list, leg: LegKey) -> dict | None:
    active = None
    for row in rows:
        if not isinstance(row, dict) or row.get("symbol") != leg.raw_symbol:
            raise TransportError("bitget position symbol is unconfirmed")
        qty = parse_nonnegative_quantity(row.get("total"))
        if qty is None:
            raise TransportError('bitget position quantity is unreadable')
        if qty > 0:
            if active is not None:
                raise TransportError('bitget position margin mode is ambiguous')
            active = row
    return active


def _isolated_position_side(rows: list, leg: LegKey) -> str:
    row = _active_margin_position(rows, leg)
    if (row is None or row.get("marginMode") != "isolated"
            or row.get("holdMode", row.get("posMode")) != _ONE_WAY):
        raise TransportError("bitget isolated position changed before leverage update")
    side = row.get("posSide", row.get("holdSide"))
    if side not in {"long", "short"}:
        raise TransportError("bitget isolated position side is unconfirmed")
    return side


def _category(leg: LegKey) -> str:
    return _PRODUCT_TYPE if leg.market == MARKET_PERP else "SPOT"


def classify(code: Any, msg: str) -> RejectClass:
    return classify_reject(code, msg, _CODES)


class _ClassicApi:
    """Classic account: split /spot and /mix endpoint families."""

    mode = MODE_CLASSIC
    position_path = "/api/v2/mix/position/single-position"
    fill_field = "baseVolume"
    opening_refusal = None

    def __init__(self, rest: BitgetRest) -> None:
        self._rest = rest

    async def verify(self, _probe: dict) -> dict:
        return await verify_bitget_classic(self._rest)

    # ---- metadata ----

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        if leg.market == MARKET_PERP:
            reply = await self._rest.public(
                "/api/v2/mix/market/contracts",
                {"productType": _PRODUCT_TYPE, "symbol": leg.raw_symbol})
            row = _instrument_row(reply, leg)
            tick = float(row.get("priceEndStep") or 1) * 10.0 ** -int(row.get("pricePlace") or 0)
            return InstrumentMeta(
                base_asset=row.get("baseCoin"),
                quote_asset=row.get("quoteCoin"),
                price_tick=tick,
                qty_step=float(row.get("sizeMultiplier") or 0.0),
                min_qty=float(row.get("minTradeNum") or 0.0),
                min_notional=float(row.get("minTradeUSDT") or 0.0),
                min_notional_reduce_only="exempt",
                # Native MARKET has no submitted limit price.  Bitget's old
                # IOC price band therefore cannot reject this order locally.
                buy_price_floor_frac=None,
                buy_price_cap_frac=None,
                max_qty=float(row.get("maxMarketOrderQty") or 0.0) or None,
            )
        reply = await self._rest.public(
            "/api/v2/spot/public/symbols", {"symbol": leg.raw_symbol})
        row = _instrument_row(reply, leg)
        qty_step = 10.0 ** -int(row.get("quantityPrecision") or 0)
        return InstrumentMeta(
            base_asset=row.get("baseCoin"),
            quote_asset=row.get("quoteCoin"),
            price_tick=10.0 ** -int(row.get("pricePrecision") or 0),
            qty_step=qty_step,
            min_qty=qty_step,  # spot minTradeAmount is obsolete/0 — USDT minimum gates
            min_notional=float(row.get("minTradeUSDT") or 0.0),
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            market_buy_quote_step=_quote_step(row),
        )

    # ---- positions ----

    async def position(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            return _one_position(await self.position_rows(leg), leg, side_field="holdSide",
                                 entry_field="openPriceAvg", endpoint=self.position_path)
        status, body = await self._rest.signed(
            "GET", "/api/v2/spot/account/assets", {"coin": leg.base_asset})
        rows = body.get("data") if isinstance(body, dict) else None
        if not _ok(status, body) or not isinstance(rows, list):
            raise TransportError(f"bitget spot balance failed: HTTP {status}",
                                 reject_class=_refusal_class(body))
        row = rows[0] if rows else {}
        available = float(row.get("available") or 0.0)
        total = add_qty(add_qty(available, float(row.get("frozen") or 0.0)), float(row.get("locked") or 0.0))
        return PositionSnapshot(total, None, available)

    async def position_rows(self, leg: LegKey) -> list:
        status, body = await self._rest.signed(
            "GET", self.position_path,
            {"symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE,
             "marginCoin": leg.quote_asset})
        rows = body.get("data") if _ok(status, body) else None
        if not isinstance(rows, list):
            raise TransportError(f"bitget position query failed: HTTP {status}",
                                 reject_class=_refusal_class(body))
        return rows

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        body = {"symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE,
                "marginCoin": leg.quote_asset, "leverage": str(leverage)}
        if mode == "isolated":
            body["holdSide"] = _isolated_position_side(await self.position_rows(leg), leg)
        status, response = await self._rest.signed("POST", "/api/v2/mix/account/set-leverage", body=body)
        if not _ok(status, response):
            raise TransportError("bitget classic leverage change was refused")

    # ---- account setup ----

    async def prepare(self, leg: LegKey, margin_mode: str,
                      leverage: int | None) -> str | None:
        if leg.market != MARKET_PERP:
            return None
        warnings: list[str] = []
        try:
            status, resp = await self._rest.signed(
                "GET", "/api/v2/mix/account/account",
                {"symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE, "marginCoin": "USDT"})
            data = resp.get("data") if isinstance(resp, dict) else None
            pos_mode = (data or {}).get("posMode")
            if pos_mode and pos_mode != _ONE_WAY:
                status, resp = await self._rest.signed(
                    "POST", "/api/v2/mix/account/set-position-mode",
                    body={"productType": _PRODUCT_TYPE, "posMode": _ONE_WAY})
                if not _ok(status, resp):
                    prefix = (
                        f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: "
                        if pos_mode == "hedge_mode" else ""
                    )
                    return (
                        f"{prefix}one-way mode not set: {_code_msg(status, resp)}"
                    )
            elif not pos_mode:
                return "position mode unknown"
            if leverage:
                # Leverage is stored per margin mode, and isolated keeps it per
                # position side: a call without holdSide touches only the
                # crossed config and still answers 00000 (live-caught: a deal
                # asked 1x and the position opened at 10x). V2 offers no
                # read-back, so both sides are written explicitly.
                for hold_side in ("long", "short") if margin_mode == "isolated" else (None,):
                    body = {"symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE,
                            "marginCoin": "USDT", "leverage": str(int(leverage))}
                    if hold_side is not None:
                        body["holdSide"] = hold_side
                    status, resp = await self._rest.signed(
                        "POST", "/api/v2/mix/account/set-leverage", body=body)
                    if not _ok(status, resp):
                        side = f" ({hold_side})" if hold_side else ""
                        warnings.append(f"leverage not set{side}: {_code_msg(status, resp)}")
        except NotSentError:
            raise
        except TransportError as exc:
            warnings.append(f"venue unreachable during setup: {exc}")
        return "; ".join(warnings) or None

    # ---- orders ----

    def place(self, leg: LegKey, side: str, qty: str,
              client_order_id: str | None, reduce_only: bool,
              margin_mode: str) -> tuple[str, dict]:
        if leg.market == MARKET_PERP:
            path = "/api/v2/mix/order/place-order"
            body: dict[str, Any] = {
                "symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE,
                "marginMode": margin_mode, "marginCoin": "USDT",
                "size": qty, "side": side, "orderType": "market",
                "reduceOnly": "YES" if reduce_only else "NO",
            }
        else:
            path = "/api/v2/spot/trade/place-order"
            body = {"symbol": leg.raw_symbol, "side": side,
                    "orderType": "market", "size": qty}
        if client_order_id:
            body["clientOid"] = client_order_id
        return path, body

    def order_query(self, leg: LegKey, order_id: str | None,
                    client_order_id: str | None) -> tuple[str, dict]:
        if leg.market == MARKET_PERP:
            params = {"symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE}
            path = "/api/v2/mix/order/detail"
        else:
            params = {}
            path = "/api/v2/spot/trade/orderInfo"
        params.update({"orderId": order_id} if order_id else {"clientOid": client_order_id})
        return path, params

    async def fill(self, leg: LegKey, row: dict,
                   order_id: str | None, *, include_fees: bool = True) -> tuple[float | None, float | None, dict[str, float]]:
        filled = parse_nonnegative_quantity(row.get("baseVolume"))
        avg = float(row.get("priceAvg") or 0.0) or None
        if not filled:
            return filled, avg, {}
        if leg.market == MARKET_PERP:
            return filled, avg, parse_fees([row], amount_field="fee", currency_field="marginCoin", default_currency="USDT")
        return filled, avg, await self._spot_fees(leg, order_id, row, read_history=include_fees)

    async def _spot_fees(self, leg: LegKey, order_id: str | None, row: dict, *, read_history: bool = True) -> dict[str, float]:
        fees: dict[str, float] = {}
        # The terminal order owns the cumulative commission. A partial fills
        # page must never replace it or turn a net spot fill into a gross one.
        raw = row.get("feeDetail")
        if raw:
            try:
                parsed = json.loads(raw) if isinstance(raw, str) else raw
                rows = [{**item, "coin": coin} for coin, item in parsed.items()
                        if coin != "newFees" and isinstance(item, dict)]
                fees = parse_fees(rows, amount_field="totalFee", currency_field="coin")
                if fees:
                    return fees
            except (ValueError, TypeError, KeyError, AttributeError):
                fees = {}
        if order_id and read_history:
            try:
                status, resp = await self._rest.signed(
                    "GET", "/api/v2/spot/trade/fills",
                    {"symbol": leg.raw_symbol, "orderId": order_id})
                fills = resp.get("data") if _ok(status, resp) else None
                if isinstance(fills, list) and fills_cover_quantity(fills, float(row["baseVolume"]), quantity_field="size", order_id=order_id):
                    return confirmed_fees([fill.get("feeDetail") for fill in fills],
                        amount_field="totalFee", currency_field="feeCoin", zero_currency=leg.quote_asset)
            except (TransportError, ValueError, TypeError, AttributeError):
                log.warning("%s fills unavailable", leg.id)
        return {}


class _UnifiedApi:
    """Unified (UTA) account: one endpoint family, markets select by `category`."""

    mode = MODE_UNIFIED
    position_path = "/api/v3/position/current-position"
    fill_field = "cumExecQty"

    def __init__(self, rest: BitgetRest) -> None:
        self._rest = rest
        self.opening_refusal: str | None = "credential_check_failed"

    def observe_permissions(self, info: Any) -> None:
        try:
            require_bitget_unified_permissions(info)
        except CredentialVerificationError as exc:
            self.opening_refusal = str(exc)
        else:
            self.opening_refusal = None

    async def verify(self, probe: dict) -> dict:
        return await verify_bitget_unified(self._rest, probe)

    # ---- metadata ----

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        reply = await self._rest.public(
            "/api/v3/market/instruments",
            {"category": _category(leg), "symbol": leg.raw_symbol})
        row = _instrument_row(reply, leg)
        if row.get("category") != _category(leg):
            raise TransportError(f"Bitget returned a different market for {leg.id}")
        return InstrumentMeta(
            base_asset=row.get("baseCoin"),
            quote_asset=row.get("quoteCoin"),
            price_tick=10.0 ** -int(row.get("pricePrecision") or 0),
            qty_step=10.0 ** -int(row.get("quantityPrecision") or 0),
            min_qty=float(row.get("minOrderQty") or 0.0),
            min_notional=float(row.get("minOrderAmount") or 0.0),
            min_notional_reduce_only="exempt" if leg.market == MARKET_PERP else "apply",
            # MARKET has no user-supplied price, so a limit-price band cannot
            # be checked locally. The matching engine owns market protection.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            max_qty=(
                float(row.get("maxMarketOrderQty") or 0.0) or None
                if leg.market == MARKET_PERP
                else None
            ),
            market_buy_quote_step=(
                _quote_step(row) if leg.market != MARKET_PERP else None
            ),
        )

    # ---- positions ----

    async def position(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            return _one_position(await self.position_rows(leg), leg, side_field="posSide",
                                 entry_field="avgPrice", endpoint=self.position_path)
        # A unified account has no spot "position" endpoint (category=SPOT is
        # rejected outright): the holding is the coin row of the single wallet.
        status, body = await self._rest.signed("GET", "/api/v3/account/assets")
        if not _ok(status, body):
            raise TransportError(f"bitget spot balance failed: HTTP {status}",
                                 reject_class=_refusal_class(body))
        assets = (body.get("data") or {}).get("assets")
        if not isinstance(assets, list):
            raise TransportError("bitget returned an unreadable asset list")
        row = next((a for a in assets if str(a.get("coin") or "") == leg.base_asset), {})
        available = float(row.get("available") or 0.0)
        balance = row.get("balance")
        total = float(balance) if balance not in (None, "") else (
            add_qty(available, float(row.get("locked") or 0.0)))
        return PositionSnapshot(total, None, available)

    async def position_rows(self, leg: LegKey) -> list:
        status, body = await self._rest.signed(
            "GET", self.position_path,
            {"category": _PRODUCT_TYPE, "symbol": leg.raw_symbol})
        rows = _position_rows(body) if _ok(status, body) else None
        if rows is None:
            raise TransportError(f"bitget position query failed: HTTP {status}",
                                 reject_class=_refusal_class(body))
        return rows

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str, initial: bool = False) -> None:
        sides: tuple[str | None, ...] = (None,)
        if mode == "isolated":
            sides = ("long", "short") if initial else (_isolated_position_side(await self.position_rows(leg), leg),)
        for side in sides:
            body = {"category": _PRODUCT_TYPE, "symbol": leg.raw_symbol, "marginMode": mode, "leverage": str(leverage)}
            if side is not None:
                body["posSide"] = side
            status, response = await self._rest.signed("POST", "/api/v3/account/set-leverage", body=body)
            if not _ok(status, response):
                raise TransportError(f"bitget unified leverage change was refused: {_code_msg(status, response)}")

    # ---- account setup ----

    async def prepare(self, leg: LegKey, margin_mode: str,
                      leverage: int | None) -> str | None:
        """Perp setup: account-wide one-way mode, then the leverage of the
        margin mode this deal will trade in — read back, because this venue
        answers 00000 without applying (live-caught on V2: a deal asked 1x, the
        position opened at 10x). The margin mode itself is not set here: it
        rides on every order instead, so there is nothing to confirm. A
        diagnostic return means the setup was not confirmed."""
        if leg.market != MARKET_PERP:
            return None
        warnings: list[str] = []
        try:
            settings = await self._settings()
            if settings is None:
                return "account settings unreadable"
            hold_mode = settings.get("holdMode")
            wrote = False
            if hold_mode != _ONE_WAY:
                status, resp = await self._rest.signed(
                    "POST", "/api/v3/account/set-hold-mode", body={"holdMode": _ONE_WAY})
                if not _ok(status, resp):
                    prefix = (
                        f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: "
                        if hold_mode == "hedge_mode" else ""
                    )
                    return (
                        f"{prefix}one-way mode not set: {_code_msg(status, resp)}"
                    )
                wrote = True
            # The isolated settings row has no side. It cannot prove both
            # writes succeeded if an earlier setup was interrupted.
            if leverage and (margin_mode == "isolated" or _leverage_gap(settings, leg, margin_mode, leverage)):
                await self.set_leverage(leg, leverage, mode=margin_mode, initial=True)
                wrote = True
            if not wrote:
                return None  # already as asked — nothing written, nothing to confirm
            applied = await self._settings()
            if applied is None:
                warnings.append("setup unconfirmed: account settings unreadable")
                return "; ".join(warnings)
            applied_hold_mode = applied.get("holdMode")
            if applied_hold_mode != _ONE_WAY:
                prefix = (
                    f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: "
                    if applied_hold_mode == "hedge_mode" else ""
                )
                warnings.append(
                    f"{prefix}one-way mode not applied: holdMode={applied_hold_mode}"
                )
            if leverage:
                warnings.extend(_leverage_gap(applied, leg, margin_mode, leverage))
        except NotSentError:
            raise
        except TransportError as exc:
            warnings.append(f"venue unreachable during setup: {exc}")
        return "; ".join(warnings) or None

    async def _settings(self) -> dict | None:
        status, body = await self._rest.signed("GET", "/api/v3/account/settings")
        if not _ok(status, body):
            return None
        data = body.get("data")
        return data if isinstance(data, dict) else None

    # ---- orders ----

    def place(self, leg: LegKey, side: str, qty: str,
              client_order_id: str | None, reduce_only: bool,
              margin_mode: str) -> tuple[str, dict]:
        body: dict[str, Any] = {
            "category": _category(leg), "symbol": leg.raw_symbol, "side": side,
            "orderType": "market", "qty": qty,
        }
        if leg.market == MARKET_PERP:
            # Margin mode rides on the order here exactly as it does on V2:
            # set-leverage only fills a per-(symbol, mode) slot and does NOT
            # switch what the next order uses (live-proven — an order sent
            # after set-leverage(isolated) still executed crossed). It also
            # selects which position a reduce-only close reduces: closing an
            # isolated position without it answers 25227 "no position".
            body["marginMode"] = margin_mode
            body["reduceOnly"] = "YES" if reduce_only else "NO"
        if client_order_id:
            body["clientOid"] = client_order_id
        return "/api/v3/trade/place-order", body

    def order_query(self, leg: LegKey, order_id: str | None,
                    client_order_id: str | None) -> tuple[str, dict]:
        params = {"category": _category(leg)}
        params.update({"orderId": order_id} if order_id else {"clientOid": client_order_id})
        return "/api/v3/trade/order-info", params

    async def fill(self, leg: LegKey, row: dict,
                   order_id: str | None, *, include_fees: bool = True) -> tuple[float | None, float | None, dict[str, float]]:
        filled = parse_nonnegative_quantity(row.get("cumExecQty"))
        avg = float(row.get("avgPrice") or 0.0) or None
        fees = parse_fees(row.get("feeDetail"), amount_field="fee", currency_field="feeCoin")
        return filled, avg, fees


def _position_rows(body: Any) -> list | None:
    """`data.list` of a unified position read; None when the envelope is not
    the shape we can read (an empty account answers `list: null`)."""
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, dict) or "list" not in data:
        return None
    rows = data["list"]
    if rows is None:
        return []
    return rows if isinstance(rows, list) else None


def _one_position(rows: list, leg: LegKey, *, side_field: str, entry_field: str, endpoint: str) -> PositionSnapshot:
    """Collapse a venue position list onto the single one-way leg we own."""
    if any(isinstance(row, dict) and "hedge_mode" in (row.get("posMode"), row.get("holdMode")) for row in rows):
        raise position_mode_error("bitget hedge-mode position requires one-way mode", rows=rows,
                                  endpoint=endpoint, http_status=200)
    row = _active_margin_position(rows, leg)
    if row is None:
        return PositionSnapshot(0.0, None)
    side = str(row.get(side_field) or "").lower()
    if side not in {"long", "short"}:
        raise TransportError("bitget returned an ambiguous position side")
    qty, entry = float(row["total"]), parse_nonnegative_quantity(row.get(entry_field) or 0.0)
    if entry is None:
        raise TransportError("bitget position entry price is unreadable")
    return PositionSnapshot(
        qty if side == "long" else -qty, entry if entry > 0.0 else None,
        liquidation_price=parse_liquidation_price(row.get("liquidationPrice")),
        order_margin_mode=row.get("marginMode"),
    )


def _leverage_gap(settings: dict, leg: LegKey, margin_mode: str,
                  leverage: int) -> list[str]:
    """Both margin modes keep their own row for a symbol, so the read-back must
    match OUR row — the other one holds a stale, unrelated leverage."""
    configs = settings.get("symbolConfigList")
    entry = next(
        (
            row for row in (configs or ())
            if isinstance(row, dict)
            and row.get("symbol") == leg.raw_symbol
            and row.get("category") == _PRODUCT_TYPE
            and row.get("marginMode") == margin_mode
        ),
        None,
    )
    if entry is None:
        return [f"{margin_mode} leverage not applied"]
    applied = entry.get("leverage")
    if parse_nonnegative_quantity(applied) == leverage:
        return []
    return [f"leverage applied as {applied}, asked {leverage}"]


class BitgetAdapter:
    exchange = "bitget"
    execution_mode = "market"

    instrument_refresh_interval_sec = _META_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 rest: BitgetRest | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._rest = rest or BitgetRest(
            credentials.require("apiKey"),
            credentials.require("apiSecret"),
            credentials.require("passphrase"),
            send=send, meter=meter,
            base=settings.bitget_rest,
        )
        # Order rules as each account type's API states them: (mode, leg id).
        self._meta: dict[tuple[str, str], tuple[float, InstrumentMeta]] = {}
        self._api: _ClassicApi | _UnifiedApi | None = None
        self._api_lock = asyncio.Lock()

    async def close(self) -> None:
        await self._rest.close()

    @property
    def opening_permission_refusal(self) -> str | None:
        return self._api.opening_refusal if self._api is not None else None

    # ---- account mode ----

    async def _probe_mode(self) -> tuple[str | None, int, Any]:
        """Ask the venue which account type this key belongs to.

        Returns the raw answer rather than a verdict: verification needs to tell
        a rejected key from venue trouble, while the trading path only needs to
        know it cannot proceed. The probe doubles as the unified read-only
        check, so verification costs one request rather than two."""
        status, body = await self._rest.signed("GET", _MODE_PROBE_PATH)
        if _ok(status, body):
            return MODE_UNIFIED, status, body
        code = str(body.get("code") or "") if isinstance(body, dict) else ""
        if code == _CLASSIC_ON_UNIFIED_API and status < 500 and status not in (418, 429):
            return MODE_CLASSIC, status, body
        return None, status, body

    def _select(self, mode: str, info: Any = None) -> _ClassicApi | _UnifiedApi:
        """Install the dialect for `mode`. Callers hold `_api_lock`.

        Metadata and position state belong to the adapter. UTA uses the same
        account info response to select the mode and check opening permissions.
        """
        if self._api is None or self._api.mode != mode:
            if self._api is not None:
                log.warning("bitget account type changed %s -> %s", self._api.mode, mode)
            self._api = _UnifiedApi(self._rest) if mode == MODE_UNIFIED else _ClassicApi(self._rest)
        if isinstance(self._api, _UnifiedApi):
            self._api.observe_permissions(info)
        return self._api

    async def _dialect(self) -> _ClassicApi | _UnifiedApi:
        if self._api is None:
            async with self._api_lock:
                if self._api is None:
                    mode, status, body = await self._probe_mode()
                    if mode is None:
                        raise TransportError(
                            f"bitget account type undetermined: {_code_msg(status, body)}",
                            reject_class=_refusal_class(body))
                    self._select(mode, body.get("data"))
        return self._api

    async def verify_credentials(self) -> dict:
        """Re-resolve the account type, then run its own read-only check.

        The Guard verifies both accounts before every deal opens, so this is
        also how a live adapter follows a user who switched account type on the
        exchange — no separate mode-change machinery exists, or is needed."""
        mode, status, body = await self._probe_mode()
        if mode is None:
            # A venue that could not answer is not a verdict about the key: a
            # passphrase typo must not be reported as "try again later", and
            # venue trouble must not mark the account bad.
            if status in (418, 429) or status >= 500:
                raise CredentialVerificationUnavailable(
                    f"bitget account type probe returned HTTP {status}")
            raise CredentialVerificationError("credential_check_failed")
        info = body.get("data")
        async with self._api_lock:
            api = self._select(mode, info)
        return await api.verify(info)

    # ---- venue surface ----

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        return await (await self._dialect()).position(leg)

    async def available_funds(self, leg: LegKey):
        # A unified account pays for either market with the coin's one balance.
        if leg.market != MARKET_PERP or (await self._dialect()).mode == MODE_UNIFIED:
            return await spot_funds(self, leg)
        status, body = await self._rest.signed(
            "GET", "/api/v2/mix/account/account",
            {"symbol": leg.raw_symbol, "productType": _PRODUCT_TYPE, "marginCoin": leg.quote_asset})
        if not _ok(status, body):
            raise TransportError(f"bitget futures balance failed: HTTP {status}", reject_class=_refusal_class(body))
        return min(float(body["data"][limit]) for limit in ("crossedMaxAvailable", "isolatedMaxAvailable"))

    async def read_margin(self, leg: LegKey) -> LegMargin | None:
        api = await self._dialect()
        row = _active_margin_position(await api.position_rows(leg), leg)
        if row is None:
            return None
        mode = row.get("marginMode")
        if (mode not in {"crossed", "isolated"}
                or row.get("posMode", row.get("holdMode")) != _ONE_WAY):
            raise TransportError("bitget leverage requires a confirmed one-way margin position")
        return LegMargin("cross" if mode == "crossed" else mode, parse_leverage(row.get("leverage")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        await (await self._dialect()).set_leverage(leg, leverage, mode="crossed" if mode == "cross" else mode)

    async def refresh_instruments(self, legs) -> None:
        await asyncio.gather(*(self.instrument(leg, max_age=self.instrument_refresh_interval_sec) for leg in legs))

    async def instrument(self, leg: LegKey, *, max_age: float = _META_TTL_SEC) -> InstrumentMeta:
        while True:
            api = await self._dialect()
            meta = await self._instrument(api, leg, max_age=max_age)
            if self._api is api:
                return meta

    async def _instrument(self, api: _ClassicApi | _UnifiedApi, leg: LegKey,
                          *, max_age: float = _META_TTL_SEC) -> InstrumentMeta:
        key = (api.mode, leg.id)
        cached = self._meta.get(key)
        if cached and time.monotonic() - cached[0] < max_age:
            return cached[1]
        meta = await api.instrument(leg)
        self._meta[key] = (time.monotonic(), meta)
        return meta

    async def _meta_or_none(self, leg: LegKey, api: _ClassicApi | _UnifiedApi) -> InstrumentMeta | None:
        try:
            return await self._instrument(api, leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        wire_mode = "isolated" if margin_mode == "isolated" else "crossed"
        try:
            api = await self._dialect()
        except NotSentError:
            raise
        except TransportError as exc:
            return f"venue unreachable during setup: {exc}"
        return await api.prepare(leg, wire_mode, leverage)

    @staticmethod
    def _confirmed_margin_mode(feed: PrivateFeed | None, api, leg: LegKey) -> str | None:
        if feed is None or getattr(feed.protocol, "api", None) is not api:
            return None
        current = feed.confirmed_position(leg)
        if current is not None and current.signed_qty and current.order_margin_mode in ("isolated", "crossed"):
            return current.order_margin_mode

    async def _order_margin_mode(self, api, leg: LegKey, margin: LegMargin | None) -> str:
        """Use the instruction's explicit mode or the current perp position's bucket."""
        if leg.market != MARKET_PERP:
            return "crossed"
        if margin is not None:
            return "isolated" if margin.mode == "isolated" else "crossed"
        mode = (await api.position(leg)).order_margin_mode
        if mode not in ("crossed", "isolated"):
            raise TransportError('bitget position margin mode is not confirmed')
        return mode

    # ---- orders ----

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                        client_order_id: str | None = None, reduce_only: bool = False,
                        slippage_pct: float | None = None,
                        margin: LegMargin | None = None, *,
                        submission: Callable[[], Awaitable[ExecutionResult]] | None = None) -> ExecutionResult:
        if submission is not None:
            return await submission()
        prepared = await self._prepare_market_order(leg, side, qty, planned_price, client_order_id, reduce_only, margin)
        return prepared if isinstance(prepared, ExecutionResult) else await prepared()

    async def prepare_submission(
        self, leg: LegKey, side: str, qty: float, planned_price: float, *,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None = None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult | None:
        # Resolve the close mode at dispatch so an unsynchronized position's
        # REST read cannot hold up a companion reduction.
        if reduce_only:
            return None
        return await self._prepare_market_order(leg, side, qty, planned_price, client_order_id, False, margin)

    async def _prepare_market_order(
        self, leg: LegKey, side: str, qty: float, planned_price: float,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult:
        while True:
            try:
                api = await self._dialect()
            except NotSentError as exc:
                return exc.refusal(client_order_id)
            except TransportError as exc:
                # The account type is unknown, so nothing was signed and nothing can
                # have reached the venue: a clean local reject, not a reconciliation.
                return ExecutionResult.rejected(RejectClass.VENUE_UNAVAILABLE, str(exc), client_order_id)
            prepared = await self._prepare_with(api, leg, side, qty, planned_price, client_order_id, reduce_only, margin)
            if self._api is api:
                return prepared
            # The account type changed during preparation: its rules and route are obsolete.

    async def _prepare_with(
        self, api: _ClassicApi | _UnifiedApi, leg: LegKey, side: str, qty: float, planned_price: float,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult:
        """One account type's rules, margin mode and route for this order."""
        if not reduce_only and api.opening_refusal is not None:
            return ExecutionResult.rejected(RejectClass.PERMISSION, api.opening_refusal, client_order_id)
        meta = await self._meta_or_none(leg, api)
        base_qty_wire, _planned_price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only)
        if local_reject is not None:
            return local_reject
        # Bitget spot MARKET buys are quote-sized. The base amount remains the
        # engine's logical request and the result records the actual base fill.
        if leg.market != MARKET_PERP and side == "buy":
            quote_step = meta.market_buy_quote_step
            if quote_step is None:
                return ExecutionResult.rejected(
                    RejectClass.VENUE_UNAVAILABLE,
                    "bitget spot market-buy quote precision is unavailable",
                    client_order_id,
                )
            wire_qty = market_buy_quote(base_qty_wire, planned_price, quote_step)
            if float(wire_qty) < meta.min_notional:
                return ExecutionResult.rejected(
                    RejectClass.SIZE_LIMIT,
                    "bitget spot market-buy quote amount is below venue minimum",
                    client_order_id,
                )
        else:
            wire_qty = base_qty_wire
        requested = float(base_qty_wire)
        inferred = leg.market == MARKET_PERP and margin is None
        feed = market_feed(self, "account") if inferred else None
        confirmed = self._confirmed_margin_mode(feed, api, leg)
        token = feed.read_token(leg) if feed is not None and confirmed is None else None
        try:
            margin_mode = confirmed or await self._order_margin_mode(api, leg, margin)
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            return ExecutionResult.rejected(
                RejectClass.POSITION_PENDING, f"margin mode unreadable: {exc}", client_order_id)
        path, body = api.place(leg, side, wire_qty, client_order_id, reduce_only, margin_mode)

        def validate_api():
            if self._api is not api:
                raise NotSentError("Bitget account type changed before order submission",
                                   reject_class=RejectClass.QUOTE_CHANGED)
            if not reduce_only and api.opening_refusal is not None:
                raise NotSentError(api.opening_refusal, reject_class=RejectClass.PERMISSION)
            if inferred:
                live = market_feed(self, "account")
                current = self._confirmed_margin_mode(live, api, leg)
                if current == margin_mode:
                    return
                # A native GET has no position timestamp. Only trust it while
                # the watch it started on is still unchanged.
                if current is None and live is feed and (
                    feed is None or (token is not None and feed.read_is_current(leg, token))
                ):
                    return
                raise NotSentError("Bitget position margin mode changed before order submission",
                                   reject_class=RejectClass.POSITION_PENDING)

        return partial(self._submit_order, api, leg, requested, client_order_id, path, body, validate_api)

    async def _submit_order(self, api, leg: LegKey, requested: float, client_order_id: str | None,
                            path: str, body: dict, validate_api: Callable[[], None]) -> ExecutionResult:
        try:
            reply = await submit_request(self._rest.signed, "POST", path, body=body, validate=validate_api)
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by client id", leg.id, exc)
            return await self._finalize(leg, requested, client_order_id, None,
                                        note=f"transport error: {exc}",
                                        api=api)
        if status == 429:
            msg = resp.get("msg", "") if isinstance(resp, dict) else ""
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT, f"HTTP 429 {msg}", client_order_id, reply.retry_after_sec)
        if (status >= 500 or not isinstance(resp, dict)
                or str(resp.get("code")) in _UNCERTAIN_ORDER_CODES):
            note = f"HTTP {status} {resp.get('code') if isinstance(resp, dict) else 'invalid response'}"
            log.warning("%s place %s, reconciling by client id", leg.id, note)
            return await self._finalize(leg, requested, client_order_id, None,
                                        note=note, api=api)
        if status != 200 or resp.get("code") != "00000":
            code, msg = resp.get("code"), resp.get("msg", "")
            reject_class = classify(code, msg)
            return ExecutionResult.rejected(
                reject_class,
                f"{code} {msg}".strip(),
                client_order_id,
                reply.retry_after_sec if reject_class is RejectClass.RATE_LIMIT else None,
            )
        order_id = (resp.get("data") or {}).get("orderId")
        return await self._finalize(leg, requested, client_order_id, order_id, api=api)

    async def _finalize(self, leg: LegKey, requested: float, client_order_id: str | None,
                        order_id: str | None, note: str | None = None,
                        api=None) -> ExecutionResult:
        """Read the current order once; Guard owns retries and preserves evidence.

        Absence after a lost placement response never proves zero execution.
        """
        observed = await private_order_result(self, leg, requested, client_order_id, order_id)
        if observed is not None:
            return observed
        if client_order_id is None and order_id is None:
            return ExecutionResult(0.0, None, requested_qty=requested, unknown=True,
                             reject_reason=note or "no id to reconcile with")
        if api is None:  # recovery path: nobody placed this order in-process
            try:
                api = await self._dialect()
            except TransportError as exc:
                return ExecutionResult(0.0, None, requested_qty=requested,
                                 client_order_id=client_order_id, exchange_order_id=order_id,
                                 unknown=True, reject_reason=str(exc))
        path, params = api.order_query(leg, order_id, client_order_id)
        last_err: str | None = note
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=client_order_id,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        try:
            status, resp = await self._rest.signed("GET", path, params)
        except TransportError as exc:
            last_err = str(exc)
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or 'no terminal state'})")
        row = _order_row(resp) if _ok(status, resp) else None
        if row is None:
            last_err = f"HTTP {status} {resp.get('code') if isinstance(resp, dict) else resp}"
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or 'no terminal state'})")
        terminal = _order_state(row) not in _NON_TERMINAL
        current = await self._build_result(api, leg, requested, row, order_id, include_fees=False)
        pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
        if terminal:
            return pending
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or 'no terminal state'})")

    async def _build_result(self, api, leg: LegKey, requested: float, row: dict,
                            order_id: str | None, *, include_fees: bool = True) -> ExecutionResult:
        oid = order_id or row.get("orderId")
        cid = row.get("clientOid")
        filled, avg, fees = await api.fill(leg, row, oid, include_fees=include_fees)
        if filled is None:
            return ExecutionResult(0.0, None, requested_qty=requested, client_order_id=cid,
                             exchange_order_id=oid, unknown=True,
                             reject_reason=f"invalid terminal {api.fill_field}")
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=cid, exchange_order_id=oid,
                             reject_reason=zero_fill_reason(_order_state(row)))
        return ExecutionResult(
            filled_qty=filled, avg_price=avg, requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=cid, exchange_order_id=oid,
            allows_overfill=(
                leg.market != MARKET_PERP
                and str(row.get("side") or "").lower() == "buy"
                and str(row.get("orderType") or "").lower() == "market"
            ),
        )

    async def reconcile_order(self, leg: LegKey, requested_qty: float, client_order_id: str,
                            **_fingerprint) -> ExecutionResult:
        return await self._finalize(leg, requested_qty, client_order_id, _fingerprint.get("exchange_order_id"),
                                    note="guard recovery")

    async def execution_fees(self, leg, result, **_fingerprint):
        api = await self._dialect()
        path, params = api.order_query(leg, result.exchange_order_id, result.client_order_id)
        status, body = await self._rest.signed("GET", path, params)
        row = _order_row(body) if _ok(status, body) else None
        if row is None or _order_state(row) in _NON_TERMINAL:
            return result
        if str(row.get("orderId")) != result.exchange_order_id:
            raise TransportError("Bitget commission order identity changed")
        return await self._build_result(api, leg, result.requested_qty, row, result.exchange_order_id, include_fees=True)


def _order_row(resp: Any) -> dict | None:
    """Order lookups answer with a bare object (V3, V2 mix) or a one-row list
    (V2 spot); both dialects are read the same way."""
    data = resp.get("data") if isinstance(resp, dict) else None
    if isinstance(data, dict):
        return data
    if isinstance(data, list) and data and isinstance(data[0], dict):
        return data[0]
    return None


def _order_state(row: dict) -> str:
    return str(row.get("orderStatus") or row.get("status") or row.get("state") or "").lower()
