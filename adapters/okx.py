"""OKX trade adapter (spot + USDT swap via V5).

Venue shapes:
- One host, one endpoint family for both markets: POST /api/v5/trade/order with
  instId (DOGE-USDT vs DOGE-USDT-SWAP). SPOT sends `market`, SWAP sends
  `optimal_limit_ioc`: neither carries a price and neither can rest in the book.
  SPOT explicitly uses tgtCcy=base_ccy so the engine's base-sized instruction
  stays base-sized on the wire. Envelope: HTTP 200 + {code, msg, data}; success is code=="0";
  order-level rejects arrive as code "1" + data[0].sCode/sMsg.
- The place ack carries ordId only — the terminal state comes from
  GET /api/v5/trade/order (state filled|canceled), with retries owned by Guard. The
  order row carries avgPx AND cumulative fee/feeCcy inline (no fills query).
- ACCOUNT MODE GATE: acctLv=1 (Simple) cannot trade derivatives at all — the
  upgrade is a website action (API set-account-level answers 51070). Spot works
  in every mode with tdMode=cash.
- Swap sz is CONTRACTS of ctVal base units (DOGE-USDT-SWAP: 1000 DOGE), but
  lotSz can be FRACTIONAL contracts (0.01 → 10 DOGE granularity); the adapter
  owns the base↔contracts conversion and fails closed without ctVal.
- posMode is account-level net_mode (one-way); an order without the deal's
  setup uses the open position's tdMode: the private feed's confirmed position
  carries it with the quantity, else one REST position read decides.
- Cross and isolated positions have separate rows and clocks. A query by
  instId can include closed rows. Their uTime and leverage do not describe
  the next entry.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
import uuid
from dataclasses import replace
from decimal import ROUND_FLOOR, Decimal
from functools import partial
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import MARGIN_MODES, TradingCredentials
from executor.adapters.dispatch import (
    checkpoint_dispatch,
    dispatch_details,
    dispatch_native_position_reader,
    execution_attempt_id,
    note_interrupted_order,
    submit_request,
)
from executor.adapters.private import (
    bind_private_contract_multiplier,
    market_feed,
    placement_feed,
    private_order_result,
    tracked_private_order,
)
from executor.adapters.quant import (
    parse_fees,
    parse_nonnegative_quantity,
    zero_fill_reason,
    parse_position_leverage,
    prepare_order,
    spot_funds,
)
from executor.adapters.rest import NotSentError, OkxRest, SendFn, TransportError
from executor.adapters.verification import balance_read_error, verify_okx
from executor.capacity import scale_qty
from executor.execution import (
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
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
from executor.instructions import LegMargin, PositionLeverage
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.position_diagnostics import position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.okx")


_TERMINAL = {"filled", "canceled", "mmp_canceled"}
_CRYPTO_TRADE_DENIED = "50123"

_CODES: dict[str, RejectClass] = {
    _CRYPTO_TRADE_DENIED: RejectClass.PERMISSION,
    # 51010 = Simple account mode, derivatives forbidden (live)
    **dict.fromkeys(("50105", "50110", "50111", "50113", "50114", "51010"), RejectClass.PERMISSION),
    **dict.fromkeys(("51008", "59200"), RejectClass.INSUFFICIENT_FUNDS),
    # 51137/51138 buy-cap / sell-floor (live)
    **dict.fromkeys(("51006", "51052", "51137", "51138"), RejectClass.PRICE_LIMIT),
    "51020": RejectClass.SIZE_LIMIT,  # documented minimum order-size failure
    **dict.fromkeys(("51005", "51121"), RejectClass.SIZE_INVALID),  # amount bounds / lot-size multiple
    **dict.fromkeys(("51023", "51169"), RejectClass.NO_POSITION),
    **dict.fromkeys(("50011", "50061"), RejectClass.RATE_LIMIT),
}


def classify(code: Any, msg: str) -> RejectClass:
    # 51000 is a generic parameter error; only posSide identifies the
    # position-mode contract of our net-mode orders.
    if str(code).strip() == "51000" and "parameter posside error" in " ".join((msg or "").lower().split()):
        return RejectClass.POSITION_MODE
    return classify_reject(code, msg, _CODES)


def _ok(status: int, body: Any) -> bool:
    return status == 200 and isinstance(body, dict) and str(body.get("code")) == "0"


def parse_position_contracts(value: object) -> float | None:
    """A missing or malformed OKX position quantity cannot prove zero."""
    if isinstance(value, bool):
        return None
    try:
        qty = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return qty if math.isfinite(qty) else None


def _first_row(body: Any) -> dict | None:
    rows = body.get("data") if isinstance(body, dict) else None
    return rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else None


def _matches_order(row: dict, leg: LegKey, cid: str, order_id: str | None = None, *, ack: bool = False) -> bool:
    client_id = row.get("clOrdId")
    if row.get("instId", leg.raw_symbol) != leg.raw_symbol or client_id not in (None, "", cid):
        return False
    # A POST reply may omit our ID. A status lookup must prove the ID we asked for.
    if ack:
        return True
    return str(row.get("ordId") or "") == order_id if order_id else client_id == cid


def _code_msg(status: int, body: Any) -> tuple[str, str]:
    """Order-level sCode/sMsg wins over the outer envelope code/msg."""
    if isinstance(body, dict):
        row = _first_row(body)
        if row and str(row.get("sCode") or "0") != "0":
            return str(row["sCode"]), str(row.get("sMsg", ""))
        return str(body.get("code", status)), str(body.get("msg", ""))
    return str(status), str(body)[:200]


class OkxAdapter:
    exchange = "okx"
    execution_mode = "market"

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 rest: OkxRest | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._catalogs = catalogs
        self._closing = False
        self._rest = rest or OkxRest(
            credentials.require("apiKey"),
            credentials.require("apiSecret"),
            credentials.require("passphrase"),
            send=send, meter=meter, base=settings.okx_rest)
        # Position reads still need proven units if a later catalog is malformed.
        self._contract_values: dict[str, float] = {}

    async def close(self) -> None:
        self._closing = True
        await self._rest.close()

    async def verify_credentials(self) -> dict:
        return await verify_okx(self._rest)

    @staticmethod
    def _inst_type(leg: LegKey) -> str:
        return "SWAP" if leg.market == MARKET_PERP else "SPOT"

    async def _position_rows(self, leg: LegKey) -> list[dict]:
        """Read the same one-way position contract for adoption and closing."""
        status, body = await self._rest.signed(
            "GET", "/api/v5/account/positions",
            {"instType": "SWAP", "instId": leg.raw_symbol},
        )
        if not _ok(status, body):
            raise TransportError(
                f"okx position query failed: HTTP {status}",
                reject_class=classify(*_code_msg(status, body)),
            )
        rows = body.get("data")
        if not isinstance(rows, list) or any(
            not isinstance(row, dict) or row.get("instId") != leg.raw_symbol for row in rows
        ):
            raise TransportError("okx position response does not identify the requested instrument",
                                 reject_class=RejectClass.POSITION_MODE)
        if any(row.get("posSide") in ("long", "short") for row in rows):
            raise position_mode_error("okx position requires one-way mode",
                endpoint="/api/v5/account/positions", rows=rows, http_status=status)
        if any(row.get("posSide") != "net" for row in rows):
            raise TransportError("okx returned an ambiguous position side",
                                 reject_class=RejectClass.POSITION_MODE)
        return rows

    @staticmethod
    def _active_position(rows: list[dict]) -> tuple[dict, float] | None:
        active = []
        for row in rows:
            qty = parse_position_contracts(row.get("pos"))
            if qty is None:
                raise TransportError("okx position quantity is unreadable", reject_class=RejectClass.POSITION_MODE)
            if qty != 0:
                active.append((row, qty))
        if len(active) > 1:
            raise position_mode_error("okx multiple margin positions cannot be adopted as one leg",
                check="multiple_margin_positions", endpoint="/api/v5/account/positions",
                rows=[row for row, _ in active], http_status=200)
        if not active:
            return None
        row, qty = active[0]
        if row.get("mgnMode") not in MARGIN_MODES:
            raise TransportError("okx open position margin mode is unreadable",
                                 reject_class=RejectClass.POSITION_MODE)
        return row, qty

    async def _balance(self, coin: str) -> dict | None:
        status, body = await self._rest.signed("GET", "/api/v5/account/balance", {"ccy": coin})
        accounts = body.get("data") if _ok(status, body) else None
        if not isinstance(accounts, list):
            raise balance_read_error("okx balance", status,
                                     denied=classify(*_code_msg(status, body)) is RejectClass.PERMISSION)
        details = accounts[0].get("details") if accounts else []
        return next((item for item in (details or []) if str(item.get("ccy") or "").upper() == coin.upper()), None)

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            active = self._active_position(await self._position_rows(leg))
            if active is None:
                return PositionSnapshot(0.0, None)
            row, contracts = active
            multiplier = await self._require_contract_value(leg)
            qty = scale_qty(contracts, multiplier)
            entry = float(row.get("avgPx") or 0.0)
            return PositionSnapshot(qty, entry if entry > 0.0 else None, source_time_ms=int(row.get("uTime") or 0) or None,
                                    liquidation_price=parse_liquidation_price(row.get("liqPx")) if qty else None,
                                    margin_mode=row["mgnMode"])

        row = await self._balance(leg.base_asset)
        if row is None:
            return PositionSnapshot(0.0, None, 0.0)
        total = max(0.0, float(row.get("cashBal") or 0.0))
        available = max(0.0, float(row.get("availBal") or 0.0))
        return PositionSnapshot(total, None, available, source_time_ms=int(row.get("uTime") or 0) or None)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        row = await self._balance(leg.quote_asset)
        return 0 if row is None else row["availEq"]

    # ---- metadata ----

    async def _row(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("okx adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("okx adapter is closed")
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
        """Require an active instrument for new orders."""
        try:
            state, meta, _ = await self._instrument(leg)
            if state != "live":
                raise TransportError(
                    f"okx instrument {leg.raw_symbol} is not tradeable: state={state or 'unknown'}"
                )
            return meta
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc

    async def _instrument(self, leg: LegKey):
        """Contract units stay readable even when new trading is suspended."""
        state, meta, contract = self._rules(leg, await self._row(leg))
        if contract is not None:
            self._contract_values[leg.id] = contract[0]
        return state, meta, contract

    def _rules(self, leg: LegKey, row: dict):
        inst_type = self._inst_type(leg)
        state = str(row.get("state") or "")
        lot_sz = float(row.get("lotSz") or 0.0)
        min_sz = float(row.get("minSz") or 0.0)
        max_mkt_sz = float(row.get("maxMktSz") or 0.0)
        if not math.isfinite(max_mkt_sz) or max_mkt_sz <= 0.0:
            max_mkt_sz = 0.0
        contract = None
        if inst_type == "SWAP":
            ct_val = float(row.get("ctVal") or 0.0)
            if not math.isfinite(ct_val) or ct_val <= 0.0:
                raise TransportError(f"okx contract ctVal unavailable for {leg.raw_symbol}")
            contract = (ct_val, lot_sz)
            qty_step = scale_qty(lot_sz, ct_val)
            min_qty = scale_qty(min_sz, ct_val)
            max_qty = scale_qty(max_mkt_sz, ct_val) if max_mkt_sz else None
        else:
            qty_step, min_qty = lot_sz, min_sz
            max_qty = max_mkt_sz or None
        meta = InstrumentMeta(
            price_tick=float(row.get("tickSz") or 0.0),
            qty_step=qty_step,
            min_qty=min_qty,
            max_qty=max_qty,
            min_notional=0.0,  # OKX gates on minSz (base/contracts), not notional
            min_notional_reduce_only="exempt" if leg.market == MARKET_PERP else "apply",
            # Neither order type carries a price of ours. The matching
            # engine applies its own current protection, so cached price bands
            # would only delay an order and reject a plan that may be valid now.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            base_asset=row.get("baseCcy") if inst_type == "SPOT" else row.get("ctValCcy"),
            quote_asset=row.get("quoteCcy") if inst_type == "SPOT" else row.get("settleCcy"),
        )
        return state, meta, contract

    async def _require_contract_value(self, leg: LegKey) -> float:
        if leg.market != MARKET_PERP:
            raise TransportError(f"okx contract ctVal unavailable for {leg.raw_symbol}")
        if leg.id not in self._contract_values:
            await self._instrument(leg)
        return self._contract_values[leg.id]

    async def _order_units(self, leg: LegKey, cid: str, order_id: str | None) -> tuple[float | None, bool]:
        """A catalog multiplier needs corroboration after the order leaves the feed."""
        if leg.market != MARKET_PERP:
            return None, False
        if (saved := dispatch_details()) is not None:
            multiplier = parse_nonnegative_quantity(saved.get("ctVal"))
            if not multiplier:
                raise TransportError("invalid journaled OKX ctVal")
            return multiplier, False
        _, order = tracked_private_order(self, leg, cid, order_id)
        if order is not None and order.contract_multiplier is not None:
            return order.contract_multiplier, False
        return await self._require_contract_value(leg), True

    # ---- account setup ----

    async def _open_margin_position(self, leg: LegKey) -> dict | None:
        """Only an open position can supply a mode. Reject inconclusive flat reads."""
        rows = await self._position_rows(leg)
        if active := self._active_position(rows):
            return active[0]
        modes = [row.get("mgnMode") for row in rows]
        if any(mode not in MARGIN_MODES for mode in modes) or len(set(modes)) != len(modes):
            raise TransportError("okx invalid flat margin positions")
        return None

    async def read_margin(self, leg: LegKey, *, opening_mode: str | None = None) -> PositionLeverage | None:
        row = await self._open_margin_position(leg)
        if row is None:
            if opening_mode is None:
                return None
            # A flat swap has independent leverage settings for each order mode.
            if opening_mode not in MARGIN_MODES:
                raise TransportError("okx invalid opening margin mode")
            status, body = await self._rest.signed(
                "GET", "/api/v5/account/leverage-info", {"instId": leg.raw_symbol, "mgnMode": opening_mode})
            row = _first_row(body) if _ok(status, body) else None
            if (row is None or len(body["data"]) != 1 or row.get("instId") != leg.raw_symbol
                    or row.get("mgnMode") != opening_mode or row.get("posSide") != "net"):
                raise TransportError("okx leverage response does not confirm the requested net contract")
        elif row["mgnMode"] == "cross" and row.get("lever") == "":  # open portfolio margin position
            return PositionLeverage("cross", None, effective=True)
        return PositionLeverage(row["mgnMode"], parse_position_leverage(row.get("lever")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        status, body = await self._rest.signed(
            "POST", "/api/v5/account/set-leverage",
            body={"instId": leg.raw_symbol, "lever": str(leverage), "mgnMode": mode})
        if not _ok(status, body):
            raise TransportError("okx leverage change was refused")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Swap setup: ensure account-level net_mode (one-way) and set per-instId
        leverage for the deal's margin mode. Orders carry tdMode themselves."""
        if leg.market != MARKET_PERP:
            return None
        if margin_mode not in MARGIN_MODES:
            return f"{SETUP_ERROR_MARGIN_MODE_UNAVAILABLE}: swap margin mode is required"
        try:
            status, resp = await self._rest.signed("GET", "/api/v5/account/config")
            row = _first_row(resp) if _ok(status, resp) else None
            if row is None:
                code, msg = _code_msg(status, resp)
                return f"position mode unknown: {code} {msg}"
            position_mode = row.get("posMode")
            if position_mode not in {"net_mode", "long_short_mode"}:
                return f"position mode unknown: posMode={position_mode}"
            if position_mode == "long_short_mode":
                status, resp = await self._rest.signed(
                    "POST", "/api/v5/account/set-position-mode",
                    body={"posMode": "net_mode"})
                applied = _first_row(resp) if _ok(status, resp) else None
                if not applied or applied.get("posMode") != "net_mode":
                    code, msg = _code_msg(status, resp)
                    return (
                        f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: net mode not set: "
                        f"{code} {msg}"
                    )
            if leverage:
                await self.set_leverage(leg, leverage, mode=margin_mode)
        except NotSentError:
            raise
        except TransportError as exc:
            return f"venue unreachable during setup: {exc}"
        return None

    async def _position_td_mode(self, leg: LegKey, *, opening_token: tuple | None = None) -> str:
        """A closing frame keeps the previous mode for its clock only."""
        feed = placement_feed(self) or market_feed(self, "account")
        confirmed = feed.confirmed_position(leg) if feed is not None else None
        if confirmed is not None and confirmed.signed_qty and confirmed.margin_mode in MARGIN_MODES:
            return confirmed.margin_mode
        row = await self._open_margin_position(leg)
        if opening_token is not None and confirmed is not None and confirmed.signed_qty == 0:
            # From flat, REST can confirm the refusal or require reconciliation.
            # It cannot supply a mode for an entry the user did not authorize.
            if row is None and feed.read_is_current(leg, opening_token) and feed.usable(leg):
                raise NotSentError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, reject_class=RejectClass.PERMISSION)
            if row is not None and feed.usable(leg):
                feed.recheck(key=feed.key(leg))
            raise TransportError("okx flat position awaits confirmation")
        if row is not None:
            return row["mgnMode"]
        raise TransportError("okx position has no confirmed margin mode")

    # ---- orders ----

    async def prepare_submission(self, leg: LegKey, side: str, qty: float, planned_price: float, *,
                                 client_order_id: str | None, reduce_only: bool, margin: LegMargin | None = None,
                                 expected_flat: bool | None = None):
        # Check instrument, size and mode before either entry can dispatch, even
        # when the peer signs independently. Keep reductions at placement.
        args = leg, side, qty, planned_price, client_order_id, reduce_only, margin
        if reduce_only:
            return partial(self._place_order, *args)
        return await self._prepare_order(*args, expected_flat=expected_flat)

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                          client_order_id: str | None = None, reduce_only: bool = False,
                          slippage_pct: float | None = None,
                          margin: LegMargin | None = None, *, submission=None) -> ExecutionResult:
        if submission is not None:
            return await submission(slippage_pct=slippage_pct)
        return await self._place_order(leg, side, qty, planned_price, client_order_id, reduce_only,
                                       margin, slippage_pct=slippage_pct)

    async def _place_order(self, *args, slippage_pct=None) -> ExecutionResult:
        submit = await self._prepare_order(*args)
        return submit if isinstance(submit, ExecutionResult) else await submit(slippage_pct=slippage_pct)

    async def _prepare_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                             client_order_id: str | None, reduce_only: bool, margin: LegMargin | None, *,
                             expected_flat: bool | None = None):
        try:
            rules = await self._instrument(leg)
        except (TransportError, KeyError, TypeError, ValueError, ArithmeticError):
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            if leg.market == MARKET_PERP and leg.id not in self._contract_values:
                return ExecutionResult.rejected(RejectClass.OTHER, "contract ctVal unavailable", client_order_id)
            return ExecutionResult.rejected(
                RejectClass.ROUTE_UNAVAILABLE, "instrument metadata unavailable", client_order_id)
        state, meta, contract = rules
        if state != "live":
            return ExecutionResult.rejected(
                RejectClass.VENUE_UNAVAILABLE,
                f"instrument {leg.raw_symbol} is not tradeable: state={state or 'unknown'}",
                client_order_id,
            )
        qty_wire, _price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only, exact_entry=True)
        if local_reject is not None:
            return local_reject
        requested = float(qty_wire)
        rounded = requested != qty
        cid = client_order_id or f"pt{uuid.uuid4().hex[:16]}"
        body: dict[str, Any] = {
            "instId": leg.raw_symbol, "side": side, "clOrdId": cid,
        }
        if contract is not None:
            # Fills up to the venue's price limit and cancels the rest at once.
            # A swap `market` order would leave the rest working at that limit.
            body["ordType"] = "optimal_limit_ioc"
            ct_val, lot_sz = contract
            # prepare_order already floored the base quantity to a whole lot.
            # A second floor after float division can lose one valid lot.
            contracts = Decimal(qty_wire) / Decimal(str(ct_val))
            if contracts % Decimal(str(lot_sz)):
                return ExecutionResult.rejected(
                    RejectClass.SIZE_INVALID,
                    f"qty {qty_wire} is off the OKX contract grid",
                    client_order_id)
            body["sz"] = format(contracts.normalize(), "f")
            feed = placement_feed(self) or market_feed(self, "account")

            def check_position(position: PositionSnapshot | None):
                # A new entry and a top-up have different sources of tdMode.
                if expected_flat is not None and position is not None and (position.signed_qty == 0) != expected_flat:
                    if feed.usable(leg):
                        feed.recheck(key=feed.key(leg))
                    raise NotSentError("OKX position disagrees with the order ledger",
                                       reject_class=RejectClass.POSITION_PENDING)

            try:
                if expected_flat is not None:
                    if feed is None:
                        raise TransportError("okx position stream unavailable")
                    check_position(feed.position(leg))
                if margin is not None:
                    mode = margin.mode
                else:
                    observation = feed.read_token(leg) if feed is not None else None
                    mode_read_at = time.monotonic()
                    mode = await self._position_td_mode(leg, opening_token=None if reduce_only else observation)
            except NotSentError as exc:
                return exc.refusal(client_order_id)
            except TransportError as exc:
                return ExecutionResult.rejected(
                    exc.reject_class if exc.reject_class in {RejectClass.PERMISSION, RejectClass.POSITION_MODE}
                    else RejectClass.POSITION_PENDING,
                    f"margin mode unreadable: {exc}", client_order_id)
            body["tdMode"] = mode
            if reduce_only:
                body["reduceOnly"] = True
        else:
            body["ordType"] = "market"
            body["sz"] = qty_wire
            body["tdMode"] = "cash"
            # OKX defaults a market buy to quote-sized `sz`. Instructions size
            # every leg in base units, so make the wire unit explicit for both
            # sides. Refuse balance-driven auto-shrinking: a lower fill caused
            # solely by insufficient funds is a clear reject, not an invisible
            # different instruction.
            body["tgtCcy"] = "base_ccy"
            body["banAmend"] = True

        def validate(read_native=None, previous_native=None):
            # The same local facts must still hold after the journal write
            # and at the last possible check on the transport.
            try:
                current_rules = self._rules(leg, self._catalogs.cached_row(leg))
            except (RuntimeError, TransportError, KeyError, TypeError, ValueError, ArithmeticError) as exc:
                raise NotSentError("OKX instrument metadata unavailable") from exc
            if current_rules[0] != "live":
                raise NotSentError("OKX instrument is no longer tradeable",
                                   reject_class=RejectClass.VENUE_UNAVAILABLE)
            if current_rules != rules:
                raise NotSentError("OKX instrument rules changed before order submission",
                                   reject_class=RejectClass.QUOTE_CHANGED)
            if contract is None or feed is None:
                return
            current = feed.confirmed_position(leg)
            native = read_native() if current is None and read_native is not None else None
            if native is not None and (native is previous_native or (
                    margin is None and (native.read_at is None or native.read_at < mode_read_at))):
                native = None
            check_position(current or native)
            current_mode = current.margin_mode if current is not None and current.signed_qty else None
            native_mode = native.margin_mode if native is not None and native.signed_qty else None
            if margin is not None:
                if feed.requires_position_read(leg, expected_flat=expected_flat, expected_mode=mode):
                    raise NotSentError("OKX margin mode awaits a fresh position read",
                                       reject_class=RejectClass.POSITION_PENDING)
                if (current_mode or native_mode) not in (None, mode):
                    raise NotSentError("OKX open position uses a different margin mode than the order",
                                       reject_class=RejectClass.POSITION_MODE)
            else:
                valid = current_mode == mode if current_mode is not None else feed.read_is_current(leg, observation)
                if not valid or (native is not None and native_mode != mode):
                    raise NotSentError("OKX margin mode changed before order submission",
                                       reject_class=RejectClass.QUOTE_CHANGED)

        submit = partial(self._submit_order, leg, requested, body, margin, validate,
                         multiplier=contract[0] if contract else None, rounded=rounded)
        if not reduce_only:
            submit.validate_opening = validate
        return submit

    async def _submit_order(self, leg, requested, body, margin, validate, *,
                            multiplier: float | None, rounded: bool, slippage_pct=None) -> ExecutionResult:
        cid = body["clOrdId"]
        if multiplier is not None:
            bind_private_contract_multiplier(self, multiplier)
            # Bind this leg's reader before the peer can run its wire check.
            if (read_native := dispatch_native_position_reader()) is not None:
                validate = partial(validate, read_native, read_native() if margin is not None else None)
        else:
            # OKX supports an exchange-side slippage guard for base-sized spot
            # buys. Keep spot sells base-sized: its equivalent would require a
            # quote-sized instruction and could silently change the requested
            # base amount.
            if body["side"] == "buy" and slippage_pct is not None:
                if not math.isfinite(slippage_pct) or not 0.0 <= slippage_pct <= 5.0:
                    return ExecutionResult.rejected(
                        RejectClass.OTHER,
                        "spot market slippage must be within [0, 5] percent",
                        cid,
                    )
                # OKX accepts at most two decimal places expressed as a percent.
                # Flooring keeps the venue guard no wider than the user's policy.
                venue_slippage_pct = Decimal(str(slippage_pct)).quantize(
                    Decimal("0.01"), rounding=ROUND_FLOOR,
                )
                body["slippagePct"] = format(venue_slippage_pct / 100, "f")
        try:
            # Guard records the original base request. After rounding, sz × ctVal
            # no longer equals that request, so preserve the conversion before POST.
            if multiplier is not None and rounded and execution_attempt_id() is not None:
                await checkpoint_dispatch({"ctVal": multiplier})
            reply = await submit_request(
                self._rest.signed, "POST", "/api/v5/trade/order", body=body, validate=validate,
            )
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by clOrdId", leg.id, exc)
            return await self._finalize(leg, requested, cid, None,
                                        note=str(exc), multiplier=multiplier)
        except (asyncio.CancelledError, Exception):
            # A private fill can precede even the HTTP acknowledgement.
            if fill := self._private_fill(leg, cid, None, body["side"]):
                note_interrupted_order(replace(fill, unknown=True))
            raise
        if status == 429:
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT,
                f"HTTP 429 {_code_msg(status, resp)[1]}",
                cid,
                reply.retry_after_sec,
            )
        if status >= 500 or not isinstance(resp, dict):
            # 5xx: the venue may have accepted the order before failing to
            # answer — only reconciliation by the clOrdId can tell.
            log.warning("%s place HTTP %s, reconciling by clOrdId", leg.id, status)
            return await self._finalize(leg, requested, cid, None,
                                        note=f"HTTP {status}", multiplier=multiplier)
        row = _first_row(resp)
        if row is not None and not _matches_order(row, leg, cid, ack=True):
            return await self._finalize(leg, requested, cid, None,
                                        note="OKX acknowledgement identity changed", multiplier=multiplier)
        if not _ok(status, resp) or row is None or str(row.get("sCode") or "0") != "0":
            code, msg = _code_msg(status, resp)
            # An unreadable success response cannot prove that the order was refused.
            if 200 <= status < 300 and ("code" not in resp or not code.isdecimal() or code == "0"):
                return await self._finalize(leg, requested, cid, None,
                                            note="incomplete OKX acknowledgement", multiplier=multiplier)
            reject_class = classify(code, msg)
            return ExecutionResult.rejected(
                reject_class,
                "trading_permission_missing" if code == _CRYPTO_TRADE_DENIED else f"{code} {msg}".strip(),
                cid,
                reply.retry_after_sec
                if reject_class is RejectClass.RATE_LIMIT else None,
            )
        order_id = row.get("ordId")
        return await self._finalize(leg, requested, cid, str(order_id) if order_id else None,
                                    multiplier=multiplier)

    # ---- terminal state (ack is async) + reconciliation ----

    def _private_fill(self, leg, cid, order_id, side):
        """Read the latest bound fill, including partials that cannot end a wait."""
        _, order = tracked_private_order(self, leg, cid, order_id, side=side)
        if order and order.result and order.result.filled and order.result.exchange_order_id:
            return replace(order.result, unknown=True) if order.needs_read else order.result
        return None

    async def _finalize(self, leg: LegKey, requested: float, cid: str,
                        order_id: str | None, note: str | None = None, *,
                        multiplier: float | None = None, side: str | None = None) -> ExecutionResult:
        pending = None
        try:
            result = await private_order_result(self, leg, requested, cid, order_id, side=side)
            if result is not None:
                return result
            pending = ExecutionResult(0, None, requested_qty=requested, client_order_id=cid,
                                      exchange_order_id=order_id, unknown=True)
            params = {"instId": leg.raw_symbol}
            params["ordId" if order_id else "clOrdId"] = order_id or cid
            verify_size = False
            if leg.market == MARKET_PERP and multiplier is None:
                try:
                    multiplier, verify_size = await self._order_units(leg, cid, order_id)
                except (TransportError, KeyError, TypeError, ValueError, ArithmeticError) as exc:
                    return replace(pending, reject_reason=f"contract ctVal unavailable: {exc}")

            try:
                status, resp = await self._rest.signed("GET", "/api/v5/trade/order", params)
            except TransportError as exc:
                note, row = str(exc), None
            else:
                row = _first_row(resp) if _ok(status, resp) else None
                if row is None:
                    note = " ".join(_code_msg(status, resp))
            # Include fills that arrived on the socket while REST was in flight.
            fill = self._private_fill(leg, cid, order_id, side)
            pending = preserve_execution_evidence(fill, pending)
            if row is not None:
                if not _matches_order(row, leg, cid, pending.exchange_order_id) or (
                        order_id is None and row.get("clOrdId") != cid):
                    return replace(pending, reject_reason="OKX order identity changed")
                terminal = str(row.get("state") or "") in _TERMINAL
                current = self._row_result(leg, requested, cid, row, order_id,
                                           multiplier=multiplier, verify_size=verify_size)
                pending = preserve_execution_evidence(
                    pending, current if terminal else replace(current, unknown=True),
                )
                if terminal:
                    return pending
            if fill is not None and not fill.unknown:
                return preserve_execution_evidence(pending, fill)
            return replace(pending, reject_reason=f"unconfirmed after lookup ({note or 'no terminal state'})")
        except (asyncio.CancelledError, Exception):
            # Guard records the best known quantity even if the caller stopped waiting.
            fill = self._private_fill(leg, cid, pending.exchange_order_id if pending else order_id, side)
            if pending is not None:
                fill = preserve_execution_evidence(fill, pending)
            if fill is not None and (fill.filled or fill.exchange_order_id):
                note_interrupted_order(replace(fill, unknown=True))
            raise

    def _row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                    order_id: str | None, *, multiplier: float | None, verify_size: bool = False) -> ExecutionResult:
        oid = order_id or str(row.get("ordId") or "") or None
        rcid = str(row.get("clOrdId") or cid)
        venue_filled = parse_nonnegative_quantity(row.get("accFillSz"))
        invalid = None
        if venue_filled is None or (venue_filled == 0 and row.get("state") == "filled"):
            invalid = "invalid terminal accFillSz"
        elif venue_filled and leg.market == MARKET_PERP and multiplier is None:
            invalid = "OKX order has no contract value"
        elif venue_filled and verify_size:
            # After a restart the current ctVal may describe a different lot.
            # Only the original size can verify it, never a partial fill.
            size = parse_nonnegative_quantity(row.get("sz"))
            if not size or scale_qty(size, multiplier) != requested:
                invalid = "OKX order size does not confirm contract units"
        if invalid:
            return ExecutionResult(
                0.0,
                None,
                requested_qty=requested,
                client_order_id=rcid,
                exchange_order_id=oid,
                unknown=True,
                reject_reason=invalid,
            )
        filled = scale_qty(venue_filled, multiplier) if multiplier is not None else venue_filled
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid,
                             reject_reason=zero_fill_reason(row.get("state")))
        avg = float(row.get("avgPx") or 0.0)
        # The order row carries the cumulative fee inline (negative = charged).
        fees = parse_fees([row], amount_field="fee", currency_field="feeCcy")
        if fees and float(row["fee"]) > 0:
            fees = {}  # A rebate is not a commission charge.
        return ExecutionResult(
            filled_qty=filled, avg_price=avg or None, requested_qty=requested,
            fees=tuple(ExecutionFee(c, amount) for c, amount in fees.items()),
            client_order_id=rcid, exchange_order_id=oid,
        )

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        **_fingerprint,
    ) -> ExecutionResult:
        return await self._finalize(leg, requested_qty, client_order_id, _fingerprint.get("exchange_order_id"),
                                    note="guard recovery", side=_fingerprint.get("side"))

    async def execution_fees(self, leg, result, **_fingerprint):
        if not result.exchange_order_id:
            return result
        status, body = await self._rest.signed("GET", "/api/v5/trade/order",
            {"instId": leg.raw_symbol, "ordId": result.exchange_order_id})
        row = _first_row(body) if _ok(status, body) else None
        if row is None or row.get("state") not in {"filled", "canceled", "mmp_canceled"}:
            return result
        if not _matches_order(row, leg, result.client_order_id, result.exchange_order_id):
            raise TransportError("OKX commission order identity changed")
        multiplier, verify_size = await self._order_units(leg, result.client_order_id, result.exchange_order_id)
        current = self._row_result(leg, result.requested_qty, result.client_order_id, row, result.exchange_order_id,
                                   multiplier=multiplier, verify_size=verify_size)
        if not current.unknown and row.get("feeCcy") and parse_nonnegative_quantity(row.get("fee")) == 0:
            return replace(current, fees=(ExecutionFee(row["feeCcy"], 0),))
        return current
