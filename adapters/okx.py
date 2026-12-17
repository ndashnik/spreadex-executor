"""OKX trade adapter (spot + USDT swap via V5).

Venue shapes:
- One host, one endpoint family for both markets: POST /api/v5/trade/order with
  instId (DOGE-USDT vs DOGE-USDT-SWAP). Native MARKET has no submitted price;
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
- An instrument keeps a cross and an isolated position in separate rows, each
  with its own uTime, and a closed row leaves REST: a row's time dates that
  margin bucket only (PositionSnapshot.margin_mode), never the instrument's
  position, and a flat answer has no time.
"""

from __future__ import annotations

import logging
import math
import time
import uuid
from dataclasses import replace
from decimal import ROUND_FLOOR, Decimal
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import MARGIN_MODES, TradingCredentials
from executor.adapters.dispatch import dispatch_native_position_reader, submit_request
from executor.adapters.private import placement_feed, private_order_result
from executor.adapters.quant import (
    parse_fees,
    parse_nonnegative_quantity,
    parse_position_leverage,
    prepare_order,
    snap,
    to_wire,
)
from executor.adapters.rest import NotSentError, OkxRest, SendFn, TransportError
from executor.adapters.verification import verify_okx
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
from executor.instructions import LegMargin, PositionLeverage
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, LegKey
from executor.position_diagnostics import position_mode_error
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.okx")


_TERMINAL = {"filled", "canceled", "mmp_canceled"}

_CODES: dict[str, RejectClass] = {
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
        self._states: dict[str, str] = {}
        self._ct: dict[str, tuple[float, float]] = {}  # instId -> (ctVal, lotSz contracts)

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

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            active = self._active_position(await self._position_rows(leg))
            if active is None:
                return PositionSnapshot(0.0, None)
            row, contracts = active
            multiplier = await self._require_contract_value(leg)
            qty = contracts * multiplier
            entry = float(row.get("avgPx") or 0.0)
            return PositionSnapshot(qty, entry if entry > 0.0 else None, source_time_ms=int(row.get("uTime") or 0) or None,
                                    liquidation_price=parse_liquidation_price(row.get("liqPx")) if qty else None,
                                    margin_mode=row["mgnMode"])

        status, body = await self._rest.signed(
            "GET", "/api/v5/account/balance", {"ccy": leg.base_asset},
        )
        accounts = body.get("data") if _ok(status, body) else None
        if not isinstance(accounts, list):
            raise TransportError(f"okx spot balance failed: HTTP {status}")
        details = accounts[0].get("details") if accounts else []
        row = next(
            (
                item for item in (details or [])
                if str(item.get("ccy") or "").upper()
                == leg.base_asset.upper()
            ),
            None,
        )
        if row is None:
            return PositionSnapshot(0.0, None, 0.0)
        total = max(0.0, float(row.get("cashBal") or 0.0))
        available = max(0.0, float(row.get("availBal") or 0.0))
        return PositionSnapshot(total, None, available, source_time_ms=int(row.get("uTime") or 0) or None)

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
        try:
            """Require an active instrument for new orders."""
            meta = await self._instrument(leg)
            state = self._states[leg.id]
            if state != "live":
                raise TransportError(
                    f"okx instrument {leg.raw_symbol} is not tradeable: state={state or 'unknown'}"
                )
            return meta
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc


    async def _instrument(self, leg: LegKey) -> InstrumentMeta:
        """Contract units stay readable even when new trading is suspended."""
        inst_type = self._inst_type(leg)
        row = await self._row(leg)
        state = str(row.get("state") or "")
        lot_sz = float(row.get("lotSz") or 0.0)
        min_sz = float(row.get("minSz") or 0.0)
        max_mkt_sz = float(row.get("maxMktSz") or 0.0)
        if not math.isfinite(max_mkt_sz) or max_mkt_sz <= 0.0:
            max_mkt_sz = 0.0
        if inst_type == "SWAP":
            ct_val = float(row.get("ctVal") or 0.0)
            if not math.isfinite(ct_val) or ct_val <= 0.0:
                raise TransportError(f"okx contract ctVal unavailable for {leg.raw_symbol}")
            qty_step = lot_sz * ct_val  # e.g. 0.01 ct x 1000 DOGE = 10 DOGE grid
            min_qty = min_sz * ct_val
            max_qty = max_mkt_sz * ct_val if max_mkt_sz else None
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
            # Native MARKET has no user-supplied limit price. The matching
            # engine applies its own current protection, so cached price bands
            # would only delay an order and reject a plan that may be valid now.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            base_asset=row.get("baseCcy") if inst_type == "SPOT" else row.get("ctValCcy"),
            quote_asset=row.get("quoteCcy") if inst_type == "SPOT" else row.get("settleCcy"),
        )
        if inst_type == "SWAP":
            self._ct[leg.raw_symbol] = (ct_val, lot_sz)
        self._states[leg.id] = state
        return meta

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self._instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    async def _require_contract_value(self, leg: LegKey) -> float:
        ct_val = self._ct.get(leg.raw_symbol, (0.0, 0.0))[0]
        if not math.isfinite(ct_val) or ct_val <= 0.0:
            await self._instrument(leg)
            ct_val = self._ct.get(leg.raw_symbol, (0.0, 0.0))[0]
        if not math.isfinite(ct_val) or ct_val <= 0.0:
            raise TransportError(f"okx contract ctVal unavailable for {leg.raw_symbol}")
        return ct_val

    # ---- account setup ----

    async def read_margin(self, leg: LegKey) -> PositionLeverage | None:
        rows = await self._position_rows(leg)
        if not rows:
            return None
        row = self._margin_position(rows)
        mode, leverage = row["mgnMode"], row.get("lever")
        if mode == "cross" and leverage == "":  # portfolio margin
            return None
        return PositionLeverage(mode, parse_position_leverage(leverage))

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
        mode = "isolated" if margin_mode == "isolated" else "cross"
        warnings: list[str] = []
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
                await self.set_leverage(leg, leverage, mode=mode)
        except NotSentError:
            raise
        except TransportError as exc:
            warnings.append(f"venue unreachable during setup: {exc}")
        if warnings:
            return "; ".join(warnings)
        return None

    async def _position_td_mode(self, leg: LegKey) -> str:
        """One unambiguous native margin bucket; never guess cross.

        The feed's confirmed position took its mode from the row that gave its
        quantity, stream or REST, so a refused stale frame changes neither.
        Otherwise one REST read decides.
        """
        feed = placement_feed(self)
        confirmed = feed.confirmed_position(leg) if feed is not None else None
        if confirmed is not None and confirmed.margin_mode in MARGIN_MODES:
            return confirmed.margin_mode
        return self._margin_position(await self._position_rows(leg))["mgnMode"]

    @classmethod
    def _margin_position(cls, rows: list[dict]) -> dict:
        active = cls._active_position(rows)
        if active is not None:
            return active[0]
        if len(rows) != 1 or rows[0].get("mgnMode") not in MARGIN_MODES:
            raise TransportError("okx position margin mode is ambiguous")
        return rows[0]

    # ---- orders ----

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                        client_order_id: str | None = None, reduce_only: bool = False,
                        slippage_pct: float | None = None,
                        margin: LegMargin | None = None) -> ExecutionResult:
        swap = leg.market == MARKET_PERP
        read_native = dispatch_native_position_reader() if swap else None
        previous_native = read_native() if read_native is not None and margin is not None else None
        meta = await self._meta_or_none(leg)
        if meta is not None and self._states[leg.id] != "live":
            return ExecutionResult.rejected(
                RejectClass.VENUE_UNAVAILABLE,
                f"instrument {leg.raw_symbol} is not tradeable: state={self._states[leg.id] or 'unknown'}",
                client_order_id,
            )
        if swap and self._ct.get(leg.raw_symbol, (0.0, 0.0))[0] <= 0:
            # Without ctVal a wire `sz` cannot be derived — fail closed rather
            # than guess a real order's quantity.
            return ExecutionResult.rejected(
                RejectClass.OTHER, "contract ctVal unavailable", client_order_id)
        qty_wire, _price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only)
        if local_reject is not None:
            return local_reject
        requested = float(qty_wire)
        cid = client_order_id or f"pt{uuid.uuid4().hex[:16]}"
        body: dict[str, Any] = {
            "instId": leg.raw_symbol, "side": side, "ordType": "market",
            "clOrdId": cid,
        }
        validate = None
        if swap:
            ct_val, lot_sz = self._ct[leg.raw_symbol]
            contracts = snap(requested / ct_val, lot_sz, "floor")
            if contracts <= 0:
                return ExecutionResult.rejected(
                    RejectClass.SIZE_LIMIT,
                    f"qty {qty_wire} below one contract step ({lot_sz * ct_val})",
                    client_order_id)
            requested = contracts * ct_val
            body["sz"] = to_wire(contracts, lot_sz)
            feed = placement_feed(self)
            observation = feed.read_token(leg) if margin is None and feed is not None else None
            mode_read_at = None
            if margin is not None:
                td_mode = margin.mode
            else:
                # An entry without setup and a close both use the existing
                # native bucket instead of replaying a root grant's setup.
                mode_read_at = time.monotonic()
                try:
                    td_mode = await self._position_td_mode(leg)
                except NotSentError as exc:
                    return exc.refusal(client_order_id)
                except TransportError as exc:
                    return ExecutionResult.rejected(
                        exc.reject_class if exc.reject_class in {RejectClass.PERMISSION, RejectClass.POSITION_MODE}
                        else RejectClass.POSITION_PENDING,
                        f"margin mode unreadable: {exc}", client_order_id)
            body["tdMode"] = td_mode
            if feed is not None:
                def validate_margin_mode():
                    current = feed.confirmed_position(leg)
                    native = read_native() if current is None and read_native is not None else None
                    if native is not None and (
                        native is previous_native or (mode_read_at is not None
                            and (native.read_at is None or native.read_at < mode_read_at))
                    ):
                        native = None
                    mode = current.margin_mode if current is not None and current.signed_qty else None
                    native_mode = native.margin_mode if native is not None and native.signed_qty else None
                    if margin is not None:
                        if feed.requires_position_read(leg):
                            raise NotSentError("OKX margin mode awaits a fresh position read",
                                               reject_class=RejectClass.POSITION_PENDING)
                        if (mode or native_mode) not in (None, td_mode):
                            raise NotSentError("OKX open position uses a different margin mode than the order",
                                               reject_class=RejectClass.POSITION_MODE)
                    else:
                        valid = (mode == td_mode if mode is not None
                                 else feed.read_is_current(leg, observation))
                        if not valid or (native is not None and native_mode != td_mode):
                            raise NotSentError("OKX margin mode changed before order submission",
                                               reject_class=RejectClass.QUOTE_CHANGED)

                validate = validate_margin_mode
            if reduce_only:
                body["reduceOnly"] = True
        else:
            body["sz"] = qty_wire
            body["tdMode"] = "cash"
            # OKX defaults a market buy to quote-sized `sz`. Instructions size
            # every leg in base units, so make the wire unit explicit for both
            # sides. Refuse balance-driven auto-shrinking: a lower fill caused
            # solely by insufficient funds is a clear reject, not an invisible
            # different instruction.
            body["tgtCcy"] = "base_ccy"
            body["banAmend"] = True
            # OKX supports an exchange-side slippage guard for base-sized spot
            # buys. Keep spot sells base-sized: its equivalent would require a
            # quote-sized instruction and could silently change the requested
            # base amount.
            if side == "buy" and slippage_pct is not None:
                if not math.isfinite(slippage_pct) or not 0.0 <= slippage_pct <= 5.0:
                    return ExecutionResult.rejected(
                        RejectClass.OTHER,
                        "spot market slippage must be within [0, 5] percent",
                        client_order_id,
                    )
                # OKX accepts at most two decimal places expressed as a percent.
                # Flooring keeps the venue guard no wider than the user's policy.
                venue_slippage_pct = Decimal(str(slippage_pct)).quantize(
                    Decimal("0.01"), rounding=ROUND_FLOOR,
                )
                body["slippagePct"] = format(venue_slippage_pct / 100, "f")
        try:
            reply = await submit_request(
                self._rest.signed, "POST", "/api/v5/trade/order", body=body, validate=validate,
            )
            status, resp = reply
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by clOrdId", leg.id, exc)
            return await self._finalize(leg, requested, cid, None,
                                        note=str(exc))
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
                                        note=f"HTTP {status}")
        row = _first_row(resp)
        if not _ok(status, resp) or row is None or str(row.get("sCode") or "0") != "0":
            code, msg = _code_msg(status, resp)
            reject_class = classify(code, msg)
            return ExecutionResult.rejected(
                reject_class,
                f"{code} {msg}".strip(),
                cid,
                reply.retry_after_sec
                if reject_class is RejectClass.RATE_LIMIT else None,
            )
        return await self._finalize(leg, requested, cid, str(row.get("ordId") or "") or None)

    # ---- terminal state (ack is async) + reconciliation ----

    async def _cancel_pending(self, leg: LegKey, cid: str, order_id: str | None) -> str | None:
        """Request cancellation, leaving final truth to the order-status poll."""
        body: dict[str, Any] = {"instId": leg.raw_symbol}
        if order_id:
            body["ordId"] = order_id
        else:
            body["clOrdId"] = cid
        try:
            status, resp = await self._rest.signed(
                "POST", OkxRest.CANCEL_ORDER_PATH, body=body,
            )
        except TransportError as exc:
            return f"cancel transport error: {exc}"
        row = _first_row(resp)
        if _ok(status, resp) and row is not None and str(row.get("sCode") or "0") == "0":
            return None
        code, msg = _code_msg(status, resp)
        return f"cancel not confirmed: {code} {msg}".strip()

    async def _finalize(self, leg: LegKey, requested: float, cid: str,
                        order_id: str | None, note: str | None = None) -> ExecutionResult:
        observed = await private_order_result(self, leg, requested, cid, order_id)
        if observed is not None:
            return observed
        params = {"instId": leg.raw_symbol}
        params["ordId" if order_id else "clOrdId"] = order_id or cid
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid,
            exchange_order_id=order_id, unknown=True,
        )
        last_err = note
        observed = order_id is not None
        # One status read, then one read after cancelling a proved live IOC.
        # Cancellation is not terminal evidence. Guard owns any later retries.
        for after_cancel in (False, True):
            try:
                status, resp = await self._rest.signed("GET", "/api/v5/trade/order", params)
            except TransportError as exc:
                last_err = str(exc)
                row = None
            else:
                row = _first_row(resp) if _ok(status, resp) else None
                if row is None:
                    code, msg = _code_msg(status, resp)
                    last_err = f"{code} {msg}"
            if row is not None:
                observed = True
                terminal = str(row.get("state") or "") in _TERMINAL
                current = await self._row_result(leg, requested, cid, row, order_id)
                pending = preserve_execution_evidence(
                    pending, current if terminal else replace(current, unknown=True),
                )
                if terminal:
                    return pending
            if after_cancel or not observed:
                break
            cancel_note = await self._cancel_pending(leg, cid, pending.exchange_order_id)
            last_err = cancel_note or "cancel requested; terminal state not confirmed"
        return replace(
            pending, unknown=True,
            reject_reason=f"unconfirmed after lookup ({last_err or 'no terminal state'})",
        )

    async def _row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                          order_id: str | None) -> ExecutionResult:
        multiplier = (
            await self._require_contract_value(leg)
            if leg.market == MARKET_PERP
            else 1.0
        )
        oid = order_id or str(row.get("ordId") or "") or None
        rcid = str(row.get("clOrdId") or cid)
        venue_filled = parse_nonnegative_quantity(row.get("accFillSz"))
        if venue_filled is None:
            return ExecutionResult(
                0.0,
                None,
                requested_qty=requested,
                client_order_id=rcid,
                exchange_order_id=oid,
                unknown=True,
                reject_reason="invalid terminal accFillSz",
            )
        filled = venue_filled * multiplier
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid)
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
        if leg.market == MARKET_PERP:
            try:
                await self._require_contract_value(leg)
            except Exception as exc:
                log.warning("%s: ctVal unavailable during reconciliation: %s", leg.id, exc)
                return ExecutionResult(
                    0.0,
                    None,
                    requested_qty=requested_qty,
                    client_order_id=client_order_id,
                    unknown=True,
                    reject_reason=f"contract ctVal unavailable: {exc}",
                )
        return await self._finalize(
            leg, requested_qty, client_order_id, _fingerprint.get("exchange_order_id"),
            note="guard recovery",
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        if not result.exchange_order_id:
            return result
        status, body = await self._rest.signed("GET", "/api/v5/trade/order",
            {"instId": leg.raw_symbol, "ordId": result.exchange_order_id})
        row = _first_row(body) if _ok(status, body) else None
        if row is None or row.get("state") not in {"filled", "canceled", "mmp_canceled"}:
            return result
        if (str(row.get("ordId")) != result.exchange_order_id
                or row.get("instId", leg.raw_symbol) != leg.raw_symbol):
            raise TransportError("OKX commission order identity changed")
        current = await self._row_result(leg, result.requested_qty, result.client_order_id, row, None)
        if row.get("feeCcy") and parse_nonnegative_quantity(row.get("fee")) == 0:
            return replace(current, fees=(ExecutionFee(row["feeCcy"], 0),))
        return current
