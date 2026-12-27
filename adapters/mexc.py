"""MEXC trade adapter (spot + USDT-M futures).

MEXC is two exchanges wearing one key. The spot API is the Binance dialect on
api.mexc.com; the futures ("contract") API on contract.mexc.com shares nothing
with it — different signature, different envelope, different order grammar —
so the adapter carries one REST client per market and branches once per method.

Spot shapes:
- Native MARKET uses type=MARKET. BUY is quote-sized (quoteOrderQty); SELL is
  base-sized (quantity). Instructions are sized in base units; the result
  records the actual base fill.
- The placement ack is ASYNCHRONOUS — no status, no fills, and
  newOrderRespType is ignored — so the terminal state comes from
  GET /api/v3/order (Bybit/OKX pattern). A zero-fill market order ends
  status=CANCELED.
- There are no Binance filters: the grid is derived from the precision fields,
  and precision violations are TRUNCATED SILENTLY rather than rejected, so the
  local quantization is the only thing standing between us and a wrong size.
- Fees are charged in USDT on BOTH sides (buys too), so spot buys leave no
  base-coin dust; they arrive from myTrades, never in the order row.
- Native MARKET has no user-supplied limit price. MEXC's matching engine owns
  its market protection; historical limit/IOC price bands are not a local cap.

Futures shapes:
- Native MARKET is order type 5. The futures schema still requires `price`,
  but with type 5 it is not the old IOC limit; the adapter sends the planned
  price only to satisfy that schema.
- Sizes are INTEGER CONTRACTS. `vol` is a count, `volScale` is 0 on every one
  of the 1069 listed contracts, and `contractSize` (base units per contract)
  ranges from 1e-05 to 1e+07. Nothing above this adapter ever sees a contract:
  quantities cross the seam in base units, and a missing contractSize is
  fail-closed because guessing 1 would be wrong for 77% of the universe.
- There is NO reduceOnly. Direction and intent travel in a single `side`:
  1 open long, 2 close short, 3 open short, 4 close long. The engine's
  (side, reduce_only) pair maps onto that totally, because a deal's buy leg is
  structurally the long one and its sell leg the short one.
- `openType` (1 isolated / 2 cross) is REQUIRED on every order, including
  closes, and `leverage` is required whenever openType is 1. The open phase
  caches both; a close that finds no cache reads them off the position rather
  than defaulting, because a wrong openType targets a position we do not have.
- Every refusal, rate limiting included, arrives inside an HTTP 200 envelope
  as `code != 0`. The HTTP status alone says nothing.
- Fees are USDT and live in the order row's takerFee/makerFee; the row's
  `fee`/`totalFee` fields are always 0, and the venue's advertised
  takerFeeRate/isZeroFeeSymbol contradicted the real charge (8 bps was taken
  from a symbol advertised as zero-fee).
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from decimal import Decimal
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
)
from executor.adapters.rest import (
    MexcFuturesRest,
    MexcRest,
    NotSentError,
    SendFn,
    TransportError,
)
from executor.adapters.verification import balance_read_error, verify_mexc
from executor.capacity import add_qty, scale_qty
from executor.common.public_errors import MARKET_API_UNSUPPORTED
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
from executor.instruments import INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.mexc_contracts import (
    PERP_CONTRACTS_PATH,
    PERP_CONTRACTS_TTL_SEC,
    PERP_RATE_LIMIT_CODE,
    ContractMetadataError,
    PerpContracts,
    perp_contract_rows,
    perp_contract_size,
    tradable_perp_contract_size,
)
from executor.models import MARKET_PERP, MARKET_SPOT, LegKey
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.mexc")

# Spot market terminal states; NEW/PARTIALLY_FILLED mean the venue is still working.
_TERMINAL = {"FILLED", "CANCELED", "PARTIALLY_CANCELED"}

_CODES: dict[str, RejectClass] = {
    **dict.fromkeys(("-2014", "-2015", "-1022", "-1021", "700001", "700002", "700003"),
                    RejectClass.PERMISSION),  # key/sign/clock
    **dict.fromkeys(("10007", "-1121"), RejectClass.VENUE_UNAVAILABLE),  # symbol not API-tradable / unknown symbol
    **dict.fromkeys(("30004", "30005"), RejectClass.INSUFFICIENT_FUNDS),
    "30087": RejectClass.PRICE_LIMIT,
    "30002": RejectClass.SIZE_LIMIT,  # live-confirmed minimum notional
    "30003": RejectClass.SIZE_INVALID,  # documented maximum quantity
    **dict.fromkeys(("429", "-1015"), RejectClass.RATE_LIMIT),
}

# Futures order type / side grammar.
_FUT_MARKET = 5
_FUT_OPEN_LONG = 1
_FUT_CLOSE_SHORT = 2
_FUT_OPEN_SHORT = 3
_FUT_CLOSE_LONG = 4
_FUT_SIDE = {
    ("buy", False): _FUT_OPEN_LONG,
    ("sell", False): _FUT_OPEN_SHORT,
    ("buy", True): _FUT_CLOSE_SHORT,
    ("sell", True): _FUT_CLOSE_LONG,
}
_ISOLATED, _CROSS = 1, 2
_LONG, _SHORT = 1, 2
_POSITION_MODE_ONE_WAY = 2
_POSITION_MODE_HEDGE = 1
# Futures order states: 1 uninformed, 2 resting, 3 filled, 4 cancelled
# (errorCode names why), 5 invalid. Both 4 and 5 are the venue's final word —
# treating 5 as non-terminal would poll it to exhaustion and then report an
# UNKNOWN that freezes the deal over an outcome the venue already stated.
_FUT_TERMINAL = {3, 4, 5}

# Futures reject codes, all provoked live.
_FUT_CLASSES: dict[str, RejectClass] = {
    "402": RejectClass.PERMISSION,          # the API key has expired
    "500": RejectClass.PERMISSION,          # returned for an invalid API key
    PERP_RATE_LIMIT_CODE: RejectClass.RATE_LIMIT,
    "513": RejectClass.PERMISSION,          # Request-Time outside the ±10min window
    "602": RejectClass.PERMISSION,          # signature mismatch
    "1001": RejectClass.VENUE_UNAVAILABLE,  # contract does not exist
    "2003": RejectClass.PRICE_LIMIT,
    "2005": RejectClass.INSUFFICIENT_FUNDS,
    "2007": RejectClass.PRICE_LIMIT,
    "2009": RejectClass.NO_POSITION,
    "2011": RejectClass.SIZE_INVALID,
    "2015": RejectClass.SIZE_INVALID,       # price/quantity precision
    "2051": RejectClass.SIZE_INVALID,       # above the per-order maximum
}
_FUT_DUPLICATE_ID = "2042"


def classify(code: Any, msg: str) -> RejectClass:
    """Live-verified codes first (see the error catalog in the onboarding doc);
    the text covers the documented-but-unseen auth family."""
    text = (msg or "").lower()
    if str(code or "") not in _CODES and any(
        marker in text for marker in ("api key", "signature", "permission", "timestamp")
    ):
        return RejectClass.PERMISSION
    return classify_reject(code, msg, _CODES)


def classify_futures(code: Any, msg: str) -> RejectClass:
    """Contract-API dialect: numeric codes with no overlap with the spot family."""
    if str(code or "") not in _FUT_CLASSES and "access denied" in (msg or "").lower():
        # The edge refused the request before MEXC saw it — a client
        # misconfiguration (User-Agent gate), never a market condition.
        return RejectClass.PERMISSION
    return classify_reject(code, msg, _FUT_CLASSES)


def _code_msg(status: int, body: Any) -> tuple[str, str]:
    if isinstance(body, dict):
        return str(body.get("code", status)), str(body.get("msg", ""))
    return str(status), str(body)[:200]


def _fut_code_msg(status: int, body: Any) -> tuple[str, str]:
    if isinstance(body, dict):
        if "raw_text" in body:
            # Non-JSON body: the edge's HTML 403, surfaced rather than parsed.
            return str(status), str(body["raw_text"])[:200]
        return str(body.get("code", status)), str(body.get("message") or body.get("msg") or "")
    return str(status), str(body)[:200]


def _fut_ok(status: int, body: Any) -> bool:
    """Success is `code == 0` inside an HTTP 200 — the status alone proves
    nothing on this API, which reports even rate limiting as 200/510."""
    return status == 200 and isinstance(body, dict) and body.get("code") == 0


def _step(precision: Any) -> float:
    """MEXC states the spot grid as a number of decimals, not a step size."""
    try:
        return float(Decimal(1).scaleb(-int(precision)))
    except (TypeError, ValueError, ArithmeticError):
        return 0.0


def _num(value: Any) -> float:
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0


class MexcAdapter:
    exchange = "mexc"
    execution_mode = "market"

    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 rest: MexcRest | None = None,
                 fut_rest: MexcFuturesRest | None = None,
                 perp_contracts: PerpContracts | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        self._catalogs = catalogs
        self._closing = False
        api_key = credentials.require("apiKey")
        api_secret = credentials.require("apiSecret")
        self._rest = rest or MexcRest(
            settings.mexc_rest_spot, api_key, api_secret, send=send, meter=meter,
        )
        self._fut = fut_rest or MexcFuturesRest(
            settings.mexc_rest_fut, api_key, api_secret, send=send, meter=meter,
        )
        self._perp_meta_cache: dict[str, tuple[dict, InstrumentMeta]] = {}
        # Guard injects one process-owned table for every account adapter.
        # Direct construction keeps an isolated table, which is useful for
        # probes and tests and avoids hidden global state outside Guard.
        self._contracts = perp_contracts or PerpContracts(PERP_CONTRACTS_TTL_SEC)
        self._contract_size: dict[str, float] = {}  # base units per contract

    async def close(self) -> None:
        self._closing = True
        await self._rest.close()
        await self._fut.close()

    async def verify_credentials(self) -> dict:
        return await verify_mexc(self._rest, self._fut)

    # ---- positions ----

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_PERP:
            return await self._perp_position(leg)
        status, body = await self._rest.signed("GET", "/api/v3/account")
        balances = body.get("balances") if isinstance(body, dict) else None
        if status != 200 or not isinstance(balances, list):
            raise balance_read_error("mexc spot balance", status,
                                     denied=classify(*_code_msg(status, body)) is RejectClass.PERMISSION)
        row = next(
            (
                item for item in balances
                if str(item.get("asset") or "").upper() == leg.base_asset.upper()
            ),
            None,
        )
        if row is None:
            return PositionSnapshot(0.0, None, 0.0)
        available = _num(row.get("free"))
        total = add_qty(available, _num(row.get("locked")))
        return PositionSnapshot(total, None, available)

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        status, body = await self._fut.signed("GET", "/api/v1/private/account/assets")
        if not _fut_ok(status, body):
            # Only the venue's own code names a refused key: 500 is also a plain HTTP outage.
            raise TransportError(f"mexc futures balance failed: HTTP {status}",
                                 reject_class=classify_futures(body.get("code"), ""))
        return next((row["availableBalance"] for row in body["data"] if row["currency"] == leg.quote_asset), 0)

    async def _perp_position(self, leg: LegKey) -> PositionSnapshot:
        row = await self._perp_position_row(leg)
        if row is None:
            return PositionSnapshot(0.0, None)
        contract_size = await self._require_contract_size(leg)
        # holdVol is a contract count and never negative: the direction lives
        # in positionType, and frozenVol is part of it (the seam's convention
        # is that the total includes externally locked size).
        qty = scale_qty(_num(row.get("holdVol")), contract_size)
        if int(row.get("positionType") or 0) == _SHORT:
            qty = -qty
        entry = _num(row.get("holdAvgPrice")) or _num(row.get("openAvgPrice"))
        return PositionSnapshot(
            qty, entry if qty and entry > 0.0 else None,
            liquidation_price=parse_liquidation_price(row.get("liquidatePrice"))
            if qty and str(row.get("openType")) == str(_ISOLATED) else None,
        )

    async def _perp_position_row(self, leg: LegKey) -> dict | None:
        """The one open position for this contract, or None when flat.

        Hedge mode is refused rather than summed: two opposite rows are two
        positions, and collapsing them would report a net the venue will not
        let a single close order act on."""
        status, body = await self._fut.signed(
            "GET", "/api/v1/private/position/open_positions",
            {"symbol": leg.raw_symbol},
        )
        if not _fut_ok(status, body):
            code, msg = _fut_code_msg(status, body)
            raise TransportError(f"mexc position query failed: {code} {msg}".strip())
        rows = body.get("data")
        if not isinstance(rows, list):
            raise TransportError("mexc position query returned no position list")
        active = [
            row for row in rows
            if isinstance(row, dict)
            and str(row.get("symbol") or "") == leg.raw_symbol
            and _num(row.get("holdVol")) > 0.0
        ]
        if len(active) > 1:
            raise TransportError(
                "mexc hedge-mode positions cannot be adopted as one leg"
            )
        return active[0] if active else None

    async def read_margin(self, leg: LegKey) -> LegMargin | None:
        row = await self._perp_position_row(leg)
        if row is None:
            return None
        return self._position_margin(row)

    @staticmethod
    def _position_margin(row: dict) -> LegMargin:
        open_type = parse_leverage(row.get("openType"))
        if open_type not in {_CROSS, _ISOLATED} or parse_leverage(row.get("positionType")) not in {_LONG, _SHORT}:
            raise TransportError("mexc position margin settings are unconfirmed")
        return LegMargin("cross" if open_type == _CROSS else "isolated", parse_leverage(row.get("leverage")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        row = await self._perp_position_row(leg)
        if row is None or self._position_margin(row).mode != mode:
            raise TransportError("mexc position changed before leverage update")
        status, body = await self._fut.signed(
            "POST", "/api/v1/private/position/change_leverage",
            body={"positionId": parse_leverage(row.get("positionId")), "leverage": leverage})
        if not _fut_ok(status, body):
            raise TransportError("mexc leverage change was refused")

    # ---- metadata ----

    async def _row(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("mexc adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("mexc adapter is closed")
        return row

    async def refresh_instruments(self, legs) -> None:
        legs = tuple(legs)
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            await self._catalogs.refresh(tuple(leg for leg in legs if leg.market != MARKET_PERP))
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        for leg in legs:
            await self.instrument(leg)


    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        try:
            if self._closing:
                raise TransportError("MEXC adapter is closed")
            if leg.market != MARKET_PERP:
                return await self._spot_meta(leg)
            row = await self._contracts.row(leg.raw_symbol, self._contract_table)
            cached = self._perp_meta_cache.get(leg.raw_symbol)
            # The bulk table owns freshness for every account. This only
            # memoizes the derived grid for the current row.
            if cached is not None and cached[0] is row:
                return cached[1]
            meta = self._perp_meta(leg, row)
            self._perp_meta_cache[leg.raw_symbol] = (row, meta)
            return meta
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise TransportError(f"invalid instrument metadata for {leg.id}: {exc}") from exc


    async def _spot_meta(self, leg: LegKey) -> InstrumentMeta:
        row = await self._row(leg)
        quote_step = _step(row.get("quoteAssetPrecision")) or None
        return InstrumentMeta(
            base_asset=row.get("baseAsset"),
            quote_asset=row.get("quoteAsset"),
            price_tick=_step(row.get("quotePrecision")),
            qty_step=_step(row.get("baseAssetPrecision")),
            # Misleading names: these two are quantities, not decimal counts.
            min_qty=_num(row.get("baseSizePrecision")),
            min_notional=_num(row.get("quoteAmountPrecision")),
            # MARKET carries no submitted price, so the matching engine rather
            # than an old limit-order band owns price protection.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            market_buy_quote_step=quote_step,
            market_buy_max_quote=positive_filter_value(row, "maxQuoteAmount"),
        )

    async def _contract_table(self) -> dict[str, dict]:
        try:
            status, body = await self._fut.public(PERP_CONTRACTS_PATH)
        except NotSentError:
            raise
        except TransportError as exc:
            raise ContractMetadataError(
                "mexc contract detail read failed", api_access="unverified", reject_class=exc.reject_class,
            ) from exc
        return perp_contract_rows(status, body)

    def _perp_meta(self, leg: LegKey, row: dict) -> InstrumentMeta:
        # Two different numbers, and confusing them is a real size error:
        # contractSize converts contracts to base units, volUnit is the step of
        # the contract COUNT. The tradeable grid is their product; the wire
        # conversion below divides by contractSize alone. The shared validator
        # is what refuses an inverse contract, where contractSize counts QUOTE
        # units instead and every size derived from it would be wrong.
        contract_size = tradable_perp_contract_size(row, leg.raw_symbol)
        vol_unit = max(1.0, _num(row.get("volUnit")))
        self._contract_size[leg.raw_symbol] = contract_size
        return InstrumentMeta(
            base_asset=row.get("baseCoin"),
            quote_asset=row.get("quoteCoin"),
            price_tick=_num(row.get("priceUnit")),
            qty_step=scale_qty(vol_unit, contract_size),
            min_qty=scale_qty(max(1.0, _num(row.get("minVol"))), contract_size),
            # The contract API states no minimum notional; the one-contract
            # floor above is the real lower bound and it is already coarse.
            min_notional=0.0,
            min_notional_reduce_only="exempt",
            # Native MARKET keeps no user limit; the matching engine owns its
            # protection even though this API requires a syntactic price field.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
        )

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return None

    async def _require_contract_size(self, leg: LegKey) -> float:
        size = self._contract_size.get(leg.raw_symbol)
        if size is None:
            row = await self._contracts.row(leg.raw_symbol, self._contract_table)
            size = perp_contract_size(row, leg.raw_symbol)
            self._contract_size[leg.raw_symbol] = size
        return size

    # ---- account setup ----

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Futures setup: one-way position mode, then per-side leverage.

        Spot has no position mode, margin mode or leverage, so it is a no-op
        (the engine only calls this for perp legs anyway). A returned string is
        a diagnostic: the requested setup was NOT confirmed."""
        if leg.market != MARKET_PERP:
            return None
        open_type = _ISOLATED if margin_mode == "isolated" else _CROSS
        warnings: list[str] = []
        try:
            await self.instrument(leg)
            warnings.extend(await self._ensure_one_way())
            if warnings:
                return "; ".join(warnings)
            if leverage:
                warnings.extend(await self._set_leverage(leg, open_type, int(leverage)))
        except NotSentError:
            raise
        except TransportError as exc:
            warnings.append(f"venue unreachable during setup: {exc}")
        if warnings:
            return "; ".join(warnings)
        return None

    async def _ensure_one_way(self) -> list[str]:
        """Read first, write only on mismatch.

        The mode is account-wide and MEXC refuses to change it while anything
        is open anywhere, so an unconditional write would fail for users who
        merely hold an unrelated futures position. In hedge mode a symbol can
        carry two opposite positions at once, which this adapter cannot adopt
        as one leg, so the mismatch itself must be reported."""
        status, body = await self._fut.signed(
            "GET", "/api/v1/private/position/position_mode",
        )
        if not _fut_ok(status, body):
            code, msg = _fut_code_msg(status, body)
            return [f"position mode unreadable: {code} {msg}".strip()]
        # This account-wide setting is safety-critical.  An absent or malformed
        # value must not quietly become 0 and be treated as a mode we can fix.
        position_mode = body.get("data")
        if type(position_mode) is not int or position_mode not in {
            _POSITION_MODE_ONE_WAY, _POSITION_MODE_HEDGE,
        }:
            return ["position mode unreadable"]
        if position_mode == _POSITION_MODE_ONE_WAY:
            return []
        status, body = await self._fut.signed(
            "POST", "/api/v1/private/position/change_position_mode",
            body={"positionMode": _POSITION_MODE_ONE_WAY},
        )
        if not _fut_ok(status, body):
            code, msg = _fut_code_msg(status, body)
            return [
                f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: account is in hedge mode "
                f"and could not be switched to one-way "
                f"({code} {msg}); close every open MEXC futures position first".strip()
            ]
        # A success envelope alone is not proof: confirm that MEXC actually
        # applied one-way mode before changing leverage or accepting an order.
        status, body = await self._fut.signed(
            "GET", "/api/v1/private/position/position_mode",
        )
        if not _fut_ok(status, body):
            code, msg = _fut_code_msg(status, body)
            return [f"position mode unreadable: {code} {msg}".strip()]
        applied_mode = body.get("data")
        if type(applied_mode) is not int or applied_mode not in {
            _POSITION_MODE_ONE_WAY, _POSITION_MODE_HEDGE,
        }:
            return ["position mode unreadable"]
        if applied_mode == _POSITION_MODE_HEDGE:
            return [
                f"{SETUP_ERROR_POSITION_MODE_MISMATCH}: account remains in hedge mode "
                "after switching to one-way"
            ]
        return []

    async def _set_leverage(self, leg: LegKey, open_type: int, leverage: int) -> list[str]:
        """Leverage is stored per (symbol, openType, position side).

        With no open position MEXC requires positionType, and it configures
        exactly the side it names — so both sides are set. A deal leg is one
        side, but which one is not known here, and the sibling call is cheap
        next to opening at the account default (a mistake this project has
        already paid for on Bitget)."""
        warnings: list[str] = []
        for position_type in (_LONG, _SHORT):
            status, body = await self._fut.signed(
                "POST", "/api/v1/private/position/change_leverage",
                body={
                    "symbol": leg.raw_symbol,
                    "openType": open_type,
                    "positionType": position_type,
                    "leverage": leverage,
                },
            )
            if not _fut_ok(status, body):
                code, msg = _fut_code_msg(status, body)
                side = "long" if position_type == _LONG else "short"
                warnings.append(f"{side} leverage not set: {code} {msg}".strip())
        return warnings

    # ---- orders ----

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                        client_order_id: str | None = None, reduce_only: bool = False,
                        slippage_pct: float | None = None,
                        margin: LegMargin | None = None, *,
                        submission: Callable[[], Awaitable[ExecutionResult]] | None = None) -> ExecutionResult:
        prepared = submission if submission is not None else await self.prepare_submission(
            leg, side, qty, planned_price, client_order_id=client_order_id, reduce_only=reduce_only, margin=margin,
        )
        return prepared if isinstance(prepared, ExecutionResult) else await prepared()

    async def _place_spot(self, leg: LegKey, side: str, qty: float, planned_price: float,
                          client_order_id: str | None) -> ExecutionResult:
        meta = await self._meta_or_none(leg)
        qty_wire, _price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=False)
        if local_reject is not None:
            return local_reject
        requested = float(qty_wire)
        cid = client_order_id or f"pt{uuid.uuid4().hex[:16]}"
        params: dict[str, Any] = {
            "symbol": leg.raw_symbol,
            "side": side.upper(),
            "type": "MARKET",
            "newClientOrderId": cid,
        }
        if side.lower() == "buy":
            quote_step = meta.market_buy_quote_step
            if quote_step is None:
                return ExecutionResult.rejected(
                    RejectClass.VENUE_UNAVAILABLE,
                    "mexc spot market-buy quote precision is unavailable",
                    cid,
                )
            quote_amount = market_buy_quote(qty_wire, planned_price, quote_step)
            if float(quote_amount) < meta.min_notional:
                return ExecutionResult.rejected(
                    RejectClass.SIZE_LIMIT,
                    "mexc spot market-buy quote amount is below venue minimum",
                    cid,
                )
            if (
                meta.market_buy_max_quote is not None
                and float(quote_amount) > meta.market_buy_max_quote
            ):
                return ExecutionResult.rejected(
                    RejectClass.SIZE_INVALID,
                    "mexc spot market-buy quote amount is above venue maximum",
                    cid,
                )
            params["quoteOrderQty"] = quote_amount
        else:
            params["quantity"] = qty_wire
        try:
            reply = await submit_request(self._rest.signed, "POST", "/api/v3/order", params)
            status, body = reply
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by client id", leg.id, exc)
            return await self._finalize(leg, requested, cid, None,
                                        note=str(exc))
        if status == 200 and isinstance(body, dict):
            order_id = str(body.get("orderId") or "") or None
            if order_id is None:
                # Accepted but unparsable ack: the order may well exist venue-side,
                # so reconcile by client id rather than risk a double via reject.
                return await self._finalize(leg, requested, cid, None,
                                            note="ack without order id")
            return await self._finalize(leg, requested, cid, order_id)
        if status >= 500 or not isinstance(body, dict):
            # The venue may have accepted the order before failing to answer —
            # only reconciliation by the client id can tell (5xx as reject would
            # let balancing double the leg).
            log.warning("%s place HTTP %s, reconciling by client id", leg.id, status)
            return await self._finalize(leg, requested, cid, None,
                                        note=f"HTTP {status}")
        code, msg = _code_msg(status, body)
        if "duplicate client order id" in msg.lower():
            # The id already exists venue-side, so an earlier attempt DID land:
            # reconcile instead of reporting a reject over real volume.
            log.warning("%s duplicate client id, reconciling", leg.id)
            return await self._finalize(leg, requested, cid, None,
                                        note="duplicate client id")
        if status == 429:
            return ExecutionResult.rejected(RejectClass.RATE_LIMIT, f"HTTP {status} {msg}".strip(),
                                      cid, reply.retry_after_sec)
        reject_class = classify(code, msg)
        return ExecutionResult.rejected(
            reject_class, f"{code} {msg}".strip(), cid,
            reply.retry_after_sec if reject_class is RejectClass.RATE_LIMIT else None)

    async def prepare_submission(
        self, leg: LegKey, side: str, qty: float, planned_price: float, *,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None = None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult:
        if leg.market != MARKET_PERP:
            return lambda: self._place_spot(leg, side, qty, planned_price, client_order_id)
        try:
            meta = await self.instrument(leg)
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except ContractMetadataError as exc:
            if exc.api_access == "disabled":
                return ExecutionResult.rejected(
                    RejectClass.VENUE_UNAVAILABLE, MARKET_API_UNSUPPORTED, client_order_id,
                )
            rejection = RejectClass.VENUE_UNAVAILABLE
            if exc.api_access == "unverified":
                rejection = (
                    RejectClass.RATE_LIMIT if exc.reject_class is RejectClass.RATE_LIMIT
                    else RejectClass.ROUTE_UNAVAILABLE
                )
            return ExecutionResult.rejected(rejection, str(exc), client_order_id)
        except TransportError as exc:
            return ExecutionResult.rejected(RejectClass.ROUTE_UNAVAILABLE, str(exc), client_order_id)
        contract_size = self._contract_size[leg.raw_symbol]
        qty_wire, market_price_wire, local_reject = prepare_order(
            meta, side, qty, planned_price, client_order_id,
            reduce_only=reduce_only)
        if local_reject is not None:
            return local_reject
        contracts = int(Fraction(qty_wire) / Fraction(str(contract_size)))
        if contracts <= 0:
            return ExecutionResult.rejected(
                RejectClass.SIZE_LIMIT,
                f"qty {qty_wire} below one contract ({contract_size})",
                client_order_id)
        requested = scale_qty(contracts, contract_size)
        cid = client_order_id or f"pt{uuid.uuid4().hex[:16]}"
        try:
            body = await self._perp_order_body(leg, side, reduce_only, contracts,
                                               market_price_wire, cid, margin)
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            return ExecutionResult.rejected(RejectClass.OTHER, str(exc), cid)
        return partial(self._submit_perp, leg, requested, cid, body, contract_size)

    async def _submit_perp(
        self, leg: LegKey, requested: float, cid: str, body: dict, contract_size: float,
    ) -> ExecutionResult:
        bind_private_contract_multiplier(self, contract_size)
        finalize = partial(self._finalize_perp, leg, requested, cid, contract_size=contract_size)
        try:
            status, reply = await submit_request(
                self._fut.signed, "POST", "/api/v1/private/order/submit", body=body,
            )
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by client id", leg.id, exc)
            return await finalize(None, note=str(exc))
        if _fut_ok(status, reply):
            # The ack carries the order id as a JSON NUMBER above 2^53 — it is
            # only ever safe as an integer/string, never as a float.
            data = reply.get("data")
            order_id = str(data) if isinstance(data, (int, str)) and str(data) else None
            if order_id is None:
                return await finalize(None, note="ack without order id")
            return await finalize(order_id)
        if status >= 500:
            log.warning("%s place HTTP %s, reconciling by client id", leg.id, status)
            return await finalize(None, note=f"HTTP {status}")
        code, msg = _fut_code_msg(status, reply)
        if code == _FUT_DUPLICATE_ID:
            # The externalOid already exists venue-side: an earlier attempt DID
            # land, so reconcile instead of reporting a reject over real volume.
            log.warning("%s duplicate external id, reconciling", leg.id)
            return await finalize(None, note="duplicate external id")
        return ExecutionResult.rejected(classify_futures(code, msg), f"{code} {msg}".strip(), cid)

    async def _perp_order_body(self, leg: LegKey, side: str, reduce_only: bool,
                               contracts: int, market_price_wire: str,
                               cid: str, margin: LegMargin | None) -> dict[str, Any]:
        """Native order params. `openType` is mandatory on every order and
        `leverage` on every isolated one. An explicit entry supplies its intent;
        other orders read the current position instead of replaying old setup."""
        if margin is not None:
            open_type = _ISOLATED if margin.mode == "isolated" else _CROSS
            leverage: int | None = margin.leverage
        else:
            row = await self._perp_position_row(leg)
            if row is None:
                raise TransportError("mexc futures leg has no margin setup")
            open_type = parse_leverage(row.get('openType'))
            if open_type not in (_ISOLATED, _CROSS):
                raise TransportError('mexc futures position margin mode is not confirmed')
            leverage = parse_leverage(row.get('leverage')) if open_type == _ISOLATED else None
        body: dict[str, Any] = {
            "symbol": leg.raw_symbol,
            # MEXC makes this field mandatory even for type=5 MARKET. It is a
            # schema value here, not a limit: matching uses the live book.
            "price": market_price_wire,
            "vol": contracts,
            "side": _FUT_SIDE[(side.lower(), reduce_only)],
            "type": _FUT_MARKET,
            "openType": open_type,
            "externalOid": cid,
        }
        if leverage:
            body["leverage"] = leverage
        return body

    # ---- terminal state (both acks are async) + reconciliation ----

    async def _finalize(self, leg: LegKey, requested: float, cid: str,
                        order_id: str | None, note: str | None = None) -> ExecutionResult:
        observed = await private_order_result(self, leg, requested, cid, order_id)
        if observed is not None:
            return observed
        params = {"symbol": leg.raw_symbol}
        if order_id:
            params["orderId"] = order_id
        else:
            params["origClientOrderId"] = cid
        last_err: str | None = None
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        try:
            status, body = await self._rest.signed("GET", "/api/v3/order", params)
        except TransportError as exc:
            last_err = str(exc)
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        if status == 200 and isinstance(body, dict) and body.get("status"):
            terminal = str(body["status"]) in _TERMINAL
            current = await self._row_result(leg, requested, cid, body, order_id)
            pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
            if terminal:
                return pending
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        code, msg = _code_msg(status, body)
        last_err = f"{code} {msg}".strip()
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")

    async def _row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                          order_id: str | None) -> ExecutionResult:
        oid = order_id or str(row.get("orderId") or "") or None
        rcid = str(row.get("clientOrderId") or cid)
        filled = parse_nonnegative_quantity(row.get("executedQty"))
        if filled is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=rcid,
                exchange_order_id=oid, unknown=True,
                reject_reason="invalid terminal executedQty",
            )
        if filled <= 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid,
                             reject_reason=zero_fill_reason(row.get("status")))
        # The venue ships both the Binance misspelling and the correct one.
        quote = _num(row.get("cummulativeQuoteQty")) or _num(row.get("cumulativeQuoteQty"))
        fees = {}
        return ExecutionResult(
            filled_qty=filled, avg_price=(quote / filled) if quote > 0 else None,
            requested_qty=requested,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()),
            client_order_id=rcid, exchange_order_id=oid,
            # MEXC spot market BUY is quote-sized on wire while the engine
            # plans in base.  Better-than-planned execution may thus return a
            # real base fill above the logical request.
            allows_overfill=(
                leg.market == MARKET_SPOT
                and str(row.get("type") or "").lower() == "market"
                and str(row.get("side") or "").lower() == "buy"
            ),
        )

    async def _finalize_perp(self, leg: LegKey, requested: float, cid: str,
                             order_id: str | None, note: str | None = None, *,
                             contract_size: float | None = None) -> ExecutionResult:
        """Futures orders are queried by id or by externalOid; both endpoints
        return the identical row, so client-id reconciliation is exact."""
        observed = await private_order_result(self, leg, requested, cid, order_id)
        if observed is not None:
            return observed
        if order_id:
            path = f"/api/v1/private/order/get/{order_id}"
        else:
            path = f"/api/v1/private/order/external/{leg.raw_symbol}/{cid}"
        last_err: str | None = None
        pending = ExecutionResult(
            0.0, None, requested_qty=requested, client_order_id=cid,
            exchange_order_id=str(order_id) if order_id is not None else None, unknown=True,
        )
        try:
            status, body = await self._fut.signed("GET", path)
        except TransportError as exc:
            last_err = str(exc)
            return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        if _fut_ok(status, body):
            row = body.get("data")
            if isinstance(row, dict):
                terminal = int(_num(row.get("state"))) in _FUT_TERMINAL
                current = await self._perp_row_result(
                    leg, requested, cid, row, order_id, contract_size=contract_size,
                )
                pending = preserve_execution_evidence(pending, current if terminal else replace(current, unknown=True))
                if terminal:
                    return pending
                return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")
        code, msg = _fut_code_msg(status, body)
        last_err = f"{code} {msg}".strip()
        return replace(pending, unknown=True, reject_reason=f"unconfirmed after lookup ({last_err or note or 'no terminal state'})")

    async def _perp_row_result(self, leg: LegKey, requested: float, cid: str, row: dict,
                               order_id: str | None, *, contract_size: float | None = None) -> ExecutionResult:
        oid = order_id or str(row.get("orderId") or "") or None
        rcid = str(row.get("externalOid") or cid)
        contracts = parse_nonnegative_quantity(row.get("dealVol"))
        if contracts is None:
            return ExecutionResult(
                0.0, None, requested_qty=requested, client_order_id=rcid,
                exchange_order_id=oid, unknown=True,
                reject_reason="invalid terminal dealVol",
            )
        if contracts == 0:
            return ExecutionResult(0.0, None, requested_qty=requested,
                             client_order_id=rcid, exchange_order_id=oid,
                             reject_reason="cancelled" if str(row.get("state")) == "4" else None)
        if contract_size is None:
            contract_size = await self._require_contract_size(leg)
        filled = scale_qty(contracts, contract_size)
        # takerFee + makerFee is the real charge; the row's `fee`/`totalFee`
        # are always zero and the contract's advertised rate is not what the
        # account is billed.
        fees = parse_fees([
            {"fee": row.get(field), "coin": row.get("feeCurrency")}
            for field in ("takerFee", "makerFee")
        ], amount_field="fee", currency_field="coin")
        avg = _num(row.get("dealAvgPrice"))
        return ExecutionResult(
            filled_qty=filled, avg_price=avg if avg > 0 else None,
            requested_qty=requested,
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
        finalize = self._finalize_perp if leg.market == MARKET_PERP else self._finalize
        return await finalize(
            leg, requested_qty, client_order_id, _fingerprint.get("exchange_order_id"),
            note="guard recovery",
        )

    async def execution_fees(self, leg, result, **_fingerprint):
        if leg.market == MARKET_PERP:
            if not result.exchange_order_id:
                return result
            status, body = await self._fut.signed("GET", f"/api/v1/private/order/get/{result.exchange_order_id}")
            row = body.get("data") if _fut_ok(status, body) else None
            if not isinstance(row, dict) or int(_num(row.get("state"))) not in _FUT_TERMINAL:
                return result
            current = await self._perp_row_result(leg, result.requested_qty, result.client_order_id, row, None)
            fees = confirmed_fees([{"fee": row.get(field), "coin": row.get("feeCurrency")} for field in ("takerFee", "makerFee")],
                amount_field="fee", currency_field="coin", zero_currency=row.get("feeCurrency"))
            return replace(current, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()))
        fees = await self._fees(leg, result.exchange_order_id, result.filled_qty)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in fees.items()))

    async def _fees(self, leg: LegKey, order_id: str | None, filled: float) -> dict[str, float]:
        """Per-coin spot fees from the trade list — the order row never carries
        them. Probe-verified USDT on both sides. Missing on any failure: the
        engine then falls back to the configured taker rate."""
        if not order_id:
            return {}
        try:
            status, body = await self._rest.signed(
                "GET", "/api/v3/myTrades", {"symbol": leg.raw_symbol, "orderId": order_id})
        except TransportError:
            log.warning("%s myTrades unavailable after fill, engine falls back to configured rate",
                        leg.id)
            return {}
        trades = body if status == 200 and isinstance(body, list) else []
        if not fills_cover_quantity(trades, filled, order_id=order_id):
            return {}
        return confirmed_fees(trades, amount_field="commission", currency_field="commissionAsset", zero_currency=leg.quote_asset)
