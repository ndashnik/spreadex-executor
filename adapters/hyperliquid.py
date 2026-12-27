"""Hyperliquid spot and perpetual IOC execution.

Venue shapes:
- Auth is an *API wallet* (agent) private key, not a key/secret pair. The agent
  can trade but structurally cannot withdraw or transfer, so key safety is
  proven by `userRole` returning role="agent" rather than by a permission flag.
- **A rejected order still answers HTTP 200 with `"status":"ok"`** — the reason
  sits in `response.data.statuses[i].error`. Whole-request failures use a second
  shape, `{"status":"err","response":"<text>"}`. Both are handled here; treating
  either as success would report rejects as clean zeros.
- **A non-crossing IOC reports an `error` string too**, but it is the canary
  success case (`could not immediately match`) — a zero fill, not a reject.
  Classifying it as a reject would stop deals on a normal no-fill.
- The placement ack IS terminal (`filled` carries totalSz/avgPx/oid), unlike the
  Binance-clone venues that need a follow-up query. Reconciliation is only for
  lost requests, and uses the private stream and REST reads for the same order.
- Prices obey two rules at once: at most 5 significant figures AND at most
  `6 - szDecimals` decimals on perps, `8 - szDecimals` on spot. The binding one moves with the price, so the grid
  is derived per order by the shared quantizer instead of published per symbol.
- Positions are net-only; there is no hedge mode to configure.
- **An order larger than the free margin is silently truncated**: it fills what
  the margin covers and answers a plain `filled`, no error, no partial flag of
  any kind. The shortfall is named only on the NEXT order, as `Insufficient
  margin to place order`. The engine therefore learns of it from balancing
  (`reject_action`), never from the truncated fill itself.
- The $10 minimum is waived ONLY for an order that closes a position outright.
  A partial reduce-only under $10 is refused with `Order must have minimum value
  of $10` (live 2026-07-28), unlike Binance, which waives the gate for any
  reduce-only.
- Perp balance reads cannot gate a trade: `clearinghouseState` answered
  `accountValue: 0.0`, `withdrawable: 0.0` for an account that then filled $7.14
  of perps off its SPOT USDC (live 2026-07-28). What counts as collateral varies
  with the account mode, so only an order settles the question. Under the
  unified-account and portfolio-margin modes every balance lives in the SPOT
  clearinghouse state and each per-book state reads zero, which is why the rule
  above is a rule and not a workaround.
- Builder-deployed order books (HIP-3) namespace their coins as `<book>:<coin>`
  and are ordinary markets in every other respect. Two reads are book-scoped and
  answer for the main book when asked without one: the universe behind the
  numeric order id, and the account's positions. Both are keyed off the symbol's
  prefix here. The id itself is positional — `100000 + book * 10000 + coin` —
  and was verified live against books 1, 4, 8 and 9 on 2026-08-03.
"""

from __future__ import annotations

import hashlib
import logging
import math
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from decimal import Decimal, InvalidOperation
from functools import partial
from typing import TYPE_CHECKING, Any

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import submit_request
from executor.adapters.private import tracked_private_order
from executor.adapters.quant import (
    fills_cover_quantity,
    last_fill_time,
    minimum_order_qty,
    order_price_tick,
    parse_leverage,
    prepare_order,
    snap,
    spot_funds,
)
from executor.adapters.rest import NotSentError, SendFn, TransportError
from executor.adapters.verification import approving_account, verify_hyperliquid
from executor.budget import VenueBudget
from executor.cache import AsyncTTLCache
from executor.capacity import add_qty
from executor.execution import (
    OPEN_INTEREST_LIMIT,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_size_reject_text,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.instructions import LegMargin
from executor.instruments import HYPER_INSTRUMENT_TTL_SEC, InstrumentCatalogs
from executor.models import MARKET_PERP, MARKET_SPOT, LegKey
from executor.retry import BACKOFF_STEPS_SEC
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.adapters.evm import HyperliquidRest
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.hyperliquid")


_MIN_NOTIONAL = 10.0  # units of the quote asset
_PRICE_SIG_FIGS = 5

# A non-crossing IOC is reported as an error string but means "accepted, filled
# nothing" — the canary success. Never a reject.
_IOC_NO_MATCH = "could not immediately match"

_REJECTS: tuple[tuple[str, RejectClass], ...] = (
    ("minimum value", RejectClass.SIZE_LIMIT),
    ("invalid size", RejectClass.SIZE_INVALID),
    ("exceed margin tier limit", RejectClass.SIZE_INVALID),
    ("divisible by tick size", RejectClass.PRICE_LIMIT),
    ("invalid price", RejectClass.PRICE_LIMIT),
    ("too far from oracle", RejectClass.PRICE_LIMIT),
    ("post only", RejectClass.PRICE_LIMIT),
    ("reduce only", RejectClass.NO_POSITION),
    ("insufficient margin", RejectClass.INSUFFICIENT_FUNDS),
    ("insufficient spot balance", RejectClass.INSUFFICIENT_FUNDS),
    ("does not exist", RejectClass.PERMISSION),
    ("must deposit", RejectClass.PERMISSION),
    ("open interest is at cap", RejectClass.SYMBOL_REDUCE_ONLY),
    ("open interest is capped", RejectClass.SYMBOL_REDUCE_ONLY),
    ("open interest cap", RejectClass.SYMBOL_REDUCE_ONLY),
    ("open interest too quickly", RejectClass.SYMBOL_REDUCE_ONLY),
    ("rate limit", RejectClass.RATE_LIMIT),
)
# orderStatus reports symbolic reasons separately from the placement text.
_ORDER_STATUS_REJECTS = {
    "tickRejected": RejectClass.PRICE_LIMIT,
    "minTradeNtlRejected": RejectClass.SIZE_LIMIT,
    "minTradeSpotNtlRejected": RejectClass.SIZE_LIMIT,
    "perpMarginRejected": RejectClass.INSUFFICIENT_FUNDS,
    "reduceOnlyRejected": RejectClass.NO_POSITION,
    "badAloPxRejected": RejectClass.PRICE_LIMIT,
    "badTriggerPxRejected": RejectClass.PRICE_LIMIT,
    "positionIncreaseAtOpenInterestCapRejected": RejectClass.SYMBOL_REDUCE_ONLY,
    "positionFlipAtOpenInterestCapRejected": RejectClass.SYMBOL_REDUCE_ONLY,
    "tooAggressiveAtOpenInterestCapRejected": RejectClass.SYMBOL_REDUCE_ONLY,
    "openInterestIncreaseRejected": RejectClass.SYMBOL_REDUCE_ONLY,
    "insufficientSpotBalanceRejected": RejectClass.INSUFFICIENT_FUNDS,
    "oracleRejected": RejectClass.PRICE_LIMIT,
    "perpMaxPositionRejected": RejectClass.SIZE_INVALID,
}


def classify(message: str) -> RejectClass:
    """Map a venue error string to a reject class (live-recorded 2026-07-28).

    Hyperliquid has no numeric error codes, so matching is on substrings and the
    order of `_REJECTS` matters: reduce-only precedes the funding phrases, which
    a venue sharing one wording for both would otherwise decide. There is no
    bare "margin" catch-all on purpose — INSUFFICIENT_FUNDS ends a deal's
    accumulation, so a phrase we have never seen falls to OTHER rather than
    silently clamping a live open."""
    text = (message or "").lower()
    for needle, reject_class in _REJECTS:
        if needle in text:
            return reject_class
    return classify_size_reject_text(text) or RejectClass.OTHER


def _reject_reason(reject: RejectClass, message: str) -> str:
    if reject is RejectClass.SYMBOL_REDUCE_ONLY:
        return OPEN_INTEREST_LIMIT
    if reject is RejectClass.PRICE_LIMIT:
        if message == "oracleRejected" or "too far from oracle" in message.lower():
            return "oracle_price_limit"
        if message == "tickRejected" or "divisible by tick size" in message.lower():
            return "invalid_price_tick"
    return message


def _rejected(message: str, client_order_id: str | None) -> ExecutionResult:
    reject = classify(message)
    return ExecutionResult.rejected(reject, _reject_reason(reject, message), client_order_id)


def _cloid(client_order_id: str | None) -> str | None:
    """Map a client order ID to the venue's 128-bit format.

    Deterministic so the reconcile path recomputes the same handle."""
    if not client_order_id:
        return None
    return "0x" + hashlib.blake2b(
        client_order_id.encode(), digest_size=16).hexdigest()


def _book(raw_symbol: str) -> str:
    """Order book a symbol belongs to: `xyz:GOLD` -> `xyz`, `BTC` -> `""`.

    The venue takes the empty string as "the main book", so book-scoped reads
    need no branch on the caller's side."""
    book, separator, _ = raw_symbol.partition(":")
    return book if separator else ""


def _num(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def order_execution(order: dict, status: str) -> tuple[float, bool, RejectClass | None, str | None]:
    """Normalize the cumulative state shared by orderStatus and orderUpdates."""
    try:
        original = Decimal(str(order.get("origSz")))
        remaining = Decimal(str(order.get("sz")))
        if not (original.is_finite() and remaining.is_finite() and original > 0 and 0 <= remaining <= original):
            raise ValueError("invalid origSz/sz")
        # A terminal filled update describes the whole original order. Its sz
        # can reflect a pre-terminal remainder; prices still need fill evidence.
        filled = float(original if status == "filled" else original - remaining)
        if not math.isfinite(filled):
            raise ValueError("invalid origSz/sz")
    except (InvalidOperation, OverflowError) as exc:
        raise ValueError("invalid origSz/sz") from exc
    rejected = status == "rejected" or status.endswith("Rejected")
    terminal = rejected or status in ("filled", "canceled", "scheduledCancel") or status.endswith("Canceled")
    # A canceled remainder can carry a limit even though the trade is a fill.
    # A reject class on a positive execution would contradict the fill.
    if status == "openInterestCapCanceled" and remaining > 0:
        return filled, terminal, None if filled else RejectClass.SYMBOL_REDUCE_ONLY, OPEN_INTEREST_LIMIT
    reject = None
    if filled == 0 and status == "iocCancelRejected":
        return filled, terminal, None, "ioc_no_match"
    if filled == 0:
        reject = _ORDER_STATUS_REJECTS.get(status, RejectClass.OTHER if rejected else None)
    return filled, terminal, reject, _reject_reason(reject, status) if reject else None


def _pending_order(requested: float, client_id: str | None, reason: str, *,
                   oid: int | None = None, filled: float = 0.0) -> ExecutionResult:
    return ExecutionResult(filled, None, requested_qty=requested, client_order_id=client_id,
                           exchange_order_id=str(oid) if type(oid) is int and oid > 0 else None,
                           unknown=True, reject_reason=reason)


def spot_balance(state: Any, asset: str, token: int | None = None) -> tuple[Decimal, Decimal]:
    """Read the same total and free inventory from REST and the account stream."""
    rows = state.get("balances") if isinstance(state, dict) else None
    if not isinstance(rows, list):
        raise TransportError("invalid Hyperliquid spot balances")
    matches = [row for row in rows if isinstance(row, dict) and (
        str(row.get("coin") or "").upper() == asset
        or (token is not None and row.get("token") == token)
    )]
    if not matches:
        return Decimal(0), Decimal(0)
    if len(matches) != 1:
        raise TransportError("ambiguous Hyperliquid spot balance")
    row = matches[0]
    if str(row.get("coin") or "").upper() != asset or (
        token is not None and "token" in row and row["token"] != token
    ):
        raise TransportError("Hyperliquid spot balance identity mismatch")
    try:
        total, held = Decimal(row["total"]), Decimal(row["hold"])
        if not total.is_finite() or not held.is_finite() or held < 0:
            raise ValueError("invalid spot balance")
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise TransportError("invalid Hyperliquid spot balance amounts") from exc
    # Portfolio margin can report a borrowed balance. Project the funded
    # inventory at the time of this snapshot for Guard's spot checks.
    return max(Decimal(0), total), max(Decimal(0), total - held)


class HyperliquidAdapter:
    exchange = "hyper"
    execution_mode = "ioc"

    instrument_refresh_interval_sec = HYPER_INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings: Settings, credentials: TradingCredentials, *,
                 catalogs: InstrumentCatalogs | None = None,
                 rest: HyperliquidRest | None = None,
                 send: SendFn | None = None, meter: Meter | None = None) -> None:
        from executor.adapters.evm import HyperliquidRest

        self._catalogs = catalogs
        self._ioc_ttl_sec = settings.hyper_ioc_ttl_sec
        self.placement_recovery_delays = settings.hyper_reconcile_delays_sec
        self._rest = rest or HyperliquidRest(
            credentials.require("apiWalletPrivateKey"),
            send=send, meter=meter, base=settings.hyper_rest)
        self._master: str | None = None
        self._closing = False
        self._fee_fills = AsyncTTLCache(self._account_fills, ttl_sec=BACKOFF_STEPS_SEC[0],
                                       load_context=lambda: VenueBudget.context("background"))

    @property
    def signer_address(self) -> str:
        return self._rest.signer_address

    async def close(self) -> None:
        self._closing = True
        await self._fee_fills.close()
        await self._rest.close()

    async def verify_credentials(self) -> dict:
        result = await verify_hyperliquid(self._rest, self.signer_address)
        self.pin_remote_account(result["remoteAccountId"])
        return result

    # ---- account identity ----

    async def user_role(self, address: str) -> dict:
        """Venue's answer to "what is this address" — the key-safety proof."""
        status, body = await self._rest.info({"type": "userRole", "user": address})
        if status != 200 or not isinstance(body, dict):
            raise TransportError(f"hyperliquid userRole failed: HTTP {status}")
        return body

    async def master_address(self) -> str:
        """Account that approved this agent. Every account query keys off it —
        querying the agent address returns an empty result, not an error."""
        if self._master is None:
            role = await self.user_role(self.signer_address)
            master = approving_account(role)
            if master is None:
                raise TransportError(
                    f"hyperliquid key is not an approved agent (role={role.get('role')!r})")
            self._master = master
        return self._master

    def pin_remote_account(self, master: str) -> None:
        """Adopt the account the verifier proved, so trading never re-derives it."""
        self._master = master

    async def _spot_state(self) -> dict:
        status, body = await self._rest.info(
            {"type": "spotClearinghouseState", "user": await self.master_address()}
        )
        if status != 200 or not isinstance(body, dict):
            raise TransportError(f"hyperliquid spotClearinghouseState failed: HTTP {status}")
        return body

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        if leg.market == MARKET_SPOT:
            # The account holds the token even when one of its markets delists.
            total, free = spot_balance(await self._spot_state(), leg.base_asset)
            return PositionSnapshot(float(total), None, float(free))
        if leg.market != MARKET_PERP:
            raise TransportError(f"unsupported Hyperliquid market {leg.market}")
        master = await self.master_address()
        status, body = await self._rest.info(
            {"type": "clearinghouseState", "user": master,
             "dex": _book(leg.raw_symbol)}
        )
        rows = body.get("assetPositions") if isinstance(body, dict) else None
        if status != 200 or not isinstance(rows, list):
            raise TransportError(
                f"hyperliquid clearinghouseState failed: HTTP {status}"
            )
        matches = []
        for item in rows:
            row = item.get("position") if isinstance(item, dict) else None
            if not isinstance(row, dict) or row.get("coin") != leg.raw_symbol:
                continue
            qty = _num(row.get("szi")) or 0.0
            if qty == 0.0:
                continue
            entry = _num(row.get("entryPx"))
            matches.append((qty, entry if entry and entry > 0.0 else None, row.get("liquidationPx")))
        if len(matches) > 1:
            raise TransportError(
                "hyperliquid returned more than one position for the leg"
            )
        if not matches:
            return PositionSnapshot(0.0, None)
        qty, entry, liquidation = matches[0]
        return PositionSnapshot(qty, entry, liquidation_price=parse_liquidation_price(liquidation))

    async def available_funds(self, leg: LegKey):
        if leg.market != MARKET_PERP:
            return await spot_funds(self, leg)
        # The side that could also close a position counts it as available:
        # the smaller one is the free collateral, in every account mode.
        return min(map(float, (await self._active_asset(leg))["availableToTrade"]))

    # ---- metadata ----

    async def refresh_instruments(self, legs: Iterable[LegKey]) -> None:
        legs = tuple(legs)
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            await self._catalogs.refresh(legs)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        for leg in legs:
            await self.instrument(leg)

    async def _asset(self, leg: LegKey) -> dict:
        if self._closing:
            raise TransportError("Hyperliquid adapter is closed")
        if self._catalogs is None:
            raise TransportError("Guard public instrument catalogs are not configured")
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError(str(exc)) from exc
        if self._closing:
            raise TransportError("Hyperliquid adapter is closed")
        if leg.market == MARKET_SPOT and (
            row['baseAsset'] != leg.base_asset or row['quoteAsset'] != leg.quote_asset
        ):
            raise TransportError("Hyperliquid spot instrument identity mismatch")
        return row

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        row = await self._asset(leg)
        meta = self._instrument(row['szDecimals'], row.get('marginModes'), market=leg.market)
        if leg.market == MARKET_SPOT:
            return replace(meta, base_asset=row['baseAsset'], quote_asset=row['quoteAsset'])
        return replace(meta, quote_asset=await self._catalogs.hyper_collateral(row['collateralToken']))

    @staticmethod
    def _instrument(sz_decimals: int, margin_modes: tuple[str, ...] | None = None,
                    *, market: str = MARKET_PERP) -> InstrumentMeta:
        qty_step = Decimal(1).scaleb(-sz_decimals)
        spot = market == MARKET_SPOT
        return InstrumentMeta(
            # The common quantizer combines decimal and significant-figure
            # rules using the actual price, for planning and sending alike.
            price_tick=float(Decimal(1).scaleb(sz_decimals - (8 if spot else 6))),
            price_significant_figures=_PRICE_SIG_FIGS,
            qty_step=float(qty_step),
            min_qty=float(qty_step),
            min_notional=_MIN_NOTIONAL,
            min_notional_reduce_only="apply" if spot else "full_close",
            # Prices are bounded against the oracle, not by a published band.
            buy_price_floor_frac=None,
            buy_price_cap_frac=None,
            margin_modes=margin_modes,
        )

    # ---- account setup ----

    async def _active_asset(self, leg: LegKey) -> dict:
        master = await self.master_address()
        status, body = await self._rest.info({"type": "activeAssetData", "user": master, "coin": leg.raw_symbol})
        if status != 200 or not isinstance(body, dict) or body.get("coin") != leg.raw_symbol:
            raise TransportError(f"hyperliquid activeAssetData failed: HTTP {status}")
        return body

    async def read_margin(self, leg: LegKey) -> LegMargin:
        data = (await self._active_asset(leg)).get("leverage")
        if not isinstance(data, dict) or data.get("type") not in {"cross", "isolated"}:
            raise TransportError("hyperliquid leverage is unconfirmed")
        return LegMargin(data["type"], parse_leverage(data.get("value")))

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str) -> None:
        asset_id = (await self._asset(leg))["assetId"]
        status, body = await self._rest.action({
            "type": "updateLeverage", "asset": asset_id, "isCross": mode == "cross", "leverage": leverage,
        })
        if status != 200 or _envelope_error(body):
            raise TransportError(f"leverage not set: {_envelope_error(body) or f'HTTP {status}'}")

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        """Leverage and margin mode travel in one action; positions are net-only
        on this venue, so there is no position mode to reconcile."""
        if leg.market != MARKET_PERP or not leverage:
            return None
        try:
            await self.set_leverage(leg, leverage, mode=margin_mode or "cross")
        except NotSentError:
            raise
        except TransportError as exc:
            return f"venue unreachable during setup: {exc}"
        return None

    # ---- orders ----

    async def prepare_submission(self, leg: LegKey, side: str, qty: float, planned_price: float,
                                 *, client_order_id: str | None, reduce_only: bool,
                                 margin: LegMargin | None = None):
        if leg.market == MARKET_SPOT:
            return await self._prepare_order(leg, side, qty, planned_price, client_order_id, reduce_only)
        return None

    async def place_order(self, leg: LegKey, side: str, qty: float, limit_price: float,
                          client_order_id: str | None = None, reduce_only: bool = False,
                          slippage_pct: float | None = None, margin: LegMargin | None = None,
                          *, submission=None) -> ExecutionResult:
        if submission is None:
            submission = await self._prepare_order(leg, side, qty, limit_price, client_order_id, reduce_only)
            if isinstance(submission, ExecutionResult):
                return submission
        return await submission()

    async def _prepare_order(self, leg, side, qty, limit_price, client_order_id, reduce_only):
        try:
            row = await self._asset(leg)
            asset_id, sz_decimals = row['assetId'], row['szDecimals']
            meta = self._instrument(sz_decimals, row.get('marginModes'), market=leg.market)
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except Exception:
            log.warning("%s: metadata unavailable, rejecting order locally", leg.id, exc_info=True)
            return NotSentError("instrument metadata unavailable").refusal(client_order_id)
        if snap(
            limit_price, order_price_tick(meta, limit_price),
            "floor" if side == "buy" else "ceil",
        ) <= 0.0:
            return ExecutionResult.rejected(
                RejectClass.PRICE_LIMIT,
                f"price {limit_price:.10g} snaps to zero on the venue grid",
                client_order_id)
        position_qty = None
        venue_reduce_only = reduce_only and leg.market == MARKET_PERP
        if venue_reduce_only:
            requested_qty = snap(qty, meta.qty_step)
            if 0.0 < requested_qty < minimum_order_qty(
                meta, side, limit_price, reduce_only=True,
            ):
                # Only a full-position reduction escapes the $10 minimum. Read
                # the account only for a candidate that needs that exemption;
                # normal portions incur no additional private request.
                try:
                    position = await self.position_snapshot(leg)
                except NotSentError as exc:
                    return exc.refusal(client_order_id)
                except TransportError as exc:
                    return ExecutionResult.rejected(
                        RejectClass.VENUE_UNAVAILABLE, str(exc), client_order_id)
                try:
                    current = await self._asset(leg)
                    current = current['assetId'], current['szDecimals']
                except NotSentError as exc:
                    return exc.refusal(client_order_id)
                except TransportError:
                    return NotSentError("instrument metadata unavailable").refusal(client_order_id)
                if current != (asset_id, sz_decimals):
                    return NotSentError("instrument rules changed during position read").refusal(client_order_id)
                if (side == "buy" and position.signed_qty < 0.0) or (
                    side == "sell" and position.signed_qty > 0.0
                ):
                    position_qty = abs(position.signed_qty)
        qty_wire, price_wire, local_reject = prepare_order(
            meta, side, qty, limit_price, client_order_id,
            reduce_only=venue_reduce_only, position_qty=position_qty)
        if local_reject is not None:
            return local_reject
        if leg.market == MARKET_SPOT:
            asset_kind = "quote" if side == "buy" else "base"
            asset = row[asset_kind + "Asset"]
            try:
                _, free = spot_balance(await self._spot_state(), asset, row[asset_kind + "Token"])
                if await self._asset(leg) != row:
                    raise NotSentError("Hyperliquid spot instrument changed during balance read")
            except NotSentError as exc:
                return exc.refusal(client_order_id)
            except TransportError:
                return NotSentError("Hyperliquid spot balance is unavailable").refusal(client_order_id)
            needed = Decimal(qty_wire) * Decimal(price_wire) if side == "buy" else Decimal(qty_wire)
            if free < needed:
                return ExecutionResult.rejected(
                    RejectClass.INSUFFICIENT_FUNDS, f"insufficient Hyperliquid spot {asset} balance", client_order_id)
        return partial(self._send_order, leg, side, asset_id, qty_wire, price_wire, client_order_id, venue_reduce_only)

    async def _send_order(self, leg, side, asset_id, qty_wire, price_wire, client_order_id, reduce_only):
        requested = float(qty_wire)
        order: dict[str, Any] = {
            "a": asset_id,
            "b": side == "buy",
            "p": price_wire,
            "s": qty_wire,
            "r": bool(reduce_only),
            "t": {"limit": {"tif": "Ioc"}},
        }
        cloid = _cloid(client_order_id)
        if cloid:
            order["c"] = cloid
        try:
            reply = await submit_request(
                self._rest.action, {"type": "order", "orders": [order], "grouping": "na"}, ttl_sec=self._ioc_ttl_sec,
                reply_timeout_sec=self.placement_recovery_delays[0])
            status, body = reply
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            log.warning("%s place transport error (%s), reconciling by cloid", leg.id, exc)
            return _pending_order(requested, client_order_id, f"transport error: {exc}")
        if status == 429:
            return ExecutionResult.rejected(
                RejectClass.RATE_LIMIT, f"HTTP {status}", client_order_id,
                reply.retry_after_sec)
        if status == 408 or status >= 500 or not isinstance(body, dict):
            # The venue may have accepted the order before failing to answer;
            # a reject here would let balancing double the leg.
            log.warning("%s place HTTP %s, reconciling by cloid", leg.id, status)
            return _pending_order(requested, client_order_id, f"HTTP {status}")
        if status != 200:
            # The gateway explicitly refused the request.
            text = _envelope_error(body) or str(body)[:200]
            return _rejected(f"HTTP {status} {text}", client_order_id)
        return self._from_place(requested, client_order_id, body)

    def _from_place(self, requested: float, client_order_id: str | None, body: dict) -> ExecutionResult:
        envelope = _envelope_error(body)
        if envelope is not None:
            return _rejected(envelope, client_order_id)
        statuses = (((body.get("response") or {}).get("data") or {}).get("statuses"))
        if not isinstance(statuses, list) or not statuses:
            return _pending_order(requested, client_order_id, "unparsable order response")
        entry = statuses[0] if isinstance(statuses[0], dict) else {}
        error = entry.get("error")
        if error is not None:
            if _IOC_NO_MATCH in str(error).lower():
                # Accepted and expired with nothing filled — the canary case.
                return ExecutionResult(0.0, None, requested_qty=requested,
                                 client_order_id=client_order_id, reject_reason="ioc_no_match")
            return _rejected(str(error), client_order_id)
        filled = entry.get("filled")
        if isinstance(filled, dict):
            qty = _num(filled.get("totalSz"))
            # A zero average is no more a price than a missing one; both mean the
            # size is real but unpriced, which only the fills feed can settle.
            avg = _num(filled.get("avgPx")) or None
            oid = filled.get("oid")
            if qty is None or not math.isfinite(qty) or qty < 0:
                return _pending_order(requested, client_order_id, "unparsable fill size", oid=oid)
            if qty > 0 and (avg is None or not math.isfinite(avg) or avg <= 0):
                return _pending_order(requested, client_order_id, "fill without avgPx", oid=oid, filled=qty)
            return ExecutionResult(
                filled_qty=qty, avg_price=avg, requested_qty=requested,
                client_order_id=client_order_id,
                exchange_order_id=str(oid) if oid is not None else None)
        if "resting" in entry:
            # An IOC must never rest; treat as unresolved rather than guess.
            resting = entry["resting"]
            oid = resting.get("oid") if isinstance(resting, dict) else None
            return _pending_order(requested, client_order_id, "IOC reported resting", oid=oid)
        return _pending_order(requested, client_order_id, "unknown order status")

    async def _account_fills(self, master: str) -> dict:
        status, rows = await self._rest.info({"type": "userFills", "user": master})
        if status != 200 or not isinstance(rows, list):
            raise TransportError("Hyperliquid fill history unavailable")
        by_order = {}
        for row in rows:
            if isinstance(row, dict) and isinstance(row.get("coin"), str) and row.get("oid") is not None:
                by_order.setdefault((row["coin"], str(row["oid"])), []).append(row)
        return by_order

    async def _order_fills(self, leg: LegKey, oid: Any, quantity: float, *, metadata=False) -> list[dict]:
        if oid is None or quantity <= 0:
            return []
        master = await self.master_address()
        orders = await (self._fee_fills.get(master) if metadata else self._account_fills(master))
        fills = orders.get((leg.raw_symbol, str(oid)), [])
        return fills if fills_cover_quantity(fills, quantity, quantity_field="sz") else []

    async def _fill_price(self, leg: LegKey, oid: Any, quantity: float) -> float | None:
        """Recover the cumulative price only once the fill feed covers the order."""
        try:
            fills = await self._order_fills(leg, oid, quantity)
        except TransportError:
            return None
        if not fills:
            return None
        notional = 0.0
        for fill in fills:
            price = _num(fill.get("px"))
            if price is None or not math.isfinite(price) or price <= 0:
                return None
            notional += float(fill["sz"]) * price
        return notional / quantity

    async def _resolve_terminal(self, leg: LegKey, result: ExecutionResult, tracked, checkpoint) -> ExecutionResult:
        """Merge events received during the REST reads before confirming a final size."""
        def with_stream(current: ExecutionResult) -> ExecutionResult:
            if tracked is None or tracked.exchange_id != current.exchange_order_id:
                return current
            merged = tracked.merge_result(current)
            # REST proves the final size. A trade can supply its exact price
            # before the terminal status arrives on the private stream.
            if current.unknown and merged.avg_price is not None and merged.filled_qty == current.filled_qty:
                return replace(merged, unknown=False)
            return merged

        terminal = with_stream(result)
        if not terminal.filled or terminal.avg_price is not None or terminal.filled_qty != result.filled_qty:
            return terminal
        if checkpoint is not None:
            await checkpoint(terminal)
        avg = await self._fill_price(leg, terminal.exchange_order_id, terminal.filled_qty)
        if avg is not None:
            terminal = replace(terminal, avg_price=avg, unknown=False)
        return with_stream(terminal)

    async def reconcile_order(self, leg: LegKey, requested_qty: float,
                              client_order_id: str, *, exchange_order_id: str | None = None,
                              search_history: bool = False, invalidate_missing: bool = False,
                              side: str | None = None,
                              checkpoint: Callable[[ExecutionResult], Awaitable[None]] | None = None,
                              **_fingerprint) -> ExecutionResult:
        """Read one result for Guard. A lookup miss never proves a zero fill."""
        _, tracked = tracked_private_order(self, leg, client_order_id, exchange_order_id)

        def stream_result():
            if tracked is None or tracked.result is None:
                return None
            # An inconsistent stream can still establish the order ID and
            # a lower bound, but the addressed read must confirm the size.
            result = tracked.result
            return replace(result, requested_qty=requested_qty, unknown=result.unknown or tracked.needs_read,
                           reject_class=None if tracked.needs_read else result.reject_class)

        cached = stream_result()
        if cached is not None:
            if not cached.unknown:
                return cached
            if cached.exchange_order_id is not None:
                exchange_order_id = cached.exchange_order_id
                if cached.filled and not tracked.needs_read and tracked.terminal_qty == cached.filled_qty:
                    # The status frame already proves the final size. Fetch only
                    # fills if they arrived before the stream could bind the oid.
                    return await self._resolve_terminal(leg, cached, tracked, checkpoint)
        oid = int(exchange_order_id) if exchange_order_id is not None else None
        cloid = _cloid(client_order_id)
        pending = cached or _pending_order(requested_qty, client_order_id, "unconfirmed after guard recovery", oid=oid)
        try:
            master = await self.master_address()
            status, body = await self._rest.info({"type": "orderStatus", "user": master, "oid": oid or cloid})
            if status != 200 or not isinstance(body, dict):
                return replace(pending, reject_reason=f"{pending.reject_reason} (HTTP {status})")
            state = body.get("status")
            if state == "order":
                row = body.get("order")
            elif state == "unknownOid":
                pending = replace(pending, reject_reason="unconfirmed after guard recovery (unknownOid)")
                if not search_history:
                    return pending
                status, history = await self._rest.info({"type": "historicalOrders", "user": master})
                if status != 200 or not isinstance(history, list):
                    return pending
                matches = [item for item in history if isinstance(item, dict)
                           and isinstance(order := item.get("order"), dict)
                           and (order.get("oid") == oid if oid is not None else str(order.get("cloid")).lower() == cloid)]
                if len(matches) != 1:
                    if not matches and oid is None and not pending.filled and invalidate_missing:
                        latest = stream_result()
                        if latest is not None and (latest.exchange_order_id is not None or latest.filled):
                            return latest
                        if await self._rest.invalidate_pending_order():
                            return replace(pending, unknown=False, reject_reason="Hyperliquid nonce invalidated")
                    return pending
                row = matches[0]
            else:
                return pending
        except TransportError as exc:
            return replace(pending, reject_reason=f"{pending.reject_reason} ({exc})")

        order = row.get("order") if isinstance(row, dict) else None
        if not isinstance(order, dict) or order.get("coin") != leg.raw_symbol:
            return pending
        resolved_oid = order.get("oid")
        reported_cloid = order.get("cloid")
        reported_side = order.get("side")
        if (type(resolved_oid) is not int or resolved_oid <= 0 or (oid is not None and resolved_oid != oid)
                or (reported_cloid is not None and str(reported_cloid).lower() != cloid)
                or (side is not None and reported_side is not None and reported_side != ("B" if side == "buy" else "A"))):
            return pending
        pending = replace(pending, exchange_order_id=str(resolved_oid))
        order_status = row.get("status")
        if not isinstance(order_status, str):
            return pending
        try:
            filled, terminal, reject, reason = order_execution(order, order_status)
        except ValueError:
            return replace(pending, reject_reason="invalid origSz/sz in orderStatus")
        avg = pending.avg_price if pending.filled_qty == filled else None
        result = ExecutionResult(filled, avg, requested_qty=requested_qty, client_order_id=client_order_id,
                                 exchange_order_id=str(resolved_oid), reject_class=reject,
                                 reject_reason=reason if terminal else order_status,
                                 unknown=not terminal or (filled > 0 and avg is None))
        result = preserve_execution_evidence(pending, result)
        if not terminal or result.filled_qty != filled:
            return result
        return await self._resolve_terminal(leg, result, tracked, checkpoint)

    async def execution_fees(self, leg, result, **_fingerprint):
        fills = await self._order_fills(leg, result.exchange_order_id, result.filled_qty, metadata=True)
        if not fills:
            return result
        amounts = {}
        for fill in fills:
            coin, fee = str(fill["feeToken"]), max(0.0, float(fill["fee"]))
            amounts[coin] = add_qty(amounts.get(coin, 0), fee)
        stamp = result.filled_at_ms or last_fill_time(fills)
        return replace(result, fees=tuple(ExecutionFee(coin, amount) for coin, amount in amounts.items()),
                       filled_at_ms=stamp, needs_fill_time=result.needs_fill_time and stamp is None)


def _envelope_error(body: Any) -> str | None:
    """Whole-request failure shape: {"status":"err","response":"<text>"}."""
    if not isinstance(body, dict) or body.get("status") != "err":
        return None
    response = body.get("response")
    return str(response) if response is not None else "venue rejected the request"
