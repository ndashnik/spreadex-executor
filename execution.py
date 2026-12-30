"""Exchange execution results, instrument metadata and adapter contracts.

Sizes are base quantity, prices are floats. Each live adapter owns the
exchange-precision rounding.

Contract (frozen 2026-07-17 from live probes on Binance/Bitget):

- `place_order` returns a TERMINAL result. The native immediate-order type is
  owned by the adapter: Binance uses `MARKET`; venues not migrated yet use IOC.
  The adapter obtains the final result before returning. On a lost response / 5xx
  it first reconciles by `client_order_id` (the original order may have executed)
  and reports `unknown=True` only when reconciliation itself failed.
- A result with `filled_qty > 0` MUST carry `avg_price`. A fill whose price
  never resolved cannot be booked — the engine converts such results to
  UNKNOWN (the deal remains visible but new instructions are frozen pending
  manual reconciliation) rather than corrupt its accounting.
- Fees are reported as the exchange charged them — per coin, positive amounts.
  Spot buys are commonly charged in the BASE coin (received qty shrinks); the
  engine nets that out in its position ledger while keeping the venue fill as
  execution progress. Empty fees mean the commission is unknown: expenses use
  the configured taker rate and never make the order's outcome unknown.
- Rejects carry a `RejectClass` for the caller's instruction policy.
"""

import enum
import math
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from decimal import Decimal
from fractions import Fraction
from typing import TYPE_CHECKING, Literal, Protocol

from executor.adapters.credentials import MARGIN_MODES
from executor.capacity import exact
from executor.common.public_errors import normalize_execution_error_code
from executor.models import LegKey

if TYPE_CHECKING:
    from executor.instructions import LegMargin


# A local, pre-admission pacing refusal. Unlike an exchange/IP throttle it
# delays entries only; position reductions may still proceed.
ORDER_INTERVAL_PENDING = "order_interval_pending"
ENTRY_GRID_CHANGED = "entry_grid_changed"
OPEN_INTEREST_LIMIT = "open_interest_limit"
# A generic cancellation describes the outcome, these codes also explain it.
ZERO_FILL_CAUSES = frozenset({"market_price_limit", "ioc_no_match"})
SYMBOL_NOT_WHITELISTED = "symbol_not_whitelisted"
# An order's repeated entries reached their turnover limit; only a new order opens more.
ENTRY_TURNOVER_LIMIT = "entry_turnover_limit"


def account_readiness_status(reason: str | None) -> str:
    """Share account diagnostics between admission and background recovery."""
    code = normalize_execution_error_code(reason, fallback_code="service_unavailable")
    if code == "binance_alpha_session_expired":
        return "expired"
    return ("temporarily_unavailable" if code in {
        "service_unavailable", "rate_limited", "capacity_exhausted",
    } else "attention")


# `TradeAdapter.prepare_leg` keeps detailed diagnostics inside Guard. This
# marker is emitted only after an adapter read a confirmed non-one-way mode.
SETUP_ERROR_POSITION_MODE_MISMATCH = "position_mode_mismatch"
# The venue does not offer the requested margin mode for this instrument or account.
SETUP_ERROR_MARGIN_MODE_UNAVAILABLE = "margin_mode_unavailable"


class UnsupportedAccountMargin(ValueError):
    """The account has a confirmed mode in which no entry is supported."""


@dataclass(frozen=True)
class ExecutionScope:
    """Immutable user authorization attached to one live deal."""

    user_id: int
    deal_id: str
    grant_id: str
    buy_account_id: str
    sell_account_id: str
    buy_leg: LegKey
    sell_leg: LegKey
    anchor: Mapping[str, object]
    order_id: str | None = None
    authorization_id: str | None = None

    def account_for(self, leg: LegKey) -> tuple[str, str]:
        if leg == self.buy_leg:
            return self.buy_account_id, "buy"
        if leg == self.sell_leg:
            return self.sell_account_id, "sell"
        raise ValueError(f"leg {leg.id} does not belong to deal {self.deal_id}")


class ExecutionStatus(str, enum.Enum):
    FILLED = "filled"
    PARTIAL = "partial"
    ZERO = "zero"          # accepted by the venue with no fill
    REJECTED = "rejected"  # never reached the matching engine
    UNKNOWN = "unknown"    # outcome unresolved even after reconciliation


class RejectClass(str, enum.Enum):
    """Every venue's own dialect collapses onto these, so the engine never reads
    venue codes.

    Adapter classifiers follow one rule (`classify_reject`): an EXACT venue
    code decides, and the shared text rules only classify a reject no code
    claimed. A word that merely appears in a message ("position", "balance")
    never overrides a code: the same word names unrelated refusals.
    """

    PRICE_LIMIT = "price_limit"              # price band / tick violation
    # Proven lower-bound failure only: min qty / min notional / local lot step.
    SIZE_LIMIT = "size_limit"
    # A market sale can fall below the quote minimum after the last book
    # update. The same quantity may be executable at the next bid.
    MARKET_MIN_NOTIONAL = "market_min_notional"
    # Deterministic size/grid failure whose direction is not "below minimum".
    # It ends the instruction but deliberately keeps the neutral venue message.
    SIZE_INVALID = "size_invalid"
    POSITION_LIMIT = "position_limit"          # venue refuses to increase exposure for this position
    INSUFFICIENT_FUNDS = "insufficient_funds"
    # A reduce-only order found less to reduce than requested: the position is
    # smaller than the journal says, or another order already reserves it.
    NO_POSITION = "no_position"
    PERMISSION = "permission"                # bad key / IP / trading forbidden
    # The account is not in one-way mode. Only the user can switch it.
    POSITION_MODE = "position_mode"
    VENUE_UNAVAILABLE = "venue_unavailable"  # maintenance / symbol offline
    # Venue permits only reduce-only orders for this symbol, so an entry cannot
    # succeed until the venue lifts its temporary risk control.
    SYMBOL_REDUCE_ONLY = "symbol_reduce_only"
    RATE_LIMIT = "rate_limit"
    FEE_CHANGED = "fee_changed"             # account tariff exceeded the planned fee before send
    POSITION_STREAM = "position_stream"     # Guard proves OPEN was not sent; wait for synchronization
    # The order provably never left: the account cannot reach the venue right
    # now (no usable route, or the instrument could not be read through it).
    # Temporary, never a venue verdict, so it must not share VENUE_UNAVAILABLE
    # (which ends an entry).
    ROUTE_UNAVAILABLE = "route_unavailable"
    POSITION_PENDING = "position_pending"   # another order or its publication must settle first
    QUOTE_CHANGED = "quote_changed"          # nothing sent: Guard admission needs a new market quote or plan
    COMPANION_NOT_ADMITTED = "companion_not_admitted"  # No venue attempt or refusal for this leg.
    OTHER = "other"


def classify_reject(code: object, message: str, codes: Mapping[str, RejectClass]) -> RejectClass:
    """An exact venue code decides; text only classifies a code nobody claimed."""
    known = codes.get(str(code if code is not None else "").strip())
    return known if known is not None else classify_reject_text(message)


def classify_reject_text(message: str) -> RejectClass:
    """Shared wording rules for refusals that carry no recognised code."""
    text = " ".join((message or "").lower().replace("-", " ").replace("_", " ").split())
    if any(marker in text for marker in ("too many", "rate limit", "frequen")):
        return RejectClass.RATE_LIMIT
    if "reduce only" in text or "reduceonly" in text:
        return RejectClass.NO_POSITION
    if "insufficient" in text or "not enough" in text or "balance" in text:
        return RejectClass.INSUFFICIENT_FUNDS
    if "price" in text and any(marker in text for marker in (
        "limit", "range", "band", "deviat", "higher than", "lower than",
    )):
        return RejectClass.PRICE_LIMIT
    return classify_size_reject_text(text) or RejectClass.OTHER


def classify_size_reject_text(message: str) -> RejectClass | None:
    """Classify only text that explicitly describes an order-size constraint.

    Direction words alone are unsafe: venues also say that a price is "below"
    or "less than" a boundary. Exact venue codes still take precedence in each
    adapter; this is the shared fallback for their free-form messages.
    """
    text = (message or "").lower().replace("_", " ").replace("-", " ")
    has_size_noun = bool(
        re.search(r"\b(?:size|qty|quantity|amount|volume|lot|notional)\b", text)
        or re.search(
            r"\b(?:order(?:'s)?|notional|min|minimum|max|maximum)\s+value\b",
            text,
        )
    )
    if not has_size_noun:
        return None
    # A standalone min/minimum word is conclusive when the message already
    # names order size. It must beat "greater than": venues commonly describe
    # a lower bound as "amount must be greater than the minimum".
    if re.search(r"\b(?:min|minimum)\b", text) or any(
        marker in text
        for marker in (
            "lower limit",
            "too small",
            "less than",
            "no smaller than",
            "below",
        )
    ):
        return RejectClass.SIZE_LIMIT
    if re.search(r"\b(?:max|maximum)\b", text) or any(
        marker in text
        for marker in (
            "upper limit",
            "too large",
            "exceed",
            "greater than",
            "invalid",
            "precision",
            "decimal too long",
            "multiple",
            "increment",
            "filter failure",
        )
    ):
        return RejectClass.SIZE_INVALID
    return None


@dataclass(frozen=True)
class ExecutionFee:
    coin: str
    amount: float  # positive = charged by the venue


@dataclass(frozen=True)
class ExecutionResult:
    """Terminal outcome of one immediate execution.

    A venue adapter may use a native market order or IOC. No unconfirmed
    resting remainder may be reported as terminal.
    """

    filled_qty: float
    avg_price: float | None
    requested_qty: float | None = None
    fees: tuple[ExecutionFee, ...] = ()  # empty = unknown, expenses use the configured rate
    client_order_id: str | None = None
    exchange_order_id: str | None = None
    reject_class: RejectClass | None = None
    reject_reason: str | None = None  # venue diagnostic or public reason for an unfilled remainder
    retry_after_sec: float | None = None
    unknown: bool = False
    # Some venues accept a spot MARKET buy only as a quote-currency budget.
    # A cheaper execution can therefore acquire more base than the logical
    # requested quantity. This is real venue evidence, not a contradictory
    # fill, and must be booked so the paired leg can be balanced against it.
    allows_overfill: bool = False
    # Venue clock of the last fill, when provided by the order endpoint.
    # Opposite fills cannot prove publication by their net quantity alone.
    filled_at_ms: int | None = None
    # Some venues expose the matching clock through executions after their
    # terminal order frame. Publication proof may be enriched asynchronously.
    needs_fill_time: bool = False
    # Proven opening allowance released by this execution. Null is unproven.
    rollback_credit: dict | None = None
    # Optional accounting projection, separate from venue evidence.
    execution_metrics: dict | None = None
    # RPC receipt metadata, never venue evidence. A pre-admission refusal has
    # no durable attempt to acknowledge, even when it echoes a client id.
    durable_receipt: bool = field(default=False, compare=False)
    journal_receipt_id: int | None = field(default=None, compare=False)
    # The first placement failure, separate from the latest reconciliation
    # verdict. Only bounded diagnostic codes, never URLs or raw response bodies.
    submission_error: str | None = None
    # Age of the oldest local quote used to refuse an entry before dispatch.
    entry_quote_age_ms: int | None = field(default=None, compare=False)
    # Multiple venue orders match this attempt. A shorter history page cannot
    # establish ownership, even after the adapter or Guard has restarted.
    ambiguous_order_id: bool = False

    @property
    def filled(self) -> bool:
        return self.filled_qty > 0

    @property
    def status(self) -> ExecutionStatus:
        if self.reject_class is not None:
            return ExecutionStatus.REJECTED
        if self.unknown:
            return ExecutionStatus.UNKNOWN
        if self.filled_qty <= 0:
            return ExecutionStatus.ZERO
        if self.requested_qty is not None and self.filled_qty < self.requested_qty * (1.0 - 1e-9):
            return ExecutionStatus.PARTIAL
        return ExecutionStatus.FILLED

    def fee_amount(self, coin: str) -> float:
        want = coin.upper()
        return sum(fee.amount for fee in self.fees if fee.coin.upper() == want)

    @classmethod
    def rejected(cls, reject_class: RejectClass, reason: str | None = None,
                 client_order_id: str | None = None,
                 retry_after_sec: float | None = None) -> "ExecutionResult":
        return cls(filled_qty=0.0, avg_price=None, reject_class=reject_class,
                   reject_reason=reason, client_order_id=client_order_id,
                   retry_after_sec=retry_after_sec)


def preserve_execution_evidence(
    previous: ExecutionResult | None, current: ExecutionResult,
) -> ExecutionResult:
    """A later lookup cannot erase an observed order or its cumulative fill.

    Used by venue polling and by Guard across process restarts. A regressing
    or absent reply remains unresolved; only consistent terminal evidence can
    release the order for further execution.
    """
    if previous is None:
        return current
    if previous.ambiguous_order_id:
        return previous
    submission_error = previous.submission_error or current.submission_error
    regressed = current.filled_qty < previous.filled_qty
    missing_order = (
        previous.exchange_order_id is not None
        and current.exchange_order_id is None
        and not current.filled
    )
    changed_order = (previous.exchange_order_id is not None and current.exchange_order_id is not None
                     and previous.exchange_order_id != current.exchange_order_id)
    # The cancellation describes the remainder at a specific cumulative
    # fill. Keep it with that fill through a conflict or a price-only update.
    limited = previous.filled and previous.reject_reason == OPEN_INTEREST_LIMIT
    if regressed or missing_order or changed_order:
        reason = current.reject_reason
        if limited:
            reason = previous.reject_reason
        elif changed_order:
            reason = "venue order identity changed during reconciliation"
        elif not reason or reason == OPEN_INTEREST_LIMIT:
            reason = "order evidence regressed during reconciliation"
        return replace(
            previous, unknown=True, reject_class=None, reject_reason=reason,
            submission_error=submission_error,
        )
    same_fill = current.filled_qty == previous.filled_qty
    return replace(
        current,
        reject_reason=previous.reject_reason if same_fill and limited else current.reject_reason,
        submission_error=submission_error,
        exchange_order_id=current.exchange_order_id or previous.exchange_order_id,
        avg_price=(current.avg_price or previous.avg_price) if same_fill else current.avg_price,
        fees=(current.fees or previous.fees) if same_fill else current.fees,
        allows_overfill=current.allows_overfill or previous.allows_overfill,
        filled_at_ms=(current.filled_at_ms or previous.filled_at_ms) if same_fill else current.filled_at_ms,
        needs_fill_time=((current.needs_fill_time or previous.needs_fill_time)
                         and not (current.filled_at_ms or previous.filled_at_ms)) if same_fill else current.needs_fill_time,
    )


def submission_http_error(status: int, body: object) -> str:
    """A placement diagnostic safe to persist without the signed request/body."""
    code = body.get("code") if isinstance(body, dict) else None
    valid_code = (type(code) is int and abs(code) < 10**12
                  or isinstance(code, str) and re.fullmatch(r"-?[0-9]{1,12}", code))
    suffix = f":{code}" if valid_code else ""
    return f"http:{status}{suffix}"


def canonicalize_execution_result(
    result: ExecutionResult,
    *,
    requested_qty: float,
    client_order_id: str,
    base_asset: str,
) -> ExecutionResult:
    """Return the only durable interpretation of one dispatched venue command.

    Adapters preserve useful venue evidence, but they do not decide whether a
    contradictory response is safe to journal as terminal.  That decision lives
    at the Guard boundary: once dispatch began, malformed or incomplete evidence
    is UNKNOWN rather than a fabricated zero/reject.
    """
    reasons: list[str] = []
    discard_fill = False
    discard_fees = False
    try:
        requested_qty = float(requested_qty)
    except (TypeError, ValueError) as exc:
        raise ValueError("canonical execution requested quantity must be positive") from exc
    if not math.isfinite(requested_qty) or requested_qty <= 0.0:
        raise ValueError("canonical execution requested quantity must be positive")
    if not isinstance(result, ExecutionResult):
        return ExecutionResult(
            filled_qty=0.0,
            avg_price=None,
            requested_qty=requested_qty,
            client_order_id=client_order_id,
            reject_reason="venue result has an invalid type",
            unknown=True,
        )

    outcome_invalid = False
    try:
        if isinstance(result.filled_qty, bool):
            raise TypeError
        filled_qty = float(result.filled_qty)
    except (TypeError, ValueError):
        filled_qty = 0.0
        discard_fill = True
        outcome_invalid = True
        reasons.append("filled quantity is invalid")
    if not math.isfinite(filled_qty) or filled_qty < 0.0:
        reasons.append("filled quantity is invalid")
        filled_qty = 0.0
        discard_fill = True
        outcome_invalid = True

    avg_price = None
    if result.avg_price is not None:
        try:
            if isinstance(result.avg_price, bool):
                raise TypeError
            avg_price = float(result.avg_price)
        except (TypeError, ValueError):
            pass
        if avg_price is None or not math.isfinite(avg_price) or avg_price <= 0.0:
            reasons.append("average price is invalid")
            avg_price = None
            if filled_qty > 0.0:
                outcome_invalid = True

    allows_overfill = result.allows_overfill
    if not isinstance(allows_overfill, bool):
        reasons.append("overfill policy is invalid")
        allows_overfill = False
        outcome_invalid = True

    if filled_qty > requested_qty and not allows_overfill:
        if math.isclose(
            filled_qty,
            requested_qty,
            rel_tol=1e-9,
            abs_tol=1e-12,
        ):
            filled_qty = requested_qty
        else:
            reasons.append(
                "filled quantity exceeds the request "
                f"(reported {filled_qty:.17g}, requested {requested_qty:.17g})"
            )
            # A venue cannot legitimately execute more than the submitted
            # quantity. Preserve only the request-bounded part of that evidence
            # and require reconciliation for the contradictory remainder.
            filled_qty = requested_qty
            discard_fees = True
            outcome_invalid = True
    # A pending execution can legitimately be waiting for its price. Keep
    # its venue reason intact through the checkpoint and the subsequent read.
    if filled_qty > 0.0 and avg_price is None and result.unknown is not True:
        reasons.append("positive fill has no average price")
        outcome_invalid = True

    reject_class = result.reject_class
    if reject_class is not None and not isinstance(reject_class, RejectClass):
        reasons.append("reject class is invalid")
        reject_class = None
        outcome_invalid = True
    if reject_class is not None and filled_qty > 0.0:
        reasons.append("venue reject also reports a fill")
        outcome_invalid = True
    result_unknown = result.unknown
    if not isinstance(result_unknown, bool):
        reasons.append("unknown flag is invalid")
        result_unknown = True
    if result_unknown and reject_class is not None:
        reasons.append("unknown outcome also reports a reject")

    fees: tuple[ExecutionFee, ...] = ()
    valid_fees: list[ExecutionFee] = []
    raw_fees = result.fees if isinstance(result.fees, (tuple, list)) else ()
    fees_valid = isinstance(result.fees, (tuple, list))
    for fee in raw_fees:
        if not isinstance(fee, ExecutionFee) or not isinstance(fee.coin, str):
            fees_valid = False
            continue
        try:
            if isinstance(fee.amount, bool):
                raise TypeError
            amount = float(fee.amount)
        except (TypeError, ValueError):
            fees_valid = False
            continue
        coin = fee.coin.strip()
        if not coin or not math.isfinite(amount) or amount < 0.0:
            fees_valid = False
            continue
        valid_fees.append(ExecutionFee(coin=coin, amount=amount))
    if fees_valid:
        fees = tuple(valid_fees)
        # A base-coin commission is only ever a fraction of the fill; one that
        # is not is corrupt. The fill stays known, its commission unknown.
        base_fee = sum((Fraction(str(fee.amount)) for fee in fees
                        if fee.coin.upper() == base_asset.upper()), Fraction(0))
        if base_fee and base_fee >= Fraction(str(filled_qty)):
            fees = ()
            reasons.append("base-coin commission is not below the fill")
    else:
        reasons.append("fee evidence is invalid")

    filled_at = result.filled_at_ms
    if filled_at is not None and (type(filled_at) is not int or filled_at <= 0):
        # Invalid timing cannot prove publication, but does not erase a fill.
        filled_at = None
        reasons.append("fill timestamp is invalid")
    retry_after = result.retry_after_sec
    if retry_after is not None:
        try:
            if isinstance(retry_after, bool):
                raise TypeError
            retry_after = float(retry_after)
        except (TypeError, ValueError):
            retry_after = None
        if retry_after is None or not math.isfinite(retry_after) or retry_after < 0.0:
            reasons.append("retry delay is invalid")
            retry_after = None

    exchange_order_id = result.exchange_order_id
    if exchange_order_id is not None:
        if not isinstance(exchange_order_id, str) or not exchange_order_id.strip():
            reasons.append("exchange order id is invalid")
            exchange_order_id = None
        else:
            exchange_order_id = exchange_order_id.strip()

    if discard_fill:
        filled_qty = 0.0
        avg_price = None
        fees = ()
    elif discard_fees:
        fees = ()

    unknown = bool(result_unknown or outcome_invalid)
    diagnostic = (
        str(result.reject_reason)
        if result.reject_reason is not None
        else None
    )
    if reasons:
        detail = "; ".join(reasons)
        diagnostic = f"{diagnostic}; {detail}" if diagnostic else detail

    return replace(
        result,
        filled_qty=filled_qty,
        avg_price=avg_price if filled_qty > 0.0 else None,
        filled_at_ms=filled_at,
        needs_fill_time=filled_qty > 0 and filled_at is None and result.needs_fill_time is not False,
        requested_qty=requested_qty,
        fees=fees,
        client_order_id=client_order_id,
        exchange_order_id=exchange_order_id,
        reject_class=None if unknown else reject_class,
        reject_reason=diagnostic,
        retry_after_sec=retry_after,
        unknown=unknown,
        allows_overfill=allows_overfill,
    )


def parse_liquidation_price(value: object, *, allow_negative: bool = False,
                            allow_zero: bool = False) -> float | None:
    """Preserve nonpositive values only when the source defines their meaning."""
    if not isinstance(value, (int, float, str)) or isinstance(value, bool):
        return None
    try:
        price = float(value)
    except (ValueError, OverflowError):
        return None
    if not math.isfinite(price):
        return None
    if price == 0:
        return 0.0 if allow_zero else None
    return price if price > 0 or allow_negative else None


@dataclass(frozen=True)
class PositionSnapshot:
    """One venue's current position truth, normalized to base-asset units.

    Perpetual quantities are signed (long positive, short negative). Spot has
    no native short position: an account snapshot has a nonnegative balance.
    An adopted deal snapshot instead retains its journaled SELL obligation as
    a negative quantity, with the exact owned cost. ``available_qty`` is informational:
    the total deliberately includes funds locked by external spot orders.
    """

    signed_qty: float
    entry_price: float | None
    available_qty: float | None = None
    # Native position clock from REST or a private frame, when supplied. Internal
    # ordering metadata only; it is not part of the user position or IPC.
    source_time_ms: int | None = field(default=None, compare=False, repr=False)
    # Local monotonic start of the venue GET that answered this quantity; none
    # for a private frame. Internal publication proof, not part of IPC.
    read_at: float | None = field(default=None, compare=False, repr=False)
    # An adopted deal snapshot carries Guard's exact owned cost. Native
    # account reads have none; an average price cannot encode this basis.
    cost_usd: Fraction | None = field(default=None, repr=False)
    # An adopted deal snapshot also carries the bot's own closes on this leg
    # as (quantity, notional) from Guard's attempt journal, and the ids of its
    # Attempts covered by the snapshot that still await acknowledgement.
    # A reviewed unknown close needs an explicit reset of partial-exit intent;
    # unconfirmed protective fills must not consume that intent's budget.
    # Native venue reads report none of these journal fields.
    closed: tuple[float, float] | None = field(default=None, compare=False, repr=False)
    unjournaled: tuple[str, ...] = field(default=(), compare=False, repr=False)
    close_progress_known: bool = field(default=True, compare=False, repr=False)
    protective_unjournaled_qty: float = field(default=0.0, compare=False, repr=False)
    # Journal boundary of an adopted snapshot.
    execution_through: int | None = field(default=None, compare=False, repr=False)
    execution_metrics: dict | None = field(default=None, compare=False, repr=False)
    # The private feed (generation, revision) that proved this snapshot.
    # A notification at that revision describes the same position.
    feed: tuple[int, int] | None = field(default=None, compare=False, repr=False)
    # The feed verified every outstanding fill against its balance settlement.
    settled_balance: bool = field(default=False, compare=False, repr=False)
    # Display data only. Zero means explicitly unquoted, None means unknown.
    liquidation_price: float | None = field(default=None, compare=False)
    # Native observation clock, comparable only within the same venue's feed.
    liquidation_stamp: int | None = field(default=None, compare=False, repr=False)
    # The open position's native margin bucket where the venue's orders must
    # name it (OKX tdMode). Read from the row that gave the quantity: the
    # quantity and its bucket are one position. A bucket keeps its own time,
    # and another bucket's later close leaves REST, so a bucket's time orders
    # only that bucket's frames and reads in the feed and never dates the
    # account position. Internal; not part of IPC.
    margin_mode: str | None = field(default=None, compare=False, repr=False)
    # Bitget names the mode on the order, but its one-way position has a
    # single clock. This metadata must not select a separate OKX-style clock.
    order_margin_mode: str | None = field(default=None, compare=False, repr=False)

    def without_bucket_time(self) -> "PositionSnapshot":
        """This position as the account sees it: a margin bucket's time does not date it."""
        if self.margin_mode is None or self.source_time_ms is None:
            return self
        return replace(self, source_time_ms=None)

    def __post_init__(self) -> None:
        for name, value in (
            ("signed_qty", self.signed_qty),
            ("entry_price", self.entry_price),
            ("available_qty", self.available_qty),
        ):
            if value is not None and not math.isfinite(value):
                raise ValueError(f"position {name} must be finite")
        if self.execution_through is not None and (type(self.execution_through) is not int or self.execution_through < 0):
            raise ValueError("invalid execution journal boundary")
        if self.closed is not None and (len(self.closed) != 2 or not all(math.isfinite(value) and value >= 0.0 for value in self.closed)):
            raise ValueError("position closed amounts must be finite and nonnegative")
        if (not isinstance(self.close_progress_known, bool)
                or not math.isfinite(self.protective_unjournaled_qty) or self.protective_unjournaled_qty < 0):
            raise ValueError("position close progress is invalid")
        if self.entry_price is not None and self.entry_price <= 0.0:
            raise ValueError("position entry_price must be positive")
        if self.available_qty is not None and self.available_qty < 0.0:
            raise ValueError("position available_qty must not be negative")
        if self.cost_usd is not None and (
                not isinstance(self.cost_usd, Fraction) or not 0 <= self.cost_usd <= sys.float_info.max):
            raise ValueError("position cost_usd must be an exact nonnegative amount")


@dataclass(frozen=True)
class InstrumentMeta:
    """Public per-instrument trading constraints fetched from the venue.

    Feeds the chunk planner (quantization and dust policy) and the
    adapter's own pre-sign checks. Account-specific data does not belong here:
    actual fill fees come from executions and configured fallback rates. Price
    bounds are for BUY limit prices, as fractions of the venue's reference
    price (last/mark).
    """

    price_tick: float
    qty_step: float
    min_qty: float
    min_notional: float  # in quote units (USDT)
    buy_price_floor_frac: float | None  # IOC buys below ref*this are rejected (None = unbounded)
    buy_price_cap_frac: float | None  # IOC buys above ref*this are rejected (None = unbounded)
    max_qty: float | None = None  # native immediate-order upper quantity bound
    max_notional: float | None = None  # per-order quote bound, for either side
    # Some spot MARKET buys are quote-sized even though instructions are sized
    # in base. This is the quote-amount grid declared by that venue.
    market_buy_quote_step: float | None = None
    # Some spot venues also publish a separate maximum for the quote budget of
    # a MARKET buy.
    market_buy_max_quote: float | None = None
    # The adapter declares the venue's minimum-notional rule for reduce-only
    # orders. A full-close exemption needs a confirmed, on-grid position size;
    # closing intent alone never proves it.
    min_notional_reduce_only: Literal["apply", "exempt", "full_close"] = "apply"
    # An optional per-price grid, combined with the symbol's decimal grid.
    # Symbols using this rule must publish a power-of-ten price_tick.
    price_significant_figures: int | None = None
    # Venue identity, separate from accounting labels. Needed
    # when a local owner approves a new spot balance / quote budget.
    base_asset: str | None = None
    quote_asset: str | None = None
    # Instrument-specific restrictions. A private preview may narrow its own
    # copy to the selected account's mode. None allows the venue's usual choice.
    margin_modes: tuple[str, ...] | None = None
    # Some venues accept an exact remaining position outside the ordinary lot grid.
    # The signing precision is never a grid for partial orders.
    full_close_qty_step: float | None = None
    # For a base-sized MARKET sale whose quote amount is valued by the venue.
    # This planning margin is never part of the actual inventory dust limit.
    market_sell_min_buffer_pct: float = 0.0

    @property
    def position_step(self) -> float:
        """Do not hide an executable residual inside an ordinary lot's tolerance."""
        return self.full_close_qty_step or self.qty_step

    def allows_full_close_exemption(self, qty: float | None) -> bool:
        """The entire position must be expressible without rounding."""
        return (self.min_notional_reduce_only == "full_close"
                and qty is not None and math.isfinite(qty) and qty > 0
                and (self.full_close_qty_step is not None or qty >= self.min_qty)
                and exact(qty) % exact(self.position_step) == 0)

    def quantity_grid(self, position_qty: float = 0.0, *, capacity: float | Fraction = 0.0) -> tuple[float, float]:
        """Only an entire off-grid position can be taken as one indivisible order."""
        if (self.full_close_qty_step is not None and position_qty > 0
                and (position_qty < self.qty_step or capacity == math.inf or exact(capacity) >= exact(position_qty))
                and exact(position_qty) % exact(self.qty_step) and self.allows_full_close_exemption(position_qty)):
            return position_qty, position_qty
        return self.qty_step, max(self.qty_step, self.min_qty)

    def __post_init__(self) -> None:
        if self.min_notional_reduce_only not in ("apply", "exempt", "full_close"):
            raise ValueError("invalid instrument min_notional_reduce_only policy")
        if self.margin_modes is not None:
            object.__setattr__(self, "margin_modes", tuple(self.margin_modes))
            if not self.margin_modes or not set(self.margin_modes) <= set(MARGIN_MODES):
                raise ValueError("invalid instrument margin modes")
        values = {
            "price_tick": self.price_tick,
            "qty_step": self.qty_step,
            "min_qty": self.min_qty,
            "min_notional": self.min_notional,
        }
        if any(not math.isfinite(value) for value in values.values()):
            raise ValueError("instrument constraints must be finite")
        if self.price_tick <= 0.0:
            raise ValueError("instrument price_tick must be positive")
        if self.price_significant_figures is not None:
            if type(self.price_significant_figures) is not int or self.price_significant_figures <= 0:
                raise ValueError("instrument price_significant_figures must be a positive integer")
            if Decimal(str(self.price_tick)).normalize().as_tuple().digits != (1,):
                raise ValueError("significant-figure price_tick must be a power of ten")
        if self.qty_step <= 0.0:
            raise ValueError("instrument qty_step must be positive")
        if self.full_close_qty_step is not None and (
            self.min_notional_reduce_only != "full_close" or isinstance(self.full_close_qty_step, bool)
            or not 0 < self.full_close_qty_step <= self.qty_step
        ):
            raise ValueError("invalid instrument full_close_qty_step")
        if self.min_qty < 0.0:
            raise ValueError("instrument min_qty must not be negative")
        if self.min_notional < 0.0:
            raise ValueError("instrument min_notional must not be negative")
        if isinstance(self.market_sell_min_buffer_pct, bool) or not 0 <= self.market_sell_min_buffer_pct < 100:
            raise ValueError("invalid market sell minimum buffer")
        if self.max_qty is not None and (
            not math.isfinite(self.max_qty) or self.max_qty <= 0.0
        ):
            raise ValueError("instrument max_qty must be positive when set")
        if self.max_notional is not None and (
            not math.isfinite(self.max_notional) or self.max_notional <= 0.0
        ):
            raise ValueError("instrument max_notional must be positive when set")
        if self.market_buy_quote_step is not None and (
            not math.isfinite(self.market_buy_quote_step)
            or self.market_buy_quote_step <= 0.0
        ):
            raise ValueError("instrument market_buy_quote_step must be positive when set")
        if self.market_buy_max_quote is not None and (
            not math.isfinite(self.market_buy_max_quote)
            or self.market_buy_max_quote <= 0.0
        ):
            raise ValueError("instrument market_buy_max_quote must be positive when set")
        for name, value in (
            ("buy_price_floor_frac", self.buy_price_floor_frac),
            ("buy_price_cap_frac", self.buy_price_cap_frac),
        ):
            if value is not None and (not math.isfinite(value) or value <= 0.0):
                raise ValueError(f"instrument {name} must be positive")


class TradeAdapter(Protocol):
    """Stage-2 per-exchange translator. Dumb by design: converts the universal
    request into native params and the native responses back into ExecutionResult /
    InstrumentMeta. No balance, retry, authorization or idempotency policy lives
    here — those concerns belong to the engine and Execution Guard.

    An adapter with account startup can expose synchronous start() and async
    prepare(). Guard starts it during ordinary account access, then awaits its
    readiness in the paired preflight. Adapters without startup omit both hooks.
    """

    exchange: str
    execution_mode: str  # "ioc" until migrated; "market" for native market orders

    async def verify_credentials(self) -> dict:
        """Read-only proof of trading scope and disabled withdrawals."""
        ...

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        ...

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        """Read current position/balance without placing or changing orders."""
        ...

    async def available_funds(self, leg: LegKey) -> object:
        """The venue's number for money free for a new order on this leg, in
        its quote asset. It is shown to the user and decides nothing; the
        shared reader checks that it is a number."""
        ...

    async def prepare_leg(self, leg: LegKey, margin_mode: str | None,
                          leverage: int | None) -> str | None:
        ...

    async def execution_fees(self, leg: LegKey, result: ExecutionResult, **fingerprint) -> ExecutionResult:
        """Read final commission metadata without submitting another order."""
        ...

    async def place_order(self, leg: LegKey, side: str, qty: float, planned_price: float,
                        client_order_id: str | None = None, reduce_only: bool = False,
                        slippage_pct: float | None = None,
                        margin: "LegMargin | None" = None) -> ExecutionResult:
        """`margin` is the deal's confirmed setup of this perp leg, passed with
        every order. An adapter instance is shared by all deals of the account
        and rebuilt after a restart, a key rotation or a route change, so it
        never remembers a leg's setup. None means the deal carries no setup (a
        position-only grant or a spot leg): venues whose orders echo the margin
        mode read it from the open position."""
        ...

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        *,
        side: str | None = None,
        planned_price: float | None = None,
        created_at_ms: int | None = None,
        exchange_order_id: str | None = None,
        known_fill: ExecutionResult | None = None,
        reduce_only: bool = False,
    ) -> ExecutionResult:
        """Resolve a previously dispatched request without submitting it again.

        A known fill for the bound venue ID sets a lower bound on execution.
        Signed API venues normally reconcile by client ID alone. Session venues such
        as Binance Alpha need the full fingerprint because the website ignores
        caller-provided client IDs.
        """
        ...
