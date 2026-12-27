from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import re
from collections.abc import Mapping

from executor.capacity import encode_cost
from executor.common.public_errors import (
    EXECUTOR_ERROR_CODES,
    normalize_execution_error_code,
    public_market_symbol,
)
from executor.execution import (
    ENTRY_GRID_CHANGED,
    ENTRY_TURNOVER_LIMIT,
    OPEN_INTEREST_LIMIT,
    ORDER_INTERVAL_PENDING,
    ZERO_FILL_CAUSES,
    ExecutionFee,
    ExecutionResult,
    ExecutionScope,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
)
from executor.models import LegKey, parse_leg
from executor.settings import grvt_network

# A bounded envelope for position snapshots and batched subscription events.
MAX_FRAME_BYTES = 1024 * 1024
# A personal executor speaks for one user. Checking a frame occupies the event
# loop that trades for everyone, so its frames are smaller.
PERSONAL_FRAME_BYTES = 256 * 1024
ACCOUNT_LABEL_MAX_LENGTH = 80
# Engine and Guard must agree on sell headroom and the retryable quote minimum.
PROTOCOL_VERSION = 34
# Installation identity for the trusted, shared hosted service; never a user ID.
HOSTED_IDENTITY = 0
HOSTED_TARGET = "hosted"
PLACEMENT_IDENTITY_PATTERN = r"^[0-9a-f]{64}$"
PLACEMENT_CODE_TTL_SEC = 5 * 60
PLACEMENT_CODE_PATTERN = r"^[0-9a-f]{32}$"


def valid_placement_code(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(PLACEMENT_CODE_PATTERN, value) is not None


class GuardProtocolError(RuntimeError):
    def __init__(self, message, *, code="protocol_error"):
        super().__init__(message)
        self.code = code


def portion_orders(value: object) -> list[dict]:
    if (not isinstance(value, list) or not 1 <= len(value) <= 2
            or any(not isinstance(order, dict) or "scope" in order or "userId" in order
                   for order in value)):
        raise GuardProtocolError("a portion requires one scope and one or two orders")
    return value


def is_closing_portion(orders: list[dict]) -> bool:
    """Only a fully reducing portion can use position-only approval and close capacity."""
    return bool(orders) and all(order.get("phase") == "close" and order.get("reduceOnly") is True for order in orders)


class GuardPublicError(ValueError):
    """A safe execution error. Unknown reasons become a failed credential check."""

    def __init__(
        self, code: str, *, exchange: str | None = None,
        retry_after_seconds: float | None = None, account_id: str | None = None,
        symbol: str | None = None,
    ) -> None:
        safe_code = normalize_execution_error_code(code, fallback_code="credential_check_failed")
        super().__init__(safe_code)
        self.code = safe_code
        normalized = str(exchange or "").strip().lower()
        self.exchange = normalized or None
        self.retry_after_seconds = retry_after_seconds
        self.account_id = account_id
        self.symbol = public_market_symbol(symbol)


def canonical_json(value: object) -> str:
    """The one encoding of the protocol. JSON has no NaN or Infinity, so neither does a frame."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def request_hash(value: Mapping[str, object]) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def execution_request_hash(value: Mapping[str, object]) -> str:
    """Hash the command independently of evidence added by the local journal."""
    normalized = {"protective": False, **value}
    if isinstance(normalized.get("metrics"), dict):
        normalized["metrics"] = {**normalized["metrics"], "sources": [], "complete": True}
    return request_hash(normalized)


def execution_context(value: object, phase: str) -> dict:
    if value is None:
        return {"scope": None, "target": None, "group": 1, "rollback": False,
                "sources": [], "complete": False}
    if (not isinstance(value, dict) or set(value) - {"retryAfterUnwind"}
            != {"scope", "target", "group", "rollback", "sources", "complete"}):
        raise GuardProtocolError("execution metrics context is invalid")
    result = dict(value)
    if (type(result["group"]) is not int or result["group"] <= 0
            or type(result["rollback"]) is not bool or type(result["complete"]) is not bool
            or result["sources"] != [] or result["rollback"] and phase != "close"
            or "retryAfterUnwind" in result and (result["retryAfterUnwind"] is not True or not result["rollback"])):
        raise GuardProtocolError("execution metrics context is invalid")
    opening = phase == "open" or result["rollback"]
    if not opening and (result["scope"] is None) != (result["target"] is None):
        raise GuardProtocolError("execution metrics context is invalid")
    for key in ("scope", "target"):
        raw = result[key]
        if raw is None and (not opening or not result["complete"]):
            continue
        if (not isinstance(raw, list) or len(raw) != 2
                or any(type(item) not in (int, float) or not math.isfinite(item)
                       or item < 0 for item in raw)
                or key == "target" and (not any(raw) or opening and not all(raw))):
            raise GuardProtocolError("execution metrics context is invalid")
    return result


def frame_limit(owner_id: int) -> int:
    return MAX_FRAME_BYTES if owner_id == HOSTED_IDENTITY else PERSONAL_FRAME_BYTES


def encode_frame(value: Mapping[str, object], *, max_bytes: int = MAX_FRAME_BYTES) -> bytes:
    payload = canonical_json(value).encode("utf-8") + b"\n"
    if len(payload) > max_bytes:
        raise GuardProtocolError("Guard IPC frame is too large")
    return payload


def encode_batches(items, envelope, *, max_bytes=MAX_FRAME_BYTES):
    """Split lists or mappings by the existing wire limit, in linear time."""
    base = len(encode_frame(envelope([])))
    batch, size = [], base
    for item in items:
        extra = len(encode_frame(envelope([item]))) - base
        if batch and size + extra + 1 > max_bytes:
            yield encode_frame(envelope(batch))
            batch, size = [], base
        size += extra + bool(batch)
        batch.append(item)
    yield encode_frame(envelope(batch))


def decode_frame(value: bytes, *, max_bytes: int = MAX_FRAME_BYTES) -> dict:
    if not value or len(value) > max_bytes or not value.endswith(b"\n"):
        raise GuardProtocolError("invalid Guard IPC frame")
    try:
        payload = json.loads(value)
    except (UnicodeDecodeError, ValueError) as exc:
        raise GuardProtocolError("Guard IPC frame is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise GuardProtocolError("Guard IPC frame must be an object")
    return payload


def require_string(value: object, name: str, *, max_length: int = 4096) -> str:
    text = str(value or "").strip()
    if not text or len(text) > max_length:
        raise GuardProtocolError(f"{name} is invalid")
    return text


def require_account_label(value: object) -> str:
    # A terminal can leave a partial UTF-8 character after backspace. JSON
    # can carry the resulting surrogate to the service, but PostgreSQL cannot.
    if not isinstance(value, str) or not value.isprintable():
        raise GuardProtocolError("label is invalid")
    return require_string(value, "label", max_length=ACCOUNT_LABEL_MAX_LENGTH)


def require_int(value: object, name: str) -> int:
    if isinstance(value, bool):
        raise GuardProtocolError(f"{name} is invalid")
    try:
        result = int(value)
    except (TypeError, ValueError) as exc:
        raise GuardProtocolError(f"{name} is invalid") from exc
    if result <= 0:
        raise GuardProtocolError(f"{name} is invalid")
    return result


def require_number(value: object, name: str, *, allow_zero: bool = False) -> float:
    if isinstance(value, bool):
        raise GuardProtocolError(f"{name} is invalid")
    try:
        result = float(value)
    except (TypeError, ValueError) as exc:
        raise GuardProtocolError(f"{name} is invalid") from exc
    if not math.isfinite(result) or result < 0 or (not allow_zero and result == 0):
        raise GuardProtocolError(f"{name} is invalid")
    return result


def require_leg(value: object, name: str) -> LegKey:
    leg = parse_leg(value, require_assets=True)
    if leg is None:
        raise GuardProtocolError(f"{name} is invalid")
    return leg


def network_fields(*legs: LegKey) -> dict:
    # A separate Executor may use another GRVT network with identical symbol and account formats.
    if any(leg.exchange == "grvt" for leg in legs):
        return {"grvtChainId": grvt_network().chain_id}
    return {}


def require_matching_network(payload: Mapping, *legs: LegKey) -> None:
    expected = network_fields(*legs).get("grvtChainId")
    chain = payload.get("grvtChainId")
    if expected is not None and (type(chain) is not int or chain != expected):
        raise GuardProtocolError("GRVT network mismatch")


def scope_payload(scope: ExecutionScope) -> dict:
    return {
        "userId": scope.user_id,
        "dealId": scope.deal_id,
        "grantId": scope.grant_id,
        "orderId": scope.order_id,
        "authorizationId": scope.authorization_id,
        "buyAccountId": scope.buy_account_id,
        "sellAccountId": scope.sell_account_id,
        "buyLeg": scope.buy_leg.as_payload(),
        "sellLeg": scope.sell_leg.as_payload(),
        "anchor": dict(scope.anchor),
        **network_fields(scope.buy_leg, scope.sell_leg),
    }


def parse_scope(value: object) -> ExecutionScope:
    if not isinstance(value, dict):
        raise GuardProtocolError("scope is invalid")
    anchor = value.get("anchor")
    if not isinstance(anchor, dict):
        raise GuardProtocolError("scope.anchor is invalid")
    scope = ExecutionScope(
        user_id=require_int(value.get("userId"), "scope.userId"),
        deal_id=require_string(value.get("dealId"), "scope.dealId", max_length=32),
        grant_id=require_string(value.get("grantId"), "scope.grantId", max_length=32),
        buy_account_id=require_string(
            value.get("buyAccountId"), "scope.buyAccountId", max_length=32
        ),
        sell_account_id=require_string(
            value.get("sellAccountId"), "scope.sellAccountId", max_length=32
        ),
        buy_leg=require_leg(value.get("buyLeg"), "scope.buyLeg"),
        sell_leg=require_leg(value.get("sellLeg"), "scope.sellLeg"),
        anchor=dict(anchor),
        order_id=(require_string(value["orderId"], "scope.orderId", max_length=32)
                  if value.get("orderId") is not None else None),
        authorization_id=(require_string(value["authorizationId"], "scope.authorizationId", max_length=32)
                          if value.get("authorizationId") is not None else None),
    )
    require_matching_network(value, scope.buy_leg, scope.sell_leg)
    return scope


def instrument_payload(value: InstrumentMeta) -> dict:
    payload = dataclasses.asdict(value)
    if value.full_close_qty_step is None:
        del payload["full_close_qty_step"]
    return payload


def position_payload(value: PositionSnapshot) -> dict:
    result = {
        "signedQty": value.signed_qty,
        "entryPrice": value.entry_price,
        "availableQty": value.available_qty,
    }
    if value.cost_usd is not None:
        result["costUsd"] = encode_cost(value.cost_usd)
    if value.closed is not None:
        result["closedQty"], result["closedNotional"] = value.closed
        result["unjournaled"] = list(value.unjournaled)
        result["closeProgressKnown"] = value.close_progress_known
        result["protectiveUnjournaledQty"] = value.protective_unjournaled_qty
        result["executionThrough"] = value.execution_through
    if value.feed is not None:
        result["feed"] = list(value.feed)
    return result


def parse_journal_checkpoint(value: object) -> tuple[int, str]:
    if (not isinstance(value, (list, tuple)) or len(value) != 2
            or type(value[0]) is not int or not 0 < value[0] < 2**63
            or not isinstance(value[1], str) or not value[1] or len(value[1]) > 64):
        raise GuardProtocolError("invalid execution journal checkpoint")
    return value[0], value[1]


def result_payload(value: ExecutionResult) -> dict:
    return {
        "filledQty": value.filled_qty,
        "avgPrice": value.avg_price,
        "requestedQty": value.requested_qty,
        "fees": [
            {"coin": fee.coin, "amount": fee.amount}
            for fee in value.fees
        ],
        "clientOrderId": value.client_order_id,
        "exchangeOrderId": value.exchange_order_id,
        "rejectClass": value.reject_class.value if value.reject_class else None,
        "rejectReason": value.reject_reason,
        "retryAfterSec": value.retry_after_sec,
        "unknown": value.unknown,
        **({"ambiguousOrderId": True} if value.ambiguous_order_id else {}),
        "allowsOverfill": value.allows_overfill,
        "filledAtMs": value.filled_at_ms,
        "needsFillTime": value.needs_fill_time,
        "rollbackCredit": value.rollback_credit,
        "submissionError": value.submission_error,
        **({"durableReceipt": True} if value.durable_receipt else {}),
        **({"journalReceiptId": value.journal_receipt_id} if value.journal_receipt_id is not None else {}),
        **({"entryQuoteAgeMs": value.entry_quote_age_ms} if value.entry_quote_age_ms is not None else {}),
    }


ENTRY_REFUSAL_REASONS = frozenset({
    "entry_spread_below_limit", "entry_price_outside_limit", "entry_portion_limit", ENTRY_TURNOVER_LIMIT,
})
_PUBLIC_ORDER_REASONS = EXECUTOR_ERROR_CODES | ENTRY_REFUSAL_REASONS | {
    ENTRY_GRID_CHANGED, OPEN_INTEREST_LIMIT, ORDER_INTERVAL_PENDING, "quote_changed",
}
_UNFILLED_REASONS = ZERO_FILL_CAUSES | {"oracle_price_limit", "invalid_price_tick", "cancelled", "expired"}
_REJECTION_CODES = frozenset(reason.value for reason in RejectClass)
_SUBMISSION_ERROR = re.compile(
    r"(?:http:[1-5][0-9]{2}(?::-?[0-9]{1,12})?|(?:adapter|transport):[A-Za-z_][A-Za-z0-9_]{0,79}|invalid_response:[1-5][0-9]{2})"
)


def _valid_submission_error(value: object) -> bool:
    return isinstance(value, str) and _SUBMISSION_ERROR.fullmatch(value) is not None


def public_order_result(value: object) -> dict | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise GuardProtocolError("execution response is invalid")
    reason, submission = value.get("rejectReason"), value.get("submissionError")
    # Preserve a specific safe cause when the adapter has one. Otherwise
    # expose only the normalized refusal or an unexplained terminal zero.
    # Never turn a zero into a rejection, or an unknown into a zero.
    if not isinstance(reason, str) or reason not in _PUBLIC_ORDER_REASONS:
        code = None
        if value.get("unknown") is False and value.get("filledQty") == 0:
            rejection = value.get("rejectClass")
            if isinstance(reason, str) and reason in _UNFILLED_REASONS:
                code = reason
            elif rejection is None:
                code = "no_fill"
            elif isinstance(rejection, str) and rejection in _REJECTION_CODES:
                code = rejection
        if code != reason:
            value = {**value, "rejectReason": code}
    if submission is not None and not _valid_submission_error(submission):
        value = {**value, "submissionError": None}
    return value


def execution_reply_payload(result: object) -> object:
    """Project immediate order results for the remote peer."""
    if isinstance(result, list):
        return [public_order_result(order) for order in result]
    return public_order_result(result)


def parse_result(value: object) -> ExecutionResult:
    if not isinstance(value, dict):
        raise GuardProtocolError("execution response is invalid")
    reject = value.get("rejectClass")
    allows_overfill = value.get("allowsOverfill", False)
    needs_fill_time = value.get("needsFillTime", False)
    ambiguous = value.get("ambiguousOrderId", False)
    if type(ambiguous) is not bool or (ambiguous and (
            value.get("unknown") is not True or value.get("exchangeOrderId") is not None or reject is not None)):
        raise GuardProtocolError("conflicting order IDs require an unresolved execution")
    durable_receipt = value.get("durableReceipt", False)
    receipt_id = value.get("journalReceiptId")
    submission_error = value.get("submissionError")
    quote_age = value.get("entryQuoteAgeMs")
    if quote_age is not None and (type(quote_age) is not int or not 0 <= quote_age < 2**31
                                  or reject != RejectClass.QUOTE_CHANGED.value):
        raise GuardProtocolError("execution quote age is invalid")
    if (not isinstance(allows_overfill, bool) or type(needs_fill_time) is not bool
            or type(durable_receipt) is not bool):
        raise GuardProtocolError("execution response is invalid")
    if receipt_id is not None:
        if not durable_receipt:
            raise GuardProtocolError("journal receipt is not durable")
        parse_journal_checkpoint((receipt_id, value.get("clientOrderId")))
    if submission_error is not None and not _valid_submission_error(submission_error):
        raise GuardProtocolError("execution response is invalid")
    try:
        reject_class = RejectClass(str(reject)) if reject is not None else None
        def amount(source: dict, key: str) -> float | None:
            return require_number(source[key], key, allow_zero=True) if source.get(key) is not None else None

        fees = tuple(
            ExecutionFee(str(item["coin"]), require_number(item["amount"], "amount", allow_zero=True))
            for item in value["fees"]
        )
        return ExecutionResult(
            filled_qty=amount(value, "filledQty") or 0.0,
            avg_price=amount(value, "avgPrice"),
            requested_qty=amount(value, "requestedQty"),
            fees=fees,
            client_order_id=(
                str(value["clientOrderId"])
                if value.get("clientOrderId") is not None else None
            ),
            exchange_order_id=(
                str(value["exchangeOrderId"])
                if value.get("exchangeOrderId") is not None else None
            ),
            reject_class=reject_class,
            reject_reason=(
                str(value["rejectReason"])
                if value.get("rejectReason") is not None else None
            ),
            retry_after_sec=amount(value, "retryAfterSec"),
            unknown=bool(value.get("unknown")),
            ambiguous_order_id=ambiguous,
            allows_overfill=allows_overfill,
            needs_fill_time=needs_fill_time,
            rollback_credit=value.get("rollbackCredit"),
            durable_receipt=durable_receipt,
            journal_receipt_id=receipt_id,
            submission_error=submission_error,
            entry_quote_age_ms=quote_age,
            filled_at_ms=(require_int(value["filledAtMs"], "filledAtMs")
                          if value.get("filledAtMs") is not None else None),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise GuardProtocolError("execution response is invalid") from exc


def public_error_code(exc: BaseException) -> str:
    if isinstance(exc, GuardPublicError):
        return exc.code
    if isinstance(exc, PermissionError):
        return "access_denied"
    if isinstance(exc, LookupError):
        return "not_found"
    if isinstance(exc, (ValueError, GuardProtocolError)):
        return "input_invalid"
    return "service_unavailable"


def public_error_frame(exc: BaseException, method: str | None = None) -> dict[str, object]:
    error: dict[str, object] = {"code": public_error_code(exc)}
    exchange = getattr(exc, "exchange", None)
    if isinstance(exchange, str) and exchange:
        error["exchange"] = exchange
    if isinstance(exc, GuardPublicError) and exc.symbol is not None:
        error["symbol"] = exc.symbol
    account_id = getattr(exc, "account_id", None)
    if isinstance(account_id, str) and re.fullmatch(r"[0-9a-f]{32}", account_id):
        error["accountId"] = account_id
    retry = getattr(exc, "retry_after_seconds", None)
    if type(retry) in (int, float) and 0 < retry < math.inf:
        error["retryAfterSeconds"] = retry
    if method == "refresh_positions":
        error["positionUnchanged"] = getattr(exc, "position_unchanged", False) is True
    return error
