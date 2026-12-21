"""Guard authority and evidence for venue dispatch.

Orders can checkpoint signed evidence. Writes can recheck authority at the
transport boundary. Guard owns both transitions.
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from contextlib import contextmanager
from contextvars import ContextVar

from executor.adapters.rest import REQUEST_LIFETIME_SEC, NotSentError
from executor.command import finish_cleanup
from executor.execution import ExecutionResult, PositionSnapshot, preserve_execution_evidence

_CURRENT: ContextVar[dict | None] = ContextVar("venue_dispatch", default=None)
_PLACEMENT: ContextVar[tuple | None] = ContextVar("venue_placement", default=None)


@contextmanager
def dispatch_scope(*, saved: Mapping | None = None,
                   save: Callable[[dict], Awaitable[None]] | None = None,
                   save_candidate: Callable[[dict], Awaitable[None]] | None = None,
                   save_order: Callable[..., Awaitable[None]] | None = None,
                   fee_cap: float | None = None, protective: bool = False,
                   attempt_id: int | None = None,
                   order_id_claimed: Callable[[int, str], Awaitable[bool]] | None = None,
                   authorize: Callable[[], Awaitable[None]] | None = None,
                   placement_budget: tuple | None = None,
                   validate_placement: Callable[[], None] | None = None,
                   native_position: Callable[[], PositionSnapshot | None] | None = None):
    token = _CURRENT.set({"saved": dict(saved) if saved is not None else None,
                          "save": save, "save_candidate": save_candidate, "save_order": save_order,
                          "fee_cap": fee_cap, "protective": protective,
                          "attempt_id": attempt_id, "order_id_claimed": order_id_claimed,
                          "submission_error": None, "authorize": authorize,
                          "placement_budget": placement_budget, "validate_placement": validate_placement,
                          "native_position": native_position})
    try:
        yield _CURRENT.get()
    finally:
        _CURRENT.reset(token)


async def submit_request(send, *args, validate: Callable[[], None] | None = None, **kwargs):
    """Mark the order's own write and the checks it must still pass on the wire.

    Guard's dispatch check runs first, then the adapter's ``validate``.
    """
    scope = _CURRENT.get()
    budget = scope["placement_budget"] if scope is not None else None
    checks = [check for check in (scope["validate_placement"] if scope is not None else None, validate)
              if check is not None]

    def check():
        for current in checks:
            current()

    # The budget must distinguish placement from preparatory POSTs even
    # when the command needs no additional wire checks.
    token = _PLACEMENT.set((budget, check if checks else None))
    try:
        return await send(*args, **kwargs)
    finally:
        _PLACEMENT.reset(token)


def placement_budget():
    return _PLACEMENT.get()


def note_submission_error(code: str) -> None:
    """Keep the first failed write's safe diagnostic inside this attempt."""
    state = _CURRENT.get()
    if state is not None and state["submission_error"] is None:
        state["submission_error"] = code


def note_interrupted_order(result: ExecutionResult) -> None:
    """A late stream update must not undo an earlier checkpoint in this attempt."""
    if (state := _CURRENT.get()) is not None:
        state["interrupted_order"] = preserve_execution_evidence(state.get("interrupted_order"), result)


async def checkpoint_order(result: ExecutionResult) -> None:
    """Persist a bound order before a follow-up write can change its state."""
    state = _CURRENT.get()
    if state is not None and state["save_order"] is not None:
        await state["save_order"](result)


async def checkpoint_candidate(order_id: str, observed: ExecutionResult | None) -> bool:
    """Return whether we wrote new evidence while the stream could advance."""
    state = _CURRENT.get()
    if state is None or state["save_candidate"] is None:
        return False
    qty = observed.filled_qty if observed else 0
    evidence = {"candidateOrderId": order_id, "filledQty": qty}
    if observed is not None and observed.avg_price is not None:
        evidence["avgPrice"] = observed.avg_price
    if observed is not None and observed.fees:
        evidence["fees"] = [{"coin": fee.coin, "amount": fee.amount} for fee in observed.fees]
    saved = state["saved"]
    if saved is not None:
        if saved.get("candidateOrderId") != order_id:
            raise ValueError("order candidate changed")
        if qty < saved["filledQty"]:
            return False
        if qty == saved["filledQty"]:
            evidence.update(saved)  # At the same size, only fill in missing fields.
            if evidence == saved:
                return False
    await finish_cleanup(state["save_candidate"](evidence))
    state["saved"] = evidence
    return True


def dispatch_details() -> dict | None:
    state = _CURRENT.get()
    return dict(state["saved"]) if state is not None and state["saved"] is not None else None


def history_start_ms(created_at_ms: int, order_id: str | None) -> int:
    # Journal and venue clocks differ. Only a bound exchange ID lets us
    # look back one request lifetime without matching an earlier attempt.
    return max(1, created_at_ms - int(REQUEST_LIFETIME_SEC * 1000)) if order_id else created_at_ms


def expected_fee_pct() -> float | None:
    state = _CURRENT.get()
    return state["fee_cap"] if state is not None else None


def protective_dispatch() -> bool:
    state = _CURRENT.get()
    return state is not None and state["protective"]


def execution_attempt_id() -> int | None:
    state = _CURRENT.get()
    return state["attempt_id"] if state is not None else None


async def order_id_claimed(candidate: str) -> bool:
    """Check whether another attempt on this position owns the venue ID."""
    scope = _CURRENT.get()
    if scope is None or scope["order_id_claimed"] is None:
        return False
    return await scope["order_id_claimed"](scope["attempt_id"], candidate)


def dispatch_authority() -> Callable[[], Awaitable[None]] | None:
    state = _CURRENT.get()
    return state["authorize"] if state is not None else None


def dispatch_native_position_reader() -> Callable[[], PositionSnapshot | None] | None:
    """Bind a reader for this leg before its checks run in either task of the pair."""
    scope = _CURRENT.get()
    return scope["native_position"] if scope is not None else None


async def checkpoint_dispatch(evidence: Mapping) -> None:
    state = _CURRENT.get()
    if state is None or state["save"] is None:
        raise NotSentError("signed order requires a durable execution attempt")
    evidence = dict(evidence)
    if state["saved"] is not None and state["saved"] != evidence:
        raise NotSentError("signed execution context cannot change")
    try:
        await state["save"](evidence)
    except Exception as exc:
        # No venue byte has been sent yet. Do not expose stored keys/SQL in a
        # transport diagnostic, or turn a failed checkpoint into UNKNOWN fill.
        raise NotSentError("signed execution context could not be recorded") from exc
    state["saved"] = evidence
