"""Postgres ownership for Execution Guard.

No caller receives encrypted credential columns.  Mutations that join a user,
account, credential or grant lock all involved rows in one transaction so the
Guard never trades across a concurrent rotation/revocation boundary.

One lock order, whatever plan a query gets. A change of a user's grants
(create, claim, commit, finish, revocation, manual acknowledgement) runs in
`_grant_lifecycle`: such transactions of one user wait for each other at its
entry, never for each other's rows, and then lock grants, then accounts in id
order (`_lock_accounts`). An order never takes the user's lock: it locks its
own grant row first and everything else under it.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import secrets
import uuid
from collections.abc import Callable, Iterable, Mapping
from contextlib import asynccontextmanager, nullcontext, suppress
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from fractions import Fraction

from asyncpg import DataError, InterfaceError, PostgresError, UniqueViolationError

from executor.adapters.credentials import SPECS, WEB_SESSION
from executor.adapters.rest import NotSentError
from executor.capacity import (
    apply_fill,
    decode_cost,
    encode_cost,
    exact,
    free_capacity,
    net_fill_qty,
    round_cost,
)
from executor.command import command_is_current
from executor.common.contracts import ACCOUNT_RETRY_SEC
from executor.common.database import get_postgres_pool
from executor.common.position_change import same_quantity
from executor.common.public_errors import normalize_execution_error_code
from executor.config import GuardSettings
from executor.execution import (
    ENTRY_TURNOVER_LIMIT,
    SYMBOL_NOT_WHITELISTED,
    ExecutionResult,
    ExecutionScope,
    PositionSnapshot,
    RejectClass,
    preserve_execution_evidence,
)
from executor.instructions import (
    AUTO_APPROVAL_DAILY_LIMITS,
    LEVERAGE_MAX,
    entry_turnover_limit,
    narrows_order,
    opening_portion_limit,
    parse_opening_permission,
)
from executor.models import LegKey
from executor.observability import timed
from executor.protocol import (
    GuardPublicError,
    parse_result,
    position_payload,
    result_payload,
)
from executor.rollback import plan_rollback, rollback_credit
from executor.verification import BINANCE_ALPHA_SESSION_EXPIRED, market_refusal

_NONCE_CONNECTION: ContextVar[object | None] = ContextVar("guard_nonce_connection", default=None)
_TEMPORARY_VERIFICATION_ISSUES = ("service_unavailable", "rate_limited")


class AccountLabelTakenError(ValueError):
    """Another live account of this user already carries the requested name."""


def _is_label_conflict(exc: Exception) -> bool:
    return (
        exc.__class__.__name__ == "UniqueViolationError"
        and str(getattr(exc, "constraint_name", "") or "")
        == "user_exchange_accounts_label_uq"
    )


class RemoteAccountChangedError(ValueError):
    pass


class AuthorizationIntegrityError(RuntimeError):
    """Durable authorization data cannot be interpreted safely."""


class PositionUnconfirmedError(PermissionError):
    """Admission needs confirmed position or account evidence before retrying."""

    def __init__(self, message: str, reject_class=RejectClass.NO_POSITION):
        super().__init__(message)
        self.reject_class = reject_class


def _id() -> str:
    return uuid.uuid4().hex


class InstrumentOpenRestricted(PermissionError):
    """A remembered venue refusal of entries on this instrument for this key."""

    reject_class = RejectClass.PERMISSION

    def __init__(self, reason: str, client_order_id: str):
        super().__init__(reason)
        self.client_order_id = client_order_id


# `LegKey.position_key` of a stored leg payload, in SQL and in Python.
_POSITION_KEY_SQL = (
    "(({leg} ->> 'market') || ':' || case when {leg} ->> 'market' = 'spot' "
    "then upper({leg} ->> 'baseAsset') else {leg} ->> 'rawSymbol' end)"
)

# An explicit disconnect ends management immediately, even while the key is
# retained to reconcile an order that was already admitted.
_ACCOUNT_DISCONNECT_SQL = """exists (select 1 from user_exchange_accounts a
    where a.id in ({grant}.buy_account_id, {grant}.sell_account_id)
      and (a.disconnect_requested or a.state = 'disconnected'))"""

# The caller's grant identifies the deal. Its latest committed version owns
# the position and records the release, even when finalization revokes the caller's grant.
_FINALIZATION_BASIS_SQL = """
    select g.*
    from live_execution_grants requested
    join live_execution_grants g using (deal_id, user_id)
    where requested.deal_id=$1 and requested.id=$2 and requested.user_id=$3
      and g.committed_at is not null
    order by g.version desc
    limit 1
"""

# Latest committed exposure per deal. Ownership checks exclude closed grants.
_COMMITTED_POSITION_LEGS_SQL = """
    select p.account_id, p.leg, p.qty, g.deal_id, g.status, g.user_id,
           coalesce((g.position_ledger->>'uncertain')::boolean,true) as uncertain,
           g.position_snapshot->'journalPending' = 'true'::jsonb as review_pending
    from (
      select distinct on (deal_id) deal_id,status,user_id,buy_account_id, sell_account_id,
             buy_leg, sell_leg, position_ledger, position_snapshot
      from live_execution_grants
      where committed_at is not null
      order by deal_id, version desc
    ) g
    cross join lateral (values
      (g.buy_account_id, g.buy_leg, (g.position_ledger #>> '{buy,qty}')::numeric),
      (g.sell_account_id, g.sell_leg, (g.position_ledger #>> '{sell,qty}')::numeric)
    ) p(account_id, leg, qty)
"""

_RECOVERABLE_POSITION_SQL = (
    "{leg}.status <> 'closed' and ({leg}.uncertain or {leg}.qty is null or {leg}.qty <> 0 or {leg}.review_pending)"
)

_USER_GRANT_STOP_SQL = """
    select coalesce(max(id), 0) from guard_security_events
    where resource_type = 'user' and resource_id = $1
      and event_type = 'grant.user_revoked'
"""

# A deadlock or serialization failure proves the database undid the whole
# transaction: running it again cannot apply anything twice.
_ROLLED_BACK_SQLSTATES = frozenset({"40P01", "40001"})
_STOP_ATTEMPTS = 3

# An expired proposal or an edit of a superseded order cannot be activated.
# Keep it in the journal, but do not offer it for approval or reserve the position.
_CURRENT_OPEN_ORDER_SQL = """(
    a.status='active' or (
        a.status in ('pending','claimed') and a.start_before>statement_timestamp()
        and exists(select 1 from live_execution_grants g
            where g.id=a.root_grant_id and g.open_sealed_at is null
              and (g.status='active' or g.status in ('pending','claimed') and g.start_before>statement_timestamp()))
        and (a.id=a.order_id or exists(select 1 from live_order_authorizations previous
            where previous.id=a.previous_authorization_id and previous.root_grant_id=a.root_grant_id
              and previous.order_id=a.order_id and previous.status='active'))
    )
)"""

_ORDER_BY_SCOPE_SQL = """
    from live_order_authorizations a
    where a.id=$1 and a.root_grant_id=$2 and a.deal_id=$3 and a.user_id=$4 and a.order_id=$5
"""


_RECOVERABLE_DEALS_SQL = f"""
select deal_id from live_execution_grants
where ($1::bigint is null or user_id=$1) and status in ('pending','claimed','active')
  and (committed_at is not null or ($1 is not null and start_before>statement_timestamp()))
union
select deal_id from ({_COMMITTED_POSITION_LEGS_SQL}) p
where ($1::bigint is null or p.user_id=$1)
  and {_RECOVERABLE_POSITION_SQL.format(leg='p')}
union
select a.deal_id from guard_execution_attempts a
where (a.state in ('dispatching','unknown') or a.journal_applied_at is null)
  and ($1::bigint is null or exists(select 1 from live_execution_grants g
        where g.id=a.grant_id and g.user_id=$1))
"""


def _leg_position_key(leg: Mapping[str, object]) -> str:
    return LegKey(
        exchange=str(leg.get("exchange") or ""), market=str(leg.get("market") or ""),
        raw_symbol=str(leg.get("rawSymbol") or ""), base_asset=str(leg.get("baseAsset") or ""),
    ).position_key


def _grant_payload(row) -> dict:
    return {
        "id": str(row["id"]), "dealId": str(row["deal_id"]),
        "rootGrantId": str(row["id"]),
        "version": int(row["version"]), "status": str(row["status"]),
        "startBefore": row["start_before"].isoformat(),
    }


def _order_authorization_payload(row) -> dict:
    return {
        "id": str(row["id"]), "dealId": str(row["deal_id"]),
        "orderId": str(row["order_id"]),
        "rootGrantId": str(row["root_grant_id"]),
        "version": int(row["version"]), "status": str(row["status"]),
        "startBefore": row["start_before"].isoformat(),
    }


def _check_confirmation_replay(row, *, user_id: int, matches: bool) -> None:
    if int(row["user_id"]) != user_id:
        raise PermissionError("operation belongs to another user")
    if not row["replayable"] or not matches:
        raise GuardPublicError("conflict")
    _check_confirmation_lifetime(row)


def _check_confirmation_lifetime(row) -> None:
    """A retired proposal is terminal. Already committed history stays replayable."""
    if row["committed_at"] is None and (
        row["status"] not in ("pending", "claimed")
        or row["start_before"] <= datetime.now(UTC)
    ):
        raise GuardPublicError("grant_expired")


def _require_current_proposal(order) -> None:
    """Only pending proposals need a live predecessor. Committed history stays replayable."""
    if order["status"] not in ("pending", "claimed"):
        return
    if order["start_before"] <= datetime.now(UTC):
        raise GuardPublicError("grant_expired")
    if not order["is_current"]:
        raise GuardPublicError("conflict")


def _json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


# One definition of an unresolved attempt for recovery and retention. Live
# dispatch and journal publication are normal until a lifecycle event quarantines
# the account; a credential check must not manufacture that event.
_UNRESOLVED_ATTEMPT_SQL = """
                    x.state in ('dispatching', 'unknown')
                    or (
                      x.state = 'terminal'
                      and x.journal_applied_at is null
                      and coalesce(
                        (x.response ->> 'filledQty')::double precision,
                        0
                      ) > 0
                    )
"""


# Changing position settings or ending management must also wait for
# manually acknowledged outcomes to be applied to the journal.
_PENDING_EXECUTION_SQL = f"""(({_UNRESOLVED_ATTEMPT_SQL})
    or (x.state='acknowledged' and x.journal_applied_at is null))"""


# Per-leg closes and fills awaiting acknowledgement. Only a priced partial
# contributes to the totals. Exit progress stays unknown until reconciliation.
_DEAL_EXECUTIONS_SQL = """
    with executed as (
      select request ->> 'legRole' as role, request ->> 'phase' as phase, state,
             client_order_id, created_at, id, journal_applied_at,
             request -> 'protective' as protective,
             not coalesce((response ->> 'unknown')::boolean, false) as proven,
             coalesce((response ->> 'avgPrice')::numeric, 0) as avg_price,
             coalesce((response ->> 'filledQty')::numeric, 0) as filled
      from guard_execution_attempts
      where deal_id = $1 and state in ('terminal', 'acknowledged')
    )
    select role,
           coalesce(sum(filled) filter (where phase = 'close' and priced), 0) as closed_qty,
           coalesce(sum(filled * avg_price) filter (where phase = 'close' and priced), 0) as closed_notional,
           bool_and(phase <> 'close' or journal_applied_at is not null or
                    (proven and (filled = 0 or protective is not null))) as close_progress_known,
           coalesce(sum(filled) filter (where phase = 'close' and proven
                    and protective = 'true'::jsonb and journal_applied_at is null), 0) as protective_unjournaled_qty,
           coalesce(array_agg(client_order_id order by created_at, id)
                    filter (where journal_applied_at is null and (state = 'acknowledged' or filled > 0)),
                    '{}') as unjournaled
    from (select *, proven or (state = 'acknowledged' and avg_price > 0) as priced from executed) accounted
    group by role
"""


_ACCOUNT_ISSUE_SQL = f"""
    case when a.state = 'needs_attention' and exists (
        select 1 from guard_execution_attempts x
        where x.account_id = a.id and ({_UNRESOLVED_ATTEMPT_SQL})
    ) then 'execution_recovery_required' else a.attention_reason end
"""

_ACCOUNT_SELECT_SQL = f"""
    select a.*, {_ACCOUNT_ISSUE_SQL} as issue_code,
    case when a.state = 'active' and not coalesce(c.status = 'ok', false)
         then case when c.status = 'failed' then coalesce(c.error, 'credential_check_failed')
                   else 'account_check_required' end
    end as route_issue_code, v.verification_error as verification_issue
    from user_exchange_accounts a
    left join exchange_credential_versions v on v.account_id = a.id and v.status = 'active'
    left join user_egress u on u.user_id = a.user_id
    left join account_egress_checks c
      on c.account_id = a.id and c.egress_id = u.current_id and c.credential_version_id = v.id
"""


_JSON_COLUMNS = frozenset(
    {
        "anchor",
        "allowance_base",
        "buy_leg",
        "details",
        "dispatch",
        "encrypted_payload",
        "entry_prices",
        "open_params",
        "open_target",
        "position_snapshot",
        "position_ledger",
        "request",
        "response",
        "sell_leg",
        "verification",
    }
)


def _decode_json(value: object) -> object:
    return json.loads(value) if isinstance(value, str) else value


def _row_payload(row) -> dict:
    value = dict(row)
    for name in _JSON_COLUMNS.intersection(value):
        value[name] = _decode_json(value[name])
    return value


def _snapshot_ledger(
    snapshot: Mapping,
    previous: Mapping | None = None,
    prices: Mapping[str, float] | None = None,
) -> dict:
    """Book the venue position against the ledger, every change at a price.

    The ledger already holds the bot's own fills. Whatever else the venue
    shows, a position adopted with the deal or changed outside the bot, is
    booked like a fill at the market price both legs had at this read: an
    addition at that price, a reduction at the average cost. A stored snapshot
    carries its own cost.
    """
    result = {"uncertain": False}
    for role in ("buy", "sell"):
        leg = snapshot["legs"][role]
        qty = abs(float(leg["signedQty"]))
        prior = previous[role] if previous is not None else {"qty": 0.0, "cost": "0"}
        held = float(prior["qty"])
        if leg.get("costUsd") is not None:
            cost = decode_cost(leg["costUsd"])
        elif qty == 0:
            cost = Fraction(0)
        elif same_quantity(qty, held, step=0.0):
            # Only float representation noise counts as unchanged here.
            cost = decode_cost(prior["cost"])
        else:
            # A reduction is booked at the average cost and needs no price.
            price = (prices or {}).get(role) if qty > held else 0.0
            if price is None:
                raise GuardPublicError("market_not_ready")
            _, cost = apply_fill(held, decode_cost(prior["cost"]), opening=qty > held,
                                 filled=abs(exact(qty) - exact(held)), price=price)
        result[role] = {"qty": qty, "cost": encode_cost(cost)}
    return result


def require_confirmed_position_ledger(ledger: Mapping | None) -> None:
    """Automatic recovery may reuse only a confirmed exact position basis."""
    if ledger is None:
        raise AuthorizationIntegrityError("authorization has no position ledger")
    if ledger["uncertain"]:
        raise GuardPublicError("position_check_required")


def _apply_ledger_result(ledger: dict, request: Mapping, response: Mapping) -> None:
    filled = float(response.get("filledQty") or 0.0)
    if filled <= 0:
        return
    price = float(response["avgPrice"])
    if not math.isfinite(filled) or not math.isfinite(price) or price <= 0:
        raise AuthorizationIntegrityError("invalid terminal fill")
    role = str(request["legRole"])
    position = ledger[role]
    # A spot BUY holds what it received; a SELL obligation counts the gross
    # buyback, its base-coin commission is an expense.
    if role == "buy" and request["leg"]["market"] != "perp":
        filled = net_fill_qty(filled, str(request["side"]), str(request["leg"]["baseAsset"]), response["fees"])
    qty, cost = apply_fill(float(position["qty"]), decode_cost(position["cost"]),
                           opening=request["phase"] == "open", filled=filled, price=price)
    ledger[role] = {"qty": qty, "cost": encode_cost(cost)}


def _position_fill(request: Mapping, response: Mapping | None) -> Decimal:
    """Signed venue position change of a known terminal fill: buys add."""
    filled = float((response or {}).get("filledQty") or 0.0)
    if filled <= 0 or (response or {}).get("unknown"):
        return Decimal(0)
    side = str(request["side"])
    net = (net_fill_qty(filled, side, str(request["leg"]["baseAsset"]), response["fees"])
           if request["leg"]["market"] != "perp" else filled)
    return Decimal(str(net)) * (1 if side == "buy" else -1)


def _merge_attempt_fees(row: Mapping, result: ExecutionResult) -> tuple[ExecutionResult, ExecutionResult]:
    """Validate metadata against the locked terminal fill before merging it."""
    previous = parse_result(_decode_json(row["response"]))
    if row["state"] != "terminal" or previous.unknown or not previous.filled:
        raise PermissionError("commission requires a known terminal execution")
    if (result.unknown or result.reject_class is not None
            or result.client_order_id != previous.client_order_id
            or result.exchange_order_id != previous.exchange_order_id
            or exact(result.filled_qty) != exact(previous.filled_qty)
            or not math.isclose(result.avg_price or 0, previous.avg_price or 0, rel_tol=1e-10)):
        raise AuthorizationIntegrityError("commission evidence changed the terminal execution")
    stamp = previous.filled_at_ms or result.filled_at_ms
    return previous, replace(previous, fees=previous.fees or result.fees,
        filled_at_ms=stamp, needs_fill_time=previous.needs_fill_time and stamp is None)


_ADVANCE_POSITION_SQL = """
insert into guard_position_journal as journal
  (account_id, position_key, version, unpublished, unpublished_gross, unpublished_since, unpublished_time_ms)
values ($1, $2, 1, $3::numeric, $5::numeric,
        case when $5::numeric <> 0 then now() end, $4)
on conflict (account_id, position_key) do update set
  version = journal.version + 1,
  unpublished = journal.unpublished + $3::numeric,
  unpublished_gross = journal.unpublished_gross + $5::numeric,
  unpublished_since = case when $5::numeric = 0 then journal.unpublished_since else now() end,
  unpublished_time_ms = case
    when $5::numeric = 0 then journal.unpublished_time_ms
    when journal.unpublished_since is null then $4
    when journal.unpublished_time_ms is null or $4 is null then null
    else greatest(journal.unpublished_time_ms, $4) end
returning version
"""


async def _note_position_journal(conn, changes) -> None:
    """Fence changed execution evidence in a consistent position lock order."""
    positions = {(str(account_id), _leg_position_key(_decode_json(request))) for account_id, request in changes}
    for account_id, position_key in sorted(positions):
        await conn.execute(_ADVANCE_POSITION_SQL, account_id, position_key, 0, None, 0)


class _KeyedLocks:
    """Serialize by key without retaining every key for the process lifetime."""

    def __init__(self) -> None:
        self._entries: dict[object, tuple[asyncio.Lock, int]] = {}

    def __len__(self) -> int:
        return len(self._entries)

    @asynccontextmanager
    async def hold(self, key: object):
        # Registration is intentionally synchronous. Guard runs on one event
        # loop, so no task can interleave before the waiter is counted, and
        # cancellation cannot interrupt the matching synchronous cleanup.
        lock, users = self._entries.get(key) or (asyncio.Lock(), 0)
        self._entries[key] = (lock, users + 1)
        try:
            async with lock:
                yield
        finally:
            registered = self._entries.get(key)
            if registered is None or registered[0] is not lock:
                raise RuntimeError("keyed lock registry invariant violated")
            _, users = registered
            if users == 1:
                self._entries.pop(key)
            else:
                self._entries[key] = (lock, users - 1)


_user_turns = _KeyedLocks()


@asynccontextmanager
async def _grant_lifecycle(user_id: int, *, changes=None):
    """A transaction that changes the user's grants, after any other has ended.

    The turn is awaited in process before a pool connection is taken, so a
    queue of one user's changes never holds connections other users' orders
    need. The advisory lock keeps the same order across processes.
    """
    async with _user_turns.hold(int(user_id)):
        pool = await get_postgres_pool()
        completion = changes if changes is not None else nullcontext()
        async with pool.acquire() as conn, completion, conn.transaction():
            await conn.execute("select pg_advisory_xact_lock(hashtextextended($1, 0))", f"user-grants:{int(user_id)}")
            yield conn


async def _lock_accounts(conn, *account_ids: str, active: bool = False) -> dict:
    """Lock exchange accounts in id order and return them by id. `active`
    requires every one of them to exist and be active."""
    rows = await conn.fetch(
        "select * from user_exchange_accounts where id = any($1::varchar[]) order by id for update",
        list(account_ids),
    )
    accounts = {str(row["id"]): row for row in rows}
    if active and (set(accounts) != set(account_ids) or any(str(row["state"]) != "active" for row in rows)):
        raise ValueError("one or more exchange accounts are not active")
    return accounts


# ON CONFLICT takes the position row lock even when WHERE false skips the
# update. First insertion and existing-row locks use identical ordering.
_POSITION_LOCK_SQL = """insert into guard_position_journal(account_id, position_key)
    select account_id, position_key
    from unnest($1::varchar[], $2::text[]) with ordinality as wanted(account_id, position_key, ordinal)
    order by ordinal
    on conflict(account_id, position_key) do update set account_id=excluded.account_id where false"""


# A policy edit preserves the original setup only until the first committed
# renewal. Margin refresh and dispatch must agree even after several edits.
_NO_COMMITTED_RENEWAL_SQL = """not exists (
    select from live_order_authorizations
    where deal_id = {deal_id} and order_id = $5 and id <> order_id
      and not is_policy_edit and committed_at is not null
)"""
_ADMISSION_FACTS_SQL = f"""
    select facts.*, case when facts."authorization" ->> 'id' <> $5
        and '0'::jsonb in (facts.grant_row #> '{{position_ledger,buy,qty}}',
                           facts.grant_row #> '{{position_ledger,sell,qty}}')
        then {_NO_COMMITTED_RENEWAL_SQL.format(deal_id="$2")} else false end as keeps_original_setup
    from guard_admission_facts($1,$2,$3,$4,$5,$6,$7::jsonb) facts"""
_CLAIM_ATTEMPTS_SQL = "select * from guard_claim_attempts($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9::jsonb)"
# Claims that found their facts changed are checked again on the new facts.
# Every retry means another writer committed a checked fact in between, so a
# few suffice; past them the portion is refused unsent and planned again.
_ADMISSION_CLAIMS = 3


@dataclass(frozen=True)
class AdmissionFacts:
    """One read of a portion's admission facts, keyed by client order ID."""
    legs: Mapping[str, dict]
    fingerprint: str


@asynccontextmanager
async def _admission_connection(pool, stage):
    with timed("guard_pool_acquire", operation=stage):
        conn = await pool.acquire()
    try:
        with timed(stage, backend_pid=conn.get_server_pid()):
            yield conn
    finally:
        await pool.release(conn)


def _admission_arguments(scope: ExecutionScope, orders: list[Mapping[str, object]]) -> tuple:
    opening = all(o["request"]["phase"] == "open" for o in orders)
    return (scope.grant_id, scope.deal_id, int(scope.user_id), scope.authorization_id, scope.order_id, opening)


def _admission_wanted(orders: list[Mapping[str, object]], reverify_max_age_sec: float) -> list[dict]:
    """Admission legs in the one position lock order."""
    wanted = []
    for order in orders:
        leg, metrics = order["request"]["leg"], order["request"].get("metrics")
        wanted.append(dict(
            client_order_id=order["client_order_id"], account_id=order["account_id"],
            position_key=_leg_position_key(leg), market=leg["market"], symbol=leg["rawSymbol"],
            reverify_max_age_sec=reverify_max_age_sec,
            rollback=(dict(scope=metrics["scope"], target=metrics["target"])
                      if isinstance(metrics, dict) and metrics.get("rollback") else None),
        ))
    return sorted(wanted, key=lambda item: (item["account_id"], item["position_key"]))


def _grant_in_scope(grant: Mapping[str, object], scope: ExecutionScope) -> bool:
    return (grant["user_id"] == scope.user_id and grant["deal_id"] == scope.deal_id
            and str(grant["buy_account_id"]) == scope.buy_account_id
            and str(grant["sell_account_id"]) == scope.sell_account_id
            and grant["buy_leg"] == scope.buy_leg.as_payload() and grant["sell_leg"] == scope.sell_leg.as_payload()
            and grant["anchor"] == dict(scope.anchor))


async def _lock_positions(conn, positions: Iterable[tuple[str, str]]) -> None:
    wanted = sorted(set(positions))
    if wanted:
        await conn.execute(_POSITION_LOCK_SQL, *zip(*wanted))


def _safe_account(row) -> dict:
    value = _row_payload(row)
    issue = value.get("issue_code")
    if issue is None and value.get("route_issue_code") is not None:
        issue = normalize_execution_error_code(
            value["route_issue_code"], fallback_code="credential_check_failed",
        )
    payload = {
        "id": str(value["id"]),
        "exchange": str(value["exchange"]),
        "label": str(value.get("label") or ""),
        "state": str(value["state"]),
        "issueCode": issue,
        "remoteAccountId": (
            str(value["remote_account_id"])
            if value.get("remote_account_id") is not None else None
        ),
        "verification": value.get("verification") or {},
        "createdAt": value["created_at"].isoformat(),
        "updatedAt": value["updated_at"].isoformat(),
    }
    if issue is None and value.get("verification_issue") is not None:
        payload["verificationIssue"] = normalize_execution_error_code(
            value["verification_issue"], fallback_code="credential_check_failed",
        )
    if value.get("disconnect_requested"):
        payload["disconnectRequested"] = True
    return payload


class GuardStore:
    async def entry_restrictions(self, account_id: str, leg: LegKey | None = None) -> list[dict]:
        """Instrument refusals remembered for the account's current key."""
        pool = await get_postgres_pool()
        rows = await pool.fetch(
            """select r.market, r.symbol, r.reason, r.refused_at from guard_entry_restrictions r
               join exchange_credential_versions v on v.id=r.credential_version_id and v.status='active'
               where v.account_id=$1 and ($2::text is null or (r.market=$2 and r.symbol=$3))
               order by r.market, r.symbol""",
            account_id, leg.market if leg else None, leg.raw_symbol if leg else None,
        )
        return [dict(row) for row in rows]

    async def lift_entry_restrictions(self, account_id: str, restrictions: list[dict]) -> None:
        """Lift exactly the refusals the owner reviewed; a later refusal stays."""
        if restrictions:
            pool = await get_postgres_pool()
            await pool.execute(
                """delete from guard_entry_restrictions r using exchange_credential_versions v,
                     unnest($2::text[], $3::text[], $4::timestamptz[]) reviewed(market, symbol, refused_at)
                   where v.id=r.credential_version_id and v.account_id=$1 and v.status='active'
                     and (r.market, r.symbol, r.refused_at) = (reviewed.market, reviewed.symbol, reviewed.refused_at)""",
                account_id, [row["market"] for row in restrictions], [row["symbol"] for row in restrictions],
                [row["refused_at"] for row in restrictions],
            )

    def __init__(self, *, require_withdrawal_isolation: bool = False,
                 reverify_max_age_sec: float = GuardSettings.reverify_max_age_sec) -> None:
        self.require_withdrawal_isolation = require_withdrawal_isolation
        self.reverify_max_age_sec = reverify_max_age_sec

    def accepts_credentials(self, exchange: str, withdrawal_disabled: object, credential_type: object) -> bool:
        if not self.require_withdrawal_isolation or withdrawal_disabled is True:
            return True
        spec = SPECS.get(exchange)
        # An API-key exception only covers an unknown withdrawal permission.
        return (
            spec is not None
            and credential_type is not None
            and credential_type == spec.self_hosted_credential_type
            and (withdrawal_disabled is None or credential_type == WEB_SESSION)
        )

    @staticmethod
    async def prepare_connection(connection) -> None:
        """Load admission codecs and compile the facts query before accepting work.

        Typed NULLs and an empty set of legs neither select a
        user's position nor create an authorization or execution reservation.
        asyncpg also runs this initializer for replacement pool connections.
        """
        with timed("guard_pool_init", force=True, backend_pid=connection.get_server_pid()):
            await connection.prepare("select null::varchar[], null::text[]")
            await connection.fetch(_ADMISSION_FACTS_SQL, None, None, 0, None, None, False, "[]")

    @staticmethod
    async def release_connection(connection) -> None:
        """Return a Guard connection to its pool without asyncpg's reset query.

        One round trip less on every release, including both admission calls.
        asyncpg still rolls back an open transaction first. Guard leaves no
        other session state behind: no SET, LISTEN or cursor, and its one
        session advisory lock (`nonce_guard`) unlocks or terminates the
        connection itself, even when cancelled.
        """

    # Guard is the only runtime writer. Notify its existing adapter owner after
    # a semantic account transaction has ended, including an uncertain COMMIT.
    # The callback only marks memory stale; it must never await account locks.
    accounts_changed: Callable[[Iterable[str]], None] | None = None

    async def ensure_user(self, user_id: int) -> None:
        pool = await get_postgres_pool()
        await pool.execute("insert into executor_users(user_id) values($1) on conflict do nothing", int(user_id))

    @asynccontextmanager
    async def _account_changes(self, account_ids: Iterable[str]):
        try:
            yield
        finally:
            ids = tuple(dict.fromkeys(account_ids))
            if ids and self.accounts_changed is not None:
                self.accounts_changed(ids)

    @staticmethod
    async def _account_payload(conn, account_id: str) -> dict:
        row = await conn.fetchrow(_ACCOUNT_SELECT_SQL + " where a.id = $1", account_id)
        if row is None:
            raise LookupError("exchange account not found")
        return _safe_account(row)

    async def prepare_account(
        self,
        *,
        user_id: int,
        exchange: str,
        label: str,
    ) -> tuple[dict, str]:
        account_id = _id()
        credential_version_id = _id()
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            # Replace unfinished preparations for the same exchange or name.
            await conn.execute(
                """
                delete from user_exchange_accounts
                where user_id = $1 and state = 'pending'
                  and (exchange = $2 or lower(btrim(label)) = lower(btrim($3)))
                """,
                int(user_id),
                exchange,
                label,
            )
            try:
                account = await conn.fetchrow(
                    """
                    insert into user_exchange_accounts
                      (id, user_id, exchange, label, state)
                    values ($1, $2, $3, $4, 'pending')
                    returning *
                    """,
                    account_id,
                    int(user_id),
                    exchange,
                    label,
                )
            except Exception as exc:
                if _is_label_conflict(exc):
                    raise AccountLabelTakenError(label) from exc
                raise
            await conn.execute(
                """
                insert into exchange_credential_versions (id, account_id, status)
                values ($1, $2, 'pending')
                """,
                credential_version_id,
                account_id,
            )
            await self._event(
                conn,
                user_id=user_id,
                event_type="account.prepared",
                resource_type="exchange_account",
                resource_id=account_id,
                details={"exchange": exchange},
            )
            payload = await self._account_payload(conn, str(account["id"]))
        return payload, credential_version_id

    async def prepare_rotation(
        self,
        *,
        user_id: int,
        account_id: str,
    ) -> tuple[dict, str]:
        credential_version_id = _id()
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            account = await conn.fetchrow(
                """
                select * from user_exchange_accounts
                where id = $1 and user_id = $2
                  and state in ('active', 'needs_attention')
                for update
                """,
                account_id,
                int(user_id),
            )
            if account is None:
                raise LookupError("exchange account not found")
            await conn.execute(
                """
                delete from exchange_credential_versions
                where account_id = $1 and status = 'pending'
                """,
                account_id,
            )
            await conn.execute(
                """
                insert into exchange_credential_versions (id, account_id, status)
                values ($1, $2, 'pending')
                """,
                credential_version_id,
                account_id,
            )
            await self._event(
                conn,
                user_id=user_id,
                event_type="credential.rotation_prepared",
                resource_type="exchange_account",
                resource_id=account_id,
            )
            payload = await self._account_payload(conn, str(account["id"]))
        return payload, credential_version_id

    async def begin_verification(
        self,
        *,
        user_id: int,
        account_id: str,
        credential_version_id: str,
        key_id: str,
        encrypted_payload: Mapping[str, object],
    ) -> dict:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            account = await conn.fetchrow(
                """
                select * from user_exchange_accounts
                where id = $1 and user_id = $2 and state in ('pending', 'active', 'needs_attention')
                for update
                """,
                account_id,
                int(user_id),
            )
            if account is None:
                raise LookupError("exchange account not found")
            updated = await conn.fetchrow(
                """
                update exchange_credential_versions
                set key_id = $3, encrypted_payload = $4::jsonb,
                    status = 'verifying', verification_error = null
                where id = $1 and account_id = $2 and status in ('pending', 'invalid')
                returning id
                """,
                credential_version_id,
                account_id,
                key_id,
                _json(encrypted_payload),
            )
            if updated is None:
                raise LookupError("credential version is not pending")
        return _row_payload(account)

    async def activate_credentials(
        self,
        *,
        user_id: int,
        account_id: str,
        credential_version_id: str,
        remote_account_id: str | None,
        verification: Mapping[str, object],
        egress_id: str | None,
        rename: tuple[str, str] | None = None,
        covered_instruments: list[str] | None = None,
    ) -> dict:
        """Make a verified key version active.

        `egress_id` is the user's IP the key was verified through (None: the
        server's own). That acceptance is recorded in the same transaction:
        the key must never be active on a route without it.
        """
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, self._account_changes((account_id,)), conn.transaction():
            account = await conn.fetchrow(
                """
                select * from user_exchange_accounts
                where id = $1 and user_id = $2 and state in ('pending', 'active', 'needs_attention')
                for update
                """,
                account_id,
                int(user_id),
            )
            if account is None:
                raise LookupError("exchange account not found")
            if rename is not None and account["label"] != rename[0]:
                raise GuardPublicError("conflict")
            session_was_expired = account["attention_reason"] == BINANCE_ALPHA_SESSION_EXPIRED
            current_remote = account["remote_account_id"]
            if (
                current_remote is not None
                and (
                    remote_account_id is None
                    or str(current_remote) != str(remote_account_id)
                )
            ):
                raise RemoteAccountChangedError(
                    "replacement credentials belong to another exchange account"
                )
            version = await conn.fetchrow(
                """
                select id from exchange_credential_versions
                where id = $1 and account_id = $2 and status = 'verifying'
                for update
                """,
                credential_version_id,
                account_id,
            )
            if version is None:
                raise LookupError("credential version is not being verified")
            if account["state"] != "pending":
                # Live work can follow a new key only with a matching account
                # identity and verified access to the market that work uses.
                # The expiry sweep releases claims after any concurrent commit.
                covered_markets = list(verification.get("markets", ())) if current_remote is not None else []
                if covered_instruments is not None and current_remote is not None:
                    covered_markets = covered_instruments
                if any(await self._account_retention(
                    conn, account_id, include_uncommitted=True, covered_markets=covered_markets,
                )):
                    raise GuardPublicError("account_has_open_positions")
            await conn.execute(
                """
                update exchange_credential_versions
                set status = 'deleted', encrypted_payload = null, key_id = null, retired_at = now()
                where account_id = $1 and status = 'active'
                """,
                account_id,
            )
            await conn.execute(
                """
                update exchange_credential_versions
                set status = 'active', verified_at = now(), verification_error = null
                where id = $1
                """,
                credential_version_id,
            )
            recovery_blocked = bool(
                await conn.fetchval(
                    f"""
                    select exists (
                      select 1 from guard_execution_attempts x
                      where x.account_id = $1 and ({_UNRESOLVED_ATTEMPT_SQL})
                    )
                    """,
                    account_id,
                )
            )
            ready_state = "needs_attention" if account["disconnect_requested"] else "active"
            try:
                account = await conn.fetchrow(
                    """
                    update user_exchange_accounts
                    set state = $5,
                        label = coalesce($6::text, label),
                        remote_account_id = coalesce(remote_account_id, $3),
                        verification = $4::jsonb,
                        attention_reason = null,
                        disconnected_at = null,
                        updated_at = now()
                    where id = $1 and user_id = $2
                    returning *
                    """,
                    account_id,
                    int(user_id),
                    remote_account_id,
                    _json(verification),
                    "needs_attention" if recovery_blocked else ready_state,
                    rename[1] if rename is not None else None,
                )
            except Exception as exc:
                if isinstance(exc, UniqueViolationError) and exc.constraint_name == "user_exchange_accounts_remote_uq":
                    raise GuardPublicError("account_already_connected", exchange=account["exchange"]) from exc
                if rename is not None and _is_label_conflict(exc):
                    raise AccountLabelTakenError(rename[1]) from exc
                raise
            if egress_id is not None:
                await self._record_egress_check(
                    conn, account_id=account_id, egress_id=egress_id,
                    credential_version_id=credential_version_id, status="ok",
                )
            await self._event(
                conn,
                user_id=user_id,
                event_type="credential.activated",
                resource_type="exchange_account",
                resource_id=account_id,
                details={"exchange": account["exchange"]},
            )
            if rename is not None:
                await self._event(
                    conn, user_id=user_id, event_type="account.renamed",
                    resource_type="exchange_account", resource_id=account_id,
                )
            if session_was_expired:
                await self._event(conn, user_id=user_id, event_type="account.session_restored",
                                  resource_type="exchange_account", resource_id=account_id,
                                  notification_pending=True)
            payload = await self._account_payload(conn, str(account["id"]))
        return payload

    async def fail_verification(
        self,
        *,
        user_id: int,
        account_id: str,
        credential_version_id: str,
        error_code: str,
    ) -> None:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            await conn.execute(
                """
                update exchange_credential_versions v
                set status = 'invalid', verification_error = $4,
                    encrypted_payload = null, key_id = null, retired_at = now()
                from user_exchange_accounts a
                where v.id = $1 and v.account_id = $2
                  and a.id = v.account_id and a.user_id = $3
                  and v.status = 'verifying'
                """,
                credential_version_id,
                account_id,
                int(user_id),
                error_code,
            )
            # A never-activated account is connect-flow scratch: discard it so a
            # failed first verification leaves nothing behind. Credential
            # versions cascade; the audit event below survives on its own.
            await conn.execute(
                """
                delete from user_exchange_accounts
                where id = $1 and user_id = $2 and state = 'pending'
                """,
                account_id,
                int(user_id),
            )
            await self._event(
                conn,
                user_id=user_id,
                event_type="credential.verification_failed",
                resource_type="exchange_account",
                resource_id=account_id,
                details={"code": error_code},
            )

    async def list_accounts(self, user_id: int, *, account_id: str | None = None) -> list[dict]:
        """List visible accounts or read one account, including a prepared connection."""
        pool = await get_postgres_pool()
        rows = await pool.fetch(
            f"""
            {_ACCOUNT_SELECT_SQL}
            where a.user_id = $1 and a.state <> 'disconnected'
              and (($2::text is null and a.state <> 'pending') or a.id = $2)
            order by a.exchange, a.created_at
            """,
            int(user_id),
            account_id,
        )
        return [_safe_account(row) for row in rows]

    async def recently_verified_account(
        self, *, account_id: str, expected: Mapping[str, object], markets: set[str],
    ) -> dict | None:
        """Reuse an existing positive verdict for this key and route during a temporary outage."""
        if self.reverify_max_age_sec <= 0:
            return None
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            _ACCOUNT_SELECT_SQL + """
            where a.id = $1 and v.id = $2 and u.current_id = $3
              and u.switched_at is not distinct from $4::timestamptz
              and a.state = 'active' and a.attention_reason is null
              and c.status = 'ok'
              and guard_can_reuse_verification(
                  v.verification_error, v.verified_at, u.switched_at,
                  a.verification->'withdrawalDisabled' = 'true'::jsonb, $5, clock_timestamp())
              and (a.verification->'markets') ?& $6::text[]
            """,
            account_id, expected["credential_version_id"], expected["egress_id"],
            expected.get("egress_switched_at"), self.reverify_max_age_sec, sorted(markets),
        )
        return _safe_account(row) if row is not None else None

    async def record_verification_issue(self, *, expected: Mapping[str, object], code: str) -> None:
        """Record an incomplete check without renewing proof or forgetting a refusal."""
        pool = await get_postgres_pool()
        await pool.execute(
            """update exchange_credential_versions v set verification_error = $3
               from user_exchange_accounts a left join user_egress u on u.user_id = a.user_id
               where v.account_id = a.id and v.id = $1 and v.status = 'active' and v.verified_at = $2
                 and u.current_id is not distinct from $6::text
                 and u.switched_at is not distinct from $7::timestamptz
                 and v.verification_error is distinct from $3
                 and v.verification_error is distinct from $4
                 and (($3 <> 'account_check_required' and $3 <> all($5::text[]))
                      or v.verification_error is null or v.verification_error = any($5::text[]))""",
            expected["credential_version_id"], expected["verified_at"], code, BINANCE_ALPHA_SESSION_EXPIRED,
            _TEMPORARY_VERIFICATION_ISSUES, expected["egress_id"], expected.get("egress_switched_at"),
        )

    async def active_credentials(self, account_id: str) -> dict:
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            """
            select
              a.id as account_id,
              a.user_id,
              a.exchange,
              a.state,
              a.updated_at,
              a.attention_reason,
              a.remote_account_id,
              v.id as credential_version_id,
              v.verification_error,
              v.verified_at,
              v.key_id,
              v.encrypted_payload,
              e.id as egress_id,
              e.proxy as egress_proxy,
              u.switched_at as egress_switched_at,
              c.status as egress_check_status,
              c.error as egress_check_error,
              c.checked_at as egress_checked_at,
              coalesce(c.status = 'ok', false) as egress_verified
            from user_exchange_accounts a
            join exchange_credential_versions v
              on v.account_id = a.id and v.status = 'active'
            left join user_egress u on u.user_id = a.user_id
            left join egress e on e.id = u.current_id
            left join account_egress_checks c
              on c.account_id = a.id and c.egress_id = e.id and c.credential_version_id = v.id
            where a.id = $1
            """,
            account_id,
        )
        if row is None:
            raise LookupError("active exchange credentials not found")
        return _row_payload(row)

    async def apply_account_verification(
        self,
        *,
        account_id: str,
        expected: Mapping[str, object],
        remote_account_id: str | None,
        verification: Mapping[str, object],
        fresh_proof: bool,
    ) -> dict:
        """Persist changed credential facts and restore an existing quarantine.

        A normal in-flight order does not create an incident. Unchanged proofs
        preserve the account version used for explicit manual review.
        """
        pool = await get_postgres_pool()
        changed_accounts: set[str] = set()
        async with pool.acquire() as conn, self._account_changes(changed_accounts), conn.transaction():
            account = await conn.fetchrow(
                """
                select *
                from user_exchange_accounts
                where id = $1
                  and state in ('active', 'closing_only', 'needs_attention')
                for update
                """,
                account_id,
            )
            if account is None:
                raise PermissionError("exchange account is not recoverable")
            await self._require_check_context(conn, account, expected)
            if expected.get("verification_error") == BINANCE_ALPHA_SESSION_EXPIRED and not fresh_proof:
                raise GuardPublicError(BINANCE_ALPHA_SESSION_EXPIRED)
            state = str(account["state"])
            if state == "needs_attention" and not account["disconnect_requested"]:
                blocked, _, _ = await self._account_retention(conn, account_id)
                if not blocked:
                    state = "active"
            if account["attention_reason"] is not None:
                changed_accounts.add(account_id)
            await self._write_account_verification(
                conn, account, remote_account_id=remote_account_id, verification=verification,
                fresh_version=expected["credential_version_id"] if fresh_proof else None, restored_state=state,
            )
            if fresh_proof and expected.get("egress_id") is not None and not expected.get("egress_verified"):
                changed_accounts.add(account_id)
                await self._record_egress_check(
                    conn, account_id=account_id, egress_id=expected["egress_id"],
                    credential_version_id=expected["credential_version_id"], status="ok",
                )
            if bool(account["disconnect_requested"]):
                if await self._finalize_requested_disconnect(conn, account_id):
                    changed_accounts.add(account_id)
            elif account["attention_reason"] == BINANCE_ALPHA_SESSION_EXPIRED:
                await self._event(conn, user_id=account["user_id"], event_type="account.session_restored",
                                  resource_type="exchange_account", resource_id=account_id,
                                  notification_pending=True)
            payload = await self._account_payload(conn, account_id)
        return payload

    @staticmethod
    async def _write_account_verification(
        conn, account, *, remote_account_id: str | None, verification: Mapping[str, object],
        fresh_version: str | None, restored_state: str | None = None,
    ) -> None:
        """Save accepted key facts in the caller's transaction, preserving account state during a route switch."""
        current_remote = account["remote_account_id"]
        if current_remote is not None and (remote_account_id is None or str(current_remote) != str(remote_account_id)):
            raise RemoteAccountChangedError("credentials belong to another exchange account")
        if fresh_version is not None:
            # Only a newly accepted venue answer advances the positive proof.
            await conn.execute(
                """update exchange_credential_versions set verified_at=clock_timestamp(),
                          verification_error=null where id=$1""",
                fresh_version,
            )
            if account["exchange"] == "binalpha":
                # The account lock orders proofs and refusals even when the clock moves back.
                # A superseded session refusal cannot authorize traffic on the reserve IP.
                await conn.execute(
                    """delete from account_egress_checks
                       where account_id=$1 and credential_version_id=$2 and status='failed' and error=$3""",
                    account["id"], fresh_version, BINANCE_ALPHA_SESSION_EXPIRED,
                )
        await conn.execute(
            """
            update user_exchange_accounts
            set state = $4, remote_account_id = coalesce(remote_account_id, $2),
                verification = $3::jsonb, attention_reason = $5,
                updated_at = clock_timestamp()
            where id = $1
              and (state <> $4
                or remote_account_id is distinct from coalesce(remote_account_id, $2)
                or verification is distinct from $3::jsonb
                or attention_reason is distinct from $5)
            """,
            account["id"], remote_account_id, _json(verification),
            restored_state if restored_state is not None else account["state"],
            account["attention_reason"] if restored_state is None else None,
        )

    @staticmethod
    async def _require_check_context(conn, account, expected: Mapping[str, object]) -> None:
        """A venue answer must still describe the same key, effective route, proof and issue."""
        current = await conn.fetchrow(
            """select v.id as credential_version_id, v.verified_at,
                      u.current_id as egress_id, u.switched_at as egress_switched_at
               from exchange_credential_versions v
               left join user_egress u on u.user_id = $2
               where v.account_id = $1 and v.status = 'active'""",
            account["id"], account["user_id"],
        )
        if (current is None or account["updated_at"] != expected["updated_at"]
                or current["credential_version_id"] != expected["credential_version_id"]
                or current["verified_at"] != expected["verified_at"]
                or current["egress_id"] != expected["egress_id"]
                or current["egress_switched_at"] != expected["egress_switched_at"]):
            raise GuardPublicError("service_unavailable")

    async def mark_account_attention(
        self,
        *,
        account_id: str,
        reason: str,
        expected: Mapping[str, object],
    ) -> None:
        pool = await get_postgres_pool()
        changed_accounts: set[str] = set()
        async with pool.acquire() as conn, self._account_changes(changed_accounts), conn.transaction():
            account = await conn.fetchrow(
                """select * from user_exchange_accounts
                   where id = $1 and state in ('active', 'closing_only', 'needs_attention')
                   for update""", account_id,
            )
            if account is not None:
                await self._require_check_context(conn, account, expected)
                if expected.get("verification_error") == BINANCE_ALPHA_SESSION_EXPIRED:
                    return
                if (reason == BINANCE_ALPHA_SESSION_EXPIRED and expected.get("egress_id") is not None
                        and not expected.get("egress_verified")):
                    await self._record_egress_check(
                        conn, account_id=account_id, egress_id=expected["egress_id"],
                        credential_version_id=expected["credential_version_id"], status="failed", error=reason,
                    )
                if await self._mark_attention(conn, account, reason):
                    changed_accounts.add(account_id)

    async def _mark_attention(self, conn, account, reason: str) -> bool:
        """The caller owns the account row. Each transition produces one notice."""
        if account["exchange"] == "binalpha" and reason == BINANCE_ALPHA_SESSION_EXPIRED:
            await conn.execute(
                """update exchange_credential_versions set verification_error=$2
                   where account_id=$1 and status='active' and verification_error is distinct from $2""",
                account["id"], reason,
            )
        if account["state"] == "needs_attention" and account["attention_reason"] == reason:
            return False
        await conn.execute(
            """update user_exchange_accounts set state='needs_attention', attention_reason=$2,
                      updated_at=clock_timestamp() where id=$1""", account["id"], reason,
        )
        event_type = "account.session_expired" if reason == BINANCE_ALPHA_SESSION_EXPIRED else "account.reverification_failed"
        await self._event(conn, user_id=account["user_id"], event_type=event_type,
                          resource_type="exchange_account", resource_id=account["id"],
                          details={"code": reason[:120]}, notification_pending=account["exchange"] == "binalpha")
        return True

    async def next_alpha_session_notice(self, *, user_id: int | None = None) -> dict | None:
        pool = await get_postgres_pool()
        query = """select notice.id, notice.user_id, notice.event_type, notice.resource_id
            from guard_security_events notice
            where notice.notification_due_at <= now() and notice.user_id is not null
                and ($1::bigint is null or notice.user_id=$1)
                and not exists (select 1 from guard_security_events earlier
                    where earlier.resource_type=notice.resource_type and earlier.resource_id=notice.resource_id
                        and earlier.user_id=notice.user_id and earlier.id < notice.id
                        and earlier.notification_due_at is not null)
            order by notice.id limit 1"""
        if user_id is not None:
            # Read the personal bot's notice and account in one snapshot.
            # The hosted queue never carries local labels.
            query = f"""select n.*, a.label as account_label, {_ACCOUNT_ISSUE_SQL} as issue_code
                from ({query}) n
                left join user_exchange_accounts a on a.id=n.resource_id and a.user_id=n.user_id
                    and a.exchange='binalpha' and a.state not in ('pending', 'disconnected')"""
        row = await pool.fetchrow(query, user_id)
        return dict(row) if row is not None else None

    async def settle_alpha_session_notice(
        self, notice_id: int, *, delivered: bool, user_id: int | None = None,
    ) -> None:
        pool = await get_postgres_pool()
        await pool.execute("""update guard_security_events
            set notification_due_at = case when $1::boolean then null
                else now() + make_interval(secs => $4) end
            where notification_due_at is not null and id=$2
                and ($3::bigint is null or user_id=$3)""", delivered, notice_id, user_id, ACCOUNT_RETRY_SEC)

    async def quarantine_unresolved_accounts(
        self,
        *,
        account_id: str | None = None,
    ) -> int:
        """Block unresolved or unjournaled-fill accounts without venue I/O.

        Startup and account-recheck sweep: unscoped by design (None = every
        account). Grant revocation never comes here — it quarantines through
        its own grant's attempts inside the revoking transaction."""
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            accounts = await conn.fetch(
                f"""
                with due as (
                  select a.id
                  from user_exchange_accounts a
                  where a.state in ('active', 'closing_only')
                    and ($1::varchar is null or a.id = $1)
                    and exists (
                      select 1
                      from guard_execution_attempts x
                      where x.account_id = a.id
                        and ({_UNRESOLVED_ATTEMPT_SQL})
                    )
                  order by a.id
                  for update
                )
                update user_exchange_accounts a
                set state = 'needs_attention', updated_at = now()
                from due
                where a.id = due.id
                returning a.id, a.user_id
                """,
                account_id,
            )
            for account in accounts:
                await self._event(
                    conn,
                    user_id=int(account["user_id"]),
                    event_type="account.execution_recovery_required",
                    resource_type="exchange_account",
                    resource_id=str(account["id"]),
                    details={"code": "execution_recovery_required"},
                )
        return len(accounts)

    async def _quarantine_grant_attempts(self, conn, grant_ids) -> None:
        """Quarantine accounts only through the given grants' own unresolved
        attempts, inside the caller's revocation transaction. Scoping by grant
        — not by account — keeps one deal's revoke from touching a neighbour
        deal's in-flight dispatch on a shared account."""
        if not grant_ids:
            return
        accounts = await conn.fetch(
            f"""
            update user_exchange_accounts a
            set state = 'needs_attention', updated_at = now()
            where a.state in ('active', 'closing_only')
              and exists (
                select 1
                from guard_execution_attempts x
                where x.account_id = a.id
                  and x.grant_id = any($1::varchar[])
                  and ({_UNRESOLVED_ATTEMPT_SQL})
              )
            returning a.id, a.user_id
            """,
            list(grant_ids),
        )
        for account in accounts:
            await self._event(
                conn,
                user_id=int(account["user_id"]),
                event_type="account.execution_recovery_required",
                resource_type="exchange_account",
                resource_id=str(account["id"]),
                details={"code": "execution_recovery_required"},
            )

    async def recoverable_account(self, *, user_id: int, account_id: str) -> dict:
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            _ACCOUNT_SELECT_SQL + """
            where a.id = $1 and a.user_id = $2
              and a.state in ('active', 'closing_only', 'needs_attention')
            """,
            account_id,
            int(user_id),
        )
        if row is None:
            raise LookupError("exchange account not found")
        return _safe_account(row)

    async def list_unresolved_attempts(
        self,
        *,
        account_id: str | None = None,
    ) -> list[dict]:
        pool = await get_postgres_pool()
        if account_id is None:
            rows = await pool.fetch(
                """
                select * from guard_execution_attempts
                where state in ('dispatching', 'unknown')
                order by created_at, id
                """
            )
        else:
            rows = await pool.fetch(
                """
                select * from guard_execution_attempts
                where account_id = $1 and state in ('dispatching', 'unknown')
                order by created_at, id
                """,
                account_id,
            )
        return [_row_payload(row) for row in rows]

    async def list_unapplied_terminal_fills(
        self,
        *,
        account_id: str | None = None,
    ) -> list[dict]:
        pool = await get_postgres_pool()
        if account_id is None:
            rows = await pool.fetch(
                """
                select * from guard_execution_attempts
                where state = 'terminal'
                  and journal_applied_at is null
                  and coalesce(
                    (response ->> 'filledQty')::double precision,
                    0
                  ) > 0
                order by created_at, id
                """
            )
        else:
            rows = await pool.fetch(
                """
                select * from guard_execution_attempts
                where account_id = $1
                  and state = 'terminal'
                  and journal_applied_at is null
                  and coalesce(
                    (response ->> 'filledQty')::double precision,
                    0
                  ) > 0
                order by created_at, id
                """,
                account_id,
            )
        return [_row_payload(row) for row in rows]

    async def acknowledge_recovered_attempts(
        self,
        *,
        user_id: int,
        account_id: str,
        expected_updated_at: str,
    ) -> dict:
        """Record the user's explicit confirmation after manual venue review."""
        changed_accounts: set[str] = set()
        async with _grant_lifecycle(user_id, changes=self._account_changes(changed_accounts)) as conn:
            # A manual acknowledgement supplies no actual quantities. Lock
            # grants before the account, like terminal accounting, and require
            # a venue snapshot before any of their capacity can be reused.
            await conn.fetch(
                "select id from live_execution_grants where position_ledger is not null and (buy_account_id=$1 or sell_account_id=$1) order by id for update",
                account_id,
            )
            account = await conn.fetchrow(
                """
                select * from user_exchange_accounts
                where id = $1 and user_id = $2 and state = 'needs_attention'
                for update
                """,
                account_id,
                int(user_id),
            )
            if account is None:
                raise LookupError("exchange account requiring attention not found")
            if (account["updated_at"] != datetime.fromisoformat(expected_updated_at)
                    or account["attention_reason"] is not None):
                raise GuardPublicError("service_unavailable")
            dispatching = bool(
                await conn.fetchval(
                    """
                    select exists (
                      select 1 from guard_execution_attempts
                      where account_id = $1
                        and state = 'dispatching'
                    )
                    """,
                    account_id,
                )
            )
            if dispatching:
                raise PermissionError("account must be rechecked before acknowledgement")
            blocked, _, _ = await self._account_retention(conn, account_id)
            if not blocked:
                raise GuardPublicError("input_invalid")
            if await conn.fetchval(
                """select exists (
                     select 1 from guard_execution_attempts a
                     join live_execution_grants g on g.deal_id=a.deal_id
                     where a.account_id=$1 and a.state='unknown'
                       and g.committed_at is not null and g.status <> 'closed'
                       and g.sell_leg->>'market'<>'perp')""",
                account_id,
            ):
                raise PermissionError("unknown orders of a SELL spot deal must be reconciled before acknowledgement")
            await conn.execute(
                """update live_execution_grants g
                   set open_sealed_at=coalesce(open_sealed_at,now()),
                       position_ledger=jsonb_set(position_ledger,'{uncertain}','true')
                   where position_ledger is not null and exists (
                     select 1 from guard_execution_attempts a
                     where a.deal_id=g.deal_id and a.account_id=$1 and a.state='unknown')""",
                account_id,
            )
            resolved = await conn.fetch(
                """
                update guard_execution_attempts
                set state = 'acknowledged',
                    acknowledged_at = now(),
                    acknowledged_by = $2,
                    updated_at = now()
                where account_id = $1
                  and (
                    state = 'unknown'
                    or (
                      state = 'terminal'
                      and journal_applied_at is null
                      and coalesce(
                        (response ->> 'filledQty')::double precision,
                        0
                      ) > 0
                    )
                  )
                returning account_id, request
                """,
                account_id,
                int(user_id),
            )
            # A manual acknowledgement supplies no quantity: the venue snapshot
            # it requires decides the position.
            await _note_position_journal(conn, ((row["account_id"], row["request"]) for row in resolved))
            count = len(resolved)
            if bool(account["disconnect_requested"]):
                if await self._finalize_requested_disconnect(conn, account_id):
                    changed_accounts.add(account_id)
            else:
                await conn.execute(
                    """
                    update user_exchange_accounts
                    set state = 'active', updated_at = now()
                    where id = $1
                    """,
                    account_id,
                )
            await self._event(
                conn,
                user_id=user_id,
                event_type="account.execution_recovery_acknowledged",
                resource_type="exchange_account",
                resource_id=account_id,
                details={"attempts": count},
            )
            account = await conn.fetchrow(
                "select * from user_exchange_accounts where id = $1",
                account_id,
            )
            payload = await self._account_payload(conn, str(account["id"]))
        return payload

    @staticmethod
    async def _account_retention(conn, account_id: str, *, include_uncommitted: bool = False,
                                 covered_markets: list[str] | None = None) -> tuple[bool, bool, bool]:
        """Coverage is a market type for unrestricted keys or exact TYPE:SYMBOL entries."""
        def uncovered(leg: str) -> str:
            market = f"({leg}->>'market')"
            symbol = f"upper({market} || ':' || ({leg}->>'rawSymbol'))"
            return f"not coalesce({market} = any($3::text[]) or {symbol} = any($3::text[]), false)"

        row = await conn.fetchrow(
            f"""
            select
              exists (
                select 1 from guard_execution_attempts x
                where x.account_id = $1 and ({_UNRESOLVED_ATTEMPT_SQL})
                  and {uncovered("(x.request->'leg')")}
              ) as recovery_blocked,
              (exists (
                select 1 from ({_COMMITTED_POSITION_LEGS_SQL}) p
                where p.account_id = $1 and {_RECOVERABLE_POSITION_SQL.format(leg='p')}
                  and {uncovered("p.leg")}
              ) or exists (
                select 1 from guard_position_journal j
                where j.account_id = $1
                  and not coalesce(split_part(j.position_key, ':', 1) = any($3::text[])
                                   or upper(j.position_key) = any($3::text[]), false)
                  and (
                    j.confirmed is null or j.confirmed + j.unpublished <> 0
                    or j.unpublished_gross > 0
                  )
              )) as residual,
              exists (
                select 1
                from live_execution_grants
                where (status = 'active' or ($2::boolean and status in ('pending', 'claimed')))
                  and ((buy_account_id = $1 and {uncovered("buy_leg")})
                    or (sell_account_id = $1 and {uncovered("sell_leg")}))
              ) as active_grant
            """,
            account_id,
            include_uncommitted,
            covered_markets,
        )
        return (
            bool(row["recovery_blocked"]),
            bool(row["residual"]),
            bool(row["active_grant"]),
        )

    @staticmethod
    async def _purge_credentials(conn, account_id: str) -> None:
        await conn.execute(
            """
            update exchange_credential_versions
            set status = 'deleted', encrypted_payload = null, key_id = null,
                retired_at = now()
            where account_id = $1 and status <> 'deleted'
            """,
            account_id,
        )

    async def _finalize_requested_disconnect(self, conn, account_id: str) -> bool:
        """Retain the ability to reconcile admitted orders on either leg."""
        user_id = await conn.fetchval(
            """select user_id from user_exchange_accounts
               where id=$1 and disconnect_requested for update""", account_id,
        )
        if user_id is None:
            return False
        pending = await conn.fetchval(
            f"""select exists(
                select 1 from live_execution_grants g
                join guard_execution_attempts x on x.deal_id=g.deal_id
                where g.user_id=$2 and $1 in (g.buy_account_id,g.sell_account_id)
                  and {_PENDING_EXECUTION_SQL}
            )""", account_id, user_id,
        )
        if pending:
            return False
        await conn.execute(
            """update user_exchange_accounts
               set state='disconnected', disconnect_requested=false, disconnected_at=now(),
                   updated_at=clock_timestamp()
               where id=$1""", account_id,
        )
        await self._purge_credentials(conn, account_id)
        # A replacement key can help reconciliation only until removal is final.
        await conn.execute("""update guard_security_events set notification_due_at=null
            where user_id=$1 and resource_type='exchange_account' and resource_id=$2
                and notification_due_at is not null""", user_id, account_id)
        await self._event(conn, user_id=user_id, event_type="account.deleted",
                          resource_type="exchange_account", resource_id=account_id)
        return True

    async def disconnect_account(self, *, user_id: int, account_id: str) -> dict:
        """Stop both legs of affected deals and retire this key in one local transaction."""
        changed_accounts: set[str] = set()
        async with _grant_lifecycle(user_id, changes=self._account_changes(changed_accounts)) as conn:
            # All affected versions must be locked before the account. Admission
            # and settlement take the grant lock before touching the account.
            grants = await conn.fetch(
                """select g.deal_id from live_execution_grants g
                   where g.user_id=$2 and g.deal_id in (
                       select deal_id from live_execution_grants
                       where user_id=$2 and $1 in (buy_account_id,sell_account_id)
                         and status in ('pending','claimed','active','superseded')
                   ) order by g.id for update""", account_id, int(user_id),
            )
            account = await conn.fetchrow(
                """select state, disconnect_requested from user_exchange_accounts
                   where id=$1 and user_id=$2 and state <> 'pending' for update""",
                account_id, int(user_id),
            )
            if account is None:
                raise LookupError("exchange account not found")
            if account["state"] == "disconnected":
                return await self._account_payload(conn, account_id)
            await self._stop_management_grants(conn, user_id, {str(grant["deal_id"]) for grant in grants})
            if not account["disconnect_requested"] or account["state"] != "needs_attention":
                await conn.execute(
                    """update user_exchange_accounts
                       set state='needs_attention', disconnect_requested=true, updated_at=clock_timestamp()
                       where id=$1""", account_id,
                )
            if await self._finalize_requested_disconnect(conn, account_id):
                changed_accounts.add(account_id)
            return await self._account_payload(conn, account_id)

    async def rename_account(
        self,
        *,
        user_id: int,
        account_id: str,
        label: str,
        expected_label: str | None = None,
    ) -> dict:
        """Rename presentation data without changing the access or review version.

        The audit event records when the name changed. Account updated_at
        versions trading facts, so a rename cannot invalidate a venue reply
        or an otherwise current manual review.
        """
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            try:
                account = await conn.fetchrow(
                    """
                    update user_exchange_accounts
                    set label = $3
                    where id = $1 and user_id = $2 and state <> 'disconnected'
                      and ($4::text is null or label = $4)
                    returning *
                    """,
                    account_id,
                    int(user_id),
                    label,
                    expected_label,
                )
            except Exception as exc:
                if _is_label_conflict(exc):
                    raise AccountLabelTakenError(label) from exc
                raise
            if account is None:
                if expected_label is not None:
                    raise GuardPublicError("conflict")
                raise LookupError("exchange account not found")
            await self._event(
                conn,
                user_id=user_id,
                event_type="account.renamed",
                resource_type="exchange_account",
                resource_id=account_id,
            )
            payload = await self._account_payload(conn, str(account["id"]))
        return payload

    async def expire_uncommitted_grants(self) -> int:
        """Retire timed-out claims without changing any executable grant.

        The grant row lock is the same boundary used by commit. Locked claims
        are left for the next sweep; a commit whose response was lost is already
        active and can never be expired here. Position snapshots, ledgers and
        execution attempts survive unchanged for explicit recovery.
        """
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            rows = await conn.fetch(
                """
                with due as (
                  select id
                  from live_execution_grants
                  where status in ('pending', 'claimed')
                    and committed_at is null
                    and start_before <= statement_timestamp()
                  order by start_before, id
                  for update skip locked
                )
                update live_execution_grants g
                set status = 'expired', ended_at = statement_timestamp()
                from due
                where g.id = due.id
                returning g.id, g.deal_id, g.user_id
                """,
            )
            for row in rows:
                await self._event(
                    conn,
                    user_id=int(row["user_id"]),
                    event_type="grant.expired",
                    resource_type="live_execution_grant",
                    resource_id=str(row["id"]),
                    details={"dealId": str(row["deal_id"])},
                )
            orders = await conn.fetch("""with owners as materialized (
                  select g.id from live_execution_grants g
                  where g.status in ('active','expired')
                    and exists(select 1 from live_order_authorizations o where o.root_grant_id=g.id
                      and o.status in ('pending','claimed')
                      and (g.status='expired' or o.start_before<=statement_timestamp()))
                  order by g.id for update of g skip locked
                ), due as (
                  select o.id from live_order_authorizations o join owners g on g.id=o.root_grant_id
                  where o.status in ('pending','claimed')
                    and (o.start_before<=statement_timestamp() or exists(
                      select 1 from live_execution_grants expired where expired.id=g.id and expired.status='expired'))
                  order by o.id for update of o skip locked
                ) update live_order_authorizations o set status='expired',updated_at=statement_timestamp()
                from due where o.id=due.id returning o.id,o.root_grant_id,o.deal_id,o.user_id""")
            for order in orders:
                await self._event(conn, user_id=int(order["user_id"]), event_type="order.authorization_expired",
                    resource_type="live_order_authorization", resource_id=str(order["id"]),
                    details={"dealId": str(order["deal_id"])})
        expired_roots = {str(row["id"]) for row in rows}
        return len(rows) + sum(str(order["root_grant_id"]) not in expired_roots for order in orders)

    @staticmethod
    async def _stop_marker(conn, user_id: int) -> int:
        """The id of the user's newest stop, from a plan made for this user.

        Anyone signed in may stop, and every stop leaves an event. After a few
        runs a pooled statement gets a generic plan, which knows no user: on
        skewed events it walks the primary key past every other user's stop.
        """
        await conn.execute("set local plan_cache_mode = force_custom_plan")
        return await conn.fetchval(_USER_GRANT_STOP_SQL, str(int(user_id)))

    async def grant_stop_marker(self, *, user_id: int) -> int:
        """Capture stop ordering before a confirmation starts venue checks."""
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            return await self._stop_marker(conn, user_id)

    async def replay_grant(self, *, user_id: int, operation_id: str, **instruction) -> dict | None:
        """Resolve an existing confirmation without contacting either exchange."""
        async with _grant_lifecycle(user_id) as conn:
            return await self._find_grant_replay(conn, user_id=user_id, operation_id=operation_id, **instruction)

    @staticmethod
    async def _find_grant_replay(
        conn, *, user_id: int, operation_id: str, deal_id: str | None,
        buy_account_id: str, sell_account_id: str, buy_leg: Mapping, sell_leg: Mapping,
        anchor: Mapping, open_params: Mapping | None, open_target: Mapping | None,
        entry_prices: Mapping | None = None, order_id: str | None = None,
    ) -> dict | None:
        order = await conn.fetchrow(f"""select a.*, {_CURRENT_OPEN_ORDER_SQL} as is_current,
            g.version,g.buy_account_id,g.sell_account_id,
            g.buy_leg,g.sell_leg,g.anchor,original.id is not null as started_position
            from live_order_authorizations a join live_execution_grants g on g.id=a.root_grant_id
            left join live_execution_grants original on original.id=a.id
              and original.deal_id=a.deal_id and original.version=1
            where a.id=$1""", operation_id)
        row = order if order is not None else await conn.fetchrow(
            "select * from live_execution_grants where id=$1", operation_id)
        if row is None:
            return None
        common_matches = (
            row["buy_account_id"] == buy_account_id and row["sell_account_id"] == sell_account_id
            and _decode_json(row["buy_leg"]) == buy_leg and _decode_json(row["sell_leg"]) == sell_leg
            and _decode_json(row["anchor"]) == anchor
        )
        if order is not None:
            original_deal = None if order["started_position"] else order["deal_id"]
            renewed_order = None if order["id"] == order["order_id"] else order["order_id"]
            saved = _decode_json(order["open_params"])
            # Original confirmations always cover the full setup. On renewal
            # the stored scope distinguishes approval from inherited settings.
            if renewed_order is None and open_params is not None:
                saved = parse_opening_permission(saved)
                open_params = parse_opening_permission(open_params)
            matches = (not order["is_policy_edit"] and original_deal == deal_id
                       and renewed_order == order_id and entry_prices is None
                       and saved == open_params
                       and _decode_json(order["open_target"]) == open_target)
        else:
            # A position-only grant can later acquire opening terms. Its
            # original creation is still identified by the absent open target.
            original_deal = None if row["version"] == 1 else row["deal_id"]
            matches = (original_deal == deal_id and order_id is None and open_params is None
                       and open_target is None and row["open_target"] is None
                       and _decode_json(row["entry_prices"]) == entry_prices)
        _check_confirmation_replay(row, user_id=user_id, matches=common_matches and matches)
        if order is None:
            return _grant_payload(row)
        _require_current_proposal(order)
        return _order_authorization_payload(order)

    async def _create_order_authorization(self, conn, *, root, operation_id: str,
                                           open_params: Mapping, open_target: Mapping,
                                           ttl_sec: float,
                                           order_id: str | None = None) -> dict:
        allowance_base = {"buyQty": 0.0, "sellQty": 0.0}
        previous_id = None
        if order_id is not None:
            previous = await conn.fetchrow("""select
                greatest(0,open_filled_buy_qty-open_rollback_buy_qty) as open_filled_buy_qty,
                greatest(0,open_filled_sell_qty-open_rollback_sell_qty) as open_filled_sell_qty,
                open_params#>>'{size,unit}' as size_unit,
                (select id from live_order_authorizations
                 where root_grant_id=$4 and order_id=$1 and status='active') as active_id
                from live_order_authorizations where id=$1 and order_id=$1 and deal_id=$2 and user_id=$3""",
                order_id, root["deal_id"], root["user_id"], root["id"])
            if previous is None:
                raise PermissionError("renewed order does not belong to this position")
            previous_id = previous["active_id"]
            if previous_id is None:
                raise GuardPublicError("conflict")
            if previous["size_unit"] != open_params["size"]["unit"]:
                raise PermissionError("renewal must keep the original size unit")
            if await self.has_unresolved_attempts(deal_id=str(root["deal_id"]), conn=conn):
                raise PermissionError("reconcile pending attempts before renewing an order")
            for role in ("buy", "sell"):
                allowance_base[f"{role}Qty"] = float(previous[f"open_filled_{role}_qty"])
        stable_order_id = order_id if order_id is not None else operation_id
        if await conn.fetchval(f"""select exists(select 1 from live_order_authorizations a
            where a.deal_id=$1 and a.order_id<>$2 and {_CURRENT_OPEN_ORDER_SQL}
              and (a.open_params->>'budget'='position' or $3::boolean))""",
            root["deal_id"], stable_order_id, open_params["budget"] == "position"):
            raise GuardPublicError("conflict")
        row = await conn.fetchrow(
            """insert into live_order_authorizations
               (id,root_grant_id,deal_id,user_id,open_params,open_target,status,start_before,order_id,allowance_base,
                previous_authorization_id)
               values($1,$2,$3,$4,$5::jsonb,$6::jsonb,'pending',now()+($7*interval '1 second'),$8,$9::jsonb,$10)
               returning *""", operation_id, root["id"], root["deal_id"], root["user_id"],
            _json(open_params), _json(open_target), float(ttl_sec), stable_order_id, _json(allowance_base), previous_id)
        await self._event(conn, user_id=int(root["user_id"]), event_type="order.authorization_created",
                          resource_type="live_order_authorization", resource_id=operation_id,
                          details={"dealId": str(root["deal_id"])})
        return _order_authorization_payload({**dict(row), "version": int(root["version"])})

    async def revise_open_policy(self, scope: ExecutionScope, *, operation_id: str,
                                 limits: Mapping[str, object], ttl_sec: float) -> dict:
        """Stage a new authorization with the same cumulative opening allowance."""
        async with _grant_lifecycle(scope.user_id) as conn:
            await conn.execute("select pg_advisory_xact_lock(hashtextextended($1, 0))", operation_id)
            prior = await conn.fetchrow("""select o.*,g.version from live_order_authorizations o
                join live_execution_grants g on g.id=o.root_grant_id where o.id=$1""", operation_id)
            if prior is not None:
                terms = _decode_json(prior["open_params"])
                _check_confirmation_replay(prior, user_id=scope.user_id, matches=(
                    prior["is_policy_edit"] and prior["root_grant_id"] == scope.grant_id and prior["deal_id"] == scope.deal_id
                    and prior["order_id"] == scope.order_id
                    and prior["previous_authorization_id"] == scope.authorization_id
                    and all(terms[key] == value for key, value in limits.items())
                ))
                if prior["status"] == "active":
                    return _order_authorization_payload(prior)
                if prior["status"] != "claimed":
                    raise GuardPublicError("conflict")
            elif await conn.fetchval("select exists(select 1 from live_execution_grants where id=$1)", operation_id):
                raise GuardPublicError("conflict")
            root = await conn.fetchrow("""select version from live_execution_grants
                where id=$1 and deal_id=$2 and user_id=$3 and status='active' and open_sealed_at is null
                for update""", scope.grant_id, scope.deal_id, scope.user_id)
            if root is None:
                raise GuardPublicError("conflict")
            current = await conn.fetchrow("""select open_params from live_order_authorizations
                where root_grant_id=$1 and id=$2 and order_id=$3 and status='active'""",
                scope.grant_id, scope.authorization_id, scope.order_id)
            if current is None:
                raise GuardPublicError("conflict")
            if await self.has_unresolved_attempts(deal_id=scope.deal_id, conn=conn):
                raise GuardPublicError("position_refresh_busy")
            if prior is not None:
                return _order_authorization_payload(prior)
            params = _decode_json(current["open_params"])
            params.update(limits)
            row = await conn.fetchrow("""insert into live_order_authorizations
                (id,order_id,root_grant_id,deal_id,user_id,open_params,open_target,allowance_base,
                 status,start_before,claimed_at,previous_authorization_id,is_policy_edit)
                select $1,order_id,root_grant_id,deal_id,user_id,$2::jsonb,open_target,allowance_base,
                       'claimed',now()+($3*interval '1 second'),now(),id,true
                from live_order_authorizations where id=$4 returning *""",
                operation_id, _json(params), float(ttl_sec), scope.authorization_id)
            await self._event(conn, user_id=scope.user_id, event_type="order.authorization_claimed",
                resource_type="live_order_authorization", resource_id=operation_id,
                details={"dealId": scope.deal_id, "orderId": scope.order_id})
            return _order_authorization_payload({**dict(row), "version": int(root["version"])})

    async def create_grant(
        self,
        *,
        user_id: int,
        stop_marker: int,
        operation_id: str,
        deal_id: str | None,
        buy_account_id: str,
        sell_account_id: str,
        buy_leg: Mapping[str, object],
        sell_leg: Mapping[str, object],
        anchor: Mapping[str, object],
        open_params: Mapping[str, object] | None,
        open_target: Mapping[str, object] | None,
        ttl_sec: float,
        entry_prices: Mapping[str, float] | None = None,
        order_id: str | None = None,
    ) -> dict:
        if order_id is not None and (deal_id is None or open_params is None):
            raise ValueError("renewing an order requires its existing position and opening instruction")
        grant_id = operation_id
        # The venue checks have already finished outside the transaction.
        async with _grant_lifecycle(user_id) as conn:
            # Lock an absent grant too: concurrent retries must create only one row.
            await conn.execute("select pg_advisory_xact_lock(hashtextextended($1, 0))", grant_id)
            replay = await self._find_grant_replay(
                conn, user_id=user_id, operation_id=operation_id, deal_id=deal_id,
                buy_account_id=buy_account_id, sell_account_id=sell_account_id,
                buy_leg=buy_leg, sell_leg=sell_leg, anchor=anchor,
                open_params=open_params, open_target=open_target, entry_prices=entry_prices, order_id=order_id,
            )
            if replay is not None:
                return replay
            if await self._stop_marker(conn, user_id) != stop_marker:
                raise GuardPublicError("grant_expired")
            if deal_id is None:
                requested_deal_id = _id()
                version = 1
            else:
                requested_deal_id = str(deal_id)
                previous = await conn.fetchrow(
                    """
                    select *
                    from live_execution_grants
                    where deal_id = $1 and ($2::boolean is false or status='active')
                    order by version desc
                    limit 1
                    for update
                    """,
                    requested_deal_id, open_params is not None,
                )
                if previous is None:
                    raise LookupError("deal authorization not found")
                if int(previous["user_id"]) != int(user_id):
                    raise PermissionError("deal authorization belongs to another user")
                if (
                    str(previous["buy_account_id"]) != buy_account_id
                    or str(previous["sell_account_id"]) != sell_account_id
                    or _decode_json(previous["buy_leg"]) != dict(buy_leg)
                    or _decode_json(previous["sell_leg"]) != dict(sell_leg)
                    or _decode_json(previous["anchor"]) != dict(anchor)
                ):
                    raise ValueError(
                        "top-up must keep the deal's exchange accounts, legs and anchor"
                    )
                if open_params is not None:
                    if previous["open_sealed_at"] is not None:
                        raise PermissionError("the position has stopped accepting opening orders")
                version = int(previous["version"]) + 1

            if deal_id is None and open_params is None:
                # A new sync may replace an import the engine never claimed.
                # Claim takes the same user's turn: either it wins and this
                # leaves it alone, or its old ID becomes permanently unusable.
                # Lock grants before accounts; later refusals roll this back.
                replaced = await conn.fetch(
                    """
                    update live_execution_grants g
                    set status = 'revoked', ended_at = now()
                    where g.user_id = $1 and g.status = 'pending' and g.version = 1
                      and g.buy_account_id = $2 and g.sell_account_id = $3
                      and g.buy_leg = $4::jsonb and g.sell_leg = $5::jsonb
                      and g.open_params is null and g.open_target is null
                      and g.claimed_at is null and g.committed_at is null
                      and g.position_snapshot is null and g.position_ledger is null
                      and not exists (
                        select 1 from guard_execution_attempts a where a.deal_id = g.deal_id
                      )
                    returning g.id, g.deal_id
                    """,
                    int(user_id), buy_account_id, sell_account_id, _json(buy_leg), _json(sell_leg),
                )
                for retired in replaced:
                    await self._event(
                        conn, user_id=user_id, event_type="grant.revoked",
                        resource_type="live_execution_grant", resource_id=str(retired["id"]),
                        details={"dealId": str(retired["deal_id"]), "replacedBy": grant_id},
                    )

            accounts = await _lock_accounts(conn, buy_account_id, sell_account_id)
            if set(accounts) != {buy_account_id, sell_account_id}:
                raise LookupError("exchange account not found")
            for account_id, leg in (
                (buy_account_id, buy_leg),
                (sell_account_id, sell_leg),
            ):
                account = accounts[account_id]
                if int(account["user_id"]) != int(user_id):
                    raise PermissionError("exchange account belongs to another user")
                if str(account["state"]) != "active":
                    raise ValueError("exchange account is not active")
                if str(account["exchange"]) != str(leg.get("exchange") or "").lower():
                    raise ValueError("exchange account does not match the deal leg")
                if open_params is None and deal_id is not None:
                    # The existing deal already fixes both legs. Reading its
                    # position and reducing it don't require entry permission.
                    continue
                verification = _decode_json(account["verification"]) or {}
                if open_params is not None and not self.accepts_credentials(
                    account["exchange"], verification.get("withdrawalDisabled"), verification.get("credentialType"),
                ):
                    raise GuardPublicError("withdrawal_permission_unverified",
                                           exchange=account["exchange"], account_id=account_id)
                if (code := market_refusal(verification, str(leg.get("market") or ""))) is not None:
                    raise GuardPublicError(code, exchange=account["exchange"], account_id=account_id)
            # One live deal owns an account position: the venue reports one
            # net position, so a second deal could not tell whose it is.
            positions = [
                (buy_account_id, _leg_position_key(buy_leg)),
                (sell_account_id, _leg_position_key(sell_leg)),
            ]
            if positions[0] == positions[1] or await conn.fetchval(
                f"""
                select exists (
                  select 1 from live_execution_grants
                  where status in ('pending', 'claimed', 'active')
                    and deal_id <> $1
                    and ((buy_account_id, {_POSITION_KEY_SQL.format(leg="buy_leg")}) in (($2, $3), ($4, $5))
                      or (sell_account_id, {_POSITION_KEY_SQL.format(leg="sell_leg")}) in (($2, $3), ($4, $5)))
                ) or exists (
                  select 1 from ({_COMMITTED_POSITION_LEGS_SQL}) p
                  where p.deal_id <> $1 and {_RECOVERABLE_POSITION_SQL.format(leg='p')}
                    and (p.account_id, {_POSITION_KEY_SQL.format(leg="p.leg")}) in (($2,$3),($4,$5))
                ) or exists (
                  select 1 from guard_execution_attempts a
                  where a.deal_id <> $1 and a.state in ('dispatching','unknown')
                    and (a.account_id, {_POSITION_KEY_SQL.format(leg="(a.request->'leg')")}) in (($2,$3),($4,$5))
                )
                """,
                requested_deal_id, *positions[0], *positions[1],
            ):
                raise GuardPublicError("position_in_use")
            if deal_id is not None and open_params is not None:
                # A new independently confirmed OPEN does not replace the
                # position's grant or another order's allowance.
                return await self._create_order_authorization(
                    conn, root=previous, operation_id=operation_id, open_params=open_params,
                    open_target=open_target, ttl_sec=ttl_sec, order_id=order_id)
            if deal_id is not None and open_params is None:
                # Recover a paused position with a close-only permission. This
                # also replaces an opening grant whose activation never finished.
                # Explicit revocation cannot be undone by position refresh.
                now = datetime.now(UTC)
                if (previous["status"] not in ("pending", "claimed", "expired")
                        or previous["committed_at"] is not None):
                    raise PermissionError("only an uncommitted position authorization can be renewed")
                if (previous["open_params"] is None and previous["status"] in ("pending", "claimed")
                        and previous["start_before"] > now):
                    # A previous renewal may have succeeded without reaching its caller.
                    return _grant_payload(previous)
            if deal_id is not None:
                await conn.execute(
                    """
                    update live_execution_grants
                    set status = 'expired', ended_at = now()
                    where deal_id = $1 and status = 'claimed'
                      and (start_before <= now() or $2)
                    """,
                    requested_deal_id,
                    open_params is None,
                )
                await conn.execute(
                    """
                    update live_execution_grants
                    set status = 'expired', ended_at = now()
                    where deal_id = $1 and status = 'pending'
                    """,
                    requested_deal_id,
                )
            row = await conn.fetchrow(
                """
                insert into live_execution_grants (
                  id, deal_id, version, user_id,
                  buy_account_id, sell_account_id,
                  buy_leg, sell_leg, anchor, open_params, open_target,
                  status, start_before, entry_prices
                )
                values (
                  $1, $2, $3, $4, $5, $6,
                  $7::jsonb, $8::jsonb, $9::jsonb, $10::jsonb,
                  $11::jsonb, 'pending', now() + ($12 * interval '1 second'),
                  $13::jsonb
                )
                returning *
                """,
                grant_id,
                requested_deal_id,
                version,
                int(user_id),
                buy_account_id,
                sell_account_id,
                _json(buy_leg),
                _json(sell_leg),
                _json(anchor),
                _json(open_params) if open_params is not None else None,
                _json(open_target) if open_target is not None else None,
                float(ttl_sec),
                _json(entry_prices) if entry_prices is not None else None,
            )
            await self._event(
                conn,
                user_id=user_id,
                event_type="grant.created",
                resource_type="live_execution_grant",
                resource_id=grant_id,
                details={"dealId": requested_deal_id, "version": version},
            )
            if open_params is not None:
                return await self._create_order_authorization(
                    conn, root=row, operation_id=operation_id, open_params=open_params,
                    open_target=open_target, ttl_sec=ttl_sec)
            if not command_is_current():
                raise GuardPublicError("executor_confirmation_unavailable")
        return _grant_payload(row)

    @staticmethod
    async def _lock_order_authorization(conn, *, grant_id, deal_id, user_id, order_id, authorization_id):
        """Check the same predecessor before journal publication and at activation.

        Both callers already hold the position grant lock.
        """
        order = await conn.fetchrow(f"select a.*, {_CURRENT_OPEN_ORDER_SQL} as is_current {_ORDER_BY_SCOPE_SQL} for update of a",
            authorization_id, grant_id, deal_id, int(user_id), order_id)
        if order is None:
            raise PermissionError("opening order authorization is missing")
        _require_current_proposal(order)
        return order

    async def claim_grant(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
        buy_account_id: str,
        sell_account_id: str,
        buy_leg: Mapping[str, object],
        sell_leg: Mapping[str, object],
        anchor: Mapping[str, object],
        open_params: Mapping[str, object] | None,
        order_id: str | None = None,
        authorization_id: str | None = None,
        initial_buy: PositionSnapshot | None = None,
    ) -> dict:
        async with _grant_lifecycle(user_id) as conn:
            row = await conn.fetchrow(
                """
                select * from live_execution_grants
                where id = $1
                for update
                """,
                grant_id,
            )
            if row is None:
                raise LookupError("live execution grant not found")
            if order_id is not None:
                if authorization_id is None:
                    raise PermissionError("opening requires a confirmation identity")
                expected_identity = (int(user_id), deal_id, buy_account_id, sell_account_id,
                                     dict(buy_leg), dict(sell_leg), dict(anchor))
                actual_identity = (int(row["user_id"]), str(row["deal_id"]), str(row["buy_account_id"]),
                                   str(row["sell_account_id"]), _decode_json(row["buy_leg"]),
                                   _decode_json(row["sell_leg"]), _decode_json(row["anchor"]))
                if actual_identity != expected_identity or row["status"] not in ("pending", "claimed", "active"):
                    raise PermissionError("order authorization does not match the position")
                if row["open_sealed_at"] is not None:
                    raise PermissionError("position opening authorization is sealed")
                order = await self._lock_order_authorization(conn, grant_id=grant_id, deal_id=deal_id,
                    user_id=user_id, order_id=order_id, authorization_id=authorization_id)
                if _decode_json(order["open_params"]) != dict(open_params or {}):
                    raise PermissionError("order authorization does not match the instruction")
                if order["status"] in ("claimed", "active"):
                    return _row_payload(row)
                if order["status"] != "pending":
                    raise GuardPublicError("grant_expired")
                if row["status"] != "active" and row["start_before"] <= datetime.now(UTC):
                    raise GuardPublicError("grant_expired")
                await _lock_accounts(conn, buy_account_id, sell_account_id, active=True)
                in_force = _decode_json(row["open_params"])
                if in_force is None:
                    await conn.execute("update live_execution_grants set open_params=$2::jsonb where id=$1",
                                       grant_id, _json(open_params))
                if row["status"] == "pending":
                    snapshot = ledger = None
                    if initial_buy is not None:
                        # Revision zero is the starting basis for fill replay.
                        # Venue refreshes use positive revisions and replace it.
                        snapshot = {"revision": 0, "openingSealed": False, "legs": {
                            "buy": position_payload(initial_buy), "sell": position_payload(PositionSnapshot(0.0, None)),
                        }}
                        ledger = _snapshot_ledger(snapshot)
                        await self._initial_position_ledger(
                            conn, {**_row_payload(row), "open_params": open_params, "position_ledger": ledger},
                        )
                    row = await conn.fetchrow(
                        """update live_execution_grants
                           set status='claimed',claimed_at=now(),
                               position_ledger=coalesce($2::jsonb,position_ledger),
                               position_snapshot=coalesce($3::jsonb,position_snapshot)
                           where id=$1 returning *""",
                        grant_id, _json(ledger) if ledger is not None else None,
                        _json(snapshot) if snapshot is not None else None,
                    )
                await conn.execute("""update live_order_authorizations set status='claimed',claimed_at=now(),updated_at=now()
                                      where id=$1""", authorization_id)
                return _row_payload(row)
            expected = {
                "deal_id": deal_id,
                "user_id": int(user_id),
                "buy_account_id": buy_account_id,
                "sell_account_id": sell_account_id,
                "buy_leg": dict(buy_leg),
                "sell_leg": dict(sell_leg),
                "anchor": dict(anchor),
                "open_params": dict(open_params) if open_params is not None else None,
            }
            actual = {
                "deal_id": str(row["deal_id"]),
                "user_id": int(row["user_id"]),
                "buy_account_id": str(row["buy_account_id"]),
                "sell_account_id": str(row["sell_account_id"]),
                "buy_leg": _decode_json(row["buy_leg"]),
                "sell_leg": _decode_json(row["sell_leg"]),
                "anchor": _decode_json(row["anchor"]),
                "open_params": _decode_json(row["open_params"]),
            }
            if actual != expected:
                raise PermissionError("live execution grant does not match the deal")
            if str(row["status"]) in ("claimed", "active"):
                return _row_payload(row)
            if str(row["status"]) != "pending":
                raise ValueError("live execution grant is not pending")
            if row["start_before"] <= datetime.now(UTC):
                await conn.execute(
                    """
                    update live_execution_grants
                    set status = 'expired', ended_at = now()
                    where id = $1
                    """,
                    grant_id,
                )
                raise ValueError("live execution grant expired before the deal started")
            if open_params is None and sell_leg["market"] != "perp":
                # A close-only replacement needs the existing virtual SELL
                # obligation before its first snapshot, not only at commit.
                ledger = await self._initial_position_ledger(conn, _row_payload(row))
                await conn.execute("update live_execution_grants set position_ledger=$2::jsonb where id=$1",
                                   grant_id, _json(ledger))
            await _lock_accounts(conn, buy_account_id, sell_account_id, active=True)
            await conn.execute(
                """
                update live_execution_grants
                set status = 'claimed', claimed_at = now()
                where id = $1
                """,
                grant_id,
            )
            await self._event(
                conn,
                user_id=user_id,
                event_type="grant.claimed",
                resource_type="live_execution_grant",
                resource_id=grant_id,
                details={"dealId": deal_id},
            )
        return _row_payload(row)

    async def position_basis(self, grant: dict) -> dict | None:
        """The ledger a snapshot for this grant books against: None until the
        deal has taken over a position."""
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            baseline = await self._position_baseline(conn, grant)
        return baseline["position_ledger"] if baseline is not None else None

    @staticmethod
    async def _position_baseline(conn, grant: dict) -> dict | None:
        """Use the latest recorded basis, including an uncommitted recovery.

        Never skip an accepted unknown snapshot to revive an older known cost.
        Call before position locks, under the user's grant lifecycle lock.
        """
        if (grant["position_ledger"] is not None or grant["position_snapshot"] is not None
                or grant["committed_at"] is not None):
            return grant
        previous = await conn.fetchrow(
            """select * from live_execution_grants
               where deal_id=$1 and version<$2
                 and (committed_at is not null or position_snapshot is not null or position_ledger is not null)
               order by version desc limit 1 for update""",
            grant["deal_id"], grant["version"],
        )
        if previous is None:
            return None
        previous = _row_payload(previous)
        if any(previous[field] != grant[field] for field in (
            "user_id", "buy_account_id", "sell_account_id", "buy_leg", "sell_leg", "anchor",
        )):
            raise AuthorizationIntegrityError("position basis belongs to different accounts or instruments")
        return previous

    async def _initial_position_ledger(self, conn, grant: dict) -> dict:
        baseline = await self._position_baseline(conn, grant)
        ledger = baseline["position_ledger"] if baseline is not None else None
        params = grant["open_params"] or {}
        continuous = params.get("budget") == "position"
        if await self.has_unresolved_attempts(deal_id=grant["deal_id"], conn=conn):
            raise PermissionError("reconcile pending attempts before replacing authorization")
        if ledger is None:
            if baseline is not None:
                raise AuthorizationIntegrityError("authorization has no position ledger")
            if grant["open_params"] is None and grant["sell_leg"]["market"] != "perp":
                raise PermissionError("SELL inventory recovery requires an existing confirmed deal")
            # Every new deal starts with the same ledger, including a single
            # instruction. Exact entry cost must survive a later mode change.
            ledger = {"uncertain": False, **{role: {"qty": 0.0, "cost": "0"} for role in ("buy", "sell")}}
        require_confirmed_position_ledger(ledger)
        if continuous:
            size = params["size"]
            for role in ("buy", "sell"):
                position = ledger[role]
                used = exact(position["qty"]) if size["unit"] == "token" else decode_cost(position["cost"])
                if used > exact(size[f"{role}Value"]):
                    raise GuardPublicError("continuous_limit_below_position")
        return ledger

    async def commit_grant(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
        order_id: str | None = None,
        authorization_id: str | None = None,
    ) -> dict:
        """Activate a claimed grant after the caller records it durably.

        The previous active version stays executable until this transaction,
        which makes top-up replacement fail-safe across process crashes.
        """
        async with _grant_lifecycle(user_id) as conn:
            row = await conn.fetchrow(
                """
                select * from live_execution_grants
                where id = $1 and deal_id = $2 and user_id = $3
                for update
                """,
                grant_id,
                deal_id,
                int(user_id),
            )
            if row is None:
                raise LookupError("live execution grant not found")
            if order_id is not None:
                if authorization_id is None:
                    raise PermissionError("opening requires a confirmation identity")
                order = await self._lock_order_authorization(conn, grant_id=grant_id, deal_id=deal_id,
                    user_id=user_id, order_id=order_id, authorization_id=authorization_id)
                if row["status"] not in ("claimed", "active") or row["open_sealed_at"] is not None:
                    raise PermissionError("position opening authorization is not active")
                if order["status"] == "active":
                    return _row_payload(row)
                if order["status"] != "claimed":
                    raise GuardPublicError("grant_expired")
                previous_id = order["previous_authorization_id"]
                if previous_id is not None and await self.has_unresolved_attempts(deal_id=deal_id, conn=conn):
                    raise GuardPublicError("position_refresh_busy")
                if row["status"] == "active":
                    # A policy edit keeps the active predecessor's position allowance.
                    if not order["is_policy_edit"]:
                        params = _decode_json(order["open_params"])
                        if params.get("budget") == "position":
                            await self._initial_position_ledger(conn, {**_row_payload(row), "open_params": params})
                    await _lock_accounts(conn, str(row["buy_account_id"]), str(row["sell_account_id"]), active=True)
                    await conn.execute("""update live_order_authorizations set status='sealed',sealed_at=now(),updated_at=now()
                        where id=$1 and status='active'""", previous_id)
                    await conn.execute("""update live_order_authorizations set status='active',committed_at=now(),updated_at=now()
                                          where id=$1""", authorization_id)
                    await self._event(conn, user_id=user_id, event_type="order.authorization_committed",
                        resource_type="live_order_authorization", resource_id=authorization_id,
                        details={"dealId": deal_id, "orderId": order_id})
                    return _row_payload(row)
            if str(row["status"]) == "active":
                return _row_payload(row)
            if str(row["status"]) != "claimed":
                raise ValueError("live execution grant is not claimed")
            if row["start_before"] <= datetime.now(UTC):
                raise GuardPublicError("grant_expired")
            if row["open_params"] is None and row["position_snapshot"] is None:
                raise ValueError("position authorization requires a verified snapshot")
            ledger = await self._initial_position_ledger(conn, _row_payload(row))
            await _lock_accounts(conn, str(row["buy_account_id"]), str(row["sell_account_id"]), active=True)
            await conn.execute(
                """
                update live_execution_grants
                set status = 'superseded', ended_at = now()
                where deal_id = $1 and status = 'active'
                """,
                deal_id,
            )
            row = await conn.fetchrow(
                """
                update live_execution_grants
                set status = 'active', committed_at = now(), position_ledger = $2::jsonb
                where id = $1 and status = 'claimed'
                returning *
                """,
                grant_id,
                _json(ledger) if ledger is not None else None,
            )
            if row is None:
                raise RuntimeError("claimed grant disappeared during commit")
            # A recovery may version the shared position context. Stable order
            # identities and their consumed allowance survive that replacement.
            await conn.execute("""update live_order_authorizations set root_grant_id=$1,updated_at=now()
                                  where deal_id=$2 and user_id=$3""", grant_id, deal_id, int(user_id))
            if order_id is not None:
                await conn.execute("""update live_order_authorizations set status='sealed',sealed_at=now(),updated_at=now()
                    where deal_id=$1 and order_id=$2 and id<>$3 and status='active'""", deal_id, order_id, authorization_id)
                await conn.execute("""update live_order_authorizations set status='active',committed_at=now(),updated_at=now()
                                      where id=$1""", authorization_id)
            await self._event(
                conn,
                user_id=user_id,
                event_type="grant.committed",
                resource_type="live_execution_grant",
                resource_id=grant_id,
                details={"dealId": deal_id},
            )
        return _row_payload(row)

    async def finish_basis(self, *, grant_id: str, deal_id: str, user_id: int) -> dict:
        """Resolve a finalization to the latest committed version, including replay."""
        pool = await get_postgres_pool()
        row = await pool.fetchrow(f"""select latest.*, {_ACCOUNT_DISCONNECT_SQL.format(grant='latest')} as account_disconnected
            from ({_FINALIZATION_BASIS_SQL}) latest""", deal_id, grant_id, int(user_id))
        if row is None:
            raise PermissionError("finalization requires a committed position")
        return _row_payload(row)

    async def finalized_execution_through(self, scope: ExecutionScope) -> int:
        """Fence the receipt history of a position whose ownership was released."""
        pool = await get_postgres_pool()
        boundary = await pool.fetchval(f"""
            select coalesce((select max(id) from guard_execution_attempts where deal_id=$1),0)
            where exists (
                select 1 from ({_FINALIZATION_BASIS_SQL}) latest where latest.status='closed'
            )
            """, scope.deal_id, scope.grant_id, scope.user_id)
        if boundary is None:
            raise GuardPublicError("position_check_required")
        return boundary

    @staticmethod
    async def _stop_management_grants(conn, user_id: int, deal_ids: Iterable[str]) -> bool:
        """Revoke dispatch on both legs without releasing the recorded position yet."""
        ids = list(deal_ids)
        if not ids:
            return False
        ended = await conn.fetchval("""with ended as (
            update live_execution_grants
            set status='revoked',ended_at=coalesce(ended_at,now()),
                open_sealed_at=coalesce(open_sealed_at,now())
            where user_id=$1 and deal_id=any($2::varchar[]) and status not in ('closed','revoked')
            returning id
        ) select exists(select 1 from ended)""", int(user_id), ids)
        await conn.execute("""update live_order_authorizations
            set status='sealed',sealed_at=coalesce(sealed_at,now()),updated_at=now()
            where user_id=$1 and deal_id=any($2::varchar[]) and status in ('pending','claimed','active')""",
            int(user_id), ids)
        return ended

    async def finish_grant(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
        status: str,
        order_id: str | None = None,
        authorization_id: str | None = None,
        proof: Mapping | None = None,
        reason: str | None = None,
    ) -> bool:
        """Retire authority; release ownership after verified finalization.

        Candidate cleanup must never revoke a working position's permission.
        The end of the owner's management (an explicit stop or a deleted leg
        account) releases a nonzero position from the unchanged confirmed
        ledger: `detached`. Only a `flat` proof reads the venue, which reports
        the whole account position, so only it requires no other owner and is
        written to the position journal. A closed authorization means ownership
        was released, not that the venue is flat. Historical quantity and cost
        remain recorded.
        """
        if status not in ("closed", "revoked"):
            raise ValueError("invalid terminal grant status")
        if reason not in (None, 'management_stopped') or reason is not None and status != 'closed':
            raise ValueError("invalid finalization reason")
        if proof is not None and (status != "closed" or proof.get('reason') not in ('dust', 'flat', 'detached')):
            raise ValueError("position proof requires finalization")
        changed_accounts: set[str] = set()
        async with _grant_lifecycle(user_id, changes=self._account_changes(changed_accounts)) as conn:
            if status == "closed":
                # Dispatch holds a shared lock on its grant. Lock ALL versions
                # before checking attempts so an old local-close scope cannot
                # race ownership release. The user's turn excludes renewal.
                grants = await conn.fetch(f"""select g.*, {_ACCOUNT_DISCONNECT_SQL.format(grant='g')} as account_disconnected
                    from live_execution_grants g
                    where deal_id=$1 and user_id=$2 order by id for update""", deal_id, int(user_id))
                grant = next((row for row in grants if str(row["id"]) == grant_id), None)
                if grant is None:
                    raise PermissionError("execution grant does not belong to the deal")
                latest = max((row for row in grants if row['committed_at'] is not None),
                             key=lambda row: row['version'], default=None)
                released = latest is not None and latest['status'] == 'closed'
                if released and all(row['status'] == 'closed' if row['committed_at'] is not None
                                    else row['status'] not in ('pending','claimed','active') for row in grants):
                    return True  # A lost receipt must never inspect a new owner's balance.
                if reason == 'management_stopped' and proof is None and latest is not None:
                    # Stop send rights even when an unknown result prevents
                    # ownership release. Archived recovery retains the same
                    # scope and can later adopt a manually reviewed snapshot.
                    if await self._stop_management_grants(conn, user_id, (deal_id,)):
                        await self._event(conn, user_id=user_id, event_type='grant.management_stopped',
                            resource_type='live_execution_grant', resource_id=grant_id,
                            details={'dealId': deal_id})
                    if latest['account_disconnected']:
                        for account_id in sorted({str(latest['buy_account_id']), str(latest['sell_account_id'])}):
                            if await self._finalize_requested_disconnect(conn, account_id):
                                changed_accounts.add(account_id)
                    return False
                snapshot = _decode_json(latest['position_snapshot']) if latest is not None else None
                if (snapshot or {}).get('journalPending') is True:
                    raise GuardPublicError('position_refresh_busy')
                if await conn.fetchval(f"""select exists (
                    select 1 from guard_execution_attempts x where x.deal_id=$1
                    and {_PENDING_EXECUTION_SQL})""", deal_id):
                    raise GuardPublicError("position_check_required" if grant["status"] == "active"
                                           else "position_refresh_busy")
                ledger = _decode_json(latest['position_ledger']) if latest is not None else None
                flat = latest is None or (ledger is not None and ledger['uncertain'] is False
                    and all(exact(ledger[role]['qty']) == 0 for role in ('buy', 'sell')))
                if proof is not None and not released:
                    if proof['reason'] == 'flat':
                        await self.reconciliation_position(user_id=user_id, deal_id=deal_id, connection=conn)
                        if any(exact(proof['positions'][role]['signedQty']) != 0 for role in ('buy', 'sell')):
                            raise GuardPublicError("position_check_required")
                    expected = proof['grant']
                    if latest is None or any(latest[key] != expected[key] for key in ('id','version','status')) or any(
                            _decode_json(latest[key]) != expected[key] for key in ('position_ledger','position_snapshot')):
                        raise GuardPublicError("position_refresh_busy")
                    if proof['reason'] == 'detached' and reason != 'management_stopped' and not latest['account_disconnected']:
                        raise ValueError("detachment requires a management stop or a disconnected account")
                    require_confirmed_position_ledger(ledger)
                    # Ledger releases read no venue: they leave the position journal as it is.
                    journal = proof['journal'] if proof['reason'] == 'flat' else {}
                    if proof['reason'] == 'flat' and set(journal) != {
                            (str(latest[role + '_account_id']), _leg_position_key(_decode_json(latest[role + '_leg'])))
                            for role in ('buy', 'sell')}:
                        raise AuthorizationIntegrityError("position proof does not cover both positions")
                    await _lock_positions(conn, journal)
                    for (account_id, position_key), (version, _qty, source_ms) in sorted(journal.items()):
                        current = await conn.fetchrow("""select version,unpublished_gross,
                            greatest(confirmed_time_ms,unpublished_time_ms) as time_ms
                            from guard_position_journal where account_id=$1 and position_key=$2""",
                            account_id, position_key)
                        if (current is None or current['version'] != version or current['unpublished_gross'] != 0
                                or (source_ms is not None and current['time_ms'] is not None and source_ms < current['time_ms'])
                                or await conn.fetchval(f"""select exists(select 1 from guard_execution_attempts x
                                    where x.account_id=$1 and {_POSITION_KEY_SQL.format(leg="(x.request->'leg')")}=$2
                                    and {_PENDING_EXECUTION_SQL})""",
                                    account_id, position_key)):
                            raise GuardPublicError("position_refresh_busy")
                    for (account_id, position_key), (_, qty, source_ms) in sorted(journal.items()):
                        await conn.execute("""update guard_position_journal set confirmed=$3::numeric,
                            confirmed_time_ms=greatest(confirmed_time_ms,$4),version=version+1,
                            published_version=version+1
                            where account_id=$1 and position_key=$2""",
                            account_id, position_key, Decimal(str(qty)), source_ms)
                terminal = 'closed' if released or flat or proof is not None else 'revoked'
                ended = await conn.fetch("""update live_execution_grants
                    set status=case when committed_at is not null then $3 else 'revoked' end,
                        ended_at=coalesce(ended_at,now())
                    where deal_id=$1 and user_id=$2
                      and (committed_at is not null and status not in ('closed',$3)
                        or status in ('pending','claimed'))
                    returning buy_account_id,sell_account_id""", deal_id, int(user_id), terminal)
                await conn.execute("""update live_order_authorizations
                    set status='sealed',sealed_at=coalesce(sealed_at,now()),updated_at=now()
                    where deal_id=$1 and user_id=$2 and status in ('pending','claimed','active')""",
                    deal_id, int(user_id))
                if ended:
                    await self._event(conn, user_id=user_id, event_type='grant.' + terminal,
                        resource_type="live_execution_grant", resource_id=grant_id,
                        details={"dealId": deal_id, **({"reason": proof['reason'], "positions": proof['positions'],
                                                       "positionsSource": "venue" if proof['reason'] == 'flat' else "ledger"}
                                                       if proof is not None else {})})
                for account_id in sorted({str(row[key]) for row in ended
                                          for key in ("buy_account_id", "sell_account_id")}):
                    if await self._finalize_requested_disconnect(conn, account_id):
                        changed_accounts.add(account_id)
                return terminal == 'closed'
            if order_id is not None:
                if authorization_id is None:
                    raise PermissionError("candidate cleanup requires a confirmation identity")
                root = await conn.fetchrow(
                    "select * from live_execution_grants where id=$1 and deal_id=$2 and user_id=$3 for update",
                    grant_id, deal_id, int(user_id))
                if root is None:
                    return True
                order = await conn.fetchrow("""select status from live_order_authorizations
                    where id=$1 and root_grant_id=$2 and deal_id=$3 and user_id=$4 and order_id=$5 for update""",
                    authorization_id, grant_id, deal_id, int(user_id), order_id)
                if order is None:
                    raise PermissionError("candidate confirmation does not match the order")
                if order is not None and order["status"] == "active":
                    raise PermissionError("candidate cleanup cannot revoke an active order")
                changed = await conn.fetchval("""update live_order_authorizations set status='revoked',updated_at=now()
                    where id=$1 and root_grant_id=$2 and status in ('pending','claimed') returning id""", authorization_id, grant_id)
                if changed is not None:
                    await self._event(conn, user_id=user_id, event_type="order.authorization_revoked",
                        resource_type="live_order_authorization", resource_id=authorization_id,
                        details={"dealId": deal_id, "orderId": order_id})
                if root["status"] == "active":
                    return True
            row = await conn.fetchrow(
                """
                update live_execution_grants
                set status = $4, ended_at = now()
                where id = $1 and deal_id = $2 and user_id = $3
                  and status = any($5::text[])
                returning buy_account_id, sell_account_id
                """,
                grant_id,
                deal_id,
                int(user_id),
                status,
                ["pending", "claimed"],
            )
            if row is None:
                if await conn.fetchval(
                    "select status from live_execution_grants "
                    "where id=$1 and deal_id=$2 and user_id=$3 for update",
                    grant_id, deal_id, int(user_id),
                ) == "active":
                    raise PermissionError("candidate cleanup cannot revoke an active grant")
                return True
            await conn.execute("""update live_order_authorizations
                set status='revoked',updated_at=now()
                where deal_id=$1 and user_id=$2 and status in ('pending','claimed','active')""",
                deal_id, int(user_id))
            await self._event(
                conn,
                user_id=user_id,
                event_type=f"grant.{status}",
                resource_type="live_execution_grant",
                resource_id=grant_id,
                details={"dealId": deal_id},
            )
            for account_id in sorted({str(row["buy_account_id"]), str(row["sell_account_id"])}):
                if await self._finalize_requested_disconnect(conn, account_id):
                    changed_accounts.add(account_id)
            return True

    async def revoke_deal_grants(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
    ) -> None:
        """Retire every executable grant version of a stopped deal."""
        changed_accounts: set[str] = set()
        async with _grant_lifecycle(user_id, changes=self._account_changes(changed_accounts)) as conn:
            belongs = await conn.fetchval(
                """
                select exists (
                  select 1 from live_execution_grants
                  where id = $1 and deal_id = $2 and user_id = $3
                )
                """,
                grant_id,
                deal_id,
                int(user_id),
            )
            if not belongs:
                raise PermissionError("execution grant does not belong to the deal")
            revoked = await self._revoke_grants(conn, user_id=user_id, deal_id=deal_id,
                                               changed_accounts=changed_accounts)
            if revoked:
                await self._event(
                    conn,
                    user_id=user_id,
                    event_type="grant.deal_revoked",
                    resource_type="live_execution_grant",
                    resource_id=grant_id,
                    details={"dealId": deal_id, "revoked": revoked},
                )

    async def revoke_user_grants(self, *, user_id: int) -> int:
        """The user's stop: no grant of theirs may dispatch another order.

        It revokes the grants that exist when its transaction commits. One the
        database rolled back runs again; any other failure, a lost commit reply
        included, is reported. Orders already dispatched finish on their
        attempts; positions stay on the venue. New deals need new confirmations.
        """
        attempt = 1
        while True:
            try:
                changed_accounts: set[str] = set()
                async with _grant_lifecycle(user_id, changes=self._account_changes(changed_accounts)) as conn:
                    revoked = await self._revoke_grants(conn, user_id=user_id,
                                                       changed_accounts=changed_accounts)
                    # Even an empty stop must cancel confirmations still checking keys.
                    await self._event(
                        conn,
                        user_id=user_id,
                        event_type="grant.user_revoked",
                        resource_type="user",
                        resource_id=str(int(user_id)),
                        details={"revoked": revoked},
                    )
                return len(revoked)
            except Exception as exc:
                if attempt == _STOP_ATTEMPTS or getattr(exc, "sqlstate", None) not in _ROLLED_BACK_SQLSTATES:
                    raise
            attempt += 1

    async def _revoke_grants(self, conn, *, user_id: int, changed_accounts: set[str],
                             deal_id: str | None = None) -> list[str]:
        """Revoke executable grants and settle what waited for them to end."""
        rows = await conn.fetch(
            """
            update live_execution_grants
            set status = 'revoked', ended_at = now()
            where user_id = $1 and ($2::varchar is null or deal_id = $2::varchar)
              and status in ('pending', 'claimed', 'active')
            returning id, buy_account_id, sell_account_id
            """,
            int(user_id),
            deal_id,
        )
        revoked = [str(row["id"]) for row in rows]
        await conn.execute("""update live_order_authorizations set status='revoked',updated_at=now()
            where user_id=$1 and ($2::varchar is null or deal_id=$2)
              and status in ('pending','claimed','active')""", int(user_id), deal_id)
        # One lock order for every revocation, however many accounts it touches.
        for account_id in sorted({str(row[column]) for row in rows for column in ("buy_account_id", "sell_account_id")}):
            if await self._finalize_requested_disconnect(conn, account_id):
                changed_accounts.add(account_id)
        await self._quarantine_grant_attempts(conn, revoked)
        return revoked

    async def admission_facts(self, scope: ExecutionScope, orders: list[Mapping[str, object]]) -> AdmissionFacts:
        """Read everything a portion's preparation and admission check, in one query.

        A saved attempt is returned independently of current permissions, so
        a retry can recover its result after revocation. It keeps native SQL
        types, including the timestamps venue reconciliation needs.
        """
        wanted = _admission_wanted(orders, self.reverify_max_age_sec)
        pool = await get_postgres_pool()
        async with _admission_connection(pool, "guard_db_facts") as conn:
            rows = await conn.fetch(_ADMISSION_FACTS_SQL, *_admission_arguments(scope, orders), _json(wanted))
        grant = _decode_json(rows[0]["grant_row"])
        if grant is not None and not _grant_in_scope(grant, scope):
            grant = None
        legs = {}
        for row in rows:
            leg = dict(row)
            leg.pop("grant_row"), leg.pop("fingerprint")
            leg["grant"] = grant
            leg["attempt"] = _row_payload(row["attempt"]) if row["attempt"] is not None else None
            for name in ("authorization", "pending", "rollback_records"):
                leg[name] = _decode_json(row[name])
            legs[row["client_order_id"]] = leg
        return AdmissionFacts(legs, rows[0]["fingerprint"])

    async def reconciliation_position(self, *, user_id: int, deal_id: str, connection=None,
                                      allow_active: bool = False) -> dict:
        """Latest committed ownership; active access is only for local order lookup."""
        pool = connection if connection is not None else await get_postgres_pool()
        row = await pool.fetchrow(f"""select g.*, (exists (
            select 1 from live_execution_grants live
            where live.status in ('pending','claimed','active')
              and live.deal_id<>g.deal_id
              and ((live.buy_account_id, {_POSITION_KEY_SQL.format(leg='live.buy_leg')}) in
                    ((g.buy_account_id, {_POSITION_KEY_SQL.format(leg='g.buy_leg')}),
                     (g.sell_account_id, {_POSITION_KEY_SQL.format(leg='g.sell_leg')}))
                or (live.sell_account_id, {_POSITION_KEY_SQL.format(leg='live.sell_leg')}) in
                    ((g.buy_account_id, {_POSITION_KEY_SQL.format(leg='g.buy_leg')}),
                     (g.sell_account_id, {_POSITION_KEY_SQL.format(leg='g.sell_leg')})))
            ) or exists (
              select 1 from ({_COMMITTED_POSITION_LEGS_SQL}) other
              where other.deal_id<>g.deal_id and {_RECOVERABLE_POSITION_SQL.format(leg='other')}
                and (other.account_id, {_POSITION_KEY_SQL.format(leg='other.leg')}) in
                  ((g.buy_account_id, {_POSITION_KEY_SQL.format(leg='g.buy_leg')}),
                   (g.sell_account_id, {_POSITION_KEY_SQL.format(leg='g.sell_leg')}))
            )) as managed
            from live_execution_grants g
            where g.user_id=$1 and g.deal_id=$2 and g.committed_at is not null
            order by g.version desc limit 1""", user_id, deal_id)
        if row is None:
            raise LookupError("archived position not found")
        grant = _row_payload(row)
        if allow_active and grant['status'] == 'active':
            return grant
        if grant['status'] != 'closed' and (grant['managed'] or grant['status'] in ('pending', 'claimed', 'active')):
            raise GuardPublicError("position_in_use")
        return grant

    async def execution_scope(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
        allow_pending: bool = False,
        owned: bool = False,
    ) -> dict:
        """An active grant, or with ``owned`` any committed grant that still owns its position."""
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            """
            select
              g.*,
              buy_account.state as buy_account_state,
              sell_account.state as sell_account_state,
              buy_account.attention_reason as buy_account_attention_reason,
              sell_account.attention_reason as sell_account_attention_reason
            from live_execution_grants g
            join user_exchange_accounts buy_account
              on buy_account.id = g.buy_account_id
            join user_exchange_accounts sell_account
              on sell_account.id = g.sell_account_id
            where g.id = $1 and g.deal_id = $2 and g.user_id = $3
            """,
            grant_id,
            deal_id,
            int(user_id),
        )
        if row is None:
            raise PermissionError("live execution grant is not active")
        if owned:
            if row["committed_at"] is None or row["status"] == "closed":
                raise PermissionError("the grant no longer owns a position")
        elif row["status"] != "active":
            if not allow_pending or row["status"] not in ("pending", "claimed", "expired"):
                raise PermissionError("live execution grant is not active")
            if row["status"] == "expired" or row["start_before"] <= datetime.now(UTC):
                raise GuardPublicError("grant_expired")
        return _row_payload(row)

    async def order_authorization(self, scope: ExecutionScope, *, allow_pending: bool = False,
                                  required: bool = True, enforce_active: bool = True) -> dict | None:
        if scope.order_id is None or scope.authorization_id is None:
            if required:
                raise PermissionError("opening requires an order identity")
            return None
        pool = await get_postgres_pool()
        check = f", {_CURRENT_OPEN_ORDER_SQL} as is_current" if allow_pending and enforce_active else ""
        if scope.authorization_id != scope.order_id:
            check += f""", case when a.is_policy_edit then {_NO_COMMITTED_RENEWAL_SQL.format(deal_id="$3")}
                               else false end as keeps_original_setup"""
        row = await pool.fetchrow(f"select a.*{check} {_ORDER_BY_SCOPE_SQL}",
            scope.authorization_id, scope.grant_id, scope.deal_id, int(scope.user_id), scope.order_id)
        if row is None:
            if required:
                raise PermissionError("opening order authorization is missing")
            return None
        if enforce_active and row["status"] != "active":
            if not allow_pending or row["status"] not in ("pending", "claimed"):
                raise PermissionError("opening order authorization is not active")
            _require_current_proposal(row)
        return _row_payload(row)

    async def execution_facts(
        self, scope: ExecutionScope, *, after_id: int = 0, through_id: int | None = None, limit: int = 50,
    ) -> list[dict]:
        """Read unacknowledged fills, or the journal behind a verified position snapshot."""
        pool = await get_postgres_pool()
        root = await pool.fetchrow("select * from live_execution_grants where id=$1 and deal_id=$2 and user_id=$3",
                                   scope.grant_id, scope.deal_id, int(scope.user_id))
        if root is None or (str(root["buy_account_id"]) != scope.buy_account_id
                or str(root["sell_account_id"]) != scope.sell_account_id
                or _decode_json(root["buy_leg"]) != scope.buy_leg.as_payload()
                or _decode_json(root["sell_leg"]) != scope.sell_leg.as_payload()
                or _decode_json(root["anchor"]) != dict(scope.anchor)):
            raise PermissionError("execution history is outside the position scope")
        rows = await pool.fetch("""select a.id,a.client_order_id,a.order_id,a.state,a.request,a.response,a.journal_applied_at
            from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
            where a.deal_id=$1 and g.user_id=$2 and a.id>$3 and a.state in ('terminal','acknowledged')
              and (case when $5::bigint is not null then a.id<=$5 else
                a.journal_applied_at is null and coalesce((a.response->>'filledQty')::numeric,0)>0
                and not coalesce((a.response->>'unknown')::boolean,false) end)
            order by a.id limit $4""",
            scope.deal_id, int(scope.user_id), after_id, limit, through_id)
        return [{"id": int(row["id"]), "client_order_id": str(row["client_order_id"]),
                 "orderId": row["order_id"], "state": str(row["state"]),
                 "journalApplied": row["journal_applied_at"] is not None,
                 "request": _decode_json(row["request"]), "response": _decode_json(row["response"])}
                for row in rows]

    async def recovery_state(
        self, scope: ExecutionScope, *, after_id: int = 0, limit: int = 50,
        expected_checkpoint: tuple[int, str] | None = None,
        group_client_order_id: str | None = None,
    ) -> dict:
        """Read outstanding receipts and the accepted sequence after lock waits.

        Pages contain outstanding receipts and, when requested, the entire
        portion containing a specific attempt, including journaled receipts.
        Grant and position locks serialize the read with admission and settlement.
        Reading these facts never grants permission or resolves an UNKNOWN.
        """
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            root = await conn.fetchrow(
                "select * from live_execution_grants where id=$1 and deal_id=$2 and user_id=$3 for share",
                scope.grant_id, scope.deal_id, int(scope.user_id),
            )
            if root is None or (str(root["buy_account_id"]) != scope.buy_account_id
                    or str(root["sell_account_id"]) != scope.sell_account_id
                    or _decode_json(root["buy_leg"]) != scope.buy_leg.as_payload()
                    or _decode_json(root["sell_leg"]) != scope.sell_leg.as_payload()
                    or _decode_json(root["anchor"]) != dict(scope.anchor)):
                raise PermissionError("execution recovery is outside the position scope")
            await _lock_positions(conn, {
                (scope.buy_account_id, scope.buy_leg.position_key),
                (scope.sell_account_id, scope.sell_leg.position_key),
            })
            # Both reads begin only after every lock wait. Do not reuse an
            # admission/preparation snapshot from before the boundary.
            journal = await conn.fetchrow(f"""select
                coalesce((select (a.request #>> '{{metrics,group}}')::numeric
                    from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
                    where a.deal_id=$1 and g.user_id=$2 and (a.request #>> '{{metrics,group}}') is not null
                    order by (a.request #>> '{{metrics,group}}')::numeric desc limit 1),0) as max_sequence,
                (select json_build_array(a.id, a.client_order_id)::text
                    from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
                    where a.deal_id=$1 and g.user_id=$2 order by a.id desc limit 1) as checkpoint,
                exists(select 1 from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
                    where a.deal_id=$1 and g.user_id=$2 and a.id=$3 and a.client_order_id=$4) as checkpoint_present,
                {_ACCOUNT_DISCONNECT_SQL.format(grant='g')} as account_disconnected
                from live_execution_grants g where g.id=$5
                """, scope.deal_id, int(scope.user_id), *(expected_checkpoint or (None, None)), scope.grant_id)
            rows = await conn.fetch("""with first_attempt as (
                select a.id, a.order_id, a.request #> '{metrics,group}' as portion
                from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
                where a.client_order_id=$5 and a.deal_id=$1 and g.user_id=$2
            ) select a.id,a.client_order_id,a.order_id,a.state,
                    a.request,a.response,a.journal_applied_at
                from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
                where a.deal_id=$1 and g.user_id=$2 and a.id>$3
                  and (a.state in ('dispatching','unknown') or a.journal_applied_at is null
                       or exists (select 1 from first_attempt f where a.id=f.id or (
                           a.order_id=f.order_id
                           and a.request #> '{metrics,group}'=f.portion)))
                order by a.id limit $4""", scope.deal_id, int(scope.user_id), after_id, limit, group_client_order_id)
            latest = await conn.fetchrow("""select status,position_snapshot,position_ledger
                from live_execution_grants where deal_id=$1 and user_id=$2 and committed_at is not null
                order by version desc limit 1""", scope.deal_id, int(scope.user_id))
            reviewed = _decode_json(latest['position_snapshot']) if latest is not None else None
            ledger = _decode_json(latest['position_ledger']) if latest is not None else None
            if (latest is None or latest['status'] != 'revoked' or ledger is None
                    or ledger.get('uncertain') is not False or not reviewed
                    or reviewed.get('journalPending') is not True):
                reviewed = None
        return {"maxFireSeq": int(journal["max_sequence"]), "attempts": [
            {"id": int(row["id"]), "client_order_id": str(row["client_order_id"]),
             "orderId": row["order_id"], "state": str(row["state"]),
             "journalApplied": row["journal_applied_at"] is not None,
             "request": _decode_json(row["request"]), "response": _decode_json(row["response"])}
            for row in rows], **({'reviewedPosition': reviewed} if reviewed is not None else {}),
            **({"journalCheckpoint": _decode_json(journal["checkpoint"])} if journal["checkpoint"] is not None else {}),
            **({"checkpointPresent": journal["checkpoint_present"]} if expected_checkpoint is not None else {}),
            **({"groupClientOrderId": group_client_order_id} if group_client_order_id is not None else {}),
            **({"managementStopped": True} if journal["account_disconnected"]
                and (latest is None or latest["status"] != "closed") else {}),
            "ownershipReviewRequired": (latest is not None and latest['status'] == 'revoked'
                                        and ledger is not None and ledger['uncertain'] is True)}

    async def save_position_snapshot(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
        snapshot: Mapping[str, object],
        journal: Mapping[tuple[str, str], tuple[int, float, int | None]],
        prices: Mapping[str, float] | None = None,
        preserve_open: bool = False,
        archived_recovery: bool = False,
    ) -> dict:
        """Adopt the close baseline; an automatic watch preserves the open quota.

        ``journal`` maps each ``(account_id, position_key)`` to the journal
        version its venue read began at, the signed position and its venue time. Any
        order change since then refuses the snapshot: it may miss that order.
        ``prices`` are the market prices of this read that value any position
        the bot did not trade itself.
        """
        if archived_recovery and preserve_open:
            raise PermissionError('archived recovery cannot preserve trading instructions')
        async with _grant_lifecycle(user_id) as conn:
            grant = await conn.fetchrow(
                """select * from live_execution_grants where id=$1 and deal_id=$2 and user_id=$3
                    and (($4::boolean and committed_at is not null and status='revoked')
                        or (not $4 and (status='active' or (status='claimed' and open_params is null))))
                    for update""",
                grant_id, deal_id, int(user_id), archived_recovery,
            )
            if grant is None:
                raise PermissionError("live execution grant is not active")
            # The same grant lock serializes this check with reservations and
            # terminal accounting. No caller may snapshot over an unresolved fill.
            if await self.has_unresolved_attempts(deal_id=deal_id, conn=conn):
                raise GuardPublicError("position_refresh_busy")
            grant = _row_payload(grant)
            if archived_recovery:
                archived = await self.reconciliation_position(user_id=user_id, deal_id=deal_id, connection=conn)
                if str(archived['id']) != grant_id:
                    raise GuardPublicError('position_refresh_busy')
            baseline = await self._position_baseline(conn, grant)
            previous = baseline["position_ledger"] if baseline is not None else None
            sell_inventory = grant["sell_leg"]["market"] != "perp"
            if preserve_open or sell_inventory:
                require_confirmed_position_ledger(previous)
            await _lock_positions(conn, journal)
            for (account_id, position_key), (version, _, source_ms) in sorted(journal.items()):
                current = await conn.fetchrow(
                    "select version,greatest(confirmed_time_ms,unpublished_time_ms) as time_ms from guard_position_journal where account_id=$1 and position_key=$2",
                    account_id, position_key,
                )
                if await conn.fetchval(
                    f"select exists(select 1 from guard_execution_attempts where account_id=$1 and {_POSITION_KEY_SQL.format(leg="(request -> 'leg')")}=$2 and state in ('dispatching','unknown'))",
                    account_id, position_key,
                ):
                    raise GuardPublicError("position_refresh_busy")
                if (current["version"] != version or (source_ms is not None
                        and current["time_ms"] is not None
                        and source_ms < current["time_ms"])):
                    raise GuardPublicError("position_refresh_busy")
            # Use local fills so an unacknowledged fill is never closed twice.
            executions = {
                str(row["role"]): row
                for row in await conn.fetch(_DEAL_EXECUTIONS_SQL, deal_id)
            }
            ledger = _snapshot_ledger(snapshot, previous, prices)
            ledger["executionThrough"] = await conn.fetchval(
                "select coalesce(max(id),0) from guard_execution_attempts where deal_id=$1", deal_id,
            )
            if sell_inventory:
                if abs(float(snapshot["legs"]["sell"]["signedQty"])) != float(previous["sell"]["qty"]):
                    raise GuardPublicError("position_refresh_busy")
                ledger["sell"] = dict(previous["sell"])
            snapshot = {**snapshot, "openingSealed": not preserve_open, "legs": {
                role: {
                    **snapshot["legs"][role],
                    "costUsd": ledger[role]["cost"],
                    "closedQty": float(executions[role]["closed_qty"]) if role in executions else 0.0,
                    "closedNotional": float(executions[role]["closed_notional"]) if role in executions else 0.0,
                    "executionThrough": ledger["executionThrough"],
                    "closeProgressKnown": bool(executions[role]["close_progress_known"]) if role in executions else True,
                    "protectiveUnjournaledQty": float(executions[role]["protective_unjournaled_qty"]) if role in executions else 0.0,
                    "unjournaled": list(executions[role]["unjournaled"]) if role in executions else [],
                }
                for role in ("buy", "sell")
            }}
            if grant['status'] == 'revoked':
                # A new reviewed basis needs publication even when there are
                # no new orders, including an externally flattened position.
                adopted = grant.get('position_snapshot') or {}
                if 'journalPending' in adopted and adopted.get('legs') == snapshot['legs']:
                    snapshot.update(revision=adopted['revision'], journalPending=adopted['journalPending'])
                elif snapshot['revision'] > adopted.get('revision', 0):
                    snapshot['journalPending'] = True
                else:
                    raise GuardPublicError('position_refresh_busy')
            row = await conn.fetchrow(
                """
                update live_execution_grants
                set position_snapshot = $4::jsonb,
                    position_ledger = $5::jsonb,
                    open_sealed_at = case when $7 then coalesce(open_sealed_at,now())
                        when $6 then open_sealed_at else null end
                where id = $1 and deal_id = $2 and user_id = $3
                  and (($7::boolean and committed_at is not null and status='revoked')
                    or (not $7 and (status = 'active' or (status = 'claimed' and open_params is null))))
                returning id
                """,
                grant_id,
                deal_id,
                int(user_id),
                _json(snapshot),
                _json(ledger),
                preserve_open,
                archived_recovery,
            )
            if row is None:
                raise PermissionError("live execution grant is not active")
            if not preserve_open:
                await conn.execute("""update live_order_authorizations
                    set status='sealed',sealed_at=coalesce(sealed_at,now()),updated_at=now()
                    where deal_id=$1 and user_id=$2 and status in ('pending','claimed','active')""",
                    deal_id, int(user_id))
            for (account_id, position_key), (version, signed_qty, source_ms) in sorted(journal.items()):
                await conn.execute(
                    """
                    insert into guard_position_journal as journal (account_id, position_key, version, confirmed, confirmed_time_ms, published_version)
                    values ($1, $2, $3, $4, $5, $3)
                    on conflict (account_id, position_key) do update set
                      version = journal.version + 1,
                      published_version = journal.version,
                      confirmed_time_ms = greatest(journal.confirmed_time_ms, journal.unpublished_time_ms, excluded.confirmed_time_ms),
                      confirmed = excluded.confirmed, unpublished = 0, unpublished_gross = 0,
                      unpublished_since = null, unpublished_time_ms = null
                    """,
                    account_id, position_key, version, Decimal(str(signed_qty)), source_ms,
                )
            await self._event(
                conn,
                user_id=user_id,
                event_type="grant.position_refreshed",
                resource_type="live_execution_grant",
                resource_id=grant_id,
                details={"dealId": deal_id},
            )
            return snapshot

    async def seal_snapshot_orders(self, scope: ExecutionScope, *, revision: int) -> None:
        """Finish a manual replay without restoring its older position ledger.

        A saved automatic read can first be accepted manually after newer fills.
        The marker makes that acceptance idempotent, including when a new OPEN
        has been approved since the original manual response was lost.
        """
        async with _grant_lifecycle(scope.user_id) as conn:
            row = await conn.fetchrow("""select position_snapshot,position_ledger
                from live_execution_grants where id=$1 and deal_id=$2 and user_id=$3
                and status='active' for update""", scope.grant_id, scope.deal_id, int(scope.user_id))
            if row is None:
                raise PermissionError("live execution grant is not active")
            snapshot = _decode_json(row["position_snapshot"])
            if snapshot is None or snapshot["revision"] != revision:
                raise GuardPublicError("position_refresh_busy")
            require_confirmed_position_ledger(_decode_json(row["position_ledger"]))
            if snapshot["openingSealed"]:
                return
            await conn.execute("""update live_order_authorizations
                set status='sealed',sealed_at=coalesce(sealed_at,now()),updated_at=now()
                where deal_id=$1 and user_id=$2 and status in ('pending','claimed','active')""",
                scope.deal_id, int(scope.user_id))
            await conn.execute("""update live_execution_grants
                set position_snapshot=jsonb_set(position_snapshot,'{openingSealed}','true'::jsonb)
                where id=$1""", scope.grant_id)

    async def seal_open(
        self,
        *,
        grant_id: str,
        deal_id: str,
        user_id: int,
        order_id: str | None = None,
        authorization_id: str | None = None,
        unless_client_order_id: str | None = None,
    ) -> bool:
        """Seal the named approval and its predecessor, or the position-wide opening context."""
        if (order_id is None) != (authorization_id is None):
            raise PermissionError("order sealing requires its order and confirmation identities")
        if unless_client_order_id is not None and order_id is None:
            raise PermissionError("conditional sealing requires an opening order")
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            if order_id is not None:
                root = await conn.fetchrow("""select id from live_execution_grants
                    where id=$1 and deal_id=$2 and user_id=$3 for update""", grant_id, deal_id, int(user_id))
                if root is None:
                    raise PermissionError("position authorization is missing")
                # Admission holds a shared lock on this grant. An attempt
                # already accepted wins, otherwise the seal prevents admission.
                if unless_client_order_id is not None and await conn.fetchval("""select exists(
                    select 1 from guard_execution_attempts where client_order_id=$1 and deal_id=$2 and order_id=$3
                )""", unless_client_order_id, deal_id, order_id):
                    return False
                row = await conn.fetchrow("""with target as (
                        select id, previous_authorization_id from live_order_authorizations
                        where order_id=$1 and root_grant_id=$2 and deal_id=$3 and user_id=$4 and id=$5
                          and (not $6::boolean or status in ('active','sealed'))
                    )
                    update live_order_authorizations a
                    set status=case when status in ('pending','claimed','active') then 'sealed' else status end,
                        sealed_at=coalesce(sealed_at,now()),updated_at=now()
                    from target
                    where a.order_id=$1 and a.root_grant_id=$2 and a.deal_id=$3 and a.user_id=$4
                      and (a.id=target.id or (not $6 and a.id=target.previous_authorization_id))
                    returning a.id""", order_id, grant_id, deal_id, int(user_id), authorization_id,
                    unless_client_order_id is not None)
                if row is None:
                    raise PermissionError("opening order authorization is missing")
                return True
            row = await conn.fetchrow(
                """
                select open_sealed_at
                from live_execution_grants
                where id = $1 and deal_id = $2 and user_id = $3
                  and status in ('active', 'superseded', 'revoked', 'closed')
                for update
                """,
                grant_id,
                deal_id,
                int(user_id),
            )
            if row is None:
                raise PermissionError("live execution grant cannot be sealed")
            if row["open_sealed_at"] is not None:
                return True
            await conn.execute(
                """
                update live_execution_grants
                set open_sealed_at = now()
                where id = $1
                """,
                grant_id,
            )
            await self._event(
                conn,
                user_id=user_id,
                event_type="grant.open_sealed",
                resource_type="live_execution_grant",
                resource_id=grant_id,
                details={"dealId": deal_id},
            )
            return True

    async def get_attempt(self, client_order_id: str) -> dict | None:
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            """
            select * from guard_execution_attempts
            where client_order_id = $1
            """,
            client_order_id,
        )
        return _row_payload(row) if row is not None else None

    async def dex_order_id_claimed(self, attempt_id: int, order_id: str) -> bool:
        """An order discovered by its parameters cannot belong to two attempts.

        Admission excludes concurrent dispatches on the same account and position.
        Include acknowledged and closed deals even after the adapter cache is gone.
        """
        pool = await get_postgres_pool()
        return await pool.fetchval(
            """select exists (
                select 1
                from guard_execution_attempts own
                join guard_execution_attempts other on other.account_id=own.account_id
                  and other.request->'leg'->>'rawSymbol' = own.request->'leg'->>'rawSymbol'
                where own.id=$1 and other.id<>own.id
                  and other.request->'leg'->>'market' = 'dex'
                  and other.response->>'exchangeOrderId' = $2
            )""",
            attempt_id, order_id,
        )

    async def get_attempts(self, client_order_ids: list[str]) -> dict[str, dict]:
        """Read both legs from one database snapshot."""
        pool = await get_postgres_pool()
        rows = await pool.fetch(
            "select * from guard_execution_attempts where client_order_id = any($1::text[])",
            client_order_ids,
        )
        return {row["client_order_id"]: _row_payload(row) for row in rows}

    async def fee_attempt(self, *, user_id: int, deal_id: str, client_order_id: str) -> dict:
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            """select a.* from guard_execution_attempts a
               join live_execution_grants g on g.id=a.grant_id
               where a.client_order_id=$1 and a.deal_id=$2 and g.user_id=$3""",
            client_order_id, deal_id, user_id,
        )
        if row is None:
            raise PermissionError("execution does not belong to this user and deal")
        attempt = _row_payload(row)
        if attempt["state"] != "terminal" or attempt["response"].get("unknown"):
            raise PermissionError("commission requires a known terminal execution")
        return attempt

    async def settle_attempt_fees(self, *, user_id: int, deal_id: str, client_order_id: str,
                                  result: ExecutionResult) -> dict:
        """Amend metadata once; never replay quantity or a terminal ledger fill."""
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                """select a.* from guard_execution_attempts a
                   join live_execution_grants g on g.id=a.grant_id
                   where a.client_order_id=$1 and a.deal_id=$2
                     and g.deal_id=$2 and g.user_id=$3 for update of a""",
                client_order_id, deal_id, user_id,
            )
            if row is None:
                raise PermissionError("execution does not belong to this user and deal")
            previous, current = _merge_attempt_fees(row, result)
            response = result_payload(current)
            if current == previous:
                return response
            request = _decode_json(row["request"])
            delta = _position_fill(request, response) - _position_fill(request, result_payload(previous))
            time_changed = previous.filled_at_ms is None and current.filled_at_ms is not None
            if not delta and not time_changed:
                await conn.execute(
                    "update guard_execution_attempts set response=$2::jsonb,updated_at=clock_timestamp() where client_order_id=$1",
                    client_order_id, _json(response),
                )
                return response
        # Quantity and publication-time changes need the established lifecycle
        # lock order. Release the attempt first, then reread under those locks.
        async with _grant_lifecycle(user_id) as conn:
            # Match dispatch/snapshot lock order, including renewed grants that
            # inherited this deal's ledger before commission became available.
            grants = await conn.fetch(
                "select * from live_execution_grants where deal_id=$1 and user_id=$2 order by id for update",
                deal_id, user_id,
            )
            if not grants:
                raise PermissionError("execution does not belong to this user and deal")
            row = await conn.fetchrow(
                "select * from guard_execution_attempts where client_order_id=$1 and deal_id=$2 for update",
                client_order_id, deal_id,
            )
            if row is None or str(row["grant_id"]) not in {str(g["id"]) for g in grants}:
                raise PermissionError("execution does not belong to this user and deal")
            previous, current = _merge_attempt_fees(row, result)
            stamp = current.filled_at_ms
            response = result_payload(current)
            if current == previous:
                return response
            request = _decode_json(row["request"])
            old_fill = _position_fill(request, _decode_json(row["response"]))
            new_fill = _position_fill(request, response)
            delta = new_fill - old_fill
            time_changed = previous.filled_at_ms is None and stamp is not None
            account, key = str(row["account_id"]), _leg_position_key(request["leg"])
            if delta or time_changed:
                await _lock_positions(conn, [(account, key)])
            await conn.execute(
                "update guard_execution_attempts set response=$2::jsonb,updated_at=clock_timestamp() where client_order_id=$1",
                client_order_id, _json(response),
            )
            if delta:
                journal = await conn.fetchrow(
                    "select * from guard_position_journal where account_id=$1 and position_key=$2 for update",
                    account, key,
                )
                unpublished = (row["position_version"] is not None and journal is not None
                               and row["position_version"] > journal["published_version"])
                # The fee amends the same fill in both totals. Leaving its old
                # gross contribution would make the fill look like two offsetting orders.
                await conn.execute(
                    """update guard_position_journal set version=version+1,
                       unpublished=unpublished+case when $5 then $3::numeric else 0 end,
                       unpublished_gross=unpublished_gross+case when $5 then $4::numeric else 0 end
                       where account_id=$1 and position_key=$2""",
                    account, key, delta, abs(new_fill) - abs(old_fill), unpublished,
                )
                if request["legRole"] == "buy":
                    replays = []
                    for grant in grants:
                        ledger = _decode_json(grant["position_ledger"])
                        if ledger is None or ledger["uncertain"]:
                            continue
                        checkpoint = int(ledger.get("executionThrough", 0))
                        if checkpoint < row["id"]:  # a later native snapshot already includes the commission
                            replays.append((grant, ledger, checkpoint))
                    if replays:
                        executions = await conn.fetch(
                            """select a.id,a.request,a.response,g.version as grant_version
                               from guard_execution_attempts a join live_execution_grants g on g.id=a.grant_id
                               where a.deal_id=$1 and a.id>$2 and a.state='terminal' and a.request->>'legRole'='buy'
                               order by a.id""", deal_id, min(checkpoint for _, _, checkpoint in replays),
                        )
                        baselines = sorted(grants, key=lambda grant: grant["version"], reverse=True)
                        for grant, ledger, checkpoint in replays:
                            baseline = next((g for g in baselines
                                if g["version"] <= grant["version"] and g["position_snapshot"] is not None
                                and int((_decode_json(g["position_ledger"]) or {}).get("executionThrough", 0)) == checkpoint), None)
                            if baseline is None and checkpoint:
                                raise AuthorizationIntegrityError("commission inventory checkpoint has no snapshot")
                            replayed = (_snapshot_ledger(_decode_json(baseline["position_snapshot"])) if baseline is not None
                                        else {"buy": {"qty": 0, "cost": "0"}, "sell": {"qty": 0, "cost": "0"}})
                            for execution in executions:
                                if execution["id"] > checkpoint and execution["grant_version"] <= grant["version"]:
                                    _apply_ledger_result(replayed, _decode_json(execution["request"]), _decode_json(execution["response"]))
                            ledger["buy"] = replayed["buy"]
                            await conn.execute("update live_execution_grants set position_ledger=$2::jsonb where id=$1",
                                grant["id"], _json(ledger))
            if time_changed:
                await conn.execute(
                    f"""update guard_position_journal j set version=version+1,
                        confirmed_time_ms=case when $3::bigint <= published_version
                            then greatest(confirmed_time_ms,$4::bigint) else confirmed_time_ms end,
                        unpublished_time_ms=case when unpublished_since is not null then (
                            select case when bool_and(a.response->>'filledAtMs' is not null)
                              then max((a.response->>'filledAtMs')::bigint) end
                            from guard_execution_attempts a where a.account_id=$1
                              and {_POSITION_KEY_SQL.format(leg="(a.request -> 'leg')")}=$2
                              and a.position_version>j.published_version and a.state='terminal'
                              and (a.response->>'filledQty')::numeric>0
                        ) else unpublished_time_ms end
                        where account_id=$1 and position_key=$2""",
                    account, key, row["position_version"], stamp,
                )
            return response

    @staticmethod
    def _check_position_capacity(grant: dict, request: Mapping, *,
                                 barriers: Mapping, pending: list, reservation_price: float | None = None,
                                 enforce_manual_portion: bool = False) -> None:
        """Validate the locked admission snapshot without any database I/O."""
        ledger = grant.get("position_ledger")
        authorization = grant.get("order_authorization")
        if request["phase"] == "open" and authorization is None:
            raise AuthorizationIntegrityError("opening has no order authorization")
        phase, role = request["phase"], request["legRole"]
        params = authorization["open_params"] if phase == "open" else {}
        budget = params.get("budget")
        if phase == "open" and budget not in ("cumulative", "position"):
            raise AuthorizationIntegrityError("opening has no valid budget")
        continuous = budget == "position"
        if ledger is None:
            raise AuthorizationIntegrityError("authorization has no position ledger")
        if ledger["uncertain"]:
            raise PositionUnconfirmedError("a venue position check is required after manual acknowledgement")
        if any(float(ledger[item]["qty"]) < -1e-12 for item in ("buy", "sell")):
            raise PositionUnconfirmedError("a reversed residual requires a venue position check")
        if barriers["unresolved"]:
            raise PositionUnconfirmedError("another order on this position is unresolved", RejectClass.POSITION_PENDING)
        if phase == "open" and barriers["unpublished"]:
            raise PositionUnconfirmedError("the venue has not published the previous fill", RejectClass.POSITION_PENDING)
        usd = phase == 'open' and params['size']['unit'] == 'usd'
        if phase == 'open' and params.get('orderLimit') is None and params.get('manualPortionPct') is None:
            raise AuthorizationIntegrityError("opening has no order limit or confirmed manual portion")
        requested = exact(request['qty'])
        if usd:
            if reservation_price is None or not math.isfinite(reservation_price) or reservation_price <= 0:
                raise AuthorizationIntegrityError("a trusted price reservation is required")
            if reservation_price < float(request['plannedPrice']):
                raise AuthorizationIntegrityError("reservation cannot underprice the planned order price")
            requested = round_cost(requested * exact(reservation_price))

        def require_capacity(limit, message, quote_reason='quote_changed'):
            if requested <= limit:
                return
            if usd and round_cost(exact(request['qty']) * exact(request['plannedPrice'])) <= limit:
                raise NotSentError(quote_reason, reject_class=RejectClass.QUOTE_CHANGED)
            raise PermissionError(message)

        def require_turnover(size, reserved):
            # Repeated entries of one order stay within its turnover limit.
            # The refusal is final: no quote makes room for the same portion.
            try:
                turnover = exact(grant["order_turnover"][role])
            except (KeyError, TypeError, ValueError) as exc:
                raise AuthorizationIntegrityError("order turnover is missing or invalid") from exc
            if requested > entry_turnover_limit(size, portion, continuous=continuous) - turnover - reserved:
                raise PermissionError(ENTRY_TURNOVER_LIMIT)

        if phase == 'open':
            try:
                portion = opening_portion_limit(params['size'][f'{role}Value'],
                                                params['manualPortionPct'], params['orderLimit'])
            except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
                raise AuthorizationIntegrityError("opening has no valid limit per submission") from exc
            if enforce_manual_portion or params['orderLimit'] is not None:
                require_capacity(portion, 'entry_portion_limit', 'entry_portion_limit')
        if phase == "open" and not continuous:
            if usd and grant["order_fill_unproven"]:
                raise PositionUnconfirmedError("opening cost is unconfirmed", RejectClass.POSITION_PENDING)
            try:
                authorized = (exact(params["size"][f"{role}Value"]) if usd else
                              exact(authorization["open_target"][f"{role}Qty"])
                              + exact(authorization["allowance_base"][f"{role}Qty"]))
                if authorized <= 0:
                    raise ValueError("invalid open target")
            except (KeyError, TypeError, ValueError) as exc:
                raise AuthorizationIntegrityError("deal authorization target is invalid") from exc
            try:
                filled = exact(grant["order_filled"][role])
                if filled < 0:
                    raise ValueError("negative order spend")
                reserved = exact(0)
                for row in pending:
                    item = _decode_json(row["request"])
                    if (row["order_id"] != authorization["order_id"]
                            or item["phase"] != "open" or item["legRole"] != role):
                        continue
                    remaining = exact(item["qty"])
                    if row["state"] == "unknown":
                        remaining -= exact((_decode_json(row["response"]) or {}).get("filledQty") or 0)
                    remaining = max(exact(0), remaining)
                    reserved += round_cost(remaining * exact(row["reservation_price"])) if usd else remaining
            except (KeyError, TypeError, ValueError) as exc:
                raise AuthorizationIntegrityError("order execution accounting is missing or invalid") from exc
            ceiling = authorized if usd else authorized * exact(1+1e-9) + exact(1e-12)
            require_capacity(ceiling - filled - reserved, "order exceeds the user-authorized deal amount")
            require_turnover(authorized, reserved)
            return
        reserved = exact(0)
        for row in pending:
            if phase == "open" and (row["state"] == "unknown" or (_decode_json(row["response"]) or {}).get("unknown")):
                raise PermissionError("unknown order outcome blocks new entries")
            item = _decode_json(row["request"])
            if item["phase"] == phase and item["legRole"] == role:
                if usd and row["reservation_price"] is None:
                    raise AuthorizationIntegrityError("opening attempt has no trusted price reservation")
                reserved += (round_cost(exact(item["qty"]) * exact(row["reservation_price"]))
                             if usd else exact(item["qty"]))
        position = ledger[role]
        if phase == "close":
            available = free_capacity(float(position["qty"]), 0.0, reserved)
        else:
            if grant["status"] != "active" or grant["open_sealed_at"] is not None:
                raise PermissionError("opening authorization is sealed")
            used = decode_cost(position["cost"]) if usd else exact(position["qty"])
            available = free_capacity(params["size"][f"{role}Value"], used, reserved)
        if phase == "close" and requested > available:
            raise PositionUnconfirmedError("order exceeds the confirmed position")
        require_capacity(available, "order exceeds available position capacity")
        if phase == "open":
            require_turnover(params["size"][f"{role}Value"], reserved)

    async def admit_attempt(
        self, *, scope: ExecutionScope, client_order_id: str, account_id: str,
        request: Mapping[str, object], request_hash: str,
        reservation_price: float | None = None,
    ) -> tuple[dict, bool]:
        """The one-leg form of `admit_attempts`."""
        return (await self.admit_attempts([dict(
            scope=scope, client_order_id=client_order_id, account_id=account_id,
            request=request, request_hash=request_hash, reservation_price=reservation_price,
        )]))[0]

    async def admit_attempts(
        self, orders: list[dict], *, facts: AdmissionFacts | None = None,
        enforce_manual_portion: bool = False,
    ) -> list[tuple[dict, bool]]:
        """Commit a whole portion before either financial request can be sent.

        The portion is checked against `facts` (read here when the caller has
        none). One claim then share-locks the grant, locks the positions,
        re-reads the same facts and inserts both attempts only if their
        fingerprint is unchanged. Every grant writer locks the grant
        exclusively first. A change since the read, or a concurrent claim of
        either command identity, rolls the whole claim back and the portion is
        checked again against the new facts.
        """
        if not 1 <= len(orders) <= 2:
            raise ValueError("a portion contains one or two legs")
        if any(o["scope"] != orders[0]["scope"] for o in orders[1:]):
            raise ValueError("a portion must share one execution scope")
        identities = [(o["account_id"], _leg_position_key(o["request"]["leg"])) for o in orders]
        if len(set(identities)) != len(identities):
            raise ValueError("duplicate position in a portion")
        if len({o["client_order_id"] for o in orders}) != len(orders):
            raise ValueError("duplicate command identity in a portion")
        if len({o["request"]["phase"] for o in orders}) != 1:
            raise ValueError("a portion cannot mix opening and closing")
        scope = orders[0]["scope"]
        wanted = _json(_admission_wanted(orders, self.reverify_max_age_sec))
        pool = await get_postgres_pool()
        for _ in range(_ADMISSION_CLAIMS):
            if facts is None:
                facts = await self.admission_facts(scope, orders)
            legs = [facts.legs[o["client_order_id"]] for o in orders]
            requests = [self._check_attempt(leg, **order, enforce_manual_portion=enforce_manual_portion)
                        for leg, order in zip(legs, orders)]
            known = [leg["attempt"] for leg in legs]
            if any(row is not None for row in known):
                if not all(row is not None for row in known):
                    raise PermissionError("a portion cannot combine old and new dispatch identities")
                return [(row, False) for row in known]
            claims = [dict(client_order_id=o["client_order_id"], account_id=o["account_id"], request=request,
                           request_hash=o["request_hash"], reservation_price=o.get("reservation_price"))
                      for o, request in zip(orders, requests)]
            try:
                async with _admission_connection(pool, "guard_db_claim") as conn:
                    rows = await conn.fetch(_CLAIM_ATTEMPTS_SQL, *_admission_arguments(scope, orders),
                                            wanted, facts.fingerprint, _json(claims))
            except PostgresError as exc:
                # The claim was undone whole. Facts that changed, a deadlock or a
                # concurrent claim of one of these command identities is checked
                # again; any other database error is not admission contention.
                if (exc.sqlstate not in _ROLLED_BACK_SQLSTATES
                        and exc.constraint_name != "guard_execution_attempts_client_order_id_key"):
                    raise
                facts = None
                continue
            claimed = {row["client_order_id"]: _row_payload(row) for row in rows}
            return [(claimed[o["client_order_id"]], True) for o in orders]
        raise NotSentError("admission facts kept changing", reject_class=RejectClass.QUOTE_CHANGED)

    def _check_attempt(
        self, facts: Mapping, *, scope: ExecutionScope, client_order_id: str, account_id: str,
        request: Mapping[str, object], request_hash: str,
        reservation_price: float | None = None, enforce_manual_portion: bool = False,
    ) -> dict:
        existing = facts["attempt"]
        role, phase = request["legRole"], request["phase"]
        grant = facts["grant"]
        if grant is None or account_id != str(grant[f"{role}_account_id"]) or request["leg"] != grant[f"{role}_leg"]:
            raise PermissionError("execution request is outside the grant")
        if request.get("orderId") != scope.order_id:
            raise PermissionError("execution order identity does not match its scope")
        if request.get("authorizationId") != scope.authorization_id:
            raise PermissionError("execution confirmation identity does not match its scope")
        if existing is not None:
            if (str(existing["deal_id"]) != scope.deal_id
                    or str(existing["grant_id"]) != scope.grant_id
                    or str(existing["account_id"]) != account_id
                    or existing["request_hash"] != request_hash
                    or existing["order_id"] != scope.order_id):
                raise PermissionError("client order identity belongs to a different request")
            return dict(request)
        if phase == "open" and (scope.order_id is None or scope.authorization_id is None):
            raise PermissionError("opening requires order and confirmation identities")
        grant = dict(grant)
        if phase == "open":
            authorization = facts["authorization"]
            if authorization is None or authorization["status"] != "active":
                raise PermissionError("opening order authorization is not active")
            if not self.accepts_credentials(facts["exchange"], facts["withdrawal_disabled"], facts["credential_type"]):
                raise PermissionError("withdrawal_permission_unverified")
            grant["order_authorization"] = authorization
            grant["order_filled"] = {role: facts[f"order_filled_{role}"] for role in ("buy", "sell")}
            grant["order_turnover"] = {role: facts[f"order_turnover_{role}"] for role in ("buy", "sell")}
            grant["order_fill_unproven"] = facts["order_fill_unproven"]
        state = facts["account_state"]
        if (grant["status"] != "active"
                or state is None
                or (phase == "open" and (grant["open_sealed_at"] is not None
                    or state not in ("active", "needs_attention") or facts["halted"]))
                or (phase == "close" and state not in ("active", "closing_only", "needs_attention"))):
            raise PermissionError("execution authorization is no longer valid for dispatch")
        if phase == "open" and facts["entry_refusal"] not in (None, "account_check_required"):
            raise InstrumentOpenRestricted(facts["entry_refusal"], client_order_id)
        if phase == "open" and (state == "needs_attention" or facts["entry_refusal"] == "account_check_required"):
            # Account recovery can race preparation on another instrument.
            # Preserve its wait without weakening any grant/revocation gate.
            raise PositionUnconfirmedError('account_check_required', RejectClass.ROUTE_UNAVAILABLE)
        self._check_position_capacity(grant, request, barriers=facts, pending=facts["pending"],
                                      reservation_price=reservation_price, enforce_manual_portion=enforce_manual_portion)
        metrics = request.get("metrics")
        if isinstance(metrics, dict) and metrics["rollback"]:
            # The claim re-reads these records under the same grant and
            # position locks. The immutable allocation survives partial fills and retries.
            try:
                sources = plan_rollback(facts["rollback_records"], metrics, role, request["qty"])
                metrics = {**metrics, "sources": sources}
            except ValueError:
                # Analytics must never delay the physical risk-off order.
                metrics = {**metrics, "sources": [], "complete": False}
            request = {**request, "metrics": metrics}
        return dict(request)

    @asynccontextmanager
    async def nonce_guard(self, identity):
        """Serialize a remote signing key across Guard processes.

        The session lock survives short checkpoint commits. Reusing this
        connection for the checkpoint avoids taking a second pool slot while
        holding the first, and the checkpoint is committed before any send.
        """
        exchange, account, key = identity
        lock_key = _json(["lighter-nonce", exchange, account, key])
        pool = await get_postgres_pool()
        async with pool.acquire() as conn:
            try:
                acquired = await conn.fetchval("select pg_try_advisory_lock(hashtextextended($1, 0))", lock_key)
            except BaseException:
                # A disconnect can race asyncpg's protocol cancellation. Its
                # ordinary release may otherwise leave a closed holder busy.
                with suppress(InterfaceError):  # disconnect callback already released the proxy
                    conn.terminate()
                raise
            if not acquired:
                raise NotSentError("Lighter key is busy", reject_class=RejectClass.POSITION_PENDING)
            token = _NONCE_CONNECTION.set(conn)
            try:
                pending = await conn.fetchval(
                    """select exists(select 1 from guard_execution_attempts
                       where request #>> '{leg,exchange}'=$1
                         and state in ('dispatching','unknown')
                         and dispatch ?& array['accountIndex', 'apiKeyIndex']
                         and dispatch->>'accountIndex'=$2
                         and dispatch->>'apiKeyIndex'=$3)""",
                    exchange, str(account), str(key),
                )
                if pending:
                    raise NotSentError("Lighter key has an unresolved order", reject_class=RejectClass.POSITION_PENDING)
                yield
            finally:
                _NONCE_CONNECTION.reset(token)
                try:
                    await conn.execute("select pg_advisory_unlock(hashtextextended($1, 0))", lock_key)
                except BaseException:
                    # terminate() performs holder cleanup even when the
                    # protocol already marked this connection closed. The
                    # remaining pool can then reconnect, including at size 1.
                    with suppress(InterfaceError):
                        conn.terminate()
                    raise

    @asynccontextmanager
    async def _dispatch_connection(self):
        conn = _NONCE_CONNECTION.get()
        if conn is not None:
            yield conn
        else:
            pool = await get_postgres_pool()
            async with pool.acquire() as conn:
                yield conn

    async def checkpoint_dispatch(self, client_order_id: str, evidence: Mapping[str, object]) -> None:
        """Persist one venue identity per attempt.

        The existing attempt is the only journal. A second signature with a
        different nonce/hash can never replace the first one during recovery.
        An unbound candidate may gain cumulative fill evidence for the same ID.
        """
        encoded = _json(dict(evidence))
        async with self._dispatch_connection() as conn, conn.transaction():
            row = await conn.fetchrow(
                """update guard_execution_attempts
                   set dispatch=$2::jsonb, updated_at=now()
                   where client_order_id=$1 and state='dispatching'
                     and (dispatch is null or dispatch=$2::jsonb or (
                         dispatch ? 'candidateOrderId'
                         and dispatch - array['filledQty','avgPrice','fees']
                             = $2::jsonb - array['filledQty','avgPrice','fees']
                         and (dispatch <@ $2::jsonb
                              or (dispatch->>'filledQty')::numeric < ($2::jsonb->>'filledQty')::numeric)
                     ))
                   returning account_id,request""",
                client_order_id, encoded,
            )
            if row is not None:
                await _note_position_journal(conn, ((row["account_id"], row["request"]),))
        if row is None:
            raise RuntimeError("execution dispatch is no longer writable")

    async def begin_attempt_reconciliation(self, client_order_id: str) -> dict:
        """Make manual acknowledgement mutually exclusive with reconciliation.

        Only an unknown result needs a new reconciliation claim; a dispatching
        row already owns its venue request and can never be sent again."""
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                """
                update guard_execution_attempts
                set state = 'dispatching', updated_at = now()
                where client_order_id = $1 and state = 'unknown'
                returning *
                """,
                client_order_id,
            )
            if row is not None:
                await _note_position_journal(conn, ((row["account_id"], row["request"]),))
        if row is not None:
            return _row_payload(row)
        current = await self.get_attempt(client_order_id)
        if current is None:
            raise LookupError("execution attempt not found")
        return current

    async def finish_attempt(
        self,
        *,
        client_order_id: str,
        response: Mapping[str, object],
        unknown: bool,
        reconciling: bool = False,
    ) -> dict:
        """Merge and return durable evidence under the existing attempt lock.

        Intermediate UNKNOWN evidence must survive the next venue await, but
        cannot yet be manually acknowledged or apply the terminal ledger. Only
        the final outcome can quarantine the account.

        Recording the result is all this does. A terminal order proves nothing about the
        credentials -- a venue rejection least of all -- so an account never changes state
        here beyond the quarantine an unknown outcome earns it. Coming back to `active` is
        decided by the paths that re-verify first, and a disconnect the user asked for is
        completed by whichever of those paths runs next, or by the grant ending.
        """
        if reconciling and not unknown:
            raise ValueError("reconciliation checkpoints must remain unknown")
        pool = await get_postgres_pool()
        with timed("guard_result_commit", client_order_id=client_order_id):
            async with pool.acquire() as conn, conn.transaction():
                return await self._finish_locked(conn, client_order_id, response, unknown, reconciling)

    async def _finish_locked(
        self, conn, client_order_id: str, response: Mapping[str, object], unknown: bool, reconciling: bool,
    ) -> dict:
        # Lock the grant first, just as admission does, then the attempt.
        attempt = await conn.fetchrow(
            """with owner as materialized (
                 select g.id,g.position_ledger from live_execution_grants g
                 join guard_execution_attempts a on a.grant_id=g.id
                 where a.client_order_id=$1 for update of g
               )
               select a.state,a.account_id,a.request,a.response,owner.position_ledger
               from owner join guard_execution_attempts a on a.grant_id=owner.id
               where a.client_order_id=$1 for update of a""", client_order_id,
        )
        if attempt is None:
            raise LookupError("execution attempt not found")
        previous = _decode_json(attempt["response"])
        if attempt["state"] in ("terminal", "acknowledged"):
            return dict(previous)
        # Fees are optional execution metadata: an absent list means
        # unknown cost, never a proven zero commission.
        current = parse_result({"fees": [], **response, "unknown": unknown})
        known = parse_result({"fees": [], **previous}) if previous is not None else None
        response = result_payload(preserve_execution_evidence(known, current))
        response.pop("durableReceipt", None)  # Transport metadata is not financial evidence.
        response.pop("journalReceiptId", None)
        request = _decode_json(attempt["request"])
        response["rollbackCredit"] = rollback_credit(request.get("metrics"), response)
        unknown = response["unknown"]
        account_id = str(attempt["account_id"])
        ledger = None
        if not unknown:
            ledger = _decode_json(attempt["position_ledger"])
            if ledger is None:
                raise AuthorizationIntegrityError("authorization has no position ledger")
            _apply_ledger_result(ledger, request, response)

        # One settlement writes the attempt, the version that published it,
        # the grant inventory and the account evidence. A sibling commits
        # independently even when the other venue never answers.
        fill = _position_fill(request, response)
        state = "dispatching" if reconciling else "unknown" if unknown else "terminal"
        quarantine = unknown and not reconciling
        changed = (unknown or float(response.get("filledQty") or 0) > 0) and previous != response
        account_user = await conn.fetchval(
            f"""with position as ({_ADVANCE_POSITION_SQL}), finished as (
                  update guard_execution_attempts set state=$6,response=$7::jsonb,updated_at=now(),
                    position_version=case when $8::jsonb is null then position_version else position.version end
                  from position where client_order_id=$9 returning grant_id
                ), inventory as (
                  update live_execution_grants set position_ledger=$8::jsonb
                  from finished where id=finished.grant_id and $8::jsonb is not null
                )
                update user_exchange_accounts
                set state=case when $10 then 'needs_attention' else state end,updated_at=clock_timestamp()
                from finished
                where id=$1 and state in ('active','closing_only','needs_attention')
                  and ($11 or ($10 and state <> 'needs_attention'))
                  and (not $12 or state='needs_attention')
                returning user_id""",
            account_id, _leg_position_key(request["leg"]), fill, response.get("filledAtMs"), abs(fill),
            state, _json(response), _json(ledger) if ledger is not None else None, client_order_id,
            quarantine, changed, reconciling,
        )
        if not unknown and response.get("rejectReason") == SYMBOL_NOT_WHITELISTED:
            await conn.execute(
                """insert into guard_entry_restrictions(credential_version_id,market,symbol,reason)
                   select id,$2,$3,$4 from exchange_credential_versions where account_id=$1 and status='active'
                   on conflict (credential_version_id,market,symbol)
                   do update set reason=excluded.reason, refused_at=excluded.refused_at""",
                account_id, request["leg"]["market"], request["leg"]["rawSymbol"], SYMBOL_NOT_WHITELISTED,
            )
        if unknown and account_user is not None:
            await self._event(conn, user_id=int(account_user), event_type="account.execution_unknown",
                              resource_type="exchange_account", resource_id=account_id,
                              details={"clientOrderId": client_order_id})
        return response

    async def mark_attempts_journaled(
        self,
        *,
        deal_id: str,
        user_id: int,
        client_order_ids: tuple[str, ...],
        reviewed_revision: int | None = None,
    ) -> list[str]:
        """Confirm durable terminal results or adopted manually reviewed outcomes.

        The scope is the user's deal across all its grants: a position snapshot
        accounts for fills an earlier grant dispatched. The update is
        all-or-nothing: a mixed-scope batch cannot partially acknowledge
        another deal's result. Confirmation never changes the result's
        updated_at: publication barriers follow actual fills, not ACKs.
        """
        ids = tuple(dict.fromkeys(client_order_ids))
        if reviewed_revision is not None:
            async with _grant_lifecycle(user_id) as conn:
                # Use the same grant-first lock order as settlement. Receipt
                # IDs remain valid even if a newer review superseded this one.
                grant_id = await conn.fetchval("""select id from live_execution_grants
                    where deal_id=$1 and user_id=$2 and committed_at is not null
                    order by version desc limit 1 for update""", deal_id, user_id)
                if grant_id is None:
                    raise PermissionError("review confirmation is outside the execution scope")
                accounts = await self._mark_attempts_journaled(conn, deal_id, user_id, ids)
                await conn.execute("""update live_execution_grants g
                    set position_snapshot=jsonb_set(position_snapshot, '{journalPending}', 'false'::jsonb)
                    where id=$1 and status='revoked'
                      and position_snapshot->'revision'=to_jsonb($2::bigint)
                      and position_snapshot->'journalPending'='true'::jsonb
                      and not exists (
                        select 1 from guard_execution_attempts a where a.deal_id=g.deal_id
                          and a.journal_applied_at is null and (
                            (g.position_snapshot#>'{legs,buy,unjournaled}') ? a.client_order_id
                            or (g.position_snapshot#>'{legs,sell,unjournaled}') ? a.client_order_id
                          )
                      )""", grant_id, reviewed_revision)
                return accounts
        return await self._mark_attempts_journaled(await get_postgres_pool(), deal_id, user_id, ids)

    @staticmethod
    async def _mark_attempts_journaled(db, deal_id: str, user_id: int, ids: tuple[str, ...]) -> list[str]:
        if not ids:
            return []
        # One statement: the checks see the locked rows, and the write happens
        # only if every row passes them.
        verdict = await db.fetchrow(
            """
            with locked as (
              select
                attempt.client_order_id,
                attempt.account_id,
                attempt.state,
                attempt.journal_applied_at,
                coalesce((attempt.response ->> 'unknown')::boolean, false) as unknown,
                exists (
                  select 1 from live_execution_grants adopted
                  where adopted.deal_id = attempt.deal_id and adopted.user_id = scope.user_id
                    and coalesce((adopted.position_ledger ->> 'uncertain')::boolean, true) = false
                    and ((adopted.position_snapshot -> 'legs' -> 'buy' -> 'unjournaled') ? attempt.client_order_id
                      or (adopted.position_snapshot -> 'legs' -> 'sell' -> 'unjournaled') ? attempt.client_order_id)
                ) as snapshot_covered
              from guard_execution_attempts attempt
              -- `grant` is a reserved word in Postgres: as a table alias it
              -- is a syntax error, not a rename.
              join live_execution_grants scope
                on scope.id = attempt.grant_id
              where attempt.client_order_id = any($1::text[])
                and attempt.deal_id = $2
                and scope.deal_id = $2
                and scope.user_id = $3
              for update of attempt
            ), verdict as (
              select
                count(*) = cardinality($1::text[]) as in_scope,
                coalesce(bool_and(not (state = 'acknowledged' and unknown
                                       and journal_applied_at is null and not snapshot_covered)), true) as reviewed,
                coalesce(bool_and(state = 'acknowledged' or (state = 'terminal' and not unknown)), true) as known
              from locked
            ), applied as (
              update guard_execution_attempts attempt
              set journal_applied_at = now()
              from locked, verdict
              where attempt.client_order_id = locked.client_order_id
                and attempt.journal_applied_at is null
                and verdict.in_scope and verdict.reviewed and verdict.known
            )
            select
              verdict.*,
              array(
                select account.id from user_exchange_accounts account
                where account.id in (select account_id from locked)
                  and account.state = 'needs_attention'
              ) as attention
            from verdict
            """,
            list(ids),
            deal_id,
            int(user_id),
        )
        if not verdict["in_scope"]:
            raise PermissionError("journal confirmation is outside the execution scope")
        if not verdict["reviewed"]:
            raise PermissionError("a reviewed unknown attempt requires an adopted position snapshot")
        if not verdict["known"]:
            raise PermissionError("only known terminal results or manually reviewed attempts can be journal-confirmed")
        return [str(account_id) for account_id in verdict["attention"]]

    async def attempt_totals(
        self, *, deal_id: str, phase: str, leg_role: str, grant_id: str | None = None,
        order_id: str | None = None,
    ) -> dict:
        pool = await get_postgres_pool()
        return await self._attempt_totals(pool, deal_id=deal_id, phase=phase,
                                          leg_role=leg_role, grant_id=grant_id, order_id=order_id)

    async def _attempt_totals(self, conn, *, deal_id: str, phase: str,
                              leg_role: str, grant_id: str | None = None, order_id: str | None = None) -> dict:
        """Aggregate validated evidence in SQL; never transfer lifetime JSON."""
        try:
            row = await conn.fetchrow(
                """with decoded as (
                  select state, request, coalesce(response,'{}'::jsonb) as response,
                    (request->>'qty')::double precision as requested,
                    (request->>'plannedPrice')::double precision as planned,
                    coalesce(nullif(response->>'filledQty',''),'0')::double precision as filled,
                    (response->>'avgPrice')::double precision as average
                  from guard_execution_attempts
                  where deal_id=$1 and request->>'phase'=$2 and request->>'legRole'=$3
                    and ($4::varchar is null or grant_id=$4)
                    and ($5::varchar is null or order_id=$5)
                ), validated as (
                  select *, (
                    jsonb_typeof(request)='object' and jsonb_typeof(response)='object'
                    and state in ('dispatching','terminal','unknown','acknowledged')
                    and jsonb_typeof(request->'qty') in ('number','string')
                    and jsonb_typeof(request->'plannedPrice') in ('number','string')
                    and requested>0 and requested<'Infinity'::double precision
                    and planned>0 and planned<'Infinity'::double precision
                    and (state='dispatching' or (
                      coalesce(jsonb_typeof(response->'filledQty'),'null') in ('number','string','null')
                      and filled>=0 and filled<'Infinity'::double precision
                      and (not response ? 'allowsOverfill' or jsonb_typeof(response->'allowsOverfill')='boolean')
                      and (filled<=requested*(1+1e-9)+1e-12 or response->'allowsOverfill'='true'::jsonb)
                      and coalesce(jsonb_typeof(response->'avgPrice'),'null') in ('number','string','null')
                      and (filled=0 or state='unknown'
                        or (state='acknowledged' and response->'unknown'='true'::jsonb)
                        or (average>0 and average<'Infinity'::double precision))
                    ))
                  ) as valid,
                  case when average>0 and average<'Infinity'::double precision then average else planned end as price
                  from decoded
                )
                select coalesce(bool_and(valid is true),true) as valid,
                  coalesce(sum(case when state='dispatching' then 0 else filled end),0) as filled_qty,
                  coalesce(sum(case when state='dispatching' then 0 else filled*price end),0) as filled_notional,
                  coalesce(sum(case when state='dispatching' then requested
                    when state='unknown' then greatest(requested-filled,0) else 0 end),0) as pending_qty,
                  coalesce(sum(case when state='dispatching' then requested*planned
                    when state='unknown' then greatest(requested-filled,0)*planned else 0 end),0) as pending_notional
                from validated""",
                deal_id, phase, leg_role, grant_id, order_id,
            )
            if row["valid"] is not True:
                raise ValueError("invalid execution evidence")
            result = dict(zip(("filledQty", "filledNotional", "inFlightQty", "inFlightNotional"),
                              (float(row[name]) for name in ("filled_qty", "filled_notional", "pending_qty", "pending_notional"))))
            if not all(math.isfinite(value) and value >= 0 for value in result.values()):
                raise ValueError("invalid execution totals")
            return result
        except (DataError, KeyError, TypeError, ValueError) as exc:
            raise AuthorizationIntegrityError("execution attempt accounting is malformed") from exc

    async def detached_positions(self, scope: ExecutionScope) -> set[str]:
        """Require a fresh baseline until venue proof or a new owner settles it.

        Only a venue-flat proof covers the whole position. A ledger close can
        supersede a detach only if its grant was committed after that detach.
        """
        pool = await get_postgres_pool()
        detached = set()
        for role, account_id, leg in (("buy", scope.buy_account_id, scope.buy_leg),
                                      ("sell", scope.sell_account_id, scope.sell_leg)):
            needs_import = await pool.fetchval(f"""
                with releases as (
                    select e.id, g.id as grant_id, e.details->>'reason' as reason,
                           e.details #>> array['positions',owned.role,'signedQty'] as qty
                    from guard_security_events e
                    join live_execution_grants g on g.id=e.resource_id
                    cross join lateral (values
                        ('buy',g.buy_account_id,g.buy_leg),
                        ('sell',g.sell_account_id,g.sell_leg)) owned(role,account_id,leg)
                    where e.user_id=$1 and e.event_type='grant.closed'
                      and owned.account_id=$2 and {_POSITION_KEY_SQL.format(leg='owned.leg')}=$3
                ), last_detach as (
                    select max(id) as id from releases
                    where reason='detached' and coalesce(qty::numeric <> 0, true)
                )
                select exists (
                    select 1 from last_detach d
                    where d.id is not null and not exists (
                        select 1 from releases r where r.id>d.id and (
                            r.reason='flat' or ((r.reason='dust' or r.reason is null) and exists (
                                select 1 from guard_security_events c
                                where c.user_id=$1 and c.event_type='grant.committed'
                                  and c.resource_id=r.grant_id and c.id>d.id
                            ))
                        )
                    )
                )""", scope.user_id, account_id, leg.position_key)
            if needs_import:
                detached.add(role)
        return detached

    async def position_state(self, *, account_id: str, leg: LegKey, include_bot_qty: bool = False,
                             include_unpublished_orders: bool = False) -> dict:
        """What the bot's own orders explain about one account position.

        ``botQty`` is the signed sum of known bot fills, needed by ADL or when
        a venue baseline is absent. Otherwise only unresolved attempts matter.
        ``lowSlack``/``highSlack`` bound how far unresolved orders may still
        move the venue down/up. ``version`` is the position journal version:
        any order change moves it. ``unpublished`` is the signed sum of known
        bot fills no venue read has shown yet, the last of them ``unpublishedAge``
        seconds ago, on top of the last ``confirmed`` venue position. Without
        one, a native read must establish the physical account baseline.
        ``confirmedTimeMs`` keeps the greatest proven exchange-time boundary,
        including known fill time after publication, across restarts and reads
        without timestamps.
        Callers that prove fills from private position frames can also request the
        identifiers and sizes of the unpublished orders.
        """
        position_key_sql = _POSITION_KEY_SQL.format(leg="(request -> 'leg')")
        pool = await get_postgres_pool()
        row = await pool.fetchrow(
            f"""
            with position as materialized (
              select journal.*, $3::boolean or journal.confirmed is null as need_bot_qty
              from (values ($1::varchar, $2::text)) wanted(account_id, position_key)
              left join guard_position_journal journal using (account_id, position_key)
            ), relevant as (
              -- Mutually exclusive scans let Postgres use a pending-only index.
              select state, request, response from guard_execution_attempts
              where (select need_bot_qty from position)
                and account_id = $1 and {position_key_sql} = $2
              union all
              select state, request, response from guard_execution_attempts
              where not (select need_bot_qty from position)
                and account_id = $1 and {position_key_sql} = $2
                and state in ('dispatching', 'unknown')
            ), attempts as (
              select
                state,
                request ->> 'side' as side,
                (request ->> 'qty')::numeric as requested,
                greatest(coalesce((response->>'filledQty')::numeric,0) - case
                  when request->'leg'->>'market'<>'perp' and request->>'side'='buy'
                  then coalesce((select sum((fee->>'amount')::numeric)
                    from jsonb_array_elements(response->'fees') fee
                    where upper(fee->>'coin')=upper(request->'leg'->>'baseAsset')),0)
                  else 0 end,0) as filled
              from relevant
            ), classified as (
              select
                side, state,
                case when state = 'dispatching' then 0 else filled end as filled,
                case
                  when state = 'dispatching' then requested
                  when state = 'unknown' then greatest(requested - filled, 0)
                  else 0
                end as unresolved
              from attempts
            ), activity as (
              select
              coalesce(sum(case when side = 'buy' then filled else -filled end), 0) as bot_qty,
              coalesce(bool_or(unresolved > 0 or state = 'unknown'), false) as unresolved,
                coalesce(sum(case when side = 'sell' then unresolved else 0 end), 0) as low_slack,
                coalesce(sum(case when side = 'buy' then unresolved else 0 end), 0) as high_slack
              from classified
            )
            select
              case when journal.need_bot_qty then activity.bot_qty end as bot_qty,
              activity.unresolved, activity.low_slack, activity.high_slack,
              coalesce(journal.version, 0) as version,
              journal.confirmed,
              journal.confirmed_time_ms,
              coalesce(journal.unpublished, 0) as unpublished,
              coalesce(journal.unpublished_gross, 0) as unpublished_gross,
              journal.unpublished_time_ms,
              case when $4 and journal.confirmed is not null and journal.unpublished_since is not null then (
                select jsonb_agg(jsonb_build_array(a.client_order_id, a.request #>> '{{leg,rawSymbol}}',
                    a.response ->> 'exchangeOrderId', a.response -> 'filledQty'))
                from guard_execution_attempts a
                where a.account_id=$1 and {position_key_sql}=$2
                  and a.position_version>journal.published_version
                  and a.state in ('terminal', 'acknowledged')
                  and (a.response->>'filledQty')::numeric>0
              ) end as unpublished_orders,
              extract(epoch from now() - journal.unpublished_since) as unpublished_age
            from activity cross join position journal
            """,
            account_id,
            leg.position_key,
            include_bot_qty,
            include_unpublished_orders,
        )
        state = {
            "version": int(row["version"]),
            "botQty": float(row["bot_qty"]) if row["bot_qty"] is not None else None,
            "lowSlack": float(row["low_slack"]),
            "highSlack": float(row["high_slack"]),
            "confirmed": float(row["confirmed"]) if row["confirmed"] is not None else None,
            "confirmedTimeMs": row["confirmed_time_ms"],
            "unpublished": float(row["unpublished"]),
            "unpublishedAge": float(row["unpublished_age"]) if row["unpublished_age"] is not None else None,
            "unpublishedGross": float(row["unpublished_gross"]),
            "unpublishedTimeMs": row["unpublished_time_ms"],
            "unresolved": bool(row["unresolved"]),
        }
        if (orders := row["unpublished_orders"]) is not None:
            state["unpublishedOrders"] = _decode_json(orders)
        return state

    async def confirm_position(
        self, *, account_id: str, leg: LegKey, version: int, signed_qty: float, published: bool,
        source_time_ms: int | None = None,
    ) -> int | None:
        """CAS a settled read; accepting it also invalidates older readers.

        One statement: every attempt change moves the version under the row
        lock, and the update waits for that lock, so no order slips between
        the checks and the write.
        """
        pool = await get_postgres_pool()
        unresolved = f"""exists(select 1 from guard_execution_attempts
            where account_id=$1 and {_POSITION_KEY_SQL.format(leg="(request -> 'leg')")}=$2
              and state in ('dispatching','unknown'))"""
        return await pool.fetchval(
            f"""with confirmed as (
                  update guard_position_journal set
                    version=version+1, confirmed=$4,
                    published_version=case when $5 then version else published_version end,
                    confirmed_time_ms=greatest(confirmed_time_ms, $6::bigint,
                        case when $5 then unpublished_time_ms end),
                    unpublished=case when $5 then 0 else unpublished end,
                    unpublished_gross=case when $5 then 0 else unpublished_gross end,
                    unpublished_since=case when $5 then null else unpublished_since end,
                    unpublished_time_ms=case when $5 then null else unpublished_time_ms end
                  where account_id=$1 and position_key=$2 and version=$3
                    and ($5 or unpublished_since is null)
                    and ($6::bigint is null or $6 >= coalesce(greatest(confirmed_time_ms,
                        case when $5 then unpublished_time_ms end), $6))
                    and not {unresolved}
                  returning version
                ), baseline as (
                  -- The first venue read of a position creates its journal row.
                  insert into guard_position_journal(account_id, position_key, version, confirmed, confirmed_time_ms)
                  select $1, $2, 1, $4, $6
                  where $3 = 0 and not exists(select from confirmed) and not {unresolved}
                  on conflict do nothing
                  returning version
                )
                select version from confirmed union all select version from baseline""",
            account_id, leg.position_key, int(version), Decimal(str(signed_qty)), published, source_time_ms,
        )

    async def has_live_deal(self, *, user_id: int, leg: LegKey) -> bool:
        """Whether a live deal of the user may still trade this leg.

        A deal holds an active grant from its start until it finishes, so this
        covers a deal waiting for its entry, opening, closing and repeating.
        """
        pool = await get_postgres_pool()
        return bool(
            await pool.fetchval(
                """
                select exists (
                  select 1
                  from live_execution_grants
                  where user_id = $1
                    and status = 'active'
                    and (
                      (buy_leg ->> 'exchange' = $2 and buy_leg ->> 'market' = $3 and buy_leg ->> 'rawSymbol' = $4)
                      or (sell_leg ->> 'exchange' = $2 and sell_leg ->> 'market' = $3 and sell_leg ->> 'rawSymbol' = $4)
                    )
                )
                """,
                int(user_id),
                leg.exchange,
                leg.market,
                leg.raw_symbol,
            )
        )

    async def exchange_accounts(self, *, user_id: int, exchange: str) -> list[dict]:
        """Every connected account of the user on one exchange, broken keys included."""
        pool = await get_postgres_pool()
        rows = await pool.fetch(
            """
            select id, state, verification
            from user_exchange_accounts
            where user_id = $1
              and exchange = $2
              and state in ('active', 'closing_only', 'needs_attention')
            order by created_at, id
            """,
            int(user_id),
            exchange,
        )
        return [_row_payload(row) for row in rows]

    @staticmethod
    async def require_idle_position(scope: ExecutionScope, roles: Iterable[str]) -> None:
        """Only owned open legs with no armed entry or unresolved send can change."""
        async with _grant_lifecycle(scope.user_id) as conn:
            row = await conn.fetchrow("""select buy_account_id, sell_account_id, position_ledger
                from live_execution_grants
                where id=$1 and deal_id=$2 and user_id=$3 and status='active' for update""",
                scope.grant_id, scope.deal_id, scope.user_id)
            if row is None:
                raise GuardPublicError("position_check_required")
            if (str(row["buy_account_id"]), str(row["sell_account_id"])) != (scope.buy_account_id, scope.sell_account_id):
                raise PermissionError("position accounts differ")
            ledger = _decode_json(row["position_ledger"])
            require_confirmed_position_ledger(ledger)
            if any(ledger[role]["qty"] <= 0 for role in roles):
                raise GuardPublicError("position_check_required")
            if await conn.fetchval(f"""select exists(select 1 from live_order_authorizations a
                    where a.deal_id=$1 and {_CURRENT_OPEN_ORDER_SQL})""", scope.deal_id):
                raise GuardPublicError("open_in_progress")
            if await conn.fetchval(f"""select exists(select 1 from guard_execution_attempts x
                    where x.deal_id=$1 and {_PENDING_EXECUTION_SQL})""", scope.deal_id):
                raise GuardPublicError("position_refresh_busy")

    async def record_margin_change(self, scope: ExecutionScope, changes: Mapping[str, int],
                                    facts: Mapping[str, object], *, finished: bool) -> None:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn:
            await self._event(
                conn, user_id=scope.user_id,
                event_type="position.leverage_checked" if finished else "position.leverage_requested",
                resource_type="live_execution_grant", resource_id=scope.grant_id,
                details=dict(dealId=scope.deal_id, requested=dict(changes),
                             observed=dict(facts["margin"]), errors=list(facts["errors"])))

    async def has_unresolved_attempts(self, *, deal_id: str, conn=None) -> bool:
        """Check both legs, including UNKNOWN even when its reported fill is full."""
        db = conn if conn is not None else await get_postgres_pool()
        return bool(
            await db.fetchval(
                """
                select exists (
                  select 1
                  from guard_execution_attempts
                  where deal_id = $1
                    and state in ('dispatching', 'unknown')
                )
                """,
                deal_id,
            )
        )

    async def market_legs(self, user_id: int | None, *, connection=None) -> list[dict]:
        """Keep prices for executable grants and the latest recorded exposure.

        Keep independent prices available for positions the owner can close locally.
        """
        pool = connection if connection is not None else await get_postgres_pool()
        rows = await pool.fetch("""with latest as (
                select distinct on(deal_id) deal_id,status,buy_leg,sell_leg,position_ledger
                from live_execution_grants where ($1::bigint is null or user_id=$1) and committed_at is not null
                order by deal_id,version desc
            ) select buy_leg,sell_leg from live_execution_grants
                where ($1::bigint is null or user_id=$1) and status in ('pending','claimed','active')
            union select buy_leg,sell_leg from latest g
                where g.status<>'closed' and (coalesce((position_ledger->>'uncertain')::boolean,true)
                    or position_ledger#>>'{buy,qty}' is null
                    or position_ledger#>>'{sell,qty}' is null
                    or (position_ledger#>>'{buy,qty}')::numeric<>0
                    or (position_ledger#>>'{sell,qty}')::numeric<>0
                    or exists(select 1 from guard_execution_attempts a where a.deal_id=g.deal_id
                        and a.state in ('dispatching','unknown')))""", user_id)
        return [_decode_json(leg) for row in rows for leg in row]

    async def recoverable_deal_ids(self, *, user_id: int | None = None) -> list[str]:
        """List deals that still need execution recovery."""
        pool = await get_postgres_pool()
        rows = await pool.fetch(_RECOVERABLE_DEALS_SQL + " order by deal_id", user_id)
        return [str(row["deal_id"]) for row in rows]

    async def recovery_deals(self, active_grants: list[tuple[int, str]], *, include_recovery: bool = True) -> dict[str, list[str]]:
        pool = await get_postgres_pool()
        stopped = []
        if active_grants:
            owners, grants = zip(*active_grants)
            stopped = await pool.fetch(f"""select g.id
                from unnest($1::bigint[], $2::varchar[]) active(user_id, grant_id)
                join live_execution_grants g on g.id=active.grant_id and g.user_id=active.user_id
                where {_ACCOUNT_DISCONNECT_SQL.format(grant='g')}""", owners, grants)
        rows = []
        if include_recovery:
            rows = await pool.fetch(f"""with recoverable as ({_RECOVERABLE_DEALS_SQL})
                select deal_id, coalesce((select status='revoked'
                       and position_snapshot->'journalPending'='true'::jsonb
                       and position_snapshot#>'{{legs,buy,signedQty}}'='0'::jsonb
                       and position_snapshot#>'{{legs,sell,signedQty}}'='0'::jsonb
                    from live_execution_grants g where g.deal_id=r.deal_id and g.committed_at is not null
                    order by g.version desc limit 1), false) as flat_review
                from recoverable r order by deal_id""", None)
        return {"dealIds": [str(row["deal_id"]) for row in rows],
                "flatReviewDealIds": [str(row["deal_id"]) for row in rows if row["flat_review"]],
                "managementStoppedGrantIds": [str(row["id"]) for row in stopped]}

    async def recoverable_markets(self, user_id: int, *, connection) -> set[tuple[str, str]]:
        """Markets required to resume or finish this owner's journal."""
        rows = await connection.fetch(f"""
            with recoverable as ({_RECOVERABLE_DEALS_SQL})
            select distinct leg->>'exchange' as exchange, leg->>'market' as market
            from recoverable r join live_execution_grants g on g.deal_id = r.deal_id
            cross join lateral (values (g.buy_leg), (g.sell_leg)) legs(leg)
            where g.user_id = $1
        """, user_id)
        return {(row["exchange"], row["market"]) for row in rows}

    async def has_account_credentials(self, user_id: int) -> bool:
        return await (await get_postgres_pool()).fetchval("""select exists(
            select 1 from user_exchange_accounts a join exchange_credential_versions v on v.account_id=a.id
            where a.user_id=$1 and v.encrypted_payload is not null)""", user_id)

    async def is_halted(self) -> bool:
        pool = await get_postgres_pool()
        return await pool.fetchval(
            "select coalesce((select halted from guard_runtime_state where singleton),true)") is not False

    async def set_global_halted(self, *, user_id: int, halted: bool) -> None:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            updated = await conn.fetchval("update guard_runtime_state set halted=$1,updated_at=now() where singleton returning halted", halted)
            if updated is None:
                raise RuntimeError("Execution Guard runtime state is missing")
            await self._event(conn, user_id=user_id, event_type="global_halt.changed",
                resource_type="execution_guard", resource_id="global", details={"halted": halted})

    # ---- local owner journal ----

    async def owner_approved(self, scope: ExecutionScope) -> bool:
        pool = await get_postgres_pool()
        row = await pool.fetchrow(f"""select a.status,a.start_before,{_CURRENT_OPEN_ORDER_SQL} as is_current,
            g.owner_approved_at is not null and ($4::text is null or a.owner_approved_at is not null) as approved
            from live_execution_grants g left join live_order_authorizations a
              on a.id=$4 and a.root_grant_id=g.id and a.user_id=$1 and a.order_id=$5
            where g.user_id=$1 and g.deal_id=$2 and g.id=$3
              and (g.status='active' or g.status in ('pending','claimed') and g.start_before>now())
              and ($4::text is null or a.status='active' or a.status in ('pending','claimed') and a.start_before>now())""",
            scope.user_id, scope.deal_id, scope.grant_id, scope.authorization_id, scope.order_id)
        if row is None:
            raise PermissionError("execution authorization is no longer available for owner confirmation")
        _require_current_proposal(row)
        return row["approved"]

    @asynccontextmanager
    async def _owner_approval(self, user_id: int):
        """Order manual and automatic decisions with disconnects and limit changes."""
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            owner = await conn.fetchrow("""select user_id,engine_enabled,approval_limit_usd,approval_max_leverage
                from executor_owner where singleton and user_id=$1 for update""", user_id)
            if owner is None:
                raise PermissionError("approval does not belong to this owner")
            if not owner["engine_enabled"] or not command_is_current():
                raise GuardPublicError("executor_confirmation_unavailable")
            yield conn, owner
            # A disconnect while waiting on the journal invalidates the whole decision.
            if not command_is_current():
                raise GuardPublicError("executor_confirmation_unavailable")

    async def auto_approve(self, *, user_id: int, identifier: str) -> bool:
        """Approve what the owner already allows; True once the confirmation is approved.

        A narrower edit inherits approval. Broader edits always require a tap.
        New orders can use the owner's limits while Spreadex is enabled:
        a one-time USD opening that keeps all approved openings within the
        total and the openings approved within a day within three totals, with
        every perp leg at or below the leverage limit. Position management
        cannot open anything.
        """
        async with self._owner_approval(user_id) as (conn, owner):
            order = await conn.fetchrow("""select a.deal_id,a.order_id,a.root_grant_id,a.open_params,a.owner_approved_at,
                a.status,a.committed_at,a.start_before,
                a.id<>a.order_id as is_revision,g.buy_leg,g.sell_leg from live_order_authorizations a
                join live_execution_grants g on g.id=a.root_grant_id
                where a.id=$1 and a.user_id=$2""", identifier, user_id)
            candidate = order if order is not None else await conn.fetchrow("""
                select null as order_id,false as is_revision,open_params,owner_approved_at,status,committed_at,start_before
                from live_execution_grants where id=$1 and user_id=$2""", identifier, user_id)
            if candidate is None:
                raise PermissionError("approval does not belong to this owner")
            # Telegram may have declined the request since the site's replay read.
            _check_confirmation_lifetime(candidate)
            if candidate["owner_approved_at"] is not None:
                return True
            if candidate["is_revision"]:
                return await self._inherit_narrowing(conn, root=candidate["root_grant_id"], user_id=user_id,
                                                     identifier=identifier)
            allowed, _ = await self.opening_approval(owner, candidate, connection=conn)
            return allowed and await self._approve(conn, user_id=user_id, identifier=identifier)

    async def _inherit_narrowing(self, conn, *, root: str, user_id: int, identifier: str) -> bool:
        if not await conn.fetchval("""select true from live_execution_grants
            where id=$1 and user_id=$2 and status='active' and open_sealed_at is null for update""", root, user_id):
            return False
        candidate = await conn.fetchrow("""select * from live_order_authorizations
            where id=$1 and user_id=$2 and owner_approved_at is null
              and status=case when is_policy_edit then 'claimed' else 'pending' end
              and start_before>now() for update""", identifier, user_id)
        if candidate is None:
            return False
        trigger = await self._inherited_trigger(conn, user_id, candidate)
        if trigger is None:
            return False
        await conn.execute("""update live_order_authorizations
            set owner_approved_at=now(), inherited_trigger_pct=$2 where id=$1""", identifier, trigger)
        return True

    @staticmethod
    async def _inherited_trigger(conn, user_id: int, candidate) -> float | None:
        approved = await conn.fetchrow("""select open_params,open_target,allowance_base,inherited_trigger_pct
            from live_order_authorizations
            where root_grant_id=$1 and user_id=$2 and order_id=$3 and owner_approved_at is not null
              and status='active' and id=$4""",
            candidate["root_grant_id"], user_id, candidate["order_id"], candidate["previous_authorization_id"])
        if approved is None:
            return None
        approved = _row_payload(approved)
        if approved["inherited_trigger_pct"] is not None:
            approved["open_params"]["triggerSpreadPct"] = approved["inherited_trigger_pct"]
        return approved["open_params"]["triggerSpreadPct"] if narrows_order(_row_payload(candidate), approved) else None

    @staticmethod
    async def _owner_exposure(conn, user_id: int, *, excluding: tuple[str, str] | None = None) -> dict:
        """Live deals, the USD size of every approved opening still bound to one,
        and of every opening approved within the last day.

        Each order counts with its largest approved confirmation: toward the
        total until its deal ends, so finishing an entry does not make room for
        another position, and toward the day. Narrowing an order frees neither.
        """
        row = await conn.fetchrow("""with approved as (
                select a.deal_id, a.order_id, a.owner_approved_at,
                       greatest((a.open_params#>>'{size,buyValue}')::numeric,
                                (a.open_params#>>'{size,sellValue}')::numeric) as amount,
                       (a.status in ('claimed','active','sealed') or a.status='pending' and a.start_before>now())
                         and exists(select 1 from live_execution_grants g where g.deal_id=a.deal_id
                                    and g.status in ('pending','claimed','active')) as live
                from live_order_authorizations a
                where a.user_id=$1 and a.owner_approved_at is not null
                  and a.open_params#>>'{size,unit}'='usd'
                  and ($2::text is null or (a.deal_id,a.order_id) <> ($2,$3))
            ), orders as (
                select max(amount) filter (where live) as live,
                       max(amount) filter (where owner_approved_at>now()-interval '1 day') as day
                from approved group by deal_id, order_id
            )
            select (select count(*) from live_execution_grants where user_id=$1 and status='active') as deals,
                   coalesce(sum(live),0) as usd, coalesce(sum(day),0) as day_usd
            from orders""",
            user_id, *(excluding or (None, None)))
        return dict(row)

    async def owner_exposure(self, *, user_id: int) -> dict:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn:
            return await self._owner_exposure(conn, user_id)

    async def opening_approval(self, owner: Mapping, row: Mapping, *, connection=None) -> tuple[bool, Decimal | None]:
        """Return automatic eligibility and the daily cap only when it alone requires confirmation.

        Approval uses the locked transaction. Telegram only previews the decision.
        """
        limit = owner["approval_limit_usd"]
        if row.get("is_revision"):
            db = connection if connection is not None else await get_postgres_pool()
            trigger = await self._inherited_trigger(db, owner["user_id"], row)
            return trigger is not None, None
        # Only opening orders use limits. Connecting an existing position requires the owner's tap.
        if limit is None or row["order_id"] is None:
            return False, None
        params = _decode_json(row["open_params"])
        size, margin = params["size"], params.get("margin") or {}
        if params["budget"] != "cumulative" or size["unit"] != "usd":
            return False, None
        for role in ("buy", "sell"):
            if _decode_json(row[f"{role}_leg"])["market"] == "perp":
                if role not in margin or margin[role]["leverage"] > owner["approval_max_leverage"]:
                    return False, None
        amount = max(Decimal(str(size["buyValue"])), Decimal(str(size["sellValue"])))
        if amount > limit:
            return False, None
        db = connection if connection is not None else await get_postgres_pool()
        exposure = await self._owner_exposure(db, owner["user_id"], excluding=(row["deal_id"], row["order_id"]))
        if exposure["usd"] + amount > limit:
            return False, None
        cap = limit * AUTO_APPROVAL_DAILY_LIMITS
        if exposure["day_usd"] + amount > cap:
            return False, cap
        return True, None

    async def pending_owner_approvals(self, *, user_id: int):
        pool = await get_postgres_pool()
        rows = await pool.fetch(f"""with eligible_orders as (
            select a.id,a.root_grant_id,a.deal_id,a.order_id,a.open_params,a.open_target,a.allowance_base,
                   a.id<>a.order_id as is_revision,a.status='active' as is_active,a.previous_authorization_id
            from live_order_authorizations a
            where a.user_id=$1 and a.owner_approved_at is null and {_CURRENT_OPEN_ORDER_SQL}
            ), pending as (
            select a.id,a.deal_id,a.order_id,g.buy_leg,g.sell_leg,a.open_params,a.open_target,g.anchor,a.allowance_base,
              g.buy_account_id,g.sell_account_id,a.is_revision,a.is_active,a.root_grant_id,a.previous_authorization_id
            from eligible_orders a join live_execution_grants g on g.id=a.root_grant_id
            union all select g.id,g.deal_id,null,g.buy_leg,g.sell_leg,g.open_params,g.open_target,g.anchor,null::jsonb,
              g.buy_account_id,g.sell_account_id,false,g.status='active',g.id,null
            from live_execution_grants g where g.user_id=$1 and g.status in ('pending','active')
              and g.owner_approved_at is null and (g.status='active' or g.start_before>now())
              and not exists(select 1 from eligible_orders a where a.root_grant_id=g.id)
            ) select pending.*,buy.label as buy_account_label,sell.label as sell_account_label
            from pending
            join user_exchange_accounts buy on buy.id=pending.buy_account_id and buy.user_id=$1
            join user_exchange_accounts sell on sell.id=pending.sell_account_id and sell.user_id=$1
            order by pending.id""", user_id)
        return [_row_payload(row) for row in rows]

    async def approve_owner_grant(self, *, user_id: int, identifier: str):
        async with self._owner_approval(user_id) as (conn, _):
            if not await self._approve(conn, user_id=user_id, identifier=identifier):
                raise PermissionError("approval expired or superseded")
        return dict(approved=True, id=identifier)

    @staticmethod
    async def _lock_proposal(conn, user_id: int, identifier: str):
        if not isinstance(identifier, str) or len(identifier) != 32:
            raise ValueError("invalid approval identity")
        root = await conn.fetchval("select root_grant_id from live_order_authorizations where id=$1 and user_id=$2",
                                   identifier, user_id)
        row = await conn.fetchrow("""select id,open_params from live_execution_grants
            where id=$1 and user_id=$2 and (status='active' or status in ('pending','claimed') and start_before>now())
            for update""", root or identifier, user_id)
        return root, row

    async def reject_owner_grant(self, *, user_id: int, identifier: str) -> None:
        """Reject only the pending proposal. A live deal keeps its current terms."""
        async with self._owner_approval(user_id) as (conn, _):
            root, grant = await self._lock_proposal(conn, user_id, identifier)
            if grant is None:
                raise PermissionError("approval expired or superseded")
            if root is not None:
                changed = await conn.fetchval(f"""update live_order_authorizations a
                    set status='revoked',updated_at=now()
                    where a.id=$1 and a.user_id=$2 and a.root_grant_id=$3
                      and a.owner_approved_at is null and a.committed_at is null
                      and a.status in ('pending','claimed') and {_CURRENT_OPEN_ORDER_SQL}
                    returning true""", identifier, user_id, root)
                if not changed:
                    raise PermissionError("approval expired or superseded")
            # For an initial opening the grant and order share an ID. An
            # imported position has only a grant. Edits and add-ons have their own ID.
            if grant["id"] == identifier:
                # A revoked grant permanently stops position refresh. Declining
                # one refresh must still allow a new request with its own ID.
                changed = await conn.fetchval("""update live_execution_grants
                    set status=case when version>1 and open_params is null then 'expired' else 'revoked' end,
                        ended_at=now()
                    where id=$1 and user_id=$2 and status in ('pending','claimed')
                      and owner_approved_at is null and committed_at is null and start_before>statement_timestamp()
                    returning true""", identifier, user_id)
                if not changed:
                    raise PermissionError("approval expired or superseded")
            await self._event(conn, user_id=user_id, event_type="owner.proposal_rejected",
                              resource_type="live_order_authorization" if root else "live_execution_grant",
                              resource_id=identifier)

    async def _approve(self, conn, *, user_id: int, identifier: str) -> bool:
        """Record the owner's approval of a current confirmation and its position."""
        root, row = await self._lock_proposal(conn, user_id, identifier)
        if row is None:
            return False
        if root is not None:
            approved = await conn.fetchval(f"""update live_order_authorizations a
                set owner_approved_at=coalesce(owner_approved_at,now())
                where a.id=$1 and a.user_id=$2 and {_CURRENT_OPEN_ORDER_SQL}
                returning open_params""", identifier, user_id)
            if approved is None:
                return False
            if row["open_params"] is None:
                await conn.execute("update live_execution_grants set open_params=$2::jsonb where id=$1",
                                   root, approved)
        await conn.execute("""update live_execution_grants
            set owner_approved_at=coalesce(owner_approved_at,now()) where id=$1""", root or identifier)
        return True

    async def pair_owner_chat(self, *, user_id: int, chat_id: int, code: str, language: str):
        if type(chat_id) is not int or chat_id <= 0 or not isinstance(code, str):
            return False
        pool = await get_postgres_pool()
        row = await pool.fetchrow("select pairing_hash,telegram_chat_id from executor_owner where singleton and user_id=$1", user_id)
        if row is None or row["telegram_chat_id"] is not None or not secrets.compare_digest(
                row["pairing_hash"], hashlib.sha256(code.encode()).hexdigest()):
            return False
        return await pool.fetchval("""update executor_owner set telegram_chat_id=$1,pairing_hash=$2,language=$5
            where singleton and user_id=$4 and telegram_chat_id is null and pairing_hash=$3 returning true""",
            chat_id, hashlib.sha256(secrets.token_bytes(32)).hexdigest(), row["pairing_hash"], user_id,
            language) is True

    async def owner_state(self, *, connection=None) -> dict | None:
        pool = connection if connection is not None else await get_postgres_pool()
        row = await pool.fetchrow("""select user_id,telegram_chat_id,telegram_offset,engine_enabled,
            approval_limit_usd,approval_max_leverage,language from executor_owner where singleton""")
        return dict(row) if row is not None else None

    async def set_owner_language(self, *, user_id: int, language: str) -> None:
        pool = await get_postgres_pool()
        if not await pool.fetchval("update executor_owner set language=$2 where singleton and user_id=$1 returning true",
                                   user_id, language):
            raise PermissionError("executor owner not found")

    async def set_engine_enabled(self, *, user_id: int, enabled: bool) -> None:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            if not await conn.fetchval("""update executor_owner set engine_enabled=$2
                    where singleton and user_id=$1 returning true""", user_id, bool(enabled)):
                raise PermissionError("executor owner not found")
            await self._event(conn, user_id=user_id, event_type="owner.engine_changed", resource_type="user",
                              resource_id=str(user_id), details={"enabled": bool(enabled)})

    async def set_approval_limits(self, *, user_id: int, limit_usd: Decimal | None, max_leverage: int | None) -> None:
        """Approve future openings within these limits; None asks for every one."""
        if (limit_usd is None) != (max_leverage is None) or limit_usd is not None and not (
                limit_usd.is_finite() and limit_usd > 0 and type(max_leverage) is int
                and 1 <= max_leverage <= LEVERAGE_MAX):
            raise ValueError("invalid approval limits")
        pool = await get_postgres_pool()
        async with pool.acquire() as conn, conn.transaction():
            if not await conn.fetchval("""update executor_owner set approval_limit_usd=$2,approval_max_leverage=$3
                    where singleton and user_id=$1 returning true""", user_id, limit_usd, max_leverage):
                raise PermissionError("executor owner not found")
            await self._event(conn, user_id=user_id, event_type="owner.approval_limits_changed",
                              resource_type="user", resource_id=str(user_id),
                              details={"limitUsd": None if limit_usd is None else str(limit_usd),
                                       "maxLeverage": max_leverage})
            # A disconnect cancels a pending Save, never a return to "Always ask".
            if limit_usd is not None and not command_is_current():
                raise GuardPublicError("executor_confirmation_unavailable")

    async def renew_owner_pairing(self, *, connection, user_id: int, pairing_hash: str) -> bool:
        return await connection.fetchval("""
            update executor_owner set pairing_hash=$2
            where singleton and user_id=$1 and telegram_chat_id is null
            returning true
        """, user_id, pairing_hash) is True

    async def initialize_owner(self, *, connection, user_id: int, pairing_hash: str, direct_ip) -> None:
        async with connection.transaction():
            await connection.execute("insert into executor_users(user_id) values($1) on conflict do nothing", user_id)
            await connection.execute("insert into executor_owner(user_id,pairing_hash) values($1,$2)", user_id, pairing_hash)
            await connection.execute("update guard_runtime_state set halted=false where singleton")
            await connection.execute("insert into egress(id,exit_ip,proxy,provider) values('direct',$1,null,'local')", direct_ip)
            await connection.execute("insert into user_egress(user_id,current_id,egress1_id) values($1,'direct','direct')", user_id)

    async def accept_owner_update(self, update_id: int) -> dict | None:
        pool = await get_postgres_pool()
        row = await pool.fetchrow("""update executor_owner set telegram_offset=$1
            where singleton and telegram_offset<=$2 returning telegram_chat_id,language,approval_limit_usd,approval_max_leverage""", update_id + 1, update_id)
        return dict(row) if row is not None else None

    async def owner_updates_confirmed(self, offset: int) -> None:
        """Telegram no longer repeats what precedes ``offset``.

        After a week without updates it numbers the next one at random, so an
        offset kept any longer would hide every later action of the owner.
        """
        pool = await get_postgres_pool()
        await pool.execute("update executor_owner set telegram_offset=0 where singleton and telegram_offset=$1", offset)

    # ---- egress: the IP a user's private traffic leaves from ----

    async def _user_route(self, conn, user_id: int) -> dict | None:
        rows = await conn.fetch(
            """
            select u.user_id, u.current_id, u.switched_at, u.switch_reason,
                   e.id, e.proxy, host(e.exit_ip) as exit_ip, e.state
            from user_egress u
            cross join lateral unnest(array[u.egress1_id, u.egress2_id, u.egress3_id])
                with ordinality as assigned(id, position)
            join egress e on e.id = assigned.id
            where u.user_id = $1 order by assigned.position
            """, int(user_id),
        )
        if not rows:
            return None
        ips = [{"id": r["id"], "proxy": r["proxy"], "exitIp": r["exit_ip"], "state": r["state"]} for r in rows]
        return {
            "userId": int(user_id), "egresses": ips,
            "current": next((e for e in ips if e["id"] == rows[0]["current_id"]), None),
            "switchedAt": rows[0]["switched_at"], "reason": rows[0]["switch_reason"],
        }

    async def user_route(self, user_id: int) -> dict | None:
        pool = await get_postgres_pool()
        async with pool.acquire() as conn:
            return await self._user_route(conn, user_id)

    @staticmethod
    async def _record_egress_check(
        conn, *, account_id: str, egress_id: str, credential_version_id: str, status: str, error: str | None = None,
    ) -> None:
        # The venue's answer about a key and an IP. A check that could not
        # reach the venue says nothing about either, so it never replaces an
        # answer for the same key version.
        await conn.execute(
            """
            insert into account_egress_checks (account_id, egress_id, credential_version_id, status, error)
            values ($1, $2, $3, $4, $5)
            on conflict (account_id, egress_id) do update
              set credential_version_id = excluded.credential_version_id, status = excluded.status,
                  error = excluded.error, checked_at = now()
              where excluded.status <> 'unreachable'
                 or account_egress_checks.credential_version_id <> excluded.credential_version_id
                 or account_egress_checks.status = 'unreachable'
            """,
            account_id, egress_id, credential_version_id, status, error[:120] if error else None,
        )

    @staticmethod
    async def _event(
        conn,
        *,
        user_id: int | None,
        event_type: str,
        resource_type: str,
        resource_id: str | None,
        details: Mapping[str, object] | None = None,
        notification_pending: bool = False,
    ) -> None:
        notification_column = notification_value = ""
        if notification_pending:
            # Account transitions hold the account row lock. Only the latest
            # notice on a personal VPS should offer an action. Keep the audit rows.
            await conn.execute("""update guard_security_events set notification_due_at=null
                where user_id=$1 and resource_type=$2 and resource_id=$3
                  and notification_due_at is not null
                  and exists(select 1 from executor_owner where user_id=$1)""",
                user_id, resource_type, resource_id)
            # First delivery is ready at commit. Only retries have a wall-clock deadline.
            notification_column = ", notification_due_at"
            notification_value = ", '-infinity'::timestamptz"
        await conn.execute(
            f"""
            insert into guard_security_events (
              user_id, event_type, resource_type, resource_id, details{notification_column}
            )
            values ($1, $2, $3, $4, $5::jsonb{notification_value})
            """,
            int(user_id) if user_id is not None else None,
            event_type,
            resource_type,
            resource_id,
            _json(details or {}),
        )
