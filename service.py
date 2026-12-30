from __future__ import annotations

import asyncio
import dataclasses
import logging
import math
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import AsyncExitStack, contextmanager, nullcontext, suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from executor import telemetry
from executor.adapters.credentials import (
    MARGIN_MODES,
    SPECS,
    credential_spec,
    credential_specs_payload,
    requires_order_leverage,
)
from executor.adapters.dispatch import dispatch_scope
from executor.adapters.pool import AdapterPool
from executor.adapters.private import (
    CHECK_RETRY_SEC,
    POSITION_FRAME_LAG_SEC,
    PrivateFeed,
    cached_order_result,
    market_feed,
    retired,
    tracked_private_order,
    wait_for_order_result,
)
from executor.adapters.private_venues import (
    supports_fill_publication,
    supports_rest_publication,
)
from executor.adapters.quant import inventory_dust
from executor.adapters.rest import REQUEST_LIFETIME_SEC, NotSentError, TransportError
from executor.budget import PortionBudget, VenueBudget
from executor.cache import AsyncTTLCache
from executor.capacity import add_qty, exact
from executor.command import command_deadline, command_is_current, finish_cleanup
from executor.common.position_change import same_quantity
from executor.common.public_errors import (
    ACCOUNT_MARGIN_UNSUPPORTED,
    MARKET_API_UNSUPPORTED,
    ORDER_LEVERAGE_REQUIRED,
    normalize_execution_error_code,
)
from executor.common.spread import entry_spread_pct
from executor.config import GuardSettings, reservation_quote_max_age_ms
from executor.crypto import KeyRing, credential_context_payload
from executor.execution import (
    OPEN_INTEREST_LIMIT,
    ORDER_INTERVAL_PENDING,
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
    UnsupportedAccountMargin,
    SETUP_ERROR_POSITION_MODE_MISMATCH,
    ExecutionResult,
    ExecutionScope,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    account_readiness_status,
    canonicalize_execution_result,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.fees import (
    DEFAULT_FEES_PATH,
    load_taker_fees,
    require_taker_fee,
    taker_fee_for,
)
from executor.instructions import (
    LEVERAGE_MAX,
    LEVERAGE_MIN,
    SLIPPAGE_MAX_PCT,
    LegMargin,
    PositionLeverage,
    PriceAnchor,
    opening_authorization_params,
    opening_spread_floor,
    parse_opening_permission,
    parse_opening_policy,
    uses_order_margin,
    uses_renewed_margin,
)
from executor.lighter import LIGHTER_VENUES
from executor.mexc_contracts import ContractMetadataError
from executor.models import (
    MARKET_DEX,
    MARKET_PERP,
    MARKET_SPOT,
    USD_FACE_VALUE_QUOTES,
    LegKey,
    parse_leg,
)
from executor.observability import (
    collection_pause_ns,
    diagnostic_output,
    record_timing,
    timed,
    timing_context,
)
from executor.position_diagnostics import (
    diagnostic_name,
    diagnostic_symbol,
    position_published,
    record_position_diagnostic,
)
from executor.positions import FEED_SETTLE_SEC, PositionReader
from executor.protocol import (
    PERSONAL_FRAME_BYTES,
    GuardProtocolError,
    GuardPublicError,
    canonical_json,
    execution_context,
    execution_request_hash,
    parse_journal_checkpoint,
    parse_result,
    parse_scope,
    portion_orders,
    position_payload,
    public_order_result,
    request_hash,
    require_account_label,
    require_int,
    require_leg,
    require_matching_network,
    require_number,
    require_string,
    result_payload,
)
from executor.retry import backoff_delay
from executor.routing import DirectRouter, EgressUnavailable
from executor.settings import Settings
from executor.store import (
    AccountLabelTakenError,
    AdmissionFacts,
    AuthorizationIntegrityError,
    GuardStore,
    InstrumentOpenRestricted,
    RemoteAccountChangedError,
    _KeyedLocks,
    _TEMPORARY_VERIFICATION_ISSUES,
    require_confirmed_position_ledger,
)
from executor.verification import (
    BINANCE_ALPHA_SESSION_EXPIRED,
    CredentialPolicyViolation,
    CredentialVerificationError,
    CredentialVerificationUnavailable,
    market_refusal,
    verify_adapter,
)

log = logging.getLogger("executor")

# Venue work a user's request starts goes out once per kind and subject in this
# long, however often the button is pressed. The subject of a recheck, an
# acknowledgement, healing and a deletion's position reads is the account; of a
# manual refresh, the deal; of a key submission, a check of every key through every
# IP and a position sync, the user: a failed first submission leaves no account
# behind and the next one comes with a new id.
_USER_VENUE_WORK_INTERVAL_SEC = 10.0
_POSITION_REFRESH_INTERVAL_SEC = 5.0


def _attempt_fingerprint(attempt: Mapping[str, object]) -> dict[str, object]:
    request = attempt.get("request") or {}
    if not isinstance(request, Mapping):
        return {}
    created_at = attempt.get("created_at")
    timestamp = getattr(created_at, "timestamp", None)
    response = attempt.get("response") or {}
    return {
        "side": str(request.get("side") or "") or None,
        "reduce_only": request.get("reduceOnly") is True,
        "planned_price": (
            float(request["plannedPrice"])
            if request.get("plannedPrice") is not None
            else None
        ),
        "created_at_ms": (
            int(timestamp() * 1000)
            if callable(timestamp)
            else None
        ),
        **({"exchange_order_id": str(response["exchangeOrderId"])}
           if isinstance(response, Mapping) and response.get("exchangeOrderId") is not None else {}),
    }


def _account_read_error(exc: Exception, leg: LegKey) -> GuardPublicError:
    """Public verdict for a failed private venue read.

    A venue that refused our credentials is not "temporarily unavailable":
    inviting a retry hides a fault that cannot heal on its own, and the user
    waits instead of fixing the key. An older native position is POSITION_PENDING, not a transport
    outage. An incompatible position mode likewise requires user action.
    Both position_pending and ordinary outages remain retryable.
    """
    if isinstance(exc, ContractMetadataError) and exc.api_access is not None:
        if exc.reject_class is RejectClass.RATE_LIMIT:
            return _venue_unavailable_error(exc, leg.exchange)
        code = MARKET_API_UNSUPPORTED if exc.api_access == "disabled" else "service_unavailable"
        return GuardPublicError(code, exchange=leg.exchange, symbol=leg.raw_symbol)
    if (leg.exchange == "binalpha" and isinstance(exc, CredentialVerificationError)
            and str(exc) == BINANCE_ALPHA_SESSION_EXPIRED):
        return GuardPublicError(BINANCE_ALPHA_SESSION_EXPIRED)
    reject = getattr(exc, "reject_class", None)
    code = {
        RejectClass.PERMISSION: "credential_check_failed",
        RejectClass.SYMBOL_REDUCE_ONLY: RejectClass.SYMBOL_REDUCE_ONLY.value,
        RejectClass.POSITION_MODE: SETUP_ERROR_POSITION_MODE_MISMATCH,
        RejectClass.POSITION_PENDING: "position_refresh_busy",
    }.get(reject)
    return (GuardPublicError(code, exchange=leg.exchange) if code is not None
            else _venue_unavailable_error(exc, leg.exchange))


async def read_instrument(adapter, leg: LegKey, *, opening=False) -> InstrumentMeta:
    """Preserve specific venue refusals during both preview and owner approval."""
    try:
        read = getattr(adapter, "opening_instrument", adapter.instrument) if opening else adapter.instrument
        return await read(leg)
    except TransportError as exc:
        if isinstance(exc, (ContractMetadataError, NotSentError)) or exc.reject_class is not None:
            raise _account_read_error(exc, leg) from exc
        raise


def _venue_unavailable_error(exc: Exception, exchange: str, *, account_id: str | None = None) -> GuardPublicError:
    limited = (getattr(exc, "status_code", None) in {418, 429}
               or getattr(exc, "reject_class", None) is RejectClass.RATE_LIMIT)
    return GuardPublicError(
        "rate_limited" if limited else "service_unavailable",
        exchange=exchange,
        account_id=account_id,
        retry_after_seconds=getattr(exc, "retry_after_sec", None) if limited else None,
    )


@contextmanager
def _venue_unavailable(exchange: str):
    try:
        yield
    except (CredentialVerificationUnavailable, TransportError) as exc:
        raise _venue_unavailable_error(exc, exchange) from exc


def _leg_margin(grant: Mapping[str, object], leg_role: str) -> LegMargin | None:
    """The confirmed setup of one perp leg; None for spot and position-only grants."""
    value = ((grant.get("open_params") or {}).get("margin") or {}).get(leg_role)
    return LegMargin.parse(value, f"margin.{leg_role}") if value is not None else None


def _position_predates(snapshot: PositionSnapshot, reference_ms: int | None) -> bool:
    """Reject known exchange-time rollback; an absent timestamp is not proof."""
    return (reference_ms is not None and snapshot.source_time_ms is not None
            and snapshot.source_time_ms < reference_ms)


async def _read_together(*reads):
    """Read-only fanout: one failure or cancellation stops its remaining reads."""
    tasks = [asyncio.create_task(read) for read in reads]
    try:
        return await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await finish_cleanup(asyncio.gather(*tasks, return_exceptions=True))


def _entry_feed(adapter, leg: LegKey) -> PrivateFeed | None:
    if leg.exchange == "hyper" and leg.market == MARKET_PERP:
        return market_feed(adapter, "account")
    return None


def _record_entry(adapter, leg: LegKey, request: Mapping, result: ExecutionResult) -> None:
    if (result.filled or result.unknown) and request["phase"] == "open":
        feed = _entry_feed(adapter, leg)
        if feed is not None:
            feed.record_entry(leg, request["authorizationId"], request["side"], result)


@dataclass
class _Order:
    """One parsed command, enriched once by preparation before admission."""
    scope: ExecutionScope
    account_id: str
    leg: LegKey
    request: dict
    digest: str
    client_order_id: str
    started_at: float
    gc_ns: int
    reservation_price: float | None = None
    adapter: object | None = None
    margin: LegMargin | None = None
    submit: Callable[[], Awaitable[ExecutionResult]] | None = None
    # Preparation checked the account or read the venue position, so the
    # admission facts read before it may no longer hold.
    refreshed: bool = False

    def validate_opening(self) -> None:
        if check := getattr(self.adapter, "opening_margin_refusal", None):
            if reason := check(self.leg, self.margin):
                raise NotSentError(reason, reject_class=RejectClass.PERMISSION)
        feed = _entry_feed(self.adapter, self.leg)
        if feed is not None and feed.entry_limited(self.leg, self.scope.authorization_id):
            raise NotSentError(OPEN_INTEREST_LIMIT, reject_class=RejectClass.SYMBOL_REDUCE_ONLY)
        if validate := getattr(self.submit, "validate_opening", None):
            validate()


class ExecutionGuard:
    credential_specs = SPECS

    def __init__(
        self,
        *,
        settings: Settings,
        guard_settings: GuardSettings,
        store: GuardStore,
        keyring: KeyRing,
        market_reader,
        catalogs,
        verify_instruments: bool,
        extra_venues=(),
        router_type: type[DirectRouter] = DirectRouter,
    ) -> None:
        self.settings = settings
        self.guard_settings = guard_settings
        self.store = store
        self.keyring = keyring
        self.fees = load_taker_fees(settings.fees_file or DEFAULT_FEES_PATH)
        self._user_venue_work: dict[tuple, float] = {}
        self.market_reader = market_reader
        self.verify_instruments = verify_instruments
        self.adapters = AdapterPool(
            settings=settings,
            store=store,
            keyring=keyring,
            verification_cache_sec=guard_settings.reverify_cache_sec,
            idle_timeout_sec=guard_settings.adapter_idle_sec,
            catalogs=catalogs,
            extra_venues=extra_venues,
            resolve_route=router_type.route,
        )
        self.credential_specs = self.adapters.specs
        self._deal_locks = _KeyedLocks()
        self.positions = PositionReader(self.adapters.lease)
        self.router = router_type(self)
        # Account → whether a newer reason to recheck arrived during its check.
        self._account_rechecks: dict[str, bool] = {}
        self._form_checks = AsyncTTLCache[str, dict | GuardPublicError](
            self._load_form_check, ttl_sec=guard_settings.reverify_cache_sec,
            load_context=lambda: VenueBudget.context("trade"),
        )

    def dispatch_allowed(self):
        return True

    def _dispatch_unavailable(self, account_id: str, adapter: object) -> str | None:
        """Check the command and pinned adapter after the final preparation wait."""
        if not command_is_current() or not self.dispatch_allowed():
            return "execution command expired before dispatch"
        if (retired(adapter) or not self.adapters.is_current(account_id, adapter)
                or not self.router.usable(adapter)):
            return "exchange account is not reachable"
        return None

    async def close(self) -> None:
        try:
            await finish_cleanup(self.router.close())
        finally:
            try:
                await finish_cleanup(asyncio.gather(self.positions.close(), self._form_checks.close()))
            finally:
                try:
                    await self.adapters.close()
                finally:
                    await self.market_reader.close()

    async def _reservation_price(
        self,
        leg,
        side: str,
        planned_price: float,
        *,
        execution_mode: str,
    ) -> float:
        if execution_mode not in ("ioc", "market"):
            raise RuntimeError(f"unsupported execution mode {execution_mode!r}")
        if side == "buy" and execution_mode == "ioc":
            return planned_price  # An IOC buy cannot execute above its bound.
        # A reservation uses at least the current quote when the order may
        # execute at a higher price than its submitted estimate or limit.
        return max(planned_price, await self._taking_price(leg, side))

    async def _taking_price(self, leg, side: str) -> float:
        """The fresh price an order on ``side`` takes, from Guard's own books."""
        price, _ = await self._taking_quote(leg, side)
        return price

    async def _taking_quote(self, leg: LegKey, side: str) -> tuple[float, int]:
        field = "bestask" if side == "buy" else "bestbid"
        try:
            row = await self.market_reader.read_one(leg.market, leg.exchange, leg.raw_symbol)
            price = float(row[field])
            stamp = float(row[f"{field}_validated_ts"])
            age = time.time() * 1000 - stamp
            if not math.isfinite(price) or price <= 0 or not (
                0 <= age <= reservation_quote_max_age_ms(leg.market, leg.exchange)
            ):
                raise ValueError("stale market reference")
            return price, int(age)
        except Exception as exc:
            raise GuardPublicError("market_not_ready", exchange=leg.exchange) from exc

    async def control(self, method: str, payload: Mapping[str, object]):
        user_id = require_int(payload.get("userId"), "userId")
        if method == "placement_idle":
            if await self.store.recoverable_deal_ids(user_id=user_id):
                raise GuardPublicError("executor_busy")
            return {"idle": True}
        if method in ("reconcile_deal", "reconcile_archived_position"):
            deal_id = require_string(payload.get("dealId"), "dealId", max_length=32)
            local_lookup = method == "reconcile_deal"
            grant = await self.store.reconciliation_position(user_id=user_id, deal_id=deal_id, allow_active=local_lookup)
            if grant['status'] == 'closed':
                return dict(dealId=deal_id, finished=True)
            scope = ExecutionScope(user_id, deal_id, grant['id'], grant['buy_account_id'],
                grant['sell_account_id'], require_leg(grant['buy_leg'], 'buyLeg'),
                require_leg(grant['sell_leg'], 'sellLeg'), grant['anchor'])
            if grant['status'] != 'active':
                if local_lookup:
                    try:
                        return dict(dealId=deal_id, **await self._finalize_position(scope))
                    except GuardPublicError as exc:
                        if exc.code not in ('position_check_required', 'position_refresh_busy'):
                            raise
                return await self._reconcile_archived_position(scope)
            # Order lookup leaves receipt acknowledgement to the trading client.
            manual_review = False
            try:
                await self._reconcile_blockers(scope, dict(buy=scope.buy_leg, sell=scope.sell_leg),
                    dict(buy=scope.buy_account_id, sell=scope.sell_account_id),
                    automatic=False, own_only=True)
            except GuardPublicError as exc:
                if exc.code != 'order_outcome_unknown':
                    raise
                manual_review = True
            return dict(dealId=deal_id, finished=False, manualReviewRequired=manual_review)
        if method == "describe":
            return {
                "encryption": self.keyring.public_key.as_payload(),
                "exchanges": credential_specs_payload(self.credential_specs),
            }
        if method == "list_accounts":
            account_id = payload.get("accountId")
            if account_id is not None:
                account_id = require_string(account_id, "accountId", max_length=32)
            return await self.store.list_accounts(user_id, account_id=account_id)
        if method == "prepare_account":
            exchange = require_string(payload.get("exchange"), "exchange", max_length=32).lower()
            spec = credential_spec(exchange, self.credential_specs)
            label = require_account_label(payload.get("label"))
            # Preparation may discard an abandoned pending account. Let an
            # in-flight verification finish under the same user lock first.
            async with self.router.hold(user_id):
                try:
                    await self.router.assign(user_id)
                    account, version_id = await self.store.prepare_account(
                        user_id=user_id,
                        exchange=exchange,
                        label=label,
                    )
                except EgressUnavailable as exc:
                    raise GuardPublicError("account_connect_unavailable") from exc
                except AccountLabelTakenError as exc:
                    raise GuardPublicError("account_label_taken") from exc
            return {
                "account": account,
                "credentialVersionId": version_id,
                "context": credential_context_payload(
                    user_id=user_id,
                    account_id=account["id"],
                    credential_version_id=version_id,
                    exchange=exchange,
                ),
                "encryption": self.keyring.public_key.as_payload(),
                "credentialSpec": spec.as_payload(),
                "egress": await self.router.status(user_id),
            }
        if method == "egress_status":
            return await self.router.status(user_id)
        if method == "prepare_rotation":
            account_id = require_string(
                payload.get("accountId"), "accountId", max_length=32
            )
            account, version_id = await self.store.prepare_rotation(
                user_id=user_id,
                account_id=account_id,
            )
            spec = credential_spec(account["exchange"], self.credential_specs)
            return {
                "account": account,
                "credentialVersionId": version_id,
                "context": credential_context_payload(
                    user_id=user_id,
                    account_id=account_id,
                    credential_version_id=version_id,
                    exchange=account["exchange"],
                ),
                "encryption": self.keyring.public_key.as_payload(),
                "credentialSpec": spec.as_payload(),
            }
        if method == "rename_account":
            account_id = require_string(
                payload.get("accountId"), "accountId", max_length=32
            )
            label = require_account_label(payload.get("label"))
            expected_label = payload.get("expectedLabel")
            try:
                return await self.store.rename_account(
                    user_id=user_id,
                    account_id=account_id,
                    label=label,
                    expected_label=require_account_label(expected_label) if expected_label is not None else None,
                )
            except AccountLabelTakenError as exc:
                raise GuardPublicError("account_label_taken") from exc
        if method == "submit_credentials":
            self._space_user_venue_work(user_id, method)
            return await self._submit_credentials(user_id, payload)
        if method == "disconnect_account":
            account_id = require_string(
                payload.get("accountId"), "accountId", max_length=32
            )
            account = await self.store.disconnect_account(user_id=user_id, account_id=account_id)
            if account["state"] == "disconnected":
                await self.adapters.drop(account_id)
            return account
        if method in ("recheck_account", "acknowledge_account"):
            account_id = require_string(payload.get("accountId"), "accountId", max_length=32)
            self._space_user_venue_work(user_id, method, account_id)
            if method == "recheck_account":
                return await self._recheck_account(user_id=user_id, account_id=account_id)
            return await self._acknowledge_account(
                user_id=user_id, account_id=account_id,
                reviewed_at=require_string(payload.get("reviewedAt"), "reviewedAt", max_length=64),
            )
        if method == "create_grant":
            return await self._create_grant(user_id, payload)
        if method == "revoke_user_grants":
            # The user's own stop, independent of the engine.
            return {"revoked": await self.store.revoke_user_grants(user_id=user_id)}
        if method == "set_global_halted":
            halted = payload.get("halted")
            if not isinstance(halted, bool):
                raise GuardProtocolError("halted is invalid")
            await self.store.set_global_halted(user_id=user_id, halted=halted)
            return {"halted": halted}
        raise GuardProtocolError("unknown control method")

    def _space_user_venue_work(
        self, user_id: int, method: str, *subject: str,
        interval_sec: float = _USER_VENUE_WORK_INTERVAL_SEC,
    ) -> None:
        """Refuse venue work a user's request would start within the
        interval of the last one of its kind. Keyed by the asking user, so another
        user's request never delays this one, and by the kind, so a recheck never
        delays an acknowledgement or a deal's start. Internal deal checks,
        automatic reads and closes never come here.
        """
        now = time.monotonic()
        # Entries are inserted in monotonic order and refusals never renew
        # them: only the expired prefix needs removal, not a copy of all keys.
        while self._user_venue_work:
            oldest, at = next(iter(self._user_venue_work.items()))
            if now - at < _USER_VENUE_WORK_INTERVAL_SEC:
                break
            del self._user_venue_work[oldest]
        key = (user_id, method, *subject)
        if key in self._user_venue_work:
            remaining = interval_sec - (now - self._user_venue_work[key])
            if remaining > 0:
                raise GuardPublicError("rate_limited", retry_after_seconds=math.ceil(remaining))
            del self._user_venue_work[key]
        self._user_venue_work[key] = now

    async def _ready_account(self, user_id: int, method: str, account: dict, *, verify: bool) -> dict:
        """The account a user's deal is about to use, or why it cannot be used.

        Without `verify` only stored evidence decides. An explicit action with it
        may heal an account in attention or prove an active account's key
        through the existing verification cache.
        """
        return (await self._ready_accounts(user_id, method, (account,), verify=verify))[0]

    async def _ready_accounts(self, user_id: int, method: str, accounts: Iterable[dict], *, verify: bool,
                              opening_legs: Iterable[tuple[str, LegKey]] = ()) -> list[dict]:
        accounts = {account["id"]: account for account in accounts}

        def require_active(account: dict) -> None:
            if account["state"] != "active":
                if account["issueCode"] == "execution_recovery_required":
                    raise GuardPublicError("order_outcome_unknown", exchange=str(account["exchange"]),
                                           account_id=account["id"])
                raise GuardPublicError(account["issueCode"] or "account_has_open_positions",
                                       exchange=str(account["exchange"]), account_id=account["id"])
            if not verify and account.get("issueCode"):
                raise GuardPublicError(account["issueCode"], exchange=str(account["exchange"]),
                                       account_id=account["id"])

        # A known refusal wins before either account spends venue work.
        for account in accounts.values():
            if not verify or account["state"] not in ("active", "needs_attention"):
                require_active(account)
        checks = []
        for account_id, account in accounts.items():
            if verify and account["state"] == "needs_attention":
                self._space_user_venue_work(user_id, method, account_id)
                checks.append(account_id)
            elif account["state"] == "active" and verify:
                checks.append(account_id)
        if checks:
            accounts.update(zip(checks, await self._check_accounts(checks, opening_legs=opening_legs)))
        for account in accounts.values():
            require_active(account)
        return list(accounts.values())

    async def execute(self, method: str, payload: Mapping[str, object]):
        if method == "recoverable_deals":
            active = payload.get("activeGrants", [])
            include_recovery = payload.get("includeRecovery", True)
            if type(include_recovery) is not bool:
                raise GuardProtocolError("invalid recovery selection")
            if not isinstance(active, list) or any(not isinstance(item, list) or len(item) != 2 for item in active):
                raise GuardProtocolError("invalid active grants")
            return await self.store.recovery_deals([
                (require_int(user_id, "userId"), require_string(grant_id, "grantId", max_length=32))
                for user_id, grant_id in active
            ], include_recovery=include_recovery)
        if method == "status":
            require_int(payload.get("userId"), "userId")
            return {"halted": await self.store.is_halted()}
        if method == "claim_grant":
            return await self._claim_grant(payload)
        if method == "revise_open_policy":
            scope = parse_scope(payload.get("scope"))
            if scope.order_id is None or scope.authorization_id is None:
                raise GuardProtocolError("opening requires an order and authorization identity")
            operation_id = self._operation_id(payload)
            try:
                limits = parse_opening_policy(payload.get("limits"))
            except ValueError as exc:
                raise GuardProtocolError("opening policy is invalid") from exc
            await self._grant_for_scope(scope)
            revision = await self.store.revise_open_policy(
                scope, operation_id=operation_id, limits=limits,
                ttl_sec=self.guard_settings.start_grant_ttl_sec,
            )
            return {"prepared": True, "authorizationId": revision["id"]}
        if method == "margin_settings":
            scope = parse_scope(payload.get("scope"))
            async with asyncio.timeout(self.guard_settings.request_timeout_sec), self._deal_locks.hold(("claim", scope.grant_id)):
                await self._grant_for_scope(scope, allow_pending=True)
                opening_margin = None
                if scope.authorization_id and any(uses_order_margin(leg) for leg in (scope.buy_leg, scope.sell_leg)):
                    order = await self.store.order_authorization(scope, required=False, enforce_active=False)
                    if order is not None and order["status"] == "active":
                        opening_margin = self._order_terms(scope, order).get("margin")
                return await self._margin_settings(scope, opening_margin=opening_margin)
        if method == "validate_grant":
            scope = parse_scope(payload.get("scope"))
            if set(payload) - {"scope", "authorizationHash"}:
                raise GuardProtocolError("invalid grant validation")
            if "authorizationHash" in payload:
                await self._grant_for_scope(scope, allow_pending=True)
                order = await self.store.order_authorization(scope, allow_pending=True)
                self._confirmed_opening(scope, order, payload["authorizationHash"])
                return {"valid": True, "openTarget": order["open_target"]}
            grant = await self._grant_for_scope(scope, allow_pending=True)
            order = await self.store.order_authorization(scope, required=False, enforce_active=False)
            if grant["status"] == "claimed" and order is not None and order["status"] == "claimed":
                return {"valid": True, "openTarget": None}
            if grant["status"] != "active":
                raise PermissionError("live execution grant is not active")
            await self.quarantine_unresolved_attempts(
                account_id=scope.buy_account_id
            )
            if scope.sell_account_id != scope.buy_account_id:
                await self.quarantine_unresolved_attempts(
                    account_id=scope.sell_account_id
                )
            require_confirmed_position_ledger(grant.get("position_ledger"))
            return {
                "valid": True,
                "openTarget": order["open_target"] if order is not None and order["status"] == "active" else None,
            }
        if method == "preflight":
            return await self._preflight(payload)
        if method == "commit_grant":
            scope = parse_scope(payload.get("scope"))
            grant = await self._grant_for_scope(scope, allow_pending=True)
            if grant["status"] == "claimed":
                reads = await _read_together(
                    self._read_position(scope.buy_account_id, scope.buy_leg, fresh=True, role="buy"),
                    self._read_position(scope.sell_account_id, scope.sell_leg, fresh=True, role="sell"),
                )
                pending = [state for _, _, state in reads if state is not None]
                if pending:
                    # Past the deadline only a read older than the bot's fills
                    # is refused: the user must check the position. Otherwise
                    # it is still settling.
                    raise GuardPublicError(
                        "position_check_required" if any(state["overdue"] for state in pending)
                        else "position_refresh_busy"
                    )
                if grant["open_params"] is not None:
                    baseline = grant.get("position_snapshot")
                    expected = {}
                    if baseline is not None:
                        expected = {role: leg["signedQty"] for role, leg in baseline["legs"].items()}
                    elif any(snapshot.signed_qty != 0 for snapshot, _, _ in reads):
                        expected = dict.fromkeys(await self.store.detached_positions(scope), 0.0)
                    for role, (snapshot, _, _), leg in zip(("buy", "sell"), reads, (scope.buy_leg, scope.sell_leg)):
                        if role in expected and snapshot.signed_qty != expected[role]:
                            raise GuardPublicError("position_check_required", exchange=leg.exchange)
            await self.store.commit_grant(
                grant_id=scope.grant_id,
                deal_id=scope.deal_id,
                user_id=scope.user_id,
                order_id=scope.order_id,
                authorization_id=scope.authorization_id,
            )
            return {"committed": True}
        if method in {"seal_open", "seal_unadmitted_open"}:
            scope = parse_scope(payload.get("scope"))
            conditional = method == "seal_unadmitted_open"
            options = {"unless_client_order_id": require_string(payload.get("clientOrderId"), "clientOrderId", max_length=64)} if conditional else {}
            sealed = await self.store.seal_open(
                grant_id=scope.grant_id,
                deal_id=scope.deal_id,
                user_id=scope.user_id,
                order_id=scope.order_id,
                authorization_id=scope.authorization_id,
                **options,
            )
            return {"sealed": sealed} if conditional else {"sealed": True}
        if method in ("instrument", "taker_fee"):
            scope, account_id, leg, _, _ = await self._scope_request(
                payload, allow_pending=True
            )
            async with self.adapters.lease(account_id) as adapter:
                if method == "taker_fee":
                    return {"takerFeePct": await self._taker_fee(adapter, leg)}
                meta = await self._instrument_for_margin(adapter, leg, payload.get("marginMode"))
            from executor.protocol import instrument_payload

            return instrument_payload(meta)
        if method == "refresh_positions":
            return await self._refresh_positions(payload)
        if method == "watch_positions":
            return await self._watch_positions(payload)
        if method == "position_events":
            return self._position_events(payload)
        if method == "execution_fees":
            return await self._execution_fees(payload)
        if method in ("execution_facts", "recovery_state"):
            after_id = payload.get("afterId", 0)
            if type(after_id) is not int or after_id < 0:
                raise GuardProtocolError("afterId is invalid")
            scope = parse_scope(payload.get("scope"))
            if method == "recovery_state":
                options = {"after_id": after_id}
                if "expectedJournalCheckpoint" in payload:
                    options["expected_checkpoint"] = parse_journal_checkpoint(payload["expectedJournalCheckpoint"])
                if "groupClientOrderId" in payload:
                    options["group_client_order_id"] = require_string(
                        payload["groupClientOrderId"], "groupClientOrderId", max_length=128,
                    )
                result = await self.store.recovery_state(scope, **options)
            else:
                options = {"after_id": after_id}
                if "throughId" in payload:
                    through_id = payload["throughId"]
                    if type(through_id) is not int or not 0 <= through_id < 2**63:
                        raise GuardProtocolError("invalid execution journal boundary")
                    options["through_id"] = through_id
                result = {"attempts": await self.store.execution_facts(scope, **options)}
            attempts = result["attempts"]
            reviewed = result.get("reviewedPosition")
            page, size = [], 128 + (len(canonical_json(reviewed).encode('utf-8')) if reviewed is not None else 0)
            if size >= PERSONAL_FRAME_BYTES - 4096:
                raise GuardProtocolError('reviewed position exceeds the IPC frame limit')
            for attempt in attempts:
                # Budget the wire form. Venue diagnostics in the local journal
                # can be larger than the reply containing the actual evidence.
                response = attempt["response"]
                public_response = public_order_result(response)
                if public_response is not response:
                    attempt = {**attempt, "response": public_response}
                extra = len(canonical_json(attempt).encode("utf-8")) + 1
                if size + extra >= PERSONAL_FRAME_BYTES - 4096:
                    if not page:
                        raise GuardProtocolError("execution receipt exceeds the IPC frame limit")
                    break
                page.append(attempt)
                size += extra
            more = len(page) < len(attempts) or len(attempts) == 50
            return {**result, "attempts": page,
                    "nextAfter": page[-1]["id"] if more and page else None}
        if method in ("preview_instrument", "preview_taker_fee", "preview_balance"):
            user_id = require_int(payload.get("userId"), "userId")
            account_id = require_string(
                payload.get("accountId"), "accountId", max_length=32
            )
            leg = require_leg(payload.get("leg"), "leg")
            require_matching_network(payload, leg)
            account = await self.store.recoverable_account(user_id=user_id, account_id=account_id)
            try:
                account = await self._ready_account(user_id, method, account, verify=False)
                if str(account["exchange"]) != leg.exchange:
                    raise PermissionError("exchange account does not match the preview leg")
                refusal = market_refusal(account["verification"], leg.market)
                if method == "preview_balance":
                    # A rejected key can leave the account active with its old markets.
                    # An incomplete check alone says nothing about balance access.
                    issue = account.get("verificationIssue")
                    if issue and issue != "account_check_required" and issue not in _TEMPORARY_VERIFICATION_ISSUES:
                        refusal = issue
                    if refusal is not None:
                        raise GuardPublicError(refusal, exchange=leg.exchange, account_id=account_id)
            except GuardPublicError as exc:
                if method == "preview_balance" and exc.code not in _TEMPORARY_VERIFICATION_ISSUES:
                    self.positions.refuse_funds(account_id, leg)
                raise
            if refusal is not None:
                # A stored refusal is a past answer: the user may have opened the
                # market at the exchange since. The standard check settles it.
                try:
                    checked = await self._check_for_forms(account_id)
                except GuardPublicError as exc:
                    # Without a new answer the known one stands, and the form
                    # waits as after any refusal instead of asking at once.
                    if exc.code not in _TEMPORARY_VERIFICATION_ISSUES:
                        raise
                else:
                    refusal = market_refusal(checked["verification"], leg.market)
                if refusal is not None:
                    raise GuardPublicError(refusal, exchange=leg.exchange, account_id=account_id)
            if method == "preview_instrument" and (blocked := await self.store.entry_restrictions(account_id, leg)):
                raise GuardPublicError(blocked[0]["reason"], exchange=leg.exchange)
            from executor.protocol import instrument_payload

            async def read() -> dict:
                try:
                    if method == "preview_balance":
                        side = require_string(payload.get("side"), "side", max_length=4)
                        age, available = await self.positions.available_funds(account_id, leg, side)
                        return {"available": available, "ageSec": age}
                    async with self.adapters.lease(account_id) as adapter:
                        if method == "preview_taker_fee":
                            return {"takerFeePct": await self._taker_fee(adapter, leg)}
                        return instrument_payload(await self._instrument_for_margin(
                            adapter, leg, payload.get("marginMode"), purpose="preview"))
                except (GuardPublicError, GuardProtocolError):
                    raise
                except Exception as exc:
                    raise _account_read_error(exc, leg) from exc

            try:
                return await read()
            except GuardPublicError as exc:
                if exc.code != BINANCE_ALPHA_SESSION_EXPIRED or method == "preview_balance":
                    raise
            # Preview trusts stored evidence, and this refusal is not stored yet:
            # the standard check records the expiry or lifts a stale refusal.
            await self._check_for_forms(account_id)
            return await read()
        if method == "place_portion":
            return await self._place_portion(parse_scope(payload.get("scope")), portion_orders(payload.get("orders")))
        if method == "confirm_journaled":
            scope = parse_scope(payload.get("scope"))
            raw_ids = payload.get("clientOrderIds")
            revision = payload.get("reviewedPositionRevision")
            if "reviewedPositionRevision" in payload and (type(revision) is not int or not 0 < revision < 2**63):
                raise GuardProtocolError("reviewed position revision is invalid")
            if not isinstance(raw_ids, list) or (not raw_ids and revision is None):
                raise GuardProtocolError("clientOrderIds is invalid")
            client_order_ids = tuple(
                require_string(
                    value,
                    "clientOrderIds",
                    max_length=64,
                )
                for value in raw_ids
            )
            if len(set(client_order_ids)) != len(client_order_ids):
                raise GuardProtocolError("clientOrderIds is invalid")
            attention_accounts = await self.store.mark_attempts_journaled(
                deal_id=scope.deal_id,
                user_id=scope.user_id,
                client_order_ids=client_order_ids,
                **({"reviewed_revision": revision} if revision is not None else {}),
            )
            # Durable confirmation clears the recovery blocker. Credentials
            # must then be verified without holding up the acknowledgement.
            for account_id in attention_accounts:
                self._recheck_in_background(account_id)
            receipt = {"confirmed": len(client_order_ids)}
            if "roles" in payload:
                receipt["positions"] = await self._watch_positions(payload)
            return receipt
        if method == "finish_grant":
            return await self._finish_grant(payload)
        if method == "revoke_deal_grants":
            scope = parse_scope(payload.get("scope"))
            await self.store.revoke_deal_grants(
                grant_id=scope.grant_id,
                deal_id=scope.deal_id,
                user_id=scope.user_id,
            )
            return {"revoked": True}
        raise GuardProtocolError("unknown execution method")

    @staticmethod
    def _order_terms(scope: ExecutionScope, order: Mapping) -> dict:
        """The same approved settings drive confirmation and margin refresh."""
        return parse_opening_permission(opening_authorization_params(
            order["open_params"], scope.buy_leg, scope.sell_leg,
            renewal=order["id"] != order["order_id"],
            require_order_scope=not order.get("keeps_original_setup"),
        ))

    @classmethod
    def _confirmed_opening(cls, scope: ExecutionScope, order: Mapping, confirmation: object) -> dict:
        terms = cls._order_terms(scope, order)
        if request_hash(terms) != confirmation:
            raise PermissionError("live execution grant does not match the deal")
        return terms

    async def _claim_grant(self, payload: Mapping[str, object]) -> dict:
        scope = parse_scope(payload.get("scope"))
        if set(payload) != {"scope", "authorizationHash"}:
            raise GuardProtocolError("invalid grant claim")
        confirmation = payload["authorizationHash"]
        # One claim of a grant at a time: whoever asks second finds it claimed.
        async with self._deal_locks.hold(("claim", scope.grant_id)):
            observed = None
            initial_buy = None
            grant = await self._grant_for_scope(scope, allow_pending=True)
            order = None
            if confirmation is not None:
                order = await self.store.order_authorization(scope, allow_pending=True)
                open_params = self._confirmed_opening(scope, order, confirmation)
            else:
                if scope.order_id is not None or scope.authorization_id is not None or grant["open_params"] is not None:
                    raise PermissionError("position-only claim cannot start an opening order")
                open_params = None
            stored_open_params = order["open_params"] if order is not None else None
            # Load and decrypt both credential sets, then apply the confirmed
            # venue setup, before consuming the one-shot grant. A deterministic
            # key, configuration or venue problem leaves the user's confirmation
            # available for a corrected retry, and a claimed grant always means
            # its legs run on the setup the user confirmed.
            account_legs = ((scope.buy_account_id, scope.buy_leg), (scope.sell_account_id, scope.sell_leg))
            await self._check_accounts((account_id for account_id, _ in account_legs),
                                       opening_legs=account_legs if open_params is not None else ())
            # The checks take a while, and the user may stop or an account be
            # blocked meanwhile: decide on the grant as it is now. A setup the venue
            # already accepted stays; nothing is sent once the grant cannot start.
            grant = await self._grant_for_scope(scope, allow_pending=True)
            # Only the first claim can configure the account. A replay reads
            # current settings without applying setup or renewing approval.
            if (order["status"] if order is not None else grant["status"]) == "pending":
                if {grant["buy_account_state"], grant["sell_account_state"]} != {"active"}:
                    raise ValueError("one or more exchange accounts are not active")
                initial = grant["status"] == "pending" and grant.get("committed_at") is None
                if initial:
                    if open_params is not None:
                        initial_buy = await self._detached_open_position(scope)
                    await self._apply_setup(scope, {**grant, "open_params": stored_open_params})
                if open_params is not None:
                    observed = await self._check_margin(scope, open_params, initial=initial)
            elif open_params is not None:
                observed = await self._margin_settings(scope, opening_margin=open_params.get("margin"))
            claimed = await self.store.claim_grant(
                grant_id=scope.grant_id,
                deal_id=scope.deal_id,
                user_id=scope.user_id,
                buy_account_id=scope.buy_account_id,
                sell_account_id=scope.sell_account_id,
                buy_leg=scope.buy_leg.as_payload(),
                sell_leg=scope.sell_leg.as_payload(),
                anchor=scope.anchor,
                open_params=stored_open_params,
                order_id=scope.order_id,
                authorization_id=scope.authorization_id,
                initial_buy=initial_buy,
            )
            result = {
                "claimed": True,
                "openTarget": order["open_target"] if order is not None else None,
                **(observed or {}),
            }
            if open_params is not None and claimed["status"] == "claimed" and claimed.get("position_snapshot") is not None:
                result["initialBuy"] = claimed["position_snapshot"]["legs"]["buy"]
            return result

    async def _detached_open_position(self, scope: ExecutionScope) -> PositionSnapshot | None:
        """Only an unsellable spot balance over a flat perp may seed a new entry."""
        detached = await self.store.detached_positions(scope)
        sell_leg = scope.sell_leg
        if "sell" in detached and (await self._rest_position(scope.sell_account_id, sell_leg)).signed_qty != 0:
            raise GuardPublicError("position_check_required", exchange=sell_leg.exchange)
        if "buy" not in detached:
            return None
        buy_leg = scope.buy_leg
        snapshot = await self._rest_position(scope.buy_account_id, buy_leg)
        if snapshot.signed_qty == 0:
            return None
        if (buy_leg.market != MARKET_SPOT or sell_leg.market != MARKET_PERP or snapshot.signed_qty < 0
                or buy_leg.quote_asset not in USD_FACE_VALUE_QUOTES):
            raise GuardPublicError("position_check_required", exchange=buy_leg.exchange)
        if "sell" not in detached and (await self._rest_position(scope.sell_account_id, sell_leg)).signed_qty != 0:
            raise GuardPublicError("position_check_required", exchange=sell_leg.exchange)
        async with self.adapters.lease(scope.buy_account_id) as adapter:
            meta = await adapter.instrument(buy_leg)
        bid = await self._taking_price(buy_leg, "sell")
        if not inventory_dust(meta, snapshot.signed_qty, bid=bid):
            raise GuardPublicError("position_check_required", exchange=buy_leg.exchange)
        return PositionSnapshot(snapshot.signed_qty, None, cost_usd=exact(snapshot.signed_qty) * exact(bid))

    async def _margin_settings(self, scope: ExecutionScope, *, opening_margin: Mapping | None = None,
                               require_entry: bool = False) -> dict:
        """Read configuration on user actions, never on the position poll timer.

        An adapter without a configuration reader reports unknown. Historical
        order parameters are intentions, not observations of the exchange.
        """
        async def read(role, account_id, leg):
            if leg.market != MARKET_PERP:
                return None, None
            try:
                async with self.adapters.lease(account_id) as adapter:
                    requested = (opening_margin or {}).get(role)
                    if requested is not None and uses_order_margin(leg):
                        value = await adapter.read_margin(leg, opening_mode=requested["mode"])
                    else:
                        reader = getattr(adapter, "read_margin", None)
                        value = await reader(leg) if reader is not None else None
                if value is not None and not isinstance(value, (LegMargin, PositionLeverage)):
                    raise ValueError("invalid venue margin observation")
                return value and value.as_payload(), None
            except UnsupportedAccountMargin:
                if require_entry:
                    raise GuardPublicError(ACCOUNT_MARGIN_UNSUPPORTED, exchange=leg.exchange) from None
                return None, None
            except Exception as exc:
                log.warning("margin read failed exchange=%s error=%s", leg.exchange, type(exc).__name__)
                return None, dict(exchange=leg.exchange, code="venue_setup_failed")

        (buy, buy_error), (sell, sell_error) = await _read_together(
            read("buy", scope.buy_account_id, scope.buy_leg), read("sell", scope.sell_account_id, scope.sell_leg))
        return dict(margin=dict(buy=buy, sell=sell), checkedAt=int(time.time() * 1000),
                    errors=[error for error in (buy_error, sell_error) if error is not None])

    @staticmethod
    def leverage_request(payload: Mapping[str, object]) -> tuple[ExecutionScope, dict[str, int]]:
        scope = parse_scope(payload.get("scope"))
        changes = payload.get("leverage")
        legs = {"buy": (scope.buy_leg, scope.buy_account_id), "sell": (scope.sell_leg, scope.sell_account_id)}
        if not isinstance(changes, dict) or not changes or changes.keys() - legs.keys():
            raise GuardProtocolError("invalid leverage changes")
        for role, value in changes.items():
            leg, _ = legs[role]
            if (leg.market != MARKET_PERP or type(value) is not int
                    or not LEVERAGE_MIN <= value <= LEVERAGE_MAX):
                raise GuardProtocolError("invalid leverage")
        return scope, changes

    def _authorize_margin_write(self, account_id: str, leg: LegKey, adapter, margin: LegMargin | None) -> None:
        if reason := self._dispatch_unavailable(account_id, adapter):
            raise PermissionError(reason)
        # Account modes cannot be switched by setup. A newer observation can
        # invalidate the write while it waits for the venue request budget.
        if self._uses_account_margin(leg) and (reason := adapter.opening_margin_refusal(leg, margin)):
            raise GuardPublicError(reason, exchange=leg.exchange)

    async def set_leverage(self, payload: Mapping[str, object], *, expected: dict | None = None) -> dict:
        scope, changes = self.leverage_request(payload)
        legs = {"buy": (scope.buy_leg, scope.buy_account_id), "sell": (scope.sell_leg, scope.sell_account_id)}
        locks = self._deal_locks
        # Match place_portion's role order so no order can be dispatched mid-change.
        async with (
            locks.hold(("claim", scope.grant_id)),
            locks.hold((scope.deal_id, "buy")),
            locks.hold((scope.deal_id, "sell")),
        ):
            await self._grant_for_scope(scope)
            await self.store.require_idle_position(scope, changes)
            before = await self._margin_settings(scope)
            for role in changes:
                actual = before["margin"][role]
                if actual is None or "leverage" not in actual or (expected is not None and actual != expected[role]):
                    leg, _ = legs[role]
                    raise GuardPublicError("venue_setup_failed", exchange=leg.exchange)
            await self.store.record_margin_change(scope, changes, before, finished=False)
            for role, value in changes.items():
                if before["margin"][role]["leverage"] == value:
                    continue
                leg, account_id = legs[role]
                target = LegMargin(before["margin"][role]["mode"], value)
                try:
                    async with self.adapters.lease(account_id) as adapter:
                        async def authorize():
                            grant = await self._grant_for_scope(scope)
                            if grant[f"{role}_account_state"] != "active":
                                raise GuardPublicError("account_check_required", exchange=leg.exchange)
                            await self.store.require_idle_position(scope, (role,))
                            self._authorize_margin_write(account_id, leg, adapter, target)

                        async def authorize_write():
                            position = await self.positions.rest(adapter, account_id, leg)
                            qty = position.signed_qty
                            if (not math.isfinite(qty) or qty == 0
                                    or (uses_order_margin(leg) and position.margin_mode != target.mode)):
                                raise GuardPublicError("position_check_required", exchange=leg.exchange)
                            if (qty > 0) != (role == "buy"):
                                raise GuardPublicError("position_direction_mismatch", exchange=leg.exchange)
                            await authorize()

                        await authorize()
                        with dispatch_scope(authorize=authorize_write):
                            await adapter.set_leverage(leg, value, mode=target.mode)
                except (GuardPublicError, PermissionError):
                    break
                except Exception as exc:
                    log.warning("leverage change failed exchange=%s error=%s", leg.exchange, type(exc).__name__)

            # Read the actual outcome, including partial changes and lost acknowledgements.
            after = await self._margin_settings(scope)
            after["errors"] = [
                dict(exchange=legs[role][0].exchange, code="venue_setup_failed")
                for role, value in changes.items()
                if after["margin"][role] != {"mode": before["margin"][role]["mode"], "leverage": value}
            ]
            await self.store.record_margin_change(scope, changes, after, finished=True)
            return after

    async def _check_margin(self, scope: ExecutionScope, params: Mapping[str, object], *, initial: bool) -> dict:
        expected = params.get("margin") or {}
        observed = await self._margin_settings(scope, opening_margin=expected, require_entry=True)
        if observed["errors"]:
            raise GuardPublicError("venue_setup_failed", exchange=observed["errors"][0]["exchange"])
        for role, leg in (("buy", scope.buy_leg), ("sell", scope.sell_leg)):
            value, actual = expected.get(role), observed["margin"][role]
            if actual is None:
                if uses_order_margin(leg):
                    raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
                if initial:
                    continue  # Account setup succeeded on a venue without a reader.
            elif value and value.get("scope") == "account" and actual["mode"] != value["mode"]:
                raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
            elif requires_order_leverage(leg.exchange, actual["mode"]):
                if value is None:
                    raise GuardPublicError(ORDER_LEVERAGE_REQUIRED, exchange=leg.exchange)
                if value["mode"] == actual["mode"]:
                    continue
            elif initial and not uses_order_margin(leg) and "leverage" not in actual:
                # Effective leverage cannot verify an account setting.
                if value is not None and value["mode"] == actual["mode"]:
                    continue
            if value is not None and (actual is None or actual["mode"] != value["mode"]
                                      or actual.get("leverage") != value["leverage"]):
                raise GuardPublicError("venue_setup_failed", exchange=leg.exchange)
        return observed

    def _uses_account_margin(self, leg: LegKey) -> bool:
        spec = self.credential_specs.get(leg.exchange)
        return leg.market == MARKET_PERP and spec is not None and spec.account_margin_mode

    @staticmethod
    async def _verified_account_mode(adapter, leg: LegKey, requested: str | None, *, max_age: float) -> str:
        try:
            mode = await adapter.account_margin_mode(max_age=max_age)
        except UnsupportedAccountMargin:
            raise GuardPublicError(ACCOUNT_MARGIN_UNSUPPORTED, exchange=leg.exchange) from None
        if mode not in MARGIN_MODES:
            raise TransportError("account margin mode is unconfirmed")
        if requested is not None and mode != requested:
            raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
        return mode

    async def _instrument_for_margin(
        self, adapter, leg: LegKey, mode: object, *, purpose: Literal["instrument", "preview", "setup"] = "instrument",
    ) -> InstrumentMeta:
        if mode is not None and (not isinstance(mode, str) or mode not in MARGIN_MODES):
            raise GuardProtocolError("invalid margin mode")
        meta = await read_instrument(adapter, leg, opening=purpose != "instrument")
        if leg.market != MARKET_PERP or (mode is None and purpose != "preview"):
            return meta
        if mode is not None and meta.margin_modes is not None and mode not in meta.margin_modes:
            raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
        max_age = self.guard_settings.reverify_cache_sec
        if self._uses_account_margin(leg):
            actual = await self._verified_account_mode(adapter, leg, mode, max_age=0 if purpose == "setup" else max_age)
            if meta.margin_modes is not None and actual not in meta.margin_modes:
                raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
            if purpose == "preview":
                return dataclasses.replace(meta, margin_modes=(actual,))
        elif mode is not None and (read := getattr(adapter, "account_margin_modes", None)):
            modes = await read(mode, max_age=max_age)
            if modes is not None and mode not in modes:
                raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
        return meta

    async def _apply_setup(self, scope: ExecutionScope, grant: Mapping[str, object]) -> None:
        """Put both legs on their confirmed setup and open their private streams.

        Both legs are validated on their leased adapters before either account
        changes. Position mode belongs to the account, so its legs follow one
        another; separate accounts do not wait for each other. A refused leg
        lets the other account finish the setup it has begun.
        """
        legs = []

        async def authorize():
            await self.store.order_authorization(scope, allow_pending=True)
            if await self.store.is_halted():
                raise GuardPublicError("trading_halted")
            current = await self._grant_for_scope(scope, allow_pending=True)
            if {current["buy_account_state"], current["sell_account_state"]} != {"active"}:
                raise GuardPublicError("account_check_required")
            for account_id, leg, adapter, margin in legs:
                self._authorize_margin_write(account_id, leg, adapter, margin)

        async def validate(_account_id, leg, adapter, margin):
            if margin is not None:
                with _venue_unavailable(leg.exchange):
                    await self._instrument_for_margin(adapter, leg, margin.mode, purpose="setup")

        async def configure(account_id, leg, adapter, margin):
            await authorize()
            try:
                with _venue_unavailable(leg.exchange), dispatch_scope(authorize=authorize):
                    if self._uses_account_margin(leg):
                        # The pair just verified the mode. Only leverage is writable.
                        error = await adapter.set_leverage(leg, margin.leverage, mode=margin.mode)
                    else:
                        error = await adapter.prepare_leg(leg, margin.mode, margin.leverage)
            except (PermissionError, GuardPublicError):
                raise
            except Exception as exc:
                error = repr(exc)
            if error:
                log.warning("venue setup rejected account_id=%s leg=%s: %s", account_id, leg.id, error)
                raise GuardPublicError(next(
                    (code for code in (SETUP_ERROR_POSITION_MODE_MISMATCH, SETUP_ERROR_MARGIN_MODE_UNAVAILABLE)
                     if str(error).startswith(f"{code}:")), "venue_setup_failed"), exchange=leg.exchange)

        async def prepare(account_legs):
            for account_id, leg, adapter, margin in account_legs:
                if margin is not None:
                    await configure(account_id, leg, adapter, margin)
                # Only now: a stream that meets the account before its one-way
                # mode is set would keep the refusal.
                self.positions.expect(adapter, account_id, leg)

        async with AsyncExitStack() as held:
            for role, account_id, leg in (("buy", scope.buy_account_id, scope.buy_leg),
                                          ("sell", scope.sell_account_id, scope.sell_leg)):
                try:
                    adapter = await held.enter_async_context(self.adapters.lease(account_id))
                except (CredentialVerificationError, CredentialVerificationUnavailable, TransportError) as exc:
                    raise _account_read_error(exc, leg) from exc
                legs.append((account_id, leg, adapter,
                             _leg_margin(grant, role) if leg.market == MARKET_PERP else None))
            await _read_together(*(validate(*item) for item in legs))
            # Also after a cancellation, every started setup ends before its lease.
            outcomes = await asyncio.gather(*(
                prepare([item for item in legs if item[0] == account_id])
                for account_id in dict.fromkeys(item[0] for item in legs)
            ), return_exceptions=True)
            for outcome in outcomes:
                if outcome is not None:
                    raise outcome

    def _recheck_in_background(self, account_id: str) -> None:
        """Run the normal verification after a receipt or session refusal.

        One check per account at a time: proofs that arrive while it runs earn
        one more check, which reads the account after them, so a retried or
        repeated confirmation never queues a venue check per call. A failed
        check keeps the restrictions and is not retried.
        """
        if account_id in self._account_rechecks:
            self._account_rechecks[account_id] = True
            return
        self._account_rechecks[account_id] = False

        async def heal():
            try:
                while True:
                    self._account_rechecks[account_id] = False
                    try:
                        await self._check_account(account_id, fresh=True, reconcile=False)
                    except Exception as exc:
                        # Expected expiry is reported by the actual account
                        # verification, not once per replayed journal receipt.
                        if not isinstance(exc, GuardPublicError) or exc.code != BINANCE_ALPHA_SESSION_EXPIRED:
                            log.warning("account recheck unavailable account_id=%s error=%s", account_id, type(exc).__name__)
                    if not self._account_rechecks[account_id]:
                        return
            finally:
                del self._account_rechecks[account_id]

        self.router.background(heal(), name=f"account-recheck:{account_id}")

    async def _load_form_check(self, account_id: str) -> dict | GuardPublicError:
        self._form_checks.prune_expired()
        try:
            return await self._check_account(account_id, reconcile=False)
        except GuardPublicError as exc:
            return exc

    async def _check_for_forms(self, account_id: str) -> dict:
        """The automatic check behind every open trade form of an account.

        The forms share one check. A failed one answers all of them for as long
        as a successful proof would be reused, so open tabs never press a
        failing venue. Orders, deal starts and explicit rechecks do not wait
        for this pause.
        """
        checked = await self._form_checks.get(account_id)
        if isinstance(checked, GuardPublicError):
            raise GuardPublicError(checked.code, exchange=checked.exchange, account_id=account_id,
                                   retry_after_seconds=checked.retry_after_seconds)
        self._form_checks.invalidate(account_id)  # The pool decides how long a proof stays good.
        return checked

    async def _check_account(
        self, account_id: str, *, fresh: bool = False, reconcile: bool = True,
        reviewed_at: str | None = None, rebuild: bool = False, retry_expired: bool = False,
        opening_legs: Iterable[LegKey] = (),
    ) -> dict:
        return (await self._check_accounts(
            (account_id,), fresh=fresh, reconcile=reconcile, reviewed_at=reviewed_at, rebuild=rebuild,
            retry_expired=retry_expired, opening_legs=((account_id, leg) for leg in opening_legs),
        ))[0]

    @staticmethod
    def _can_close_after_verification_refusal(phase: str, exc: GuardPublicError, markets: set[str]) -> bool:
        # The close still needs its grant, confirmed position and verified route.
        cause = exc.__cause__
        return (phase == "close" and exc.exchange == "bitget" and exc.code == "withdrawal_permission_enabled"
                and isinstance(cause, CredentialPolicyViolation) and markets.issubset(cause.close_markets))

    async def _check_accounts(
        self, account_ids: Iterable[str], *, fresh: bool = False, reconcile: bool = True,
        reviewed_at: str | None = None, rebuild: bool = False, retry_expired: bool = False,
        opening_legs: Iterable[tuple[str, LegKey]] = (),
    ) -> list[dict]:
        """Check distinct accounts together while their shared route stays fixed.

        Fresh proof and adapter replacement are separate requests: automatic
        recovery preserves private feeds and confirmed Alpha expiry.
        Rotation and route handover use this same user lock. Recovery runs
        outside it to preserve the deal/route lock order. Child checks are
        drained on failure or cancellation before the route can change.
        """
        account_ids = tuple(dict.fromkeys(account_ids))
        opening_markets: dict[str, set[str]] = {}
        for account_id, leg in opening_legs:
            opening_markets.setdefault(account_id, set()).add(leg.market)
        expected = [await self.store.active_credentials(account_id) for account_id in account_ids]
        if not expected:
            return []
        user_id = int(expected[0]["user_id"])
        if any(int(account["user_id"]) != user_id for account in expected):
            raise PermissionError("exchange accounts must belong to one user")
        if not retry_expired:
            for account_id, account in zip(account_ids, expected):
                if account.get("verification_error") == BINANCE_ALPHA_SESSION_EXPIRED:
                    raise GuardPublicError(BINANCE_ALPHA_SESSION_EXPIRED, exchange="binalpha", account_id=account_id)
        # A stream refusal still needs one credential proof before any companion HTTP.
        refused = {
            account_id for account_id, account in zip(account_ids, expected)
            if not rebuild and self.adapters.cached_refusal(
                account_id, attention_reason=account.get("attention_reason"))
        }
        checked_first = refused if reconcile else set()
        if checked_first:
            # Do not launch companion recovery while a required key is known
            # to fail. The non-reconciling check takes and releases the route
            # lock; recovery below can then take deal locks without inversion.
            await self._check_accounts(
                (account_id for account_id in account_ids if account_id in checked_first),
                fresh=fresh, reconcile=False, reviewed_at=reviewed_at, rebuild=rebuild,
            )
            expected = [await self.store.active_credentials(account_id) for account_id in account_ids]
        for account_id, account in zip(account_ids, expected):
            if reconcile and account["state"] == "needs_attention":
                await self.recover_unresolved_attempts(account_id=account_id, restore_accounts=False,
                                                       automatic=not rebuild)

        async def check(account_id: str, account: dict) -> dict:
            with timing_context(exchange=str(account["exchange"]), account_id=account_id):
                return await self._check_account_locked(
                    account_id,
                    fresh=fresh and account_id not in checked_first,
                    rebuild=rebuild,
                    reviewed_at=reviewed_at,
                    retry_expired=retry_expired,
                    opening_markets=opening_markets.get(account_id),
                )

        # No database transaction or lock is held over the venue requests.
        async with AsyncExitStack() as route:
            with timed("account_route_wait"):
                await route.enter_async_context(self.router.hold(user_id))
            unrouted = next(((account_id, account) for account_id, account in zip(account_ids, expected)
                             if account.get("egress_id") is None), None)
            if unrouted is not None:
                account_id, account = unrouted
                try:
                    await self.router.assign(user_id)
                except (CredentialVerificationUnavailable, TransportError) as exc:
                    raise _venue_unavailable_error(exc, str(account["exchange"]), account_id=account_id) from exc
            checked = {}
            for account_id, account in zip(account_ids, expected):
                if account_id in refused:
                    checked[account_id] = await check(account_id, account)
            pending = [(account_id, account) for account_id, account in zip(account_ids, expected)
                       if account_id not in checked]
            checked.update(zip((account_id for account_id, _ in pending),
                               await _read_together(*(check(account_id, account)
                                                      for account_id, account in pending))))
        return [checked[account_id] for account_id in account_ids]

    async def _check_account_locked(
        self, account_id: str, *, fresh: bool, rebuild: bool, reviewed_at: str | None, retry_expired: bool,
        opening_markets: set[str] | None,
    ) -> dict:
        """Verify one account with the caller holding its user's route lock."""
        if rebuild:
            self._form_checks.invalidate(account_id)  # The user asks for a newer answer.
        expected = await self.store.active_credentials(account_id)
        if not retry_expired and expected.get("verification_error") == BINANCE_ALPHA_SESSION_EXPIRED:
            raise GuardPublicError(BINANCE_ALPHA_SESSION_EXPIRED, exchange="binalpha", account_id=account_id)
        if reviewed_at is not None:
            try:
                reviewed = datetime.fromisoformat(reviewed_at)
            except ValueError as exc:
                raise GuardProtocolError("reviewedAt is invalid") from exc
            if reviewed.tzinfo is None:
                raise GuardProtocolError("reviewedAt is invalid")
            if expected["updated_at"] != reviewed:
                raise GuardPublicError("position_check_required")
        fresh = fresh or expected["state"] == "needs_attention"
        has_proof = expected.get("verified_at") is not None

        async def commit(result: dict, fresh_proof: bool) -> dict:
            if expected["exchange"] == "lighter" and not self.store.accepts_credentials(
                "lighter", result.get("withdrawalDisabled"), None,
            ):
                raise CredentialPolicyViolation("withdrawal_permission_unverified")
            remote_account_id = result.pop("remoteAccountId", None)
            return await self.store.apply_account_verification(
                account_id=account_id, expected=expected,
                remote_account_id=str(remote_account_id) if remote_account_id is not None else None,
                verification=result, fresh_proof=fresh_proof,
            )

        try:
            # Execution uncertainty needs a new venue proof (`fresh`), not
            # retirement of otherwise healthy private position feeds.
            if expected.get("egress_id") is not None and not expected.get("egress_verified"):
                account = await self.router.verify_current(expected, commit=commit, force=retry_expired)
            else:
                account = await self.adapters.verify(
                    account_id, commit=commit, fresh=fresh,
                    rebuild=rebuild or expected.get("attention_reason") not in (None, BINANCE_ALPHA_SESSION_EXPIRED),
                )
        except CredentialVerificationError as exc:
            code = str(exc)[:120] or "credential_check_failed"
            if isinstance(exc, CredentialPolicyViolation) or code == BINANCE_ALPHA_SESSION_EXPIRED:
                await self.store.mark_account_attention(
                    account_id=account_id, reason=code, expected=expected,
                )
            elif has_proof:
                await self.store.record_verification_issue(expected=expected, code=code)
            raise GuardPublicError(code, exchange=str(expected["exchange"]), account_id=account_id) from exc
        except (CredentialVerificationUnavailable, TransportError) as exc:
            exchange = str(expected["exchange"])
            rejection = getattr(exc, "reject_class", None)
            if rejection is RejectClass.PERMISSION:
                await self.store.mark_account_attention(account_id=account_id, reason="credential_check_failed",
                                                        expected=expected)
                raise GuardPublicError("credential_check_failed", exchange=exchange, account_id=account_id) from exc
            error = _venue_unavailable_error(exc, exchange, account_id=account_id)
            reuse_recent = isinstance(exc, CredentialVerificationUnavailable) and exc.reuse_recent
            if has_proof:
                await self.store.record_verification_issue(
                    expected=expected, code=error.code if reuse_recent else "account_check_required",
                )
            if (reuse_recent and opening_markets and not fresh and not rebuild and has_proof
                    and expected.get("egress_verified")):
                recent = await self.store.recently_verified_account(
                    account_id=account_id, expected=expected, markets=opening_markets,
                )
                if recent is not None:
                    log.info("opening uses recent account verification exchange=%s account=%s", exchange, account_id)
                    return recent
            raise error from exc
        except RemoteAccountChangedError as exc:
            await self.store.mark_account_attention(
                account_id=account_id, reason="remote_account_changed", expected=expected,
            )
            raise GuardPublicError("remote_account_changed", exchange=str(expected["exchange"]), account_id=account_id) from exc
        if account["state"] == "disconnected":
            await self.adapters.drop(account_id)
            return account
        for market in sorted(opening_markets or ()):
            if (code := market_refusal(account["verification"], market)) is not None:
                raise GuardPublicError(code, exchange=str(expected["exchange"]), account_id=account_id)
        return account

    async def _taker_fee(self, adapter, leg: LegKey) -> float:
        try:
            return await taker_fee_for(adapter, leg, self.fees)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc

    async def _preflight(self, payload: Mapping[str, object]) -> dict:
        """Check exactly the account roles that will receive an order."""
        scope = parse_scope(payload.get("scope"))
        phase = require_string(payload.get("phase"), "phase", max_length=8)
        if phase not in ("open", "close"):
            raise GuardProtocolError("phase is invalid")
        protective = payload.get("protective", False)
        if not isinstance(protective, bool) or (protective and phase != "close"):
            raise GuardProtocolError("protective is invalid")
        check_credentials = payload.get("checkCredentials", False)
        if not isinstance(check_credentials, bool):
            raise GuardProtocolError("checkCredentials is invalid")
        raw_roles = payload.get("legRoles")
        if (
            not isinstance(raw_roles, list)
            or not raw_roles
            or any(role not in ("buy", "sell") for role in raw_roles)
            or len(set(raw_roles)) != len(raw_roles)
        ):
            raise GuardProtocolError("legRoles is invalid")
        selected = tuple(
            (role, leg, account_id)
            for role, leg, account_id in (
                ("buy", scope.buy_leg, scope.buy_account_id),
                ("sell", scope.sell_leg, scope.sell_account_id),
            )
            if role in raw_roles
        )

        async def check_account(account_id: str) -> None:
            try:
                await self._check_account(account_id, opening_legs=(
                    leg for _, leg, owner in selected if phase == "open" and owner == account_id
                ))
            except GuardPublicError as exc:
                markets = {leg.market for _, leg, owner in selected if owner == account_id}
                if not self._can_close_after_verification_refusal(phase, exc, markets):
                    raise

        grant = await self._grant_for_scope(scope)

        if phase == "open":
            await self.store.order_authorization(scope)
            if await self.store.is_halted():
                return {"ready": False, "reason": "trading_halted", "alphaAccounts": []}
        refusals = {
            account_id: self.adapters.cached_refusal(account_id,
                attention_reason=grant.get(f"{role}_account_attention_reason"))
            for role, _, account_id in selected
        }
        probed: dict[str, str] = {}
        if check_credentials and any(refusals.values()):
            for _, _, account_id in selected:
                if not refusals[account_id]:
                    continue
                try:
                    await check_account(account_id)
                except GuardPublicError as exc:
                    refusals[account_id] = exc.code
                else:
                    refusals[account_id] = None
                    probed[account_id] = "ready"
            grant = await self._grant_for_scope(scope)
        if any(refusals.values()):
            return {
                "ready": False,
                "reason": account_readiness_status(next(code for code in refusals.values() if code)),
                "alphaAccounts": [
                    {"accountId": account_id,
                     "status": account_readiness_status(refusals[account_id])
                     if refusals[account_id] else probed.get(
                         account_id, "attention" if grant[f"{role}_account_state"] == "needs_attention" else "ready",
                     )}
                    for role, leg, account_id in selected if leg.exchange == "binalpha"
                ],
            }
        for role, _, account_id in selected:
            if account_id in probed:
                continue
            state = str(grant[f"{role}_account_state"])
            if check_credentials or state == "needs_attention":
                try:
                    await check_account(account_id)
                    probed[account_id] = "ready"
                except GuardPublicError as exc:
                    probed[account_id] = account_readiness_status(exc.code)
        if probed:
            grant = await self._grant_for_scope(scope)

        alpha_statuses: list[dict] = []
        taker_fees: dict[str, float] = {}
        has_account_fees = False
        fees_ready = True
        ready = True
        reason = ""
        for role, leg, account_id in selected:
            state = str(grant[f"{role}_account_state"])
            alpha = leg.exchange == "binalpha"
            allowed = (
                state == "active"
                if phase == "open"
                else state in ("active", "closing_only", "needs_attention")
            )
            status = probed.get(account_id, "attention" if state == "needs_attention" else "ready")
            if account_id in probed or alpha:
                allowed = allowed and status == "ready"
            if alpha and state == "needs_attention" and status == "ready":
                # Keep placement blocked while receipts still await acknowledgement.
                allowed = False
                reason = reason or "attention"
            if not allowed and not reason:
                reason = status if status != "ready" else "account_unavailable"
            if allowed:
                async with AsyncExitStack() as held:
                    try:
                        adapter = await held.enter_async_context(self.adapters.lease(account_id))
                        if self.router.usable(adapter) and (prepare := getattr(adapter, "prepare", None)) is not None:
                            await prepare()
                    except CredentialVerificationError as exc:
                        adapter = None
                        status = "expired" if str(exc) == BINANCE_ALPHA_SESSION_EXPIRED else "attention"
                        reason = reason or status
                    except NotSentError:
                        adapter = None  # the key is not verified for the user's current IP
                    except TransportError:
                        adapter = None
                        status = "temporarily_unavailable"
                        reason = reason or status
                    if adapter is None or not self.router.usable(adapter):
                        allowed = False
                        reason = reason or "route_unavailable"
                    else:
                        if not protective and (leg.exchange in LIGHTER_VENUES or getattr(adapter, "taker_fee", None) is not None):
                            has_account_fees = True
                            try:
                                taker_fees[role] = await self._taker_fee(adapter, leg)
                            except GuardPublicError:
                                fees_ready = False
                                allowed = False
                                reason = reason or "fees_unavailable"
                        feed = self.positions.feed(adapter, account_id, leg)
                        if feed is not None:
                            failure = feed.failure(leg)
                            if failure is not None and failure.reject_class is RejectClass.POSITION_MODE:
                                raise _account_read_error(failure, leg)
                            if phase == "open" and not feed.usable(leg):
                                allowed = False
                                reason = reason or "position_stream"
            if alpha:
                alpha_statuses.append({"accountId": account_id, "status": status})
            ready = ready and allowed
        result = {
            "ready": ready,
            "reason": reason or None,
            "alphaAccounts": alpha_statuses,
            **({"takerFees": taker_fees, "feesReady": fees_ready} if has_account_fees else {}),
        }
        if phase == "open":
            # Query after the account awaits: this is the current remainder,
            # not an extra full interval measured from the preflight reply.
            wait = max((self.adapters.budget.mexc_contract_order_delay(account_id)
                        for _, leg, account_id in selected
                        if leg.exchange == "mexc" and leg.market == MARKET_PERP), default=0.0)
            if wait > 0:
                result["entryWaitSec"] = wait
        return result

    async def _position_events(self, payload):
        """Stream position updates for subscribed grants.

        `add` subscribes a grant and `remove` releases it. Each update carries
        its grant ID. An account holds one adapter lease while it has subscribers.
        When that adapter is retired, its subscribers move to the current one.
        """
        heartbeat = require_number(payload.get("heartbeatSec"), "heartbeatSec")
        if not 0 < heartbeat <= self.guard_settings.request_timeout_sec:
            raise GuardProtocolError("invalid position event subscription")
        changes = payload["changes"]
        changed = asyncio.Event()
        sources: dict[str, dict] = {}  # account -> its lease, feeds and maintenance
        grants: dict[str, dict] = {}  # grant -> {"ref", "legs", "roles", "watches"}
        retry: dict[str, tuple[int, float, str | None]] = {}
        previous: dict[str, dict] = {}
        received = [await anext(changes)]

        async def refresh_fees(owned):
            """One bounded quote per account; never delay position delivery."""
            legs = tuple(owned["fee_legs"])
            rates = {leg: {"feeReady": False} for leg in legs}
            try:
                async with asyncio.timeout(self.guard_settings.request_timeout_sec):
                    refresh = getattr(owned["adapter"], "refresh_taker_fees", None)
                    if refresh is not None:
                        await refresh()
                    for leg in legs:
                        with suppress(GuardPublicError):
                            rates[leg] = {"takerFeePct": await self._taker_fee(owned["adapter"], leg),
                                          "feeReady": True}
            except (TimeoutError, TransportError, ValueError, CredentialVerificationUnavailable):
                pass
            except Exception:
                log.exception("account fee refresh failed")
            finally:
                # Even an unexpected failure revokes the previous quote and
                # schedules the next bounded attempt. Cancellation still exits.
                # A leg that joined during this quote is due at once.
                owned["fees"] = rates
                owned["fee_due"] = (0.0 if owned["fee_legs"].difference(rates)
                                    else time.monotonic() + owned["fee_interval"])
                changed.set()

        async def refresh_account(account, owned):
            """Reuse the account's maintenance task; orders never await it."""
            if account in margin_accounts and time.monotonic() >= owned["margin_due"]:
                # Leave one HTTP request before expiry, at most half a short TTL.
                ttl = self.guard_settings.reverify_cache_sec
                timeout = min(REQUEST_LIFETIME_SEC, self.guard_settings.request_timeout_sec, ttl / 2)
                interval = ttl - timeout
                # Bound retries even if the lease is replaced or the read fails.
                owned["margin_due"] = time.monotonic() + interval
                try:
                    async with asyncio.timeout(timeout):
                        async with self.adapters.lease(account) as adapter:
                            if adapter is owned["adapter"]:
                                owned["margin_due"] = await adapter.refresh_account_margin(interval)
                except (TimeoutError, TransportError, ValueError, CredentialVerificationError, PermissionError, LookupError):
                    pass
                except Exception:
                    log.exception("account margin refresh failed")
            if owned["fee_legs"] and time.monotonic() >= owned["fee_due"]:
                await refresh_fees(owned)
            if not owned["instrument_legs"] or time.monotonic() < owned["instrument_due"]:
                return
            legs = tuple(owned["instrument_legs"])
            try:
                async with asyncio.timeout(self.guard_settings.request_timeout_sec):
                    # Notification ownership may retain expired Alpha adapters.
                    # Public refresh still uses ordinary account admission.
                    async with self.adapters.lease(account) as adapter:
                        if adapter is owned["adapter"]:
                            await adapter.refresh_instruments(legs)
            except (TimeoutError, TransportError, ValueError, CredentialVerificationError, PermissionError, LookupError):
                pass
            except Exception:
                log.exception("account instrument refresh failed")
            finally:
                # Failed reads never extend the SDK cache's validity. A cold
                # order still has to obtain current constraints itself.
                owned["instrument_due"] = (0.0 if owned["instrument_legs"].difference(legs)
                                           else time.monotonic() + owned["instrument_interval"])
                changed.set()

        async def refresh_liquidations(owned):
            positions = owned["liquidation_legs"]
            interval = self.guard_settings.liquidation_poll_sec
            started = time.monotonic()
            delay = interval
            prices = {}
            try:
                async with asyncio.timeout(min(interval, self.guard_settings.request_timeout_sec)):
                    result = await owned["liquidation_reader"]({symbol: proof[2] for symbol, proof in positions.items()})
                prices = {symbol: parse_liquidation_price(result.get(symbol), allow_zero=True) for symbol in positions}
                owned["liquidation_failures"] = 0
            except Exception as exc:
                # An advisory read cannot change the account's readiness or
                # invalidate the private feed, even on an unexpected response.
                failures = owned["liquidation_failures"]
                owned["liquidation_failures"] = failures + 1
                retry_after = exc.retry_after_sec if isinstance(exc, NotSentError) else None
                delay = max(interval, backoff_delay(failures), retry_after or 0.0)
                started = time.monotonic()
                log.debug("liquidation prices unavailable: %s", type(exc).__name__)
            owned["liquidations"] = {symbol: (proof, prices.get(symbol)) for symbol, proof in positions.items()
                                     if owned["liquidation_legs"].get(symbol) == proof}
            owned["liquidation_due"] = started + delay if owned["liquidation_legs"] else 0.0
            changed.set()

        def maintenance_due(account, owned):
            return min(owned["fee_due"] if owned["fee_legs"] else math.inf,
                       owned["margin_due"] if account in margin_accounts else math.inf,
                       owned["instrument_due"] if owned["instrument_legs"] else math.inf)

        async def source(account: str) -> dict:
            current = sources.get(account)
            if current is None:
                stack = AsyncExitStack()
                try:
                    # Building a notification subscription sends no Alpha REST
                    # requests. Its expired leg must not hide healthy Binance.
                    adapter = await stack.enter_async_context(self.adapters.lease(account, allow_expired=True))
                except BaseException:
                    await stack.aclose()
                    raise
                interval = min(heartbeat, getattr(adapter, "fee_refresh_interval_sec", heartbeat))
                current = sources[account] = {
                    "stack": stack, "adapter": adapter, "feeds": set(), "maintenance_task": None,
                    "fee_legs": set(), "fees": {}, "fee_due": 0.0, "fee_interval": interval,
                    "margin_due": 0.0,
                    "instrument_legs": set(), "instrument_due": 0.0,
                    "instrument_interval": getattr(adapter, "instrument_refresh_interval_sec", interval),
                    "liquidation_reader": getattr(adapter, "liquidation_prices", None),
                    "liquidation_task": None,
                    "liquidation_legs": {}, "liquidations": {}, "liquidation_due": 0.0, "liquidation_failures": 0,
                }

                async def stop_maintenance():
                    tasks = [task for key in ("maintenance_task", "liquidation_task") if (task := current[key]) is not None]
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)

                stack.push_async_callback(stop_maintenance)
            return current

        def release(sub):
            for unwatch in sub["watches"]:
                unwatch()
            sub["roles"], sub["watches"] = None, ()

        async def subscribe(sub):
            user, deal_id, grant_id = sub["ref"]
            grant = await self.store.execution_scope(grant_id=grant_id, deal_id=deal_id, user_id=user, allow_pending=True)
            # A grant's accounts never change: they keep their leases while it
            # resubscribes after a retired adapter.
            sub["legs"] = tuple((str(grant[f"{role}_account_id"]), parse_leg(grant[f"{role}_leg"]))
                                for role in ("buy", "sell"))
            roles, watches, watched = {}, [], set()
            try:
                for role, (account, leg) in zip(("buy", "sell"), sub["legs"]):
                    owned = await source(account)
                    # A new leg is quoted and prepared now, not an interval later.
                    if callable(getattr(owned["adapter"], "refresh_instruments", None)) and leg not in owned["instrument_legs"]:
                        owned["instrument_legs"].add(leg)
                        owned["instrument_due"] = 0.0
                    if ((leg.exchange in LIGHTER_VENUES or getattr(owned["adapter"], "taker_fee", None) is not None)
                            and leg not in owned["fee_legs"]):
                        owned["fee_legs"].add(leg)
                        owned["fee_due"] = 0.0
                    feed = self.positions.feed(owned["adapter"], account, leg)
                    roles[role] = (account, feed, leg)
                    if feed is None:
                        continue
                    if feed not in owned["feeds"]:
                        owned["feeds"].add(feed)
                        feed.listeners.add(changed.set)
                        owned["stack"].callback(feed.listeners.discard, changed.set)
                    if (feed, feed.key(leg)) not in watched:
                        watched.add((feed, feed.key(leg)))
                        watches.append(feed.watch(leg))
            except BaseException:
                for unwatch in watches:
                    unwatch()
                raise
            sub["roles"], sub["watches"] = roles, tuple(watches)

        def apply(change):
            add, remove = change.get("add"), change.get("remove")
            if not isinstance(add, list) or not isinstance(remove, list):
                raise GuardProtocolError("invalid position event change")
            for grant_id in remove:
                sub = grants.pop(require_string(grant_id, "grantId", max_length=32), None)
                if sub is None:
                    raise GuardProtocolError("unknown position event grant")
                release(sub)
                retry.pop(grant_id, None)
                previous.pop(grant_id, None)
            for ref in add:
                if not isinstance(ref, list) or len(ref) != 3:
                    raise GuardProtocolError("invalid grant reference")
                user, deal_id, grant_id = ref
                user = require_int(user, "userId")
                deal_id = require_string(deal_id, "dealId", max_length=32)
                grant_id = require_string(grant_id, "grantId", max_length=32)
                if grant_id in grants:
                    raise GuardProtocolError("duplicate grant subscription")
                grants[grant_id] = {"ref": (user, deal_id, grant_id), "legs": (), "roles": None, "watches": ()}
                retry[grant_id] = (0, 0.0, None)

        async def release_unused():
            """An account keeps its lease and maintenance only for subscribed legs."""
            used = {}
            for sub in grants.values():
                for account, leg in sub["legs"]:
                    used.setdefault(account, set()).add(leg)
            for account in [account for account in sources if account not in used]:
                await sources.pop(account)["stack"].aclose()
            for account, owned in sources.items():
                owned["fee_legs"] &= used[account]
                owned["instrument_legs"] &= used[account]

        async def receive():
            try:
                async for change in changes:
                    received.append(change)
                    changed.set()
            finally:
                changed.set()  # a closed or failed channel ends the loop

        receiver = asyncio.create_task(receive())
        try:
            while True:
                changed.clear()
                if receiver.done():
                    receiver.result()  # a malformed change fails the channel; EOF closes it
                    return
                membership = bool(received)
                for change in received:
                    apply(change)
                received.clear()
                updates = {}
                for grant_id, (failures, due, previous_reason) in tuple(retry.items()):
                    if time.monotonic() < due:
                        continue
                    try:
                        await subscribe(grants[grant_id])
                        retry.pop(grant_id)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        if any(isinstance(error, CredentialVerificationError)
                               and str(error) == BINANCE_ALPHA_SESSION_EXPIRED for error in (exc, exc.__cause__)):
                            reason = BINANCE_ALPHA_SESSION_EXPIRED
                        elif isinstance(exc, GuardPublicError):
                            reason = exc.code
                        elif isinstance(exc, TransportError) and exc.reject_class is not None:
                            reason = exc.reject_class.value
                        else:
                            reason = type(exc).__name__
                        retry[grant_id] = (failures + 1, time.monotonic() + backoff_delay(failures), reason)
                        if reason != previous_reason:
                            log.warning("private position subscription unavailable grant=%s reason=%s", grant_id, reason)
                if membership:
                    # After the joining grants: a top-up's successor keeps the
                    # accounts, quotes and maintenance of the grant it replaces.
                    await release_unused()
                liquidation_legs = {}
                margin_accounts = set()
                for grant_id, sub in grants.items():
                    roles = sub["roles"]
                    if roles is None:
                        state = {role: {"supported": True, "ready": False, "revision": 0, "generation": 0} for role in ("buy", "sell")}
                    else:
                        # Feed readiness is separate from account access checks.
                        state = {}
                        for role, (account, feed, leg) in roles.items():
                            position = feed.confirmed_position(leg) if feed is not None else None
                            role_state = state[role] = {
                                "supported": feed is not None,
                                "ready": feed is None or position is not None,
                                "revision": feed.revision(leg) if feed is not None else 0,
                                "generation": feed.generation if feed is not None else 0,
                            }
                            if feed is not None and (failure := feed.failure(leg)) is not None:
                                role_state["errorCode"] = _account_read_error(failure, leg).code
                            owned = sources[account]
                            if leg in owned["fee_legs"]:
                                role_state.update(owned["fees"].get(leg, {"feeReady": False}))
                            if leg.market != MARKET_PERP or position is None:
                                continue
                            if not (position.signed_qty > 0 if role == "buy" else position.signed_qty < 0):
                                continue
                            if (getattr(owned["adapter"], "refresh_account_margin", None) is not None
                                    and self.guard_settings.reverify_cache_sec > 0):
                                margin_accounts.add(account)
                            price = position.liquidation_price
                            if owned["liquidation_reader"] is not None:
                                proof = (role_state["generation"], role_state["revision"], position.signed_qty)
                                liquidation_legs.setdefault(account, {})[leg.raw_symbol] = proof
                                observation = owned["liquidations"].get(leg.raw_symbol)
                                price = observation[1] if observation is not None and observation[0] == proof else None
                            if price is not None:
                                role_state["liquidationPrice"] = price
                    if previous.get(grant_id) != state:
                        updates[grant_id] = state
                        previous[grant_id] = state
                now = time.monotonic()
                for account, owned in sources.items():
                    owned["liquidation_legs"] = liquidation_legs.get(account, {})
                    risk_task = owned["liquidation_task"]
                    if not owned["liquidation_legs"]:
                        owned["liquidations"].clear()
                        if risk_task is not None and not risk_task.done() and not risk_task.cancelling():
                            risk_task.cancel()
                    elif (risk_task is None or risk_task.done()) and now >= owned["liquidation_due"]:
                        with VenueBudget.work("background"):
                            risk_task = owned["liquidation_task"] = asyncio.create_task(refresh_liquidations(owned))
                        risk_task.add_done_callback(lambda _: changed.set())
                    task = owned["maintenance_task"]
                    if (task is None or task.done()) and now >= maintenance_due(account, owned):
                        with VenueBudget.work("background"):
                            task = owned["maintenance_task"] = asyncio.create_task(refresh_account(account, owned))
                        task.add_done_callback(lambda _: changed.set())
                yield updates
                stale = [
                    account for account, owned in sources.items()
                    if retired(owned["adapter"])
                    or any(feed.closed for feed in owned["feeds"])
                ]
                for account in stale:
                    for grant_id, sub in grants.items():
                        if sub["roles"] is not None and any(owner == account for owner, _, _ in sub["roles"].values()):
                            release(sub)
                            retry[grant_id] = (0, 0.0, None)
                    # Release the old generation's lease; its grants resubscribe now.
                    await sources.pop(account)["stack"].aclose()
                if stale:
                    continue
                now = time.monotonic()
                wait = min((max(0.0, due - now) for account, owned in sources.items()
                            for task, due in ((owned["maintenance_task"], maintenance_due(account, owned)),
                                              (owned["liquidation_task"], owned["liquidation_due"]
                                               if owned["liquidation_legs"] else math.inf))
                            if task is None or task.done()), default=heartbeat)
                with suppress(TimeoutError):
                    await asyncio.wait_for(changed.wait(), min(heartbeat, wait))
        finally:
            receiver.cancel()
            for sub in grants.values():
                release(sub)
            await finish_cleanup(asyncio.gather(
                asyncio.gather(receiver, return_exceptions=True),
                *(owned["stack"].aclose() for owned in sources.values()),
            ))

    async def recover_unresolved_attempts(
        self,
        *,
        account_id: str | None = None,
        restore_accounts: bool = True,
        automatic: bool = True,
    ) -> dict:
        await self.quarantine_unresolved_attempts(account_id=account_id)
        attempts = await self.store.list_unresolved_attempts(account_id=account_id)
        unapplied = await self.store.list_unapplied_terminal_fills(
            account_id=account_id
        )
        account_ids = {
            str(attempt["account_id"])
            for attempt in unapplied
        }

        reconciled = 0
        manual_review = 0
        failed = 0
        for snapshot in attempts:
            attempt_account_id = str(snapshot["account_id"])
            client_order_id = str(snapshot["client_order_id"])
            try:
                response = await self._reconcile_locked_attempt(snapshot, automatic=automatic)
                if response is not None:
                    if response.get("ambiguousOrderId") or (
                            automatic and self._recovery_remaining(snapshot) <= 0 and response.get("unknown")):
                        # No new evidence: do not spend credential HTTP either.
                        manual_review += 1
                        continue
                    account_ids.add(attempt_account_id)
                    if response.get("unknown") or float(response.get("filledQty") or 0.0) > 0:
                        # A proven late fill is terminal evidence. Its existing
                        # unapplied receipt still requires manual journal review.
                        manual_review += 1
                    else:
                        reconciled += 1
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                failed += 1
                log.warning("attempt recovery budget exhausted client_order_id=%s", client_order_id)
            except Exception:
                failed += 1
                log.exception(
                    "attempt recovery failed account_id=%s client_order_id=%s",
                    attempt_account_id,
                    client_order_id,
                )
        if restore_accounts:
            for recovered_account_id in account_ids:
                try:
                    async with asyncio.timeout(self.guard_settings.request_timeout_sec):
                        await self._check_account(recovered_account_id, fresh=True, reconcile=False)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    failed += 1
                    log.exception(
                        "recovered account safety check failed account_id=%s",
                        recovered_account_id,
                    )
        remaining = await self.store.list_unresolved_attempts(account_id=account_id)
        unapplied = await self.store.list_unapplied_terminal_fills(
            account_id=account_id
        )
        remaining_count = len(remaining) + len(unapplied)
        return {
            "reconciled": reconciled,
            "manualReviewRequired": (
                manual_review > 0 or failed > 0 or remaining_count > 0
            ),
            "remaining": remaining_count,
        }

    async def quarantine_unresolved_attempts(
        self,
        *,
        account_id: str | None = None,
    ) -> int:
        """Fail closed in Postgres without waiting for any venue network call."""
        return await self.store.quarantine_unresolved_accounts(
            account_id=account_id
        )

    async def expire_uncommitted_grants(self) -> int:
        """Complete expired claim lifecycles without any venue network I/O."""
        expired = await self.store.expire_uncommitted_grants()
        if expired:
            log.info("expired %s uncommitted execution grant(s)", expired)
        return expired

    async def _recheck_account(self, *, user_id: int, account_id: str) -> dict:
        await self.store.recoverable_account(user_id=user_id, account_id=account_id)
        blocked = await self.store.entry_restrictions(account_id)
        try:
            result = await self._check_account(account_id, fresh=True, rebuild=True, retry_expired=True)
        except GuardPublicError as exc:
            if exc.code != "service_unavailable":
                raise
            await asyncio.sleep(self.guard_settings.execution_retry_backoff_sec)
            result = await self._check_account(account_id, fresh=True, rebuild=True, retry_expired=True)
        if blocked and result["state"] == "active" and not result.get("issueCode"):
            # Only the owner's explicit check lifts a refusal, and only the
            # refusals read before it. A venue that exposes the key's pair
            # whitelist keeps the pairs that are still missing from it.
            try:
                async with self.adapters.lease(account_id) as adapter:
                    read = getattr(adapter, "entry_pair_whitelist", None)
                    allowed = await read() if read is not None else None
            except (CredentialVerificationUnavailable, TransportError) as exc:
                raise _venue_unavailable_error(exc, str(result["exchange"]), account_id=account_id) from exc
            await self.store.lift_entry_restrictions(account_id, [
                row for row in blocked if not allowed or row["symbol"] in allowed])
        return result

    async def _acknowledge_account(self, *, user_id: int, account_id: str, reviewed_at: str) -> dict:
        await self.store.recoverable_account(user_id=user_id, account_id=account_id)
        # Confirm the incident actually shown to the user. Reconciliation may
        # discover a different fill, so it belongs to the check action instead.
        account = await self._check_account(account_id, fresh=True, reconcile=False,
                                            reviewed_at=reviewed_at, rebuild=True)
        if account["issueCode"] != "execution_recovery_required":
            return account
        account = await self.store.acknowledge_recovered_attempts(
            user_id=user_id, account_id=account_id,
            expected_updated_at=account["updatedAt"],
        )
        if account["state"] == "disconnected":
            await self.adapters.drop(account_id)
        return account

    async def _submit_credentials(self, user_id: int, payload: Mapping[str, object]) -> dict:
        async with self.router.hold(user_id):
            return await self._activate_credentials(user_id, payload)

    async def _activate_credentials(
        self,
        user_id: int,
        payload: Mapping[str, object],
    ) -> dict:
        account_id = require_string(payload.get("accountId"), "accountId", max_length=32)
        version_id = require_string(
            payload.get("credentialVersionId"),
            "credentialVersionId",
            max_length=32,
        )
        envelope = payload.get("envelope")
        if not isinstance(envelope, dict):
            raise GuardProtocolError("envelope is invalid")
        rename_request = payload.get("rename")
        rename = None
        if rename_request is not None:
            if not isinstance(rename_request, dict):
                raise GuardProtocolError("rename is invalid")
            rename = (require_account_label(rename_request.get("expectedLabel")),
                      require_account_label(rename_request.get("label")))
        key_id = require_string(envelope.get("keyId"), "envelope.keyId", max_length=64)
        account = await self.store.begin_verification(
            user_id=user_id,
            account_id=account_id,
            credential_version_id=version_id,
            key_id=key_id,
            encrypted_payload=envelope,
        )
        adapter = None
        try:
            credentials = self.adapters.decrypt(
                user_id=user_id,
                account_id=account_id,
                credential_version_id=version_id,
                exchange=str(account["exchange"]),
                envelope=envelope,
            )
            assigned = await self.router.assign(user_id)
            current = assigned["current"] or {}
            route = self.adapters.route(current.get("id"), current.get("proxy"))
            adapter = self.adapters.build(credentials, route, account_id=account_id)
            verification = dict(await verify_adapter(adapter))
            if not self.store.accepts_credentials(
                account["exchange"], verification.get("withdrawalDisabled"), verification.get("credentialType"),
            ):
                raise CredentialVerificationError("withdrawal_permission_unverified")
            stored_verification = dict(verification)
            remote_account_id = stored_verification.pop("remoteAccountId", None)
            covered_instruments = None
            if account["exchange"] == "lighter" and account["state"] != "pending":
                covered_instruments = await adapter.rotation_coverage()

            async def activate():
                # publish holds the account lock. New reads wait for the selected
                # key even if the database commits and its reply is lost.
                self.positions.forget_funds(account_id)
                self._form_checks.invalidate(account_id)
                return await self.store.activate_credentials(
                    user_id=user_id,
                    account_id=account_id,
                    credential_version_id=version_id,
                    remote_account_id=remote_account_id,
                    verification=stored_verification,
                    covered_instruments=covered_instruments,
                    egress_id=route.id,
                    rename=rename,
                )

            verified, adapter = adapter, None  # the pool owns it from here, whatever happens
            return await self.adapters.publish(
                {account_id: (version_id, route.id, verified, verification)}, activate,
            )
        except BaseException as exc:
            unavailable = None
            if isinstance(exc, CredentialVerificationError):
                code = str(exc)[:120] or "credential_check_failed"
            elif isinstance(exc, (CredentialVerificationUnavailable, TransportError)):
                unavailable = _venue_unavailable_error(exc, str(account["exchange"]), account_id=account_id)
                code = unavailable.code
            elif isinstance(exc, RemoteAccountChangedError):
                code = "remote_account_changed"
            elif isinstance(exc, AccountLabelTakenError):
                code = "account_label_taken"
            elif isinstance(exc, GuardPublicError):
                code = exc.code
            else:
                code = "credential_check_failed"
            await finish_cleanup(self.store.fail_verification(
                user_id=user_id,
                account_id=account_id,
                credential_version_id=version_id,
                error_code=code,
            ))
            if unavailable is not None:
                raise unavailable from exc
            if isinstance(exc, (CredentialVerificationError, RemoteAccountChangedError, AccountLabelTakenError)):
                raise GuardPublicError(code, exchange=str(account["exchange"]), account_id=account_id) from exc
            raise
        finally:
            if adapter is not None:
                await self.adapters.discard(adapter)

    async def refresh_owner_quotes(self, user_id: int, *, connection) -> None:
        # A snapshot must not race a subscription whose grant is still being saved.
        async with self._deal_locks.hold(("market_legs", user_id)):
            rows = await self.store.market_legs(user_id, connection=connection)
        # retain updates membership before its first suspension. Retired sockets
        # can finish closing without holding up a new grant.
        await self.market_reader.retain([leg for row in rows if (leg := parse_leg(row)) is not None])

    async def _verify_instrument(self, account_id, leg: LegKey, *, opening=False) -> None:
        async with self.adapters.lease(account_id) as adapter:
            try:
                meta = await read_instrument(adapter, leg, opening=opening)
            except TransportError as exc:
                raise GuardPublicError("instrument_unverified") from exc
        if not isinstance(meta.quote_asset, str) or meta.quote_asset.upper() != leg.quote_asset:
            raise GuardPublicError("instrument_unverified")
        if leg.market == MARKET_SPOT and (
            not isinstance(meta.base_asset, str) or meta.base_asset.upper() != leg.base_asset
        ):
            raise GuardPublicError("instrument_unverified")
        if leg.exchange == "binalpha":
            # Alpha trades by internal ID, while the owner approves the ticker.
            alpha_id = meta.base_asset
            if not isinstance(alpha_id, str) or leg.raw_symbol.upper() != alpha_id.upper() + leg.quote_asset:
                raise GuardPublicError("instrument_unverified")
            try:
                ticker = await self.market_reader.catalogs.alpha_symbol(alpha_id.upper())
            except NotSentError as exc:
                raise _account_read_error(exc, leg) from exc
            if ticker != leg.base_asset:
                raise GuardPublicError("instrument_unverified")

    async def _create_grant(
        self,
        user_id: int,
        payload: Mapping[str, object],
    ) -> dict:
        buy_leg = require_leg(payload.get("buyLeg"), "buyLeg")
        sell_leg = require_leg(payload.get("sellLeg"), "sellLeg")
        if buy_leg == sell_leg:
            raise GuardProtocolError("deal legs must be different")
        for leg in (buy_leg, sell_leg):
            if self.verify_instruments and (leg.exchange, leg.market) not in self.market_reader.supported:
                raise GuardPublicError("unsupported_exchange", exchange=leg.exchange)
            spec = credential_spec(leg.exchange, self.credential_specs)
            if leg.market not in spec.markets:
                raise GuardProtocolError("deal market is not supported by the exchange adapter")
        anchor = self._normalize_anchor(payload.get("anchor"))
        if "opening" not in payload or "openParams" in payload:
            raise GuardProtocolError("opening permission is required")
        open_params = self._normalize_opening(payload.get("opening"))
        if open_params is None:
            if payload.get("openTarget") is not None:
                raise GuardProtocolError("position authorization cannot contain an open target")
            open_target = None
        else:
            # Opening parameters carry both account setup and order leverage.
            margin = open_params.get("margin") or {}
            initial = payload.get("dealId") is None
            for role, leg in (("buy", buy_leg), ("sell", sell_leg)):
                value = margin.get(role)
                if value is None:
                    if initial and leg.market == MARKET_PERP:
                        raise GuardProtocolError("margin settings do not match the deal legs")
                    continue
                if leg.market != MARKET_PERP or (value.get("scope") == "account" and not self._uses_account_margin(leg)):
                    raise GuardProtocolError("margin settings do not match the deal legs")
                if initial or requires_order_leverage(leg.exchange, value["mode"]):
                    leverage = value["leverage"]
                    if not isinstance(leverage, int) or not LEVERAGE_MIN <= leverage <= LEVERAGE_MAX:
                        setting = "initial leverage" if initial else "order leverage"
                        raise GuardProtocolError(f"{setting} is outside the supported input range")
                if uses_order_margin(leg):
                    # Only the normalized user confirmation can authorize a
                    # future entry from flat. An account setting alone cannot.
                    margin[role] = {**value, "scope": "order"}
            open_params = opening_authorization_params(
                open_params, buy_leg, sell_leg, renewal=payload.get("orderId") is not None,
            )
            open_target = self._normalize_open_target(
                payload.get("openTarget"), open_params=open_params,
            )
        raw_deal_id = payload.get("dealId")
        deal_id = (
            require_string(raw_deal_id, "dealId", max_length=32)
            if raw_deal_id is not None else None
        )
        order_id = (require_string(payload["orderId"], "orderId", max_length=32)
                    if payload.get("orderId") is not None else None)
        if order_id is not None and (deal_id is None or open_params is None):
            raise GuardProtocolError("renewing an order requires an existing position")
        if open_params is None and sell_leg.market != MARKET_PERP and deal_id is None:
            raise GuardPublicError("position_refresh_unsupported")
        entry_prices = self._normalize_entry_prices(
            payload.get("entryPrices"), import_=open_params is None and deal_id is None,
        )
        operation_id = self._operation_id(payload)
        instruction = dict(
            user_id=user_id, deal_id=deal_id,
            buy_account_id=require_string(payload.get("buyAccountId"), "buyAccountId", max_length=32),
            sell_account_id=require_string(payload.get("sellAccountId"), "sellAccountId", max_length=32),
            buy_leg=buy_leg.as_payload(), sell_leg=sell_leg.as_payload(),
            anchor=anchor, open_params=open_params, open_target=open_target, entry_prices=entry_prices,
            order_id=order_id,
        )
        # Capture stop ordering before waiting for another copy of this command.
        stop_marker = await self.store.grant_stop_marker(user_id=user_id)
        async with self._deal_locks.hold(("create_grant", operation_id)):
            replay = await self.store.replay_grant(
                operation_id=operation_id, **instruction,
            )
            if replay is not None:
                return replay
            legs = ((instruction["buy_account_id"], buy_leg), (instruction["sell_account_id"], sell_leg))
            # Check both accounts before contacting either venue. Polls for an
            # existing approval have already returned from the journal above.
            accounts = {}
            for role, (account_id, leg) in zip(("buy", "sell"), legs):
                if open_params is not None and self._uses_account_margin(leg):
                    terms = open_params.get("margin", {}).get(role)
                    if not terms or terms.get("scope") != "account":
                        raise GuardPublicError(SETUP_ERROR_MARGIN_MODE_UNAVAILABLE, exchange=leg.exchange)
                if account_id not in accounts:
                    accounts[account_id] = await self.store.recoverable_account(user_id=user_id, account_id=account_id)
                if self.verify_instruments and accounts[account_id]["exchange"] != leg.exchange:
                    raise PermissionError("instrument does not belong to this exchange account")
            if self.verify_instruments:
                for account_id, leg in legs:
                    await self._verify_instrument(account_id, leg, opening=open_params is not None)
            await self._ready_accounts(user_id, "create_grant", accounts.values(), verify=True,
                                       opening_legs=legs if open_params is not None else ())
            membership = self._deal_locks.hold(("market_legs", user_id)) if self.verify_instruments else nullcontext()
            async with membership:
                if self.verify_instruments:
                    self.market_reader.prepare((buy_leg, sell_leg))
                # The transaction rechecks the operation identity and stop marker.
                return await self.store.create_grant(
                    **instruction, operation_id=operation_id, stop_marker=stop_marker,
                    ttl_sec=self.guard_settings.start_grant_ttl_sec,
                )

    @staticmethod
    def _operation_id(payload: Mapping[str, object]) -> str:
        operation_id = require_string(payload.get("operationId"), "operationId", max_length=32)
        if len(operation_id) != 32 or any(c not in "0123456789abcdef" for c in operation_id):
            raise GuardProtocolError("operationId is invalid")
        return operation_id

    @staticmethod
    def _normalize_anchor(value: object) -> dict:
        try:
            return PriceAnchor.parse(value).as_payload()
        except Exception as exc:
            raise GuardProtocolError("anchor is invalid") from exc

    @staticmethod
    def _normalize_entry_prices(value: object, *, import_: bool) -> dict | None:
        """The user's own entry of a position a new deal takes over, both legs or none."""
        if value is None:
            return None
        if not import_:
            raise GuardProtocolError("entry prices belong to a position import")
        if (not isinstance(value, Mapping) or set(value) != {"buy", "sell"}
                or any(type(price) not in (int, float) or not math.isfinite(price) or price <= 0
                       for price in value.values())):
            raise GuardProtocolError("entryPrices is invalid")
        return {role: float(value[role]) for role in ("buy", "sell")}

    @staticmethod
    def _normalize_opening(value: object) -> dict | None:
        if value is None:
            return None
        try:
            return parse_opening_permission(value)
        except (ValueError, OverflowError) as exc:
            raise GuardProtocolError("opening permission is invalid") from exc

    @staticmethod
    def _normalize_open_target(
        value: object,
        *,
        open_params: Mapping[str, object],
    ) -> dict:
        if not isinstance(value, Mapping):
            raise GuardProtocolError("openTarget is invalid")
        target = {
            "buyQty": require_number(value.get("buyQty"), "openTarget.buyQty"),
            "sellQty": require_number(value.get("sellQty"), "openTarget.sellQty"),
            "buyRef": require_number(value.get("buyRef"), "openTarget.buyRef"),
            "sellRef": require_number(value.get("sellRef"), "openTarget.sellRef"),
        }
        size = open_params["size"]
        unit = str(size["unit"])
        for role in ("buy", "sell"):
            qty = target[f"{role}Qty"]
            authorized = float(size[f"{role}Value"])
            measured = qty if unit == "token" else qty * target[f"{role}Ref"]
            if measured > authorized * (1.0 + 1e-9) + 1e-12:
                raise GuardProtocolError(
                    f"openTarget.{role}Qty exceeds the confirmed size"
                )
        return target

    async def _scope_request(
        self,
        payload: Mapping[str, object],
        *,
        allow_pending: bool = False,
    ) -> tuple[ExecutionScope, str, LegKey, str, dict]:
        scope = parse_scope(payload.get("scope"))
        grant = await self._grant_for_scope(scope, allow_pending=allow_pending)
        account_id = require_string(
            payload.get("accountId"), "accountId", max_length=32
        )
        leg = require_leg(payload.get("leg"), "leg")
        expected_account, leg_role = scope.account_for(leg)
        if account_id != expected_account:
            raise PermissionError("exchange account does not match the deal leg")
        return scope, account_id, leg, leg_role, grant

    async def _reconcile_archived_position(self, scope: ExecutionScope) -> dict:
        """Explicit owner recovery without restoring an archived grant's send rights."""
        deal_id = scope.deal_id
        async with self._deal_locks.hold(("refresh", deal_id)):
            legs = dict(buy=scope.buy_leg, sell=scope.sell_leg)
            accounts = dict(buy=scope.buy_account_id, sell=scope.sell_account_id)
            await self._refresh_scope(scope, legs, accounts, None, False, archived_recovery=True)
        # Reviewing a residual does not authorize detach.
        return dict(dealId=deal_id, finished=False)

    async def _finalize_position(self, scope: ExecutionScope, *, detach: bool = False) -> dict:
        """Seal trading first, then release only the ownership the caller proved.

        The store's fast path needs no venue work when the recorded exposure is
        already flat. The deal's own confirmed ledger releases the end of the
        owner's management (an explicit stop or a deleted leg account) and an
        untradeable spot/DEX residual over a flat perp without venue reads:
        none depends on what else the account holds. Any other residual needs
        fresh two-leg reads proving both venues flat. Historical quantity and
        cost are never rewritten by finalization.
        """
        identity = dict(grant_id=scope.grant_id, deal_id=scope.deal_id, user_id=scope.user_id,
                        status='closed', order_id=scope.order_id, authorization_id=scope.authorization_id)
        if detach:
            identity['reason'] = 'management_stopped'
        async with asyncio.timeout(self.guard_settings.request_timeout_sec), self._deal_locks.hold(("refresh", scope.deal_id)):
            if await self.store.finish_grant(**identity):
                return dict(finished=True)
            grant = await self.store.finish_basis(grant_id=scope.grant_id,
                deal_id=scope.deal_id, user_id=scope.user_id)
            if grant['status'] != 'revoked':
                raise GuardPublicError('position_refresh_busy')
            self._assert_grant_scope(scope, grant)
            ledger = grant.get('position_ledger')
            require_confirmed_position_ledger(ledger)
            held = {role: float(ledger[role]['qty']) for role in ('buy', 'sell')}
            positions = dict(buy=position_payload(PositionSnapshot(held['buy'], None)),
                             sell=position_payload(PositionSnapshot(-held['sell'], None)))
            # SELL spot is an owned buyback obligation, not the wallet balance.
            # It cannot be proved flat by inspecting a wallet containing zero.
            if scope.sell_leg.market != MARKET_PERP and held['sell'] != 0:
                return dict(finished=False, positions=positions)
            if detach or grant['account_disconnected']:
                proof = dict(reason='detached', grant=grant, positions=positions)
            elif await self._ledger_dust(scope, held):
                proof = dict(reason='dust', grant=grant, positions=positions)
            else:
                scope = dataclasses.replace(scope, grant_id=str(grant['id']))
                snapshots, journal = await self._read_scope_positions(
                    scope, dict(buy=scope.buy_leg, sell=scope.sell_leg),
                    dict(buy=scope.buy_account_id, sell=scope.sell_account_id),
                    grant, False, owned=True, confirm_publication=True,
                )
                positions = {role: position_payload(value) for role, value in snapshots.items()}
                if any(value.signed_qty != 0 for value in snapshots.values()):
                    return dict(finished=False, positions=positions)
                proof = dict(reason='flat', grant=grant, journal=journal, positions=positions)
            await self.store.finish_grant(**identity, proof=proof)
            return dict(finished=True, positions=positions)

    async def _ledger_dust(self, scope: ExecutionScope, held: Mapping[str, float]) -> bool:
        """An untradeable spot/DEX residual of this deal over a flat perp.

        Instrument rules are public: an expired session still reads them, while
        the residual itself comes from the deal's ledger, not the wallet.
        """
        if (scope.buy_leg.market not in (MARKET_SPOT, MARKET_DEX) or scope.sell_leg.market != MARKET_PERP
                or held['sell'] != 0 or held['buy'] <= 0):
            return False
        async with self.adapters.lease(scope.buy_account_id, allow_expired=True) as adapter:
            meta = await adapter.instrument(scope.buy_leg)
        return inventory_dust(meta, held['buy']) or (
            scope.buy_leg.quote_asset in USD_FACE_VALUE_QUOTES
            and inventory_dust(meta, held['buy'], bid=await self._taking_price(scope.buy_leg, 'sell'),
                               max_usd=self.settings.inventory_dust_max_usd))

    async def _finish_grant(self, payload: Mapping[str, object]) -> dict:
        scope = parse_scope(payload.get("scope"))
        status = require_string(payload.get("status"), "status", max_length=8)
        reason = payload.get("reason")
        if reason not in (None, "management_stopped") or reason is not None and status != "closed":
            raise GuardProtocolError("invalid finalization reason")
        with_journal = payload.get("withJournal", False)
        if type(with_journal) is not bool or (with_journal and status != "closed"):
            raise GuardProtocolError("invalid finalization journal request")
        receipt: dict[str, object] = {"finished": True}
        if status == 'closed':
            result = await self._finalize_position(scope, detach=reason == 'management_stopped')
            if not result['finished']:
                raise GuardPublicError('position_check_required')
            if with_journal:
                try:
                    receipt["executionThrough"] = await self.store.finalized_execution_through(scope)
                except Exception:
                    log.warning("deal=%s finalized execution history is unavailable", scope.deal_id, exc_info=True)
        else:
            await self.store.finish_grant(grant_id=scope.grant_id, deal_id=scope.deal_id, user_id=scope.user_id,
                status=status, order_id=scope.order_id, authorization_id=scope.authorization_id)
        return receipt

    async def _refresh_positions(
        self,
        payload: Mapping[str, object],
    ) -> dict:
        """Read both venues and adopt one all-or-nothing close baseline.

        Reads hold no deal lock, so an order is never delayed by them: any
        order change since a read began moves the position journal, and the
        snapshot save refuses it. A vanished position counts only after fresh
        REST reads spanning the zero confirmation window, for automatic and
        explicit refresh alike. A read still missing known bot fills is
        refused until they show or their publication is overdue. A protective
        refresh can adopt a strictly newer, smaller position before then.
        """
        try:
            async with asyncio.timeout(self.guard_settings.request_timeout_sec):
                scope = parse_scope(payload.get("scope"))
                revision = payload.get("revision")
                preserve_open = payload.get("preserveOpen", False)
                if type(preserve_open) is not bool:
                    raise GuardProtocolError("preserveOpen must be a boolean")
                protective = payload.get("protective", False)
                if type(protective) is not bool or (protective and not preserve_open):
                    raise GuardProtocolError("protective refresh requires preserveOpen")
                if type(revision) is not int or not 0 < revision < 2**63:
                    raise GuardProtocolError("position revision must be a positive integer")
                legs = {"buy": scope.buy_leg, "sell": scope.sell_leg}
                accounts = {
                    "buy": scope.buy_account_id,
                    "sell": scope.sell_account_id,
                }
                # Automatic recovery keeps a SELL spot obligation in the ledger;
                # its wallet balance cannot be imported as a short position.
                # One position check per deal at a time, apart from its orders: a
                # retried request then finds the snapshot its twin saved.
                async with self._deal_locks.hold(("refresh", scope.deal_id)):
                    return await self._refresh_scope(scope, legs, accounts, revision, preserve_open,
                                                     protective=protective)
        except Exception as exc:
            # Before the write boundary a reply proves this request changed nothing.
            # A failed save/commit acknowledgement is uncertain even if the DB rolled back.
            # asyncio.timeout wraps the cancellation carrying that write marker.
            interrupted = exc.__cause__ if isinstance(exc, TimeoutError) else None
            exc.position_unchanged = not (
                getattr(exc, "position_saving", False) or getattr(interrupted, "position_saving", False)
            )
            raise

    async def _reconcile_blockers(self, scope, legs, accounts, *, automatic: bool = True,
                                  own_only: bool = False) -> None:
        """Ask the venues about every unresolved order this deal's snapshot waits for.

        These are the deal's own orders and any other on its two positions.
        Each is settled under its own deal and leg lock, so a dispatch still in
        progress finishes first. An order the venue still cannot account for
        needs the user's review on that exchange, not another refresh.
        """
        positions = {(accounts[role], legs[role].position_key) for role in ("buy", "sell")}
        unknown: set[str] = set()
        for account_id in dict.fromkeys(accounts.values()):
            for attempt in await self.store.list_unresolved_attempts(account_id=account_id):
                deal_id = str(attempt["deal_id"])
                if own_only and deal_id != scope.deal_id:
                    continue
                leg = require_leg(attempt["request"].get("leg"), "attempt.leg")
                if deal_id != scope.deal_id and (account_id, leg.position_key) not in positions:
                    continue
                try:
                    response = await self._reconcile_locked_attempt(attempt, automatic=automatic)
                    if response is not None and response.get("unknown"):
                        unknown.add(leg.exchange)
                except TimeoutError:
                    unknown.add(leg.exchange)
        if unknown:
            raise GuardPublicError("order_outcome_unknown", exchange=next(iter(unknown)) if len(unknown) == 1 else None)

    async def _refresh_scope(self, scope, legs, accounts, revision: int | None, preserve_open: bool, *,
                             archived_recovery: bool = False, protective: bool = False) -> dict:
        saving = False
        try:
            if archived_recovery and preserve_open:
                raise PermissionError('archived recovery cannot preserve trading instructions')
            grant = await self._grant_for_scope(scope, allow_pending=True, owned=archived_recovery)
            if archived_recovery:
                archived = await self.store.reconciliation_position(user_id=scope.user_id, deal_id=scope.deal_id)
                if str(archived['id']) != scope.grant_id or grant['status'] != 'revoked':
                    raise GuardPublicError('position_refresh_busy')
            if not archived_recovery and grant["status"] != "active" and not (
                grant["status"] == "claimed" and grant["open_params"] is None
            ):
                if grant["open_params"] is not None:
                    raise GuardPublicError("position_check_required")
                raise PermissionError("position refresh requires an active or claimed position grant")
            adopted = grant.get("position_snapshot")
            if revision is None:
                revision = max(int(time.time() * 1000), (adopted or {}).get("revision", 0) + 1)
            if adopted is not None and revision < adopted.get("revision", 0):
                raise GuardPublicError("position_refresh_busy")
            replay = adopted is not None and revision == adopted.get("revision", 0)
            unresolved = await self.store.has_unresolved_attempts(deal_id=scope.deal_id)
            if not replay:
                if not preserve_open and grant["status"] == "claimed" and grant["open_params"] is None:
                    # Imports and renewed close-only grants have no stable
                    # grant/deal identity across attempts. Their fresh manual
                    # reads share one user interval, after saved replays.
                    # A later grant version refreshes an existing deal;
                    # first-time imports keep the original interval.
                    self._space_user_venue_work(
                        scope.user_id, "sync_positions",
                        interval_sec=(
                            _POSITION_REFRESH_INTERVAL_SEC
                            if grant["version"] > 1 else _USER_VENUE_WORK_INTERVAL_SEC
                        ),
                    )
                elif not preserve_open and not archived_recovery:
                    self._space_user_venue_work(
                        scope.user_id, "refresh_positions", scope.deal_id,
                        interval_sec=_POSITION_REFRESH_INTERVAL_SEC,
                    )
                if not preserve_open or unresolved:
                    # Deferred automatic recovery preserves the owner's
                    # instructions and looks up the same accepted orders.
                    await self._reconcile_blockers(scope, legs, accounts, automatic=preserve_open)
                    # Reconciliation can change the owned ledger, including a
                    # spot SELL obligation. Read it after settling its orders.
                    grant = await self._grant_for_scope(scope, allow_pending=True, owned=archived_recovery)
                    unresolved = await self.store.has_unresolved_attempts(deal_id=scope.deal_id)
            # Resolve every old order before accepting a position that may
            # already include its fill. A late result must not add the same
            # quantity again on top of this snapshot.
            if unresolved:
                raise GuardPublicError("position_refresh_busy")
            if preserve_open or legs["sell"].market != MARKET_PERP:
                require_confirmed_position_ledger(grant.get("position_ledger"))
            if replay:
                require_confirmed_position_ledger(grant.get("position_ledger"))
                if not preserve_open and not adopted["openingSealed"]:
                    await self.store.seal_snapshot_orders(scope, revision=revision)
                return adopted["legs"]
            snapshots, journal = await self._read_scope_positions(
                scope, legs, accounts, grant, preserve_open, owned=archived_recovery, protective=protective,
            )
            ledger = grant.get("position_ledger") or {}
            # BUY inventory follows the whole account balance, including locked
            # coins. SELL inventory is a journaled buyback obligation, not a short.
            if legs["sell"].market != MARKET_PERP:
                snapshots["sell"] = dataclasses.replace(
                    snapshots["sell"], signed_qty=-float(ledger["sell"]["qty"]),
                    entry_price=None, available_qty=None,
                )
            stored = {
                "revision": revision,
                "legs": {
                    role: position_payload(snapshots[role])
                    for role in ("buy", "sell")
                },

            }
            prices = await self._position_prices(grant, legs, snapshots)
            saving = True
            stored = await self.store.save_position_snapshot(
                grant_id=scope.grant_id,
                deal_id=scope.deal_id,
                user_id=scope.user_id,
                snapshot=stored,
                journal=journal,
                prices=prices,
                preserve_open=preserve_open,
                **({'archived_recovery': True} if archived_recovery else {}),
            )
            return stored["legs"]
        except BaseException as exc:
            exc.position_saving = saving
            raise

    async def _read_scope_positions(self, scope, legs, accounts, grant, preserve_open, *, owned=False,
                                    confirm_publication=False, protective=False):
        """One exact, causally checked two-leg read for adoption and finalization."""
        reads = await self._refresh_position_reads(scope, legs, accounts, preserve_open,
                                                  owned=owned, confirm_publication=confirm_publication)
        snapshots = {role: read[0] for role, read in reads.items()}
        ledger = grant.get("position_ledger") or {}
        pending_fill_times = {}
        for role, (_, state, pending) in reads.items():
            if pending is None or (pending["overdue"] and not pending["unresolved"]):
                continue
            # Only the protective refresh can adopt a reduced close baseline
            # while publication is pending. A SELL spot wallet proves no buyback size.
            fill_ms = state["unpublishedTimeMs"]
            if (not protective or pending["unresolved"]
                    or (role == "sell" and legs[role].market != MARKET_PERP)
                    or fill_ms is None):
                raise GuardPublicError("position_refresh_busy")
            pending_fill_times[role] = fill_ms
        vanished = [
            role for role in ("buy", "sell")
            if (role != "sell" or legs[role].market == MARKET_PERP)
            and snapshots[role].signed_qty == 0.0 and reads[role][1]["confirmed"] != 0.0
            and (float((ledger.get(role) or {}).get("qty") or 0.0) > 0.0
                 or reads[role][1]["confirmed"] is not None)
        ]
        if vanished:
            snapshots.update(await self._confirmed_zeros(
                accounts, legs, vanished, journal={role: reads[role][1] for role in vanished},
            ))
            for role in set(("buy", "sell")) - set(vanished):
                latest = await self._rest_position(accounts[role], legs[role])
                if latest.signed_qty == 0.0 and snapshots[role].signed_qty != 0.0:
                    raise GuardPublicError("position_refresh_busy")
                snapshots[role] = latest

        # An overdue publication may be accepted, never known stale data.
        # The zero proof also rereads the surviving leg: neither
        # final answer may roll back its initial read or the bot's fill.
        if any(_position_predates(snapshots[role], reads[role][0].source_time_ms)
               or _position_predates(snapshots[role], reads[role][1]["unpublishedTimeMs"])
               or _position_predates(snapshots[role], reads[role][1]["confirmedTimeMs"])
               for role in ("buy", "sell")):
            raise GuardPublicError("position_refresh_busy")
        if pending_fill_times:
            # Test the quantities we will save. Confirming a zero may have
            # replaced either snapshot since the original pair of reads.
            for role, snapshot in snapshots.items():
                if role == "sell" and legs[role].market != MARKET_PERP:
                    continue
                quantity = abs(exact(snapshot.signed_qty))
                owned = exact(ledger[role]["qty"])
                fill_ms = pending_fill_times.get(role)
                if quantity > owned or (fill_ms is not None and (
                    quantity == owned or not await self._dated_after(accounts[role], legs[role], snapshot, fill_ms)
                )):
                    raise GuardPublicError("position_refresh_busy")
        if snapshots["buy"].signed_qty < 0.0 or (legs["sell"].market == MARKET_PERP and snapshots["sell"].signed_qty > 0.0):
            exchanges = {
                legs[role].exchange
                for role, invalid in (("buy", snapshots["buy"].signed_qty < 0.0),
                                      ("sell", legs["sell"].market == MARKET_PERP and snapshots["sell"].signed_qty > 0.0))
                if invalid
            }
            raise GuardPublicError(
                "position_direction_mismatch",
                exchange=next(iter(exchanges)) if len(exchanges) == 1 else None,
            )

        journal = {
            (accounts[role], legs[role].position_key): (
                reads[role][1]["version"], snapshots[role].signed_qty, snapshots[role].source_time_ms,
            )
            for role in ("buy", "sell")
        }
        return snapshots, journal

    async def _position_prices(self, grant, legs, snapshots) -> dict:
        """Prices for whatever the venue shows beyond the bot's own fills.

        A position the deal takes over enters at the user's own entry, else at
        the venues' entry prices when every held leg reports one: a basis from
        one source for both legs. Otherwise, and for any later change, at the
        price an entry would take now, both legs in this one read.
        """
        basis = await self.store.position_basis(grant)
        if basis is None:
            if grant.get("entry_prices") is not None:
                return dict(grant["entry_prices"])
            held = [role for role in ("buy", "sell") if snapshots[role].signed_qty]
            if all(snapshots[role].entry_price is not None for role in held):
                return {role: snapshots[role].entry_price for role in held}
        return {
            role: await self._taking_price(legs[role], role)
            for role in ("buy", "sell")
            if abs(snapshots[role].signed_qty) > float((basis or {}).get(role, {}).get("qty") or 0.0)
        }

    async def _dated_after(self, account_id: str, leg: LegKey, snapshot: PositionSnapshot, fill_ms: int) -> bool:
        """A fresh read shows a position strictly newer than the fill at ``fill_ms``.

        Its own time decides. A read without one (REST time on another clock
        than the fills) is dated by the live feed's frame time for the same
        quantity, never by REST's own.
        """
        if snapshot.source_time_ms is not None:
            return snapshot.source_time_ms > fill_ms
        try:
            shown_ms = await self.positions.feed_time(account_id, leg, snapshot)
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc
        return shown_ms is not None and shown_ms > fill_ms

    async def _refresh_position_reads(self, scope, legs, accounts, preserve_open: bool, *, owned: bool = False,
                                      confirm_publication: bool = False):
        """Wait for known fills within the existing publication window.

        The user's admission was already spent once. Poll only this operation,
        no faster than the existing manual-read interval; ordinary snapshots,
        automatic watches and unknown orders do not enter a retry loop.
        """
        deadline = time.monotonic() + self.guard_settings.position_publication_deadline_sec
        while True:
            # A stop, expired grant or changed account still wins while waiting.
            grant = await self._grant_for_scope(scope, allow_pending=True, owned=owned)
            for role, leg in legs.items():
                code = self.adapters.cached_refusal(accounts[role],
                    attention_reason=grant.get(f"{role}_account_attention_reason"))
                if code:
                    raise GuardPublicError(code, exchange=leg.exchange)
            reads = dict(zip(("buy", "sell"), await _read_together(
                *(self._read_position(accounts[role], legs[role], fresh=True, role=role,
                                      defer_zero_confirmation=not confirm_publication)
                  for role in ("buy", "sell"))
            )))
            blocked = [
                (state, pending) for _, state, pending in reads.values()
                if pending is not None and (pending["unresolved"] or not pending["overdue"])
            ]
            if not blocked or preserve_open or any(
                state["unresolved"] or state["unpublishedAge"] is None
                or pending["overdue"] and pending["unresolved"]
                for state, pending in blocked
            ):
                return reads
            remaining = min(
                deadline - time.monotonic(),
                *(self.guard_settings.position_publication_deadline_sec - state["unpublishedAge"]
                  for state, _ in blocked),
            )
            if remaining <= 0:
                return reads
            await asyncio.sleep(min(_USER_VENUE_WORK_INTERVAL_SEC, remaining))

    async def watch(self, method: str, payload: Mapping[str, object]):
        """Read-only trust domain of the alert workers: ADL alert positions."""
        if method == "check_adl_position":
            user_id = require_int(payload.get("userId"), "userId")
            leg = require_leg(payload.get("leg"), "leg")
            return {"held": (await self._adl_watch(user_id, leg, fresh=False))["held"]}
        if method != "adl_positions":
            raise GuardProtocolError("unknown watch method")
        user_id = require_int(payload.get("userId"), "userId")
        leg = require_leg(payload.get("leg"), "leg")
        fresh = payload.get("fresh")
        if type(fresh) is not bool:
            raise GuardProtocolError("fresh must be a boolean")
        return await self._adl_watch(user_id, leg, fresh=fresh)

    async def _adl_watch(self, user_id: int, leg: LegKey, *, fresh: bool) -> dict:
        """The positions of an ADL alert and whether it still has something to watch.

        Held means a position on any of the accounts or a live deal that may
        still open one. The deal is looked up only for a flat position, so the
        usual read costs no extra query.
        """
        accounts = await self._adl_position_states(user_id, leg, fresh=fresh)
        held = any(account["signedQty"] != 0.0 for account in accounts) or await self.store.has_live_deal(
            user_id=user_id,
            leg=leg,
        )
        return {"accounts": accounts, "held": held}

    async def _adl_position_states(self, user_id: int, leg: LegKey, *, fresh: bool) -> list[dict]:
        """Every account of the user holding this perpetual, with bot activity.

        An ADL alert watches the position on all of the user's accounts of the
        exchange. One unreadable account makes the whole alert unavailable:
        watching only some of them would silently miss the others. Only a
        fresh read with no unresolved order, no unpublished fill and no order
        change while it ran may become a new baseline.
        """
        if leg.market != MARKET_PERP:
            raise GuardProtocolError("ADL alerts watch perpetual positions only")
        accounts = [
            account
            for account in await self.store.exchange_accounts(
                user_id=user_id,
                exchange=leg.exchange,
            )
            if MARKET_PERP in ((account.get("verification") or {}).get("markets") or ())
        ]
        if not accounts:
            raise GuardPublicError("adl_account_missing", exchange=leg.exchange)
        if any(account["state"] == "needs_attention" for account in accounts):
            raise GuardPublicError("credential_check_failed", exchange=leg.exchange)

        async def state(account_id: str) -> dict:
            step = await self.positions.qty_step(account_id, leg)
            snapshot, journal, pending = await self._read_position(account_id, leg, fresh=fresh, include_bot_qty=True)
            settled = (
                fresh and pending is None
                and journal["lowSlack"] == 0.0 and journal["highSlack"] == 0.0
                and (await self.store.position_state(account_id=account_id, leg=leg))["version"] == journal["version"]
            )
            return {
                "accountId": account_id,
                "signedQty": snapshot.signed_qty,
                "qtyStep": step,
                "botQty": journal["botQty"],
                "lowSlack": journal["lowSlack"],
                "highSlack": journal["highSlack"],
                "pending": pending is not None,
                "overdue": bool(pending and pending["overdue"]),
                "baselineReady": bool(settled),
            }

        try:
            return await _read_together(*(state(str(account["id"])) for account in accounts))
        except GuardPublicError:
            raise
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc

    async def _read_position(
        self, account_id: str, leg: LegKey, *, fresh: bool, defer_zero_confirmation: bool = False,
        include_bot_qty: bool = False, wait_feed: bool = False, role: str = "position",
    ) -> tuple[PositionSnapshot, dict, dict | None]:
        """One venue position with the bot's own side of it.

        Returns the position, the journal state the read began at, and an
        optional pending reason: ``overdue`` for delayed publication and
        ``unresolved`` for an order conflict or an unusable snapshot.
        A causally newer read can confirm the journal's known fills. A spot
        balance may show them short by the venue's commission when the venue
        did not report it, so a spot read up to one taker commission below the
        journal still shows them; the journal then takes the venue quantity.
        ``wait_feed`` lets a caller that holds no lock wait for a stream that
        reports position time to show the fills, before reading the venue.
        """
        retry_watch = wait_feed and not fresh and leg.market == MARKET_PERP
        read_started = time.monotonic()
        state = await self.store.position_state(
            account_id=account_id, leg=leg, include_bot_qty=include_bot_qty,
            include_unpublished_orders=not fresh and supports_fill_publication(leg),
        )
        waiting = state["unpublishedAge"] is not None
        # The journal had recorded the last bot fill by this moment.
        fills_known = time.monotonic() - max(0.0, state["unpublishedAge"]) if waiting else None
        # A DEX wallet has no private balance feed. While publishing a fill,
        # read it once per watch instead of retrying a cold REST miss inline.
        fresh = fresh or state["confirmed"] is None or (wait_feed and waiting and leg.market == MARKET_DEX)
        venue_sec = 0.0

        async def from_venue(read):
            nonlocal venue_sec
            started = time.monotonic()
            try:
                return await read
            finally:
                venue_sec += time.monotonic() - started

        if state["unresolved"]:
            snapshot = await from_venue(self._watched_position(account_id, leg, fresh=fresh))
            return snapshot, state, {"overdue": False, "unresolved": True}
        unpublished = state["unpublished"]
        expected = add_qty(state["confirmed"], unpublished) if state["confirmed"] is not None else None
        try:
            step = await self.positions.qty_step(account_id, leg)
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc
        # Offsetting fills need an exchange-time fence: the initial quantity
        # already equals their net result before either fill is published.
        offsetting = state["unpublishedGross"] > abs(unpublished)
        commission = (state["unpublishedGross"] * self.fees[(leg.exchange, leg.market)] / 100
                      if leg.market != MARKET_PERP else 0.0)
        # The deadline runs from the last bot fill: a stream of fills keeps it
        # open, then a read that still cannot prove them becomes the truth.
        overdue = (state["unpublishedAge"] or 0.0) >= self.guard_settings.position_publication_deadline_sec
        confirm_zero = expected != 0.0 and (expected is not None or defer_zero_confirmation or bool(state["botQty"]))
        zero_probe = confirm_zero and (not waiting or overdue)

        def shown(snapshot: PositionSnapshot) -> bool:
            return expected is not None and same_quantity(
                snapshot.signed_qty, expected, step=step, commission=commission,
            )

        def proof(snapshot: PositionSnapshot, *, fresh: bool) -> str | None:
            """How the snapshot shows the bot's fills, if it does.

            Only the journal's quantity can: a venue also restamps a position
            for orders that fill nothing, so a later time alone proves nothing
            and a different quantity waits for the deadline.
            """
            if not shown(snapshot) or _position_predates(snapshot, state["unpublishedTimeMs"]):
                return None
            # A retained settlement stamp belongs to the fills already proved
            # by their IDs. Another fill can share the same millisecond.
            if (not snapshot.settled_balance and snapshot.source_time_ms is not None
                    and state["unpublishedTimeMs"] is not None):
                return "time"
            # A venue read begun after the journal recorded the fills shows
            # them, whether Guard or the private feed sent it.
            native = fresh or (snapshot.read_at is not None and snapshot.read_at >= fills_known)
            return "read" if native and not offsetting else None

        def streamed_without_fills(snapshot: PositionSnapshot) -> bool:
            """A dated stream position still differs from the journal quantity."""
            return (snapshot.feed is not None and snapshot.source_time_ms is not None
                    and (snapshot.read_at is None or state["unpublishedTimeMs"] is not None)
                    and not _position_predates(snapshot, state["confirmedTimeMs"]) and not shown(snapshot))

        publication = read_since = None
        if waiting and not fresh and not overdue and (orders := state.get("unpublishedOrders")):
            def accept_publication(value: PositionSnapshot) -> bool:
                if _position_predates(value, state["confirmedTimeMs"]):
                    return False
                if value.read_at is not None:
                    return value.read_at >= fills_known and proof(value, fresh=False) is not None
                return shown(value) and not _position_predates(value, state["unpublishedTimeMs"])

            wait_sec = POSITION_FRAME_LAG_SEC if leg.market == MARKET_PERP else CHECK_RETRY_SEC[0]
            settle_by = fills_known + wait_sec if wait_feed else time.monotonic()
            try:
                publication, settlement_fallback = await from_venue(self.positions.published_fills(
                    account_id, leg, orders, deadline=settle_by, accept=accept_publication,
                ))
            except Exception as exc:
                raise _account_read_error(exc, leg) from exc
            if publication is None:
                record_position_diagnostic(
                    logging.INFO, "position_settlement_fallback", account_id=diagnostic_name(account_id),
                    exchange=diagnostic_name(leg.exchange), market=diagnostic_name(leg.market),
                    symbol=diagnostic_symbol(leg.raw_symbol), role=role, reason=settlement_fallback,
                )
                fresh = True
                read_since = fills_known
        publication_qty = 0.0 if waiting and expected == 0.0 and not offsetting else None
        if wait_feed and waiting and not fresh and not overdue and not offsetting and supports_rest_publication(leg):
            fresh, read_since, publication_qty = True, fills_known, expected
        snapshot = publication or await from_venue(self._watched_position(
            account_id, leg, fresh=fresh, read_since=read_since, publication_qty=publication_qty,
            zero_probe=zero_probe))
        if publication is None and wait_feed and not fresh and waiting and not overdue and not offsetting:
            settle_by = fills_known + POSITION_FRAME_LAG_SEC
            while streamed_without_fills(snapshot) and (remaining := settle_by - time.monotonic()) > 0:
                newer = await from_venue(self._watched_position(
                    account_id, leg, fresh=False, after=snapshot, timeout=remaining))
                if newer is None:
                    break  # nothing newer in time: the GET below decides
                snapshot = newer
        # A cached quantity without a comparable time cannot replace an
        # already confirmed position, even after publication or a restart.
        # A quantity match also needs causal proof to publish an own fill.
        if publication is None and not fresh and (
            _position_predates(snapshot, state["confirmedTimeMs"])
            or (state["confirmedTimeMs"] is not None and snapshot.source_time_ms is None
                and snapshot.signed_qty != state["confirmed"])
            or (waiting and proof(snapshot, fresh=False) is None)
        ):
            fresh = True
            snapshot = await from_venue(self._watched_position(
                account_id, leg, fresh=True, publication_qty=publication_qty, zero_probe=zero_probe))
        if _position_predates(snapshot, state["confirmedTimeMs"]):
            return snapshot, state, {"overdue": overdue, "unresolved": True}
        rest_started_at = snapshot.read_at if fresh else None
        proved = proof(snapshot, fresh=fresh) if waiting else None
        if publication is not None and publication.read_at is None:
            proved = "settlement" if publication.settled_balance else "trade_id"
        if (not waiting or proved
                or (overdue and not _position_predates(snapshot, state["unpublishedTimeMs"]))):
            if snapshot.signed_qty == 0.0 and confirm_zero:
                # Neither journal may adopt a transient zero. A deal refresh
                # confirms both legs together before its atomic save; watches
                # and activation use the same proof before changing this one.
                if defer_zero_confirmation:
                    return snapshot, state, {"overdue": overdue, "unresolved": False} if waiting else None
                initial = snapshot
                snapshot = (await from_venue(self._confirmed_zeros(
                    {role: account_id}, {role: leg}, [role], journal={role: state},
                )))[role]
                if (_position_predates(snapshot, initial.source_time_ms)
                        or _position_predates(snapshot, state["unpublishedTimeMs"])
                        or _position_predates(snapshot, state["confirmedTimeMs"])):
                    return snapshot, state, {"overdue": overdue, "unresolved": True}
            version = state["version"]
            confirmed_ms = max((value for value in (
                state["confirmedTimeMs"], snapshot.source_time_ms,
                state["unpublishedTimeMs"] if waiting else None,
            ) if value is not None), default=None)
            if (waiting or state["confirmed"] != snapshot.signed_qty
                    or confirmed_ms != state["confirmedTimeMs"]):
                version = await self.store.confirm_position(
                    account_id=account_id, leg=leg, version=state["version"],
                    signed_qty=snapshot.signed_qty, published=waiting,
                    source_time_ms=snapshot.source_time_ms,
                )
                if version is None and retry_watch and snapshot.feed is not None and shown(snapshot):
                    retried = await self._confirm_after_time_update(account_id, leg, state, snapshot, role)
                    if retried is not None:
                        version, confirmed_ms = retried
                        snapshot = dataclasses.replace(snapshot, source_time_ms=confirmed_ms)
                        proved = "time"
                if version is None:
                    # The journal moved while reading, possibly due to an order.
                    # This snapshot cannot authorize a capped protective retry.
                    return snapshot, state, {"overdue": overdue, "unresolved": True}
                if waiting:  # the last fill's age when this read settled it
                    position_published(account_id, leg, state["unpublishedAge"] + time.monotonic() - read_started,
                                       proof=proved or "deadline", fresh=fresh, venue_read_sec=venue_sec,
                                       rest_started_at=rest_started_at)
            state = {**state, "version": version, "confirmed": snapshot.signed_qty,
                     "confirmedTimeMs": confirmed_ms,
                     "unpublished": 0.0, "unpublishedGross": 0.0,
                     "unpublishedAge": None, "unpublishedTimeMs": None}
            return snapshot, state, None
        if wait_feed and leg.market == MARKET_DEX:
            record_position_diagnostic(
                logging.INFO, "wallet_publication_pending", exchange=diagnostic_name(leg.exchange),
                symbol=diagnostic_symbol(leg.raw_symbol), role=role, version=state["version"],
                expected=expected, actual=snapshot.signed_qty, fresh=fresh,
                unpublished_ms=round((time.monotonic() - fills_known) * 1000),
                venue_read_ms=round(venue_sec * 1000, 1),
            )
        return snapshot, state, {"overdue": overdue, "unresolved": _position_predates(snapshot, state["unpublishedTimeMs"])}

    async def _confirm_after_time_update(
        self, account_id: str, leg: LegKey, state: dict, snapshot: PositionSnapshot, role: str,
    ) -> tuple[int, int] | None:
        """Retry one journal conflict on the same live frame, without waiting or issuing a GET."""
        updated = await self.store.position_state(account_id=account_id, leg=leg)
        waiting = state["unpublishedAge"] is not None
        clock = "unpublishedTimeMs" if waiting else "confirmedTimeMs"
        if (updated["unresolved"] or updated["version"] != state["version"] + 1
                or any(updated[k] != state[k] for k in ("confirmed", "unpublished", "unpublishedGross"))
                or updated[clock] is None or (state[clock] is not None and updated[clock] <= state[clock])):
            return None
        # A changed feed generation, revision or quantity invalidates this read.
        try:
            stamp = await self.positions.feed_time(account_id, leg, snapshot)
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc
        if stamp is None or stamp < updated[clock]:
            return None
        version = updated["version"]
        if waiting or snapshot.signed_qty != updated["confirmed"] or stamp != updated["confirmedTimeMs"]:
            version = await self.store.confirm_position(
                account_id=account_id, leg=leg, version=version, signed_qty=snapshot.signed_qty,
                published=waiting, source_time_ms=stamp,
            )
        record_position_diagnostic(
            logging.INFO, "position_confirmation_retry", exchange=diagnostic_name(leg.exchange),
            symbol=diagnostic_symbol(leg.raw_symbol), role=role, pending=version is None,
            previous_version=state["version"], version=version if version is not None else updated["version"],
        )
        return (version, stamp) if version is not None else None

    async def _confirmed_zeros(
        self, accounts, legs, roles, *, journal=None,
    ) -> dict[str, PositionSnapshot]:
        """Fresh zero samples, without holding order or journal locks."""
        interval = self.guard_settings.position_zero_confirm_sec / (
            self.guard_settings.position_zero_confirm_reads - 1
        )
        positions = []
        for role in roles:
            leg = legs[role]
            detail = {"role": role, "exchange": leg.exchange, "market": leg.market, "symbol": leg.raw_symbol}
            if journal is not None:
                state = journal[role]
                confirmed, unpublished, bot_qty = state["confirmed"], state.get("unpublished", 0.0), state.get("botQty")
                detail.update(confirmed=confirmed, unpublished=unpublished, bot_qty=bot_qty,
                              expected=confirmed + unpublished if confirmed is not None else bot_qty)
            positions.append(detail)
        with timed("guard_position_zero_confirm", reads=self.guard_settings.position_zero_confirm_reads,
                   exchanges=sorted({legs[role].exchange for role in roles}), positions=positions):
            for index in range(self.guard_settings.position_zero_confirm_reads):
                if index:
                    await asyncio.sleep(interval)
                publication_qty = 0.0 if index == self.guard_settings.position_zero_confirm_reads - 1 else None
                snapshots = await _read_together(*(self._rest_position(
                    accounts[role], legs[role], publication_qty=publication_qty, zero_probe=True,
                ) for role in roles))
                if any(snapshot.signed_qty != 0.0 for snapshot in snapshots):
                    raise GuardPublicError("position_refresh_busy")
        return dict(zip(roles, snapshots))

    async def _watched_position(self, account_id: str, leg: LegKey, *, fresh: bool,
                                after: PositionSnapshot | None = None,
                                timeout: float = FEED_SETTLE_SEC,
                                read_since: float | None = None,
                                publication_qty: float | None = None,
                                zero_probe: bool = False) -> PositionSnapshot | None:
        try:
            return await self.positions.position(account_id, leg, fresh=fresh, after=after, timeout=timeout,
                                                 read_since=read_since, publication_qty=publication_qty,
                                                 zero_probe=zero_probe)
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc

    async def _rest_position(self, account_id: str, leg: LegKey, *, publication_qty: float | None = None,
                             zero_probe: bool = False) -> PositionSnapshot:
        """A fresh venue GET, whatever feed the account has."""
        try:
            async with self.adapters.lease(account_id) as adapter:
                return await self.positions.rest(adapter, account_id, leg, publication_qty=publication_qty,
                                                 zero_probe=zero_probe)
        except Exception as exc:
            raise _account_read_error(exc, leg) from exc

    async def _execution_fees(self, payload: Mapping[str, object]) -> dict:
        """Read metadata for one owned execution, including a retired grant."""
        scope = parse_scope(payload.get("scope"))
        cid = require_string(payload.get("clientOrderId"), "clientOrderId", max_length=64)
        attempt = await self.store.fee_attempt(user_id=scope.user_id, deal_id=scope.deal_id, client_order_id=cid)
        known = parse_result(attempt["response"])
        if known.fees and not known.needs_fill_time or not known.filled:
            return result_payload(known)
        recorded = known
        request = attempt["request"]
        leg = require_leg(request.get("leg"), "attempt.leg")
        async with self.adapters.lease(str(attempt["account_id"])) as adapter:
            with dispatch_scope(saved=attempt.get("dispatch"), attempt_id=attempt.get("id")):
                feed, order = tracked_private_order(adapter, leg, cid, known.exchange_order_id, side=request["side"])
                want_fees = not known.fees and order is not None and feed.protocol.carries_execution_fees
                publish_time_first = want_fees and known.needs_fill_time
                result = None
                if order is not None and (want_fees or known.needs_fill_time):
                    result = await feed.wait_order(order, fees=want_fees and not publish_time_first,
                                                   fill_time=known.needs_fill_time)
                if (result is None or (not result.fees and not known.fees and not publish_time_first)
                        or (known.needs_fill_time and result.filled_at_ms is None)):
                    if (result is not None and known.needs_fill_time and result.filled_qty == known.filled_qty
                            and result.exchange_order_id == known.exchange_order_id
                            and result.client_order_id == known.client_order_id):
                        # The stream and metadata endpoint can supply different
                        # parts of the same already durable result.
                        known = dataclasses.replace(known, filled_at_ms=result.filled_at_ms,
                                                    needs_fill_time=result.filled_at_ms is None)
                    result = await adapter.execution_fees(leg, known,
                        side=request["side"], planned_price=request["plannedPrice"],
                        created_at_ms=int(attempt["created_at"].timestamp() * 1000))
            if known.fees and not result.fees:
                result = dataclasses.replace(result, fees=known.fees)
            result = canonicalize_execution_result(result, requested_qty=known.requested_qty,
                client_order_id=cid, base_asset=leg.base_asset)
            if (result.unknown or result.client_order_id != cid
                    or result.exchange_order_id != known.exchange_order_id
                    or result.filled_qty != known.filled_qty):
                raise GuardProtocolError("commission evidence changed the terminal execution")
            # Metadata endpoints may round the average differently. The
            # terminal already owns price and quantity; only enrich its cost/time.
            result = dataclasses.replace(known, fees=result.fees,
                filled_at_ms=result.filled_at_ms or known.filled_at_ms,
                needs_fill_time=known.needs_fill_time and not (result.filled_at_ms or known.filled_at_ms))
        if result == recorded:
            return result_payload(recorded)
        return await self.store.settle_attempt_fees(user_id=scope.user_id, deal_id=scope.deal_id,
            client_order_id=cid, result=result)

    async def _watch_positions(self, payload: Mapping[str, object]) -> dict:
        """Current venue positions of a live deal and what its own orders explain.

        No lock and no snapshot: watching must never delay an order. Changes
        are adopted through ``refresh_positions``.
        """
        scope = parse_scope(payload.get("scope"))
        roles = payload.get("roles")
        if (
            not isinstance(roles, list)
            or not roles
            or len(set(roles)) != len(roles)
            or not set(roles) <= {"buy", "sell"}
        ):
            raise GuardProtocolError("roles is invalid")
        fresh = payload.get("fresh", False)
        if type(fresh) is not bool:
            raise GuardProtocolError("fresh is invalid")
        await self._grant_for_scope(scope)

        async def state(role: str) -> dict:
            account_id = scope.buy_account_id if role == "buy" else scope.sell_account_id
            leg = scope.buy_leg if role == "buy" else scope.sell_leg
            snapshot, journal, pending = await self._read_position(account_id, leg, fresh=fresh, wait_feed=True, role=role)
            return {
                "position": position_payload(snapshot),
                "version": journal["version"],
                "lowSlack": journal["lowSlack"],
                "highSlack": journal["highSlack"],
                "pending": pending,
                **({"settledBalance": True} if pending is None and snapshot.settled_balance else {}),
            }

        return dict(zip(roles, await _read_together(*(state(role) for role in roles))))

    async def _grant_for_scope(
        self,
        scope: ExecutionScope,
        *,
        allow_pending: bool = False,
        owned: bool = False,
    ) -> dict:
        grant = await self.store.execution_scope(
            grant_id=scope.grant_id,
            deal_id=scope.deal_id,
            user_id=scope.user_id,
            allow_pending=allow_pending,
            owned=owned,
        )
        self._assert_grant_scope(scope, grant)
        return grant

    @staticmethod
    def _assert_grant_scope(scope: ExecutionScope, grant: Mapping[str, object]) -> None:
        if (
            str(grant["buy_account_id"]) != scope.buy_account_id
            or str(grant["sell_account_id"]) != scope.sell_account_id
            or grant["buy_leg"] != scope.buy_leg.as_payload()
            or grant["sell_leg"] != scope.sell_leg.as_payload()
            or grant["anchor"] != dict(scope.anchor)
        ):
            raise PermissionError("execution scope does not match the grant")

    async def _place_portion(
        self, scope: ExecutionScope, payloads: list[Mapping[str, object]],
        *, verify_opening_market: bool = False,
    ) -> list[dict]:
        with timing_context(defer=True):
            orders = [self._parse_order(scope, payload) for payload in payloads]
            roles = [order.request["legRole"] for order in orders]
            if len(set(roles)) != len(roles):
                raise GuardProtocolError("duplicate portion leg")
            if len({p.get("phase") for p in payloads}) != 1:
                raise GuardProtocolError("a portion cannot mix opening and closing")
            if len({order.client_order_id for order in orders}) != len(orders):
                raise GuardProtocolError("duplicate command identity in a portion")
            check_market = verify_opening_market and orders[0].request['phase'] == 'open'
            async with AsyncExitStack() as held:
                for role in sorted(roles):
                    await held.enter_async_context(self._deal_locks.hold((scope.deal_id, role)))
                facts = await self.store.admission_facts(scope, [
                    dict(client_order_id=o.client_order_id, account_id=o.account_id, request=o.request)
                    for o in orders
                ])
                if orders[0].request["phase"] == "close":
                    held.enter_context(VenueBudget.closing_orders(
                        o.account_id for o in orders if facts.legs[o.client_order_id]["attempt"] is None
                    ))
                prepared = await asyncio.gather(
                    *(self._prepare_order(o, facts.legs[o.client_order_id], held) for o in orders),
                    return_exceptions=True,
                )
                # Settle every preparation before releasing shared leases. None of
                # these reads may admit or dispatch a companion on its own.
                for result in prepared:
                    if isinstance(result, BaseException):
                        raise result
                refusals = [p for p in prepared if not isinstance(p, _Order)]
                if refusals:
                    # Only fresh local refusals prove the whole portion unsent.
                    # A receipt, including an uncertain one, always wins.
                    if any(p.get("durableReceipt") or p["rejectReason"] != ORDER_INTERVAL_PENDING
                           or p["rejectClass"] != RejectClass.RATE_LIMIT.value
                           or not 0 < (p.get("retryAfterSec") or 0) < math.inf for p in refusals):
                        return await self._unadmitted_portion(orders, prepared, facts)
                    wait = max(p["retryAfterSec"] for p in refusals)
                else:
                    # Read pacing after both preparations finish so a slow
                    # companion does not restart an elapsed entry interval.
                    wait = max((self.adapters.budget.mexc_contract_order_delay(p.account_id)
                                for p in prepared if p.request['phase'] == 'open'
                                and p.leg.exchange == 'mexc' and p.leg.market == MARKET_PERP), default=0.0)
                if wait > 0:
                    results = [result_payload(ExecutionResult.rejected(
                        RejectClass.RATE_LIMIT, ORDER_INTERVAL_PENDING, p.client_order_id,
                        retry_after_sec=wait,
                    )) for p in orders]
                    return await self._unadmitted_portion(orders, results, facts)
                if check_market:
                    reason, quote_age = await self._check_opening_market(scope, prepared, facts)
                    if reason:
                        results = [result_payload(dataclasses.replace(
                            ExecutionResult.rejected(RejectClass.QUOTE_CHANGED, reason, p.client_order_id),
                            entry_quote_age_ms=quote_age,
                        )) for p in prepared]
                        return await self._unadmitted_portion(orders, results, facts)
                admissions = [dict(scope=p.scope, client_order_id=p.client_order_id, account_id=p.account_id,
                                   request=p.request, request_hash=p.digest, reservation_price=p.reservation_price)
                              for p in prepared]
                try:
                    async with (self.router.hold(scope.user_id)
                                if any(p.leg.exchange == "binalpha" for p in prepared) else nullcontext()):
                        refusals = self._opening_refusals(prepared)
                        if not refusals:
                            claims = await self.store.admit_attempts(
                                admissions, facts=None if any(p.refreshed for p in prepared) else facts,
                                enforce_manual_portion=verify_opening_market,
                            )
                except (NotSentError, PermissionError, AuthorizationIntegrityError) as exc:
                    results = []
                    for p in prepared:
                        if isinstance(exc, InstrumentOpenRestricted) and p.client_order_id != exc.client_order_id:
                            rejection = (RejectClass.COMPANION_NOT_ADMITTED, None)
                        else:
                            rejection = (getattr(exc, "reject_class", RejectClass.PERMISSION), str(exc))
                        results.append(result_payload(ExecutionResult.rejected(*rejection, p.client_order_id)))
                    return await self._unadmitted_portion(orders, results, facts)
                if refusals:
                    return await self._unadmitted_portion(orders, prepared, facts, refusals)
                for p, (attempt, _) in zip(prepared, claims):
                    self._assert_attempt_identity(attempt, scope=p.scope,
                                                  account_id=p.account_id, digest=p.digest)
                # A permission or margin update may arrive while the journal records the pair.
                # Settle new attempts as unsent together before entering either adapter.
                refusals = self._opening_refusals(prepared, admitted=True)
                nonce_key = getattr(prepared[0].adapter, "nonce_key", None)
                if (not refusals and len(prepared) == 2 and nonce_key is not None
                        and prepared[0].leg.exchange == prepared[1].leg.exchange
                        and nonce_key == getattr(prepared[1].adapter, "nonce_key", None)):
                    # The next nonce is gated on the first attempt's durable outcome.
                    companion = prepared[1]
                    first = None
                    try:
                        first, = await asyncio.gather(self._dispatch_order(prepared[0], *claims[0]), return_exceptions=True)
                    finally:
                        skip_companion = claims[1][1] and (first is None or isinstance(first, BaseException)
                            or first["unknown"] or (companion.request["phase"] == "open"
                                and first["filledQty"] < prepared[0].request["qty"]))
                        if skip_companion:
                            # This attempt never entered its adapter, even if the request was cancelled.
                            try:
                                companion_result = await finish_cleanup(self.store.finish_attempt(
                                    client_order_id=companion.client_order_id, unknown=False,
                                    response=result_payload(ExecutionResult(0.0, None, requested_qty=companion.request["qty"],
                                                                            client_order_id=companion.client_order_id))))
                            except Exception as exc:
                                companion_result = exc
                    if not skip_companion:
                        companion_result, = await asyncio.gather(self._dispatch_order(companion, *claims[1]), return_exceptions=True)
                    results = [first, companion_result]
                else:
                    pair_budget = None
                    # A protective order or a reduction whose adapter deferred
                    # its position read must be able to leave independently.
                    if len(prepared) == 2 and not refusals and all(
                        inserted and getattr(p.adapter, "paired_order_budget", False)
                        and not p.request["protective"]
                        and not (p.request["reduceOnly"] and p.submit is None
                                 and getattr(p.adapter, "prepare_submission", None) is not None)
                        for p, (_, inserted) in zip(prepared, claims)
                    ):
                        pair_budget = PortionBudget()
                    results = await asyncio.gather(*(
                        self._dispatch_order(p, *claim, unsent=refusals.get(p.client_order_id),
                                             pair_budget=pair_budget)
                        for p, claim in zip(prepared, claims)
                    ), return_exceptions=True)
                with diagnostic_output():
                    if telemetry.enabled() and len(results) == 2 and all(inserted for _, inserted in claims) and all(
                        isinstance(r, dict) and r.get("filledQty") and r.get("filledAtMs") for r in results
                    ):
                        telemetry.observe("legGap", abs(results[0]["filledAtMs"] - results[1]["filledAtMs"]))
                # Keep both leases and role locks until both dispatchers finish.
                # A failed result commit must not hide its companion's known fill.
                return [{**(result_payload(ExecutionResult(
                    0.0, None, requested_qty=p.request["qty"], client_order_id=p.client_order_id,
                    unknown=True, reject_reason="execution result requires reconciliation",
                )) if isinstance(result, BaseException) else result), "durableReceipt": True,
                         "journalReceiptId": attempt["id"]}
                    for p, (attempt, _), result in zip(prepared, claims, results)]

    async def _check_opening_market(
        self, scope: ExecutionScope, orders: list[_Order], facts: AdmissionFacts,
    ) -> tuple[str | None, int | None]:
        """Check an entry against this VPS's own quotes, without changing any order.

        Every leg's quote must still be within its limit price, and the limit
        may exceed the quote by at most the approved slippage plus the local
        tolerance for a quote that moved in the deal's favour. A pair must also
        keep the approved spread; a single leg has no spread of its own.
        """
        try:
            quotes = {order.request['side']: await self._taking_quote(order.leg, order.request['side'])
                      for order in orders}
        except GuardPublicError as exc:
            return str(exc), None
        age = max(quote_age for _, quote_age in quotes.values())
        params = facts.legs[orders[0].client_order_id]['authorization']['open_params']
        if len(quotes) == 2:
            threshold = opening_spread_floor(params['triggerSpreadPct'], self.guard_settings.open_spread_tolerance_pct)
            if entry_spread_pct(buy_ask=quotes['buy'][0], sell_bid=quotes['sell'][0],
                                anchor=scope.anchor['value']) < threshold:
                return 'entry_spread_below_limit', age
        slippage = exact(params['slippagePct'])
        allowance = slippage + exact(self.guard_settings.open_price_tolerance_pct)
        for order in orders:
            request = order.request
            quote = exact(quotes[request['side']][0])
            headroom = (exact(request['plannedPrice']) - quote) * (1 if request['side'] == 'buy' else -1)
            if (request.get('slippagePct') is None or exact(request['slippagePct']) > slippage
                    or not 0 <= headroom <= quote * allowance / 100):
                return 'entry_price_outside_limit', age
        return None, None

    def _validate_dispatch(self, order: _Order, *, pair_admitted: bool = False) -> None:
        account_id, adapter, leg = order.account_id, order.adapter, order.leg
        if reason := self._dispatch_unavailable(account_id, adapter):
            raise NotSentError(reason)
        opening = order.request["phase"] == "open"
        feed = self.positions.feed(adapter, account_id, leg)
        if feed is not None:
            failure = feed.failure(leg)
            if failure is not None and failure.reject_class is RejectClass.POSITION_MODE:
                raise NotSentError(str(failure), reject_class=RejectClass.POSITION_MODE)
            # An admitted pair tolerates a transient resync, but an explicit
            # position refusal still blocks an opening until it is resolved.
            if opening and (failure is not None or (not pair_admitted and not feed.usable(leg))):
                raise NotSentError("private position stream is not synchronized",
                                   reject_class=RejectClass.POSITION_STREAM)
        # Both legs check together at the shared budget. A single top-up can
        # still be stopped after its nonce checkpoint, right up to the POST.
        if opening and not pair_admitted:
            order.validate_opening()

    def _opening_refusals(self, orders: list[_Order], *, admitted: bool = False) -> dict[str, tuple[RejectClass, str | None]]:
        refused: dict[str, tuple[RejectClass, str | None]] = {}
        for order in orders:
            if order.request["phase"] != "open":
                continue
            reason = getattr(order.adapter, "opening_permission_refusal", None)
            if reason is not None:
                refused[order.client_order_id] = (RejectClass.PERMISSION, reason)
                continue
            try:
                # Admission must decide a revoked account before a retired
                # route can turn that refusal into a temporary transport error.
                if admitted:
                    self._validate_dispatch(order)
                else:
                    order.validate_opening()
            except NotSentError as exc:
                refused[order.client_order_id] = (exc.reject_class, str(exc))
        if refused:
            for order in orders:
                refused.setdefault(order.client_order_id, (RejectClass.COMPANION_NOT_ADMITTED, None))
        return refused

    async def _unadmitted_portion(self, orders: list[_Order], prepared: list[_Order | dict], facts: AdmissionFacts,
                                  refusals: dict[str, tuple[RejectClass, str | None]] | None = None) -> list[dict]:
        refusals = refusals or {}
        # A peer may have committed the portion during preparation. Read both
        # missing receipts together so a concurrent commit cannot split the result.
        ids = [order.client_order_id for order, result in zip(orders, prepared)
               if isinstance(result, _Order) or not result.get("durableReceipt")]
        attempts = await self.store.get_attempts(ids) if ids else {}
        results = []
        for order, result in zip(orders, prepared):
            client_order_id = order.client_order_id
            if isinstance(result, _Order):
                rejection = refusals.get(client_order_id, (RejectClass.COMPANION_NOT_ADMITTED, None))
                result = result_payload(ExecutionResult.rejected(*rejection, client_order_id))
            if (existing := attempts.get(client_order_id)) is not None:
                result = await self._resume_admitted_order(order, facts.legs[client_order_id]["grant"], existing)
            elif not result.get("durableReceipt") and result.get("rejectClass") != RejectClass.COMPANION_NOT_ADMITTED.value:
                with diagnostic_output():
                    telemetry.count("refused")
                    log.info("deal=%s placement not admitted: phase=%s leg=%s client_order_id=%s class=%s retry_after_sec=%s",
                             diagnostic_name(order.scope.deal_id), order.request["phase"], order.leg.id,
                             diagnostic_name(client_order_id), result.get("rejectClass"), result.get("retryAfterSec"))
            results.append(result)
        return results

    @staticmethod
    def _parse_order(scope: ExecutionScope, payload: Mapping[str, object]) -> _Order:
        admission_started_at, admission_gc_ns = time.perf_counter(), collection_pause_ns()
        account_id = require_string(
            payload.get("accountId"), "accountId", max_length=32
        )
        leg = require_leg(payload.get("leg"), "leg")
        supplied_role = require_string(payload.get("legRole"), "legRole", max_length=4)
        if supplied_role not in ("buy", "sell"):
            raise GuardProtocolError("legRole is invalid")
        phase = require_string(payload.get("phase"), "phase", max_length=8)
        if phase not in ("open", "close"):
            raise GuardProtocolError("phase is invalid")
        side = require_string(payload.get("side"), "side", max_length=4)
        if side not in ("buy", "sell"):
            raise GuardProtocolError("side is invalid")
        qty = require_number(payload.get("qty"), "qty")
        planned_price = require_number(payload.get("plannedPrice"), "plannedPrice")
        slippage_pct = payload.get("slippagePct")
        if slippage_pct is not None:
            slippage_pct = require_number(slippage_pct, "slippagePct", allow_zero=True)
            if slippage_pct > SLIPPAGE_MAX_PCT:
                raise GuardProtocolError("slippagePct is outside the supported range")
        expected_fee = payload.get("expectedFeePct")
        if expected_fee is not None:
            try:
                expected_fee = require_taker_fee(expected_fee)
            except ValueError as exc:
                raise GuardProtocolError("expectedFeePct is outside the supported range") from exc
        client_order_id = require_string(
            payload.get("clientOrderId"), "clientOrderId", max_length=64
        )
        reduce_only = payload.get("reduceOnly")
        if not isinstance(reduce_only, bool) or (phase == "close") != reduce_only:
            raise GuardProtocolError("reduceOnly does not match the execution phase")
        protective = payload.get("protective", False)
        if not isinstance(protective, bool) or protective and phase != "close":
            raise GuardProtocolError("protective requires a close")
        request = {
            "orderId": scope.order_id,
            "authorizationId": scope.authorization_id,
            "phase": phase,
            "legRole": supplied_role,
            "leg": leg.as_payload(),
            "side": side,
            "qty": qty,
            "plannedPrice": planned_price,
            "reduceOnly": reduce_only,
            "protective": protective,
            "metrics": execution_context(payload.get("metrics"), phase),
            **({"slippagePct": slippage_pct} if slippage_pct is not None else {}),
            **({"expectedFeePct": expected_fee} if expected_fee is not None else {}),
        }
        digest = execution_request_hash(request)
        return _Order(scope, account_id, leg, request, digest, client_order_id,
                      admission_started_at, admission_gc_ns)

    async def _resume_admitted_order(self, command: _Order, grant: dict | None, existing: dict) -> dict:
        if grant is None:
            raise PermissionError("client_order_id was already used outside this execution scope")
        self._assert_attempt_identity(existing, scope=command.scope, account_id=command.account_id, digest=command.digest)
        telemetry.count("retries")
        return await self._resume_attempt(existing)

    async def _prepare_order(self, command: _Order, facts: dict, held: AsyncExitStack):
        scope, account_id, leg, request = command.scope, command.account_id, command.leg, command.request
        supplied_role, phase, side = request["legRole"], request["phase"], request["side"]
        planned_price, protective = request["plannedPrice"], request["protective"]
        expected_fee, client_order_id = request.get("expectedFeePct"), command.client_order_id
        reservation_price = None
        # The store returns a grant only when the entire immutable scope matches,
        # even when it has been revoked and only a saved result may be recovered.
        grant = facts["grant"]

        def refusal(reject_class: RejectClass, reason: str | None, retry_after_sec: float | None = None) -> dict:
            return result_payload(ExecutionResult.rejected(reject_class, reason, client_order_id, retry_after_sec))

        def budget_wait(exc: Exception) -> dict | None:
            # Position and fee reads wrap transport errors for the public protocol.
            cause = exc.__cause__ if isinstance(exc, GuardPublicError) else exc
            if isinstance(cause, NotSentError) and cause.is_budget_wait:
                return result_payload(cause.refusal(client_order_id))
            return None

        def account_refusal(reason: str) -> dict:
            code = normalize_execution_error_code(reason, fallback_code="credential_check_failed")
            rejection = (RejectClass.POSITION_MODE if code == SETUP_ERROR_POSITION_MODE_MISMATCH
                         else RejectClass.ROUTE_UNAVAILABLE)
            return refusal(rejection, code)

        # Results and uncertain requests outlive current account permissions.
        existing = facts["attempt"]
        if existing is not None:
            return await self._resume_admitted_order(command, grant, existing)
        try:
            if grant is None or grant["status"] != "active":
                raise PermissionError("live execution grant is not active")
            expected_account, leg_role = scope.account_for(leg)
            if account_id != expected_account:
                raise PermissionError("exchange account does not match the deal leg")
            expected_side = leg_role if phase == "open" else ("sell" if leg_role == "buy" else "buy")
            if supplied_role != leg_role or side != expected_side:
                raise PermissionError("order side is outside the confirmed deal")
            order = facts["authorization"] if phase == "open" else None
            if phase == "open":
                if scope.order_id is None or scope.authorization_id is None:
                    raise PermissionError("opening requires an order identity")
                if order is None:
                    raise PermissionError("opening order authorization is missing")
                if order["status"] != "active":
                    raise PermissionError("opening order authorization is not active")
                ledger = grant.get("position_ledger")
                if ledger is None:
                    raise AuthorizationIntegrityError("authorization has no position ledger")
                flat = ledger[leg_role]["qty"] == 0
                value = order["open_params"].get("margin", {}).get(leg_role)
                if value is not None:
                    original = order["id"] == order["order_id"] or (flat and facts["keeps_original_setup"])
                    if original or uses_renewed_margin(leg, value, flat=flat):
                        command.margin = LegMargin.parse(value, f"margin.{leg_role}")
            if facts["account_state"] == "needs_attention":
                # Validate the account and instruction before any venue work.
                # Recovery runs outside financial role locks; this request only
                # checks credentials and cannot clear unresolved reservations.
                command.refreshed = True
                try:
                    account = await self._check_account(account_id, reconcile=False)
                except GuardPublicError as exc:
                    if not self._can_close_after_verification_refusal(phase, exc, {leg.market}):
                        return account_refusal(exc.code)
                else:
                    if phase == 'open' and account['state'] != 'active':
                        return refusal(RejectClass.ROUTE_UNAVAILABLE, 'account_check_required')
            if facts["position_unconfirmed"] or (phase == "open" and facts["unpublished"]):
                command.refreshed = True
                try:
                    _, _, pending = await self._read_position(account_id, leg, fresh=False, role=leg_role)
                except GuardPublicError as exc:
                    permanent = {
                        "credential_check_failed": RejectClass.PERMISSION,
                        SETUP_ERROR_POSITION_MODE_MISMATCH: RejectClass.POSITION_MODE,
                    }.get(exc.code)
                    return budget_wait(exc) or refusal(permanent or RejectClass.POSITION_PENDING, str(exc))
                if phase == "open" and pending is not None:
                    return refusal(RejectClass.POSITION_PENDING, "position awaits publication or an unresolved order")
        except GuardPublicError as exc:
            return refusal(RejectClass.VENUE_UNAVAILABLE, str(exc))
        except (PermissionError, AuthorizationIntegrityError) as exc:
            return refusal(RejectClass.PERMISSION, str(exc))
        # Network preparation precedes the durable dispatch claim. A
        # refused lease proves that this request sent nothing.
        try:
            adapter = await held.enter_async_context(self.adapters.lease(account_id))
        except asyncio.CancelledError:
            raise
        except CredentialVerificationError as exc:
            return account_refusal(str(exc))
        except (PermissionError, AuthorizationIntegrityError, LookupError) as exc:
            return refusal(RejectClass.PERMISSION, str(exc))
        except NotSentError as exc:
            if wait := budget_wait(exc):
                return wait
            adapter = None
        except Exception:
            log.exception("adapter unavailable account_id=%s exchange=%s", account_id, leg.exchange)
            adapter = None
        if adapter is None or not self.router.usable(adapter):
            return refusal(RejectClass.ROUTE_UNAVAILABLE, "exchange account is not reachable")
        try:
            if (prepare := getattr(adapter, "prepare", None)) is not None:
                await prepare()
            feed = self.positions.feed(adapter, account_id, leg)
            if feed is not None:
                failure = feed.failure(leg)
                if failure is not None and failure.reject_class is RejectClass.POSITION_MODE:
                    return refusal(RejectClass.POSITION_MODE, str(failure))
                if phase == "open" and not feed.usable(leg):
                    return refusal(RejectClass.POSITION_STREAM, "private position stream is not synchronized")
            if not protective and (leg.exchange in LIGHTER_VENUES or getattr(adapter, "taker_fee", None) is not None):
                try:
                    fee = await self._taker_fee(adapter, leg)
                except GuardPublicError as exc:
                    return budget_wait(exc) or refusal(RejectClass.FEE_CHANGED, "account commission is not ready")
                if expected_fee is None or fee != expected_fee:
                    return refusal(RejectClass.FEE_CHANGED, "account commission changed before admission")
            if order is not None and self._uses_account_margin(leg):
                # A trigger may fire long after approval. Check before either
                # leg is admitted, with a fresh read on each entry from flat.
                try:
                    await self._verified_account_mode(
                        adapter, leg, command.margin.mode if command.margin else None,
                        max_age=0 if flat else self.guard_settings.reverify_cache_sec,
                    )
                except GuardPublicError as exc:
                    return refusal(RejectClass.PERMISSION, exc.code)
            if (prepare_submission := getattr(adapter, "prepare_submission", None)) is not None:
                remaining = self.guard_settings.request_timeout_sec
                if (deadline := command_deadline()) is not None:
                    remaining = min(remaining, deadline - time.monotonic())
                if remaining <= 0 or not command_is_current():
                    return refusal(RejectClass.ROUTE_UNAVAILABLE, "execution command expired before preparation")
                try:
                    with timing_context(client_order_id=client_order_id, phase=phase, deal_id=scope.deal_id, leg=leg.id):
                        async with asyncio.timeout(remaining):
                            # A prepared payment spends this wallet. A second
                            # purchase must read it after the first has settled.
                            if side == "buy" and getattr(adapter, "serializes_payment", False):
                                await held.enter_async_context(self._deal_locks.hold(
                                    ("payment", account_id, leg.quote_asset)))
                            submission = await prepare_submission(
                                leg, side, request["qty"], planned_price, client_order_id=client_order_id,
                                reduce_only=request["reduceOnly"], margin=command.margin,
                                **({"expected_flat": flat} if order is not None and uses_order_margin(leg) else {}),
                            )
                except TimeoutError:
                    return refusal(RejectClass.ROUTE_UNAVAILABLE, "order preparation timed out")
                if isinstance(submission, ExecutionResult):
                    assert submission.reject_class is not None
                    if submission.reject_reason == BINANCE_ALPHA_SESSION_EXPIRED:
                        self._recheck_in_background(account_id)
                    return refusal(submission.reject_class, submission.reject_reason, submission.retry_after_sec)
                command.submit = submission
        except CredentialVerificationError as exc:
            return account_refusal(str(exc))
        except TransportError as exc:
            return budget_wait(exc) or refusal(RejectClass.ROUTE_UNAVAILABLE, "exchange account is not ready")
        if order is not None and order["open_params"]["size"]["unit"] == "usd":
            try:
                reservation_price = await self._reservation_price(leg, side, planned_price,
                    execution_mode=adapter.execution_mode if side == "buy" else "market")
            except GuardPublicError as exc:
                return refusal(RejectClass.QUOTE_CHANGED, str(exc))
        command.reservation_price, command.adapter = reservation_price, adapter
        return command

    def _order_scope(self, leg, attempt, *, checkpoint=None, **authority):
        """Placement and recovery use the same journal and order identity checks."""
        request = attempt["request"]
        client_order_id = attempt["client_order_id"]

        async def save_dispatch(evidence):
            await self.store.checkpoint_dispatch(client_order_id, evidence)
            attempt["dispatch"] = evidence

        async def save_order(result, *, final=False):
            if checkpoint is not None and not final:
                await checkpoint(result)
                return
            result = canonicalize_execution_result(result, requested_qty=float(request["qty"]),
                client_order_id=client_order_id, base_asset=leg.base_asset)
            attempt["response"] = await finish_cleanup(self.store.finish_attempt(
                client_order_id=client_order_id, response=result_payload(result),
                unknown=True, reconciling=not final,
            ))

        return dispatch_scope(
            saved=attempt.get("dispatch"), save_order=save_order,
            # Recovery may refine a candidate, never authorize a signed submission.
            save=save_dispatch if checkpoint is None else None,
            save_candidate=save_dispatch if leg.market == MARKET_DEX else None,
            fee_cap=request.get("expectedFeePct"), protective=request.get("protective", False),
            attempt_id=attempt.get("id"),
            order_id_claimed=self.store.dex_order_id_claimed if leg.market == MARKET_DEX else None,
            **authority,
        )

    @staticmethod
    async def _order_response(submission: dict, call: Awaitable[ExecutionResult],
                              *, deadline: float | None = None) -> ExecutionResult:
        """Keep evidence observed before a lookup or cancellation was interrupted."""
        try:
            if deadline is None:
                return await call
            async with asyncio.timeout_at(deadline):
                return await call
        except asyncio.CancelledError:
            # External cancellation leaves no caller to record the result.
            if (result := submission.get("interrupted_order")) is not None:
                await submission["save_order"](result, final=True)
            raise
        except Exception:
            if (result := submission.get("interrupted_order")) is None:
                raise
            return result

    async def _dispatch_order(self, prepared, attempt, inserted, *,
                              unsent: tuple[RejectClass, str | None] | None = None,
                              pair_budget: PortionBudget | None = None) -> dict:
        scope, account_id, leg = prepared.scope, prepared.account_id, prepared.leg
        request, adapter = prepared.request, prepared.adapter
        phase, side = request["phase"], request["side"]
        qty, planned_price = request["qty"], request["plannedPrice"]
        reduce_only = request["reduceOnly"]
        slippage_pct = request.get("slippagePct")
        client_order_id = prepared.client_order_id
        admission_started_at, admission_gc_ns = prepared.started_at, prepared.gc_ns
        if not inserted:
            telemetry.count("retries")
            if attempt["state"] == "dispatching":
                saved = attempt.get("response")
                known = parse_result({"fees": [], **saved}) if saved else ExecutionResult(
                    0, None, requested_qty=qty, client_order_id=client_order_id,
                )
                return result_payload(dataclasses.replace(known, unknown=True, reject_class=None))
            return await self._resume_attempt(attempt)
        dispatched = dict(attempt)
        submission = None
        placement_started_at = None
        sent_ms = None

        def validate_dispatch():
            self._validate_dispatch(prepared, pair_admitted=pair_budget is not None and pair_budget.admitted)

        try:
            # No await between these checks and entering the adapter.
            # Preparation precedes the DB wait and is not a
            # dispatch guarantee. A lease keeps its adapter alive, not
            # current: the route or key may have changed while the attempt
            # was recorded. Nothing has been sent, and the next lease is
            # the current adapter, so the order waits for it instead of
            # starting on a retired one. CLOSE remains available for risk-off.
            if unsent is None:
                try:
                    validate_dispatch()
                except NotSentError as exc:
                    unsent = (exc.reject_class, str(exc))
            if unsent is not None:
                result = ExecutionResult.rejected(*unsent, client_order_id)
            else:
                async def authorize_dispatch():
                    nonlocal placement_started_at, sent_ms
                    if reason := self._dispatch_unavailable(account_id, adapter):
                        raise NotSentError(reason)
                    placement_started_at = time.monotonic()
                    if telemetry.enabled():
                        sent_ms = time.time_ns() // 1_000_000

                with (
                    self._order_scope(leg, dispatched, authorize=authorize_dispatch,
                                      validate_placement=validate_dispatch,
                                      placement_budget=(pair_budget, client_order_id) if pair_budget is not None else None,
                                      native_position=lambda: self.positions.native_position(adapter, account_id, leg),
                                      ) as submission,
                    timing_context(client_order_id=client_order_id, phase=phase, deal_id=scope.deal_id, leg=leg.id),
                ):
                    admitted_at, admitted_gc_ns = time.perf_counter(), collection_pause_ns()
                    try:
                        options = {"submission": prepared.submit} if prepared.submit is not None else {}
                        result = await self._order_response(submission, adapter.place_order(
                            leg, side, qty, planned_price,
                            client_order_id=client_order_id, reduce_only=reduce_only,
                            slippage_pct=slippage_pct, margin=prepared.margin, **options,
                        ))
                    finally:
                        if sent_ms is not None:
                            with diagnostic_output():
                                telemetry.venue_timing("submit", leg.exchange, (time.monotonic() - placement_started_at) * 1000)
                        # Written after the venue call: a record before it would
                        # delay the order it measures.
                        record_timing("guard_admission", admission_started_at, finished_at=admitted_at,
                                      gc_ms=(admitted_gc_ns - admission_gc_ns) / 1e6,
                                      deal_id=scope.deal_id, client_order_id=client_order_id,
                                      phase=phase, leg=leg.id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            telemetry.count("errors")
            log.exception(
                "adapter failure account_id=%s exchange=%s client_order_id=%s",
                account_id,
                leg.exchange,
                client_order_id,
            )
            result = ExecutionResult(
                filled_qty=0.0,
                avg_price=None,
                requested_qty=qty,
                client_order_id=client_order_id,
                unknown=True,
                reject_reason=f"guard adapter exception: {type(exc).__name__}",
                submission_error=f"adapter:{type(exc).__name__}",
            )
        finally:
            if pair_budget is not None:
                pair_budget.finish(client_order_id)
        result = canonicalize_execution_result(
            result,
            requested_qty=qty,
            client_order_id=client_order_id,
            base_asset=leg.base_asset,
        )
        if submission is not None and submission["submission_error"] is not None:
            result = dataclasses.replace(result, submission_error=submission["submission_error"])
        # A venue may publish an order's fills a beat after its state:
        # ask about the same client id again before calling it unknown.
        if result.unknown:
            if unsent is not None:
                raise RuntimeError("an unsent refusal cannot have an unknown outcome")
            telemetry.count("reconciles")
            result = await self._reconcile_result(
                adapter, leg, dispatched, result, placement_started_at=placement_started_at,
            )
        # Keep the receipt if the caller stops waiting after the venue answered.
        response = await self._finish_order(adapter, leg, dispatched, result)
        with diagnostic_output():
            telemetry.outcome(response, side=side, planned=planned_price, sent=sent_ms, started=admission_started_at)
        if (
            leg.exchange == "binalpha"
            and response.get("rejectClass") == RejectClass.PERMISSION.value
        ):
            self._recheck_in_background(account_id)
        return response

    async def _finish_order(self, adapter, leg: LegKey, attempt, result: ExecutionResult) -> dict:
        """Placement and recovery publish the same fill evidence to the active watch."""
        _record_entry(adapter, leg, attempt["request"], result)
        return await finish_cleanup(self.store.finish_attempt(
            client_order_id=attempt["client_order_id"], response=result_payload(result), unknown=result.unknown,
        ))

    @staticmethod
    def _assert_attempt_identity(
        attempt: Mapping[str, object],
        *,
        scope: ExecutionScope,
        account_id: str,
        digest: str,
    ) -> None:
        # Missing and explicit false denote the same ordinary purpose. Compare
        # the normalized durable request, including the purpose when protective.
        if (
            execution_request_hash(attempt["request"]) != digest
            or str(attempt["deal_id"]) != scope.deal_id
            or str(attempt["grant_id"]) != scope.grant_id
            or attempt.get("order_id") != scope.order_id
            or str(attempt["account_id"]) != account_id
        ):
            raise PermissionError(
                "client_order_id was already used outside this execution scope"
            )

    def _recovery_remaining(self, attempt: Mapping[str, object]) -> float:
        """An immutable database timestamp keeps restarts from restarting polling."""
        created = attempt.get("created_at")
        if not isinstance(created, datetime) or created.tzinfo is None:
            raise AuthorizationIntegrityError("execution attempt has no creation timestamp")
        return max(0.0, self.guard_settings.execution_recovery_sec
                   - max(0.0, time.time() - created.timestamp()))

    async def _reconcile_locked_attempt(self, snapshot: Mapping[str, object], *, automatic: bool) -> dict | None:
        """Queue and lookup share a budget; settle a claim before releasing its lock."""
        role = snapshot['request'].get('legRole')
        if role not in ('buy', 'sell'):
            raise GuardProtocolError('attempt.legRole is invalid')
        deadline = time.monotonic() + self.guard_settings.request_timeout_sec
        async with AsyncExitStack() as locked:
            async with asyncio.timeout_at(deadline):
                await locked.enter_async_context(self._deal_locks.hold((str(snapshot['deal_id']), role)))
                current = await self.store.get_attempt(str(snapshot['client_order_id']))
            if current is None or str(current['state']) not in ('dispatching', 'unknown'):
                return None
            return await self._reconcile_attempt(current, automatic=automatic, deadline=deadline)

    async def _reconcile_attempt(self, attempt: Mapping[str, object], *, automatic: bool = True,
                                 deadline: float | None = None) -> dict:
        """Settle one dispatched attempt from the venue and record the answer.

        The single reconciliation of every caller: an order retry, the
        recovery sweep and an explicit position refresh. The caller holds the
        attempt's deal and leg lock, like the dispatch it replaces.
        """
        if attempt["state"] in ("terminal", "acknowledged"):
            return dict(attempt["response"])
        client_order_id = str(attempt['client_order_id'])
        saved = attempt.get("response")
        if saved and saved.get("ambiguousOrderId"):
            # An interrupted lookup can leave its checkpoint in dispatching.
            # No venue lookup can disambiguate it, even after the recovery window.
            if attempt["state"] == "dispatching":
                return await finish_cleanup(self.store.finish_attempt(
                    client_order_id=client_order_id, response=saved, unknown=True))
            return dict(saved)
        if automatic and self._recovery_remaining(attempt) <= 0:
            # Keep UNKNOWN and every priced partial. A timeout is neither an
            # owner acknowledgement nor evidence that nothing was executed.
            known = parse_result(saved) if saved else None
            leg = require_leg(attempt["request"].get("leg"), "attempt.leg")
            adapter = self.adapters.current(str(attempt["account_id"]))
            with dispatch_scope(saved=attempt.get("dispatch"), attempt_id=attempt.get("id")):
                cached = cached_order_result(
                    adapter, leg, float(attempt["request"]["qty"]), client_order_id,
                    **_attempt_fingerprint(attempt),
                )
            if cached is not None:
                result = canonicalize_execution_result(preserve_execution_evidence(known, cached),
                    requested_qty=float(attempt["request"]["qty"]),
                    client_order_id=client_order_id, base_asset=leg.base_asset)
                return await self._finish_order(adapter, leg, attempt, result)
            return dict(saved) if saved else result_payload(ExecutionResult(
                0, None, requested_qty=attempt["request"]["qty"],
                client_order_id=client_order_id, unknown=True))
        if deadline is None:
            deadline = time.monotonic() + self.guard_settings.request_timeout_sec
        result = None

        async def settle_interrupted():
            # Claim may have committed even if its acknowledgement was lost.
            # Read under the caller's leg-lock and preserve newer checkpoints.
            current = await self.store.get_attempt(client_order_id)
            if current is None:
                raise LookupError('execution attempt not found')
            if str(current['state']) in ('terminal', 'acknowledged'):
                return dict(current['response'])
            response = result_payload(result) if result is not None else current.get('response')
            if response is None:
                response = result_payload(ExecutionResult(0, None,
                    requested_qty=attempt['request']['qty'], client_order_id=client_order_id, unknown=True))
            if str(current['state']) != 'dispatching' and result is None:
                return dict(response)
            return await self.store.finish_attempt(client_order_id=client_order_id,
                response=response, unknown=result.unknown if result is not None else True)

        try:
            async with AsyncExitStack() as leased:
                # Do not restart the budget after waiting for account verification.
                async with asyncio.timeout_at(deadline):
                    attempt = await self.store.begin_attempt_reconciliation(client_order_id)
                    if str(attempt['state']) in ('terminal', 'acknowledged'):
                        return dict(attempt['response'])
                    adapter = await leased.enter_async_context(self.adapters.lease(str(attempt['account_id'])))
                leg = require_leg(attempt['request'].get('leg'), 'attempt.leg')
                result = await self._reconcile_result(adapter, leg, attempt,
                    dataclasses.replace(parse_result(attempt['response']), unknown=True) if attempt.get('response') else None,
                    automatic=automatic, deadline=deadline)
                # Publish before lease cleanup can wait on retired transports.
                # The lookup deadline must not abandon an observed result.
                return await self._finish_order(adapter, leg, attempt, result)
        except TimeoutError:
            return await finish_cleanup(settle_interrupted())
        except (Exception, asyncio.CancelledError):
            await finish_cleanup(settle_interrupted())
            raise

    async def _reconcile_result(
        self, adapter, leg: LegKey, attempt: Mapping[str, object], known: ExecutionResult | None,
        *, automatic: bool = True, deadline: float | None = None, placement_started_at: float | None = None,
    ) -> ExecutionResult:
        """One bounded lookup budget for placement, refresh and recovery.

        Never resubmits an order or erases earlier execution evidence. A fresh
        lookup observes the current cooldown; a saved retry-after is historical.
        Persist new evidence before waiting again, so cancellation or restart
        cannot turn a later regressing answer into a proven zero.
        """
        attempt = dict(attempt)
        request = attempt["request"]
        client_order_id = str(attempt["client_order_id"])
        requested_qty = float(request["qty"])
        saved_response = attempt.get("response")

        def merge(answer):
            # A terminal answer may omit a price already proven for exactly
            # this cumulative fill. A larger fill needs its own price.
            if (isinstance(answer, ExecutionResult) and answer.avg_price is None
                    and known is not None and answer.filled_qty == known.filled_qty):
                answer = dataclasses.replace(answer, avg_price=known.avg_price)
            return preserve_execution_evidence(known, canonicalize_execution_result(
                answer, requested_qty=requested_qty, client_order_id=client_order_id,
                base_asset=leg.base_asset,
            ))

        async def checkpoint(evidence: ExecutionResult | None = None) -> None:
            nonlocal known, saved_response
            if evidence is not None:
                known = merge(evidence)
            # An identity conflict ends polling. The caller persists it once
            # as UNKNOWN without leaving an intermediate dispatch claim.
            if known is None or known.ambiguous_order_id:
                return
            _record_entry(adapter, leg, request, known)
            response = result_payload(known)
            if response != saved_response:
                saved_response = await finish_cleanup(self.store.finish_attempt(
                    client_order_id=client_order_id, response=response,
                    unknown=True, reconciling=True,
                ))
                known = parse_result(saved_response)

        budget = (self._recovery_remaining(attempt) if automatic
                  else self.guard_settings.request_timeout_sec)
        started = time.monotonic()
        deadline = min(deadline if deadline is not None else math.inf,
                       started + min(budget, self.guard_settings.request_timeout_sec))
        recovery_delays = getattr(adapter, "placement_recovery_delays", None)
        schedule = recovery_delays if placement_started_at is not None else None
        if schedule is not None:
            attempts = len(schedule)
            # A slow lookup must not consume the slot of the next one. Give
            # the final lookup one more interval for its REST round trips.
            interval = schedule[-1] - schedule[-2]
            deadline = min(deadline, placement_started_at + schedule[-1] + interval)
        else:
            attempts = 1 if recovery_delays is not None and automatic else self.guard_settings.execution_attempts
        for retry in range(attempts):
            await checkpoint()
            if known is not None and (not known.unknown or known.ambiguous_order_id):
                return known
            if time.monotonic() >= deadline:
                break
            call_deadline = deadline
            fingerprint = _attempt_fingerprint(attempt)
            if known is not None and known.exchange_order_id is not None:
                fingerprint["exchange_order_id"] = known.exchange_order_id
                if known.filled:
                    fingerprint["known_fill"] = known
            if schedule is not None:
                scheduled_at = placement_started_at + schedule[retry]
                cached = await wait_for_order_result(
                    adapter, leg, requested_qty, client_order_id,
                    delay=max(0.0, min(deadline, scheduled_at) - time.monotonic()),
                    exchange_order_id=fingerprint.get("exchange_order_id"),
                )
                if cached is not None:
                    return merge(cached)
                if retry + 1 < attempts:
                    call_deadline = min(deadline, placement_started_at + schedule[retry + 1])
            elif retry:
                delay = self.guard_settings.execution_retry_backoff_sec * 2 ** (retry - 1)
                await asyncio.sleep(min(delay, max(0.0, deadline - time.monotonic())))
            if recovery_delays is not None:
                fingerprint["checkpoint"] = checkpoint
                if retry + 1 == attempts:
                    fingerprint["search_history"] = True
                    fingerprint["invalidate_missing"] = ((known is None or not known.filled)
                                                         and self._recovery_remaining(attempt) > 0)
            if time.monotonic() >= call_deadline:
                continue
            try:
                with self._order_scope(leg, attempt, checkpoint=checkpoint) as submission:
                    telemetry.count("lookups")
                    answer = await self._order_response(
                        submission, adapter.reconcile_order(leg, requested_qty, client_order_id, **fingerprint),
                        deadline=call_deadline,
                    )
                known = merge(answer)
                if not known.unknown or known.retry_after_sec is not None:
                    return known
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                if schedule is None:
                    break
            except Exception:
                if known is None:
                    raise
                log.exception("order reconciliation failed client_order_id=%s", client_order_id)
                break
        return known if known is not None else ExecutionResult(
            0, None, requested_qty=requested_qty, client_order_id=client_order_id,
            unknown=True, reject_reason="automatic order verification requires owner review")

    async def _resume_attempt(self, attempt: Mapping[str, object]) -> dict:
        try:
            response = await self._reconcile_attempt(attempt)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # This identity already has durable dispatch evidence. A failed
            # replay cannot prove that its original order was never sent.
            log.warning("execution replay unresolved client_order_id=%s type=%s",
                        attempt['client_order_id'],type(exc).__name__)
            saved = attempt.get('response')
            known = parse_result({'fees':[],**saved}) if saved else ExecutionResult(
                0,None,requested_qty=attempt['request']['qty'],client_order_id=attempt['client_order_id'])
            response = result_payload(dataclasses.replace(known,unknown=True,reject_class=None,
                reject_reason='execution result requires reconciliation'))
        if str(attempt["state"]) not in ("terminal", "acknowledged") and not response.get("unknown"):
            # Same order as the recovery sweep: the attempt is settled, so the account may
            # now qualify to come back -- but only through a fresh verification, and never
            # at the cost of the reconciliation result the caller is waiting for.
            try:
                await self._check_account(str(attempt["account_id"]), fresh=True, reconcile=False)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception(
                    "resumed account remains blocked account_id=%s",
                    attempt["account_id"],
                )
        return {**response, "durableReceipt": True, "journalReceiptId": attempt["id"]}
