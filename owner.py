"""Local owner authority. The trading connection cannot approve itself."""
from __future__ import annotations

import asyncio
import logging
import secrets
import time
from contextlib import suppress
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from executor import telemetry
from executor.adapters.credentials import credential_specs_payload
from executor.budget import VenueBudget
from executor.command import command_is_current, command_permission
from executor.common.public_errors import CREDENTIAL_PERMISSION_ERRORS
from executor.connection import CONNECTION_NOTICE_DELAY_SEC
from executor.execution import ExecutionScope
from executor.instructions import LEVERAGE_CONFIRMATION_SEC
from executor.protocol import (
    GuardProtocolError,
    GuardPublicError,
    is_closing_portion,
    parse_scope,
    portion_orders,
    scope_payload,
)
from executor.updates import UpdateNotice, recorded_version

# Leave time for the offline confirmation and the host's ten-minute update cycle.
AUTO_UPDATE_NOTICE_DELAY_SEC = 20 * 60


@dataclass
class LeverageRequest:
    id: str
    scope: ExecutionScope
    changes: dict[str, int]
    facts: dict
    expires_at: float
    applying: bool = False
    outcome: dict | Exception | None = None

    def pending_facts(self) -> dict:
        remaining_ms = max(1, round((self.expires_at - time.monotonic()) * 1000))
        return {**self.facts, "leveragePendingMs": remaining_ms}


def _require_active_accounts(accounts):
    for account in accounts:
        if account["state"] != "active":
            issue = account.get("issueCode")
            raise GuardPublicError(issue if issue in CREDENTIAL_PERMISSION_ERRORS else "executor_accounts_unready")


class OwnerControl:
    REMOTE_CONTROL = frozenset({"describe", "list_accounts", "egress_status", "create_grant",
                                "placement_idle", "check_connection", "send_placement_code"})

    def __init__(self, guard, *, owner_id, engine_enabled=True, update_timer: Path | None = None):
        if type(owner_id) is not int or owner_id <= 0:
            raise ValueError("executor requires one owner")
        self.guard, self.owner_id = guard, owner_id
        self._approved = set()
        # Spreadex may connect only while this is set. Only the owner changes it.
        self.engine_enabled = asyncio.Event()
        self._connection_lock = asyncio.Lock()
        self._update_timer = update_timer
        self._update_until = 0.0
        self._active_changes = 0
        self.connection_token = secrets.token_hex(8)
        if engine_enabled:
            self.engine_enabled.set()
        self.channel = None
        self._check_release = asyncio.Event()
        self._reset_update_notice()
        self.send_placement_code = None
        self.send_leverage_request = None
        self._leverage_requests: dict[str, LeverageRequest] = {}

    @property
    def connected(self) -> bool:
        return self.channel is not None and not self.channel.closed

    @property
    def auto_update(self) -> bool | None:
        # Only the signed host installer can publish the timer marker. The
        # owner controls a separate, empty opt-in file in the persistent volume.
        if self._update_timer is None or not self._update_timer.is_file():
            return None
        return (self.guard.guard_settings.key_directory / "auto-update").is_file()

    @property
    def installer_version(self) -> str | None:
        return recorded_version(self._update_timer) if self._update_timer else None

    def set_auto_update(self, enabled: bool) -> None:
        if self.auto_update is None or time.monotonic() < self._update_until:
            raise GuardPublicError("executor_busy")
        path = self.guard.guard_settings.key_directory / "auto-update"
        if enabled:
            path.touch(mode=0o600)
        else:
            path.unlink(missing_ok=True)

    def _update_idle(self) -> bool:
        now = time.monotonic()
        return (not self._active_changes and not self._connection_lock.locked() and now >= self._update_until
                and not any(request.applying or request.expires_at > now for request in self._leverage_requests.values())
                and self.auto_update is True)

    async def _prepare_update(self) -> int:
        """Return the local restart window in nanoseconds, or zero if busy."""
        # Engine sees multi-portion operations. The local executor also sees
        # work still finishing on a previous connection and bot confirmations.
        if not self._update_idle():
            return 0
        channel = self.channel
        window = self.guard.guard_settings.request_timeout_sec
        if self.connected:
            # The hub allows one command lifetime for this round trip and
            # reserves another for Compose. Never act on a delayed reply.
            window = channel.frame_ttl
            deadline = time.monotonic() + window
            try:
                async with asyncio.timeout(window):
                    reply = await channel.call("maintenance", "prepare_update", {})
            except (TimeoutError, ConnectionError):
                return 0
            if (reply.get("ok") is not True or reply.get("result") is not True
                    or channel is not self.channel or channel.closed or not self._update_idle()
                    or time.monotonic() >= deadline):
                return 0
        elif self.engine_enabled.is_set() and not self._offline_restart_allowed:
            # Only a confirmed signed protocol upgrade makes the old session
            # unusable. A network outage alone never grants permission.
            return 0
        # Fence reconnects until Compose stops us. A crashed installer must not
        # leave a running executor permanently paused.
        self._update_until = time.monotonic() + window
        return int(window * 1_000_000_000)

    def on_connect(self, channel):
        self.channel = channel
        self._reset_update_notice()
        self._check_release.set()

    async def watch_releases(self):
        """Read the latest approval after reconnect, then once a minute on the signed channel."""
        while True:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._check_release.wait(), timeout=60)
            self._check_release.clear()
            channel = self.channel
            try:
                if channel is None or not channel.can_report:
                    continue
                reply = await channel.call("maintenance", "update_notice", {})
                if self.channel is channel and not channel.closed and reply.get("ok") is True:
                    self.on_update_notice(reply["result"])
            except (ConnectionError, TimeoutError):
                pass
            except Exception as exc:
                # An advisory request must never stop the supervised trading process.
                logging.getLogger(__name__).warning("release check failed type=%s", type(exc).__name__)

    def on_update_notice(self, data: dict | None):
        # The signed protocol requirement stands even if its optional details
        # are absent or unreadable. Never reuse a previous release's link.
        self.update_notice = None
        if data is None or not self.engine_enabled.is_set():
            return
        try:
            self.update_notice = UpdateNotice(**data)
        except (TypeError, ValueError):
            logging.getLogger(__name__).warning("invalid executor release announcement")

    def _reset_update_notice(self):
        self.update_notice: UpdateNotice | None = None
        self._update_required_since: float | None = None
        self._offline_restart_allowed = False
        self.notified_update_modes: set[bool] = set()

    def on_connection_error(self, reason: str):
        if reason != "update_required" or not self.engine_enabled.is_set():
            self.update_notice = None
            self._update_required_since = None
            self._offline_restart_allowed = False
            return
        # A later signed rejection must confirm the offline restart window.
        now = time.monotonic()
        if self._update_required_since is None:
            self._update_required_since = now
        self._offline_restart_allowed = now - self._update_required_since >= CONNECTION_NOTICE_DELAY_SEC

    @property
    def update_notice_due(self) -> bool:
        if self._update_required_since is None:
            return False
        automatic = self.auto_update is True
        return automatic not in self.notified_update_modes and (
            not automatic or time.monotonic() - self._update_required_since >= AUTO_UPDATE_NOTICE_DELAY_SEC
        )

    async def on_disconnect(self):
        if self.engine_enabled.is_set():
            telemetry.count("disconnects")
        self.channel = None
        self.update_notice = None

    def _connection_status(self) -> dict:
        return dict(engineEnabled=self.engine_enabled.is_set(), connected=self.connected)

    async def set_engine_enabled(self, enabled: bool) -> dict:
        """Connect Spreadex, or cut it off together with every command it already sent."""
        if type(enabled) is not bool:
            raise ValueError("enabled must be a boolean")
        token = self.connection_token
        async with self._connection_lock:
            # A stop that took effect while this request waited wins.
            if enabled and token != self.connection_token:
                return self._connection_status()
            channel = self.channel if not enabled else None
            if not enabled:
                self.engine_enabled.clear()
                self.channel = None
                self._reset_update_notice()
                # Invalidate outstanding decisions even on a repeated disconnect.
                self.connection_token = secrets.token_hex(8)
                self._leverage_requests.clear()
                if channel is not None:
                    # Fence dispatch immediately. Socket shutdown can wait
                    # until the owner's decision is durable.
                    channel.closed = True
            try:
                await self.guard.store.set_engine_enabled(user_id=self.owner_id, enabled=enabled)
            finally:
                if channel is not None:
                    await channel.close()
            if enabled:
                self.engine_enabled.set()
            return self._connection_status()

    def _local_permission(self, *, deadline=None, require_enabled=True):
        """A reconnect must not revive a tap still waiting on the journal or venue."""
        if require_enabled and not self.engine_enabled.is_set():
            raise GuardPublicError("executor_confirmation_unavailable")
        token = self.connection_token
        return command_permission(lambda: self.connection_token == token, deadline=deadline)

    async def set_approval_limits(self, limit_usd: Decimal | None, max_leverage: int | None) -> None:
        # The owner can configure limits before enabling the connection.
        with self._local_permission(require_enabled=False):
            await self.guard.store.set_approval_limits(user_id=self.owner_id, limit_usd=limit_usd,
                                                       max_leverage=max_leverage)

    async def status(self) -> dict:
        exposure = await self.guard.store.owner_exposure(user_id=self.owner_id)
        # Read the persisted switch and limits after the potentially slow aggregate.
        state = await self.guard.store.owner_state()
        limit = state["approval_limit_usd"]
        return dict(ownerId=self.owner_id, engineEnabled=state["engine_enabled"], connected=self.connected,
                    approvalLimitUsd=None if limit is None else float(limit),
                    approvalMaxLeverage=state["approval_max_leverage"],
                    deals=exposure["deals"], openUsd=float(exposure["usd"]))

    async def approved(self, scope, *, position_only=False):
        self._check_owner({"userId": scope.user_id})
        if position_only:
            scope = replace(scope, authorization_id=None)
        identity = scope.grant_id, scope.authorization_id
        if identity in self._approved:
            return
        if not await self.guard.store.owner_approved(scope):
            raise GuardPublicError("owner_confirmation_required")
        # Approvals are immutable. Revocation/expiry/account state still go
        # through the journal's transactional checks on every admission.
        self._approved.add(identity)

    async def auto_approve(self, identifier) -> bool:
        if not self.engine_enabled.is_set() or not command_is_current():
            return False
        return await self.guard.store.auto_approve(user_id=self.owner_id, identifier=identifier)

    def _check_owner(self, payload):
        scope = payload.get("scope")
        owner = scope.get("userId") if isinstance(scope, dict) else payload.get("userId", self.owner_id)
        if type(owner) is not int or owner != self.owner_id:
            raise PermissionError("foreign executor owner")

    async def remote(self, domain, method, payload):
        if not self.engine_enabled.is_set():
            raise PermissionError("the owner disconnected Spreadex")
        if time.monotonic() < self._update_until:
            raise GuardPublicError("capacity_exhausted")
        self._check_owner(payload)
        if domain == "control":
            if method not in self.REMOTE_CONTROL:
                raise PermissionError("this operation requires the local owner")
            if method == "send_placement_code":
                if self.send_placement_code is None:
                    raise GuardPublicError("executor_confirmation_unavailable")
                await self.send_placement_code(payload.get("identity"), payload.get("code"))
                return {"delivered": True}
            if method == "check_connection":
                await self.guard.control("placement_idle", {"userId": self.owner_id})
                accounts = await self.guard.store.list_accounts(self.owner_id)
                _require_active_accounts(accounts)
                accounts = await self.guard._check_accounts((account["id"] for account in accounts),
                                                            fresh=True, reconcile=False)
                _require_active_accounts(accounts)
                for account in accounts:
                    verification = account.get("verification") or {}
                    if not self.guard.store.accepts_credentials(
                        account["exchange"], verification.get("withdrawalDisabled"), verification.get("credentialType"),
                    ):
                        raise GuardPublicError("withdrawal_permission_unverified")
                return {"ready": True}
            if method == "describe":
                return dict(ownerId=self.owner_id, connection="ready", placement="self", localCredentials=True,
                            leverageConfirmation=self.send_leverage_request is not None,
                            exchanges=[{k:v for k,v in spec.items() if k != "fields"}
                                for spec in credential_specs_payload() if any(
                                    exchange == spec["exchange"] for exchange, market in self.guard.market_reader.supported)])
            result = await self.guard.control(method, {**payload, "userId": self.owner_id})
            if method == "create_grant":
                return {**result, "approvalRequired": not await self.auto_approve(result["id"])}
            return result
        if domain == "watch":
            return await self.guard.watch(method, {**payload, "userId": self.owner_id})
        if domain != "execution":
            raise GuardProtocolError("unknown executor domain")
        if method in ("place_portion", "set_leverage"):
            self._active_changes += 1
            try:
                if method == "set_leverage":
                    return await self._request_leverage(payload)
                scope = parse_scope(payload.get("scope"))
                orders = portion_orders(payload.get("orders"))
                await self.approved(scope, position_only=is_closing_portion(orders))
                return await self.guard._place_portion(scope, orders, verify_opening_market=True)
            finally:
                self._active_changes -= 1
        if method == "margin_settings":
            scope = parse_scope(payload.get("scope"))
            await self.approved(scope, position_only=True)
            request = self._pending_leverage(scope.deal_id)
            if request is not None and request.scope.grant_id == scope.grant_id:
                return request.pending_facts()
            return await self.guard.execute(method, payload)
        if method == "revise_open_policy":
            scope = parse_scope(payload.get("scope"))
            await self.approved(scope)
            revision = await self.guard.execute(method, payload)
            identifier = revision["authorizationId"]
            if not await self.auto_approve(identifier):
                raise GuardPublicError("owner_confirmation_required")
            await self.approved(replace(scope, authorization_id=identifier))
            return revision
        if method == "position_events":
            initial = payload
            async def checked():
                async for change in initial["changes"]:
                    self._check_owner(change)
                    if any(not isinstance(row, list) or len(row) != 3 or row[0] != self.owner_id
                           for row in change.get("add", [])):
                        raise PermissionError("foreign position subscription")
                    yield change
            return await self.guard.execute(method, {**payload, "changes": checked()})
        # Retiring an authority and reading/acknowledging recorded facts do not
        # grant new orders. They also work before an imported grant is approved.
        # An acknowledgement with roles also reads venue positions, like a watch.
        recovery_validation = method == "validate_grant" and "authorizationHash" not in payload
        acknowledgement = method == "confirm_journaled" and "roles" not in payload
        if ("scope" in payload and not recovery_validation and not acknowledgement
                and method not in {"seal_open", "seal_unadmitted_open", "finish_grant", "revoke_deal_grants",
                                   "execution_facts", "recovery_state", "execution_fees"}):
            # Exits also need pricing, observation and automatic position reconciliation.
            position_only = (method in {"instrument", "taker_fee", "watch_positions", "confirm_journaled"}
                             or (method == "preflight" and payload.get("phase") == "close")
                             or (method == "refresh_positions" and payload.get("preserveOpen") is True))
            await self.approved(parse_scope(payload["scope"]), position_only=position_only)
        return await self.guard.execute(method, payload)

    def _pending_leverage(self, deal_id: str) -> LeverageRequest | None:
        for key, request in tuple(self._leverage_requests.items()):
            if not request.applying and request.expires_at <= time.monotonic():
                del self._leverage_requests[key]
        return self._leverage_requests.get(deal_id)

    async def _request_leverage(self, payload) -> dict:
        # Limits are set and changes confirmed only in the owner's bot.
        if self.send_leverage_request is None:
            raise GuardPublicError("executor_confirmation_unavailable")
        scope, changes = self.guard.leverage_request(payload)
        await self.approved(scope, position_only=True)
        async with self.guard._deal_locks.hold(("claim", scope.grant_id)):
            if self._pending_leverage(scope.deal_id) is not None:
                raise GuardPublicError("position_refresh_busy")
            await self.guard._grant_for_scope(scope)
            await self.guard.store.require_idle_position(scope, changes)
            facts = await self.guard._margin_settings(scope)
            for role in changes:
                if "leverage" not in (facts["margin"][role] or {}):
                    leg = scope.buy_leg if role == "buy" else scope.sell_leg
                    raise GuardPublicError("venue_setup_failed", exchange=leg.exchange)
            changes = {role: value for role, value in changes.items() if facts["margin"][role]["leverage"] != value}
            if not changes:
                return facts
            limit = (await self.guard.store.owner_state())["approval_max_leverage"]
            if not self.engine_enabled.is_set() or not command_is_current():
                raise GuardPublicError("executor_confirmation_unavailable")
            request = None
            if limit is None or max(changes.values()) > limit:
                request = LeverageRequest(uuid4().hex, scope, changes, facts,
                                          time.monotonic() + LEVERAGE_CONFIRMATION_SEC)
                self._leverage_requests[scope.deal_id] = request
        if request is None:
            # Within the owner's limit: apply under this command's own deadline.
            return await self.guard.set_leverage({"scope": scope_payload(scope), "leverage": changes},
                                                 expected=facts["margin"])
        try:
            await self.send_leverage_request(request)
        except (Exception, asyncio.CancelledError) as exc:
            if not request.applying and self._leverage_requests.get(scope.deal_id) is request:
                del self._leverage_requests[scope.deal_id]
            if not request.applying or isinstance(exc, asyncio.CancelledError):
                raise
        if self._pending_leverage(scope.deal_id) is request:
            return request.pending_facts()
        if isinstance(request.outcome, Exception):
            raise request.outcome
        if request.outcome is not None:
            return request.outcome
        return await self.guard.execute("margin_settings", {"scope": payload["scope"]})

    async def confirm_leverage(self, identifier: str, *, approved: bool) -> dict | None:
        request = next((request for request in self._leverage_requests.values() if request.id == identifier), None)
        if request is None or self._pending_leverage(request.scope.deal_id) is None or request.applying:
            raise GuardPublicError("executor_confirmation_unavailable")
        deal_id = request.scope.deal_id
        request.applying = True
        # Disconnecting invalidates confirmations immediately, even if the
        # exchange has not yet answered an already approved change.
        self._active_changes += 1
        try:
            if not approved:
                return None
            deadline = min(request.expires_at, time.monotonic() + self.guard.guard_settings.request_timeout_sec)
            with VenueBudget.work("trade"), self._local_permission(deadline=deadline):
                async with asyncio.timeout(max(0, deadline - time.monotonic())):
                    request.outcome = await self.guard.set_leverage(
                        {"scope": scope_payload(request.scope), "leverage": request.changes},
                        expected=request.facts["margin"],
                    )
                    return request.outcome
        except Exception as exc:
            request.outcome = exc
            raise
        finally:
            self._active_changes -= 1
            if self._leverage_requests.get(deal_id) is request:
                del self._leverage_requests[deal_id]

    async def pending(self):
        return await self.guard.store.pending_owner_approvals(user_id=self.owner_id)

    async def approve(self, identifier):
        with self._local_permission():
            return await self.guard.store.approve_owner_grant(user_id=self.owner_id, identifier=identifier)

    async def reject(self, identifier):
        with self._local_permission():
            await self.guard.store.reject_owner_grant(user_id=self.owner_id, identifier=identifier)

    async def pair(self, *, chat_id, code, language):
        if type(chat_id) is not int or chat_id <= 0 or not isinstance(code, str):
            return False
        return await self.guard.store.pair_owner_chat(user_id=self.owner_id, chat_id=chat_id, code=code,
                                                      language=language)

    async def set_language(self, language: str) -> None:
        await self.guard.store.set_owner_language(user_id=self.owner_id, language=language)

    async def local(self, method, payload):
        if method == "prepare_update":
            return await self._prepare_update()
        if method == "status":
            return await self.status()
        if method == "set_engine_enabled":
            return await self.set_engine_enabled(payload.get("enabled"))
        self._check_owner(payload)
        return await self.guard.control(method, {**payload, "userId": self.owner_id})
