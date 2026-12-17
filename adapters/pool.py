"""Account-owned adapters, credential generations and transport lifetime."""
from __future__ import annotations

import asyncio
import contextvars
import logging
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field

from executor.adapters.credentials import SPECS, credential_spec
from executor.adapters.egress import (
    DIRECT,
    KEEPALIVE_INTERVAL_SEC,
    Egress,
    EgressLink,
    direct_egress,
)
from executor.adapters.live import VenueAdapter, build_trade_adapter
from executor.adapters.private import close_private_feeds
from executor.adapters.rest import NotSentError
from executor.budget import Meter, VenueBudget
from executor.command import finish_cleanup
from executor.crypto import KeyRing, credential_context
from executor.observability import timed
from executor.settings import Settings
from executor.store import GuardStore, _KeyedLocks
from executor.verification import (
    BINANCE_ALPHA_SESSION_EXPIRED,
    CredentialVerificationError,
    verify_adapter,
)

log = logging.getLogger("executor")

_ADAPTER_REAPER_MIN_INTERVAL_SEC = 1.0
_ADAPTER_REAPER_MAX_INTERVAL_SEC = 60.0


@dataclass
class _AdapterEntry:
    version_id: str
    adapter: object
    leases: int = 0
    retired: bool = False
    verification: dict | None = None
    # Local cache TTL only; accepted credential proof belongs to the database.
    verified_at: float = 0.0
    last_used_at: float = field(default_factory=time.monotonic)
    # The route this adapter was built for; it never changes, a new route is a new adapter.
    egress_id: str = DIRECT.id
    stale: bool = False
    session_expired: bool = False

    def retire(self) -> None:
        self.retired = True
        # Invalidate the private state synchronously, before cleanup can yield.
        self.adapter.__dict__["_private_retired"] = True

    def release(self) -> bool:
        # Entry counters are changed synchronously on the same event loop.
        # A cancelled caller must not wait for an account lock to return its lease.
        self.leases -= 1
        if self.leases < 0:
            raise RuntimeError("adapter lease invariant violated")
        self.last_used_at = time.monotonic()
        return self.retired and self.leases == 0


class AdapterPool:
    def __init__(
        self,
        *,
        settings: Settings,
        store: GuardStore,
        keyring: KeyRing,
        verification_cache_sec: float,
        idle_timeout_sec: float,
        catalogs=None,
        extra_venues: Iterable[VenueAdapter] = (),
        resolve_route: Callable[[str | None, str | None], Egress] = direct_egress,
    ) -> None:
        self._settings = settings
        self.catalogs = catalogs
        self._extra_venues = {}
        self.specs = dict(SPECS)
        for venue in extra_venues:
            name = venue.spec.exchange
            if name in self.specs:
                raise ValueError(f"duplicate exchange adapter {name!r}")
            self._extra_venues[name] = venue
            self.specs[name] = venue.spec
        self._socket_limits = {name: venue.socket_limits for name, venue in self._extra_venues.items()}
        self._store = store
        self._keyring = keyring
        self.route = resolve_route
        self._verification_cache_sec = max(0.0, float(verification_cache_sec))
        self._idle_timeout_sec = float(idle_timeout_sec)
        if self._idle_timeout_sec <= 0:
            raise ValueError("adapter idle timeout must be positive")
        self._adapters: dict[str, _AdapterEntry] = {}
        # Only in-flight credential reads live here, under their account lock.
        self._loading: dict[str, bool] = {}
        self._store.accounts_changed = self.invalidate
        # One link per egress: every adapter on a route shares its session,
        # its socket count and what the venue has told that IP.
        self._links: dict[str, EgressLink] = {}
        self.proxy_refusal_observer: Callable[[Meter], None] | None = None
        # Every account request to a venue waits for its share here: position
        # reads and credential checks alike.
        self.budget = VenueBudget(request_limits={
            name: venue.request_limits for name, venue in self._extra_venues.items()
        })
        self._locks = _KeyedLocks()
        self._closing = False
        self._reaper_wakeup = asyncio.Event()
        self._reaper_task: asyncio.Task | None = None
        self._cleanups: set[asyncio.Task] = set()
        self._cleanup_failed = False

    def _assert_open(self) -> None:
        if self._closing:
            raise RuntimeError("adapter pool is closed")

    def link(self, egress: Egress = DIRECT) -> EgressLink:
        link = self._links.get(egress.id)
        if link is None:
            link = self._links[egress.id] = EgressLink(
                egress, proxy_refusal_observer=self._proxy_refused, socket_limits=self._socket_limits,
            )
        return link

    def build(self, credentials, egress: Egress, *, account_id: str):
        adapter = build_trade_adapter(
            self._settings, credentials, self.link(egress), account_id=account_id,
            budget=self.budget, nonce_guard=getattr(self._store, "nonce_guard", None),
            catalogs=self.catalogs, extra_venues=self._extra_venues,
        )
        if getattr(credentials, "exchange", None) == "lighter":
            adapter.require_market_restriction = self._store.require_withdrawal_isolation
        return adapter

    def _proxy_refused(self, meter: Meter) -> None:
        if not self._closing and self.proxy_refusal_observer is not None:
            self.proxy_refusal_observer(meter)

    def egress_loads(self) -> dict[tuple[str, str], float]:
        loads = self.budget.ip_loads()
        for egress_id, link in self._links.items():
            for exchange, pressure in link.socket_loads().items():
                key = exchange, egress_id
                loads[key] = max(loads.get(key, 0), pressure)
        return loads

    def _ensure_reaper(self) -> None:
        self._assert_open()
        if self._reaper_task is None or self._reaper_task.done():
            # Started by whichever request first needs an adapter, but its
            # closes are Guard's own work, never that request's priority.
            self._reaper_task = asyncio.create_task(
                self._reaper_loop(),
                name="execution-guard-adapter-reaper",
                context=contextvars.Context(),
            )

    async def _close_adapter(self, adapter: object, *, close_rest: bool = True) -> None:
        async def cleanup():
            try:
                try:
                    await close_private_feeds(adapter)
                finally:
                    if close_rest:
                        await adapter.close()
            except Exception:
                self._cleanup_failed = True
                log.exception(
                    "Execution Guard adapter close failed type=%s",
                    type(adapter).__name__,
                )
        await finish_cleanup(cleanup())

    async def _reaper_loop(self) -> None:
        interval = min(
            _ADAPTER_REAPER_MAX_INTERVAL_SEC,
            KEEPALIVE_INTERVAL_SEC,
            max(
                _ADAPTER_REAPER_MIN_INTERVAL_SEC,
                self._idle_timeout_sec / 4.0,
            ),
        )
        next_check = time.monotonic() + interval
        while not self._closing:
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    self._reaper_wakeup.wait(),
                    timeout=max(0.0, next_check - time.monotonic()),
                )
            if self._closing:
                return
            self._reaper_wakeup.clear()
            # Cleanup/probes consume this interval instead of postponing the
            # next check by their duration plus another whole interval.
            next_check = time.monotonic() + interval
            try:
                await self._reap_idle()
                accounts = {}
                for account_id, entry in self._adapters.items():
                    if (entry.leases and not entry.retired and not entry.stale and not entry.session_expired
                            and (meter := getattr(entry.adapter, "_request_meter", None)) is not None):
                        accounts.setdefault(entry.egress_id, {})[account_id] = meter
                await asyncio.gather(*(link.keep_warm(accounts.get(route, {}))
                                       for route, link in tuple(self._links.items())))
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("Execution Guard adapter cleanup failed")

    async def _reap_idle(self, *, now: float | None = None) -> int:
        cutoff = (time.monotonic() if now is None else now) - self._idle_timeout_sec
        candidates = [
            (account_id, entry)
            for account_id, entry in tuple(self._adapters.items())
            if entry.leases == 0 and entry.last_used_at <= cutoff
        ]
        retired: list[object] = []
        try:
            for account_id, candidate in candidates:
                async with self._locks.hold(account_id):
                    current = self._adapters.get(account_id)
                    if (
                        current is not candidate
                        or current.leases != 0
                        or current.last_used_at > cutoff
                    ):
                        continue
                    self._adapters.pop(account_id)
                    current.retire()
                    retired.append(current.adapter)
        finally:
            await finish_cleanup(asyncio.gather(*(self._close_adapter(adapter) for adapter in retired)))
        if retired:
            log.info(
                "Execution Guard retired %s idle adapter(s)",
                len(retired),
            )
        return len(retired)

    def decrypt(
        self,
        *,
        user_id: int,
        account_id: str,
        credential_version_id: str,
        exchange: str,
        envelope: Mapping[str, object],
    ):
        context = credential_context(
            user_id=user_id,
            account_id=account_id,
            credential_version_id=credential_version_id,
            exchange=exchange,
        )
        payload = self._keyring.decrypt_json(envelope, context)
        return credential_spec(exchange, self.specs).normalize(payload)

    def _replace_locked(self, account_id: str, entry: _AdapterEntry | None) -> None:
        """Make `entry` (None: no adapter) the account's current one; the caller
        holds the account lock.

        The replaced adapter keeps its started requests and is cleaned up on
        its own: its feeds may be waiting on a dead route, and that must never
        hold back the leases of the adapter that replaces it.
        """
        previous = self._adapters.pop(account_id, None)
        if previous is not None:
            previous.retire()
            cleanup = asyncio.create_task(self._close_adapter(previous.adapter, close_rest=previous.leases == 0))
            self._cleanups.add(cleanup)
            cleanup.add_done_callback(self._cleanups.discard)
        if entry is not None:
            self._adapters[account_id] = entry
            self._ensure_reaper()
            self._reaper_wakeup.set()

    def invalidate(self, account_ids: Iterable[str]) -> None:
        """Account writes invalidate facts, never healthy streams or locks."""
        for account_id in account_ids:
            account_id = str(account_id)
            if account_id in self._loading:
                self._loading[account_id] = True
            if (entry := self._adapters.get(account_id)) is not None:
                entry.stale = True

    async def _entry_locked(
        self,
        account_id: str,
        *,
        allow_expired: bool = False,
    ) -> _AdapterEntry:
        """The account's current adapter; the caller holds the account lock.

        An adapter exists only for the active key on the user's current route,
        and on a proxy only once the venue has accepted that key through it. A
        key never verified there (or refused there) gets no adapter at all, so
        no order, read or stream leaves from an IP the venue would refuse: the
        caller meets `NotSentError`, the "no route right now" answer.
        """
        self._assert_open()
        cached = self._adapters.get(account_id)
        if cached is not None and not cached.stale:
            if not allow_expired and cached.session_expired:
                raise CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED)
            return cached
        # A cold read is observable too, before there is an adapter to mark
        # stale. Other accounts cannot restart this account's SQL read.
        try:
            while True:
                self._loading[account_id] = False
                try:
                    row = await self._store.active_credentials(account_id)
                except LookupError:
                    if self._loading[account_id]:
                        continue
                    self._replace_locked(account_id, None)
                    raise
                self._assert_open()
                if not self._loading[account_id]:
                    break
        finally:
            self._loading.pop(account_id, None)
        if str(row["state"]) not in ("active", "closing_only", "needs_attention"):
            self._replace_locked(account_id, None)
            raise PermissionError("exchange account is not executable")
        session_expired = row.get("verification_error") == BINANCE_ALPHA_SESSION_EXPIRED
        version_id = str(row["credential_version_id"])
        exchange = str(row["exchange"])
        try:
            egress = self.route(row["egress_id"], row["egress_proxy"])
        except NotSentError:
            self._replace_locked(account_id, None)
            raise
        if not row["egress_verified"]:
            self._replace_locked(account_id, None)
            reason = CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED) if session_expired else None
            raise NotSentError("exchange account key is not verified for its route") from reason
        cached = self._adapters.get(account_id)
        if cached is not None and (cached.version_id, cached.egress_id) == (version_id, egress.id):
            cached.stale = False
            cached.session_expired = session_expired
            cached.adapter.user_id = int(row["user_id"])
            cached.adapter.credential_version_id = version_id
            if not allow_expired and session_expired:
                raise CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED)
            return cached
        if not allow_expired and session_expired:
            raise CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED)
        credentials = self.decrypt(
            user_id=int(row["user_id"]),
            account_id=account_id,
            credential_version_id=version_id,
            exchange=exchange,
            envelope=row["encrypted_payload"],
        )
        entry = _AdapterEntry(
            version_id=version_id,
            adapter=self.build(credentials, egress, account_id=account_id),
            egress_id=egress.id,
            session_expired=session_expired,
        )
        entry.adapter.user_id = int(row["user_id"])
        entry.adapter.credential_version_id = version_id
        if row.get("remote_account_id") and (pin := getattr(entry.adapter, "pin_remote_account", None)) is not None:
            pin(str(row["remote_account_id"]))
        self._replace_locked(account_id, entry)
        return entry

    @asynccontextmanager
    async def lease(self, account_id: str, *, allow_expired: bool = False):
        """Pin a credential generation. Only notification setup and public
        instrument rules may borrow an expired adapter: neither needs a session.
        Optional start() warms the account transport without awaiting network;
        the paired preflight awaits its prepare() before authorizing dispatch.
        """
        self._assert_open()
        async with self._locks.hold(account_id):
            entry = await self._entry_locked(account_id, allow_expired=allow_expired)
            entry.leases += 1
            proof = entry.verification
        try:
            if not allow_expired and (refusal := getattr(entry.adapter, "session_refusal", None)):
                raise CredentialVerificationError(refusal)
            if not allow_expired and (start := getattr(entry.adapter, "start", None)) is not None:
                # Warm a new/restored account outside its lock. Notification
                # leases retain expired adapters without initiating Alpha HTTP.
                start()
            yield entry.adapter
        except CredentialVerificationError as exc:
            if (str(exc) == BINANCE_ALPHA_SESSION_EXPIRED and entry.adapter.exchange == "binalpha"
                    and entry.verification is proof):
                # A request may outlive newer proof, or carry another account's
                # refusal: it only drops the cached proof it was admitted under.
                # The account verification decides and records the expiry.
                entry.verification = None
            raise
        finally:
            if entry.release():
                await self._close_adapter(entry.adapter)

    def current(self, account_id: str):
        """The account's current adapter if one is built; never builds one."""
        entry = self._adapters.get(account_id)
        return entry.adapter if entry is not None else None

    def cached_refusal(self, account_id: str, *, attention_reason: str | None = None) -> str | None:
        """Read a current credential refusal without starting any venue work.

        Invalidated entries cannot refuse a newly installed credential. An
        explicit recheck bypasses this read and verifies the active generation.
        """
        if attention_reason == BINANCE_ALPHA_SESSION_EXPIRED:
            return BINANCE_ALPHA_SESSION_EXPIRED
        entry = self._adapters.get(account_id)
        if entry is None or entry.stale or entry.retired:
            return None
        if refusal := getattr(entry.adapter, "session_refusal", None):
            return refusal
        if entry.session_expired:
            return BINANCE_ALPHA_SESSION_EXPIRED
        return None

    def is_current(self, account_id: str, adapter: object) -> bool:
        """A lease pins lifetime, not access facts across later awaits."""
        entry = self._adapters.get(account_id)
        return (entry is not None and entry.adapter is adapter
                and not entry.stale and not entry.retired and not entry.session_expired)

    async def discard(self, *adapters: object) -> None:
        """Drain every uninstalled adapter before propagating cancellation."""
        await finish_cleanup(asyncio.gather(
            *(self._close_adapter(adapter) for adapter in adapters),
            return_exceptions=True,
        ))

    async def verify(
        self, account_id: str, *, commit: Callable[[dict, bool], Awaitable[dict]],
        fresh: bool = False, rebuild: bool = False,
    ) -> dict:
        """Verify the account's active credentials and commit the answer.

        `fresh` bypasses successful cached proofs. `rebuild` resets the adapter: an explicit
        recheck must rediscover exchange-side state
        such as an account-mode change, which the live adapter may hide behind a
        selected API dialect and instrument metadata. Retired adapters remain
        alive until their existing leases finish, so a rebuild never interrupts
        an in-flight venue request. Callers hold the user's route lock, which is
        what serializes every check of an account.
        """
        self._assert_open()
        if rebuild:
            await self.drop(account_id)
        cached_verification = None
        async with self._locks.hold(account_id):
            entry = await self._entry_locked(account_id, allow_expired=True)
            if getattr(entry.adapter, "session_refusal", None):
                entry.verification = None
            if entry.session_expired and not rebuild:
                raise CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED)
            if (
                not (fresh or rebuild) and entry.verification is not None
                and time.monotonic() - entry.verified_at
                <= self._verification_cache_sec
            ):
                entry.last_used_at = time.monotonic()
                cached_verification = dict(entry.verification)
            else:
                # A new check replaces the old cache only after acceptance.
                # Failure or cancellation must not revive the previous facts.
                entry.verification = None
                entry.leases += 1
        if cached_verification is not None:
            return await commit(cached_verification, False)
        try:
            # Cached refusals do not log another failed venue verification.
            with timed("account_verification"):
                verification = dict(await verify_adapter(entry.adapter))
                accepted = await commit(dict(verification), True)
        finally:
            if entry.release():
                await self._close_adapter(entry.adapter)
        async with self._locks.hold(account_id):
            if self._adapters.get(account_id) is entry and not entry.retired:
                entry.verification = dict(verification)
                entry.verified_at = time.monotonic()
        return accepted

    async def publish(
        self,
        verified: Mapping[str, tuple[str, str, object, Mapping[str, object]]],
        commit: Callable[[], Awaitable[object]],
        *,
        retire: Iterable[str] = (),
    ):
        """Make verified adapters current in the same step as the database
        change that selects their key or route; returns what `commit` returns.

        `verified` maps account → (key version, egress, adapter, verification);
        `retire` names accounts the same change leaves without an adapter.
        Every lease reads its key and route under the account lock, so holding
        the locks of all these accounts across `commit` means no lease can see
        the change before the pool reflects it: nothing unverified is built in
        between, and nothing displaces these adapters. They belong to the pool
        from this call on; if `commit` declines or fails they are closed.
        """
        retire = tuple(retire)
        installed = False
        try:
            async with AsyncExitStack() as locks:
                for account_id in sorted({*verified, *retire}):
                    await locks.enter_async_context(self._locks.hold(account_id))
                self._assert_open()
                # Old leases may be waiting for admission while this commit
                # changes their key or route. Fence them before yielding.
                self.invalidate((*verified, *retire))
                committed = await commit()
                if not committed:
                    return committed
                self._assert_open()
                for account_id, (version_id, egress_id, adapter, verification) in verified.items():
                    self._replace_locked(account_id, _AdapterEntry(
                        version_id,
                        adapter,
                        verification=dict(verification),
                        verified_at=time.monotonic(),
                        egress_id=egress_id,
                    ))
                for account_id in retire:
                    self._replace_locked(account_id, None)
                installed = True
            return committed
        finally:
            if not installed:
                await self.discard(*(adapter for _, _, adapter, _ in verified.values()))

    async def drop(self, account_id: str) -> None:
        """Retire the account's adapter; it closes on its own, never under the lock."""
        async with self._locks.hold(account_id):
            self._replace_locked(account_id, None)

    async def close(self) -> None:
        self._closing = True
        self.proxy_refusal_observer = None
        if self._store.accounts_changed == self.invalidate:
            self._store.accounts_changed = None
        self._reaper_wakeup.set()
        reaper = self._reaper_task
        if reaper is asyncio.current_task():
            reaper = None

        async def cleanup():
            try:
                if reaper is not None:
                    await reaper
            finally:
                self._reaper_task = None
                try:
                    await asyncio.gather(*(self.drop(account_id) for account_id in list(self._adapters)))
                    await asyncio.gather(*self._cleanups)
                finally:
                    await asyncio.gather(*(link.close() for link in self._links.values()))
                if self._cleanup_failed:
                    raise RuntimeError("Execution Guard adapter cleanup failed")

        # Cancellation belongs to the whole teardown, so finishing one phase
        # cannot skip the shared HTTP links owned by the next phase.
        await finish_cleanup(cleanup())

