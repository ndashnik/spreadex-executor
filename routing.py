"""The direct route and the account checks shared by both placements."""
from __future__ import annotations

import asyncio
import contextvars
import logging
from collections.abc import Awaitable, Callable, Mapping

from executor.adapters.egress import DIRECT, Egress, direct_egress
from executor.adapters.rest import NotSentError
from executor.observability import timed
from executor.store import _KeyedLocks
from executor.verification import (
    BINANCE_ALPHA_SESSION_EXPIRED,
    CredentialVerificationError,
    verify_adapter,
)

log = logging.getLogger("executor.routing")


class EgressUnavailable(NotSentError):
    """The user's required route is unavailable."""


class DirectRouter:
    route = staticmethod(direct_egress)

    def __init__(self, guard) -> None:
        self._store = guard.store
        self._adapters = guard.adapters
        self._locks = _KeyedLocks()
        self._tasks: set[asyncio.Task] = set()

    def hold(self, user_id: int):
        """Serialize credential work for one owner."""
        return self._locks.hold(("route", int(user_id)))

    def usable(self, adapter) -> bool:
        return getattr(adapter, "egress_id", DIRECT.id) == DIRECT.id

    async def assign(self, user_id: int) -> dict:
        route = await self._store.user_route(user_id)
        if route is None or route["current"] is None or len(route["egresses"]) != 1:
            raise EgressUnavailable("executor owner has no direct route")
        current = route["current"]
        self.route(current["id"], current["proxy"])
        return route

    async def verify_current(
        self, row: Mapping[str, object], *, commit: Callable[[dict, bool], Awaitable[dict]],
        force: bool = False,
    ) -> dict:
        """Restore a fenced account on its current IP; caller holds the user's route lock.

        The temporary adapter stays outside the pool until the same commit
        accepts its credential proof and this key's use of the current IP.
        """
        if not force and row.get("verification_error") == BINANCE_ALPHA_SESSION_EXPIRED:
            raise CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED)
        egress = self._adapters.route(row["egress_id"], row["egress_proxy"])
        with timed("account_verification"):
            adapter, verification = await self._verified(row, egress)
            return await self._adapters.publish(
                {str(row["account_id"]): (str(row["credential_version_id"]), egress.id, adapter, verification)},
                lambda: commit(dict(verification), True),
            )

    async def status(self, user_id: int) -> dict:
        route = await self.assign(user_id)
        return {"ips": [route["current"]["exitIp"]]}

    async def _verified(self, row: Mapping[str, object], egress: Egress):
        """Build an adapter and prove the active key on its route."""
        credentials = self._adapters.decrypt(
            user_id=int(row["user_id"]),
            account_id=str(row["account_id"]),
            credential_version_id=str(row["credential_version_id"]),
            exchange=str(row["exchange"]),
            envelope=row["encrypted_payload"],
        )
        adapter = self._adapters.build(credentials, egress, account_id=str(row["account_id"]))
        try:
            verification = dict(await verify_adapter(adapter))
            remote = verification.get("remoteAccountId")
            if row["remote_account_id"] is not None and (
                remote is None or str(remote) != str(row["remote_account_id"])
            ):
                raise CredentialVerificationError("remote_account_changed")
            return adapter, verification
        except BaseException:
            await self._adapters.discard(adapter)
            raise

    def background(self, work: Awaitable[object], *, name: str) -> None:
        """Guard's own account work, outside any request: it spends the
        background budget, never the caller's; `close` cancels it and waits
        for it before the adapters close."""
        async def run():
            try:
                await work
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("background %s failed", name)
        task = asyncio.create_task(run(), name=f"execution-guard-{name}", context=contextvars.Context())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def close(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
