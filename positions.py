"""Shared, rate-bounded reads of account positions.

Deals and ADL alerts share account-owned private feeds; a feed's position is
confirmed by its own rule (see `executor.adapters.private`). Venues without a
feed are read through REST with a short shared cache. Every REST read, a
feed's confirmation included, passes the same per-venue rate admission and
cannot roll back the last known native exchange time of that account position.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace

from executor.adapters.private import FRAME_CLOCK, private_feed, retired, watched_legs
from executor.adapters.rest import TransportError
from executor.budget import VenueBudget
from executor.execution import PositionSnapshot, RejectClass
from executor.models import LegKey
from executor.position_diagnostics import (
    StalePositionRead,
    position_confirmed,
    report_position_refusal,
)

POSITION_CACHE_SEC = 1.0
# A reader waits this long for a feed position being confirmed, then reports
# it unavailable. Recovery stays with the feed; callers read again later.
FEED_SETTLE_SEC = 3.0

Lease = Callable[[str], object]


@dataclass(slots=True)
class _PositionRead:
    task: asyncio.Task[PositionSnapshot] = field(init=False)
    started: float | None = None
    callers: int = 0


class PositionReader:
    def __init__(
        self,
        lease: Lease,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._lease = lease
        self._clock = clock
        self._positions: dict[tuple[str, str], tuple[float, PositionSnapshot, int | None, int]] = {}
        self._inflight: dict[tuple, _PositionRead] = {}

    def feed(self, adapter, account_id: str, leg: LegKey):
        """The account feed of this leg, created with this reader's REST read."""
        async def read(value: LegKey) -> PositionSnapshot:
            return await self._shared_rest(adapter, account_id, value)
        return private_feed(adapter, leg, read)

    def native_position(self, adapter, account_id: str, leg: LegKey) -> PositionSnapshot | None:
        """Most recently accepted REST observation on this adapter, independent of stream readiness."""
        cached = self._positions.get((account_id, leg.position_key))
        return cached[1] if cached is not None and cached[3] == id(adapter) else None

    async def hand_over(self, old, new, account_id: str, *, timeout: float) -> None:
        """Confirm on `new` every position `old` holds, before `new` replaces it.

        A confirmed position outlives its last watcher for a heartbeat, so the
        readers that resubscribe once `old` retires find it usable at once: an
        order in the middle of a portion never waits for a new stream.
        Every started confirmation finishes before a failed hand-over returns
        and its caller can close the new adapter.
        """
        outcomes = await asyncio.gather(*(
            self.feed(new, account_id, leg).settled(leg, timeout=timeout) for leg in watched_legs(old)
        ), return_exceptions=True)
        for outcome in outcomes:
            if isinstance(outcome, BaseException):
                raise outcome

    async def rest(self, adapter, account_id: str, leg: LegKey, *,
                   publication_qty: float | None = None, zero_probe: bool = False) -> PositionSnapshot:
        """One admitted venue GET, never served from any cache."""
        reader = getattr(adapter, "position_snapshot", None)
        if reader is None:
            raise RuntimeError(f"{leg.exchange} adapter cannot read positions")
        feed = self.feed(adapter, account_id, leg)
        token = feed.read_token(leg) if feed is not None else None
        if feed is not None:
            feed.count_read(leg)
        # A read is as fresh as the moment it began: a slow answer must not look
        # newer than one that started after it. Publication proof compares the
        # start with the journal on the process monotonic clock.
        key = (account_id, leg.position_key)
        started, read_at = self._clock(), time.monotonic()
        try:
            value = await reader(leg)
        except TransportError as exc:
            if exc.reject_class in {RejectClass.POSITION_MODE, RejectClass.PERMISSION}:
                previous = self._positions.get(key)
                if previous is not None and previous[0] > started:
                    raise StalePositionRead(None, check="accepted_snapshot") from exc
                if retired(adapter) or (feed is not None and not feed.accept_refusal(leg, exc, token)):
                    raise StalePositionRead(None, check="private_stream") from exc
                if feed is None and exc.reject_class is RejectClass.POSITION_MODE:
                    report_position_refusal(adapter, leg, exc, source="rest", feed=None)
            raise
        if not isinstance(value, PositionSnapshot):
            raise RuntimeError("trade adapter returned an invalid position snapshot")
        rest_ms = value.source_time_ms
        value = replace(value, read_at=read_at)
        if feed is not None and feed.protocol.position_clock(leg) == FRAME_CLOCK:
            # REST time runs on another clock than the fills: it orders this
            # reader's GETs only, never the feed or Guard's journal.
            value = replace(value, source_time_ms=None)
        elif value.margin_mode is not None:
            # A margin bucket's time orders only that bucket's reads, in the
            # feed record that watches it, never the account position's GETs.
            rest_ms = None
        previous = self._positions.get(key)
        as_of = previous[2] if previous is not None else None
        newer_read_completed = previous is not None and previous[0] > started
        adapter_id = id(adapter)
        stale_reason = None
        if rest_ms is not None and as_of is not None and rest_ms < as_of:
            stale_reason = "accepted_snapshot"
        elif (newer_read_completed and previous[3] == adapter_id
              and (rest_ms is None or as_of is None or rest_ms == as_of)
              and (value.signed_qty, value.available_qty, value.margin_mode)
              != (previous[1].signed_qty, previous[1].available_qty, previous[1].margin_mode)):
            # A later-started GET on this adapter already confirmed a different position.
            stale_reason = "accepted_snapshot"
        elif feed is not None:
            admitted = feed.accept_read(
                leg, value, token, newer_read_completed=newer_read_completed,
                publication_qty=publication_qty, zero_probe=zero_probe,
            )
            if admitted is None:
                return value  # a sample for Guard's zero confirmation, independent of the cache
            if not admitted:
                stale_reason = "private_stream"
        if stale_reason is not None:
            error = StalePositionRead(value, check=stale_reason)
            report_position_refusal(adapter, leg, error, source="rest", feed=feed)
            raise error
        # This reader's history and its callers keep the account position.
        value = value.without_bucket_time()
        stamp = (feed.generation, feed.revision(leg)) if feed is not None and feed.usable(leg) else None
        if value.feed != stamp:
            value = replace(value, feed=stamp)
        as_of = rest_ms if rest_ms is not None else as_of
        if not newer_read_completed:
            self._positions[key] = (started, value, as_of, adapter_id)
        elif as_of != previous[2]:
            self._positions[key] = (previous[0], previous[1], as_of, previous[3])  # only the venue clock moves on
        position_confirmed(adapter, leg, value, source="rest")
        return value

    async def feed_time(self, account_id: str, leg: LegKey, snapshot: PositionSnapshot) -> int | None:
        """The feed's own time for the quantity ``snapshot``, a GET of this
        reader, showed, while the feed still holds what that GET confirmed.

        Where REST time runs on another clock the GET carries none: the frames
        that showed the same quantity date it.
        """
        if snapshot.feed is None:
            return None
        async with self._lease(account_id) as adapter:
            feed = self.feed(adapter, account_id, leg)
            value = feed.confirmed_position(leg) if feed is not None else None
            if (value is None or value.signed_qty != snapshot.signed_qty
                    or (feed.generation, feed.revision(leg)) != snapshot.feed):
                return None
            return value.source_time_ms

    async def _shared_rest(self, adapter, account_id: str, leg: LegKey,
                           *, read_since: float | None = None, publication_qty: float | None = None,
                           zero_probe: bool = False) -> PositionSnapshot:
        """Share a sufficiently recent GET on the same route and observation."""
        feed = self.feed(adapter, account_id, leg)
        token = feed.read_token(leg) if feed is not None else None
        stream = None
        if token is not None:
            generation, watch, frames, revision, _ = token
            stream = (id(feed), generation, id(watch), frames, revision)
        key = (account_id, leg.position_key, id(adapter), stream, VenueBudget.current_work(), publication_qty, zero_probe)
        pending = self._inflight.get(key)
        if (pending is None or pending.task.done()
                or (read_since is not None and pending.started is not None and pending.started < read_since)):
            pending = _PositionRead()

            async def load():
                pending.started = time.monotonic()
                # A new frame can arrive after the task was queued. The
                # expected quantity only supersedes the original observation.
                expected = publication_qty
                if expected is not None and (feed is None or not feed.read_is_current(leg, token)):
                    expected = None
                return await self.rest(adapter, account_id, leg, publication_qty=expected, zero_probe=zero_probe)

            pending.task = asyncio.create_task(load())
            self._inflight[key] = pending
        pending.callers += 1
        try:
            return await asyncio.shield(pending.task)
        finally:
            pending.callers -= 1
            if pending.callers == 0:
                if self._inflight.get(key) is pending:
                    self._inflight.pop(key)
                pending.task.cancel()
                await asyncio.gather(pending.task, return_exceptions=True)

    async def position(self, account_id: str, leg: LegKey, *, fresh: bool,
                       after: PositionSnapshot | None = None, timeout: float = FEED_SETTLE_SEC,
                       read_since: float | None = None, publication_qty: float | None = None,
                       zero_probe: bool = False) -> PositionSnapshot | None:
        """The account position.

        A normal read uses the feed's confirmed position. ``after`` waits for
        a newer position in the same generation, using only the part of
        ``timeout`` left after acquiring the adapter. Once the time is spent,
        it only checks the latest confirmed position. ``fresh``
        skips the cache and requires a GET that started during this call, or
        after ``read_since`` when confirming a journaled fill.
        """
        deadline = self._clock() + timeout if after is not None else None
        async with self._lease(account_id) as adapter:
            if not fresh and deadline is not None:
                timeout = max(0.0, deadline - self._clock())
            feed = self.feed(adapter, account_id, leg)
            if not fresh:
                if after is not None and (
                    feed is None or (after.read_at is not None and not feed.protocol.wait_for_frame_after_rest)
                ):
                    return None
                if feed is not None:
                    return await feed.settled(leg, timeout=timeout, after=after.feed if after is not None else None)
            key = (account_id, leg.position_key)
            cached = self._positions.get(key)
            if not fresh and cached is not None and self._clock() - cached[0] < POSITION_CACHE_SEC:
                return cached[1]
            if publication_qty is not None and feed is not None and read_since is not None:
                if (value := feed.rest_publication(leg, publication_qty, read_since)) is not None:
                    return value
            if fresh and read_since is None:
                read_since = time.monotonic()
            return await self._shared_rest(adapter, account_id, leg, read_since=read_since,
                                           publication_qty=publication_qty, zero_probe=zero_probe)

    async def qty_step(self, account_id: str, leg: LegKey) -> float:
        async with self._lease(account_id) as adapter:
            return float((await adapter.instrument(leg)).qty_step)

    async def published_fills(self, account_id: str, leg: LegKey, orders, *,
                              accept: Callable[[PositionSnapshot], bool],
                              deadline: float) -> tuple[PositionSnapshot | None, str | None]:
        async with self._lease(account_id) as adapter:
            feed = self.feed(adapter, account_id, leg)
            if feed is None:
                return None, "feed_unavailable"
            return await feed.published_fills(leg, orders, accept=accept,
                                              timeout=max(0.0, deadline - time.monotonic()))
