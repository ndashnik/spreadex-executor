"""Process-owned HTTP transport and paced public metadata/depth reads.

One client session gives every public reader the same DNS
cache, TLS connections and per-host connection ceiling. REST snapshots also
pass through one smooth weighted scheduler: connection concurrency bounds
stalled requests, while pacing bounds completed requests and therefore venue
rate-limit weight. One timer wakes one selected waiter per grant, so a large
recovery queue does not become a broadcast storm. They are deliberately
separate controls.
"""

from __future__ import annotations

import asyncio
import itertools
import math
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import aiohttp

from executor.market_budget import SNAPSHOT_BUDGETS, SnapshotBudget

_TIMEOUT_SEC = 15.0
_CONNECTIONS_PER_HOST = 4
_MIN_RATE_LIMIT_PAUSE_SEC = 1.0
_UNKNOWN_RATE_LIMIT_PAUSE_SEC = 60.0


@dataclass
class _Waiter:
    order: int
    cost: float
    deal_pinned: Callable[[], bool]
    future: asyncio.Future[None]


@dataclass
class _BudgetState:
    rate: float
    waiters: list[_Waiter]
    next_at: float = 0.0
    timer: asyncio.TimerHandle | None = None


def _retry_after_delay(
    raw: str | None,
    *,
    now: datetime | None = None,
) -> float:
    """Parse both legal Retry-After forms and fail closed on bad input."""
    if raw is not None:
        try:
            delay = float(raw)
        except (TypeError, ValueError):
            try:
                target = parsedate_to_datetime(raw)
            except (TypeError, ValueError, OverflowError):
                target = None
            if target is not None:
                if target.tzinfo is None:
                    target = target.replace(tzinfo=UTC)
                reference = now or datetime.now(UTC)
                if reference.tzinfo is None:
                    reference = reference.replace(tzinfo=UTC)
                delay = max(0.0, (target - reference).total_seconds())
                if math.isfinite(delay):
                    return max(_MIN_RATE_LIMIT_PAUSE_SEC, delay)
        else:
            if math.isfinite(delay) and delay >= 0:
                return max(_MIN_RATE_LIMIT_PAUSE_SEC, delay)
    return _UNKNOWN_RATE_LIMIT_PAUSE_SEC


class PublicHttpClient:
    """A lazy HTTP client and scheduler for public snapshots."""

    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None
        self._states: dict[str, _BudgetState] = {}
        self._orders = itertools.count()
        self._closed = False

    @property
    def session(self) -> aiohttp.ClientSession:
        if self._closed:
            raise RuntimeError("market HTTP client is closed")
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=_TIMEOUT_SEC),
                connector=aiohttp.TCPConnector(
                    limit_per_host=_CONNECTIONS_PER_HOST,
                ),
            )
        return self._session

    async def aclose(self) -> None:
        self._closed = True
        error = RuntimeError("market HTTP client is closed")
        for state in self._states.values():
            if state.timer is not None:
                state.timer.cancel()
                state.timer = None
            for waiter in state.waiters:
                if not waiter.future.done():
                    waiter.future.set_exception(error)
            state.waiters.clear()
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    @staticmethod
    def _priority(waiter: _Waiter) -> tuple[bool, int]:
        try:
            pinned = bool(waiter.deal_pinned())
        except Exception:
            pinned = False
        return not pinned, waiter.order

    def _state_for(self, budget: SnapshotBudget) -> _BudgetState:
        state = self._states.get(budget.rate_group)
        if state is None:
            state = _BudgetState(
                rate=budget.allocated_weight_per_second,
                waiters=[],
            )
            self._states[budget.rate_group] = state
        elif state.rate != budget.allocated_weight_per_second:
            raise RuntimeError(
                f"conflicting snapshot rates for {budget.rate_group}"
            )
        return state

    def _schedule(self, state: _BudgetState) -> None:
        if self._closed or state.timer is not None or not state.waiters:
            return
        delay = max(0.0, state.next_at - time.monotonic())
        state.timer = asyncio.get_running_loop().call_later(
            delay, self._grant_one, state,
        )

    def _grant_one(self, state: _BudgetState) -> None:
        """Select priority at the grant boundary and wake exactly one waiter."""
        state.timer = None
        if self._closed:
            return
        while state.waiters:
            head = min(state.waiters, key=self._priority)
            state.waiters.remove(head)
            if head.future.done():
                continue
            now = time.monotonic()
            state.next_at = max(now, state.next_at) + head.cost / state.rate
            self._schedule(state)
            head.future.set_result(None)
            return

    async def _wait_for_budget(
        self,
        budget: SnapshotBudget,
        cost: float,
        deal_pinned: Callable[[], bool],
    ) -> None:
        """Smooth weighted admission, with current deal ownership evaluated
        at grant time rather than frozen when the request entered the queue."""
        if self._closed:
            raise RuntimeError("market HTTP client is closed")
        state = self._state_for(budget)
        future = asyncio.get_running_loop().create_future()
        waiter = _Waiter(next(self._orders), cost, deal_pinned, future)
        state.waiters.append(waiter)
        self._schedule(state)
        try:
            await future
        finally:
            if waiter in state.waiters:
                state.waiters.remove(waiter)
            if not state.waiters and state.timer is not None:
                state.timer.cancel()
                state.timer = None

    async def _defer(self, budget: SnapshotBudget, seconds: float) -> None:
        if seconds <= 0:
            return
        state = self._state_for(budget)
        state.next_at = max(state.next_at, time.monotonic() + seconds)
        if state.timer is not None:
            state.timer.cancel()
            state.timer = None
        self._schedule(state)

    async def get_json(
        self, *, exchange: str, market: str, weight: float, url: str,
        params: dict | None = None,
        headers: dict | None = None,
        missing_code: int | None = None,
        deal_pinned: Callable[[], bool] = lambda: False,
        loads: Callable[[bytes], object] | None = None,
        budget: SnapshotBudget | None = None,
        on_request_started: Callable[[], None] | None = None,
    ):
        """Custom decoders receive the response bytes without a text round trip.

        With missing_code, reserve None for HTTP 400 with that exact integer code.
        """
        return await self._request_json(
            'GET', exchange=exchange, market=market, weight=weight, url=url,
            params=params, headers=headers, missing_code=missing_code,
            deal_pinned=deal_pinned, loads=loads, budget=budget,
            on_request_started=on_request_started,
        )

    async def post_json(self, *, exchange: str, market: str, weight: float,
                        url: str, body: dict, budget: SnapshotBudget,
                        on_request_started: Callable[[], None] | None = None):
        return await self._request_json(
            'POST', exchange=exchange, market=market, weight=weight, url=url,
            body=body, budget=budget, on_request_started=on_request_started,
        )

    async def _request_json(
        self, method: str, *, exchange: str, market: str, weight: float, url: str,
        params: dict | None = None, headers: dict | None = None, body: dict | None = None,
        missing_code: int | None = None,
        deal_pinned: Callable[[], bool] = lambda: False,
        loads: Callable[[bytes], object] | None = None,
        budget: SnapshotBudget | None = None,
        on_request_started: Callable[[], None] | None = None,
    ):
        """Public metadata and depth share connections, weight and cooldowns."""
        budget = budget if budget is not None else SNAPSHOT_BUDGETS.get((exchange, market))
        if budget is None:
            raise RuntimeError(f"missing REST budget for {exchange}/{market}")
        await self._wait_for_budget(budget, weight, deal_pinned)
        if on_request_started is not None:
            on_request_started()
        request = (self.session.get(url, params=params, headers=headers) if method == 'GET'
                   else self.session.post(url, json=body, headers=headers))
        async with request as response:
            if response.status in (418, 429):
                await self._defer(
                    budget,
                    _retry_after_delay(response.headers.get("Retry-After")),
                )
            if response.status == 400 and missing_code is not None:
                # Only a confirmed miss may replace cached instrument rules.
                try:
                    error = await response.json()
                except (aiohttp.ContentTypeError, ValueError):
                    error = None
                code = error.get("code") if isinstance(error, dict) else None
                if type(code) is int and code == missing_code:
                    return None
            response.raise_for_status()
            payload = loads(await response.read()) if loads is not None else await response.json()
            if missing_code is not None and payload is None:
                raise ValueError("unexpected null public response")
            return payload
