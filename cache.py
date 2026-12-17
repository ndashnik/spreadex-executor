"""Owner-scoped TTL values with one cancellation-safe load per resource."""
import asyncio
import contextvars
import time
from collections.abc import Awaitable, Callable, Hashable
from typing import Generic, TypeVar

K = TypeVar('K', bound=Hashable)
V = TypeVar('V')


class AsyncTTLCache(Generic[K, V]):
    """A zero TTL shares in-flight loads without retaining their results."""

    def __init__(self, load: Callable[[K], Awaitable[V]], *, ttl_sec: float,
                 load_context: Callable[[], contextvars.Context] = contextvars.Context):
        self._load = load
        self._ttl_sec = ttl_sec
        self._load_context = load_context
        self._values: dict[K, tuple[float, V]] = {}
        self._tasks: dict[K, asyncio.Task[V]] = {}
        self._closed = False

    def fresh(self, key: K, *, max_age: float | None = None) -> bool:
        cached = self._values.get(key)
        age = self._ttl_sec if max_age is None else min(max_age, self._ttl_sec)
        return cached is not None and time.monotonic() - cached[0] < age

    def put(self, key: K, value: V) -> None:
        """Publish a complete value, including data from an existing poll."""
        if self._closed:
            raise RuntimeError('cache is closed')
        if self._ttl_sec > 0:
            self._values[key] = (time.monotonic(), value)

    def prune_expired(self) -> None:
        now = time.monotonic()
        for key, (loaded_at, _) in tuple(self._values.items()):
            if now - loaded_at >= self._ttl_sec:
                del self._values[key]

    async def get(self, key: K, *, max_age: float | None = None) -> V:
        if self._closed:
            raise RuntimeError('cache is closed')
        if self.fresh(key, max_age=max_age):
            return self._values[key][1]
        task = self._tasks.get(key)
        if task is None:
            async def load():
                value = await self._load(key)
                self.put(key, value)
                return value

            # The owner retains this load after any waiter exits. Keep each
            # caller's deadline out of the shared task.
            task = self._tasks[key] = asyncio.create_task(load(), context=self._load_context())

            def finished(done):
                if self._tasks.get(key) is done:
                    del self._tasks[key]
                if not done.cancelled():
                    done.exception()

            task.add_done_callback(finished)
        return await asyncio.shield(task)

    async def close(self) -> None:
        self._closed = True
        tasks = tuple(self._tasks.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._values.clear()
