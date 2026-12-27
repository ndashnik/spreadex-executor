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
        self._reload: set[K] = set()
        self._closed = False

    def fresh(self, key: K, *, max_age: float | None = None) -> bool:
        cached = self._values.get(key)
        age = self._ttl_sec if max_age is None else min(max_age, self._ttl_sec)
        return cached is not None and time.monotonic() - cached[0] < age

    def last(self, key: K) -> tuple[float, V] | None:
        """The age and value of the latest load, even after it expired."""
        cached = self._values.get(key)
        return None if cached is None else (time.monotonic() - cached[0], cached[1])

    def require_fresh(self, key: K) -> V:
        """Read synchronously without starting a load or accepting stale data."""
        if self._closed or not self.fresh(key):
            raise RuntimeError("cached value expired or unavailable")
        return self._values[key][1]

    def put(self, key: K, value: V, *, existing_only: bool = False) -> None:
        """A stored value wins over a successful load that started before this write."""
        if self._closed:
            raise RuntimeError('cache is closed')
        if existing_only and key not in self._values and key not in self._tasks:
            return
        if self._ttl_sec > 0:
            self._values[key] = (time.monotonic(), value)

    def invalidate(self, key: K) -> None:
        """Discard both the cached value and any response requested before this point."""
        self._values.pop(key, None)
        if key in self._tasks:
            self._reload.add(key)

    def invalidate_where(self, matches: Callable[[K], bool]) -> None:
        for key in {*self._values, *self._tasks}:
            if matches(key):
                self.invalidate(key)

    def prune_expired(self, *, keep_sec: float = 0) -> None:
        """Drop expired values, except one ``last`` may still show for ``keep_sec``."""
        now = time.monotonic()
        for key, (loaded_at, _) in tuple(self._values.items()):
            if now - loaded_at >= max(self._ttl_sec, keep_sec):
                del self._values[key]

    async def get(self, key: K, *, max_age: float | None = None) -> V:
        if self._closed:
            raise RuntimeError('cache is closed')
        if self.fresh(key, max_age=max_age):
            return self._values[key][1]
        task = self._tasks.get(key)
        if task is None or task.done():
            before = self._values.get(key)

            async def load():
                # An explicit write can arrive before this task starts or during I/O.
                while True:
                    current = self._values.get(key)
                    if current is not None and current is not before:
                        return current[1]
                    self._reload.discard(key)
                    value = await self._load(key)
                    if key not in self._reload:
                        current = self._values.get(key)
                        if current is not None and current is not before:
                            return current[1]
                        self.put(key, value)
                        return value

            # The owner retains this load after any waiter exits. Keep each
            # caller's deadline out of the shared task.
            task = self._tasks[key] = asyncio.create_task(load(), context=self._load_context())

            def finished(done):
                if self._tasks.get(key) is done:
                    self._reload.discard(key)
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
