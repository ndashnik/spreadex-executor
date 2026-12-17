"""Accepted work: dispatch deadlines and cancellation-safe resource cleanup."""
import asyncio
import contextvars
import time
from contextlib import contextmanager

_permission = contextvars.ContextVar("executor_command_permission", default=None)


@contextmanager
def command_permission(check, *, deadline: float | None = None):
    token = _permission.set((check, deadline))
    try:
        yield
    finally:
        _permission.reset(token)


def command_is_current():
    permission = _permission.get()
    if permission is None:
        return True
    check, deadline = permission
    return check() and (deadline is None or time.monotonic() < deadline)


def command_deadline() -> float | None:
    permission = _permission.get()
    return permission[1] if permission is not None else None


async def finish_cleanup(work):
    """Release owned resources before propagating even repeated cancellation."""
    task = asyncio.ensure_future(work)
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            break
    try:
        return task.result()
    finally:
        if cancelled:
            raise asyncio.CancelledError

