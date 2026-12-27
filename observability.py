"""Request timings at service boundaries, without logging credentials or bodies."""
from __future__ import annotations

import asyncio
import contextvars
import ctypes
import faulthandler
import gc
import json
import logging
import math
import os
import re
import sys
import threading
import time
from collections import Counter
from collections.abc import Mapping
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from functools import lru_cache
from uuid import uuid4

from executor import telemetry
from executor.common.availability import AvailabilityLog
from executor.common.environment import get_env_str

log = logging.getLogger("trading.timing")
_guard_status_availability = AvailabilityLog("trading_guard_status")


def enable_fatal_tracebacks() -> None:
    """Write fatal Python stacks to stderr without enabling memory dumps.

    CPython's signal-safe handler writes directly to stderr. Do not use a
    Python signal callback or the logging stack while the process is crashing.
    Linux pipe collectors can ignore RLIMIT_CORE. Disable dumping for this
    process before enabling reports; host-wide crash settings stay unchanged.
    """
    if sys.platform == "linux":
        prctl = ctypes.CDLL(None, use_errno=True).prctl
        prctl.argtypes = [ctypes.c_int, *([ctypes.c_ulong] * 4)]
        prctl.restype = ctypes.c_int
        PR_SET_DUMPABLE = 4  # Linux UAPI: prevent core collectors reading secrets.
        if prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) != 0:
            error = ctypes.get_errno()
            raise OSError(error, "cannot disable executor memory dumps")
    faulthandler.enable(file=2, all_threads=True)
    log.info("fatal tracebacks enabled pid=%s python=%s compiled=%s",
             os.getpid(), sys.version.split()[0], "__compiled__" in globals())


@dataclass
class _LogContext:
    fields: dict
    detailed: bool
    active: bool = True
    deferred: list | None = None
    deferred_owner: _LogContext | None = None
    journal_timings: dict | None = None


_context: ContextVar[_LogContext | None] = ContextVar("trading_log_context", default=None)
_ID = re.compile(r"[a-zA-Z0-9_-]{1,64}\Z")
_COMMAND_FIELDS = {
    "userId": "user_id", "operationId": "operation_id", "dealId": "deal_id",
    "grantId": "grant_id", "clientOrderId": "client_order_id", "phase": "phase",
}
_DETAILED_GUARD_METHODS = frozenset({
    "create_grant", "claim_grant", "place_portion", "refresh_positions", "watch_positions", "execution_fees",
})


def detailed_guard_method(method: str, payload: Mapping[str, object] | None) -> bool:
    return method in _DETAILED_GUARD_METHODS or (
        method == "confirm_journaled" and payload is not None and "roles" in payload
    )


@lru_cache(maxsize=1)
def slow_request_ms() -> float:
    # Read after the entrypoint selected its environment, never during imports.
    value = float(get_env_str("TRADING_LOG_SLOW_REQUEST_MS", "1000"))
    if not math.isfinite(value) or value <= 0:
        raise ValueError("TRADING_LOG_SLOW_REQUEST_MS must be positive and finite")
    return value


def command_fields(payload: Mapping[str, object]) -> dict:
    """Only identifiers cross into logs; never envelopes, signatures or requests."""
    scope = payload.get("scope")
    request = payload.get("request")
    sources = (scope, payload, request)
    fields = {}
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        for name, label in _COMMAND_FIELDS.items():
            value = source.get(name)
            if isinstance(value, (str, int)) and not isinstance(value, bool) and _ID.fullmatch(str(value)):
                fields[label] = value
    return fields


def request_id(value: object = None) -> str:
    if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value):
        return value
    context = _current_context()
    return (context.fields.get("request_id") if context else None) or uuid4().hex


def _current_context() -> _LogContext | None:
    context = _context.get()
    return context if context is not None and context.active else None


def diagnostic_context() -> dict:
    """Copy safe correlation ids before a diagnostic leaves its request/thread."""
    context = _current_context()
    if context is None:
        return {}
    names = {"request_id", "rpc_id", "user_id", "deal_id", "grant_id", "client_order_id", "operation_id", "phase"}
    return {name: value for name, value in context.fields.items() if name in names
            and type(value) in (str, int) and _ID.fullmatch(str(value))}


def annotate_request(**fields: object) -> None:
    """Attach identifiers learned inside a request, such as the authenticated
    user, to its access record and to every span it starts afterwards."""
    context = _current_context()
    if context is not None:
        context.fields.update({name: value for name, value in fields.items()
                               if isinstance(value, (str, int)) and not isinstance(value, bool)
                               and _ID.fullmatch(str(value))})


def journal_timings() -> dict | None:
    context = _current_context()
    return context.journal_timings if context is not None else None


@contextmanager
def timing_context(*, detailed: bool = False, defer: bool = False, journal: dict | None = None, **fields):
    parent = _current_context()
    owner = (parent.deferred_owner or parent) if parent else None
    pending = parent.deferred if owner is not None and owner.active else None
    owns_pending = defer and pending is None
    if owns_pending:
        pending = []
    context = _LogContext({**(parent.fields if parent else {}), **fields},
                          detailed or bool(parent and parent.detailed), deferred=pending,
                          deferred_owner=owner if pending is not None and not owns_pending else None,
                          journal_timings=journal if journal is not None else parent.journal_timings if parent else None)
    token = _context.set(context)
    try:
        yield
    finally:
        # Tasks inherit ContextVars. A feed started during this request must not
        # retain its identifiers or verbose logging after the request has ended.
        context.active = False
        _context.reset(token)
        if owns_pending:
            try:
                for level, payload in pending:
                    _write_timing(level, payload)
            finally:
                pending.clear()


@contextmanager
def diagnostic_output():
    """A failed diagnostic must not change the financial operation's outcome.

    Keep business checks and accounting outside this boundary. A failure is
    not logged: retrying through the same broken logger could fail recursively.
    """
    with suppress(Exception):
        yield


class DiagnosticLogger(logging.LoggerAdapter):
    """Keep logger/handler failures outside the calling operation."""

    def log(self, level, msg, *args, **kwargs):
        if self.isEnabledFor(level):
            with diagnostic_output():
                super().log(level, msg, *args, **kwargs)


def _write_timing(level: int, payload: dict) -> None:
    with diagnostic_output():
        log.log(level, "timing %s", json.dumps(payload, separators=(",", ":"), ensure_ascii=True))


def _emit(stage: str, started: float, fields: dict, *, force: bool = False,
          finished_at: float | None = None, error: BaseException | None = None,
          failure_status: int = 400) -> None:
    if error is not None:
        fields["error_type"] = type(error).__name__
        code = getattr(error, "code", None)
        if isinstance(code, str) and _ID.fullmatch(code):
            fields["code"] = code
        reject_class = getattr(getattr(error, "reject_class", None), "value", None)
        if isinstance(reject_class, str) and _ID.fullmatch(reject_class):
            fields["reject_class"] = reject_class
        retry_after = getattr(error, "retry_after_sec", None)
        if isinstance(retry_after, (int, float)) and math.isfinite(retry_after):
            fields["retry_after_ms"] = round(retry_after * 1000, 3)
        if isinstance(budget := getattr(error, "budget", None), dict):
            if budget.get("work") == "view":
                return  # a screen's read takes its turn again; nothing failed
            fields["budget"] = budget
    failed = "error_type" in fields or fields.get("status", 0) >= failure_status
    level = logging.WARNING if failed else logging.INFO
    measure = telemetry.enabled() and stage in telemetry.TIMINGS
    logging_enabled = log.isEnabledFor(level)
    if not measure and not logging_enabled:
        return
    ended = time.perf_counter() if finished_at is None else finished_at
    duration_ms = (ended - started) * 1000
    if measure:
        with diagnostic_output():
            telemetry.observe(stage, duration_ms)
            if stage == "venue_http":
                if fields.get("placement"):
                    telemetry.observe("placementHttp", duration_ms)
                if failed:
                    telemetry.count("httpErrors")
    if not logging_enabled:
        return
    context = _current_context()
    if force or failed or (context and context.detailed) or duration_ms >= slow_request_ms():
        payload = {**(context.fields if context else {}), "stage": stage,
                   "started_ns": round(started * 1e9), "at_ns": round(ended * 1e9),
                   "duration_ms": round(duration_ms, 3), **fields}
        if (context is not None and context.deferred is not None
                and (context.deferred_owner or context).active):
            context.deferred.append((level, payload))
        else:
            _write_timing(level, payload)


# A pause this long stalls dispatch and quote processing on the event loop.
# Shorter ones only add to `gc_ms` of the span they fall in.
GC_PAUSE_LOG_MS = 50.0
_collection_started_ns = 0
_collection_pause_ns = 0


def freeze_startup_heap() -> None:
    """Exempt startup state from collection and start measuring its pauses.

    Call once per process, before recovering deals: what exists then
    (imports, configuration, service objects) lives as long as the process,
    so a full collection afterwards scans runtime objects only.
    Repeated calls keep the existing callback and never freeze runtime objects.
    """
    if _measure_collection in gc.callbacks:
        return
    gc.collect()
    gc.freeze()
    gc.callbacks.append(_measure_collection)


def collection_pause_ns() -> int:
    """Total garbage-collection pause of this process since startup."""
    return _collection_pause_ns


@contextmanager
def measure_collection_pauses():
    """Measure pauses for a caller that has not frozen its startup heap."""
    added = _measure_collection not in gc.callbacks
    if added:
        gc.callbacks.append(_measure_collection)
    try:
        yield
    finally:
        if added:
            gc.callbacks.remove(_measure_collection)


def _measure_collection(phase: str, info: dict) -> None:
    # Runs inside the collector: arithmetic and one call_soon. Logging here
    # could re-enter the very stream write that triggered the collection.
    global _collection_started_ns, _collection_pause_ns
    now = time.perf_counter_ns()
    if phase == "start":
        _collection_started_ns = now
        return
    pause = now - _collection_started_ns
    _collection_pause_ns += pause
    if pause >= GC_PAUSE_LOG_MS * 1e6:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return  # another thread: it stalls no request
        # An empty context keeps the request that happened to allocate last
        # from being named as the cause.
        loop.call_soon(_log_collection, _collection_started_ns, now, info["generation"],
                       info["collected"], context=contextvars.Context())


def _log_collection(started_ns: int, ended_ns: int, generation: int, collected: int) -> None:
    # heap_blocks (memory blocks in use) sizes the heap the pause had to cover.
    _emit("gc_pause", started_ns / 1e9, {"generation": generation, "collected": collected,
                                         "heap_blocks": sys.getallocatedblocks()},
          force=True, finished_at=ended_ns / 1e9)
    if generation == 2:
        _count_heap()


# A full collection's pause grows with the objects it walks; the types that
# keep growing between counts name a leak. A count walks the same objects and
# stops the loop for less time than that collection (2M objects: ~70 ms vs
# ~115 ms), so it follows a logged full collection at most once an hour.
HEAP_CENSUS_INTERVAL_SEC = 3600
HEAP_CENSUS_TYPES = 15
_census_at: float | None = None
_census_counts: dict[str, int] = {}


def _count_heap() -> None:
    """Log the HEAP_CENSUS_TYPES types that grew most since the previous count.

    A `heap_census` record lists them as [type, objects, growth]; the first
    count since startup has nothing to compare, so growth equals objects.
    `objects` counts what the collector tracks, which excludes the frozen
    startup heap. `duration_ms` is the count's own pause.
    """
    global _census_at, _census_counts
    now = time.monotonic()
    if (_census_at is not None and now - _census_at < HEAP_CENSUS_INTERVAL_SEC
            or not log.isEnabledFor(logging.INFO)):
        return
    _census_at, started = now, time.perf_counter()
    by_type = Counter(map(type, gc.get_objects()))
    counts = Counter()
    for kind, number in by_type.items():
        counts[f"{kind.__module__}.{kind.__qualname__}"] += number
    del by_type
    growth = sorted(([name, number, number - _census_counts.get(name, 0)] for name, number in counts.items()),
                    key=lambda row: row[2], reverse=True)[:HEAP_CENSUS_TYPES]
    _census_counts = dict(counts)
    _emit("heap_census", started, {"objects": counts.total(), "growth": growth}, force=True)


def record_timing(stage: str, started: float, *, finished_at: float | None = None,
                  error: BaseException | None = None, force: bool = False,
                  failure_status: int = 400, **fields) -> None:
    """End a span begun with perf_counter, without wrapping the next operation.

    Used at dispatch boundaries: entering an adapter is a separate stage from
    its signing, quota, transport and execution-confirmation work.
    A saved perf_counter end time lets a lock owner emit after releasing it.
    """
    _emit(stage, started, fields, finished_at=finished_at, error=error, force=force, failure_status=failure_status)


def _sample_stalls(loop: asyncio.AbstractEventLoop, loop_thread: int, stop: threading.Event,
                   stall_ms: float) -> None:
    """While the loop leaves a ping unanswered, sample the loop thread's stack.

    Sampling needs the GIL: a long C call shows up as its caller once it returns.
    """
    probe_sec = stall_ms / 2000
    while not stop.is_set():
        answered, asked = threading.Event(), time.monotonic()
        try:
            loop.call_soon_threadsafe(answered.set)
        except RuntimeError:
            return  # the loop has closed
        stacks = Counter()
        while not answered.wait(probe_sec) and not stop.is_set():
            # No frame may outlive its sample: it would keep the stalled call's locals alive.
            if stack := _stack(sys._current_frames().get(loop_thread)):
                stacks[stack] += 1
        unanswered_ms = (time.monotonic() - asked) * 1000
        if stacks and unanswered_ms >= stall_ms:
            log.warning("event loop stall unanswered_ms=%.0f started_ns=%d samples=%d stacks=%s",
                        unanswered_ms, round(asked * 1e9), stacks.total(), json.dumps(stacks.most_common(3)))
        stop.wait(probe_sec)


def _stack(frame, limit: int = 16) -> str:
    """Innermost frames first, without reading source files."""
    names = []
    while frame is not None and len(names) < limit:
        names.append(f"{frame.f_globals.get('__name__', '?')}.{frame.f_code.co_qualname}:{frame.f_lineno}")
        frame = frame.f_back
    return " < ".join(names)


async def watch_event_loop(stall_ms: float = GC_PAUSE_LOG_MS) -> None:
    """Log event-loop stalls of at least ``stall_ms``, which every caller waited on.

    A probe wakes every half stall, so any stall of 1.5 × ``stall_ms`` is
    caught. `gc_ms` is the collector's share; `cpu_ms`, the loop thread's own
    CPU since the probe slept, is far below the stall when that thread did not
    run: it waited for a CPU or a synchronous call blocked it. A sampler
    thread names the code that held the loop.
    """
    probe_sec = stall_ms / 2000
    stop = threading.Event()
    threading.Thread(target=_sample_stalls, args=(asyncio.get_running_loop(), threading.get_ident(), stop, stall_ms),
                     name="event-loop-stall-sampler", daemon=True).start()
    try:
        with measure_collection_pauses():
            while True:
                gc_before, cpu_before = collection_pause_ns(), time.thread_time()
                due = time.perf_counter() + probe_sec
                await asyncio.sleep(probe_sec)
                resumed = time.perf_counter()
                if (resumed - due) * 1000 >= stall_ms:
                    record_timing(
                        "loop_lag", due, finished_at=resumed, force=True,
                        gc_ms=round((collection_pause_ns() - gc_before) / 1e6, 3),
                        cpu_ms=round((time.thread_time() - cpu_before) * 1000, 3),
                        tasks=len(asyncio.all_tasks()),
                    )
    finally:
        stop.set()


@contextmanager
def timed(stage: str, *, force: bool = False, **fields):
    """Observe success, failure and cancellation without changing their semantics."""
    if stage in {'guard_rpc', 'guard_handler'} and fields.get('method') == 'status':
        with _guard_status_availability.attempt((stage, fields.get('domain')),
                method='status', route=stage, request_id=request_id()) as diagnostic:
            yield diagnostic
        return
    started = time.perf_counter()
    error = None
    try:
        yield fields
    except BaseException as exc:
        error = exc
        raise
    finally:
        _emit(stage, started, fields, force=force, error=error)
