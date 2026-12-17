"""Bounded, process-local availability observations; never log payloads or URLs."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from collections import OrderedDict
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime

log = logging.getLogger("trading.availability")
_LABEL = re.compile(r"[a-zA-Z0-9_./:-]{1,80}\Z")
_TRACE = re.compile(r"[0-9a-f]{32}\Z")
_LABEL_FIELDS = frozenset({"boundary", "method", "installation_id", "reason", "error_type",
                          "retry_error_type", "validation_stage", "expected_contract", "received_contract", "route", "rejection", "view"})
_NUMBER_FIELDS = frozenset({"status", "queue_ms", "connector_queue_ms", "connect_ms",
                           "http_ms", "total_ms", "timeout_ms", "quote_age_ms"})


def failure_reason(exc: BaseException) -> str:
    """Classify chained errors without ever rendering their messages."""
    for _ in range(5):
        if isinstance(exc, (asyncio.TimeoutError, TimeoutError)):
            return "timeout"
        if isinstance(exc, (ConnectionError, OSError)):
            return "connection_error"
        if type(exc).__module__.startswith("asyncpg"):
            return "database_error"
        if any(cls.__name__ == 'ClientConnectionError' for cls in type(exc).__mro__):
            return "connection_error"
        if any(cls.__name__ == 'ClientPayloadError' for cls in type(exc).__mro__):
            return "read_error"
        if exc.__cause__ is None:
            break
        exc = exc.__cause__
    return "internal_error"


def http_trace():
    """Observe aiohttp connection setup and reuse without affecting requests.

    ``connect_ms`` includes DNS, TCP, TLS and any proxy tunnel; ``dns_ms`` is
    its measured DNS subset. Counters include retries/redirects of one request.
    """
    import aiohttp
    trace = aiohttp.TraceConfig()

    async def started(session, context, params):
        try:
            diagnostic = context.trace_request_ctx
            if isinstance(diagnostic, dict):
                diagnostic.update(connector_queue_ms=0.0, connect_ms=0.0, dns_ms=0.0,
                                  connection_create_count=0, connection_reuse_count=0)
        except Exception:
            pass
    trace.on_request_start.append(started)

    def finish_timer(context, field, now):
        diagnostic = context.trace_request_ctx
        if isinstance(diagnostic, dict) and not getattr(context, 'finished', False):
            beginning = vars(context).pop(field, None)
            if beginning is not None:
                diagnostic[field] = diagnostic.get(field, 0.0) + (now - beginning) * 1000

    def callbacks(field, counter=None):
        async def start(session, context, params):
            try:
                diagnostic = context.trace_request_ctx
                if isinstance(diagnostic, dict) and not getattr(context, 'finished', False):
                    setattr(context, field, time.perf_counter())
                    if counter is not None:
                        diagnostic[counter] = diagnostic.get(counter, 0) + 1
            except Exception:
                pass

        async def end(session, context, params):
            with suppress(Exception):
                finish_timer(context, field, time.perf_counter())
        return start, end

    queued, admitted = callbacks('connector_queue_ms')
    connecting, connected = callbacks('connect_ms', 'connection_create_count')
    resolving, resolved = callbacks('dns_ms')
    trace.on_connection_queued_start.append(queued)
    trace.on_connection_queued_end.append(admitted)
    trace.on_connection_create_start.append(connecting)
    trace.on_connection_create_end.append(connected)
    trace.on_dns_resolvehost_start.append(resolving)
    trace.on_dns_resolvehost_end.append(resolved)

    async def reused(session, context, params):
        try:
            diagnostic = context.trace_request_ctx
            if isinstance(diagnostic, dict) and not getattr(context, 'finished', False):
                diagnostic['connection_reuse_count'] = diagnostic.get('connection_reuse_count', 0) + 1
        except Exception:
            pass
    trace.on_connection_reuseconn.append(reused)

    async def headers_submitted(session, context, params):
        try:
            diagnostic = context.trace_request_ctx
            if isinstance(diagnostic, dict) and not getattr(context, 'finished', False):
                # aiohttp calls this before serializing/buffering the headers.
                # This is a transport boundary, not a venue receipt or fill.
                stamp = time.perf_counter_ns()
                diagnostic.setdefault('headers_submit_ns', stamp)
                diagnostic['last_headers_submit_ns'] = stamp
        except Exception:
            pass
    trace.on_request_headers_sent.append(headers_submitted)

    async def finished(session, context, params):
        try:
            now = time.perf_counter()
            for field in ('connector_queue_ms', 'connect_ms', 'dns_ms'):
                finish_timer(context, field, now)
            # aiohttp shields DNS work from cancellation. Its late callbacks
            # must not change a failed/cancelled request's completed timings.
            context.finished = True
        except Exception:
            pass
    trace.on_request_end.append(finished)
    trace.on_request_exception.append(finished)
    return trace


@dataclass
class _State:
    window: float
    total: int = 0
    failed: int = 0
    cancelled: int = 0
    rejected: int = 0
    retries: int = 0
    retry_recoveries: int = 0
    slow: int = 0
    max_ms: float = 0
    max_queue_ms: float = 0
    max_connector_queue_ms: float = 0
    max_connect_ms: float = 0
    max_quote_age_ms: int | None = None
    reasons: dict[str, int] = field(default_factory=dict)
    reject_reasons: dict[str, int] = field(default_factory=dict)
    reason: str | None = None
    since: float | None = None
    first_failure_at: str | None = None
    last_failure_at: str | None = None
    incident_failures: int = 0
    incidents: int = 0
    emitted: int = 0
    rejects_emitted: int = 0
    suppressed: int = 0
    last_recovery_ms: float | None = None


class AvailabilityLog:
    """First failure/recovery plus five-minute counts, including flapping limits.

    Keys must describe a boundary/method/installation, never a user or token.
    Summaries are observation-driven, so idle services do not need a log timer.
    """

    def __init__(self, boundary: str, *, interval: float = 300, max_keys: int = 256):
        self.boundary = boundary
        self.interval = interval
        self.max_keys = max_keys
        self._states: OrderedDict[object, _State] = OrderedDict()

    def record(self, key: object, *, reason: str | None = None, rejection: str | None = None, **fields) -> None:
        # Diagnostics must never alter authentication, responses or execution.
        with suppress(Exception):
            self._record(key, reason=reason, rejection=rejection, **fields)

    def _record(self, key, *, reason=None, rejection=None, **fields):
        if reason and not _LABEL.fullmatch(reason):
            reason = 'other'
        if rejection and not _LABEL.fullmatch(rejection):
            rejection = 'other'
        if rejection:
            fields['rejection'] = rejection
        now = time.monotonic()
        state = self._states.get(key)
        if state is None:
            if len(self._states) >= self.max_keys:
                self._states.popitem(last=False)
            state = self._states[key] = _State(now)
        self._states.move_to_end(key)
        summary_due = now - state.window >= self.interval
        if summary_due:
            state.emitted = 0
            state.rejects_emitted = 0
        state.total += 1
        if fields.get('retries') == 1:
            state.retries += 1
            state.retry_recoveries += not reason and not rejection
        total_ms = fields.get("total_ms", 0)
        queue_ms = fields.get("queue_ms", 0)
        if isinstance(total_ms, (int, float)) and math.isfinite(total_ms):
            state.max_ms = max(state.max_ms, total_ms)
            state.slow += total_ms >= 1000
        if isinstance(queue_ms, (int, float)) and math.isfinite(queue_ms):
            state.max_queue_ms = max(state.max_queue_ms, queue_ms)
        for name in ('connector_queue_ms', 'connect_ms'):
            value = fields.get(name, 0)
            if type(value) in (int, float) and math.isfinite(value):
                setattr(state, 'max_' + name, max(getattr(state, 'max_' + name), value))
        quote_age = fields.get('quote_age_ms')
        if type(quote_age) is int and quote_age >= 0:
            state.max_quote_age_ms = max(state.max_quote_age_ms or 0, quote_age)
        event = None
        if reason == "cancelled":
            state.cancelled += 1  # Cancellation says nothing about availability.
        elif rejection:
            state.rejected += 1
            bucket = rejection if rejection in state.reject_reasons or len(state.reject_reasons) < 16 else 'other'
            state.reject_reasons[bucket] = state.reject_reasons.get(bucket, 0) + 1
            if state.reject_reasons[bucket] == 1:
                event = 'rejected'  # A user's denial neither starts nor ends an outage.
        elif reason:
            state.failed += 1
            bucket = reason if reason in state.reasons or len(state.reasons) < 16 else 'other'
            state.reasons[bucket] = state.reasons.get(bucket, 0) + 1
            state.incident_failures += 1
            stamp = datetime.now(UTC).isoformat()
            state.last_failure_at = stamp
            if state.since is None:
                state.since, state.first_failure_at = now, stamp
                state.incidents += 1
                event = "degraded"
            elif state.reason != reason:
                event = "reason_changed"
            state.reason = reason
        elif state.since is not None:
            state.last_recovery_ms = round((now - state.since) * 1000, 3)
            state.reason = None
            event = "recovered"
        if event:
            allowed = state.rejects_emitted < 2 if event == 'rejected' else state.emitted < 4
            if allowed:
                self._emit(event, state, now, fields)
                if event == 'rejected':
                    state.rejects_emitted += 1
                else:
                    state.emitted += 1
            else:
                state.suppressed += 1
            if event == "recovered":
                state.since = state.first_failure_at = state.last_failure_at = None
                state.incident_failures = 0
        if summary_due:
            self._emit("summary", state, now, fields)
            state.window = now
            state.total = state.failed = state.cancelled = state.rejected = state.slow = 0
            state.retries = state.retry_recoveries = 0
            state.incidents = state.suppressed = 0
            state.max_ms = state.max_queue_ms = 0
            state.max_connector_queue_ms = state.max_connect_ms = 0
            state.max_quote_age_ms = None
            state.reasons.clear()
            state.reject_reasons.clear()

    def _emit(self, event: str, state: _State, now: float, fields: dict) -> None:
        safe = {"boundary": self.boundary}
        for name, value in fields.items():
            if name in _LABEL_FIELDS and isinstance(value, str) and _LABEL.fullmatch(value):
                safe[name] = value
            elif name in _NUMBER_FIELDS and type(value) in (int, float) and math.isfinite(value):
                safe[name] = round(value, 3)
            elif name in {"request_id", "upstream_request_id"} and isinstance(value, str) and _TRACE.fullmatch(value):
                safe[name] = value
        safe.update(event=event, reason=state.reason, requests=state.total, failures=state.failed,
                    retries=state.retries, retry_recoveries=state.retry_recoveries,
                    cancellations=state.cancelled, rejections=state.rejected,
                    rejection_reasons=dict(state.reject_reasons), slow_requests=state.slow,
                    window_ms=round((now - state.window) * 1000, 3), max_total_ms=round(state.max_ms, 3),
                    max_queue_ms=round(state.max_queue_ms, 3), incidents=state.incidents,
                    max_connector_queue_ms=round(state.max_connector_queue_ms, 3),
                    max_connect_ms=round(state.max_connect_ms, 3), failure_reasons=dict(state.reasons),
                    suppressed_events=state.suppressed, incident_failures=state.incident_failures,
                    first_failure_at=state.first_failure_at, last_failure_at=state.last_failure_at,
                    observed_degraded_ms=round((now - state.since) * 1000, 3) if state.since is not None else None,
                    last_recovery_ms=state.last_recovery_ms)
        if state.max_quote_age_ms is not None:
            safe['max_quote_age_ms'] = state.max_quote_age_ms
        log.log(logging.WARNING if state.reason else logging.INFO,
                "availability %s", json.dumps(safe, separators=(",", ":"), ensure_ascii=True))

    @contextmanager
    def attempt(self, key: object, **fields):
        started = time.perf_counter()
        try:
            yield fields
        except asyncio.CancelledError:
            fields["reason"] = "cancelled"
            raise
        except Exception as exc:
            if not fields.pop("expected", False) and not fields.get('rejection'):
                fields.setdefault("reason", failure_reason(exc))
                fields.setdefault("error_type", type(exc).__name__)
            raise
        finally:
            fields["total_ms"] = (time.perf_counter() - started) * 1000
            self.record(key, **fields)
