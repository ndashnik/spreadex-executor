"""Bounded, best-effort diagnostics for private positions.

No request, credential, URL or raw message enters the queue. Formatting and
handlers run outside the event loop.
"""
from __future__ import annotations

import json
import logging
import math
import queue
import re
import threading
import time
from collections import OrderedDict
from itertools import chain

from executor.adapters.rest import TransportError
from executor.execution import RejectClass
from executor.observability import diagnostic_context, diagnostic_output

log = logging.getLogger("executor.position_diagnostics")
REPEAT_SEC = 60.0
MAX_KEYS = 64
MAX_ROWS = 4
_NAME = re.compile(r"[\w.:-]{1,80}\Z", re.ASCII)
_NUMBER = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?\Z", re.ASCII)
_MODE_FIELDS = frozenset({"ps", "positionSide", "posSide", "positionIdx", "mode",
                          "posMode", "holdMode", "positionMode", "dualSidePosition", "holdSide", "side"})
_MODES = frozenset({"BOTH", "LONG", "SHORT", "Long", "Short", "long", "short", "net",
                    "Merged", "single", "dual_long", "dual_short", "hedge_mode", "one_way_mode",
                    "Buy", "Sell", "BUY", "SELL", "true", "false"})
_NUMERIC_FIELDS = frozenset({"pa", "positionAmt", "pos", "size", "total", "sizeRq", "holdVol",
                             "position", "quantity", "sign", "market_id", "ep", "entryPrice",
                             "avgPx", "avgPrice", "holdAvgPrice", "updateTime", "updatedTime",
                             "uTime", "time_ms", "timestamp"})
_EVENT_TIMES = ("E", "T", "ts", "creationTime", "time_ms", "timestamp")


def diagnostic_number(value):
    if value is None:
        return None
    if type(value) is int and value.bit_length() <= 128:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    if type(value) is str and len(value) <= 64 and _NUMBER.fullmatch(value):
        return value
    return "<invalid>"


def diagnostic_name(value):
    return value if type(value) is str and _NAME.fullmatch(value) else None


def diagnostic_symbol(value):
    return value if (type(value) is str and 0 < len(value) <= 80
                     and all(char.isalnum() or char in "_./:-" for char in value)) else None


def _row(row):
    if not isinstance(row, dict):
        return {"invalid_row": True}
    result = {}
    for key in ("s", "symbol", "instId", "contract"):
        if key in row:
            result[key] = diagnostic_symbol(row[key])
    for key in _MODE_FIELDS & row.keys():
        value = row[key]
        result[key] = (value if value is None or type(value) is bool
                       or type(value) is str and value in _MODES else diagnostic_number(value))
    for key in _NUMERIC_FIELDS & row.keys():
        result[key] = diagnostic_number(row[key])
    if "reduceOnly" in row:
        value = row["reduceOnly"]
        result["reduceOnly"] = value if type(value) is bool or value in ("true", "false") else "<invalid>"
    return result


def position_mode_error(message, *, source="rest", check="hedge_position", endpoint=None,
                        rows=(), event=None, envelope=None, http_status=None, venue_code=None):
    """Keep a small allowlisted snapshot on the existing classified exception."""
    error = TransportError(message, reject_class=RejectClass.POSITION_MODE)
    with diagnostic_output():
        # Retain the row that triggered the refusal even after many flat rows.
        explicit = [row for row in rows if isinstance(row, dict) and (
            any(type(row.get(key)) is str and row[key] in {"dual_long", "dual_short", "hedge_mode"}
                for key in ("mode", "posMode", "holdMode"))
            or row.get("positionIdx") in (1, 2, "1", "2"))]
        suspect = [row for row in rows if isinstance(row, dict) and any(
            type(row.get(key)) is str and row[key] in {
                "LONG", "SHORT", "Long", "Short", "long", "short", "dual_long", "dual_short", "hedge_mode"
            } for key in ("ps", "positionSide", "posSide"))]
        selected, selected_ids = [], set()
        for row in chain(explicit, suspect, rows):
            if len(selected) >= MAX_ROWS:
                break
            if id(row) not in selected_ids:
                selected.append(row)
                selected_ids.add(id(row))
        evidence = {"source": source, "check": check, "required_mode": "one_way",
                    "rows": [_row(row) for row in selected], "row_count": len(rows)}
        if endpoint is not None and type(endpoint) is str and re.fullmatch(r"/[A-Za-z0-9_./-]{1,120}", endpoint):
            evidence["endpoint"] = endpoint
        if event is not None:
            evidence["venue_event"] = diagnostic_name(event)
        if isinstance(envelope, dict):
            evidence["event_times"] = {key: diagnostic_number(envelope[key]) for key in _EVENT_TIMES if key in envelope}
        if type(http_status) is int:
            evidence["http_status"] = http_status
        if venue_code is not None:
            evidence["venue_code"] = diagnostic_number(venue_code)
        error._position_evidence = evidence
    return error


class StalePositionRead(TransportError):
    """A venue reply older than accepted position state.

    ``check`` names the newer state: an accepted venue time or the private
    stream's frame. The previous position of the refusal record shows the other.
    The venue answered, so this is a disagreement, not an outage.
    """

    def __init__(self, snapshot, *, check):
        super().__init__("venue position read is older than accepted position state",
                         reject_class=RejectClass.POSITION_PENDING)
        with diagnostic_output():
            self._position_evidence = {"source": "rest", "check": check}
            if snapshot is not None:
                self._position_evidence["read_qty"] = diagnostic_number(snapshot.signed_qty)
                self._position_evidence["read_time_ms"] = diagnostic_number(snapshot.source_time_ms)


def _write(level, payload):
    with diagnostic_output():
        log.log(level, "position_diagnostic %s", json.dumps(payload, ensure_ascii=True, allow_nan=False,
                                                          separators=(",", ":")))


class _DiagnosticWriter:
    def __init__(self, capacity=128):
        self._pending = queue.Queue(maxsize=capacity)
        self._start_lock = threading.Lock()
        self._worker = None
        self._dropped = 0

    def submit(self, level, payload):
        # No handler, JSON formatter or network operation runs in the caller.
        with self._start_lock:
            if self._worker is None:
                worker = threading.Thread(target=self._run, name="position-diagnostics", daemon=True)
                worker.start()
                self._worker = worker
            if self._dropped:
                payload = {**payload, "dropped_diagnostics": self._dropped}
            try:
                self._pending.put_nowait((level, payload))
            except queue.Full:
                self._dropped += 1
                return False
            self._dropped = 0
            return True

    def _run(self):
        while True:
            level, payload = self._pending.get()
            try:
                _write(level, payload)
            except Exception:
                pass  # A broken diagnostic sink cannot end the writer or affect execution.
            finally:
                self._pending.task_done()


_writer = _DiagnosticWriter()


def _identity(adapter, leg):
    fields = diagnostic_context()
    fields.update(exchange=diagnostic_name(leg.exchange), market=diagnostic_name(leg.market), symbol=diagnostic_symbol(leg.raw_symbol))
    for name in ("account_id", "egress_id", "credential_version_id"):
        if (value := diagnostic_name(getattr(adapter, name, None))) is not None:
            fields[name] = value
    if type(user := getattr(adapter, "user_id", None)) is int:
        fields["user_id"] = user
    return fields


def _last_position(adapter, leg, feed=None):
    if feed is None:
        feeds = adapter.__dict__.get("_private_feeds", {})
        feed = feeds.get(leg.market) or feeds.get("account")
    position = feed.positions.get(leg.position_key) if feed is not None else None
    if position is None:
        return {}
    value = position.value
    return {"generation": feed.generation, "revision": position.revision,
            "last_wire_stamp": position.stamp, "confirmed_time_ms": position.as_of,
            "confirmed_qty": diagnostic_number(value.signed_qty) if value is not None else None,
            "confirmed_source_time_ms": value.source_time_ms if value is not None else None,
            "wire_qty": diagnostic_number(position.frame.signed_qty) if position.frame is not None else None}


def report_position_refusal(adapter, leg, error, *, source, feed=None, stamp=None, client_order_id=None):
    with diagnostic_output():
        if not log.isEnabledFor(logging.WARNING):
            return
        evidence = getattr(error, "_position_evidence", {"source": source, "check": "classified_position_read"})
        key = (evidence["source"], evidence["check"])
        state = adapter.__dict__.setdefault("_position_diagnostics", OrderedDict())
        failures = state.get(leg.position_key, {})
        now = time.monotonic()
        if key in failures and now - failures[key] < REPEAT_SEC:
            return
        payload = {**_identity(adapter, leg), "event": "position_refused", "observed_at_ms": time.time_ns() // 1_000_000,
                   "reject_class": getattr(getattr(error, "reject_class", None), "value", None),
                   **evidence, "previous_position": _last_position(adapter, leg, feed)}
        if stamp is not None:
            payload["wire_stamp"] = diagnostic_number(stamp)
        if (cid := diagnostic_name(client_order_id)) is not None:
            payload["client_order_id"] = cid
        if _writer.submit(logging.WARNING, payload):
            failures = state.setdefault(leg.position_key, OrderedDict())
            failures[key] = now
            failures.move_to_end(key)
            while len(failures) > 8:
                failures.popitem(last=False)
            state.move_to_end(leg.position_key)
            while len(state) > MAX_KEYS:
                state.popitem(last=False)


def position_confirmed(adapter, leg, value, *, source):
    with diagnostic_output():
        state = adapter.__dict__.get("_position_diagnostics")
        if not state:
            return
        if state.pop(leg.position_key, None) is None:
            return
        if log.isEnabledFor(logging.INFO):
            _writer.submit(logging.INFO, {**_identity(adapter, leg), "event": "position_confirmed_after_refusal",
                "source": source, "observed_at_ms": time.time_ns() // 1_000_000,
                "signed_qty": diagnostic_number(value.signed_qty), "source_time_ms": value.source_time_ms})


def position_published(account_id, leg, unpublished_sec, *, proof, fresh, venue_read_sec, rest_started_at):
    """A venue position settled the bot's fills, how long after the last of them.

    ``proof`` is ``time`` (a position time at or after them), ``settlement``
    (the stream showed the settlement of each fill), ``read`` (a venue read
    begun after Guard recorded them) or ``deadline`` (accepted unproved after
    the publication deadline). ``fresh`` marks Guard's own settling read
    rather than the private feed's position; ``venue_read_sec`` is the time
    spent obtaining the venue position, journal reads and writes excluded.
    ``rest_started_at`` is the monotonic start of Guard's first settling GET.
    """
    record_position_diagnostic(
        logging.INFO, "position_published", account_id=diagnostic_name(account_id),
        exchange=diagnostic_name(leg.exchange), market=diagnostic_name(leg.market), symbol=diagnostic_symbol(leg.raw_symbol),
        unpublished_ms=round(unpublished_sec * 1000), proof=proof, fresh=fresh,
        venue_read_ms=round(venue_read_sec * 1000, 1),
        rest_started_ns=round(rest_started_at * 1e9) if rest_started_at is not None else None,
    )


def record_position_diagnostic(level: int, event: str, **fields) -> None:
    """Queue diagnostic fields without letting writer failures affect the caller."""
    with diagnostic_output():
        if log.isEnabledFor(level):
            _writer.submit(level, {**diagnostic_context(), "event": event,
                                   "observed_at_ms": time.time_ns() // 1_000_000, **fields})
