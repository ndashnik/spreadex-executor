"""Bounded, numeric pilot samples. No order, account or instrument identifiers."""
from __future__ import annotations

import asyncio
import logging
import math
import shutil
import time
from collections import Counter
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from pathlib import Path

from executor.adapters.credentials import SPECS
from executor.protocol import canonical_json

INTERVAL = 30
DAILY_BYTES = 1_000_000_000
# Reserve 10% of the per-VPS traffic budget for signatures and network overhead.
MAX_BYTES = int(DAILY_BYTES * 0.9 * INTERVAL / 86_400)
GAUGES = frozenset({
    "cpu", "ram", "used", "available", "disk", "diskFree", "executorRam", "executorCpu",
    "pgRam", "pgCpu", "rx", "tx", "rtt", "uptime",
})
COUNTERS = frozenset({
    "orders", "fills", "rejects", "refused", "unknown", "reconciles", "errors", "quoteDrops",
    "retries", "disconnects", "lookups", "starts", "truncated", "staleQuotes", "httpErrors",
})
TIMINGS = frozenset({
    "loop_lag", "guard_admission", "guard_result_commit", "venue_http", "venue_admission", "venue_ws_send",
    "quoteAge", "submit", "placementHttp", "order", "fill", "legGap", "slippage", "quoteRtt",
}) | frozenset(f"{name}.{venue}" for name in ("submit", "quoteRtt") for venue in SPECS)
# Integer bins at 0.1 ms / bp near zero and about 5% relative error above it.
_STEP = math.log(1.1)
MAX_VALUE = 1_000_000
SCALE = 1000  # Thousandths of a millisecond or basis point.
_active: ContextVar[Sample | None] = ContextVar("pilot_sample", default=None)
log = logging.getLogger(__name__)


def bucket(value):
    return round(math.log1p(value) / _STEP)


def estimate(index):
    return math.expm1(index * _STEP)


def distribution(total, peak, bins):
    row = [round(total, 3), peak]
    for index, count in bins.items():
        row.extend((index, count))
    return row


class Sample:
    def __init__(self):
        self.counts = Counter()
        self.times = {}

    def reset(self, *, offline=False):
        self.times.clear()
        if offline:
            # Keep lifecycle events, never put missed windows into a later interval.
            self.counts = Counter({k: v for k, v in self.counts.items() if k in ("starts", "disconnects")})
        else:
            self.counts.clear()

    def observe(self, name, value):
        if 0 <= value <= MAX_VALUE:
            # Accumulate exact units so the mean can never exceed the maximum.
            units = round(value * SCALE)
            row = self.times.get(name)
            if row is None:
                row = self.times[name] = [0, 0, Counter()]
            row[0] += units
            row[1] = max(row[1], units)
            row[2][bucket(units / SCALE)] += 1

    def payload(self, gauges):
        # Drop a whole distribution on overflow. Never turn a truncated histogram
        # into a plausible but wrong percentile. Keep order timings first.
        data = {**gauges, **self.counts}
        remaining = MAX_BYTES - len(canonical_json(data)) - len(',"truncated":1')
        for key in sorted(self.times, key=lambda k: ("." in k, k.startswith("venue_"), k)):
            total, peak, bins = self.times[key]
            row = distribution(total / SCALE, peak / SCALE, bins)
            size = len(canonical_json({key: row})) - 1
            if size <= remaining:
                data[key] = row
                remaining -= size
            else:
                data["truncated"] = 1
        return data


@contextmanager
def collect():
    sample = Sample()
    token = _active.set(sample)
    try:
        yield sample
    finally:
        _active.reset(token)


def count(key):
    sample = _active.get()
    if sample is not None:
        sample.counts[key] += 1


def enabled():
    return _active.get() is not None


def observe(name, value):
    sample = _active.get()
    if sample is not None and type(value) in (float, int):
        with suppress(Exception):
            sample.observe(name, value)


def venue_timing(name, venue, value):
    observe(name, value)
    if venue in SPECS:
        observe(f"{name}.{venue}", value)


def outcome(receipt, *, side, planned, sent, started):
    """Use the journal's merged evidence, including fills from earlier checkpoints."""
    if not enabled():
        return
    count("orders")
    observe("order", (time.perf_counter() - started) * 1000)
    if receipt.get("rejectClass"):
        count("rejects")
    if receipt.get("unknown"):
        count("unknown")
    if receipt.get("filledQty", 0) > 0:
        count("fills")
        if (price := receipt.get("avgPrice")) and planned > 0:
            movement = (price / planned - 1) * (1 if side == "buy" else -1)
            observe("slippage", max(0., movement * 10_000))
        if sent is not None and (filled_at := receipt.get("filledAtMs")):
            observe("fill", filled_at - sent)


def _values(path):
    return {k.rstrip(":"): int(v) for k, v, *_ in (line.split() for line in path.read_text().splitlines())}


class Resources:
    """Read Linux host and cgroup v2 counters in a worker, never on dispatch."""
    def __init__(self):
        self.previous = {}

    def rate(self, key, current, stamp, scale):
        # Each cumulative counter has its own last successful observation.
        old, then = self.previous.get(key, (current, stamp))
        self.previous[key] = current, stamp
        if current >= old and stamp > then:
            return (current - old) * scale / (stamp - then)
        return None

    def read(self):
        now = time.monotonic()
        result = {}
        mem = _values(Path("/proc/meminfo"))
        result.update(ram=mem["MemTotal"] / 1024, available=mem["MemAvailable"] / 1024)
        result["used"] = result["ram"] - result["available"]
        disk = shutil.disk_usage("/")
        result.update(disk=disk.total / 2**30, diskFree=disk.free / 2**30)
        with Path("/proc/stat").open() as file:
            ticks = list(map(int, file.readline().split()[1:9]))
        total = sum(ticks)
        result["cpu"] = self.rate("cpu", total - sum(ticks[3:5]), total, 100)
        net = [line.split() for line in Path("/proc/net/dev").read_text().splitlines()[2:]
               if not line.lstrip().startswith("lo:")]
        for key, column in (("rx", 1), ("tx", 9)):
            result[key] = self.rate(key, sum(int(line[column]) for line in net), now, 1 / 1024)
        root = Path("/sys/fs/cgroup")
        try:
            memory = int((root / "memory.current").read_text())
            result["executorRam"] = max(0, memory - _values(root / "memory.stat")["inactive_file"]) / 2**20
            result["executorCpu"] = self.rate("executor", _values(root / "cpu.stat")["usage_usec"], now, 100 / 1e6)
        except (OSError, ValueError, KeyError):
            pass
        try:
            path = Path("/run/pg-stats/sample")
            stamp, memory, usage = map(int, path.read_text().split())
            if 0 <= time.time() - stamp < INTERVAL * 2:
                result["pgRam"] = memory / 2**20
                result["pgCpu"] = self.rate("pg", usage, stamp, 100 / 1e6)
        except (OSError, ValueError):
            pass
        return {key: round(value, 2) for key, value in result.items() if value is not None}


async def report(owner, sample, quotes):
    resources = Resources()
    started = time.monotonic()
    count("starts")
    while True:
        tick = time.monotonic()
        try:
            channel = owner.channel if owner.engine_enabled.is_set() else None
            data = {}
            if channel is not None and channel.can_report:
                # A missing kernel counter must not silence order and transport timings.
                with suppress(OSError, ValueError, KeyError):
                    data = await asyncio.to_thread(resources.read)
            if channel is None or channel is not owner.channel or not channel.can_report:
                sample.reset(offline=True)
                resources.previous.clear()
            else:
                data["uptime"] = int(time.monotonic() - started)
                if latency := channel.socket.latency:
                    data["rtt"] = round(latency * 1000, 2)
                for (venue, _), socket in quotes.sockets.items():
                    if socket.latency:
                        venue_timing("quoteRtt", venue, socket.latency * 1000)
                payload = sample.payload(data)
                sample.reset()
                await channel.report(payload)
        except Exception as exc:
            with suppress(Exception):
                log.warning("pilot sample unavailable type=%s", type(exc).__name__)
        # Skip late ticks instead of sending bursts after a slow filesystem.
        elapsed = time.monotonic() - tick
        await asyncio.sleep(INTERVAL - elapsed % INTERVAL)
