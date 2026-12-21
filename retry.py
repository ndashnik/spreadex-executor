"""Shared reconnect timing and venue timestamp parsing, without book imports."""
import random
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

BACKOFF_STEPS_SEC: Sequence[float] = (1.0, 2.0, 5.0, 10.0, 20.0, 30.0)
# One outage disconnects every leg at once, and a bare ladder would then retry
# them all in lockstep, wave after wave, against the venue we just lost.
BACKOFF_JITTER = (0.7, 1.3)


def venue_ms(value: object, *, units_per_ms: int = 1) -> int:
    """A message's venue timestamp as epoch ms, 0 when absent or malformed.

    An integer or a decimal string (OKX, Bitget); nanosecond feeds (KuCoin,
    Phemex) pass units_per_ms=1_000_000. A missing stamp never fails the
    stream — it only leaves the book unable to prove a new entry.
    """
    if type(value) is int:
        number = value
    elif isinstance(value, str) and value.isascii() and value.isdecimal():
        number = int(value)
    else:
        return 0
    return number // units_per_ms if number > 0 else 0


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_MILLISECOND = timedelta(milliseconds=1)


def venue_iso_ms(value: object) -> int:
    """An RFC 3339 venue timestamp (Kraken: nanoseconds, `Z`) as epoch ms, 0 when
    absent, malformed or without a UTC offset. Integer arithmetic: float seconds
    can turn .123 into 122 ms."""
    if not isinstance(value, str):
        return 0
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return 0
    if moment.tzinfo is None:
        return 0
    number = (moment - _EPOCH) // _MILLISECOND
    return number if number > 0 else 0


def backoff_delay(attempt: int, *, ceiling_sec: float = BACKOFF_STEPS_SEC[-1]) -> float:
    """Jittered retry pause for a zero-based attempt. Every reconnect loop in
    the package shares this ladder, so a venue meets one rule and one herd."""
    step = BACKOFF_STEPS_SEC[min(attempt, len(BACKOFF_STEPS_SEC) - 1)]
    # Long-lived reconciliation can spread its reads further apart without
    # changing the reconnect cadence used by venue streams.
    if attempt >= len(BACKOFF_STEPS_SEC):
        step *= attempt - len(BACKOFF_STEPS_SEC) + 2
    step = min(step, ceiling_sec)
    return step * random.uniform(*BACKOFF_JITTER)


