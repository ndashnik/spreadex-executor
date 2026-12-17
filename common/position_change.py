"""One rule for "the position changed outside the bot", shared by deals and ADL alerts.

The bot's journal says where a venue position should be. While bot orders are
unresolved, or filled but not yet published in the venue's position read, the
venue may legitimately sit anywhere in a corridor around that value. A position
outside the corridor was changed by something else: ADL, a liquidation, a manual
trade on the exchange. Which of those it was is not knowable, and the reaction is
the same, so the rule does not try.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from fractions import Fraction

from executor.common.environment import get_env_str

REDUCED = "reduced"
INCREASED = "increased"
# A difference of exactly one step must count even with float noise around it.
_STEP_MARGIN = 1e-3


def _tolerance(step: float, *values: float) -> Fraction:
    # Keep rounding tolerance below a venue lot regardless of position size.
    # With no venue grid, tolerate only representational float noise.
    if step > 0:
        return Fraction(str(step)) * Fraction(str(1.0 - _STEP_MARGIN))
    return Fraction(str(max(math.ulp(value) for value in values)))


def same_quantity(actual: float, expected: float, *, step: float, commission: float = 0.0) -> bool:
    """Whether two positions differ by less than one venue lot, or the actual
    one lacks at most an unreported spot ``commission``.

    The two allowances never add up: together they could pass a whole missing lot.
    """
    actual_q, expected_q = Fraction(str(actual)), Fraction(str(expected))
    if abs(actual_q - expected_q) <= _tolerance(step, actual, expected):
        return True
    noise = _tolerance(0.0, actual, expected, commission)
    return commission > 0 and expected_q - Fraction(str(commission)) - noise <= actual_q <= expected_q + noise


def external_change(
    actual: float,
    expected: float,
    *,
    low_slack: float,
    high_slack: float,
    step: float,
) -> str | None:
    """Classify a signed venue position against the bot's own explanation.

    ``expected`` is the signed position the bot's orders imply (long positive,
    short negative); the venue may sit up to ``low_slack`` below and
    ``high_slack`` above it. A disappearance with no unresolved bot volume is
    a reduction even if the old balance was smaller than one lot. Otherwise a
    difference below one quantity step is rounding.
    Returns REDUCED when the position moved toward zero or through it,
    INCREASED when it grew, and None when the bot explains it.
    """
    if actual == 0 and expected != 0 and low_slack == high_slack == 0:
        return REDUCED
    tolerance = _tolerance(step, actual, expected, low_slack, high_slack)
    actual, expected = Fraction(str(actual)), Fraction(str(expected))
    low = expected - Fraction(str(low_slack))
    high = expected + Fraction(str(high_slack))
    if low - tolerance <= actual <= high + tolerance:
        return None
    nearest = low if actual < low else high
    if actual * nearest < 0.0 or abs(actual) < abs(nearest):
        return REDUCED
    return INCREASED


@dataclass(frozen=True)
class ZeroConfirmation:
    """How long a vanished position must stay gone before it is believed.

    Venues briefly answer an empty position during maintenance or failover. A
    disappearance counts only after fresh reads spanning ``sec`` all show it:
    Guard spaces ``reads`` of them evenly; ADL alerts check on their own cadence.
    A partial reduction is believed at once.
    """

    reads: int
    sec: float


def zero_confirmation() -> ZeroConfirmation:
    try:
        reads = int(get_env_str("EXECUTION_GUARD_POSITION_ZERO_CONFIRM_READS", "3"))
        sec = float(get_env_str("EXECUTION_GUARD_POSITION_ZERO_CONFIRM_SEC", "6"))
    except ValueError as exc:
        raise RuntimeError("position zero confirmation settings must be numbers") from exc
    if reads < 3:
        raise RuntimeError("EXECUTION_GUARD_POSITION_ZERO_CONFIRM_READS must be at least 3")
    if not math.isfinite(sec) or sec <= 0:
        raise RuntimeError("EXECUTION_GUARD_POSITION_ZERO_CONFIRM_SEC must be finite and positive")
    return ZeroConfirmation(reads=reads, sec=sec)
