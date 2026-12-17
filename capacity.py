"""Position capacity, independent of lifetime turnover and market valuation."""
from __future__ import annotations

from fractions import Fraction
from functools import lru_cache

# Entry cost is a conservative capacity basis, in hundred-millionths of USD.
# Prices, token quantities and lot steps retain their original precision.
COST_SCALE = 100_000_000
COST_QUANTUM = Fraction(1, COST_SCALE)


def round_cost(value: float | Fraction) -> Fraction:
    """Bound position cost; rounding away from zero never frees opening capacity."""
    value = exact(value)
    units, remainder = divmod(abs(value.numerator) * COST_SCALE, value.denominator)
    units += bool(remainder)
    return Fraction(-units if value < 0 else units, COST_SCALE)


def exact(value: float | int | Fraction) -> Fraction:
    """Interpret a finite decimal input once; retain already exact results."""
    if isinstance(value, bool):
        raise ValueError("boolean is not an amount")
    return value if isinstance(value, Fraction) else _decimal(value)


@lru_cache(maxsize=4096, typed=True)
def _decimal(value: float | int) -> Fraction:
    # Planning reinterprets the same prices, steps and amounts on every book
    # update. Fractions are immutable, so one interpretation is shared. Typed
    # keys keep equal values of different types (0.1 and Decimal(0.1)) apart.
    return Fraction(str(value))


def encode_cost(value: float | Fraction) -> str:
    """One bounded, exact codec for the journal and wire representation."""
    value = round_cost(value)
    numerator = str(value.numerator)
    return numerator if value.denominator == 1 else numerator + "/" + str(value.denominator)


def decode_cost(value: object) -> Fraction:
    """Read only the bounded cost model. Old recurring fractions need migration."""
    if not isinstance(value, str):
        raise ValueError("journal cost must be an exact string")
    parts = value.split("/")
    if len(parts) > 2:
        raise ValueError("invalid journal cost")
    integers = []
    for part in parts:
        if not part or not part.removeprefix("-").isascii() or not part.removeprefix("-").isdigit():
            raise ValueError("invalid journal cost")
        integers.append(int(part))
    if len(integers) == 2 and integers[1] <= 0:
        raise ValueError("invalid journal cost denominator")
    value = Fraction(*integers)
    if COST_SCALE % value.denominator:
        raise ValueError("position cost exceeds the accounting precision; migrate the journal")
    return value


def add_qty(qty: float, delta: float) -> float:
    """Add signed decimal quantities without accumulating binary-float drift."""
    return float(exact(qty) + exact(delta))


def scale_qty(qty: float, multiplier: float) -> float:
    """Scale decimal quantities without introducing drift before lot rounding."""
    return float(exact(qty) * exact(multiplier))


def apply_fill(qty: float, cost: float | Fraction, *, opening: bool,
               filled: float, price: float) -> tuple[float, Fraction]:
    """Signed residual and entry cost, relative to the leg's opening direction.

    Every change of a position is booked at a price: an addition at its own
    price, a reduction at the average cost. Crossing zero creates a real
    opposite position at the new fill's price; neither the engine nor Guard
    may silently discard it.
    """
    qty, cost, price = exact(qty), exact(cost), exact(price)
    delta = exact(filled) if opening else -exact(filled)
    remaining = qty + delta
    if remaining == 0:
        return 0.0, Fraction(0)
    if qty == 0 or qty * remaining < 0:
        return float(remaining), round_cost(remaining * price)
    if qty * delta >= 0:
        return float(remaining), round_cost(cost + delta * price)
    return float(remaining), round_cost(cost * remaining / qty)


def free_capacity(limit: float | Fraction, used: float | Fraction,
                  reserved: float | Fraction = 0) -> Fraction:
    limit, used, reserved = exact(limit), exact(used), exact(reserved)
    if min(limit, used, reserved) < 0:
        raise ValueError("invalid position capacity")
    return max(Fraction(0), limit - used - reserved)


def net_fill_qty(qty: float, side: str, base: str, fees) -> float:
    net = exact(qty)
    if side == "buy":
        net -= sum(exact(fee["amount"]) for fee in fees if str(fee["coin"]).upper() == base.upper())
    return float(max(0, net))
