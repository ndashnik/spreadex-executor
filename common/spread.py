"""Price comparison on the same scale for both legs of a pair."""

import math


def spread_pct(first: float, second: float) -> float:
    """Signed percent change relative to the mean of two prices."""
    return 200.0 * (second - first) / (second + first)


def anchor_denominator(anchor: float, price: float) -> float:
    denominator = anchor * price
    return denominator if math.isfinite(denominator) and denominator > 0.0 else 0.0


def entry_spread_pct(*, buy_ask: float, sell_bid: float, anchor: float) -> float:
    """Executable entry edge around ``sell / buy == anchor``."""
    denominator = anchor_denominator(anchor, buy_ask)
    if denominator <= 0.0 or not math.isfinite(sell_bid) or sell_bid <= 0.0:
        return 0.0
    return spread_pct(denominator, sell_bid)
