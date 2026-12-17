"""Configured fee policy and optional account-specific venue quotes.

The table is loaded once. Venues with account-specific tariffs provide their
own cached ``taker_fee(leg)``; a failed quote never falls back to that table.
"""

import json
import math
from pathlib import Path

from executor.lighter import LIGHTER_VENUES
from executor.models import MARKETS

DEFAULT_FEES_PATH = Path(__file__).parent / "fees.json"

# (exchange, market) -> taker fee, percent of notional per fill.
TakerFees = dict[tuple[str, str], float]


def require_taker_fee(value: object) -> float:
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not 0 <= value < 5 or not math.isfinite(value)):
        raise ValueError("taker fee must be a finite percent between 0 and 5")
    return float(value)


async def taker_fee_for(adapter, leg, configured: TakerFees) -> float:
    """Resolve one account/market tariff without inventing a zero on failure."""
    provider = getattr(adapter, "taker_fee", None)
    if provider is not None:
        return require_taker_fee(await provider(leg))
    # Configured rates are a fallback; Lighter fees depend on the account tier.
    if leg.exchange in LIGHTER_VENUES:
        raise ValueError("account-specific taker fee is unavailable")
    return require_taker_fee(configured.get((leg.exchange, leg.market)))


def load_taker_fees(path: str | Path = DEFAULT_FEES_PATH) -> TakerFees:
    """Strict load: a malformed table must fail the service start, not trade with
    silently-wrong economics."""
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    table = raw.get("takerPct")
    if not isinstance(table, dict) or not table:
        raise ValueError(f"fees file {path}: 'takerPct' object is required")
    fees: TakerFees = {}
    for exchange, markets in table.items():
        if not isinstance(markets, dict):
            raise ValueError(f"fees file {path}: '{exchange}' must map markets to percents")
        for market, pct in markets.items():
            if market not in MARKETS:
                raise ValueError(f"fees file {path}: unknown market '{market}' for '{exchange}'")
            try:
                pct = require_taker_fee(pct)
            except ValueError as exc:
                raise ValueError(f"fees file {path}: bad fee {pct!r} for {exchange}/{market}") from exc
            fees[(str(exchange).lower(), str(market))] = float(pct)
    return fees
