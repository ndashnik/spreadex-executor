from __future__ import annotations

from typing import Literal

MarketType = Literal["spot", "perp", "dex"]
RUNTIME_MARKETS: tuple[MarketType, ...] = ("spot", "perp", "dex")
