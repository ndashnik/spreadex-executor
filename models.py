"""Account-independent exchange leg identities and sizing units."""
from dataclasses import dataclass, field

MARKET_SPOT = "spot"
MARKET_PERP = "perp"
MARKET_DEX = "dex"
MARKETS = (MARKET_SPOT, MARKET_PERP, MARKET_DEX)

# No FX layer: these quote currencies are valued at USD face value for
# sizing, risk, PnL and fees. Expanding this set is a code policy change.
USD_FACE_VALUE_QUOTES = frozenset({
    "USDT", "USDC", "USD", "USD1", "USDE", "DAI", "RLUSD", "USDG", "USDH", "USDT0",
})

# Open instructions authorize either physical base quantities or quote budgets.
OPEN_SIZE_UNITS = ("token", "usd")

_EXCHANGE_NAMES = {
    "grvt": "GRVT",
    "binalpha": "Binance Alpha", "hyper": "Hyperliquid", "kucoin": "KuCoin",
    "lighter": "Lighter Core", "lighterrh": "Lighter on Robinhood Chain", "mexc": "MEXC", "okx": "OKX",
}


def exchange_name(exchange: str, *, compact: bool = False) -> str:
    if compact and exchange == "binalpha":
        return "BinAlpha"
    return _EXCHANGE_NAMES.get(exchange, exchange.capitalize())


@dataclass(frozen=True)
class LegKey:
    exchange: str
    market: str
    raw_symbol: str
    # Instrument identity is scoped to the ordered leg. These
    # fields deliberately do not participate in equality/hash: market-data
    # runtimes are keyed by the venue symbol, while deals freeze the catalog
    # identity used for labels and fee accounting.
    base_asset: str = field(default="", compare=False)
    quote_asset: str = field(default="", compare=False)

    @property
    def id(self) -> str:
        return f"{self.exchange}:{self.market}:{self.raw_symbol}"

    @property
    def position_key(self) -> str:
        """The account position this leg trades: a spot balance is per asset."""
        return f"spot:{self.base_asset.upper()}" if self.market == MARKET_SPOT else f"{self.market}:{self.raw_symbol}"

    def as_payload(self) -> dict:
        payload = {
            "exchange": self.exchange,
            "market": self.market,
            "rawSymbol": self.raw_symbol,
        }
        if self.base_asset:
            payload["baseAsset"] = self.base_asset
        if self.quote_asset:
            payload["quoteAsset"] = self.quote_asset
        return payload


def parse_leg(payload: object, *, require_assets: bool = False) -> LegKey | None:
    if not isinstance(payload, dict):
        return None
    exchange = str(payload.get("exchange") or "").strip().lower()
    market = str(payload.get("market") or "").strip().lower()
    raw_symbol = str(payload.get("rawSymbol") or "").strip()
    base_asset = str(payload.get("baseAsset") or "").strip().upper()
    quote_asset = str(payload.get("quoteAsset") or "").strip().upper()
    if (
        not exchange
        or market not in MARKETS
        or not raw_symbol
        or (require_assets and (not base_asset or not quote_asset))
    ):
        return None
    return LegKey(
        exchange=exchange,
        market=market,
        raw_symbol=raw_symbol,
        base_asset=base_asset,
        quote_asset=quote_asset,
    )


