"""Lighter deployments, market identity and constraints.

The public book and private execution paths decode the same metadata. Network
ownership stays with the caller: private requests must use their account's
assigned egress, whereas public books share the process's public HTTP client.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from executor.common.lighter import LIGHTER_DEPLOYMENTS
from executor.models import MARKET_PERP, MARKET_SPOT

_DETAIL_FIELDS = {MARKET_PERP: "order_book_details", MARKET_SPOT: "spot_order_book_details"}


@dataclass(frozen=True)
class LighterVenue:
    rest: str
    ws: str
    chain_id: int
    quote_asset: str
    markets: tuple[str, ...]
    requests_per_second: float


LIGHTER_VENUES = {
    exchange.lower(): LighterVenue(
        rest=row["api_url"], ws="wss://" + row["api_url"].removeprefix("https://") + "/stream",
        chain_id=row["chain_id"], quote_asset=row["quote_asset"],
        markets=tuple(sorted(row["streams"].split(","))), requests_per_second=row["trading_requests_per_second"],
    )
    for exchange, row in LIGHTER_DEPLOYMENTS.items()
}


def canonical_symbol(market: str, symbol: str) -> str:
    # The catalog's perpetual alias changes spelling, never order units.
    if market == MARKET_PERP and symbol.startswith("1000"):
        symbol = "k" + symbol[4:]
    return symbol.upper()


def _market_identity(row: Mapping) -> tuple[tuple[str, str], int]:
    market, symbol = row.get("market_type"), row.get("symbol")
    if market not in _DETAIL_FIELDS or not isinstance(symbol, str) or not symbol or symbol != symbol.strip():
        raise ValueError("invalid Lighter market identity")
    if market == MARKET_SPOT and (symbol.count("/") != 1 or not all(symbol.split("/"))):
        raise ValueError("invalid Lighter spot symbol")
    return (market, canonical_symbol(market, symbol)), _integer(row.get("market_id"), "market_id")


def index_market_rows(rows: Iterable[dict]) -> dict[tuple[str, str], dict]:
    """Resolve the current listing when Lighter retires and relists a symbol."""
    matches: dict[tuple[str, str], list[dict]] = {}
    ids = set()
    for row in rows:
        key, market_id = _market_identity(row)
        status = row.get("status")
        if not isinstance(status, str) or not status:
            raise ValueError("invalid Lighter market status")
        if market_id in ids:
            raise ValueError("ambiguous Lighter market ID")
        ids.add(market_id)
        matches.setdefault(key, []).append(row)
    index = {}
    for key, candidates in matches.items():
        if len(candidates) == 1:
            index[key] = candidates[0]
            continue
        active = [row for row in candidates if row["status"] == "active"]
        if len(active) > 1:
            raise ValueError("ambiguous Lighter market symbol")
        if active:
            index[key] = active[0]
    return index


def _integer(value: object, name: str, *, maximum: int | None = None) -> int:
    if type(value) is not int or value < 0 or (maximum is not None and value > maximum):
        raise ValueError(f"invalid Lighter {name}")
    return value


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise ValueError(f"invalid Lighter {name}")
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"invalid Lighter {name}") from exc
    if not number.is_finite() or number < 0 or (positive and number == 0):
        raise ValueError(f"invalid Lighter {name}")
    return number


def _boolean(row: Mapping, name: str) -> bool:
    value = row.get(name)
    if type(value) is not bool:
        raise ValueError(f"invalid Lighter {name}")
    return value


@dataclass(frozen=True)
class LighterMarket:
    symbol: str
    market_id: int
    market_type: str
    size_decimals: int
    price_decimals: int
    min_base_amount: Decimal
    min_quote_amount: Decimal
    order_quote_limit: Decimal
    multiplier: Decimal
    quote_multiplier: Decimal
    status: str
    is_frozen: bool
    force_reduce_only: bool
    is_taker_fee_enabled: bool
    base_asset_id: int | None = None
    min_initial_margin_fraction: int | None = None


def decode_markets(payload: object, market_types: tuple[str, ...] = tuple(_DETAIL_FIELDS)) -> dict[tuple[str, str], LighterMarket]:
    """Validate one complete orderBookDetails response and index its listings."""
    if (not isinstance(payload, dict) or type(payload.get("code")) is not int
            or payload["code"] != 200):
        raise ValueError("unsuccessful Lighter orderBookDetails response")
    rows = []
    for market_type in market_types:
        section = payload.get(_DETAIL_FIELDS[market_type])
        if not isinstance(section, list):
            raise ValueError(f"missing Lighter {market_type} market metadata")
        for row in section:
            if not isinstance(row, dict):
                raise ValueError(f"invalid Lighter {market_type} market row")
            kind = row.get("market_type")
            if market_type == MARKET_SPOT and kind in ("binary", "binary_options"):
                continue
            if kind != market_type:
                raise ValueError(f"invalid Lighter {market_type} market row")
            rows.append(row)
    markets = {key: _decode_market(row) for key, row in index_market_rows(rows).items()}
    if not markets:
        raise ValueError("empty Lighter market metadata")
    return markets


def _decode_market(row: dict) -> LighterMarket:
    market_type = row["market_type"]
    spot = market_type == MARKET_SPOT
    config = row.get("market_config")
    if not spot and not isinstance(config, dict):
        raise ValueError("invalid Lighter market configuration")
    base_id = _integer(row.get("base_asset_id"), "base asset ID") if spot else None
    quote_id = _integer(row.get("quote_asset_id"), "quote asset ID") if spot else None
    if spot and base_id == quote_id:
        raise ValueError("invalid Lighter spot assets")
    return LighterMarket(
        symbol=row["symbol"], market_id=row["market_id"], market_type=market_type,
        size_decimals=_integer(row.get("size_decimals"), "size_decimals", maximum=18),
        price_decimals=_integer(row.get("price_decimals"), "price_decimals", maximum=18),
        min_base_amount=_decimal(row.get("min_base_amount"), "min_base_amount"),
        min_quote_amount=_decimal(row.get("min_quote_amount"), "min_quote_amount"),
        order_quote_limit=_decimal(row.get("order_quote_limit"), "order_quote_limit"),
        multiplier=_decimal(row.get("multiplier"), "multiplier", positive=True),
        quote_multiplier=Decimal(1) if spot else _decimal(row.get("quote_multiplier"), "quote_multiplier", positive=True),
        status=row["status"], is_frozen=_boolean(row, "is_frozen"),
        force_reduce_only=not spot and _boolean(config, "force_reduce_only"),
        is_taker_fee_enabled=_boolean(row, "is_taker_fee_enabled"),
        base_asset_id=base_id,
        min_initial_margin_fraction=None if spot else _integer(row.get("min_initial_margin_fraction"), "minimum margin"),
    )


class LighterMarkets:
    """Single-flight expiring table. Failed refreshes never serve stale data."""

    def __init__(
        self,
        fetch: Callable[[], Awaitable[object]],
        *,
        market_types: tuple[str, ...] = tuple(_DETAIL_FIELDS),
        ttl_sec: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        on_refresh: Callable[[Mapping, Mapping], None] | None = None,
    ) -> None:
        if not 0 < ttl_sec < float("inf"):
            raise ValueError("Lighter metadata TTL must be positive and finite")
        self.fetch = fetch
        self.market_types = market_types
        self.ttl_sec = ttl_sec
        self.clock = clock
        self.on_refresh = on_refresh
        self._markets: dict[tuple[str, str], LighterMarket] = {}
        self._expires_at = 0.0
        self._generation = 0
        self._lock = asyncio.Lock()
        self._error: Exception | None = None

    @property
    def remaining_sec(self) -> float:
        """Current table lifetime, for public sessions with no per-order read."""
        return max(0.0, self._expires_at - self.clock())

    def known(self, market: str, raw_symbol: str) -> LighterMarket | None:
        """Previously resolved identity, without I/O or a trading freshness grant.

        Private event decoding can continue while metadata is expired. New
        orders must use get() and check freshness at their final send gate.
        """
        return self._markets.get((market, canonical_symbol(market, raw_symbol)))

    def current(self, market: LighterMarket) -> bool:
        return self.remaining_sec > 0 and self.known(market.market_type, market.symbol) == market

    async def _refresh(self, *, refresh: bool = False) -> None:
        generation = self._generation
        if refresh or self.clock() >= self._expires_at:
            async with self._lock:
                # Concurrent forced refreshes also share the response that was
                # fetched while they waited for this lock.
                if self._generation != generation:
                    if self._error is not None:
                        raise self._error
                elif refresh or self.clock() >= self._expires_at:
                    try:
                        markets = decode_markets(await self.fetch(), self.market_types)
                        if self.on_refresh is not None:
                            self.on_refresh(self._markets, markets)
                    except Exception as exc:
                        # A waiting recovery wave shares failure too, rather
                        # than turning one outage into N sequential requests.
                        self._error = exc
                        self._generation += 1
                        raise
                    self._markets = markets
                    self._error = None
                    self._generation += 1
                    self._expires_at = self.clock() + self.ttl_sec

    async def all(self) -> dict[tuple[str, str], LighterMarket]:
        await self._refresh()
        return dict(self._markets)

    async def get(self, market: str, raw_symbol: str, *, refresh: bool = False) -> LighterMarket:
        await self._refresh(refresh=refresh)
        row = self.known(market, raw_symbol)
        if row is None:
            raise ValueError(f"unknown Lighter {market} market: {raw_symbol}")
        return row
