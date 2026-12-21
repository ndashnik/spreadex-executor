"""One public Binance exchangeInfo owner for spot/futures rules and futures notices."""
import asyncio
import logging
import time
from decimal import InvalidOperation

import aiohttp
import msgspec

from executor.adapters.quant import (
    market_lot_filter,
    positive_filter_value,
    spot_market_min_notional,
)
from executor.adapters.rest import check_catalog_limit
from executor.cache import AsyncTTLCache
from executor.execution import InstrumentMeta
from executor.models import MARKET_PERP, MARKET_SPOT
from executor.retry import backoff_delay

log = logging.getLogger(__name__)

BINANCE_INSTRUMENT_TTL_SEC = 600.0
_POSITION_CONTROL_POLL_SEC = 2.0
_SPOT_EXCHANGE_INFO_WEIGHT = 20


# The frequent notice poll needs only three fields from the entire table.
# These acyclic wire records never need the cyclic garbage collector.
class _Filter(msgspec.Struct, gc=False):
    filterType: str = ''
    positionControlSide: str | None = None


class _Symbol(msgspec.Struct, gc=False):
    symbol: str
    # Decode one symbol at a time. Holding a list per symbol across the whole
    # table would trigger cyclic GC on almost every poll.
    filters: msgspec.Raw


class _Notices(msgspec.Struct, gc=False):
    symbols: list[_Symbol]


_NOTICES = msgspec.json.Decoder(_Notices)
_FILTERS = msgspec.json.Decoder(list[_Filter])


def parse_instrument(row: dict, *, futures: bool) -> InstrumentMeta:
    filters = {f['filterType']: f for f in row['filters']}
    lot, price = market_lot_filter(filters), filters.get('PRICE_FILTER', {})
    return InstrumentMeta(
        price_tick=float(price.get('tickSize', 0) or 0),
        qty_step=float(lot.get('stepSize', 0) or 0),
        min_qty=float(lot.get('minQty', 0) or 0),
        min_notional=(float(filters.get('MIN_NOTIONAL', {}).get('notional', 0) or 0)
                      if futures else spot_market_min_notional(filters)),
        min_notional_reduce_only='exempt' if futures else 'apply',
        buy_price_floor_frac=None,
        buy_price_cap_frac=None,
        max_qty=positive_filter_value(lot, 'maxQty'),
        base_asset=row.get('baseAsset'),
        quote_asset=row.get('quoteAsset'),
    )


class BinanceExchangeInfo:
    """Futures rules come from one bulk table; spot rules are read per symbol.

    The spot table holds every Binance symbol (megabytes of JSON), while a
    process trades only a few, so each symbol is requested on its own.
    """

    def __init__(self, settings, http):
        self._urls = {
            MARKET_SPOT: settings.binance_rest_spot.rstrip('/') + '/api/v3/exchangeInfo',
            MARKET_PERP: settings.binance_rest_fut.rstrip('/') + '/fapi/v1/exchangeInfo',
        }
        self.http = http
        # The futures response is shared only while loading, never retained in memory.
        self._futures_response = AsyncTTLCache(self._fetch_futures, ttl_sec=0)
        self._futures = AsyncTTLCache(self._load_futures, ttl_sec=BINANCE_INSTRUMENT_TTL_SEC)
        self._spot = AsyncTTLCache(self._load_spot, ttl_sec=BINANCE_INSTRUMENT_TTL_SEC)
        self._closed = False
        # Only observed values are stored. A missing key is unknown, not False.
        self.states: dict[str, bool] = {}
        self._displayed_legs = 0
        self._last_futures_request = 0.0
        self.task = None

    def acquire_display(self) -> None:
        """Share a single notice poll across all displayed futures legs."""
        if self._closed:
            raise RuntimeError('Binance exchangeInfo is closed')
        self._displayed_legs += 1
        if self.task is None:
            self.task = asyncio.create_task(self._run(), name='binance-exchange-info')

    def release_display(self) -> None:
        # A pair switch releases before acquiring. Let the current interval
        # or backoff expire so rapid switches cannot reset the request rate.
        self._displayed_legs -= 1

    def shutdown(self):
        self._closed = True
        task, self.task = self.task, None
        if task is not None:
            task.cancel()
        return asyncio.gather(
            *((task,) if task is not None else ()),
            self._futures.close(), self._futures_response.close(), self._spot.close(),
            return_exceptions=True,
        )

    async def instrument(self, market: str, symbol: str, *, max_age: float | None = None) -> InstrumentMeta:
        if self._closed:
            raise RuntimeError('Binance exchangeInfo is closed')
        try:
            if market == MARKET_SPOT:
                value = await self._spot.get(symbol, max_age=max_age)
            elif market == MARKET_PERP:
                value = (await self._futures.get(MARKET_PERP, max_age=max_age)).get(symbol)
            else:
                raise ValueError(f'unsupported Binance market {market!r}')
        except aiohttp.ClientResponseError as exc:
            check_catalog_limit(exc)
            raise
        if isinstance(value, InstrumentMeta):
            return value
        raise RuntimeError(value or f'symbol {symbol} not in binance exchangeInfo')

    def _futures_request_started(self) -> None:
        # REST pacing and Retry-After can hold a request longer than the poll interval.
        self._last_futures_request = time.monotonic()

    async def _fetch_futures(self, market: str) -> bytes:
        # Share only the HTTP response. A malformed notice must not hide valid rules.
        return await self.http.get_json(
            exchange='binance', market=market, weight=1, url=self._urls[market], loads=bytes,
            on_request_started=self._futures_request_started,
        )

    async def _refresh_notices(self) -> None:
        payload = await self._futures_response.get(MARKET_PERP)
        if self._displayed_legs:
            self.update(payload)

    async def _load_futures(self, market: str):
        payload = await self._futures_response.get(market)
        return self._parse_instruments(msgspec.json.decode(payload), market)

    async def _load_spot(self, symbol: str) -> InstrumentMeta | None:
        payload = await self.http.get_json(
            exchange='binance', market=MARKET_SPOT, weight=_SPOT_EXCHANGE_INFO_WEIGHT,
            url=self._urls[MARKET_SPOT], params={'symbol': symbol, 'showPermissionSets': 'false'},
            missing_code=-1121,  # BAD_SYMBOL
        )
        if payload is None:
            return None
        # A per-row error is useful in a bulk table, but must not become a cached spot rule.
        value = self._parse_instruments(payload, MARKET_SPOT).get(symbol)
        if not isinstance(value, InstrumentMeta):
            raise ValueError(value or 'Binance exchangeInfo omitted the requested symbol')
        return value

    @staticmethod
    def _parse_instruments(payload, market: str) -> dict[str, InstrumentMeta | str]:
        rows = payload.get('symbols') if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise ValueError('invalid Binance exchangeInfo symbols')
        instruments = {}
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get('symbol'), str) or not row['symbol']:
                continue
            symbol = row['symbol']
            if symbol in instruments:
                instruments[symbol] = f'binance symbol {symbol} is duplicated in exchangeInfo'
                continue
            try:
                instruments[symbol] = parse_instrument(row, futures=market == MARKET_PERP)
            except (KeyError, TypeError, ValueError, OverflowError, InvalidOperation) as exc:
                instruments[symbol] = f'binance symbol {symbol} has invalid metadata: {exc}'
        if not instruments:
            raise ValueError('Binance exchangeInfo contains no identifiable symbols')
        return instruments

    def update(self, payload: bytes) -> None:
        rows = _NOTICES.decode(payload).symbols
        if not rows:
            raise msgspec.ValidationError('invalid Binance exchangeInfo symbols')
        updates = {}
        for row in rows:
            if not row.symbol:
                raise msgspec.ValidationError('invalid Binance exchangeInfo symbol')
            for item in _FILTERS.decode(row.filters):
                if item.filterType != 'POSITION_RISK_CONTROL':
                    continue
                side = item.positionControlSide
                if not side:
                    raise msgspec.ValidationError('invalid Binance positionControlSide')
                # Binance has not documented the complete enum. Preserve any
                # non-NONE signal without guessing a direction or permission.
                updates[row.symbol] = updates.get(row.symbol, False) or side != 'NONE'
        # A missing filter is unknown, not evidence that a notice was lifted.
        self.states = self.states | updates

    async def _run(self):
        attempt = 0
        while self._displayed_legs:
            try:
                await self._refresh_notices()
                attempt = 0
                delay = max(0.0, self._last_futures_request + _POSITION_CONTROL_POLL_SEC - time.monotonic())
            except Exception:
                # The shared HTTP scheduler also honors venue Retry-After.
                # Failures retain the last notice, and never stop trading.
                delay = max(_POSITION_CONTROL_POLL_SEC, backoff_delay(attempt))
                attempt += 1
                log.warning('Binance position-control refresh failed; retry in %.1fs', delay, exc_info=True)
            await asyncio.sleep(delay)
        self.task = None
