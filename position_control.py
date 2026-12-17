"""One public Binance exchangeInfo owner for spot/futures rules and notices."""
import asyncio
import logging
import time
from decimal import InvalidOperation

import aiohttp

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
    def __init__(self, settings, http):
        self._urls = {
            MARKET_SPOT: settings.binance_rest_spot.rstrip('/') + '/api/v3/exchangeInfo',
            MARKET_PERP: settings.binance_rest_fut.rstrip('/') + '/fapi/v1/exchangeInfo',
        }
        self.http = http
        # Raw responses are shared only while loading, never retained in memory.
        self._responses = AsyncTTLCache(self._fetch, ttl_sec=0)
        self._instruments = AsyncTTLCache(self._load_instruments, ttl_sec=BINANCE_INSTRUMENT_TTL_SEC)
        self._closed = False
        # Only observed values are stored. A missing key is unknown, not False.
        self.states: dict[str, bool] = {}
        self.observers = set()
        self.task = None

    def start(self):
        if self._closed:
            raise RuntimeError('Binance exchangeInfo is closed')
        if self.task is None:
            self.task = asyncio.create_task(self._run(), name='binance-exchange-info')

    def shutdown(self):
        self._closed = True
        if self.task is not None:
            self.task.cancel()
        return asyncio.gather(
            *((self.task,) if self.task is not None else ()),
            self._instruments.close(), self._responses.close(),
            return_exceptions=True,
        )

    async def instrument(self, market: str, symbol: str, *, max_age: float | None = None) -> InstrumentMeta:
        if self._closed:
            raise RuntimeError('Binance exchangeInfo is closed')
        if market not in self._urls:
            raise ValueError(f'unsupported Binance market {market!r}')
        if market == MARKET_PERP:
            self.start()
        try:
            instruments = await self._instruments.get(market, max_age=max_age)
        except aiohttp.ClientResponseError as exc:
            check_catalog_limit(exc)
            raise
        value = instruments.get(symbol)
        if isinstance(value, InstrumentMeta):
            return value
        raise RuntimeError(value or f'symbol {symbol} not in binance exchangeInfo')

    async def _fetch(self, market: str):
        payload = await self.http.get_json(
            exchange='binance', market=market,
            weight=1 if market == MARKET_PERP else _SPOT_EXCHANGE_INFO_WEIGHT,
            url=self._urls[market],
        )
        if market == MARKET_PERP:
            try:
                self.update(payload)
            except ValueError:
                # A malformed notice must not hide valid instrument rules.
                log.warning('Invalid Binance position-control data; retaining previous notices', exc_info=True)
        return payload

    async def _load_instruments(self, market: str):
        payload = await self._responses.get(market)
        # The poller may have published this same response while we awaited it.
        if self._instruments.fresh(market, max_age=BINANCE_INSTRUMENT_TTL_SEC / 2):
            return await self._instruments.get(market)
        return self._parse_instruments(payload, market)

    @staticmethod
    def _parse_instruments(payload, market: str) -> dict[str, InstrumentMeta | str]:
        rows = payload.get('symbols') if isinstance(payload, dict) else None
        if not isinstance(rows, list) or not rows:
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
        return instruments

    def update(self, payload):
        rows = payload.get('symbols') if isinstance(payload, dict) else None
        if not isinstance(rows, list) or not rows:
            raise ValueError('invalid Binance exchangeInfo symbols')
        updates = {}
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get('symbol'), str) or not row['symbol']:
                raise ValueError('invalid Binance exchangeInfo symbol')
            filters = row.get('filters')
            if not isinstance(filters, list):
                raise ValueError('invalid Binance exchangeInfo filters')
            for item in filters:
                if not isinstance(item, dict):
                    raise ValueError('invalid Binance exchangeInfo filter')
                if item.get('filterType') != 'POSITION_RISK_CONTROL':
                    continue
                side = item.get('positionControlSide')
                if not isinstance(side, str) or not side:
                    raise ValueError('invalid Binance positionControlSide')
                # Binance has not documented the complete enum. Preserve any
                # non-NONE signal without guessing a direction or permission.
                symbol = row['symbol']
                updates[symbol] = updates.get(symbol, False) or side != 'NONE'
        # A missing filter is unknown, not evidence that a notice was lifted.
        states = self.states | updates
        if states != self.states:
            self.states = states
            for observer in tuple(self.observers):
                observer()

    async def _run(self):
        attempt = 0
        while True:
            delay = _POSITION_CONTROL_POLL_SEC
            started = time.monotonic()
            try:
                payload = await self._responses.get(MARKET_PERP)
                if not self._instruments.fresh(MARKET_PERP, max_age=BINANCE_INSTRUMENT_TTL_SEC / 2):
                    self._instruments.put(MARKET_PERP, self._parse_instruments(payload, MARKET_PERP))
                attempt = 0
                delay = max(0.0, _POSITION_CONTROL_POLL_SEC - (time.monotonic() - started))
            except asyncio.CancelledError:
                raise
            except Exception:
                # The shared HTTP scheduler also honors venue Retry-After.
                # Failures retain the last notice, and never stop trading.
                delay = max(delay, backoff_delay(attempt))
                attempt += 1
                log.warning('Binance position-control refresh failed; retry in %.1fs', delay, exc_info=True)
            await asyncio.sleep(delay)
