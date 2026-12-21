"""Process-owned public instrument tables, independent of account lifetimes."""
import asyncio
from functools import partial

import aiohttp

from executor.adapters.rest import check_catalog_limit
from executor.cache import AsyncTTLCache
from executor.common.contracts import (
    BINANCE_ALPHA_TOKEN_LIST_URL,
    GATE_DECIMAL_SIZE,
    KRAKEN_LINEAR_PERP_PREFIX,
)
from executor.lighter import canonical_symbol, index_market_rows
from executor.market_budget import (
    LIGHTER_PUBLIC_BUDGETS,
    SNAPSHOT_BUDGETS,
    SnapshotBudget,
)
from executor.models import MARKET_DEX, MARKET_PERP, MARKET_SPOT, LegKey
from executor.position_control import BinanceExchangeInfo

INSTRUMENT_TTL_SEC = 600.0
HYPER_INSTRUMENT_TTL_SEC = 300.0
LIGHTER_IDENTITY_TTL_SEC = 60.0
_CATALOG_REQUESTS_PER_SEC = 1.0
_TTLS = {
    'aster': INSTRUMENT_TTL_SEC,
    'gate': INSTRUMENT_TTL_SEC,
    'phemex': INSTRUMENT_TTL_SEC,
    'mexc': INSTRUMENT_TTL_SEC,
    'okx': INSTRUMENT_TTL_SEC,
    'kucoin': INSTRUMENT_TTL_SEC,
    'bybit': INSTRUMENT_TTL_SEC,
    'hyper': HYPER_INSTRUMENT_TTL_SEC,
    'kraken': INSTRUMENT_TTL_SEC,
    'grvt': INSTRUMENT_TTL_SEC,
}
# Venues whose public table serves only some markets.
_MARKETS = {'mexc': (MARKET_SPOT,), 'kraken': (MARKET_PERP,), 'grvt': (MARKET_PERP,)}


def _index(rows, market, field):
    if not isinstance(rows, list) or not rows:
        raise ValueError('invalid public instrument table')
    table = {}
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get(field), str) or not row[field]:
            continue
        key = market, row[field]
        table[key] = 'duplicate instrument in public table' if key in table else row
    if not table:
        raise ValueError('empty public instrument table')
    return table


class InstrumentCatalogs:
    EXCHANGES = frozenset({'binance', *_TTLS})

    def __init__(self, settings, http):
        self.settings, self.http = settings, http
        self.binance = BinanceExchangeInfo(settings, http)
        self._tables = {
            exchange: AsyncTTLCache(partial(self._load, exchange), ttl_sec=ttl)
            for exchange, ttl in _TTLS.items()
        }
        self._book_bases = {}
        self._books = AsyncTTLCache(self._load_books, ttl_sec=0)
        self._lighter_ids = AsyncTTLCache(self._load_lighter_ids, ttl_sec=LIGHTER_IDENTITY_TTL_SEC)
        self._alpha_symbols = AsyncTTLCache(self._load_alpha_symbols, ttl_sec=INSTRUMENT_TTL_SEC)
        self._budgets = {}
        self._closed = False

    def shutdown(self):
        self._closed = True
        return asyncio.gather(
            self.binance.shutdown(), self._books.close(), self._lighter_ids.close(), self._alpha_symbols.close(),
            *(cache.close() for cache in self._tables.values()),
            return_exceptions=True,
        )

    async def alpha_symbol(self, alpha_id: str) -> str | None:
        try:
            symbols = await self._alpha_symbols.get(None)
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            if isinstance(exc, aiohttp.ClientResponseError):
                check_catalog_limit(exc)
            return None
        return symbols.get(alpha_id)

    async def _load_alpha_symbols(self, _key):
        payload = await self.http.get_json(exchange='binalpha', market=MARKET_DEX, weight=1,
                                           url=BINANCE_ALPHA_TOKEN_LIST_URL)
        if not isinstance(payload, dict) or payload.get('code') != '000000':
            raise ValueError('invalid Alpha token list')
        rows = _index(payload.get('data'), MARKET_DEX, 'alphaId')
        # Keep only unique, listed token identities, never the full response.
        symbols = {alpha_id: row['symbol'].strip().upper() for (_, alpha_id), row in rows.items()
                   if isinstance(row, dict) and row.get('fullyDelisted') is not True
                   and isinstance(row.get('symbol'), str) and row['symbol'].strip()}
        if not symbols:
            raise ValueError('empty Alpha token list')
        return symbols

    async def lighter_id(self, leg: LegKey):
        # Only the subscribed ticker's identity is needed, not another copy of
        # the private adapter's precision, margin and fee catalog.
        values = await self._lighter_ids.get(leg.exchange)
        try:
            return values[leg.market, canonical_symbol(leg.market, leg.raw_symbol)]
        except KeyError as exc:
            raise LookupError('Lighter quote market is unavailable') from exc

    async def _load_lighter_ids(self, exchange):
        venue = self.settings.lighter[exchange]
        payload = await self._get(exchange, MARKET_PERP, venue.rest, '/api/v1/orderBooks')
        if not isinstance(payload, dict) or payload.get('code') != 200 or not isinstance(payload.get('order_books'), list):
            raise ValueError('invalid Lighter market identities')
        rows = payload['order_books']
        if any(not isinstance(row, dict) for row in rows):
            raise ValueError('invalid Lighter market identity')
        result = {key: row['market_id'] for key, row in index_market_rows(
            row for row in rows if row.get('market_type') in venue.markets).items()}
        if not result:
            raise ValueError('Lighter has no supported market identities')
        return result

    @staticmethod
    def _resource(leg):
        if leg.exchange == 'phemex':
            return None  # One response contains both markets.
        if leg.exchange == 'hyper':
            book, separator, _ = leg.raw_symbol.partition(':')
            return leg.market, book if leg.market == MARKET_PERP and separator else ''
        return leg.market

    def invalidate(self, leg):
        self._tables[leg.exchange].invalidate(self._resource(leg))

    def cached_row(self, leg):
        rows = self._tables[leg.exchange].require_fresh(self._resource(leg))
        return self._row(leg, rows)

    async def row(self, leg, *, max_age=None):
        if self._closed:
            raise RuntimeError('public instrument catalogs are closed')
        if leg.exchange not in self._tables or leg.market not in _MARKETS.get(leg.exchange, (MARKET_SPOT, MARKET_PERP)):
            raise ValueError(f'unsupported public instrument table {leg.exchange}/{leg.market}')
        try:
            rows = await self._tables[leg.exchange].get(self._resource(leg), max_age=max_age)
        except (aiohttp.ClientError, TimeoutError) as exc:
            if isinstance(exc, aiohttp.ClientResponseError):
                check_catalog_limit(exc)
            raise RuntimeError(f'public instrument table unavailable: {leg.exchange}/{leg.market}') from exc
        return self._row(leg, rows)

    @staticmethod
    def _row(leg, rows):
        row = rows.get((leg.market, leg.raw_symbol))
        if not isinstance(row, dict):
            raise RuntimeError(row or f'{leg.id} is absent from the public instrument table')
        return row

    async def refresh(self, legs):
        await asyncio.gather(*(self.row(leg, max_age=_TTLS[leg.exchange] / 2) for leg in legs))

    def _budget(self, exchange, market):
        if exchange in LIGHTER_PUBLIC_BUDGETS:
            return LIGHTER_PUBLIC_BUDGETS[exchange]
        budget = SNAPSHOT_BUDGETS.get((exchange, market))
        if budget is not None:
            return budget
        key = exchange, market
        if key not in self._budgets:
            # WS-snapshot venues have no depth REST budget. Public metadata
            # still shares one paced request/sec and cooldown per market.
            self._budgets[key] = SnapshotBudget(
                rate_group=f'{exchange}:{market}:catalog',
                allocated_weight_per_second=_CATALOG_REQUESTS_PER_SEC,
                weight_tiers=((1, 1),),
            )
        return self._budgets[key]

    async def _get(self, exchange, market, base, path, *, params=None, headers=None, weight=1):
        return await self.http.get_json(
            exchange=exchange, market=market, weight=weight,
            url=base.rstrip('/') + path, params=params, headers=headers, budget=self._budget(exchange, market),
        )

    async def _info(self, body, market=MARKET_PERP):
        return await self.http.post_json(
            exchange='hyper', market=market, weight=1,
            url=self.settings.hyper_rest.rstrip('/') + '/info', body=body,
            budget=self._budget('hyper', MARKET_PERP),
        )

    async def _load(self, exchange, market):
        settings = self.settings
        if exchange == 'aster':
            futures = market == MARKET_PERP
            payload = await self._get(exchange, market,
                settings.aster_rest_fut if futures else settings.aster_rest_spot,
                '/fapi/v3/exchangeInfo' if futures else '/api/v3/exchangeInfo', weight=1 if futures else 20)
            return _index(payload.get('symbols') if isinstance(payload, dict) else None, market, 'symbol')
        if exchange == 'gate':
            futures = market == MARKET_PERP
            payload = await self._get(exchange, market, settings.gate_rest,
                '/api/v4/futures/usdt/contracts' if futures else '/api/v4/spot/currency_pairs',
                headers=GATE_DECIMAL_SIZE)
            return _index(payload, market, 'name' if futures else 'id')
        if exchange == 'phemex':
            payload = await self._get(exchange, MARKET_PERP, settings.phemex_rest, '/public/products')
            data = payload.get('data') if isinstance(payload, dict) and payload.get('code') in (0, '0') else None
            if not isinstance(data, dict):
                raise ValueError('invalid Phemex products response')
            products = data.get('products')
            if not isinstance(products, list):
                raise ValueError('invalid Phemex spot products')
            return {**_index([row for row in products if isinstance(row, dict) and row.get('type') == 'Spot'], MARKET_SPOT, 'symbol'),
                    **_index(data.get('perpProductsV2'), MARKET_PERP, 'symbol')}
        if exchange == 'mexc':
            payload = await self._get(exchange, market, settings.mexc_rest_spot, '/api/v3/exchangeInfo', weight=10)
            return _index(payload.get('symbols') if isinstance(payload, dict) else None, market, 'symbol')
        if exchange == 'okx':
            payload = await self._get(exchange, market, settings.okx_rest, '/api/v5/public/instruments',
                                      params={'instType': 'SWAP' if market == MARKET_PERP else 'SPOT'})
            rows = payload.get('data') if isinstance(payload, dict) and str(payload.get('code')) == '0' else None
            return _index(rows, market, 'instId')
        if exchange == 'kucoin':
            futures = market == MARKET_PERP
            payload = await self._get(exchange, market,
                settings.kucoin_rest_fut if futures else settings.kucoin_rest_spot,
                '/api/v1/contracts/active' if futures else '/api/v2/symbols')
            rows = payload.get('data') if isinstance(payload, dict) and str(payload.get('code')) == '200000' else None
            return _index(rows, market, 'symbol')
        if exchange == 'grvt':
            payload = await self.http.post_json(
                exchange=exchange, market=market, weight=1, budget=self._budget(exchange, market),
                url=settings.grvt.market_api + '/all_instruments', body={},
            )
            return _index(payload.get('result') if isinstance(payload, dict) else None, market, 'instrument')
        if exchange == 'kraken':
            payload = await self._get(exchange, market, settings.kraken_rest, '/derivatives/api/v3/instruments')
            rows = payload.get('instruments') if isinstance(payload, dict) and payload.get('result') == 'success' else None
            return _index([row for row in rows if isinstance(row, dict) and row.get('type') == 'flexible_futures'
                           and str(row.get('symbol')).startswith(KRAKEN_LINEAR_PERP_PREFIX) and row.get('quote') == 'USD']
                          if isinstance(rows, list) else None, market, 'symbol')
        if exchange == 'bybit':
            return await self._load_bybit(market)
        return await self._load_hyper(*market)

    async def _load_bybit(self, market):
        # Linear instruments are paged; spot returns its whole list at once.
        params = {'category': 'linear', 'limit': 1000} if market == MARKET_PERP else {'category': 'spot'}
        rows, cursors = [], set()
        while True:
            payload = await self._get('bybit', market, self.settings.bybit_rest, '/v5/market/instruments-info', params=params)
            result = payload.get('result') if isinstance(payload, dict) and payload.get('retCode') == 0 else None
            if not isinstance(result, dict) or not isinstance(result.get('list'), list):
                raise ValueError('invalid Bybit instruments response')
            rows += result['list']
            cursor = result.get('nextPageCursor')
            if not cursor:
                return _index(rows, market, 'symbol')
            if cursor in cursors:
                raise ValueError('repeated Bybit instruments page')
            cursors.add(cursor)
            params = {**params, 'cursor': cursor}

    async def _load_books(self, _key):
        books = await self._info({'type': 'perpDexs'})
        if not isinstance(books, list):
            raise ValueError('invalid Hyperliquid book list')
        bases = {}
        for index, entry in enumerate(books):
            if entry is None:
                continue
            name = entry.get('name') if isinstance(entry, dict) else None
            if not isinstance(name, str) or not name:
                raise ValueError('invalid Hyperliquid book name')
            if name in bases:
                raise ValueError(f'duplicate Hyperliquid book name {name!r}')
            bases[name] = 100000 + index * 10000
        for name, base in self._book_bases.items():
            if bases.get(name) != base:
                raise ValueError(f'Hyperliquid book index changed for {name!r}')
        return bases

    async def _load_hyper(self, market, book):
        if market == MARKET_SPOT:
            return await self._load_hyper_spot()
        base = 0
        if book:
            if book not in self._book_bases:
                self._book_bases = await self._books.get(None)
            if book not in self._book_bases:
                raise RuntimeError(f'Hyperliquid has no order book {book!r}')
            base = self._book_bases[book]
        payload = await self._info({'type': 'metaAndAssetCtxs', 'dex': book})
        rows = payload[0].get('universe') if isinstance(payload, list) and len(payload) == 2 and isinstance(payload[0], dict) else None
        table = _index(rows, MARKET_PERP, 'name')
        collateral = payload[0].get('collateralToken')
        for index, row in enumerate(rows):
            if not isinstance(row, dict) or not isinstance(row.get('name'), str) or not row['name']:
                continue
            key = MARKET_PERP, row['name']
            if isinstance(table.get(key), str):
                continue
            try:
                precision = row['szDecimals']
                if type(precision) is not int or precision < 0 or row.get('isDelisted') is True:
                    raise ValueError('invalid precision or delisted instrument')
                table[key] = {'assetId': base + index, 'szDecimals': precision,
                              'collateralToken': collateral,
                              # Some markets refuse cross margin; the venue states it per asset.
                              'marginModes': ('isolated',) if row.get('onlyIsolated') is True
                              or row.get('marginMode') in ('strictIsolated', 'noCross') else None}
            except (KeyError, TypeError, ValueError, OverflowError):
                table[key] = 'invalid Hyperliquid instrument metadata'
        return table

    async def hyper_collateral(self, index):
        # Keep futures grids independent of spotMeta. Without a verified token
        # the owner cannot approve a new grant, but existing orders can reduce.
        if type(index) is not int or index < 0:
            return None
        try:
            spot = await self._tables['hyper'].get((MARKET_SPOT, ''))
        except (aiohttp.ClientError, TimeoutError, ValueError):
            return None
        return spot.get(('token', index))

    async def _load_hyper_spot(self):
        payload = await self._info({'type': 'spotMeta'}, MARKET_SPOT)
        tokens = payload.get('tokens') if isinstance(payload, dict) else None
        if not isinstance(tokens, list):
            raise ValueError('invalid Hyperliquid spot tokens')
        token_by_id = {}
        token_names = set()
        for token in tokens:
            if not isinstance(token, dict):
                raise ValueError('invalid Hyperliquid spot token')
            index, name = token.get('index'), token.get('name')
            if (type(index) is not int or index < 0 or index in token_by_id
                    or not isinstance(name, str) or not name or name.upper() in token_names):
                raise ValueError('ambiguous Hyperliquid spot token identity')
            token_by_id[index] = token
            token_names.add(name.upper())
        universe = payload.get('universe')
        table = _index(universe, MARKET_SPOT, 'name')
        table.update({('token', index): token['name'].upper() for index, token in token_by_id.items()})
        ids = set()
        for row in universe:
            index = row.get('index') if isinstance(row, dict) else None
            if type(index) is not int or index < 0 or index in ids:
                raise ValueError('ambiguous Hyperliquid spot market index')
            ids.add(index)
        for key, row in table.items():
            if not isinstance(row, dict):
                continue
            token_ids = row.get('tokens')
            if (not isinstance(token_ids, list) or len(token_ids) != 2
                    or any(type(token_id) is not int or token_id not in token_by_id for token_id in token_ids)):
                table[key] = 'invalid Hyperliquid spot market tokens'
                continue
            base, quote = (token_by_id[token_id] for token_id in token_ids)
            precision = base.get('szDecimals')
            if type(precision) is not int or not 0 <= precision <= 8 or row.get('isDelisted') is True:
                table[key] = 'invalid Hyperliquid spot market precision'
                continue
            table[key] = {
                'assetId': 10_000 + row['index'],
                'szDecimals': precision,
                'baseAsset': base['name'].upper(),
                'quoteAsset': quote['name'].upper(),
                'baseToken': base['index'],
                'quoteToken': quote['index'],
            }
        return table
