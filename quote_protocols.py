"""Public, instrument-scoped best-price protocols; no strategies or depth books."""
from __future__ import annotations

import json
import time

from executor.common.contracts import BINANCE_ALPHA_DEPTH_URL
from executor.grvt import decimal_field, event_ms
from executor.grvt import subscribe as grvt_subscribe
from executor.lighter import LIGHTER_VENUES, canonical_symbol
from executor.market_budget import (
    LIGHTER_PUBLIC_BUDGETS,
    SNAPSHOT_BUDGETS,
    SnapshotBudget,
)

BINANCE_STREAMS = frozenset({'binance', 'aster'})
ENDPOINTS = {
    ('binance', 'spot'): ('TRADING_BINANCE_WS_SPOT', 'wss://stream.binance.com:9443/ws'),
    ('binance', 'perp'): ('TRADING_BINANCE_WS_FUT', 'wss://fstream.binance.com/public/ws'),
    ('aster', 'spot'): ('TRADING_ASTER_WS_SPOT', 'wss://sstream.asterdex.com/ws'),
    ('aster', 'perp'): ('TRADING_ASTER_WS_FUT', 'wss://fstream.asterdex.com/ws'),
    # Alpha's fullDepth(limit=5) is a complete public snapshot; no cookie or
    # incremental full-depth book is needed for independent best prices.
    ('binalpha', 'dex'): ('', None),
    ('bybit', 'spot'): ('TRADING_BYBIT_WS_SPOT', 'wss://stream.bybit.com/v5/public/spot'),
    ('bybit', 'perp'): ('TRADING_BYBIT_WS_LINEAR', 'wss://stream.bybit.com/v5/public/linear'),
    ('okx', 'spot'): ('TRADING_OKX_WS', 'wss://ws.okx.com/ws/v5/public'),
    ('okx', 'perp'): ('TRADING_OKX_WS', 'wss://ws.okx.com/ws/v5/public'),
    ('gate', 'spot'): ('TRADING_GATE_WS_SPOT', 'wss://api.gateio.ws/ws/v4/'),
    ('gate', 'perp'): ('TRADING_GATE_WS_FUT', 'wss://fx-ws.gateio.ws/v4/ws/usdt'),
    ('grvt', 'perp'): ('', lambda settings: settings.grvt.market_ws),
    ('bitget', 'spot'): ('TRADING_BITGET_WS', 'wss://ws.bitget.com/v3/ws/public'),
    ('bitget', 'perp'): ('TRADING_BITGET_WS', 'wss://ws.bitget.com/v3/ws/public'),
    ('kucoin', 'spot'): ('TRADING_KUCOIN_WS_SPOT', 'wss://x-push-spot.kucoin.com'),
    ('kucoin', 'perp'): ('TRADING_KUCOIN_WS_FUT', 'wss://x-push-futures.kucoin.com'),
    ('mexc', 'spot'): ('TRADING_MEXC_WS_SPOT', 'wss://wbs-api.mexc.com/ws'),
    ('mexc', 'perp'): ('TRADING_MEXC_WS_FUT', 'wss://contract.mexc.com/edge'),
    **dict.fromkeys((('hyper', 'spot'), ('hyper', 'perp')),
                    ('TRADING_HYPER_WS', 'wss://api.hyperliquid.xyz/ws')),
    **{(exchange, market): ('', lambda settings, code=exchange: settings.lighter[code].ws)
       for exchange, venue in LIGHTER_VENUES.items() for market in venue.markets},
    # Phemex's per-symbol REST ticker includes complete BBO. Polling these small
    # replies avoids its all-market ticker and incremental depth subscriptions.
    ('phemex', 'spot'): ('', None),
    ('phemex', 'perp'): ('', None),
    # Kraken's derivatives ticker stream publishes once a second, no faster
    # than polling its per-symbol REST ticker, which carries the complete BBO.
    ('kraken', 'perp'): ('', None),
}

# Conservative, shared IP shares for small confirmations, not per-account pools.
CONFIRMATION_BUDGETS = {
    name: SnapshotBudget(f'{name}:quote-confirmation', rate, ((1, 1),))
    for name, rate in [('bybit', 60), ('okx', 10), ('gate', 10), ('bitget', 10),
                       ('kucoin', 10), ('mexc', 5), ('hyper', 5), ('phemex', 5), ('kraken', 5), ('grvt', 10)]
}
CONFIRMATION_BUDGETS.update(LIGHTER_PUBLIC_BUDGETS)


def subscription(legs, *, subscribe=True, binding=None):
    leg = legs[0]
    exchange, market = leg.exchange, leg.market
    verb = 'subscribe' if subscribe else 'unsubscribe'
    if exchange == 'grvt':
        return grvt_subscribe('v1.mini.s', leg.raw_symbol + '@200', method=verb)
    if exchange in BINANCE_STREAMS:
        return dict(method=verb.upper(), params=[v.raw_symbol.lower() + '@bookTicker' for v in legs], id=1)
    if exchange == 'bybit':
        return dict(op=verb, args=['orderbook.1.' + v.raw_symbol for v in legs])
    if exchange == 'okx':
        return dict(op=verb, args=[dict(channel='bbo-tbt', instId=v.raw_symbol) for v in legs])
    if exchange == 'bitget':
        return dict(op=verb, args=[dict(instType='usdt-futures' if market == 'perp' else 'spot',
                                        topic='books1', symbol=v.raw_symbol) for v in legs])
    if exchange == 'gate':
        return dict(time=int(time.time()), channel=('futures' if market == 'perp' else 'spot') + '.book_ticker',
                    event=verb, payload=[v.raw_symbol for v in legs])
    if exchange == 'kucoin':
        return dict(action=verb.upper(), channel='ticker', tradeType='FUTURES' if market == 'perp' else 'SPOT',
                    symbol=leg.raw_symbol)
    if exchange == 'mexc':
        if market == 'spot':
            return dict(method='SUBSCRIPTION' if subscribe else 'UNSUBSCRIPTION',
                        params=['spot@public.aggre.bookTicker.v3.api.pb@100ms@' + v.raw_symbol for v in legs])
        return dict(method=('sub' if subscribe else 'unsub') + '.depth.full',
                    param=dict(symbol=leg.raw_symbol, **({'limit': 5} if subscribe else {})))
    if exchange == 'hyper':
        return dict(method=verb, subscription=dict(type='bbo', coin=leg.raw_symbol))
    if exchange in LIGHTER_VENUES:
        if type(binding) is not int or binding < 0:
            raise ValueError('Lighter quote requires a verified market ID')
        return dict(type=verb, channel=f'ticker/{binding}')
    raise ValueError('independent quotes are not supported for this exchange')


def decode(group, raw):
    if isinstance(raw, bytes) and group == ('mexc', 'spot'):
        from executor.common.mexc_proto.PushDataV3ApiWrapper_pb2 import (
            PushDataV3ApiWrapper,
        )
        packet = PushDataV3ApiWrapper()
        packet.ParseFromString(raw)
        if not packet.HasField('publicAggreBookTicker'):
            return {}
        row = packet.publicAggreBookTicker
        return dict(s=packet.symbol, b=row.bidPrice, a=row.askPrice,
                    E=packet.sendTime, u=packet.sendTime)
    message = json.loads(raw)
    if not isinstance(message, dict):
        raise ValueError('invalid quote protocol message')
    if group[0] in BINANCE_STREAMS and 'stream' in message:
        message = message['data']
        if not isinstance(message, dict):
            raise ValueError('invalid combined quote')
    return message


def message_symbol(group, message):
    exchange, market = group
    if exchange == 'grvt' and message.get('stream') == 'v1.mini.s':
        return message['selector'].removesuffix('@200')
    if exchange in BINANCE_STREAMS or group == ('mexc', 'spot'):
        return message.get('s')
    if exchange == 'bybit':
        topic = message.get('topic', '')
        return topic.removeprefix('orderbook.1.') if isinstance(topic, str) and topic.startswith('orderbook.1.') else None
    if exchange in ('okx', 'bitget'):
        arg = message.get('arg')
        return arg.get('instId' if exchange == 'okx' else 'symbol') if isinstance(arg, dict) else None
    if exchange == 'gate':
        result = message.get('result')
        if isinstance(result, dict) and 's' in result:
            return result['s']
        payload = message.get('payload')
        return payload[0] if isinstance(payload, list) and len(payload) == 1 else None
    if exchange == 'kucoin':
        data = message.get('d')
        return data.get('s') if isinstance(data, dict) else None
    if exchange == 'mexc':
        return message.get('symbol')
    if exchange == 'hyper':
        data = message.get('data')
        if isinstance(data, dict):
            return data.get('coin') or (data.get('subscription') or {}).get('coin')
    if exchange in LIGHTER_VENUES:
        ticker = message.get('ticker')
        return canonical_symbol(group[1], ticker['s']) if isinstance(ticker, dict) and isinstance(ticker.get('s'), str) else None
    return None


def refused(group, message):
    return (message.get('event') == 'error' or message.get('success') is False
            or message.get('error') not in (None, False)
            or message.get('type') == 'error' or message.get('result') is False
            or message.get('channel') in ('error', 'rs.error')
            or group[0] in BINANCE_STREAMS and 'code' in message
            or group == ('mexc', 'spot') and message.get('code', 0) != 0)


def _grvt_mini(leg, data):
    # REST and WS publish the same ticker. Order updates at native precision.
    if data['instrument'] != leg.raw_symbol or not event_ms(data):
        raise ValueError('invalid GRVT quote')
    return decimal_field(data, 'best_bid_price'), decimal_field(data, 'best_ask_price'), int(data['event_time'])


def prices(leg, message, *, binding=None):
    """A complete BBO only; partial/depth deltas are never treated as snapshots."""
    exchange = leg.exchange
    if refused((exchange, leg.market), message):
        raise ValueError('quote subscription refused')
    if exchange == 'grvt' and message.get('stream') == 'v1.mini.s':
        if message['selector'] != leg.raw_symbol + '@200':
            raise ValueError('GRVT quote instrument mismatch')
        bid, ask, revision = _grvt_mini(leg, message['feed'])
        return bid, ask, revision // 1_000_000, revision
    if (exchange in BINANCE_STREAMS or exchange == 'mexc' and leg.market == 'spot') and message.get('s') == leg.raw_symbol:
        return message['b'], message['a'], message.get('E'), int(message['u'])
    if exchange == 'bybit' and message.get('topic') == 'orderbook.1.' + leg.raw_symbol:
        data = message['data']
        if message.get('type') != 'snapshot' or not isinstance(data, dict) or data.get('s') != leg.raw_symbol:
            raise ValueError('level-one quote requires a complete snapshot')
        return data['b'][0][0], data['a'][0][0], message['ts'], int(data['u'])
    arg = message.get('arg', {})
    if exchange == 'okx' and arg == dict(channel='bbo-tbt', instId=leg.raw_symbol) and 'data' in message:
        if message.get('action', 'snapshot') != 'snapshot' or len(message['data']) != 1:
            raise ValueError('BBO quote requires a complete snapshot')
        data = message['data'][0]
        return data['bids'][0][0], data['asks'][0][0], data['ts'], int(data['seqId'])
    if exchange == 'bitget' and isinstance(arg, dict) and arg.get('topic') == 'books1' and arg.get('symbol') == leg.raw_symbol and 'data' in message:
        expected = 'usdt-futures' if leg.market == 'perp' else 'spot'
        if arg.get('instType') != expected or message.get('action') != 'snapshot' or len(message['data']) != 1:
            raise ValueError('BBO quote requires a complete snapshot')
        data = message['data'][0]
        return data['b'][0][0], data['a'][0][0], data['ts'], int(data['seq'])
    if (exchange == 'gate' and message.get('event') == 'update'
            and message.get('channel') == ('futures' if leg.market == 'perp' else 'spot') + '.book_ticker'):
        data = message['result']
        if data.get('s') == leg.raw_symbol:
            return data['b'], data['a'], data['t'], int(data['u'])
    if exchange == 'kucoin' and message.get('T') == 'ticker.' + ('FUTURES' if leg.market == 'perp' else 'SPOT'):
        data = message['d']
        if data.get('s') == leg.raw_symbol:
            return data['b'], data['a'], float(message['P']) / 1e6, int(data['E'])
    if exchange == 'mexc' and message.get('channel') == 'push.depth.full' and message.get('symbol') == leg.raw_symbol:
        data = message['data']
        bids = [float(level[0]) for level in data['bids'] if float(level[1]) > 0]
        asks = [float(level[0]) for level in data['asks'] if float(level[1]) > 0]
        return max(bids), min(asks), message['ts'], int(data['version'])
    if exchange == 'hyper' and message.get('channel') == 'bbo':
        data = message['data']
        if data['coin'] == leg.raw_symbol:
            return data['bbo'][0]['px'], data['bbo'][1]['px'], data['time'], int(data['time'])
    if exchange in LIGHTER_VENUES and message.get('type') in ('subscribed/ticker', 'update/ticker'):
        data = message['ticker']
        if canonical_symbol(leg.market, data['s']) == canonical_symbol(leg.market, leg.raw_symbol):
            if message.get('channel') != f'ticker:{binding}':
                raise ValueError('Lighter quote market identity changed')
            return data['b']['price'], data['a']['price'], message['timestamp'], int(message['nonce'])
    return None


def confirmation(leg, settings, binding=None):
    """Public REST request and budget for this exact instrument."""
    exchange, market = leg.exchange, leg.market
    params, method, body, depth = {'symbol': leg.raw_symbol}, 'GET', None, 1
    if exchange in ('binance', 'aster'):
        base = getattr(settings, exchange + ('_rest_fut' if market == 'perp' else '_rest_spot'))
        version = 'v1' if (exchange, market) == ('binance', 'perp') else 'v3'
        url = base + ('/fapi/' if market == 'perp' else '/api/') + version + '/depth'
        depth = params['limit'] = 5
    elif exchange == 'binalpha':
        url, depth = BINANCE_ALPHA_DEPTH_URL, 5
        params['limit'] = depth
    elif exchange == 'bybit':
        url = settings.bybit_rest + '/v5/market/orderbook'
        params.update(category='linear' if market == 'perp' else 'spot', limit=1)
    elif exchange == 'okx':
        url, params = settings.okx_rest + '/api/v5/market/books', dict(instId=leg.raw_symbol, sz=1)
    elif exchange == 'gate':
        url = settings.gate_rest + ('/api/v4/futures/usdt/order_book' if market == 'perp' else '/api/v4/spot/order_book')
        params = dict(**({'contract': leg.raw_symbol} if market == 'perp' else {'currency_pair': leg.raw_symbol}), limit=1)
    elif exchange == 'bitget':
        url = settings.bitget_rest + '/api/v3/market/orderbook'
        params.update(category='USDT-FUTURES' if market == 'perp' else 'SPOT', limit=1)
    elif exchange == 'kucoin':
        base = settings.kucoin_rest_fut if market == 'perp' else settings.kucoin_rest_spot
        url = base + ('/api/v1/ticker' if market == 'perp' else '/api/v1/market/orderbook/level1')
    elif exchange == 'mexc':
        base = settings.mexc_rest_fut if market == 'perp' else settings.mexc_rest_spot
        url = base + ('/api/v1/contract/depth/' + leg.raw_symbol if market == 'perp' else '/api/v3/ticker/bookTicker')
        if market == 'perp':
            params = dict(limit=5)
    elif exchange == 'hyper':
        url, params, method, body = settings.hyper_rest + '/info', None, 'POST', dict(type='l2Book', coin=leg.raw_symbol)
    elif exchange in LIGHTER_VENUES:
        url, params = settings.lighter[exchange].rest + '/api/v1/orderBookOrders', dict(market_id=binding, limit=1)
    elif exchange == 'phemex':
        url = settings.phemex_rest + ('/md/v3/ticker/24hr' if market == 'perp' else '/md/spot/ticker/24hr')
    elif exchange == 'grvt':
        url, params, method, body = settings.grvt.market_api + '/mini', None, 'POST', dict(instrument=leg.raw_symbol)
    elif exchange == 'kraken':
        url, params = settings.kraken_rest + '/derivatives/api/v3/tickers/' + leg.raw_symbol, None
    else:
        raise ValueError('independent quote confirmation is not supported')
    budget = SNAPSHOT_BUDGETS.get((exchange, market)) or CONFIRMATION_BUDGETS[exchange]
    return dict(url=url, params=params, budget=budget, weight=budget.weight(depth), method=method, body=body)


async def fetch_confirmation(http, leg, settings, binding=None, *, on_request_started=None):
    request = confirmation(leg, settings, binding)
    method, body = request.pop('method'), request.pop('body')
    request.update(exchange=leg.exchange, market=leg.market, on_request_started=on_request_started)
    if method == 'POST':
        request.pop('params')
        return await http.post_json(**request, body=body)
    return await http.get_json(**request)


def confirmed_prices(leg, payload):
    exchange, market = leg.exchange, leg.market
    if exchange == 'grvt':
        return _grvt_mini(leg, payload['result'])
    if exchange in ('binance', 'aster'):
        return payload['bids'][0][0], payload['asks'][0][0], int(payload['lastUpdateId'])
    if exchange == 'binalpha':
        if payload['code'] != '000000':
            raise ValueError('Alpha quote confirmation refused')
        data = payload['data']
        return data['bids'][0][0], data['asks'][0][0], None
    if exchange == 'bybit':
        if payload['retCode'] != 0:
            raise ValueError('quote confirmation refused')
        return payload['result']['b'][0][0], payload['result']['a'][0][0], None
    if exchange in ('okx', 'bitget'):
        if str(payload['code']) != ('0' if exchange == 'okx' else '00000'):
            raise ValueError('quote confirmation refused')
        data = payload['data'][0] if exchange == 'okx' else payload['data']
        return ((data['bids'][0][0], data['asks'][0][0], None) if exchange == 'okx' else
                (data['b'][0][0], data['a'][0][0], None))
    if exchange == 'gate':
        bids, asks = payload['bids'][0], payload['asks'][0]
        return (bids['p'], asks['p'], None) if market == 'perp' else (bids[0], asks[0], None)
    if exchange == 'kucoin':
        if payload['code'] != '200000':
            raise ValueError('quote confirmation refused')
        data = payload['data']
        return data['bestBidPrice'] if market == 'perp' else data['bestBid'], data['bestAskPrice'] if market == 'perp' else data['bestAsk'], None
    if exchange == 'mexc':
        if market == 'spot':
            return payload['bidPrice'], payload['askPrice'], None
        if payload.get('success') is not True:
            raise ValueError('quote confirmation refused')
        return payload['data']['bids'][0][0], payload['data']['asks'][0][0], None
    if exchange == 'hyper':
        if payload['coin'] != leg.raw_symbol:
            raise ValueError('Hyperliquid quote market mismatch')
        return payload['levels'][0][0]['px'], payload['levels'][1][0]['px'], None
    if exchange in LIGHTER_VENUES:
        if payload['code'] != 200:
            raise ValueError('quote confirmation refused')
        return payload['bids'][0]['price'], payload['asks'][0]['price'], None
    if exchange == 'phemex':
        if payload.get('error') is not None or payload['result']['symbol'] != leg.raw_symbol:
            raise ValueError('quote confirmation refused')
        data = payload['result']
        # Phemex spot Ep uses the same fixed 1e8 scale as private execution.
        return ((data['bidRp'], data['askRp'], None) if market == 'perp' else
                (float(data['bidEp']) / 10**8, float(data['askEp']) / 10**8, None))
    if exchange == 'kraken':
        data = payload['ticker']
        if (payload.get('result') != 'success' or data['symbol'] != leg.raw_symbol
                or data['suspended'] is not False or data['postOnly'] is not False):
            raise ValueError('quote confirmation refused')
        return data['bid'], data['ask'], None
    raise ValueError('unsupported quote confirmation')
