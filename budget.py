"""Guard-owned admission of actual REST requests, before signing.

An exhausted budget refuses the request before dispatch so the caller can
retry with current prices.
Windows belong to an IP/account, never the whole installation. Venue policies
live here; routing, HTTP ownership and order retry semantics remain unchanged.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import time
from collections import deque
from collections.abc import Callable
from contextlib import contextmanager
from contextvars import Context, ContextVar
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from executor import grvt
from executor.adapters.dispatch import placement_budget
from executor.adapters.rest import HttpResult, NotSentError, venue_code
from executor.common.lighter import LIGHTER_DEPLOYMENTS
from executor.execution import RejectClass
from executor.protocol import GuardProtocolError, is_closing_portion, portion_orders

_WORK = ContextVar('guard_request_work', default='background')
_ADMISSION_DEADLINE: ContextVar[float | None] = ContextVar('guard_admission_deadline', default=None)
_CLOSE_ORDERS: ContextVar[dict | None] = ContextVar('guard_close_orders', default=None)


def _work_class(kind: str) -> str:
    if kind not in ('view', 'background', 'trade', 'protect'):
        raise ValueError('invalid request work class')
    return kind


def request_work(domain: str, method: str, payload) -> str:
    """Both transports give real risk reductions the same venue reserve."""
    if domain != "execution":
        return "trade" if (domain, method) == ("control", "create_grant") else "background"
    if method == "execution_fees":
        return "background"
    if method == "preview_balance":
        return "view"
    if method == "place_portion":
        try:
            closing = is_closing_portion(portion_orders(payload.get("orders")))
        except GuardProtocolError:
            return "trade"  # Normal validation returns the error without taking a close slot.
    elif method == "refresh_positions":
        # A refused stop-loss needs a new position cap before it can retry.
        closing = payload.get("protective") is True and payload.get("preserveOpen") is True
    else:
        closing = method == "preflight" and payload.get("phase") == "close"
    return "protect" if closing else "trade"


_RATE_LIMIT_CODES = {
    'binance': ('-1003', '-1015'),
    'aster': ('-1003', '-1015'),
    'bybit': ('10006', '10018'),
    'gate': ('TOO_MANY_REQUESTS',),
    'kucoin': ('429000', '1015'),
    'mexc': ('429', '-1015', '510'),
    'okx': ('50011', '50061'),
    'kraken': ('apiLimitExceeded',),
    'grvt': (str(grvt.RATE_LIMIT),),
}
_ACCOUNT_REQUESTS_PER_SEC = int(os.environ.get('EXECUTION_GUARD_ACCOUNT_REQUESTS_PER_SEC', '20'))
if _ACCOUNT_REQUESTS_PER_SEC < 1:
    raise ValueError('EXECUTION_GUARD_ACCOUNT_REQUESTS_PER_SEC must be positive')

_MEXC_CONTRACT_ORDERS = ('account', 'contract:orders', 1, 1.1, 1)

# Kraken Futures /derivatives costs against 500 per 10 s (futures-rate-limits).
# The guide says "clients" and apiLimitExceeded names the calling IP, so the
# budget is kept per IP. Charge the two unlisted key/market reads like
# other private reads. History has its own account pool.
KRAKEN_HISTORY_LIMIT = 100
KRAKEN_HISTORY_PERIOD_SEC = 600
_KRAKEN_COSTS = {
    ('POST', 'sendorder'): 10,
    ('POST', 'orders/status'): 1,
    ('GET', 'accounts'): 2,
    ('GET', 'fills'): 2,
    ('GET', 'openorders'): 2,
    ('GET', 'openpositions'): 2,
    ('GET', '/api/auth/v1/api-keys/v3/check'): 2,
    ('GET', 'trading/instruments'): 2,
    ('GET', 'leveragepreferences'): 2,
    ('PUT', 'leveragepreferences'): 10,
    # The keep-warm ping: a public charts read outside the derivatives budget.
    ('GET', '/api/charts/v1/'): 0,
}

# KuCoin VIP0 pools per 30 s: private ones per UID, Public per IP
# (rate-limit-rule-classic).
_KUCOIN_POOLS = {'spot': ('account', 4000), 'futures': ('account', 2000), 'management': ('account', 2000),
                 'public': ('ip', 2000)}
# (host, method, route) -> (pool, weight) from each endpoint's documented
# api-rate-limit-pool/weight; '{}' is one id segment.
_KUCOIN_ROUTES = {
    ('futures', 'GET', '/api/v2/position'): ('futures', 2),
    ('futures', 'GET', '/api/v2/getCrossUserLeverage'): ('futures', 2),
    ('futures', 'POST', '/api/v2/changeCrossUserLeverage'): ('futures', 2),
    ('futures', 'GET', '/api/v2/position/getMarginMode'): ('futures', 2),
    ('futures', 'POST', '/api/v2/position/changeMarginMode'): ('futures', 2),
    ('futures', 'POST', '/api/v1/orders'): ('futures', 2),
    ('futures', 'GET', '/api/v1/orders/{}'): ('futures', 5),
    ('futures', 'GET', '/api/v1/orders/byClientOid'): ('futures', 5),
    ('futures', 'GET', '/api/v1/fills'): ('futures', 5),
    ('futures', 'GET', '/api/v1/recentFills'): ('futures', 3),
    ('futures', 'GET', '/api/v1/account-overview'): ('futures', 5),
    ('futures', 'POST', '/api/v1/bullet-private'): ('futures', 10),
    ('spot', 'POST', '/api/v1/hf/orders/sync'): ('spot', 1),
    ('spot', 'GET', '/api/v1/hf/orders/{}'): ('spot', 2),
    ('spot', 'GET', '/api/v1/hf/orders/client-order/{}'): ('spot', 2),
    ('spot', 'GET', '/api/v1/hf/fills'): ('spot', 2),
    ('spot', 'POST', '/api/v1/bullet-private'): ('spot', 10),
    ('spot', 'GET', '/api/v1/accounts'): ('management', 5),
    ('spot', 'GET', '/api/v1/user/api-key'): ('management', 20),
    # Public reads through the adapter's own client (probes, catalog
    # replays); the shared catalogs are paced by SnapshotBudget.
    ('futures', 'GET', '/api/v1/timestamp'): ('public', 2),
    ('futures', 'GET', '/api/v1/ticker'): ('public', 2),
    ('futures', 'GET', '/api/v1/contracts/active'): ('public', 3),
    ('spot', 'GET', '/api/v1/timestamp'): ('public', 3),
    ('spot', 'GET', '/api/v1/market/orderbook/level1'): ('public', 2),
    ('spot', 'GET', '/api/v2/symbols'): ('public', 4),
}

_KUCOIN_PLACEMENT = {
    'spot': _KUCOIN_ROUTES['spot', 'POST', '/api/v1/hf/orders/sync'][1],
    'futures': _KUCOIN_ROUTES['futures', 'POST', '/api/v1/orders'][1],
}

# Lighter quotas are shared by an L1 owner within one venue, across keys,
# accounts and routes.
_LIGHTER_REST_WEIGHT = {
    'sendTx': 6, 'sendTxBatch': 6, 'nextNonce': 6,
    'publicPools': 50, 'txFromL1TxHash': 50,
    'accountInactiveOrders': 100, 'accountActiveOrders': 100, 'accountOrders': 100,
    'deposit/latest': 100, 'exchangeMetrics': 120, 'apikeys': 150,
    'trades': 200, 'transferFeeInfo': 500, 'recentTrades': 600,
    'changeAccountTier': 3000, 'setAccountMetadata': 3000, 'notification/ack': 3000,
    'createIntentAddress': 3000, 'fastwithdraw': 3000, 'tokens/create': 23000,
}
_LIGHTER_POLICIES = {exchange.lower(): config for exchange, config in LIGHTER_DEPLOYMENTS.items()}
_LIGHTER_WEIGHTS = {exchange: _LIGHTER_REST_WEIGHT | config.get('rest_weights', {})
                    for exchange, config in _LIGHTER_POLICIES.items()}
_LIGHTER_QUOTA_TX_TYPES = frozenset((14, 16, 17, 28))
_LIGHTER_FREE_TX_SEC = 15.0


@dataclass
class _LighterOwner:
    tier: str
    stake: int
    # Unknown stays unknown: neither the documented initial grant nor trading
    # volume is evidence of the server's current remaining quota.
    quota_remaining: int | None = None
    free_at: float = 0.0


def _lighter_weight(exchange: str, path: str) -> int:
    name = path.removeprefix('/api/v1/')
    return _LIGHTER_WEIGHTS[exchange].get(name, 3000 if name.startswith(('tokens/', 'referral/')) else 300)


def _lighter_quota_cost(path: str, data: dict) -> int:
    if path.endswith('/sendTx'):
        # Missing logical metadata must not make a write free. The adapter
        # supplies tx_type before signing; unknown writes cost one quota.
        value = data.get('tx_type')
        if isinstance(value, bool):
            return 1
        try:
            kind = int(value)
        except (TypeError, ValueError):
            return 1
        return int(kind in _LIGHTER_QUOTA_TX_TYPES)
    if path.endswith('/sendTxBatch'):
        kinds = data.get('tx_types')
        if isinstance(kinds, str):
            try:
                kinds = json.loads(kinds)
            except ValueError:
                kinds = None
        if not isinstance(kinds, list) or not kinds:
            raise NotSentError('Lighter batch transaction types are required')
        try:
            return sum(int(kind) in _LIGHTER_QUOTA_TX_TYPES for kind in kinds)
        except (TypeError, ValueError):
            raise NotSentError('Lighter batch transaction types are invalid') from None
    return 0


def _fraction(name: str, default: float) -> float:
    value = float(os.environ.get(name, default))
    if not math.isfinite(value) or not 0 < value < 1:
        raise ValueError(f'{name} must be between zero and one')
    return value


@dataclass(eq=False)
class _Window:
    period: float
    entries: deque = field(default_factory=deque)
    used: float = 0
    held: int = 0
    capacity: float = 0
    trade_blocked_until: float = 0
    next_view: float = 0

    def prune(self, now: float) -> None:
        while self.entries and self.entries[0][0] <= now - self.period:
            self.used -= self.entries.popleft()[1]

    def delay(self, now: float, cost: float, capacity: float) -> float:
        self.prune(now)
        excess = self.used + self.held + cost - capacity
        if excess <= 0:
            return 0
        for stamp, weight in self.entries:
            excess -= weight
            if excess <= 0:
                return max(0, stamp + self.period - now)
        return self.period


def _request_limits(exchange: str, method: str, parts, params: dict, body,
                    *, lighter: _LighterOwner | None = None):
    """(scope, group, capacity, seconds, cost[, placement weight]).

    Only pools shared by prerequisites and placement carry a placement
    weight. Independent quotas are always checked at the actual request.
    """
    if parts.scheme in ('ws', 'wss'):
        # Connection attempts have independent IP quotas, not REST request weights.
        # Published in the venues' WS connection/rate-limit documentation.
        if exchange == 'bybit':
            yield 'ip', 'ws:connect', 500, 300, 1
        elif exchange == 'okx':
            yield 'ip', 'ws:connect', 3, 1, 1
        elif exchange == 'hyper':
            yield 'ip', 'ws:connect', 30, 60, 1
        elif exchange == 'grvt':
            # A private connection subscribes once to order, fill and position.
            yield 'owner', 'ws:subscriptions', 30, 60, 3
        elif exchange in _LIGHTER_POLICIES:
            yield 'ip', 'ws:connect', 255, 60, 1
        return
    path = parts.path
    data = body if isinstance(body, dict) else params
    if config := _LIGHTER_POLICIES.get(exchange):
        # Bootstrap reads have no verified owner yet, so they share a finite
        # Standard allowance on the actual route. Binding never grants an IP
        # its users' premium allowances.
        scope = 'owner' if lighter is not None else 'ip'
        tier = lighter.tier if lighter is not None else 'standard'
        weight = _lighter_weight(exchange, path)
        if tier == 'standard':
            yield scope, 'requests', 60, 60, 1, 1
            # Standard is unweighted, except for endpoints whose premium
            # weighted allowance would be stricter than sixty calls.
            maximum = 24000 // weight
            if maximum < 60:
                yield scope, ('rest', path), maximum, 60, 1
        elif path.endswith(('/sendTx', '/sendTxBatch')):
            limit = config['plus_send_budget']
            if tier == 'premium':
                limit = next(limit for minimum, limit in reversed(config['premium_send_by_stake'])
                             if lighter.stake >= minimum)
            yield scope, 'send', limit, 60, 1
        else:
            yield scope, 'rest:weight', config['plus_rest_budget'] if tier == 'plus' else 24000, 60, weight
    elif exchange in ('binance', 'aster'):
        futures = path.startswith('/fapi/')
        market = 'perp' if futures else 'spot'
        weight = 1
        if method == 'GET':
            weight = {
                'account': 20 if not futures else 5,
                'accountConfig': 5,
                'balance': 5,
                'positionRisk': 5,
                'positionSide/dual': 30,
                'multiAssetsMargin': 30,
                'exchangeInfo': 1 if futures else 20,
                'apiRestrictions': 10,
                'myTrades': 20,
                'userTrades': 5,
                'order': 1 if futures else 4,
            }.get('positionSide/dual' if path.endswith('/positionSide/dual') else path.rsplit('/', 1)[-1], 1)
        # Spot /sapi IP/account headers have an independent quota from /api.
        if path.startswith('/sapi/'):
            yield 'ip', 'sapi', 12000, 60, weight
        else:
            if not (futures and method == 'POST' and path.endswith('/order')):
                yield 'ip', market, 2400 if futures else 6000, 60, weight, 0 if futures else 1
        if method == 'POST' and path.endswith('/order'):
            yield 'account', market + ':orders', 300 if futures else 50, 10, 1
            if futures:
                yield 'account', 'perp:orders:minute', 1200, 60, 1
    elif exchange == 'binalpha':
        # Browser-session endpoints publish no stable trading quota. Apply the
        # configurable local account ceiling to ALL calls, including orders.
        yield 'account', 'session', _ACCOUNT_REQUESTS_PER_SEC, 1, 1, 1
        if _WORK.get() == 'view':
            # An open panel must not keep an unpublished limit busy.
            yield 'account', 'view', 6, 60, 1
    elif exchange == 'hyper':
        kind = data.get('type')
        if path == '/info':
            light = {'l2Book', 'allMids', 'clearinghouseState', 'orderStatus',
                     'spotClearinghouseState', 'exchangeStatus'}
            weight = 2 if kind in light else 60 if kind == 'userRole' else 20
            # Account history reads add one weight per 20 rows (at most 2000).
            if kind in ('historicalOrders', 'userFills', 'userFillsByTime'):
                weight += 100
        else:
            count = len(data.get('orders', data.get('cancels', [])))
            weight = 1 + count // 40
        yield 'ip', 'requests', 1200, 60, weight, 1
    elif exchange == 'bybit':
        yield 'ip', 'requests', 600, 5, 1, 1
        if not path.startswith('/v5/market/'):
            limit = 10 if method == 'POST' else 50
            yield 'account', (method, path), limit, 1, 1
    elif exchange == 'phemex':
        yield 'ip', 'requests', 5000, 300, 1, 1
        if path.startswith('/public/'):
            return  # The per-user groups meter authenticated calls.
        group = 'contract' if path.startswith(('/g-', '/accounts/', '/positions/', '/orders')) else (
            'spot' if path.startswith('/spot/orders') else 'other')
        weight = 25 if path.endswith('/positions') else 2 if group == 'spot' and method == 'DELETE' else 1
        yield 'account', group, 100 if group == 'other' else 500, 60, weight, 0 if group == 'other' else 1
    elif exchange == 'grvt':
        # GRVT tier 1 limits are shared by every sub-account of the funding account.
        if path == '/auth/api_key/login':
            yield 'ip', 'verification', 25, 10, 1
        elif path == '/full/v1/create_order':
            yield 'owner', ('orders', data['order']['legs'][0]['instrument']), 260, 10, 1
        elif path == '/full/v1/order':
            yield 'owner', 'order', 50, 10, 1
        else:
            yield 'owner', 'other', 25, 10, 1
    elif exchange == 'kraken':
        if method == 'GET' and path in ('/api/history/v3/executions', '/api/history/v3/orders'):
            yield 'account', 'history', KRAKEN_HISTORY_LIMIT, KRAKEN_HISTORY_PERIOD_SEC, 1
            return
        cost = _KRAKEN_COSTS.get((method, path.removeprefix('/derivatives/api/v3/')))
        if cost is None or 'lastFillTime' in data:
            raise NotSentError(f'kraken {method} {path} has no request policy')
        yield 'ip', 'derivatives', 500, 10, cost, _KRAKEN_COSTS['POST', 'sendorder']
    elif exchange == 'mexc':
        # Spot and contract endpoint families have separate limits.
        contract = path.startswith('/api/v1/')
        if path.endswith('/api/v1/private/order/submit'):
            # Retain the existing, probe-established contract submission ceiling,
            # centrally and without sleeping in an adapter holding an old price.
            yield _MEXC_CONTRACT_ORDERS
        elif contract:
            group = path
            for prefix in ('/api/v1/private/order/get/', '/api/v1/private/order/external/'):
                if path.startswith(prefix):
                    group = prefix.rstrip('/')
            yield 'account' if '/private/' in path else 'ip', (method, group), 20, 2, 1
        else:
            public = path.endswith(('/exchangeInfo', '/time'))
            weight = 1 if path.endswith('/time') else 10
            yield 'ip' if public else 'account', 'spot:weight', 300 if public else 500, 10, weight, 0 if public else 10
            if path.endswith('/order') and method in ('POST', 'DELETE'):
                yield 'account', 'spot:orders', 12, 1, 1
    elif exchange == 'bitget':
        yield 'ip', 'requests', 6000, 60, 1, 1
        public = '/market/' in path or '/public/' in path
        # UTA grants 20 reads/s per UID for this endpoint. Keep the normal
        # protection reserve and the separate order and account settings limits.
        limit = (20 if public or (method == 'GET' and path == '/api/v3/position/current-position') else
                 5 if path.endswith(('/settings', '/set-position-mode', '/set-hold-mode')) else 10)
        yield 'ip' if public else 'account', (method, path), limit, 1, 1
    elif exchange == 'okx':
        public = '/public/' in path or '/market/' in path
        limit = (60 if path.endswith('/order') else
                 5 if path.endswith(('/config', '/set-position-mode')) else
                 20 if public or path == '/api/v5/account/leverage-info' else 10)
        yield 'ip' if public else 'account', (method, path), limit, 2, 1
    elif exchange == 'gate':
        public = '/currency_pairs/' in path or '/contracts/' in path
        yield 'ip' if public else 'account', 'requests', 900, 1, 1, 0 if public else 1
        if public:
            return
        product, orders, suffix = path.partition('/orders')
        spot = product == '/api/v4/spot'
        perpetual = product.startswith('/api/v4/futures/')
        if orders and (spot or perpetual) and (not suffix or suffix.startswith('/')):
            if (method == 'POST' and not suffix) or (method in ('PUT', 'PATCH') and suffix):
                # Gate shares placement and amendment. Spot adds the market to
                # the UID scope, whereas perpetuals share it across contracts.
                if spot:
                    pair = data.get('currency_pair') or params.get('currency_pair')
                    if not isinstance(pair, str) or not pair:
                        raise NotSentError('Gate spot order requires a currency pair')
                    yield 'account', ('spot:order-write', pair.upper()), 10, 1, 1
                else:
                    yield 'account', ('perp:order-write',), 100, 1, 1
                return
            if method == 'DELETE':
                yield 'account', ('spot:cancel' if spot else 'perp:cancel',), 200, 1, 1
                return
        group = product + orders if suffix.startswith('/') else path
        yield 'account', (method, group), 200, 1, 1
    elif exchange == 'kucoin':
        host = 'futures' if 'futures' in parts.netloc else 'spot'
        route = (_KUCOIN_ROUTES.get((host, method, path))
                 or _KUCOIN_ROUTES.get((host, method, path.rsplit('/', 1)[0] + '/{}')))
        if route is None:
            raise NotSentError(f'kucoin {method} {path} has no request policy')
        pool, weight = route
        scope, quota = _KUCOIN_POOLS[pool]
        yield scope, pool, quota, 30, weight, _KUCOIN_PLACEMENT.get(pool, 0)
    else:
        # A venue nobody described is not a venue without limits.
        raise NotSentError(f'{exchange} has no request policy')


class VenueBudget:
    def __init__(self, *, clock: Callable[[], float] = time.monotonic,
                 background_fraction: float | None = None, protection_reserve: float | None = None,
                 request_limits=None):
        self._clock = clock
        self.background_fraction = (_fraction('EXECUTION_GUARD_BACKGROUND_BUDGET_FRACTION', .25)
                                    if background_fraction is None else background_fraction)
        self.protection_reserve = (_fraction('EXECUTION_GUARD_PROTECTION_RESERVE_FRACTION', .25)
                                   if protection_reserve is None else protection_reserve)
        if not 0 < self.background_fraction <= 1 - self.protection_reserve < 1:
            raise ValueError('invalid Guard request budget fractions')
        # A number on a screen takes the least, and stops first when a window fills.
        self._fractions = {'protect': 1, 'trade': 1 - self.protection_reserve,
                           'background': self.background_fraction, 'view': self.background_fraction / 2}
        self._windows: dict[tuple, _Window] = {}
        self._cooldowns: dict[tuple, float] = {}
        self._account_owners: dict[tuple[str, str], str] = {}
        self._lighter_owners: dict[tuple[str, str], _LighterOwner] = {}
        self._request_limits = request_limits or {}
        self._swept_at = clock()

    def _limits(self, exchange, method, parts, params, body, profile):
        # The local background ceiling applies to every venue.
        if parts.scheme not in ('ws', 'wss') and _WORK.get() == 'background':
            yield 'account', 'background', _ACCOUNT_REQUESTS_PER_SEC, 1, 1
        if policy := self._request_limits.get(exchange):
            yield from policy(method, parts, body if isinstance(body, dict) else params)
        else:
            yield from _request_limits(exchange, method, parts, params, body, lighter=profile)

    def defer(self, key: tuple, seconds: float) -> None:
        self._cooldowns[key] = max(self._cooldowns.get(key, 0), self._clock() + seconds)

    @staticmethod
    def context(kind: str) -> Context:
        """A fresh task context of one work class, without command or deadline
        state, for a task that serves something other than whoever started it."""
        context = Context()
        context.run(_WORK.set, _work_class(kind))
        return context

    @staticmethod
    def cache_context() -> Context:
        """Keep the close reserve for a shared load, without command or deadline state."""
        return VenueBudget.context('protect' if _WORK.get() == 'protect' else 'background')

    def bind_account(self, account_id: str, exchange: str, owner: str,
                     *, tier: str | None = None, stake: int = 0) -> None:
        """Attach a verified account to the owner's shared allowance.

        The verifier owns the proof. Refreshing it changes the owner's policy,
        never creates a new window or replenishes observed volume quota.
        """
        if not isinstance(owner, str) or not owner.strip() or len(owner) > 128:
            raise ValueError('invalid allowance owner')
        if exchange == 'grvt':
            self._account_owners[exchange, account_id] = owner.lower()
            return
        if exchange not in _LIGHTER_POLICIES:
            raise ValueError('no owner-scoped policy for this exchange')
        if tier not in ('standard', 'plus', 'premium'):
            raise ValueError('invalid Lighter account tier')
        if type(stake) is not int or stake < 0:
            raise ValueError('invalid Lighter stake')
        owner = owner.strip().lower()
        profile = self._lighter_owners.get((exchange, owner))
        if profile is None:
            profile = self._lighter_owners[exchange, owner] = _LighterOwner(tier, stake)
        else:
            profile.tier, profile.stake = tier, stake
        key = exchange, account_id
        if key not in self._account_owners:
            # Include this account's admitted bootstrap calls in a subsequent
            # Standard owner window, without charging other bootstrap users.
            bootstrap = self._windows.pop((exchange, 'account', account_id, 'bootstrap'), None)
            if bootstrap is not None:
                bootstrap.prune(self._clock())
                window = self._windows.setdefault((exchange, 'owner', owner, 'requests'), _Window(60))
                window.prune(self._clock())
                window.entries = deque(sorted((*window.entries, *bootstrap.entries)))
                window.used += bootstrap.used
        self._account_owners[key] = owner

    def _lighter_profile(self, account_id: str, exchange: str) -> _LighterOwner | None:
        owner = self._account_owners.get((exchange, account_id))
        return self._lighter_owners.get((exchange, owner)) if owner is not None else None

    def _owner(self, account_id: str, exchange: str, egress_id: str, scope: str) -> str:
        if scope == 'ip':
            return egress_id
        if scope == 'owner':
            return self._account_owners[exchange, account_id]
        return account_id

    @staticmethod
    def _quota_plan(profile: _LighterOwner | None, path: str, data: dict,
                    now: float, kind: str) -> tuple[int | None, float, float] | None:
        if profile is None or profile.tier == 'standard' or profile.quota_remaining is None:
            return None
        cost = _lighter_quota_cost(path, data)
        if cost == 0:
            return None
        reserve = 0 if kind == 'protect' else 1
        if profile.quota_remaining >= cost + reserve:
            return profile.quota_remaining - cost, profile.free_at, 0.0
        # Only a single SendTx is documented as free. A normal entry cannot
        # spend that path at zero stock and strand its own close for 15s.
        free = (path.endswith('/sendTx') and cost == 1
                and (kind == 'protect' or profile.quota_remaining > 0))
        if free and now >= profile.free_at:
            return profile.quota_remaining, now + _LIGHTER_FREE_TX_SEC, 0.0
        return profile.quota_remaining, profile.free_at, max(
            profile.free_at - now, _LIGHTER_FREE_TX_SEC if not free else 0.0,
        )

    @staticmethod
    @contextmanager
    def work(kind: str):
        """The class of every request made inside: what the engine asks for
        serves a deal (`trade`, a close `protect`); a number only shown to the
        user is `view`; anything else, including a key check a user asks for,
        is `background`."""
        token = _WORK.set(_work_class(kind))
        try:
            yield
        finally:
            _WORK.reset(token)

    @staticmethod
    def current_work() -> str:
        return _WORK.get()

    @staticmethod
    @contextmanager
    def closing_orders(accounts):
        """Keep room for each leg's write while its prerequisites run.

        Both preparation and dispatch may run in child tasks. Only this
        portion owns the holds, including when two legs share an account.
        """
        orders = {}
        for account in accounts:
            orders.setdefault(account, []).append({})
        token = _CLOSE_ORDERS.set(orders)
        try:
            yield
        finally:
            _CLOSE_ORDERS.reset(token)
            for legs in orders.values():
                for leg in legs:
                    for window, weight in leg.items():
                        window.held -= weight
            orders.clear()

    def mexc_contract_order_delay(self, account_id: str) -> float:
        """Current entry wait; observing the window never spends a submission.

        This is a scheduling hint, not a reservation. Actual HTTP admission
        still owns the limit when another deal uses the same account.
        """
        now = self._clock()
        scope, group, limit, _, cost = _MEXC_CONTRACT_ORDERS
        key = 'mexc', scope, account_id, group
        window = self._windows.get(key)
        capacity = max(cost, math.floor(limit * (1 - self.protection_reserve)))
        return max(0.0, self._cooldowns.get(key, 0) - now,
                   window.delay(now, cost, capacity) if window is not None else 0.0)

    @staticmethod
    @contextmanager
    def wait_for_capacity(deadline: float | None):
        """Read-only key verification may await admission before signing.

        The caller bounds this scope with its verification deadline. Ordinary
        orders retain immediate refusal and never enter a network queue.
        """
        token = _ADMISSION_DEADLINE.set(deadline)
        try:
            yield
        finally:
            _ADMISSION_DEADLINE.reset(token)

    async def admit(self, account_id: str, exchange: str, egress_id: str,
                    method: str, url: str, params: dict | None = None, body=None, *,
                    owner_write: str | None = None) -> None:
        self._admit(account_id, exchange, egress_id, method, url, params, body, owner_write=owner_write)

    def _admit(self, account_id: str, exchange: str, egress_id: str,
               method: str, url: str, params: dict | None, body, *,
               owner_write: str | None = None, reservations: list | None = None) -> None:
        now = self._clock()
        kind = _WORK.get()
        fraction = self._fractions[kind]
        profile = self._lighter_profile(account_id, exchange)
        parts = urlsplit(url)
        orders = _CLOSE_ORDERS.get() if kind == 'protect' else None
        legs = orders.get(account_id) if orders else None
        if legs and method in ('POST', 'PUT') and placement_budget() is not None:
            # Convert the hold to the actual request atomically. All the
            # endpoint limits, pauses and the current IP still have to pass.
            for window, weight in legs.pop().items():
                window.held -= weight
            legs = None
        limits = self._limits(exchange, method.upper(), parts, params or {}, body, profile)
        quota = (self._quota_plan(profile, parts.path,
                                  body if isinstance(body, dict) else params or {}, now, kind)
                 if exchange in _LIGHTER_POLICIES and parts.scheme not in ('ws', 'wss') else None)
        # A refusal names what holds it longest: a venue's ban of this IP, an
        # owner's write pause, a Lighter quota, a full request window or a
        # venue's pause of that window after its rate-limit answer.
        delay = max(0.0, self._cooldowns.get((exchange, 'ip', egress_id, ('ban', parts.netloc)), 0) - now)
        refused, full = {'reason': 'ban'}, None
        if owner_write is not None and (wait := self._cooldowns.get(
                (exchange, 'owner', owner_write, 'write'), 0) - now) > delay:
            delay, refused = wait, {'reason': 'owner_write'}
        if quota is not None and quota[2] > delay:
            delay, refused = quota[2], {'reason': 'quota'}
        pending = []
        for scope, group, limit, period, cost, *placement in limits:
            owner = self._owner(account_id, exchange, egress_id, scope)
            key = exchange, scope, owner, group
            window = self._windows.get(key)
            if window is None:
                window = _Window(period)
            # Closing can need cold public metadata as well as private reads.
            # Only a local ceiling of one work class has no other caller.
            share = 1 if group == kind else fraction
            capacity = max(cost, math.floor(limit * share))
            weight = placement[0] if placement and legs and window not in legs[0] else 0
            hold = weight * len(legs) if weight else 0
            window_delay = window.delay(now, cost + hold, capacity)
            if kind == 'view':
                # Spread over the window: a burst would leave the rest of it blind.
                window_delay = max(window_delay, window.next_view - now)
            if window_delay > 0 and scope == 'ip' and kind == 'trade':
                # Discrete request weights can exhaust the trade share below its exact fraction.
                window.trade_blocked_until = max(window.trade_blocked_until, now + window_delay)
            if window_delay > delay:
                delay, refused = window_delay, {'reason': 'window', 'scope': scope, 'group': group,
                                                'used': window.used, 'capacity': capacity}
                full = key
                if window.held or hold:
                    refused.update(held=window.held, placement=hold)
            if (pause := self._cooldowns.get(key, 0) - now) > delay:
                delay, refused, full = pause, {'reason': 'venue_pause', 'scope': scope, 'group': group}, None
            pending.append((key, window, cost, limit, weight, capacity))
        if delay > 0:
            raise NotSentError('exchange request budget is exhausted', reject_class=RejectClass.RATE_LIMIT,
                               retry_after_sec=delay, budget={'work': kind, **refused}, window=full)
        # Spend every applicable budget atomically, after all checks succeeded.
        for key, window, cost, limit, weight, capacity in pending:
            self._windows[key] = window
            if kind == 'view':
                window.next_view = now + window.period * cost / capacity
            entry = (now, cost)
            window.entries.append(entry)
            window.used += cost
            window.capacity = limit
            if weight:
                for leg in legs:
                    leg[window] = weight
                    window.held += weight
            if reservations is not None:
                reservations.append((window, entry))
        if quota is not None:
            profile.quota_remaining, profile.free_at = quota[:2]
        if exchange in _LIGHTER_POLICIES and parts.scheme not in ('ws', 'wss'):
            # Keep the unweighted history while on a paid tier as well: a
            # downgrade does not erase the preceding minute's requests.
            if profile is None or profile.tier != 'standard':
                scope = 'account' if profile is None else 'owner'
                owner = self._owner(account_id, exchange, egress_id, scope)
                group = 'bootstrap' if profile is None else 'requests'
                window = self._windows.setdefault((exchange, scope, owner, group), _Window(60))
                window.prune(now)
                window.entries.append((now, 1))
                window.used += 1
        if now - self._swept_at >= 300:
            for key, window in list(self._windows.items()):
                window.prune(now)
                if not window.entries and not window.held:
                    del self._windows[key]
            self._cooldowns = {key: until for key, until in self._cooldowns.items() if until > now}
            self._swept_at = now

    def ip_loads(self) -> dict[tuple[str, str], float]:
        """One snapshot of actual IP pressure; account quotas cannot be fixed by moving IPs."""
        now = self._clock()
        loads: dict[tuple[str, str], float] = {}
        for (exchange, scope, owner, _), window in self._windows.items():
            if scope == 'ip' and window.capacity:
                window.prune(now)
                key = exchange, owner
                pressure = (window.used + window.held) / window.capacity
                if window.trade_blocked_until > now:
                    pressure = max(pressure, 1 - self.protection_reserve)
                loads[key] = max(loads.get(key, 0), pressure)
        for (exchange, scope, owner, _), until in self._cooldowns.items():
            if scope == 'ip' and until > now:
                loads[exchange, owner] = float('inf')
        return loads

    def observe(self, account_id: str, exchange: str, egress_id: str, method: str, url: str,
                result: HttpResult, params: dict | None = None, request_body=None) -> None:
        profile = self._lighter_profile(account_id, exchange)
        parts = urlsplit(url)
        body = result.body if isinstance(result.body, dict) else {}
        if (profile is not None and profile.tier != 'standard'
                and parts.path.endswith(('/sendTx', '/sendTxBatch'))):
            accepted = result.status == 200 and body.get('code') == 200
            remaining = body.get('volume_quota_remaining')
            if accepted and type(remaining) is int and remaining >= 0:
                first = profile.quota_remaining is None
                profile.quota_remaining = remaining
                if first or remaining == 0:
                    profile.free_at = max(profile.free_at, self._clock() + _LIGHTER_FREE_TX_SEC)
            elif not accepted and 'volume quota' in str(body).lower().replace('_', ' '):
                profile.quota_remaining = 0
                profile.free_at = self._clock() + _LIGHTER_FREE_TX_SEC
                return  # Quota never pauses reads, ordinary cancels or margin setup.
        lighter_firewall = exchange in _LIGHTER_POLICIES and result.status == 405
        if parts.scheme in ('ws', 'wss') and result.status != 418 and not lighter_firewall:
            if result.status == 429:
                for scope, group, _, period, _ in self._limits(exchange, method, parts, {}, {}, profile):
                    key = exchange, scope, self._owner(account_id, exchange, egress_id, scope), group
                    wait = result.retry_after_sec if result.retry_after_sec is not None else period
                    self.defer(key, wait)
            return  # a refused handshake pauses connection attempts, never REST requests
        code = venue_code(body)
        if exchange == 'okx':
            rows = body.get('data')
            if isinstance(rows, list) and rows and isinstance(rows[0], dict):
                if str(rows[0].get('sCode') or '0') != '0':
                    code = rows[0]['sCode']
        code = str(code)
        if exchange == 'grvt' and result.status == 429 and code == str(grvt.MAX_OPEN_ORDERS_EXCEEDED):
            return  # The account's open order count does not exhaust its owner's request budget.
        limited = result.status in (418, 429) or lighter_firewall or code in _RATE_LIMIT_CODES.get(exchange, ())
        bybit_ip = exchange == 'bybit' and result.status == 403 and (
            'access too frequent' in str(body).lower())
        if not limited and not bybit_ip:
            return
        # 418 is how a venue bans an IP, whichever venue it is.
        ip_limit = (result.status == 418 or lighter_firewall or exchange == 'hyper' or bybit_ip
                    or exchange == 'bybit' and code == '10018'
                    or exchange in ('binance', 'aster') and code != '-1015')
        if ip_limit:
            # An IP ban also rejects zero-weight endpoints (e.g. a futures
            # order). It belongs to this venue host and route, not one quota.
            wait = result.retry_after_sec if result.retry_after_sec is not None else (
                600 if bybit_ip else 60)
            self.defer((exchange, 'ip', egress_id, ('ban', parts.netloc)), wait)
            return
        rules = list(self._limits(exchange, method, parts, params or {}, request_body, profile))
        venue_rules = [rule for rule in rules if rule[1] != 'background']
        scope = ('ip' if venue_rules and all(rule[0] == 'ip' for rule in venue_rules)
                 else 'owner' if any(rule[0] == 'owner' for rule in venue_rules) else 'account')
        owner = self._owner(account_id, exchange, egress_id, scope)
        limits = [rule for rule in rules if rule[0] == scope]
        # An endpoint/account refusal must not pause unrelated accounts/IPs or
        # a separate cancellation quota. Prefer its venue group over the local cap.
        venue = [rule for rule in limits if rule[1] != 'background']
        if venue:
            limits = venue
        endpoint = [rule for rule in limits if isinstance(rule[1], tuple)]
        if endpoint:
            limits = endpoint
        for _, group, _, period, *_ in limits:
            wait = result.retry_after_sec if result.retry_after_sec is not None else period
            key = exchange, scope, owner, group
            self.defer(key, wait)


@dataclass(frozen=True)
class Meter:
    """The budget as one account's requests through one egress meet it.

    Every venue client is built with one: there is no client that sends
    without admission.
    """
    budget: VenueBudget
    account_id: str
    exchange: str
    egress_id: str

    def bind_owner(self, owner: str, *, tier: str | None = None, stake: int = 0) -> None:
        self.budget.bind_account(self.account_id, self.exchange, owner, tier=tier, stake=stake)

    def defer_owner_writes(self, owner: str, seconds: float) -> None:
        self.budget.defer((self.exchange, 'owner', owner, 'write'), seconds)

    async def admit(self, method: str, url: str, params: dict | None = None, body=None, *,
                    owner_write: str | None = None) -> None:
        while True:
            try:
                await self.budget.admit(self.account_id, self.exchange, self.egress_id, method, url, params, body,
                                        owner_write=owner_write)
                return
            except NotSentError as exc:
                delay = exc.retry_after_sec
                deadline = _ADMISSION_DEADLINE.get()
                if (deadline is None or exc.reject_class is not RejectClass.RATE_LIMIT
                        or delay is None or not math.isfinite(delay) or delay <= 0
                        or asyncio.get_running_loop().time() + delay >= deadline):
                    raise
                await asyncio.sleep(delay)

    def observe(self, method: str, url: str, result: HttpResult, params: dict | None = None, body=None) -> None:
        self.budget.observe(self.account_id, self.exchange, self.egress_id, method, url, result, params, body)


class PortionBudget:
    """Meet at the two actual placement requests, before signing either one."""

    def __init__(self) -> None:
        self._ready = asyncio.Event()
        self._requests: dict[str, tuple] = {}
        self._reservations: dict[str, list] = {}
        self._submitted: set[str] = set()
        self._error: NotSentError | None = None
        self._refused_leg: str | None = None

    async def admit(self, cid: str, meter: Meter, method: str, url: str, params, body, *, check=None) -> None:
        if not self._ready.is_set():
            self._requests[cid] = (meter, method, url, params, body, check)
            if len(self._requests) == 2:
                checking_leg = None
                try:
                    # No await. A shared account or IP sees both costs, and a
                    # refusal restores every debit before another task can run.
                    for checking_leg, (*_, check) in self._requests.items():  # noqa: B007 - read on refusal
                        if check is not None:
                            check()
                    checking_leg = None
                    for order_id, (owner, verb, endpoint, query, data, _) in self._requests.items():
                        reserved = self._reservations[order_id] = []
                        owner.budget._admit(owner.account_id, owner.exchange, owner.egress_id,
                                            verb, endpoint, query, data, reservations=reserved)
                except NotSentError as exc:
                    self._refused_leg = checking_leg
                    self._error = NotSentError(str(exc), reject_class=exc.reject_class,
                                               retry_after_sec=exc.retry_after_sec,
                                               budget={**exc.budget, "exchange": owner.exchange}
                                               if checking_leg is None and exc.budget else None)
                except Exception:
                    self._error = NotSentError("paired order budget could not be checked")
                    raise
                finally:
                    if self._error is not None:
                        for order_id in self._requests:
                            self.release(order_id)
                    self._ready.set()
        await self._ready.wait()
        if self._error is not None:
            if self._refused_leg is not None and self._refused_leg != cid:
                raise NotSentError("companion placement is no longer valid",
                                   reject_class=RejectClass.COMPANION_NOT_ADMITTED)
            raise NotSentError(str(self._error), reject_class=self._error.reject_class,
                               retry_after_sec=self._error.retry_after_sec, budget=self._error.budget)

    def awaiting(self, cid: str) -> bool:
        return cid not in self._requests

    @property
    def admitted(self) -> bool:
        return self._ready.is_set() and self._error is None

    def submitted(self, cid: str) -> bool:
        if cid in self._submitted or cid not in self._reservations:
            return False
        self._submitted.add(cid)
        return True

    def release(self, cid: str) -> None:
        for window, entry in self._reservations.pop(cid, ()):
            try:
                window.entries.remove(entry)
            except ValueError:
                continue  # the entry already aged out
            window.used -= entry[1]

    def finish(self, cid: str) -> None:
        if not self._ready.is_set():
            self._error = NotSentError("companion placement was not prepared",
                                       reject_class=RejectClass.COMPANION_NOT_ADMITTED)
            self._ready.set()
        if cid not in self._submitted:
            self.release(cid)
