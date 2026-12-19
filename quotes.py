"""Independent, instrument-scoped best prices. No depth reconstruction.

Only fresh, uncrossed quotes from supported public feeds are accepted.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from collections import deque
from dataclasses import dataclass

from websockets.asyncio.client import connect

from executor import telemetry
from executor.common.websocket import VENUE_TLS
from executor.instruments import InstrumentCatalogs
from executor.lighter import LIGHTER_VENUES, canonical_symbol
from executor.models import LegKey
from executor.protocol import GuardPublicError
from executor.public_http import PublicHttpClient
from executor.quote_protocols import (
    BINANCE_STREAMS,
    ENDPOINTS,
    confirmation,
    confirmed_prices,
    decode,
    message_symbol,
    prices,
    refused,
    subscription,
)

log = logging.getLogger(__name__)
_APP_HEARTBEAT_SEC = 10

@dataclass
class Quote:
    bid: float
    ask: float
    received: float
    timestamp_ms: float | None
    revision: int


class QuoteFeed:
    supported = frozenset(ENDPOINTS)

    def __init__(self, settings, *, max_age_ms, max_symbols=128, retry_sec=1.0):
        if not math.isfinite(max_age_ms) or max_age_ms <= 0 or max_symbols <= 0 or retry_sec <= 0:
            raise ValueError("invalid public quote limits")
        self.max_age_ms, self.max_symbols, self.retry_sec = max_age_ms, max_symbols, retry_sec
        self.settings = settings
        self.http = PublicHttpClient()
        self.catalogs = InstrumentCatalogs(settings, self.http)
        self.tasks, self.quotes, self.sockets = {}, {}, {}
        self.legs, self.changed = set(), {}
        self.bindings, self.aliases = {}, {}
        self.unsupported = set()
        self.closed = False

    def prepare(self, legs):
        if self.closed:
            raise RuntimeError("public quote source is closed")
        keys = [LegKey(leg.exchange, leg.market, leg.raw_symbol) for leg in legs]
        for leg in keys:
            if (leg.exchange, leg.market) not in ENDPOINTS:
                raise GuardPublicError('unsupported_exchange',exchange=leg.exchange)
        if len(self.legs | set(keys)) > self.max_symbols:
            raise ValueError("executor quote subscription limit reached")
        aliases = dict(self.aliases)
        for leg in keys:
            if leg.exchange in LIGHTER_VENUES:
                alias = leg.exchange, leg.market, canonical_symbol(leg.market, leg.raw_symbol)
                previous = aliases.get(alias)
                if previous is not None and previous != leg:
                    raise ValueError('duplicate Lighter quote identity')
                aliases[alias] = leg
        self.aliases = aliases
        self.legs.update(keys)
        for key in keys:
            group = key.exchange, key.market
            if group not in self.tasks:
                self.changed[group] = asyncio.Event()
                self.tasks[group] = asyncio.create_task(self._run(group), name="quotes:" + ':'.join(group))
            self.changed[group].set()

    async def retain(self, legs):
        if self.closed:
            raise RuntimeError("public quote source is closed")
        keys = set(legs)
        unsupported = {leg for leg in keys if (leg.exchange, leg.market) not in self.supported}
        if unsupported != self.unsupported:
            for leg in unsupported:
                log.error("position has no independent quote exchange=%s market=%s symbol=%s",
                          leg.exchange,leg.market,leg.raw_symbol)
            self.unsupported = unsupported
        keys -= unsupported
        if keys == self.legs:
            return
        self.legs.intersection_update(keys)
        for leg in tuple(self.quotes):
            if leg not in keys:
                self.quotes.pop(leg)
        self.aliases = {
            (leg.exchange, leg.market, canonical_symbol(leg.market, leg.raw_symbol)): leg
            for leg in self.legs if leg.exchange in LIGHTER_VENUES
        }
        for leg in tuple(self.bindings):
            if leg not in keys:
                self.bindings.pop(leg)
        self.prepare(keys)
        groups = {(leg.exchange, leg.market) for leg in keys}
        retired = [self.tasks.pop(group) for group in tuple(self.tasks) if group not in groups]
        for group in tuple(self.changed):
            self.changed[group].set()
            if group not in groups:
                self.changed.pop(group)
        for task in retired:
            task.cancel()
        await asyncio.gather(*retired, return_exceptions=True)

    def accept(self, leg, message):
        parsed = prices(leg, message, binding=self.bindings.get(leg))
        if parsed is None:
            return
        bid, ask, stamp, revision = parsed
        source_stamp = stamp
        bid, ask = float(bid), float(ask)
        wall = time.time() * 1000
        stamp = wall if stamp is None else float(stamp)
        if (not all(math.isfinite(v) for v in (bid, ask, stamp)) or not 0 < bid <= ask
                or stamp - wall > self.max_age_ms or revision < 0):
            raise ValueError("invalid or stale public quote")
        previous = self.quotes.get(leg)
        # Bybit restarts publish a complete snapshot with u=1. Timestamp
        # ordering still prevents an older reset from replacing newer prices.
        reset = leg.exchange == 'bybit' and revision == 1
        if previous is not None and (revision < previous.revision and not reset
                or previous.timestamp_ms is not None and stamp < previous.timestamp_ms):
            return  # A delayed WS frame cannot replace or renew a newer REST proof.
        # Snapshot protocols may publish an unchanged revision as a heartbeat.
        received = time.monotonic()
        # A snapshot's generation time may precede a quiet market's latest
        # delivery. Old snapshots need independent REST confirmation first.
        if wall - stamp > self.max_age_ms:
            unchanged = previous is not None and (bid, ask) == (previous.bid, previous.ask)
            received = previous.received if unchanged else received - self.max_age_ms / 1000
        self.quotes[leg] = Quote(
            bid, ask, received, float(source_stamp) if source_stamp is not None else None, revision,
        )

    async def _confirm_quiet(self, leg, blocked=()):
        binding = None
        if leg.exchange in LIGHTER_VENUES:
            try:
                binding = await self.catalogs.lighter_id(leg)
            except LookupError:
                binding = None
            if leg not in self.legs:
                return
            if binding is None and leg in blocked:
                return  # Keep the refused ID until the catalog identifies its replacement.
            previous_binding = self.bindings.get(leg)
            if binding != previous_binding:
                self.quotes.pop(leg, None)
                if binding is None:
                    self.bindings.pop(leg, None)
                else:
                    self.bindings[leg] = binding
                    if leg in blocked:
                        blocked.remove(leg)  # A refusal applies only to the retired ticker ID.
                changed = self.changed.get((leg.exchange, leg.market))
                if changed is not None:
                    changed.set()
                if previous_binding is not None:
                    return  # The control loop will unsubscribe from the old wire ID.
            if binding is None:
                return
        if leg in blocked:
            return  # Keep checking the catalog for Lighter without quoting a refused ID.
        previous = self.quotes.get(leg)
        if previous is not None and (time.monotonic() - previous.received) * 1000 < self.max_age_ms / 2:
            return
        request = confirmation(leg, self.settings, binding)
        method, body = request.pop('method'), request.pop('body')
        started = time.monotonic()
        def request_started():
            nonlocal started
            started = time.monotonic()
        common = dict(exchange=leg.exchange, market=leg.market, on_request_started=request_started)
        async with asyncio.timeout(self.max_age_ms / 1000):
            if method == 'POST':
                request.pop('params')
                payload = await self.http.post_json(**common, **request, body=body)
            else:
                payload = await self.http.get_json(**common, **request)
        # A live update, retirement or reconnect wins over this in-flight read.
        if self.quotes.get(leg) is not previous or leg not in self.legs or leg in blocked:
            return
        if leg.exchange in LIGHTER_VENUES and self.bindings.get(leg) != binding:
            return
        bid, ask, revision = confirmed_prices(leg, payload)
        bid, ask = float(bid), float(ask)
        if not all(math.isfinite(v) for v in (bid, ask)) or not 0 < bid <= ask:
            raise ValueError('invalid quote confirmation')
        if revision is not None:
            if revision < 0 or previous is not None and revision < previous.revision:
                return
            self.quotes[leg] = Quote(bid, ask, started, None, revision)
        elif previous is None or ENDPOINTS[leg.exchange, leg.market][1] is None:
            self.quotes[leg] = Quote(bid, ask, started, None, 0)
        elif (bid, ask) != (previous.bid, previous.ask):
            return False  # Incomparable REST/WS sequences require a new snapshot.
        else:
            previous.received = started

    async def _confirm_loop(self, leg, refresh, blocked=()):
        failure = None
        lighter = leg.exchange in LIGHTER_VENUES
        while lighter or leg not in blocked:
            current_failure = None
            try:
                confirmed = await self._confirm_quiet(leg, blocked)
                if leg in blocked:
                    self.quotes.pop(leg, None)
                elif confirmed is False:
                    # Only a valid, conflicting snapshot needs a resubscription.
                    # A failed REST call cannot invalidate a newer WS update or
                    # keep cycling subscriptions for a missing instrument.
                    self.quotes.pop(leg, None)
                    refresh.add(leg)
                    self.changed[leg.exchange, leg.market].set()
            except Exception as exc:
                current_failure = type(exc).__name__
            if current_failure != failure:
                if current_failure:
                    log.warning('quote confirmation unavailable exchange=%s market=%s symbol=%s type=%s',
                                leg.exchange, leg.market, leg.raw_symbol, current_failure)
                else:
                    log.info('quote confirmation restored exchange=%s market=%s symbol=%s',
                             leg.exchange, leg.market, leg.raw_symbol)
                failure = current_failure
            await asyncio.sleep(min(1, self.max_age_ms / 4000))

    async def _maintain(self, group, socket, requests=None, blocked=None, refresh=None):
        lighter = group[0] in LIGHTER_VENUES
        requests = {} if requests is None else requests
        blocked = set() if blocked is None else blocked
        refresh = set() if refresh is None else refresh
        subscribed, confirmations = {}, {}
        sent = deque()
        sequence = 0
        next_ping = time.monotonic() + _APP_HEARTBEAT_SEC
        try:
            while True:
                self.changed[group].clear()
                wanted = {leg for leg in self.legs if (leg.exchange, leg.market) == group}
                blocked.intersection_update(wanted)
                refresh.intersection_update(wanted)
                now = time.monotonic()
                while sent and now - sent[0] >= 3600:
                    sent.popleft()
                delay = None
                # Control traffic is outside order dispatch. Single-symbol requests
                # let native error IDs identify exactly one rejected subscription.
                # Binance accepts batches; its invalid symbols are rejected by REST.
                remove = (subscribed.keys() - wanted) | (subscribed.keys() & blocked)
                if lighter:
                    remove.update(leg for leg, binding in subscribed.items() if self.bindings.get(leg) != binding)
                for values, subscribe in (() if socket is None else (
                        (remove, False),
                        (wanted - subscribed.keys() - blocked, True),
                        (subscribed.keys() & refresh, False))):
                    if subscribe and lighter:
                        values = values & self.bindings.keys()
                    if not values:
                        continue
                    delay = min(.5, self.max_age_ms / 4000)
                    if (sent and now - sent[-1] < .5) or (group[0] == 'okx' and len(sent) >= 480):
                        break
                    # Resubscription moves a leg to the end of this dict, so
                    # repeated failures cannot starve older pending recoveries.
                    ordered = (sorted(values, key=lambda leg: leg.raw_symbol) if subscribe else
                               [leg for leg in subscribed if leg in values])
                    if group[0] not in BINANCE_STREAMS:
                        ordered = ordered[:1]
                    sequence += 1
                    try:
                        binding = self.bindings.get(ordered[0]) if subscribe else subscribed.get(ordered[0])
                        request = subscription(ordered, subscribe=subscribe, binding=binding)
                    except Exception as exc:
                        blocked.update(ordered)
                        for leg in ordered:
                            self.quotes.pop(leg, None)
                        log.warning('quote identity unavailable exchange=%s market=%s symbol=%s type=%s',
                                    *group, ordered[0].raw_symbol, type(exc).__name__)
                        continue
                    identifier = str(sequence)
                    if group[0] not in BINANCE_STREAMS:
                        if lighter:
                            # Native ACKs carry a channel, never the caller's ID.
                            # An old unsubscribe can still be pending after a relisting.
                            identifier = f'ticker:{binding}'
                        else:
                            request['req_id' if group[0] == 'bybit' else 'id'] = sequence if group[0] == 'gate' else identifier
                            for old, leg in tuple(requests.items()):
                                if leg == ordered[0]:
                                    requests.pop(old)
                        if group[0] != 'mexc' or group[1] == 'spot' or subscribe:
                            requests[identifier] = ordered[0]
                    await socket.send(json.dumps(request))
                    sent.append(time.monotonic())
                    if subscribe:
                        subscribed.update(dict.fromkeys(ordered, binding))
                    else:
                        for leg in ordered:
                            subscribed.pop(leg, None)
                        refresh.difference_update(ordered)
                    break
                active = (wanted if socket is None else subscribed.keys() & wanted) - blocked - refresh
                if lighter:
                    # Existing per-instrument confirmation also resolves IDs.
                    # Metadata outages cannot stall control of healthy symbols.
                    active = wanted
                retired = [confirmations.pop(leg) for leg in tuple(confirmations) if leg not in active]
                for task in retired:
                    task.cancel()
                await asyncio.gather(*retired, return_exceptions=True)
                for leg in active - confirmations.keys():
                    confirmations[leg] = asyncio.create_task(self._confirm_loop(leg, refresh, blocked))
                if socket is not None and time.monotonic() >= next_ping:
                    if group[0] == 'bybit':
                        await socket.send('{"op":"ping"}')
                    elif group[0] in ('okx', 'bitget'):
                        await socket.send('ping')
                    elif group[0] == 'kucoin':
                        await socket.send(json.dumps(dict(id='ping', type='ping')))
                    elif group[0] == 'mexc':
                        await socket.send(json.dumps(dict(method='PING' if group[1] == 'spot' else 'ping')))
                    elif group[0] == 'hyper':
                        await socket.send(json.dumps(dict(method='ping')))
                    elif lighter:
                        await socket.send('{"type":"pong"}')
                    next_ping = time.monotonic() + _APP_HEARTBEAT_SEC
                if socket is not None:
                    # With no control work queued, only the heartbeat needs a timer.
                    until_ping = max(0, next_ping - time.monotonic())
                    delay = until_ping if delay is None else min(delay, until_ping)
                try:
                    async with asyncio.timeout(delay):
                        await self.changed[group].wait()
                except TimeoutError:
                    pass

        finally:
            for task in confirmations.values():
                task.cancel()
            await asyncio.gather(*confirmations.values(), return_exceptions=True)

    async def _receive(self, group, socket, requests=None, blocked=None, refresh=None):
        lighter = group[0] in LIGHTER_VENUES
        requests = {} if requests is None else requests
        blocked = set() if blocked is None else blocked
        refresh = set() if refresh is None else refresh
        async for raw in socket:
            if raw == 'pong':
                continue
            message = decode(group, raw)
            if lighter and message.get('type') == 'ping':
                await socket.send('{"type":"pong"}')
                continue
            if lighter and message.get('type') == 'shutdown':
                raise ConnectionError('quote server is shutting down')
            if message.get('event') == 'notice':
                continue
            symbol = message_symbol(group, message)
            identifier = str(message.get('channel' if lighter else
                                         'req_id' if group[0] == 'bybit' else 'id', ''))
            if lighter and message.get('type') == 'update/ticker':
                identifier = ''  # An in-flight price does not acknowledge unsubscribe.
            requested = requests.pop(identifier, None)
            if requested is None and group == ('mexc', 'perp') and message.get('channel') in ('rs.sub.depth.full', 'rs.error') and requests:
                requested = requests.pop(next(iter(requests)))
            leg = requested
            if isinstance(symbol, str):
                leg = self.aliases.get((*group, symbol)) if lighter else LegKey(*group, symbol)
            acknowledged = (message.get('event') in ('subscribe', 'unsubscribe')
                            or message.get('channel') == 'subscriptionResponse')
            if leg is not None and acknowledged:
                for old, pending in tuple(requests.items()):
                    if pending == leg:
                        requests.pop(old)
            rejected = refused(group, message)
            if rejected:
                if leg is None and len(requests) == 1 and (group[0] == 'hyper'
                        or (lighter and not identifier)):
                    identifier, leg = requests.popitem()
                if leg is None:
                    if lighter and identifier.startswith('ticker:'):
                        continue  # A refusal without a matching request cannot block a current subscription.
                    raise ValueError('unattributed quote protocol refusal')
                if lighter and identifier != f'ticker:{self.bindings.get(leg)}':
                    continue
                if leg in self.legs and leg not in blocked:
                    self.quotes.pop(leg, None)
                    blocked.add(leg)
                    self.changed[group].set()
                    log.warning('quote subscription refused exchange=%s market=%s symbol=%s', *group, leg.raw_symbol)
                continue
            if leg in self.legs and leg not in blocked:
                if lighter and message.get('channel') != f'ticker:{self.bindings.get(leg)}':
                    continue  # An old market ID cannot invalidate its replacement.
                try:
                    self.accept(leg, message)
                except (ValueError, KeyError, IndexError, TypeError, OverflowError):
                    self.quotes.pop(leg, None)
                    if leg not in refresh:
                        log.warning('invalid quote exchange=%s market=%s symbol=%s', *group, leg.raw_symbol)
                    refresh.add(leg)
                    self.changed[group].set()

    def _invalidate(self, group):
        # A retired connection cannot clear a replacement's prices or IDs.
        if self.tasks.get(group) is asyncio.current_task():
            for values in (self.quotes, self.bindings):
                for leg in tuple(values):
                    if (leg.exchange, leg.market) == group:
                        values.pop(leg)

    async def _run(self, group):
        variable, default = ENDPOINTS[group]
        url = self.settings.lighter[group[0]].ws if group[0] in LIGHTER_VENUES else os.environ.get(variable, default)
        if variable and (not isinstance(url, str) or not url.startswith("wss://")):
            raise ValueError("exchange quote transport requires TLS")
        while not self.closed:
            try:
                if not variable:
                    await self._maintain(group, None)
                    continue
                async with connect(url, ssl=VENUE_TLS, compression=None, max_size=65536, max_queue=16,
                                   ping_interval=10, ping_timeout=10, open_timeout=10) as socket:
                    self.sockets[group] = socket
                    requests, blocked, refresh = {}, set(), set()
                    tasks = [asyncio.create_task(self._receive(group, socket, requests, blocked, refresh)),
                             asyncio.create_task(self._maintain(group, socket, requests, blocked, refresh))]
                    try:
                        done,_ = await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
                        for task in done:
                            task.result()
                    finally:
                        # Readiness ends before child cleanup or the socket's
                        # close handshake can suspend this task.
                        if self.sockets.get(group) is socket:
                            self.sockets.pop(group)
                        self._invalidate(group)
                        for task in tasks:
                            task.cancel()
                        await asyncio.gather(*tasks,return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                telemetry.count("quoteDrops")
                log.warning('quote connection unavailable exchange=%s market=%s type=%s',*group,type(exc).__name__)
            finally:
                self._invalidate(group)
            await asyncio.sleep(self.retry_sec)

    async def read_one(self, market, exchange, raw_symbol):
        key = LegKey(exchange, market, raw_symbol)
        quote = self.quotes.get(key)
        age = (time.monotonic()-quote.received)*1000 if quote is not None else math.inf
        telemetry.observe("quoteAge", age)
        if quote is None or not 0 <= age <= self.max_age_ms:
            telemetry.count("staleQuotes")
            raise RuntimeError("independent public quote is not ready")
        validated = time.time()*1000-age
        return dict(bestbid=quote.bid, bestask=quote.ask,
                    bestbid_validated_ts=validated, bestask_validated_ts=validated)

    async def close(self):
        self.closed = True
        for task in self.tasks.values():
            task.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.tasks.clear()
        self.quotes.clear()
        self.bindings.clear()
        self.aliases.clear()
        await self.catalogs.shutdown()
        await self.http.aclose()
