"""Egress: the route a user's private exchange traffic leaves through.

Private traffic follows the account's route: direct on the user's server or an
HTTP CONNECT proxy that admits this server by IP, so no proxy credential is
stored. One `EgressLink` owns the shared, cookie-free HTTP
session, private websockets and the venue's per-IP socket cap. Alpha owns its
account's cookie session on the same route and uses the link for its websocket.
Every adapter keeps its route for its whole life.

What a venue's answers mean for this IP (a ban, a per-IP limit) is the request
budget's to decide (`executor/budget.py`): every REST request and every
private socket handshake is admitted by the account's meter first.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING
from weakref import WeakSet

import aiohttp
from websockets.exceptions import InvalidProxyStatus, InvalidStatus
from yarl import URL

from executor.adapters.rest import (
    _TIMEOUT,
    HttpResult,
    NotSentError,
    _retry_after_sec,
    http_request,
    venue_http_trace,
)
from executor.common.private_websocket import PrivateWebSocketConnect
from executor.lighter import LIGHTER_VENUES
from executor.observability import diagnostic_output

if TYPE_CHECKING:
    from executor.adapters.rest import RestClient
    from executor.budget import Meter

# Private websockets one proxy IP may hold per venue, from the venues' per-IP caps
# (Hyperliquid 10 connections per IP, Phemex 5 per client).
PRIVATE_SOCKET_LIMITS = {"hyper": 10, "phemex": 5, **dict.fromkeys(LIGHTER_VENUES, 255)}

# A pooled socket that carried no traffic for this long is closed by the
# transport. Behind a proxy an idle tunnel can die without a FIN, and a request
# written into it waits its whole lifetime, so nothing may extend this without
# real traffic.
KEEPALIVE_TIMEOUT_SEC = 15.0
# Leave room for a missed check after a response and a slow ping.
KEEPALIVE_INTERVAL_SEC = KEEPALIVE_TIMEOUT_SEC / 3
log = logging.getLogger(__name__)


@dataclass
class _Keepalive:
    origin: URL
    last_used: float = float("-inf")


@dataclass(frozen=True)
class Egress:
    id: str
    proxy: str | None = None  # http://host:port; None is the server's own IP


DIRECT = Egress("direct")


def direct_egress(egress_id: str | None, proxy: str | None) -> Egress:
    if egress_id != DIRECT.id or proxy is not None:
        raise NotSentError("exchange account has no direct route")
    return DIRECT


# The proxy variables websockets honors by default (urllib's getproxies); other
# `*_proxy` names, such as a notifier's own, are not read by any socket here.
_ENV_PROXY_NAMES = frozenset(f"{scheme}_proxy" for scheme in ("ws", "wss", "socks", "http", "https"))


def assert_no_env_proxy() -> None:
    """Fail at start when the environment would silently route sockets elsewhere.

    A venue whitelist only knows the IP its route was chosen for.
    """
    found = sorted(name for name, value in os.environ.items() if value and name.lower() in _ENV_PROXY_NAMES)
    if found:
        raise RuntimeError(f"proxy environment variables are not allowed: {', '.join(found)}")


class EgressLink:
    def __init__(self, egress: Egress = DIRECT, *,
                 proxy_refusal_observer: Callable[[Meter], None] | None = None,
                 socket_limits=None) -> None:
        self.egress = egress
        self._socket_limits = socket_limits or {}
        self._proxy_refusal_observer = proxy_refusal_observer
        self._session: aiohttp.ClientSession | None = None
        self._closed = False
        self._sockets: dict[str, int] = {}    # venue -> open private websockets
        self._rest_clients: WeakSet[RestClient] = WeakSet()

    def socket_loads(self) -> dict[str, float]:
        return {venue: count / limit for venue, count in self._sockets.items()
                if (limit := self._socket_limit(venue, proxy=True))}

    def _socket_limit(self, venue, *, proxy):
        if limits := self._socket_limits.get(venue):
            return limits[1] if proxy else limits[0]
        return PRIVATE_SOCKET_LIMITS.get(venue) if proxy else None

    def _client(self) -> aiohttp.ClientSession:
        if self._closed:
            raise NotSentError("egress link is closed")
        if self._session is None:
            # Cookies of different users must never meet on one shared session.
            self._session = aiohttp.ClientSession(
                timeout=_TIMEOUT, cookie_jar=aiohttp.DummyCookieJar(), trust_env=False,
                proxy=self.egress.proxy,
                connector=aiohttp.TCPConnector(keepalive_timeout=KEEPALIVE_TIMEOUT_SEC),
                trace_configs=[venue_http_trace()],
            )
        return self._session

    async def request(self, method: str, url: str, headers: dict, body: str | None) -> HttpResult:
        """The REST transport of every adapter on this egress."""
        return await http_request(self._client(), method, url, headers, body)

    def proxy_refused(self, meter: Meter) -> None:
        """Advisory route feedback must never replace a transport outcome."""
        if not self._closed and self.egress.proxy is not None and self._proxy_refusal_observer is not None:
            with diagnostic_output():
                self._proxy_refusal_observer(meter)

    def register_rest(self, rest: RestClient, url: str) -> _Keepalive | None:
        """An adapter owns its origins, including while its credentials are being verified."""
        if self._closed:
            return None
        self._rest_clients.add(rest)
        return _Keepalive(URL(url).origin())

    async def keep_warm(self, accounts: dict[str, Meter]) -> None:
        """Keep idle routes carrying real traffic.

        The transport never hands out a socket idle past its keepalive, and a
        ping renews one pooled socket or closes it with its failed request.
        Sockets that die together, as in a proxy restart, can still reach an
        order; its request lifetime and reconciliation by order id bound that.
        """
        from executor.budget import VenueBudget

        async def warm(rest, current):
            current.last_used = time.monotonic()
            try:
                with VenueBudget.work("background"), VenueBudget.wait_for_capacity(None):
                    async with asyncio.timeout(KEEPALIVE_INTERVAL_SEC):
                        await rest.ping()
            except Exception as exc:
                log.debug("venue connection ping failed exchange=%s type=%s", rest._meter.exchange, type(exc).__name__)

        # Accounts share the link's socket pool, so the most recent use of an
        # origin by any current client postpones its next ping.
        latest = {}
        for rest in self._rest_clients:
            current = rest._warmup
            if current is None or accounts.get(rest._meter.account_id) is not rest._meter:
                continue
            previous = latest.get(current.origin)
            if previous is None or current.last_used > previous[1].last_used:
                latest[current.origin] = rest, current
        now = time.monotonic()
        await asyncio.gather(*(warm(rest, current) for rest, current in latest.values()
                               if now - current.last_used >= KEEPALIVE_INTERVAL_SEC))

    @asynccontextmanager
    async def connect(self, url: str, *, meter: Meter, **options):
        """A private websocket through this egress, counted until it is really closed.

        The handshake is admitted like any request, so a ban of this IP stops it,
        and a refused handshake tells the budget what the venue said.
        """
        if self._closed:
            raise NotSentError("egress link is closed")
        venue = meter.exchange
        limit = self._socket_limit(venue, proxy=self.egress.proxy is not None)
        if limit is not None and self._sockets.get(venue, 0) >= limit:
            raise NotSentError(f"{venue} private socket budget of this egress is exhausted")
        self._sockets[venue] = self._sockets.get(venue, 0) + 1
        connected = False
        try:
            await meter.admit("GET", url)
            try:
                async with PrivateWebSocketConnect(url, proxy=self.egress.proxy, **options) as ws:
                    connected = True
                    yield ws
            except InvalidProxyStatus as exc:
                if not connected and exc.response.status_code == 407:
                    self.proxy_refused(meter)
                raise
            except InvalidStatus as exc:
                response = exc.response
                meter.observe("GET", url, HttpResult(
                    response.status_code, {}, _retry_after_sec(response.headers.get("Retry-After"))))
                raise
        finally:
            self._sockets[venue] -= 1

    async def close(self) -> None:
        self._closed = True
        self._proxy_refusal_observer = None
        self._rest_clients.clear()
        if self._session is not None and not self._session.closed:
            await self._session.close()
