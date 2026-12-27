"""Signed async REST clients for the live trading adapters.

Thin by design: signing + transport + error envelope only. No trading logic.
The `send` callable is injectable so adapter unit tests replay recorded venue
responses without a network (probes/logs holds the originals).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import re
import time
import urllib.parse
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any

import aiohttp
from yarl import URL

from executor.command import command_is_current
from executor.common.availability import http_trace
from executor.common.contracts import GATE_DECIMAL_SIZE
from executor.execution import (
    ORDER_INTERVAL_PENDING,
    ExecutionResult,
    RejectClass,
    submission_http_error,
)
from executor.observability import diagnostic_output, timed

if TYPE_CHECKING:
    from executor.adapters.egress import EgressLink
    from executor.budget import Meter

log = logging.getLogger("executor.adapters.rest")


@dataclass(frozen=True)
class HttpResult:
    status: int
    body: Any
    retry_after_sec: float | None = None
    continuation_token: str | None = None
    # Only a login exchanges credentials for session headers. Never share a cookie jar.
    session_headers: dict[str, str] | None = field(default=None, repr=False, compare=False)
    session_ttl_sec: float | None = None

    def __iter__(self):
        # Preserve the established ``status, body = await rest...`` call shape.
        yield self.status
        yield self.body


# Injectable transports may omit response metadata and return a basic
# ``(status, body)`` pair; REST clients normalize both shapes at the boundary.
SendFn = Callable[
    [str, str, dict, str | None],
    Awaitable[HttpResult | tuple[int, Any] | tuple[int, Any, float | None]],
]

# A venue request lives at most this long: its connection closes after it, so
# the venue can no longer receive it.
REQUEST_LIFETIME_SEC = 10.0
_TIMEOUT = aiohttp.ClientTimeout(total=REQUEST_LIFETIME_SEC, connect=4.0)
# A shared session serves concurrent accounts/legs. Bind its trace to this
# request's existing venue_http record without changing the SendFn contract.
_http_timing: ContextVar[dict | None] = ContextVar("venue_http_timing", default=None)
_guard_venue_write: ContextVar[tuple[bool, Callable[[], None] | None]] = ContextVar(
    "guard_venue_write", default=(False, None),
)


# What a log may keep of a refusal: a numeric code or a one-word label.
_LOGGED_VENUE_CODE = re.compile(r"-?[0-9]{1,12}|[A-Za-z_]{1,64}")


def venue_code(body: dict) -> object:
    """The venue's own code of a refusal, under whichever name the venue gives it."""
    return body.get("code", body.get("retCode", body.get("label", body.get("error"))))


def _retry_after_sec(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value.strip())
    except (TypeError, ValueError):
        try:
            deadline = parsedate_to_datetime(value)
            seconds = deadline.timestamp() - time.time()
        except (TypeError, ValueError, OverflowError):
            return None
    return max(0.0, seconds) if math.isfinite(seconds) else None


def _http_result(
    value: HttpResult | tuple[int, Any] | tuple[int, Any, float | None],
) -> HttpResult:
    if isinstance(value, HttpResult):
        return value
    if len(value) == 2:
        status, body = value
        return HttpResult(int(status), body)
    status, body, retry_after = value
    return HttpResult(int(status), body, retry_after)


def _query(params: dict | None) -> str:
    """The query string exactly as it goes on the wire, percent-encoded.

    `quote` and not `quote_plus`: a space must travel as `%20`, which every
    decoder resolves the same way, never as `+`, which form decoders and URL
    decoders disagree about. For the alphanumeric keys and symbols this module
    actually sends, the two are byte-identical.
    """
    if not params:
        return ""
    return "&".join(
        f"{urllib.parse.quote(str(key), safe='')}={urllib.parse.quote(str(value), safe='')}"
        for key, value in params.items()
    )


def _decoded_query(params: dict | None) -> str:
    """The same pairs percent-DECODED — the form Gate and Bitget canonicalize
    before checking a signature.

    Both venues verify against the decoded URL, so signing the encoded form
    matches only while every value is unreserved ASCII. A non-ASCII symbol
    (`龙虾_USDT`) makes the two forms differ and every signed request carrying
    it in the query is refused: probed live 2026-08-09, encoded -> HTTP 401
    INVALID_SIGNATURE, decoded -> HTTP 200. Binance, MEXC and the rest verify
    the encoded form they received and must keep signing `_query`.
    """
    if not params:
        return ""
    return "&".join(f"{str(key)}={str(value)}" for key, value in params.items())


class TransportError(Exception):
    """Network-level failure: the order MAY have reached the venue.

    Adapters must reconcile by client order id before reporting a result.

    `reject_class` is filled only on READ paths (position, balance) where the
    venue answered with a refusal rather than the wire failing — it carries the
    adapter's own classification so the boundary can tell a rejected key from a
    blip instead of calling both "temporarily unavailable". The order-path
    contract is untouched: a raise still means "reconcile", and the attribute
    stays None wherever nobody classified anything.

    ``diagnostic_code`` is a bounded HTTP/response code supplied by the adapter.
    Setup diagnostics can retain it without copying a signed URL or raw body
    from an exception message.
    """

    def __init__(
        self,
        message: str,
        *,
        reject_class: RejectClass | None = None,
        diagnostic_code: str | None = None,
    ) -> None:
        super().__init__(message)
        self.reject_class = reject_class
        if diagnostic_code is not None and (not isinstance(diagnostic_code, str) or not re.fullmatch(
                r"(?:http:[1-5][0-9]{2}(?::-?[0-9]{1,12})?|invalid_response:[1-5][0-9]{2})", diagnostic_code)):
            raise ValueError("transport diagnostic code is invalid")
        self.diagnostic_code = diagnostic_code


class NotSentError(TransportError):
    """The request provably never reached the venue.

    Only a failure BEFORE any request byte could leave counts: no route or
    tunnel to the venue, a closed link, a venue block we honor ourselves. It is
    an ordinary TransportError everywhere except directly around the one call
    that submits an order, where an adapter turns it into a refusal instead of
    reconciling. A later reconciliation read that fails this way proves nothing
    about the order already sent, so it must stay a plain TransportError there.
    """

    def __init__(
        self,
        message: str,
        *,
        reject_class: RejectClass = RejectClass.ROUTE_UNAVAILABLE,
        retry_after_sec: float | None = None,
        budget: dict | None = None,
        window: tuple | None = None,
    ) -> None:
        super().__init__(message, reject_class=reject_class)
        self.retry_after_sec = retry_after_sec
        self.budget = budget  # structured cause of a local budget refusal
        self.window = window  # the full request window, if that is the cause

    @property
    def is_budget_wait(self) -> bool:
        return (bool(self.budget) and self.reject_class is RejectClass.RATE_LIMIT
                and 0 < (self.retry_after_sec or 0) < math.inf)

    def refusal(self, client_order_id: str | None) -> ExecutionResult:
        """The order's result when this failed on the call that submits it."""
        return ExecutionResult.rejected(
            self.reject_class, ORDER_INTERVAL_PENDING if self.is_budget_wait else str(self),
            client_order_id, self.retry_after_sec,
        )


def check_catalog_limit(response: HttpResult | aiohttp.ClientResponseError) -> None:
    """Catalog reads use either a REST result or a public HTTP exception."""
    if response.status in (418, 429):
        delay = (response.retry_after_sec if isinstance(response, HttpResult)
                 else _retry_after_sec((response.headers or {}).get("Retry-After")))
        raise NotSentError("Instrument catalog rate limited", reject_class=RejectClass.RATE_LIMIT,
                           retry_after_sec=delay)


def _request_label(method: str, url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    return f"{method.upper()} {parsed.path or '/'}"


def venue_http_trace() -> aiohttp.TraceConfig:
    trace = http_trace()

    async def check_before_write(session, context, params):
        # aiohttp calls this after connecting and before serializing headers.
        # Recheck the synchronous fences. The earlier authorization can do I/O.
        check_command, check = _guard_venue_write.get()
        if check_command and not command_is_current():
            raise NotSentError("execution command expired before dispatch")
        if check is not None:
            check()

    trace.on_request_headers_sent.insert(0, check_before_write)
    return trace


async def _write_once(request, send):
    """Leave an interrupted write to order recovery, even for PUT or DELETE."""
    try:
        return await send(request)
    except aiohttp.ClientConnectorError:
        raise
    except (aiohttp.ClientOSError, aiohttp.ServerDisconnectedError) as exc:
        raise TransportError(f"{type(exc).__name__}: {_request_label(request.method, str(request.url))}") from exc


async def http_request(
    session: aiohttp.ClientSession, method: str, url: str, headers: dict, body: str | None,
) -> HttpResult:
    """One request on `session`, with the venue's reply decoded.

    The exception ladder is the single place that knows which failures happen
    before a byte is sent: the connector (route, proxy, DNS, TLS) and the
    connect timeout. `ConnectionTimeoutError` is a TimeoutError subclass, so it
    must be caught before the generic timeout. Everything after the tunnel is
    up (a dropped keep-alive, a read timeout) may have reached the venue.
    """
    options = {"middlewares": (_write_once,)} if method in ("PUT", "DELETE") else {}
    try:
        async with session.request(method, url, headers=headers, data=body, allow_redirects=False,
                                   trace_request_ctx=_http_timing.get(), **options) as resp:
            status = resp.status
            if 300 <= status < 400:
                # The original request reached the venue. Its order outcome may need reconciliation.
                raise TransportError("unexpected exchange redirect", diagnostic_code=f"http:{status}")
            text = await resp.text()
            retry_after = _retry_after_sec(resp.headers.get("Retry-After"))
            continuation_token = resp.headers.get("Next-Continuation-Token")
            session_headers = session_ttl = None
            if "X-Grvt-Account-Id" in resp.headers and "gravity" in resp.cookies:
                cookie = resp.cookies["gravity"]
                session_ttl = _retry_after_sec(cookie["max-age"] or cookie["expires"])
                session_headers = {"X-Grvt-Account-Id": resp.headers["X-Grvt-Account-Id"],
                                   "Cookie": "gravity=" + cookie.coded_value}
    except (aiohttp.ClientConnectorError, aiohttp.ClientHttpProxyError, aiohttp.ConnectionTimeoutError) as exc:
        message = ("exchange connection unavailable"
                   if isinstance(exc, aiohttp.ClientHttpProxyError) and exc.status == 407
                   else f"{type(exc).__name__}: {_request_label(method, url)}")
        raise NotSentError(message) from exc
    except TimeoutError as exc:
        raise TransportError(f"timeout: {_request_label(method, url)}") from exc
    except aiohttp.ClientError as exc:
        raise TransportError(f"{type(exc).__name__}: {_request_label(method, url)}") from exc
    try:
        parsed = json.loads(text)
    except ValueError:
        parsed = {"raw_text": text[:500]}
    return HttpResult(status, parsed, retry_after, continuation_token, session_headers, session_ttl)


class _BinanceAlphaAiohttpSend:
    """Cookie-aware transport for Binance's authenticated web session.

    The imported Cookie header seeds aiohttp's jar once. Subsequent Set-Cookie
    responses are then retained by the same adapter instance instead of being
    overwritten by the original copied header on every request.
    """

    def __init__(self, headers: dict[str, str], *, link: EgressLink) -> None:
        self._link = link
        self._cookies = {}
        for part in headers.get("Cookie", "").split(";"):
            name, separator, value = part.strip().partition("=")
            if (
                separator
                and name
                and not any(ord(char) < 33 for char in name)
                and not any(ord(char) < 32 for char in value)
            ):
                # Browser Cookie headers are already wire-ready. SimpleCookie
                # implements Set-Cookie grammar and silently discards several
                # valid Binance cookie values, so split only on the delimiters
                # defined by the Cookie request-header grammar.
                self._cookies[name] = value
        self._session: aiohttp.ClientSession | None = None

    def _client(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            jar = aiohttp.CookieJar(quote_cookie=False)
            self._session = aiohttp.ClientSession(
                timeout=_TIMEOUT,
                cookies=self._cookies,
                cookie_jar=jar,
                trust_env=False,
                proxy=self._link.egress.proxy,
                trace_configs=[venue_http_trace()],
            )
        return self._session

    async def __call__(self, method: str, url: str, headers: dict, body: str | None) -> HttpResult:
        return await http_request(self._client(), method, url, headers, body)

    def proxy_refused(self, meter: Meter) -> None:
        self._link.proxy_refused(meter)

    async def close(self) -> None:
        if self._session is not None and not self._session.closed:
            await self._session.close()


class RestClient:
    """Signing and transport for one venue, with the request budget built in.

    Admission precedes signing and every answer is shown to the budget.
    Orders that journal their public identity may reserve a nonce and expiry
    before paired admission.
    """

    def __init__(self, send: SendFn | None, meter: Meter, *, ping: str | None = None) -> None:
        """`ping` is the URL of a cheap public read on the client's host.

        A routed client with one keeps its pooled connection carrying traffic
        between requests (`EgressLink.keep_warm`). Without one, idle sockets
        simply expire with the transport.
        """
        if meter is None:
            raise TypeError("a venue client is built with its request budget")
        self._send = send
        self._meter = meter
        self._ping = ping
        transport = getattr(send, "__self__", None) or send
        self._warmup = None
        if ping and hasattr(type(transport), "register_rest"):
            with diagnostic_output():
                self._warmup = transport.register_rest(self, ping)

    async def close(self) -> None:
        self._warmup = None
        closer = getattr(self._send, "close", None)
        if closer is not None:
            await closer()

    async def ping(self) -> None:
        await self._admit("GET", self._ping)
        await self._request("GET", self._ping, {}, None)

    async def _admit(self, method, url, params=None, body=None, **budget):
        from executor.adapters.dispatch import placement_budget
        with timed("venue_admission", **self._timing_fields(method, url)):
            if method in ("POST", "PUT") and (placement := placement_budget()) is not None:
                pair_slot, check = placement
                if pair_slot is not None:
                    pair, cid = pair_slot
                    if pair.awaiting(cid):
                        await pair.admit(cid, self._meter, method, url, params, body, check=check)
                        return
            await self._meter.admit(method, url, params, body, **budget)

    def _timing_fields(self, method, url):
        return {
            "method": method, "path": urllib.parse.urlsplit(url).path,
            **{name: value for name in ("exchange", "egress_id", "account_id")
               if isinstance(value := getattr(self._meter, name, None), str)},
        }

    async def _request(self, method, url, headers, body, *, requires_authority: bool = True,
                       budget_params=None, budget_body=None):
        # Local import avoids the checkpoint module's NotSentError dependency.
        from executor.adapters.dispatch import (
            dispatch_authority,
            note_submission_error,
            placement_budget,
        )
        # A POST used for lookup or cleanup cannot claim a placement slot
        # or supply the failed submission's diagnostic.
        guarded_write = requires_authority and method not in {"GET", "HEAD", "OPTIONS"}
        authorize = dispatch_authority() if guarded_write else None
        if self._warmup is not None:
            # A route with a request in flight needs no ping.
            self._warmup.last_used = time.monotonic()
        with timed("venue_http", **self._timing_fields(method, url)) as timing:
            token = _http_timing.set(timing)
            transport = getattr(self._send, "__self__", None)
            placement = placement_budget() if guarded_write else None
            pair_slot, check = placement if placement is not None else (None, None)
            write_guard = _guard_venue_write.set((authorize is not None, check))
            reserved = False
            try:
                try:
                    if authorize is not None:
                        await authorize()
                    if check is not None:
                        check()
                    reserved = pair_slot is not None and pair_slot[0].submitted(pair_slot[1])
                    if placement is not None:
                        timing["placement"] = True
                    result = _http_result(await self._send(method, url, headers, body))
                except NotSentError as exc:
                    if reserved:
                        pair_slot[0].release(pair_slot[1])
                    cause = exc.__cause__
                    if isinstance(cause, aiohttp.ClientHttpProxyError) and cause.status == 407:
                        proxy_refused = getattr(transport if transport is not None else self._send,
                                                "proxy_refused", None)
                        with diagnostic_output():
                            if proxy_refused is not None:
                                proxy_refused(self._meter)
                    raise
                except Exception as exc:
                    if guarded_write:
                        note_submission_error((exc.diagnostic_code if isinstance(exc, TransportError) else None)
                            or f"transport:{type(exc.__cause__ or exc).__name__}")
                    raise
                timing["status"] = result.status
                if result.status >= 400:
                    code = venue_code(result.body) if isinstance(result.body, dict) else None
                    if code is not None and _LOGGED_VENUE_CODE.fullmatch(str(code)):
                        timing["venue_code"] = str(code)
                    if guarded_write:
                        note_submission_error(submission_http_error(result.status, result.body))
                self._meter.observe(method, url, result, budget_params, budget_body)
                if self._warmup is not None:
                    self._warmup.last_used = time.monotonic()
                return result
            finally:
                _guard_venue_write.reset(write_guard)
                _http_timing.reset(token)


class BinanceAlphaRest(RestClient):
    """Authenticated Binance web-session REST used by Alpha trading.

    There is no API signature. Authentication and Binance's browser-risk
    headers come from the user's copied cURL and are scoped to one Guard-owned
    adapter instance.
    """

    BASE = "https://www.binance.com"
    CANCEL_ORDER_PATH = "/bapi/defi/v1/private/alpha-trade/order/cancel"
    PAYMENT_ASSETS_PATH = "/bapi/asset/v3/private/asset-service/asset/get-wallet-asset"
    LISTEN_KEY_PATH = "/bapi/defi/v1/private/alpha-trade/get-listen-key"

    def __init__(
        self,
        headers: dict[str, str],
        *,
        link: EgressLink,
        send: SendFn | None = None,
        meter: Meter,
    ) -> None:
        super().__init__(
            send if send is not None else _BinanceAlphaAiohttpSend(headers, link=link), meter,
        )
        # Session defaults would also become CONNECT headers. Keep browser
        # headers on the venue request and allow the private jar to rotate cookies.
        self._request_headers = {key: value for key, value in headers.items()
                                 if send is not None or key.lower() != "cookie"}

    async def request(
        self,
        method: str,
        path: str,
        params: dict | None = None,
        body: dict | None = None,
    ) -> HttpResult:
        await self._admit(method, f"{self.BASE}{path}", params, body)
        query = _query(params)
        url = f"{self.BASE}{path}" + (f"?{query}" if query else "")
        wire_body = (
            json.dumps(body, separators=(",", ":"), ensure_ascii=False)
            if body is not None
            else None
        )
        return _http_result(
            await self._request(
                method.upper(),
                url,
                self._request_headers,
                wire_body,
                # Reads and cleanup of an existing order are local work.
                requires_authority=path not in (
                    self.CANCEL_ORDER_PATH, self.PAYMENT_ASSETS_PATH, self.LISTEN_KEY_PATH,
                ),
            )
        )


class BinanceRest(RestClient):
    """HMAC-SHA256(hex) over the query string, key in an API-key header.

    One instance per host (spot api.binance.com / futures fapi.binance.com).
    Clock offset is measured once on first signed call and re-measured on
    -1021; a -1021 reject never reached matching, so one retry is safe.
    """

    def __init__(self, base: str, api_key: str, api_secret: str,
                 send: SendFn | None = None, *, meter: Meter) -> None:
        self.base = base.rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        self._time_path = "/fapi/v1/time" if "fapi" in self.base else "/api/v3/time"
        super().__init__(send, meter, ping=self.base + self._time_path)
        self._time_offset_ms: int | None = None

    def _headers(self) -> dict[str, str]:
        return {"X-MBX-APIKEY": self._key}

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    async def _sync_time(self) -> None:
        status, body = await self.public(self._time_path)
        if status != 200 or "serverTime" not in body:
            raise TransportError(f"clock sync failed: HTTP {status} {body}")
        self._time_offset_ms = int(body["serverTime"]) - int(time.time() * 1000)

    async def signed(self, method: str, path: str, params: dict | None = None) -> HttpResult:
        if self._time_offset_ms is None:
            await self._sync_time()
        result = await self._signed_once(method, path, params)
        status, body = result
        if isinstance(body, dict) and body.get("code") == -1021:
            log.warning("%s clock drift (-1021), resyncing and retrying once", self.base)
            await self._sync_time()
            result = await self._signed_once(method, path, params)
        return result

    async def _signed_once(
        self, method: str, path: str, params: dict | None,
    ) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params)
        payload = dict(params or {})
        payload["timestamp"] = int(time.time() * 1000) + (self._time_offset_ms or 0)
        payload.setdefault("recvWindow", 5000)
        query = _query(payload)
        signature = hmac.new(self._secret, query.encode(), hashlib.sha256).hexdigest()
        url = f"{self.base}{path}?{query}&signature={signature}"
        return _http_result(
            await self._request(method, url, self._headers(), None)
        )


class MexcRest(BinanceRest):
    """MEXC spot speaks the Binance REST dialect verbatim (probe-verified
    2026-07-25): same query-string HMAC-SHA256(hex), same recvWindow/timestamp,
    same -1xxx/-2xxx error family, /api/v3/time for the clock.

    Only the headers differ: the key travels in X-MEXC-APIKEY, and an explicit
    Content-Type is mandatory — aiohttp labels our body-less POST
    application/octet-stream, which MEXC rejects with 700013 before it even
    looks at the signature. All params live in the query string as on Binance,
    so the json type is a label over an empty body; GETs accept it too."""

    def _headers(self) -> dict[str, str]:
        return {"X-MEXC-APIKEY": self._key, "Content-Type": "application/json"}


class MexcFuturesRest(RestClient):
    """MEXC contract API — shares NOTHING with MEXC spot but the key pair.

    Probe-verified 2026-08-05 (probes/mexc_fut_check.py):
    - different host (contract.mexc.com), different signature
      (`HMAC-SHA256(secret, apiKey + requestTime + payload)` in hex), different
      headers, and a `{success, code, data}` envelope that reports EVERY venue
      refusal — including rate limiting — inside an HTTP 200. Callers must read
      `code`, never the HTTP status alone;
    - `payload` is the key-sorted query string for GET/DELETE and the raw JSON
      body byte-for-byte for POST, so the signed bytes and the sent bytes must
      be the same string;
    - the User-Agent gate: an undocumented edge rule refuses every
      `POST /api/v1/private/order/*` whose User-Agent does not START with
      "MEXC", answering HTML `403 Access Denied` before the request reaches the
      exchange. Send this header on every request and surface non-JSON refusals.
    """

    # Any value starting with "MEXC" passes the edge rule; naming the client
    # keeps the requests attributable in MEXC's own logs.
    USER_AGENT = "MEXC-Executor/1.0"

    def __init__(self, base: str, api_key: str, api_secret: str,
                 send: SendFn | None = None, *, meter: Meter) -> None:
        self.base = base.rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        super().__init__(send, meter, ping=f"{self.base}/api/v1/contract/ping")

    def _headers(self, payload: str) -> dict[str, str]:
        request_time = str(int(time.time() * 1000))
        signature = hmac.new(
            self._secret,
            (self._key + request_time + payload).encode(),
            hashlib.sha256,
        ).hexdigest()
        return {
            "ApiKey": self._key,
            "Request-Time": request_time,
            "Signature": signature,
            "Content-Type": "application/json",
            "User-Agent": self.USER_AGENT,
        }

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(
            await self._request("GET", url, {"User-Agent": self.USER_AGENT}, None)
        )

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: Any | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        if body is not None:
            # The signed bytes and the sent bytes are the same string: any
            # re-serialization between signing and sending breaks the signature.
            payload = json.dumps(body, separators=(",", ":"))
            url = f"{self.base}{path}"
        else:
            payload = _query(dict(sorted((params or {}).items())))
            url = f"{self.base}{path}" + (f"?{payload}" if payload else "")
        return _http_result(
            await self._request(method, url, self._headers(payload),
                             payload if body is not None else None)
        )


class GateRest(RestClient):
    """Gate v4: HMAC-SHA512 hex over 'METHOD\\npath\\nquery\\nsha512hex(body)\\nts',
    headers KEY/Timestamp/SIGN, timestamp in SECONDS, JSON bodies. Success on
    order placement is HTTP 201 (probe-verified 2026-07-20).

    `path` and `query` are the DECODED forms — Gate hashes the URL it decoded,
    while the wire carries the percent-encoded one. See `_decoded_query`."""

    BASE = "https://api.gateio.ws"

    def __init__(self, api_key: str, api_secret: str,
                 send: SendFn | None = None, base: str | None = None, *, meter: Meter) -> None:
        self.base = (base or self.BASE).rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        super().__init__(send, meter, ping=f"{self.base}/api/v4/spot/time")

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        method = method.upper()
        query = _query(params)
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        timestamp = str(int(time.time()))
        body_hash = hashlib.sha512(payload.encode()).hexdigest()
        # `path` stays decoded and the query is decoded to match it: Gate hashes
        # the URL it decoded, not the bytes it received (see `_decoded_query`).
        prehash = f"{method}\n{path}\n{_decoded_query(params)}\n{body_hash}\n{timestamp}"
        signature = hmac.new(self._secret, prehash.encode(), hashlib.sha512).hexdigest()
        headers = {
            "KEY": self._key,
            "Timestamp": timestamp,
            "SIGN": signature,
            "Accept": "application/json",
            "Content-Type": "application/json",
            **GATE_DECIMAL_SIZE,
        }
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request(
            method, url, headers, payload or None, budget_params=params, budget_body=body,
        ))


class BitgetRest(RestClient):
    """base64(HMAC-SHA256) over timestamp+METHOD+path+query+body; passphrase
    header; ±30s clock tolerance so local time is used directly.

    `path` and `query` are the DECODED forms, as on Gate — Bitget verifies the
    URL it decoded, not the bytes it received. See `_decoded_query`."""

    BASE = "https://api.bitget.com"

    def __init__(self, api_key: str, api_secret: str, passphrase: str,
                 send: SendFn | None = None, base: str | None = None, *, meter: Meter) -> None:
        self.base = (base or self.BASE).rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        self._passphrase = passphrase
        super().__init__(send, meter, ping=f"{self.base}/api/v2/public/time")

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        method = method.upper()
        query = f"?{_query(params)}" if params else ""
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        timestamp = str(int(time.time() * 1000))
        # Bitget verifies against the decoded URL exactly as Gate does, so the
        # signed query is decoded while the wire query stays encoded.
        signed_query = f"?{_decoded_query(params)}" if params else ""
        prehash = timestamp + method + path + signed_query + payload
        signature = base64.b64encode(
            hmac.new(self._secret, prehash.encode(), hashlib.sha256).digest()).decode()
        headers = {
            "ACCESS-KEY": self._key,
            "ACCESS-SIGN": signature,
            "ACCESS-TIMESTAMP": timestamp,
            "ACCESS-PASSPHRASE": self._passphrase,
            "Content-Type": "application/json",
            "locale": "en-US",
        }
        return _http_result(
            await self._request(method, f"{self.base}{path}{query}", headers, payload or None)
        )


class BybitRest(RestClient):
    """Bybit V5: HMAC-SHA256 hex over timestamp+api_key+recv_window+(query|body),
    headers X-BAPI-*; GET signs the query string, POST signs the raw JSON body.
    One host serves both markets (category=spot|linear). Envelope everywhere:
    HTTP 200 + {retCode, retMsg, result}; success is retCode == 0 — business
    rejects arrive under HTTP 200. Local clock trusted (probe skew ~0.3s,
    recv_window 5000)."""

    BASE = "https://api.bybit.com"

    def __init__(self, api_key: str, api_secret: str,
                 send: SendFn | None = None, base: str | None = None,
                 recv_window_ms: int = 5000, *, meter: Meter) -> None:
        self.base = (base or self.BASE).rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        self._recv_window = str(recv_window_ms)
        super().__init__(send, meter, ping=f"{self.base}/v5/market/time")

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        method = method.upper()
        query = _query(params)
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        timestamp = str(int(time.time() * 1000))
        prehash = timestamp + self._key + self._recv_window + (payload if method == "POST" else query)
        signature = hmac.new(self._secret, prehash.encode(), hashlib.sha256).hexdigest()
        headers = {
            "X-BAPI-API-KEY": self._key,
            "X-BAPI-SIGN": signature,
            "X-BAPI-TIMESTAMP": timestamp,
            "X-BAPI-RECV-WINDOW": self._recv_window,
            "Content-Type": "application/json",
        }
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request(method, url, headers, payload or None))


class OkxRest(RestClient):
    """OKX V5: base64(HMAC-SHA256) over timestamp+METHOD+path?query+body with
    the timestamp in ISO8601 milliseconds ("2026-07-21T09:08:57.715Z" — NOT
    epoch ms); passphrase travels PLAINTEXT in OK-ACCESS-PASSPHRASE (unlike
    KuCoin's hashed one). One host serves both markets (instId picks spot vs
    swap). Envelope: HTTP 200 + {code, msg, data}; success is code == "0";
    order-level rejects arrive as code "1" + data[0].sCode/sMsg."""

    BASE = "https://www.okx.com"

    def __init__(self, api_key: str, api_secret: str, passphrase: str,
                 send: SendFn | None = None, base: str | None = None, *, meter: Meter) -> None:
        self.base = (base or self.BASE).rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        self._passphrase = passphrase
        super().__init__(send, meter, ping=f"{self.base}/api/v5/public/time")

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    @staticmethod
    def _timestamp() -> str:
        now = time.time()
        return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)) + f".{int(now * 1000) % 1000:03d}Z"

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        method = method.upper()
        endpoint = path + (f"?{_query(params)}" if params else "")
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        timestamp = self._timestamp()
        signature = base64.b64encode(hmac.new(
            self._secret, (timestamp + method + endpoint + payload).encode(),
            hashlib.sha256).digest()).decode()
        headers = {
            "OK-ACCESS-KEY": self._key,
            "OK-ACCESS-SIGN": signature,
            "OK-ACCESS-TIMESTAMP": timestamp,
            "OK-ACCESS-PASSPHRASE": self._passphrase,
            "Content-Type": "application/json",
        }
        return _http_result(await self._request(method, f"{self.base}{endpoint}", headers, payload or None))


class PhemexRest(RestClient):
    """Phemex: HMAC-SHA256 hex over URL path + queryString + expiry + body,
    where expiry (x-phemex-request-expiry) is unix SECONDS in the near future
    (now + 60) — no clock sync needed, the window is generous. One host serves
    both markets (spot paths vs g-futures paths). Envelope: {code, msg, data};
    success is code == 0 (integer). Order create is a PUT with query params
    (probe-verified 2026-07-22)."""

    BASE = "https://api.phemex.com"

    def __init__(self, api_key: str, api_secret: str,
                 send: SendFn | None = None, base: str | None = None, *, meter: Meter) -> None:
        self.base = (base or self.BASE).rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        super().__init__(send, meter, ping=f"{self.base}/public/time")

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        method = method.upper()
        query = _query(params)
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        expiry = str(int(time.time()) + 60)
        signature = hmac.new(self._secret, (path + query + expiry + payload).encode(),
                             hashlib.sha256).hexdigest()
        headers = {
            "x-phemex-access-token": self._key,
            "x-phemex-request-expiry": expiry,
            "x-phemex-request-signature": signature,
            "Content-Type": "application/json",
        }
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request(method, url, headers, payload or None))


class KrakenRest(RestClient):
    """Kraken Futures: base64(HMAC-SHA512(base64-decoded secret,
    SHA-256(postData + endpoint path))). postData is the encoded parameter
    string, which travels in the query even for POST and PUT; the endpoint path
    drops the "/derivatives" prefix. Auth and history keep their full paths."""

    BASE = "https://futures.kraken.com"

    @staticmethod
    def refusal(status: int, body: Any) -> RejectClass | None:
        """Only explicit request refusals prove that no order was placed."""
        if status in (418, 429):
            return RejectClass.RATE_LIMIT
        if status in (401, 403):
            return RejectClass.PERMISSION
        if status >= 500 or not isinstance(body, dict):
            return None
        error = body.get("error")
        if error == "apiLimitExceeded":
            return RejectClass.RATE_LIMIT
        if error in ("authenticationError", "accountInactive", "accountVerificationIncomplete",
                     "derivativesTermsNotAccepted", "investorTypeNotEligible"):
            return RejectClass.PERMISSION
        if error in ("cancelOnly", "marketUnavailable"):
            return RejectClass.VENUE_UNAVAILABLE
        if error in ("invalidArgument", "requiredArgumentMissing"):
            return RejectClass.OTHER
        return None

    def __init__(self, api_key: str, api_secret: str,
                 send: SendFn | None = None, base: str | None = None, *, meter: Meter) -> None:
        self.base = (base or self.BASE).rstrip("/")
        self.api_key = api_key
        try:
            self._secret = base64.b64decode(api_secret, validate=True)
        except ValueError:
            self._secret = None
        # Futures has no server-time read; the charts API root is the smallest
        # public answer on the same host.
        super().__init__(send, meter, ping=f"{self.base}/api/charts/v1/")

    async def signed(self, method: str, path: str, params: dict | None = None) -> HttpResult:
        if not self._secret:
            raise NotSentError("invalid kraken key format", reject_class=RejectClass.PERMISSION)
        await self._admit(method, f"{self.base}{path}", params)
        # Sign the same canonical bytes aiohttp sends, including timestamps and cursors.
        url = URL(f"{self.base}{path}").with_query(params or {})
        digest = hashlib.sha256((url.raw_query_string + path.removeprefix("/derivatives")).encode()).digest()
        headers = {
            "APIKey": self.api_key,
            "Authent": base64.b64encode(hmac.new(self._secret, digest, hashlib.sha512).digest()).decode(),
            "Content-Type": "application/x-www-form-urlencoded",
        }
        # Kraken uses POST for a read. Revoking placement authority must not stop reconciliation.
        return await self._request(method.upper(), str(url), headers, None,
                                   requires_authority=path != "/derivatives/api/v3/orders/status")


class KucoinRest(RestClient):
    """KuCoin v3 keys: base64(HMAC-SHA256) over timestamp+METHOD+path?query+body;
    KC-API-PASSPHRASE is itself base64(HMAC-SHA256(secret, passphrase)) and
    KC-API-KEY-VERSION must match the key's actual version (probe-verified
    2026-07-21). KuCoin issues only v3 keys nowadays, so the version is not
    a credential; an older key answers 400005 and must be re-created. Spot
    and futures are separate hosts — one instance per host, same
    credentials."""

    def __init__(self, base: str, api_key: str, api_secret: str, passphrase: str,
                 send: SendFn | None = None, *, meter: Meter) -> None:
        self.base = base.rstrip("/")
        self._key = api_key
        self._secret = api_secret.encode()
        self._passphrase_sig = base64.b64encode(
            hmac.new(self._secret, passphrase.encode(), hashlib.sha256).digest()).decode()
        super().__init__(send, meter, ping=f"{self.base}/api/v1/timestamp")

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    async def signed(self, method: str, path: str, params: dict | None = None,
                     body: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params, body)
        method = method.upper()
        endpoint = path + (f"?{_query(params)}" if params else "")
        payload = json.dumps(body, separators=(",", ":")) if body is not None else ""
        timestamp = str(int(time.time() * 1000))
        signature = base64.b64encode(hmac.new(
            self._secret, (timestamp + method + endpoint + payload).encode(),
            hashlib.sha256).digest()).decode()
        headers = {
            "KC-API-KEY": self._key,
            "KC-API-SIGN": signature,
            "KC-API-TIMESTAMP": timestamp,
            "KC-API-PASSPHRASE": self._passphrase_sig,
            "KC-API-KEY-VERSION": "3",
            "Content-Type": "application/json",
        }
        return _http_result(
            await self._request(method, f"{self.base}{endpoint}", headers, payload or None)
        )
