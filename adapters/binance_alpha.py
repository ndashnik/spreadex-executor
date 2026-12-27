"""Binance Alpha web-session trading adapter.

Alpha exposes no supported API-key trading contract. The web application uses
an authenticated Binance browser session, a private ``alpha@listenKey`` stream,
and GTC LIMIT orders. This adapter keeps that unsupported protocol behind the
normal terminal-IOC seam:

1. place a marketable LIMIT at the order's slippage bound;
2. consume executionReport events;
3. cancel any remainder after a short matching window;
4. return only after FILLED or a confirmed terminal cancellation.

Binance currently ignores caller-provided client order IDs and may acknowledge
placement with ``data=null``. Correlation therefore uses the exact venue
fingerprint (symbol, side, quantized price and quantity) plus order time.
Identical fingerprints are serialized. Guard also serializes purchases
spending the same account and quote wallet from preflight to settlement.

One user-stream task belongs to the account adapter. Guard starts it during
account access and awaits subscription readiness in the paired preflight.
The task renews its listen key for as long as it lives: a lapsed key leaves the
socket open but silent. A changed key, a failed renewal or a lost connection
replaces the subscription; only adapter shutdown or an expired session ends it.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import math
import random
import re
import shlex
import time
import urllib.parse
from collections.abc import Awaitable, Callable, Iterable, Iterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from decimal import Decimal, InvalidOperation
from functools import partial
from pathlib import PurePath
from typing import TYPE_CHECKING, Any
from weakref import WeakValueDictionary

from executor.adapters.credentials import TradingCredentials
from executor.adapters.dispatch import (
    checkpoint_candidate, checkpoint_order, dispatch_details,
    note_interrupted_order, order_id_claimed, submit_request,
)
from executor.adapters.egress import EgressLink
from executor.adapters.private_venues import LISTEN_KEY_RENEW_SEC
from executor.adapters.quant import prepare_order, zero_fill_reason
from executor.adapters.rest import (
    BinanceAlphaRest,
    check_catalog_limit,
    HttpResult,
    NotSentError,
    SendFn,
    TransportError,
)
from executor.adapters.verification import (
    BINANCE_ALPHA_SESSION_ERROR_CODES,
    BINANCE_ALPHA_SESSION_EXPIRED,
    CredentialVerificationError,
    CredentialVerificationUnavailable,
    check_binance_alpha_session,
    read_binance_alpha_listen_key,
    read_binance_alpha_wallet,
    verify_binance_alpha,
)
from executor.budget import VenueBudget
from executor.cache import AsyncTTLCache
from executor.execution import (
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_size_reject_text,
    preserve_execution_evidence,
)
from executor.models import MARKET_DEX, LegKey
from executor.observability import diagnostic_output, record_timing
from executor.observability import log as timing_log
from executor.position_diagnostics import diagnostic_name
from executor.settings import Settings

if TYPE_CHECKING:
    from executor.budget import Meter
    from executor.instructions import LegMargin

log = logging.getLogger("executor.adapters.binalpha")

_PLACE_PATH = "/bapi/asset/v1/private/alpha-trade/order/place"
_CANCEL_PATH = BinanceAlphaRest.CANCEL_ORDER_PATH
_OPEN_ORDERS_PATH = "/bapi/defi/v1/private/alpha-trade/order/get-open-order"
_HISTORY_PATH = "/bapi/defi/v1/private/alpha-trade/order/get-order-history-merge"
_EXCHANGE_INFO_PATH = "/bapi/defi/v1/public/alpha-trade/get-exchange-info"
_PAYMENT_ASSETS_PATH = BinanceAlphaRest.PAYMENT_ASSETS_PATH
# Binance's LIMIT checkout spends Spot first, then Funding in the same order.
_PAYMENT_WALLETS = (("spot", "MAIN"), ("funding", "CARD"))
_USER_STREAM_URL = "wss://nbstream.binance.com/w3w/stream"

_META_TTL_SEC = 600.0
_STREAM_READY_TIMEOUT_SEC = 10.0
_ORDER_ID_TIMEOUT_SEC = 2.0
_ORDER_CACHE_LIMIT = 512
_MATCH_WINDOW_SEC = 0.5
_CANCEL_TERMINAL_TIMEOUT_SEC = 4.0
_CANCEL_REQUEST_TRIES = 3
_REST_RECONCILE_DELAY_SEC = 0.25
_TERMINAL = frozenset({"FILLED", "CANCELED", "EXPIRED", "REJECTED"})
_INSUFFICIENT_FUNDS_CODES = frozenset({"481020"})
_CURL_HOSTS = frozenset({"www.binance.com", "binance.com"})
_CURL_HEADERS = frozenset(
    {
        "accept",
        "accept-language",
        "bnc-level",
        "bnc-location",
        "bnc-time-zone",
        "bnc-uuid",
        "clienttype",
        "content-type",
        "cookie",
        "csrftoken",
        "device-info",
        "fvideo-id",
        "fvideo-token",
        "lang",
        "mclient-x-tag",
        "referer",
        "sec-ch-ua",
        "sec-ch-ua-mobile",
        "sec-ch-ua-platform",
        "user-agent",
        "x-gray-env",
        "x-passthrough-token",
        "x-tesla-clientid",
        "x-tesla-signaccesstoken",
        "x-trace-id",
        "x-ui-request-trace",
    }
)

WsConnect = Callable[..., Any]
Fingerprint = tuple[str, str, Decimal | None, Decimal | None]


def _order_id(value: object) -> str:
    return str(value).strip() if type(value) in (int, str) and value else ""


def _creation_time(value: object) -> int | None:
    try:
        created = int(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return created if created > 0 else None


def _created_in_attempt(created: float | None, started_ms: float) -> bool:
    """Use order creation time, never the delivery time of a later update."""
    return created is not None and int(started_ms) - 2_000 <= created <= int(started_ms) + 30_000


def _decimal(value: object) -> Decimal:
    """Keep the exact number. Reject quantities that become infinity or zero in Guard."""
    try:
        parsed = Decimal(str(value))
        number = float(parsed)
    except (InvalidOperation, ValueError, OverflowError) as exc:
        raise ValueError("invalid Alpha decimal") from exc
    if not math.isfinite(number) or (number == 0 and parsed != 0):
        raise ValueError("invalid Alpha decimal")
    return parsed


def _executed_quantity(value: object, status: str) -> Decimal | None:
    """A missing cumulative quantity cannot prove that nothing was filled."""
    try:
        quantity = _decimal(value)
    except ValueError:
        return None
    if quantity < 0 or (quantity == 0 and status == "FILLED"):
        return None
    return quantity


def _fill_price(executed: Decimal, average: object, quote: object) -> Decimal | None:
    """Price is optional evidence. Never lose the order ID or size over it."""
    if executed > 0:
        with suppress(ValueError):
            if (price := _decimal(average)) > 0:
                return price
        with suppress(ValueError, ArithmeticError):
            if (cost := _decimal(quote)) > 0:
                return cost / executed
    return None


def _order_term(value: object) -> Decimal | None:
    """An unreadable limit or original size cannot identify a fill or erase it."""
    if value in (None, ""):
        return None
    try:
        return _decimal(value)
    except ValueError:
        log.warning("invalid Alpha order price or original quantity")
        return None


def _header_pair(raw: str) -> tuple[str, str] | None:
    name, separator, value = raw.partition(":")
    normalized = name.strip().lower()
    value = value.strip()
    if not separator:
        # Chrome copies empty headers as "name;". Ignore them like "name:" below.
        if re.fullmatch(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+;", raw.strip()):
            return None
        raise ValueError("Binance Alpha cURL contains an invalid header")
    if normalized not in _CURL_HEADERS:
        return None
    if not value:
        return None
    if any(ord(char) < 32 and char != "\t" for char in value):
        raise ValueError("Binance Alpha cURL contains an invalid header")
    return normalized, value


def parse_session_curl(raw: str) -> dict[str, str]:
    """Parse Chrome's Copy-as-cURL text without executing it.

    Only the Binance URL and the browser headers required by Alpha are kept.
    Method, request body, shell operators and every unrelated option are
    discarded.
    """

    text = str(raw or "").strip()
    if not text:
        raise ValueError("Binance Alpha cURL is required")
    try:
        tokens = shlex.split(text, posix=True)
    except ValueError as exc:
        raise ValueError("Binance Alpha cURL could not be parsed") from exc
    if not tokens or PurePath(tokens[0]).name.lower() not in {"curl", "curl.exe"}:
        raise ValueError("Binance Alpha credentials must be a copied cURL command")

    url: str | None = None
    headers: dict[str, str] = {}
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if token in {";", "&&", "||", "|", "&"} or "$(" in token or "`" in token:
            raise ValueError("Binance Alpha cURL contains unsupported shell syntax")
        value: str | None = None
        if token in {"-H", "--header", "-b", "--cookie", "--url"}:
            index += 1
            if index >= len(tokens):
                raise ValueError("Binance Alpha cURL has an incomplete option")
            value = tokens[index]
            if token in {"-H", "--header"}:
                pair = _header_pair(value)
                if pair is not None:
                    name, header_value = pair
                    headers[name] = header_value
            elif token in {"-b", "--cookie"}:
                if any(ord(char) < 32 for char in value):
                    raise ValueError("Binance Alpha cURL contains an invalid cookie")
                headers["cookie"] = value
            else:
                url = value
        elif token.startswith("--header="):
            pair = _header_pair(token.split("=", 1)[1])
            if pair is not None:
                name, header_value = pair
                headers[name] = header_value
        elif token.startswith("--cookie="):
            headers["cookie"] = token.split("=", 1)[1]
        elif token.startswith("--url="):
            url = token.split("=", 1)[1]
        elif token.startswith("https://") and url is None:
            url = token
        index += 1

    parsed = urllib.parse.urlsplit(url or "")
    if (
        parsed.scheme != "https"
        or parsed.hostname not in _CURL_HOSTS
        or not parsed.path.startswith("/bapi/")
    ):
        raise ValueError("Binance Alpha cURL must target an HTTPS Binance BAPI request")
    if not headers.get("cookie"):
        raise ValueError("Binance Alpha cURL does not contain an authenticated Cookie header")

    # Canonical browser-origin headers are protocol constants, not credentials.
    headers["origin"] = "https://www.binance.com"
    headers["referer"] = "https://www.binance.com/en/alpha"
    headers["content-type"] = "application/json"
    return {
        "-".join(part.capitalize() for part in name.split("-")): value
        for name, value in headers.items()
    }


def classify(status: int, code: object, message: str) -> RejectClass:
    text = str(message or "").lower()
    normalized_code = str(code or "")
    if status in {401, 403} or normalized_code in BINANCE_ALPHA_SESSION_ERROR_CODES:
        return RejectClass.PERMISSION
    if normalized_code in _INSUFFICIENT_FUNDS_CODES:
        return RejectClass.INSUFFICIENT_FUNDS
    if (
        "insufficient" in text
        or "not enough" in text
        or ("balance" in text and "exceed" in text)
    ):
        return RejectClass.INSUFFICIENT_FUNDS
    if status == 429 or "too many" in text or "rate limit" in text:
        return RejectClass.RATE_LIMIT
    if any(word in text for word in ("price", "percent_price", "tick size")):
        return RejectClass.PRICE_LIMIT
    size_reject = classify_size_reject_text(text)
    if size_reject is not None:
        return size_reject
    if any(word in text for word in ("suspend", "offline", "not trading", "maintenance")):
        return RejectClass.VENUE_UNAVAILABLE
    return RejectClass.OTHER


@dataclass
class _OrderState:
    order_id: str
    # Price and size help discover an ID. Reports for that ID can omit them.
    fingerprint: Fingerprint
    client_order_id: str | None = None
    first_seen_ms: float = field(default_factory=lambda: time.time() * 1000)
    created_ms: int | None = None
    complete_report: bool = False
    status: str = ""  # Binding from the HTTP response, no stream report yet.
    status_qty: Decimal | None = None
    executed: Decimal = Decimal("0")
    fill_price: Decimal | None = None
    fees: dict[str, Decimal] = field(default_factory=dict)
    trade_ids: set[str] = field(default_factory=set)
    fee_quantity: Decimal = Decimal("0")
    fee_gap: str | None = None
    terminal_observation: tuple[str, Decimal, Decimal | None, float] | None = None

    @property
    def terminal(self) -> bool:
        return self.status in _TERMINAL

    @property
    def confirmed(self) -> bool:
        return self.terminal and self.status_qty == self.executed

    def bind_client(self, client_order_id: str | None) -> bool:
        if self.client_order_id is None:
            self.client_order_id = client_order_id
        return self.client_order_id == client_order_id

    def matches(self, fingerprint: Fingerprint) -> bool:
        return self.fingerprint == fingerprint or all(
            a is None or b is None or a == b for a, b in zip(self.fingerprint, fingerprint)
        )

    def record_execution(self, report: dict) -> None:
        """A terminal status stops cancellation. It only proves its own cumulative size."""
        status = str(report.get("X") or "").upper()
        executed = _executed_quantity(report.get("z"), status)
        if executed is None:
            log.warning("invalid Alpha execution report cumulative quantity")
            if status in _TERMINAL and not self.terminal:
                self.status, self.status_qty = status, None
            return
        if str(report.get("x") or "").upper() == "TRADE":
            self.record_commission(report)

        # A delayed match can add evidence but cannot reopen an order.
        late = self.terminal and status not in _TERMINAL
        if not late:
            self.status, self.status_qty = status or "NEW", executed
        if executed > self.executed:
            self.executed, self.fill_price = executed, None
        if executed == self.executed and (not late or self.fill_price is None):
            self.fill_price = _fill_price(executed, report.get("ap"), report.get("Z")) or self.fill_price

    def record_commission(self, report: dict) -> None:
        """Only count complete trades. A later copy may supply missing fields."""
        raw_id = report.get("t")
        trade_id = str(raw_id).strip() if type(raw_id) in (int, str) else ""
        if trade_id in self.trade_ids:
            return
        if trade_id in {"", "-1"}:
            self.fee_gap = "missing_trade_id"
            return
        if report.get("n") in (None, ""):
            self.fee_gap = "missing_commission"
            return
        try:
            commission, quantity = _decimal(report["n"]), _decimal(report.get("l") or 0)
        except ValueError:
            self.fee_gap = "invalid_number"
            return
        asset = report["N"].strip() if isinstance(report.get("N"), str) else ""
        if commission < 0 or quantity <= 0:
            self.fee_gap = "invalid_amount"
            return
        if commission and not asset:
            self.fee_gap = "missing_asset"
            return
        self.trade_ids.add(trade_id)
        self.fee_quantity += quantity
        if commission:
            self.fees[asset] = self.fees.get(asset, Decimal("0")) + commission


class BinanceAlphaAdapter:
    exchange = "binalpha"
    execution_mode = "ioc"
    serializes_payment = True
    instrument_refresh_interval_sec = _META_TTL_SEC / 2

    def __init__(
        self,
        settings: Settings,
        credentials: TradingCredentials,
        *,
        link: EgressLink,
        rest: BinanceAlphaRest | None = None,
        send: SendFn | None = None, meter: Meter | None = None,
        ws_connect: WsConnect | None = None,
        match_window_sec: float = _MATCH_WINDOW_SEC,
        reconcile_delay_sec: float = _REST_RECONCILE_DELAY_SEC,
    ) -> None:
        try:
            headers = parse_session_curl(credentials.require("sessionCurl"))
        except ValueError as exc:
            raise CredentialVerificationError(
                "credential_check_failed"
            ) from exc
        self._rest = rest or BinanceAlphaRest(headers, link=link, send=send, meter=meter)
        self._ws_connect = ws_connect or partial(link.connect, meter=meter)
        self._match_window_sec = max(0.0, float(match_window_sec))
        self._reconcile_delay_sec = max(0.0, float(reconcile_delay_sec))
        self._catalog = AsyncTTLCache(self._load_catalog, ttl_sec=_META_TTL_SEC)
        self._condition = asyncio.Condition()
        self._orders: dict[str, _OrderState] = {}
        self._prune_after = _ORDER_CACHE_LIMIT
        self._pending: dict[Fingerprint | str, set[str]] = {}
        self._order_locks: WeakValueDictionary[Fingerprint | str, asyncio.Lock] = WeakValueDictionary()
        self._session_generation = 0
        # The venue's refusal code, never the exception: re-raising one stored
        # exception would chain every raise into its traceback.
        self._session_refusal: str | None = None
        self._stream_ready = asyncio.Event()
        self._stream_task: asyncio.Task[None] | None = None
        self._history_sample_rate = settings.alpha_history_sample_rate
        self._history_probe_delay_sec = settings.alpha_history_probe_delay_sec
        self._history_probe: asyncio.Task[None] | None = None
        self._closing = False

    async def close(self) -> None:
        # Stream ownership changes synchronously on this event loop. Revoke
        # readiness before awaiting cleanup; no per-order leases are needed.
        self._closing = True
        tasks = tuple(task for task in (self._stream_task, self._history_probe) if task is not None)
        self._stream_task = self._history_probe = None
        self._stream_ready.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, self._catalog.close(), return_exceptions=True)
        await self._rest.close()

    @property
    def session_refusal(self) -> str | None:
        """The private session refusal this adapter met, pending account verification."""
        return self._session_refusal

    async def verify_credentials(self) -> dict:
        generation = self._session_generation
        try:
            result = await verify_binance_alpha(self._rest)
        except CredentialVerificationError as exc:
            if str(exc) == BINANCE_ALPHA_SESSION_EXPIRED and generation == self._session_generation:
                self._session_refusal = BINANCE_ALPHA_SESSION_EXPIRED
            raise
        self._session_generation += 1
        self._session_refusal = None
        return result

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        """Return the whole Alpha token balance from the web-session wallet."""
        self._require_leg(leg)
        rows = await read_binance_alpha_wallet(self._rest)

        token_id = self._internal_base(leg)
        match = None
        for row in rows:
            token = row.get("tokenId") if isinstance(row, dict) else None
            if not isinstance(token, str) or not token.strip():
                raise TransportError("Alpha wallet returned an unidentified balance")
            if token.strip().upper() == token_id:
                if match is not None:
                    raise TransportError(f"Alpha wallet returned duplicate {token_id} balances")
                match = row
        if match is None:
            return PositionSnapshot(0.0, None, 0.0)
        try:
            total = _decimal(match.get("amount"))
            available = _decimal(match.get("free"))
        except ValueError as exc:
            raise TransportError("Alpha wallet balance has invalid quantities") from exc
        if total < 0 or available < 0 or available > total:
            raise TransportError("Alpha wallet balance has inconsistent quantities")
        return PositionSnapshot(float(total), None, float(available))

    # ---- metadata ----

    async def _load_catalog(self, _key: None) -> dict[str, InstrumentMeta | str]:
        reply = await self._rest.request("GET", _EXCHANGE_INFO_PATH)
        check_catalog_limit(reply)
        status, body = reply
        data = body.get("data") if isinstance(body, dict) else None
        rows = data.get("symbols") if isinstance(data, dict) else None
        if (status != 200 or not isinstance(body, dict)
                or body.get("success") is not True or not isinstance(rows, list)):
            raise TransportError(
                f"Alpha exchange info failed: HTTP {status} "
                f"{body.get('code') if isinstance(body, dict) else ''}"
            )
        symbols: dict[str, InstrumentMeta | str] = {}
        for row in rows:
            if not isinstance(row, dict) or not row.get("symbol"):
                continue
            symbol = str(row["symbol"]).upper()
            if symbol in symbols:
                symbols[symbol] = f"Alpha symbol {symbol} is duplicated in exchange info"
                continue
            try:
                symbols[symbol] = self._parse_instrument(symbol, row)
            except (KeyError, TypeError, ValueError, OverflowError, TransportError) as exc:
                symbols[symbol] = f"Alpha symbol {symbol} has invalid metadata: {exc}"
        return symbols

    @staticmethod
    def _parse_instrument(symbol: str, row: dict) -> InstrumentMeta:
        if str(row.get("status") or "").upper() != "TRADING":
            raise TransportError(f"Alpha symbol {symbol} is not trading")
        order_types = {str(value).upper() for value in row.get("orderTypes") or ()}
        if "LIMIT" not in order_types:
            raise TransportError(f"Alpha symbol {symbol} has no LIMIT trading")
        filters = {
            str(item.get("filterType") or ""): item
            for item in row.get("filters") or ()
            if isinstance(item, dict)
        }
        price = filters.get("PRICE_FILTER", {})
        lot = filters.get("LOT_SIZE", {})
        notional = filters.get("NOTIONAL") or filters.get("MIN_NOTIONAL", {})
        band = filters.get("PERCENT_PRICE_BY_SIDE") or filters.get("PERCENT_PRICE", {})
        meta = InstrumentMeta(
            base_asset=row.get("baseAsset"),
            quote_asset=row.get("quoteAsset"),
            price_tick=float(price.get("tickSize") or 0.0),
            qty_step=float(lot.get("stepSize") or 0.0),
            min_qty=float(lot.get("minQty") or 0.0),
            min_notional=float(notional.get("minNotional") or 0.0),
            buy_price_floor_frac=(
                float(band.get("bidMultiplierDown") or band.get("multiplierDown"))
                if band.get("bidMultiplierDown") or band.get("multiplierDown")
                else None
            ),
            buy_price_cap_frac=(
                float(band.get("bidMultiplierUp") or band.get("multiplierUp"))
                if band.get("bidMultiplierUp") or band.get("multiplierUp")
                else None
            ),
        )
        return meta

    async def _catalog_snapshot(self, *, max_age: float = _META_TTL_SEC):
        if self._closing:
            raise TransportError("Alpha adapter is closed")
        return await self._catalog.get(None, max_age=max_age)

    async def refresh_instruments(self, legs: Iterable[LegKey]) -> None:
        legs = tuple(legs)
        for leg in legs:
            self._require_leg(leg)
        if legs:
            await self._catalog_snapshot(max_age=self.instrument_refresh_interval_sec)
            for leg in legs:
                await self.instrument(leg)

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        self._require_leg(leg)
        symbols = await self._catalog_snapshot()
        value = symbols.get(leg.raw_symbol.upper())
        if isinstance(value, InstrumentMeta):
            return value
        raise TransportError(value or f"Alpha symbol {leg.raw_symbol} is not in exchange info")

    async def _meta_or_none(self, leg: LegKey) -> InstrumentMeta | None:
        try:
            return await self.instrument(leg)
        except Exception:
            log.warning("%s: Alpha metadata unavailable", leg.id, exc_info=True)
            return None

    async def prepare_leg(
        self,
        leg: LegKey,
        margin_mode: str | None,
        leverage: int | None,
    ) -> str | None:
        self._require_leg(leg)
        del margin_mode, leverage
        return None

    # ---- private stream ----

    def start(self) -> asyncio.Task[None]:
        """Warm the account-owned stream without delaying REST account reads."""
        if self._closing:
            raise TransportError("Alpha adapter is closed")
        if self._session_refusal is not None:
            raise CredentialVerificationError(self._session_refusal)
        if self._stream_task is None or self._stream_task.done():
            self._stream_ready.clear()
            # Dispatch waits for this stream, whoever started it: its listen
            # key is trade work.
            self._stream_task = asyncio.create_task(
                self._stream_loop(),
                name="trading-binalpha-user-stream",
                context=VenueBudget.context("trade"),
            )
        return self._stream_task

    async def prepare(self) -> None:
        """Wait for subscription proof before the pair is allowed to dispatch."""
        stream = self.start()
        if self._stream_ready.is_set():
            return
        ready = asyncio.create_task(self._stream_ready.wait())
        try:
            done, _ = await asyncio.wait((ready, stream), timeout=_STREAM_READY_TIMEOUT_SEC,
                                         return_when=asyncio.FIRST_COMPLETED)
            if self._session_refusal is not None:
                raise CredentialVerificationError(self._session_refusal)
            if not done or not self._stream_ready.is_set():
                raise TransportError("Alpha private user stream is unavailable")
        finally:
            ready.cancel()
            await asyncio.gather(ready, return_exceptions=True)

    async def _stream_loop(self) -> None:
        backoff = 0.5
        while not self._closing and self._session_refusal is None:
            verification = self._session_generation
            retry_after = None
            try:
                listen_key = await read_binance_alpha_listen_key(self._rest)
                async with self._ws_connect(
                    _USER_STREAM_URL,
                    origin="https://www.binance.com",
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_size=2_000_000,
                    max_queue=4096,
                ) as ws:
                    await ws.send(
                        json.dumps(
                            {
                                "method": "SUBSCRIBE",
                                "params": [f"alpha@{listen_key}"],
                                "id": 1,
                            },
                            separators=(",", ":"),
                        )
                    )
                    ack = await asyncio.wait_for(ws.recv(), timeout=5)
                    parsed_ack = self._decode_message(ack)
                    if (
                        not isinstance(parsed_ack, dict)
                        or parsed_ack.get("id") != 1
                        or parsed_ack.get("result") is not None
                        or parsed_ack.get("error")
                    ):
                        raise TransportError("Alpha private stream subscribe failed")
                    self._stream_ready.set()
                    backoff = 0.5
                    # Events keep flowing while the key is renewed beside them.
                    reader = asyncio.create_task(self._read_stream(ws))
                    try:
                        while not (await asyncio.wait((reader,), timeout=LISTEN_KEY_RENEW_SEC))[0]:
                            if self._session_refusal is not None:
                                return
                            if await read_binance_alpha_listen_key(self._rest) != listen_key:
                                raise TransportError("Alpha listen key changed")
                        reader.result()
                    finally:
                        reader.cancel()
                        await asyncio.gather(reader, return_exceptions=True)
            except CredentialVerificationError as exc:
                if verification != self._session_generation:
                    # An older listen-key request cannot revoke a newer venue proof.
                    continue
                # Account verification owns the durable expiry verdict. Stop local
                # retries and expose the refusal to that existing owner.
                self._session_refusal = str(exc)
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if isinstance(exc, NotSentError) and exc.budget and exc.budget.get("reason") == "window":
                    retry_after = exc.retry_after_sec
                if not self._closing:
                    log.warning("Alpha private stream disconnected type=%s", type(exc).__name__)
            finally:
                self._stream_ready.clear()
            if self._closing:
                break
            if retry_after is None:
                retry_after = backoff
                backoff = min(backoff * 2.0, 15.0)
            await asyncio.sleep(retry_after)

    async def _read_stream(self, ws) -> None:
        async for raw in ws:
            message = self._decode_message(raw)
            control = message.get("data", message) if isinstance(message, dict) else None
            if isinstance(control, dict) and control.get("e") == "listenKeyExpired":
                raise TransportError("Alpha private stream subscription expired")
            report = self._execution_report(message)
            if report is not None:
                await self._ingest_execution(report)

    @staticmethod
    def _decode_message(raw: object) -> dict | None:
        try:
            if isinstance(raw, bytes):
                with suppress(OSError):
                    raw = gzip.decompress(raw)
                raw = raw.decode("utf-8")
            parsed = json.loads(str(raw))
            return parsed if isinstance(parsed, dict) else None
        except (UnicodeDecodeError, ValueError):
            return None

    @staticmethod
    def _execution_report(message: dict | None) -> dict | None:
        if not isinstance(message, dict):
            return None
        data = message.get("data")
        if isinstance(data, dict) and data.get("e") == "executionReport":
            return data
        return message if message.get("e") == "executionReport" else None

    async def _ingest_execution(self, report: dict) -> None:
        order_id = _order_id(report.get("i"))
        symbol = str(report.get("s") or "").upper()
        side = str(report.get("S") or "").upper()
        if not order_id or not symbol or side not in {"BUY", "SELL"}:
            return
        fingerprint = self._fingerprint(symbol, side, report.get("p"), report.get("q"))
        async with self._condition:
            state = self._orders.get(order_id)
            if state is not None and not state.matches(fingerprint):
                log.warning("Alpha execution report identity conflict")
                return
            if state is None:
                state = self._orders[order_id] = _OrderState(order_id, fingerprint)
            if not state.complete_report:
                # Even a partial report can rule out an old order. Discovery
                # requires all terms and that creation time on one report.
                created = _creation_time(report.get("O"))
                state.created_ms = state.created_ms or created
                if None not in fingerprint:
                    state.fingerprint = fingerprint
                    state.complete_report = created is not None and created == state.created_ms
                    pending = self._pending.get(fingerprint)
                    if pending is not None and state.client_order_id is None:
                        pending.add(order_id)
            state.record_execution(report)
            # The live state can change again before the history request returns.
            if self._history_sample_rate and state.confirmed:
                fill_price = state.fill_price
                if not state.executed or fill_price is not None:
                    result = (state.status, state.executed, fill_price)
                    previous = state.terminal_observation
                    if previous is None or previous[:3] != result:
                        state.terminal_observation = (*result, time.monotonic())
            self._condition.notify_all()
            if len(self._orders) > self._prune_after:
                self._prune_states()

    def _prune_states(self) -> None:
        if len(self._orders) <= _ORDER_CACHE_LIMIT:
            return
        # A partial report cannot identify an order, but its fill still
        # constrains the ID returned by the pending POST or history lookup.
        searches = [key for key in self._pending if isinstance(key, tuple)]
        for oid, state in tuple(self._orders.items()):
            if oid in self._pending or any(state.matches(fp) for fp in searches):
                continue
            del self._orders[oid]
            if len(self._orders) <= _ORDER_CACHE_LIMIT * 3 // 4:
                break
        # When most records are pinned, avoid scanning them on every frame.
        # _track_orders always prunes again when a search releases its IDs.
        size = len(self._orders)
        self._prune_after = 2 * size if size > _ORDER_CACHE_LIMIT else _ORDER_CACHE_LIMIT

    # ---- orders ----

    async def place_order(
        self,
        leg: LegKey,
        side: str,
        qty: float,
        limit_price: float,
        client_order_id: str | None = None,
        reduce_only: bool = False,
        slippage_pct: float | None = None,
        margin: LegMargin | None = None,
        *,
        submission: Callable[[], Awaitable[ExecutionResult]] | None = None,
    ) -> ExecutionResult:
        if submission is None:
            submission = await self.prepare_submission(
                leg, side, qty, limit_price, client_order_id=client_order_id,
                reduce_only=reduce_only, margin=margin,
            )
            if isinstance(submission, ExecutionResult):
                return submission
        return await submission()

    async def prepare_submission(
        self, leg: LegKey, side: str, qty: float, planned_price: float, *,
        client_order_id: str | None, reduce_only: bool, margin: LegMargin | None = None,
    ) -> Callable[[], Awaitable[ExecutionResult]] | ExecutionResult:
        """Build the exact payment before Guard can admit the companion."""
        self._require_leg(leg)
        qty_wire, price_wire, local_reject = prepare_order(
            await self._meta_or_none(leg), side, qty, planned_price, client_order_id,
            reduce_only=reduce_only,
        )
        if local_reject is not None:
            return local_reject
        side = side.upper()
        try:
            await self.prepare()
            payload = await self._place_payload(leg, side, qty_wire, price_wire)
        except CredentialVerificationError as exc:
            return ExecutionResult.rejected(RejectClass.PERMISSION, str(exc), client_order_id)
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            return ExecutionResult.rejected(RejectClass.ROUTE_UNAVAILABLE, str(exc), client_order_id)

        async def submit() -> ExecutionResult:
            fingerprint = self._fingerprint(leg.raw_symbol, side, price_wire, qty_wire)
            result = await self._place(leg, client_order_id, fingerprint, payload)
            if result.filled and not result.unknown and not result.fees:
                with diagnostic_output():
                    state = self._orders.get(result.exchange_order_id)
                    reason = "no_report"
                    if state is not None and state.status:
                        reason = state.fee_gap or ("partial_coverage" if state.trade_ids else "no_trade")
                    log.info("alpha commission pending client_order_id=%s side=%s reason=%s filled=%s covered=%s trades=%d",
                             diagnostic_name(client_order_id), side, reason, result.filled_qty,
                             state.fee_quantity if state else 0, len(state.trade_ids) if state else 0)
            return result

        return submit

    @asynccontextmanager
    async def _track_orders(self, key: Fingerprint | str, since_ms: int | None = None):
        """Track a search by its terms or a bound recovery by its exact ID."""
        lock = self._order_locks.setdefault(key, asyncio.Lock())
        async with lock:
            candidates = set() if since_ms is None else {
                oid for oid, state in self._orders.items()
                if state.fingerprint == key and state.client_order_id is None
                and state.first_seen_ms >= since_ms
            }
            self._pending[key] = candidates
            try:
                yield candidates
            finally:
                del self._pending[key]
                self._prune_states()

    async def _place(
        self,
        leg: LegKey,
        client_order_id: str | None,
        fingerprint: Fingerprint,
        payload: dict,
    ) -> ExecutionResult:
        _, side, _, qty_wire = fingerprint
        requested = float(qty_wire)
        async with self._track_orders(fingerprint) as candidates:
            started_monotonic: float
            started_ms: float

            # The last check runs immediately before the transport writes
            # headers. Waiting for the companion cannot consume our match window.
            def before_write() -> None:
                nonlocal started_monotonic, started_ms
                started_monotonic, started_ms = time.monotonic(), time.time() * 1000

            before_write()
            try:
                reply = await submit_request(self._rest.request, "POST", _PLACE_PATH, body=payload, validate=before_write)
                body = reply.body if isinstance(reply.body, dict) else {}
                success, data = body.get("success"), body.get("data")
                order_id = _order_id(data.get("orderId")) if isinstance(data, dict) else ""
                if reply.status >= 500 or (200 <= reply.status < 300 and type(success) is not bool):
                    # Only the search can confirm an ID from an incomplete reply.
                    acknowledged_at = None
                elif not 200 <= reply.status < 300 or not success:
                    return self._reject(reply, client_order_id)
                else:
                    acknowledged_at = time.monotonic()
                    if not order_id and not candidates:
                        with suppress(TimeoutError):
                            async with self._condition, asyncio.timeout(_ORDER_ID_TIMEOUT_SEC):
                                await self._condition.wait_for(lambda: bool(candidates))
            except NotSentError as exc:
                return exc.refusal(client_order_id)
            except TransportError:
                order_id, acknowledged_at = "", None
            except asyncio.CancelledError:
                # The stream can beat the POST response. Carry its observations
                # across a restart without starting a lookup or a cancellation.
                note_interrupted_order(await self._find_order(
                    leg, fingerprint, started_ms, client_order_id, allow_stream_only=True, hint="", interrupted=True,
                ))
                raise
            if acknowledged_at is None:
                return await self._reconcile(
                    leg, requested, client_order_id, fingerprint, started_ms, allow_stream_only=True, hint=order_id,
                )
            return await self._reconcile(
                leg, requested, client_order_id, fingerprint, started_ms, allow_stream_only=True,
                order_id=order_id, acknowledged_at=acknowledged_at, match_deadline=started_monotonic + self._match_window_sec,
            )

    def _bind_order(
        self, order_id: str, fingerprint: Fingerprint, client_order_id: str | None,
    ) -> bool:
        """Remember HTTP-only IDs too, without inventing a private report."""
        state = self._orders.get(order_id)
        if state is None:
            self._orders[order_id] = _OrderState(order_id, fingerprint, client_order_id)
        elif not state.matches(fingerprint) or not state.bind_client(client_order_id):
            return False
        elif None not in fingerprint:
            state.fingerprint = fingerprint
        return True

    @staticmethod
    def _identity_conflict(fingerprint: Fingerprint, client_order_id: str | None) -> ExecutionResult:
        return ExecutionResult(
            0, None, requested_qty=float(fingerprint[3]), client_order_id=client_order_id,
            unknown=True, ambiguous_order_id=True, reject_reason="Alpha order identity conflict",
        )

    async def _wait_terminal(
        self,
        order_id: str,
        deadline: float,
        *, observed: bool = False,
    ) -> _OrderState | None:
        async with self._condition:
            while True:
                state = self._orders.get(order_id)
                if state is not None and (state.terminal_observation is not None if observed else state.terminal):
                    return state
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return state
                try:
                    await asyncio.wait_for(self._condition.wait(), timeout=remaining)
                except TimeoutError:
                    return self._orders.get(order_id)

    def _sample_terminal_history(
        self, leg: LegKey, side: str, order_id: str, client_order_id: str | None,
        requested: float, created_at_ms: int, acknowledged_at: float,
    ) -> None:
        # The probe borrows the adapter while it is owned. Bursts neither queue
        # diagnostic work nor inherit the active order's request context.
        if (not self._history_sample_rate or self._closing or not timing_log.isEnabledFor(logging.INFO)
                or self._history_probe is not None and not self._history_probe.done()):
            return
        draw = random.random()
        if draw >= self._history_sample_rate:
            return
        delay = self._history_probe_delay_sec if draw >= self._history_sample_rate / 2 else 0.0
        self._history_probe = asyncio.create_task(
            self._compare_terminal_history(leg, side, order_id, client_order_id, requested,
                                           created_at_ms, acknowledged_at, delay),
            name="alpha-terminal-probe", context=VenueBudget.context("background"),
        )

    async def _compare_terminal_history(
        self, leg: LegKey, side: str, order_id: str, client_order_id: str | None,
        requested: float, created_at_ms: int, acknowledged_at: float, delay: float,
    ) -> None:
        # Use independent evidence. In the trading path order rows also merge
        # stream fills, which would make an incomplete history row look ready.
        with diagnostic_output():
            deadline = acknowledged_at + self._match_window_sec + _CANCEL_TERMINAL_TIMEOUT_SEC
            started = received = status = history = history_status = None
            outcome = "stream_already_ready"
            try:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError
                async with asyncio.timeout(remaining):
                    probe_at = acknowledged_at + delay
                    if probe_at > time.monotonic():
                        await self._wait_terminal(order_id, probe_at, observed=True)
                    state = self._matching_order(leg, side, order_id)
                    if state is None or state.terminal_observation is None:
                        started = time.monotonic()
                        reply, rows = await self._history_rows(leg, side, order_id, created_at_ms)
                        received, status = time.monotonic(), reply.status
                        if not self._success(status, reply.body):
                            outcome = "http_error"
                        elif not rows:
                            outcome = "missing"
                        elif len(rows) != 1:
                            outcome = "unusable"
                        elif (terminal_status := str(rows[0].get("status") or "").upper()) not in _TERMINAL:
                            outcome = "nonterminal"
                        else:
                            result = self._order_row_result(leg, requested, client_order_id, rows[0])
                            price = result.avg_price
                            priced_terminal = not result.filled_qty or (price is not None and math.isfinite(price) and price > 0)
                            if not result.unknown and priced_terminal:
                                history = result
                                history_status = terminal_status
                            outcome = "terminal" if history is not None else "unusable"
            except TimeoutError:
                outcome = "timeout"
            except NotSentError as exc:
                outcome = "rate_limited" if exc.reject_class is RejectClass.RATE_LIMIT else "not_sent"
            except TransportError:
                outcome = "transport_error"
            except (ValueError, TypeError, OverflowError):
                outcome = "unusable"
            await self._wait_terminal(order_id, deadline, observed=True)
            state = self._matching_order(leg, side, order_id)
            stream = state.terminal_observation if state is not None else None
            stream_status, stream_qty, stream_price, stream_at = stream or (None, None, None, None)

            def elapsed(at):
                return round((at - acknowledged_at) * 1000, 3) if at is not None else None

            record_timing(
                "alpha_terminal_probe", acknowledged_at, finished_at=time.monotonic(), force=True, exchange=self.exchange,
                account_id=diagnostic_name(getattr(self, "account_id", None)),
                client_order_id=diagnostic_name(client_order_id), exchange_order_id=diagnostic_name(order_id),
                symbol=diagnostic_name(leg.raw_symbol), side=side, delay_ms=round(delay * 1000, 3),
                history_outcome=outcome, history_http_status=status,
                history_request_ms=elapsed(started), history_response_ms=elapsed(received),
                history_status=history_status, history_qty=history.filled_qty if history else None,
                history_price=history.avg_price if history else None,
                stream_terminal_ms=elapsed(stream_at), stream_status=stream_status,
                stream_qty=float(stream_qty) if stream_qty is not None else None,
                stream_price=float(stream_price) if stream_price is not None else None,
            )

    async def _cancel(
        self,
        order_id: str,
        symbol: str,
    ) -> None:
        reply: HttpResult | None = None
        for attempt in range(_CANCEL_REQUEST_TRIES):
            if attempt:
                state = await self._wait_terminal(order_id, time.monotonic() + self._reconcile_delay_sec)
                if state is not None and state.terminal:
                    return
            try:
                reply = await self._rest.request(
                    "POST",
                    _CANCEL_PATH,
                    body={"orderId": order_id, "symbol": symbol},
                )
            except TransportError:
                continue
            status, body = reply
            if (
                status == 200
                and isinstance(body, dict)
                and body.get("success") is True
            ):
                return
            reject_class = classify(
                status,
                body.get("code") if isinstance(body, dict) else None,
                str(
                    body.get("message") or body.get("msg") or ""
                    if isinstance(body, dict)
                    else body
                ),
            )
            if reject_class is RejectClass.PERMISSION or (status != 429 and status < 500):
                break

        # A cancel rejection can race a fill. The caller must still wait/query
        # the original order instead of treating this as a placement reject.
        status, body = reply if reply is not None else (0, {})
        log.warning(
            "Alpha cancel rejected order_id_suffix=%s HTTP %s code=%s",
            order_id[-6:],
            status,
            body.get("code") if isinstance(body, dict) else None,
        )

    def _matching_order(self, leg, side, exchange_order_id):
        """A bound order must retain its symbol and direction on every read."""
        side = side.upper() if isinstance(side, str) else None
        if (leg.exchange != self.exchange or leg.market != MARKET_DEX
                or exchange_order_id is None or side not in ("BUY", "SELL")):
            return None
        state = self._orders.get(_order_id(exchange_order_id))
        if state is None or not state.status or state.fingerprint[:2] != (leg.raw_symbol.upper(), side):
            return None
        return state

    def cached_order_result(self, leg, requested, client_order_id, *,
                            exchange_order_id=None, side=None, **_fingerprint):
        """Only an exact, already bound venue ID can prove a local result."""
        state = self._matching_order(leg, side, exchange_order_id)
        if state is None or not state.confirmed or not state.bind_client(client_order_id):
            return None
        return self._state_result(leg, requested, client_order_id, state)

    async def reconcile_order(
        self,
        leg: LegKey,
        requested_qty: float,
        client_order_id: str,
        *,
        side: str | None = None,
        planned_price: float | None = None,
        created_at_ms: int | None = None,
        exchange_order_id: str | None = None,
        known_fill: ExecutionResult | None = None,
        reduce_only: bool = False,
    ) -> ExecutionResult:
        if exchange_order_id is not None or known_fill is not None:
            order_id = _order_id(exchange_order_id)
            if not order_id or side not in ("buy", "sell") or type(created_at_ms) is not int or created_at_ms <= 0:
                return self._unknown(requested_qty, client_order_id, order_id,
                                     "Alpha bound order recovery identity is incomplete")
            if known_fill is not None:
                if known_fill.exchange_order_id != order_id or known_fill.client_order_id != client_order_id:
                    return self._unknown(requested_qty, client_order_id, None, "Alpha order identity conflict")
                # Saved execution constrains a lookup. Only the venue can finish it.
                known_fill = replace(known_fill, unknown=True)
            async with self._track_orders(order_id):
                if not self._bind_order(order_id, (leg.raw_symbol.upper(), side.upper(), None, None), client_order_id):
                    return self._unknown(requested_qty, client_order_id, None, "Alpha order identity conflict")
                return await self._finish_bound(
                    leg, requested_qty, client_order_id, order_id, side=side,
                    created_at_ms=created_at_ms, known=known_fill, read_first=True,
                )
        if side not in ("buy", "sell") or planned_price is None or type(created_at_ms) is not int or created_at_ms <= 0:
            return self._unknown(requested_qty, client_order_id, None, "Alpha recovery fingerprint is incomplete")
        qty_wire, price_wire, local_reject = prepare_order(
            await self._meta_or_none(leg), side, requested_qty, planned_price, client_order_id, reduce_only=reduce_only,
        )
        if local_reject is not None:
            return self._unknown(requested_qty, client_order_id, None, "Alpha fingerprint cannot be rebuilt")
        fingerprint = self._fingerprint(leg.raw_symbol, side, price_wire, qty_wire)
        async with self._track_orders(fingerprint, created_at_ms):
            return await self._reconcile(leg, requested_qty, client_order_id, fingerprint, created_at_ms, allow_stream_only=False)

    async def execution_fees(self, leg, result, **fingerprint):
        # Guard already has the terminal execution, possibly from REST. A late
        # trade need only prove the fees for that exact side and quantity.
        state = self._matching_order(leg, fingerprint.get("side"), result.exchange_order_id)
        if (state is None or float(state.executed) != result.filled_qty or state.status_qty not in (None, state.executed)
                or not state.bind_client(result.client_order_id)):
            return result
        fees = self._state_fees(leg, state)
        return replace(result, fees=fees) if fees else result

    async def _reconcile(
        self, leg: LegKey, requested: float, client_order_id: str | None, fingerprint: Fingerprint,
        created_at_ms: float, *, allow_stream_only: bool, order_id: str = "", hint: str = "",
        acknowledged_at: float | None = None, match_deadline: float | None = None,
    ) -> ExecutionResult:
        """An explicit placement ID wins. Otherwise every observed source must agree."""
        saved = dispatch_details() or {}
        rows = []
        if not order_id:
            found = await self._find_order(
                leg, fingerprint, created_at_ms, client_order_id, allow_stream_only=allow_stream_only,
                hint=hint or saved.get("candidateOrderId", ""),
            )
            if isinstance(found, ExecutionResult):
                return replace(found, requested_qty=requested)
            order_id, rows = found
        if not self._bind_order(order_id, fingerprint, client_order_id):
            return self._identity_conflict(fingerprint, client_order_id)

        # Only interpret execution evidence once the order is verified.
        known = None
        if saved.get("candidateOrderId") == order_id and saved.get("filledQty"):
            known = ExecutionResult(saved["filledQty"], saved.get("avgPrice"), requested_qty=requested,
                                    fees=tuple(ExecutionFee(**fee) for fee in saved.get("fees", ())),
                                    client_order_id=client_order_id, exchange_order_id=order_id, unknown=True)
        if rows:
            known, terminal = self._order_evidence(leg, requested, client_order_id, order_id, fingerprint[1], rows, known)
            if terminal:
                return known
        elif acknowledged_at is not None:
            with diagnostic_output():
                self._sample_terminal_history(
                    leg, fingerprint[1], order_id, client_order_id, requested, int(created_at_ms), acknowledged_at,
                )
        return await self._finish_bound(
            leg, requested, client_order_id, order_id, side=fingerprint[1],
            created_at_ms=int(created_at_ms), known=known, match_deadline=match_deadline,
        )

    async def _find_order(
        self, leg: LegKey, fingerprint: Fingerprint, created_at_ms: float, client_order_id: str | None,
        *, allow_stream_only: bool, hint: str, interrupted: bool = False,
    ) -> tuple[str, list[dict]] | ExecutionResult:
        # Only full fingerprints identify candidates. Once identified, every
        # observation of that ID on the same market side constrains its fill.
        matched: set[str] = set()
        rest: dict[str, list[dict]] = {}

        def reports() -> set[str]:
            return {oid for oid in self._pending[fingerprint]
                    if (state := self._orders[oid]).complete_report
                    and _created_in_attempt(state.created_ms, created_at_ms)}

        def conflict(ids: set[str]) -> bool:
            if len(ids) > 1 or (hint and ids and hint not in ids):
                return True
            if ids:
                state = self._orders.get(next(iter(ids)))
                # A REST match cannot override an earlier observation or a
                # known creation time outside this submission's window.
                return state is not None and (
                    state.first_seen_ms < created_at_ms
                    or state.created_ms is not None and not _created_in_attempt(state.created_ms, created_at_ms)
                )
            # A pre-write report cannot become eligible on a later, earlier-dated retry.
            return allow_stream_only and any(
                state.client_order_id is None and state.fingerprint == fingerprint
                and state.first_seen_ms < created_at_ms and _created_in_attempt(state.first_seen_ms, created_at_ms)
                for state in self._orders.values()
            )

        async def unresolved() -> ExecutionResult:
            requested = float(fingerprint[3])
            while True:
                ids = matched | reports()
                if conflict(ids):
                    return self._identity_conflict(fingerprint, client_order_id)
                oid = next(iter(ids), hint)
                if not oid:
                    break
                observed, _ = self._order_evidence(
                    leg, requested, client_order_id, oid, fingerprint[1], rest.get(oid, ()),
                )
                try:
                    # Re-read memory after a write. An unchanged observation
                    # returns synchronously, without another SQL or venue call.
                    if not await checkpoint_candidate(oid, observed):
                        break
                except Exception as exc:
                    log.error("Alpha candidate checkpoint failed error=%s", type(exc).__name__)
                    return self._identity_conflict(fingerprint, client_order_id)
            return self._unknown(requested, client_order_id, None, "Alpha order not found")

        if interrupted:
            return await unresolved()
        lookups = () if allow_stream_only and reports() else (
            (_OPEN_ORDERS_PATH, {"side": fingerprint[1]}),
            (_HISTORY_PATH, self._history_params(int(created_at_ms))),
        )
        complete = True
        try:
            for path, params in lookups:
                if (ids := matched | reports()) and conflict(ids):
                    break
                try:
                    status, body = await self._rest.request("GET", path, params=params)
                except TransportError:
                    status, body = 0, None
                rows = self._rows(body.get("data")) if self._success(status, body) else None
                if rows is None:
                    complete = False
                    break
                for row in rows:
                    if not isinstance(row, dict):
                        complete = False
                        continue
                    if not self._same_market_side(row, fingerprint[0], fingerprint[1]):
                        continue
                    oid = _order_id(row.get("orderId"))
                    if oid:
                        rest.setdefault(oid, []).append(row)
                    if not self._row_matches(row, fingerprint, created_at_ms):
                        continue
                    if not oid:
                        complete = False
                        continue
                    state = self._orders.get(oid)
                    if state is None or state.client_order_id in (None, client_order_id):
                        matched.add(oid)
            ids = matched | reports()
            if conflict(ids):
                return self._identity_conflict(fingerprint, client_order_id)
            if ids and ((allow_stream_only and reports()) or (complete and matched)):
                oid, = ids
                claimed = await order_id_claimed(oid)
                if conflict(matched | reports()):
                    return self._identity_conflict(fingerprint, client_order_id)
                if not claimed:
                    return oid, rest.get(oid, [])
                return self._unknown(float(fingerprint[3]), client_order_id, None, "Alpha order already claimed")
            return await unresolved()
        except (Exception, asyncio.CancelledError):
            note_interrupted_order(await unresolved())
            raise

    async def _finish_bound(
        self, leg: LegKey, requested: float, client_order_id: str | None, order_id: str,
        *, side: str, created_at_ms: int, known: ExecutionResult | None = None,
        match_deadline: float | None = None, read_first: bool = False,
    ) -> ExecutionResult:
        """One bound ID for the match window, cancellation and recovery."""
        cause = "Alpha cancel outcome is unconfirmed"
        known = known or self._unknown(requested, client_order_id, order_id, cause)

        def observe() -> bool:
            nonlocal known
            state = self._matching_order(leg, side, order_id)
            if state is None:
                return False
            known = preserve_execution_evidence(known, self._state_result(leg, requested, client_order_id, state))
            return state.terminal

        async def history() -> bool:
            nonlocal known
            try:
                _, rows = await self._history_rows(leg, side, order_id, created_at_ms)
            except TransportError:
                rows = ()
            if rows:
                known, terminal = self._order_evidence(leg, requested, client_order_id, order_id, side, rows, known)
                if terminal:
                    return True
            return observe()

        try:
            if match_deadline is not None:
                await self._wait_terminal(order_id, match_deadline)
            terminal = observe()
            # Terminal status rules out cancellation even when Guard still
            # needs the average price from history for this exact order.
            if read_first and (known.unknown or (known.filled and known.avg_price is None)):
                terminal = await history() or terminal
            if terminal:
                return known
            # A cancel can remove the only row identifying this order. Persist
            # its ID and cumulative fill first, then recheck for a racing fill.
            while True:
                saved = known
                await checkpoint_order(saved)
                if observe():
                    return known
                if known == saved:
                    break
            await self._cancel(order_id, leg.raw_symbol)
            if match_deadline is not None:
                await self._wait_terminal(order_id, time.monotonic() + _CANCEL_TERMINAL_TIMEOUT_SEC)
            if observe() or await history():
                return known
            return replace(known, unknown=True, reject_class=None, reject_reason=cause)
        except (Exception, asyncio.CancelledError):
            observe()
            note_interrupted_order(replace(known, unknown=True, reject_class=None, reject_reason=cause))
            raise

    async def _history_rows(self, leg: LegKey, side: str, order_id: str,
                            created_at_ms: int) -> tuple[HttpResult, list[dict]]:
        reply = await self._rest.request("GET", _HISTORY_PATH, params=self._history_params(created_at_ms))
        status, body = reply
        if not self._success(status, body):
            return reply, []
        symbol, side = leg.raw_symbol.upper(), side.upper()
        return reply, [
            row for row in self._rows(body.get("data")) or ()
            if isinstance(row, dict) and _order_id(row.get("orderId")) == order_id
            and self._same_market_side(row, symbol, side)
        ]

    @staticmethod
    def _same_market_side(row: dict, symbol: str, side: str) -> bool:
        return (str(row.get("symbol") or "").upper() == symbol
                and str(row.get("side") or "").upper() == side)

    @staticmethod
    def _history_params(created_at_ms: int) -> dict:
        now_ms = int(time.time() * 1000)
        return {
            "page": 1,
            "rows": 50,
            "orderStatus": "FILLED,PARTIALLY_FILLED,EXPIRED,CANCELED,REJECTED",
            "startTime": max(0, created_at_ms - 60_000),
            "endTime": max(
                created_at_ms + 60_000,
                min(now_ms, created_at_ms + 10 * 60_000),
            ),
            "kind": "LIMIT",
        }

    @staticmethod
    def _rows(value: object) -> list | None:
        if isinstance(value, dict):
            for key in ("rows", "list", "orders", "data"):
                if isinstance(value.get(key), list):
                    value = value[key]
                    break
        return value if isinstance(value, list) else None

    @staticmethod
    def _success(status: int, body: object) -> bool:
        return (
            status == 200
            and isinstance(body, dict)
            and body.get("success") is True
            and str(body.get("code") or "") in {"", "000000"}
        )

    def _row_matches(self, row: dict, fingerprint: Fingerprint, created_at_ms: float) -> bool:
        try:
            row_qty = row.get("origQty", row.get("quantity"))
            row_time = row.get("time") or row.get("orderCreationTime") or row.get("createTime")
            return _created_in_attempt(_creation_time(row_time), created_at_ms) and self._fingerprint(
                row.get("symbol"), row.get("side"), row.get("price"), row_qty,
            ) == fingerprint
        except (TypeError, ValueError, OverflowError):
            return False

    def _state_result(
        self,
        leg: LegKey,
        requested: float,
        client_order_id: str | None,
        state: _OrderState,
    ) -> ExecutionResult:
        if state.status == "REJECTED" and state.confirmed and not state.executed:
            return replace(
                ExecutionResult.rejected(
                    RejectClass.OTHER,
                    "Alpha matching engine rejected the order",
                    client_order_id,
                ),
                exchange_order_id=state.order_id,
            )
        filled = float(state.executed)
        avg = state.fill_price if filled > 0 else None
        return ExecutionResult(
            filled_qty=filled,
            avg_price=float(avg) if avg is not None else None,
            requested_qty=requested,
            fees=self._state_fees(leg, state),
            client_order_id=client_order_id,
            exchange_order_id=state.order_id,
            unknown=not state.confirmed,
            reject_reason=zero_fill_reason(state.status, filled) if state.confirmed else None,
        )

    def _state_fees(self, leg: LegKey, state: _OrderState) -> tuple[ExecutionFee, ...]:
        if state.executed <= 0 or state.fee_quantity != state.executed:
            return ()
        return tuple(
            ExecutionFee(self._fee_asset(leg, coin), float(amount))
            for coin, amount in state.fees.items()
        ) or (ExecutionFee(leg.quote_asset, 0),)

    def _order_evidence(
        self, leg: LegKey, requested: float, client_order_id: str | None, order_id: str,
        side: str, rows: Iterable[dict], known: ExecutionResult | None = None,
    ) -> tuple[ExecutionResult | None, bool]:
        """Merge all observations for one ID. A terminal row stops cancellation
        even when a conflicting quantity leaves the outcome unknown."""
        state = self._matching_order(leg, side, order_id)
        if state is not None:
            known = preserve_execution_evidence(known, self._state_result(leg, requested, client_order_id, state))
        # REST rows are not a timeline. Open snapshots set the minimum fill.
        # Only a consistent final result can confirm it.
        partials: list[ExecutionResult] = []
        finals: list[ExecutionResult] = []
        for row in rows:
            group = finals if str(row.get("status") or "").upper() in _TERMINAL else partials
            group.append(self._order_row_result(leg, requested, client_order_id, row))
        for group in (partials, finals):
            if not group:
                continue
            result = group[0]
            if len(group) > 1:
                result = max(group, key=lambda r: (r.filled_qty, r.avg_price is not None))
                price_conflict = any(
                    r.filled_qty == result.filled_qty and r.avg_price not in (None, result.avg_price) for r in group
                )
                final_conflict = group is finals and any(
                    r.filled_qty != result.filled_qty or r.status != result.status for r in group
                )
                if price_conflict or final_conflict:
                    result = replace(result, unknown=True, reject_class=None, reject_reason="conflicting Alpha order rows",
                                     avg_price=None if price_conflict else result.avg_price)
            known = preserve_execution_evidence(known, result)
        return known, bool(finals)

    def _order_row_result(
        self,
        leg: LegKey,
        requested: float,
        client_order_id: str | None,
        row: dict,
    ) -> ExecutionResult:
        status = str(row.get("status") or "").upper()
        order_id = _order_id(row.get("orderId")) or None
        quantity = _executed_quantity(row.get("executedQty"), status)
        if quantity is None:
            result = self._unknown(
                requested,
                client_order_id,
                order_id,
                "invalid terminal executedQty",
            )
        elif status == "REJECTED" and not quantity:
            result = replace(
                ExecutionResult.rejected(
                    RejectClass.OTHER,
                    str(row.get("rejectReason") or "Alpha order rejected"),
                    client_order_id,
                ),
                exchange_order_id=order_id,
            )
        else:
            filled = float(quantity)
            price = _fill_price(quantity, row.get("avgPrice"), row.get("cumQuote") or row.get("cumulativeQuoteQty"))
            result = ExecutionResult(
                filled_qty=filled,
                avg_price=float(price) if price is not None else None,
                requested_qty=requested,
                client_order_id=client_order_id,
                exchange_order_id=order_id,
                unknown=status not in _TERMINAL,
                reject_reason=zero_fill_reason(status, filled),
            )
        return result

    @staticmethod
    def _fee_asset(leg: LegKey, asset: str) -> str:
        internal_base = BinanceAlphaAdapter._internal_base(leg)
        return leg.base_asset if asset.upper() == internal_base else asset

    @staticmethod
    def _fingerprint(
        symbol: object,
        side: object,
        price: object,
        quantity: object,
    ) -> Fingerprint:
        return (
            str(symbol).upper(),
            str(side).upper(),
            _order_term(price),
            _order_term(quantity),
        )

    async def available_funds(self, leg: LegKey):
        self._require_leg(leg)
        row = await self._payment_asset(leg.quote_asset)
        return sum(free for _, free in self._payment_wallets(row))

    async def _payment_asset(self, asset: str) -> dict:
        """The asset's row in the wallets a buy can be paid from; empty if none holds it."""
        reply = await self._rest.request(
            "POST",
            _PAYMENT_ASSETS_PATH,
            body={
                "includeWallets": [wallet for _, wallet in _PAYMENT_WALLETS],
                "includeEq": False,
            },
        )
        status, body = reply
        try:
            check_binance_alpha_session(status, body)
        except CredentialVerificationError as exc:
            raise NotSentError(str(exc), reject_class=RejectClass.PERMISSION) from exc
        except CredentialVerificationUnavailable as exc:
            rate_limited = status in {418, 429}
            raise NotSentError(
                str(exc),
                reject_class=RejectClass.RATE_LIMIT if rate_limited else RejectClass.ROUTE_UNAVAILABLE,
                retry_after_sec=reply.retry_after_sec if rate_limited else None,
            ) from exc
        if (
            status != 200
            or not isinstance(body, dict)
            or body.get("success") is not True
        ):
            raise TransportError(f"Alpha payment balances unavailable: HTTP {status}")
        rows = body.get("data")
        if not isinstance(rows, list) or any(
            not isinstance(row, dict)
            or not isinstance(row.get("asset"), str)
            or not row["asset"]
            for row in rows
        ):
            raise TransportError("Alpha payment balances have an invalid shape")
        matches = [row for row in rows if row["asset"] == asset]
        if len(matches) > 1:
            raise TransportError("Alpha payment balances contain duplicate quote assets")
        return matches[0] if matches else {}

    @staticmethod
    def _payment_wallets(row: dict) -> Iterator[tuple[str, Decimal]]:
        """Each wallet's free amount in spending order, read only as far as it is needed."""
        if not row:
            return
        for field, wallet in _PAYMENT_WALLETS:
            if field not in row:
                raise TransportError("Alpha payment balance is missing a wallet")
            balance = row[field]
            if balance is None:
                continue  # The asset is not held in this wallet.
            try:
                available = _decimal(balance.get("free") if isinstance(balance, dict) else None)
            except ValueError as exc:
                raise TransportError(
                    "Alpha payment balance has an invalid free quantity"
                ) from exc
            if available < 0:
                raise TransportError("Alpha payment balance has a negative free quantity")
            yield wallet, available

    async def _place_payload(
        self,
        leg: LegKey,
        side: str,
        qty_wire: str,
        price_wire: str,
    ) -> dict:
        quantity = _decimal(qty_wire)
        price = _decimal(price_wire)
        if side == "BUY":
            row = await self._payment_asset(leg.quote_asset)
            remaining = quantity * price
            payments = []
            for wallet, available in self._payment_wallets(row):
                amount = min(available, remaining)
                if amount > 0:
                    payments.append({
                        "amount": format(amount, "f"), "paymentWalletType": wallet,
                    })
                    remaining -= amount
                if remaining == 0:
                    break
            if remaining > 0:
                raise NotSentError(
                    f"Insufficient available {leg.quote_asset} in Spot and Funding",
                    reject_class=RejectClass.INSUFFICIENT_FUNDS,
                )
        else:
            payments = [{"amount": float(quantity), "paymentWalletType": "ALPHA"}]
        return {
            "baseAsset": self._internal_base(leg),
            "quoteAsset": leg.quote_asset,
            "side": side,
            "price": float(price),
            "quantity": float(quantity),
            "paymentDetails": payments,
            "orderType": "LIMIT",
        }

    @staticmethod
    def _internal_base(leg: LegKey) -> str:
        raw = leg.raw_symbol.upper()
        quote = leg.quote_asset.upper()
        if not quote or not raw.endswith(quote):
            raise ValueError(f"Alpha symbol {leg.raw_symbol} does not end in {quote}")
        base = raw[: -len(quote)]
        if not base.startswith("ALPHA_"):
            raise ValueError(f"Alpha symbol {leg.raw_symbol} has an invalid internal base")
        return base

    @staticmethod
    def _require_leg(leg: LegKey) -> None:
        if leg.exchange != "binalpha" or leg.market != MARKET_DEX:
            raise ValueError(
                f"Binance Alpha supports only binalpha/{MARKET_DEX}, got {leg.id}"
            )
        if not leg.quote_asset:
            raise ValueError("Binance Alpha trading requires the catalog quote asset")

    @staticmethod
    def _unknown(
        requested: float,
        client_order_id: str | None,
        order_id: str | None,
        reason: str,
    ) -> ExecutionResult:
        return ExecutionResult(
            filled_qty=0.0,
            avg_price=None,
            requested_qty=requested,
            client_order_id=client_order_id,
            exchange_order_id=order_id,
            unknown=True,
            reject_reason=reason,
        )

    @staticmethod
    def _reject(
        reply: HttpResult,
        client_order_id: str | None,
    ) -> ExecutionResult:
        status, body = reply
        code = body.get("code") if isinstance(body, dict) else None
        message = (
            body.get("message") or body.get("msg") or ""
            if isinstance(body, dict)
            else str(body)[:200]
        )
        reject_class = classify(status, code, str(message))
        return ExecutionResult.rejected(
            reject_class,
            f"{code} {message}".strip(),
            client_order_id,
            reply.retry_after_sec
            if reject_class is RejectClass.RATE_LIMIT
            else None,
        )
