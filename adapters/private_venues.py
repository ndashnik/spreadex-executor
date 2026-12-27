"""Private wire dialects. Protocol addresses and heartbeat rules are venue facts."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import math
import time
from urllib.parse import urlencode

from executor.adapters.bybit import TERMINAL_ORDER_STATUSES as BYBIT_TERMINAL, bybit_liquidation_price
from executor.adapters.credentials import MARGIN_MODES
from executor.adapters.grvt import position as grvt_position
from executor.adapters.grvt import wire_client_id as grvt_client_id
from executor.adapters.hyperliquid import _cloid, order_execution, spot_balance
from executor.adapters.kucoin import MARGIN_MODES as KUCOIN_MARGIN_MODES
from executor.adapters.kucoin import log_futures_short_fill
from executor.adapters.okx import parse_position_contracts
from executor.adapters.private import FRAME_CLOCK, REST_CLOCK, SHARED_CLOCK
from executor.adapters.quant import parse_fees, parse_nonnegative_quantity, zero_fill_reason
from executor.adapters.rest import NotSentError, TransportError
from executor.capacity import add_qty, exact, scale_qty
from executor.common.contracts import GATE_DECIMAL_SIZE
from executor.execution import (
    OPEN_INTEREST_LIMIT,
    ExecutionFee,
    ExecutionResult,
    PositionSnapshot,
    RejectClass,
    parse_liquidation_price,
)
from executor.grvt import StreamSequence, decimal_field, event_ms
from executor.grvt import subscribe as grvt_subscribe
from executor.lighter import LIGHTER_VENUES
from executor.models import MARKET_PERP, MARKET_SPOT, LegKey
from executor.position_diagnostics import (
    diagnostic_name,
    diagnostic_number,
    position_mode_error,
    record_position_diagnostic,
)
from executor.retry import venue_ms

log = logging.getLogger(__name__)

# A listen key lapses 60 minutes after it was last renewed, and the venue may keep
# the socket open while it sends nothing more: every listen-key stream renews it
# halfway through.
LISTEN_KEY_TTL_SEC = 60 * 60.0
LISTEN_KEY_RENEW_SEC = LISTEN_KEY_TTL_SEC / 2


def _number(value):
    return float(value or 0)


class Stream:
    heartbeat_sec = 20.0
    market = "account"
    handshake_headers = None
    wait_for_frame_after_rest = False
    carries_execution_fees = True
    balance_settlement_market = None
    position_trade_market = None
    rest_publication_market = None

    # What dates a position: see SHARED_CLOCK, FRAME_CLOCK and REST_CLOCK.
    def position_clock(self, leg):
        return SHARED_CLOCK

    @property
    def subscription_valid(self) -> bool:
        """Whether an established subscription can still authenticate updates."""
        return True

    def __init__(self, adapter, settings, credentials, market):
        self.adapter, self.settings, self.credentials = adapter, settings, credentials
        self.pending = []

    def sign(self, value, *, encoded=False, digest=hashlib.sha256):
        value = hmac.new(self.credentials.require("apiSecret").encode(), value.encode(), digest).digest()
        return base64.b64encode(value).decode() if encoded else value.hex()

    async def command(self, ws, payload, accepted):
        await ws.send(json.dumps(payload))
        async with asyncio.timeout(self.settings.ws_data_timeout_sec):
            while True:
                raw = await ws.recv()
                if not isinstance(raw, bytes):
                    value = json.loads(raw)
                    if (value.get("error") or value.get("event") == "error" or value.get("success") is False
                        or value.get("channel") == "error"
                        or (value.get("event") == "login" and str(value.get("code", "0")) != "0")):
                        raise TransportError("private subscription rejected")
                    if accepted(value):
                        return value
                if len(self.pending) >= 128:
                    raise TransportError("private subscription acknowledgement missing")
                self.pending.append(raw)

    async def keepalive(self, ws):
        return False

    async def close(self):
        """Release any venue-owned subscription resource, without closing REST."""

    @staticmethod
    def is_pong(raw):
        if raw == "pong":
            return True
        if isinstance(raw, bytes):
            return False
        value = json.loads(raw)
        return (value.get("op") == "pong" or value.get("ret_msg") == "pong"
                or value.get("type") == "pong" or value.get("msg") == "PONG"
                or value.get("result") == "pong"
                or str(value.get("channel", "")).endswith((".pong", "rs.pong"))
                or value.get("channel") == "pong")

    # Unwatched instruments and coins are skipped before their numbers are
    # read: one malformed balance elsewhere in the account is not our concern.
    parse_liquidation = staticmethod(parse_liquidation_price)

    def position(self, feed, symbol, qty, price, stamp, *, source_time_ms=None, liquidation_price=None,
                 liquidation_stamp=None, margin_mode=None, position_trade=None, order_margin_mode=None):
        if not feed.watches("perp:" + symbol):
            return
        qty, price = _number(qty), _number(price)
        feed.update("perp:" + symbol, PositionSnapshot(
            qty, price if qty and price > 0 else None, source_time_ms=source_time_ms,
            liquidation_price=self.parse_liquidation(liquidation_price) if qty else None,
            liquidation_stamp=liquidation_stamp if qty else None,
            margin_mode=margin_mode if qty else None,
            order_margin_mode=order_margin_mode if qty else None,
        ), stamp, position_trade=position_trade)

    @staticmethod
    def balance(feed, coin, total, available, stamp, *, source_time_ms=None, settlement=None):
        """``total``/``available`` are numbers or callables read only for a watched coin."""
        key = "spot:" + coin.upper()
        if not feed.watches(key):
            return
        total, available = (value() if callable(value) else _number(value) for value in (total, available))
        feed.update(key, PositionSnapshot(total, None, available, source_time_ms=source_time_ms), stamp,
                    settlement=settlement)

    @staticmethod
    def order(feed, market, symbol, client_id=None, exchange_id=None, side=None):
        order = feed.find_order(market, symbol, client_id, exchange_id)
        if order is not None and side is not None and str(side).lower() != order.side:
            raise ValueError("private execution side mismatch")
        return order

    @staticmethod
    def execution(feed, order, result, terminal, *, position_trade=None):
        if order is not None:
            feed.update_order(order, filled=result.filled_qty, price=result.avg_price,
                terminal=terminal and not result.unknown, fees=result.fees,
                stamp=result.filled_at_ms, allows_overfill=result.allows_overfill,
                reject_class=result.reject_class, reject_reason=result.reject_reason,
                needs_fill_time=result.needs_fill_time, position_trade=position_trade)


class BybitStream(Stream):
    parse_liquidation = staticmethod(bybit_liquidation_price)
    # Linear positions from REST and the private stream share updatedTime.
    wait_for_frame_after_rest = True

    async def url(self):
        return "wss://stream.bybit.com/v5/private"

    async def subscribe(self, ws):
        expires = int(time.time() * 1000) + 10000
        await self.command(ws, {"op": "auth", "args": [self.credentials.require("apiKey"), expires, self.sign(f"GET/realtime{expires}")]}, lambda v: v.get("op") == "auth" and v.get("success") is True)
        await self.command(ws, {"op": "subscribe", "args": ["position.linear", "wallet", "order", "execution"]}, lambda v: v.get("op") == "subscribe" and v.get("success") is True)

    async def keepalive(self, ws):
        await ws.send(json.dumps({"op": "ping"}))
        return True

    async def receive(self, feed, raw):
        value = json.loads(raw)
        topic = value.get("topic", "")
        created_at = value.get("creationTime", 0)
        liquidation_time = created_at if type(created_at) is int and created_at > 0 else None
        for row in value.get("data", []):
            if topic.split(".", 1)[0] in {"order", "execution"}:
                market = "perp" if row.get("category") == "linear" else "spot" if row.get("category") == "spot" else None
                if market is None:
                    continue
                order = self.order(feed, market, row["symbol"], row.get("orderLinkId"), row.get("orderId"), row.get("side"))
                if order is None:
                    continue
                if topic.split(".", 1)[0] == "execution":
                    charges = (ExecutionFee(str(row["feeCurrency"]), float(row["execFee"])),) if row.get("feeCurrency") and row.get("execFee") is not None else ()
                    stamp = int(row["execTime"])
                    feed.update_trade(order, identity=row["execId"], qty=float(row["execQty"]),
                        price=float(row["execPrice"]), fees=charges, stamp=stamp)
                    if market == MARKET_PERP:
                        record_position_diagnostic(
                            logging.INFO, "bybit_perp_execution", observed_at_ns=time.monotonic_ns(),
                            exchange="bybit", market=market, symbol=diagnostic_name(row["symbol"]),
                            account_id=diagnostic_name(getattr(self.adapter, "account_id", None)),
                            generation=feed.generation, wire_seq=diagnostic_number(row.get("seq")),
                            client_order_id=order.client_id, fill_time_ms=stamp,
                        )
                else:
                    result = await self.adapter._row_result(order.leg, order.requested, order.client_id, row,
                        order.exchange_id)
                    self.execution(feed, order, result, row["orderStatus"] in BYBIT_TERMINAL)
            elif topic == "position.linear":
                if not feed.watches("perp:" + row["symbol"]):
                    continue
                if int(row["positionIdx"]) != 0:
                    feed.reject_position("perp:" + row["symbol"], position_mode_error(
                        "Bybit private position requires one-way mode", source="ws", rows=[row],
                        event=topic, envelope=value,
                    ), int(row["updatedTime"]))
                    continue
                qty = _number(row["size"])
                if qty and row["side"] not in ("Buy", "Sell"):
                    raise TransportError("Bybit private position side ambiguous")
                # updatedTime is the position clock REST reports too.
                updated = int(row["updatedTime"])
                signed_qty = -qty if row["side"] == "Sell" else qty
                # A frame can arrive after REST has already confirmed its quantity.
                record_position_diagnostic(
                    logging.INFO, "bybit_perp_position_frame", observed_at_ns=time.monotonic_ns(),
                    exchange="bybit", market=MARKET_PERP, symbol=diagnostic_name(row["symbol"]),
                    account_id=diagnostic_name(getattr(self.adapter, "account_id", None)),
                    generation=feed.generation, wire_seq=diagnostic_number(row.get("seq")),
                    frame_time_ms=updated or None, signed_qty=diagnostic_number(signed_qty),
                )
                self.position(feed, row["symbol"], signed_qty, row["entryPrice"],
                              updated, source_time_ms=updated or None, liquidation_price=row.get("liqPrice"),
                              liquidation_stamp=liquidation_time)
            elif topic == "wallet" and row.get("accountType") == "UNIFIED":
                stamp = int(created_at)
                for coin in row["coin"]:
                    def total(coin=coin):
                        return max(0.0, add_qty(_number(coin["walletBalance"]), -_number(coin.get("spotBorrow"))))
                    self.balance(feed, coin["coin"], total, lambda coin=coin, total=total: max(0.0, add_qty(total(), -_number(coin["locked"]))), stamp)


class OkxStream(Stream):
    position_trade_market = MARKET_PERP

    @staticmethod
    def trade_id(value) -> int:
        return int(value) if isinstance(value, str) and value.isascii() and value.isdecimal() else 0

    def __init__(self, adapter, settings, credentials, market):
        super().__init__(adapter, settings, credentials, market)
        # This subscription's latest position row of each instrument by
        # margin mode: one-way mode still keeps an instrument's cross and
        # isolated positions apart. Rows of every instrument are kept, so a
        # position opened before its instrument is watched is never missed.
        self.position_rows: dict[str, dict[str, tuple[int, int, float]]] = {}

    async def url(self):
        return "wss://ws.okx.com/ws/v5/private"

    async def subscribe(self, ws):
        self.position_rows = {}
        stamp = str(int(time.time()))
        await self.command(ws, {"op": "login", "args": [{"apiKey": self.credentials.require("apiKey"), "passphrase": self.credentials.require("passphrase"), "timestamp": stamp, "sign": self.sign(stamp + "GET/users/self/verify", encoded=True)}]}, lambda v: v.get("event") == "login" and v.get("code") == "0")
        for arg in ({"channel": "account"}, {"channel": "positions", "instType": "SWAP"}, {"channel": "orders", "instType": "ANY"}):
            await self.command(ws, {"op": "subscribe", "args": [arg]}, lambda v: v.get("event") == "subscribe" and v.get("arg") == arg)

    async def keepalive(self, ws):
        await ws.send("ping")
        return True

    async def receive(self, feed, raw):
        if raw == "pong":
            return
        value = json.loads(raw)
        if value.get("event") == "error":
            raise TransportError("OKX private stream rejected")
        channel = value.get("arg", {}).get("channel")
        data = value.get("data", [])
        if channel == "positions":
            await self._positions(feed, data, value)
            return
        for row in data:
            if channel == "orders":
                market = "perp" if row.get("instType") == "SWAP" else "spot" if row.get("instType") == "SPOT" else None
                if market is None:
                    continue
                order = self.order(feed, market, row["instId"], row.get("clOrdId"), row.get("ordId"), row.get("side"))
                if order is None:
                    continue
                result = self.adapter._row_result(
                    order.leg, order.requested, order.client_id, row, order.exchange_id,
                    multiplier=order.contract_multiplier,
                )
                trade_id = self.trade_id(row.get("tradeId"))
                if market == MARKET_PERP and row.get("tradeId"):
                    # Links a fill to the position frame that shows it.
                    record_position_diagnostic(
                        logging.INFO, "okx_perp_execution", observed_at_ns=time.monotonic_ns(),
                        exchange="okx", market=market, symbol=diagnostic_name(row["instId"]),
                        account_id=diagnostic_name(getattr(self.adapter, "account_id", None)),
                        generation=feed.generation, client_order_id=order.client_id,
                        trade_id=diagnostic_name(row["tradeId"]), fill_time_ms=venue_ms(row.get("fillTime")) or None,
                        filled_qty=diagnostic_number(result.filled_qty), state=diagnostic_name(row.get("state")),
                    )
                mode = row.get("tdMode")
                position_trade = ((mode, trade_id) if market == self.position_trade_market and trade_id
                                  and mode in MARGIN_MODES else None)
                self.execution(feed, order, result, row["state"] in {"filled", "canceled", "mmp_canceled"},
                               position_trade=position_trade)
            elif channel == "account":
                stamp = int(row.get("uTime", 0))
                for coin in row["details"]:
                    self.balance(feed, coin["ccy"], lambda coin=coin: max(0.0, _number(coin["cashBal"])),
                                 lambda coin=coin: max(0.0, _number(coin["availBal"])), int(coin.get("uTime", stamp)))

    async def _positions(self, feed, data, envelope):
        positions = []
        incomplete = set()
        for row in data:
            side = row.get("posSide")
            qty = 0.0
            if side == "net":
                qty = parse_position_contracts(row.get("pos"))
                if qty is None or row.get("mgnMode") not in MARGIN_MODES:
                    incomplete.add(row["instId"])
                    continue
            elif side not in ("long", "short"):
                incomplete.add(row["instId"])
                continue
            positions.append((row, qty))

        for instrument in incomplete:
            key = "perp:" + instrument
            if feed.watches(key):
                feed.recheck(key=key)
        for row, qty in positions:
            instrument, mode, side = row["instId"], row.get("mgnMode"), row.get("posSide")
            if side == "net" and instrument in incomplete:
                continue  # the other rows cannot establish this instrument's position
            key = "perp:" + instrument
            watching = feed.watches(key)
            rows = self.position_rows.setdefault(instrument, {})
            bucket = mode if mode in MARGIN_MODES else None
            previous, prior_trade, prior_qty = rows.get(bucket, (None, 0, 0.0))
            try:
                stamp = int(row.get("uTime", 0))
                trade_id = self.trade_id(row.get("tradeId"))
                if previous is not None and previous > stamp:
                    continue  # an older row of the same position
                if previous == stamp and trade_id and trade_id < prior_trade:
                    continue  # two executions can share a position time
            except (KeyError, TypeError, ValueError, OverflowError):
                rows.pop(bucket, None)
                raise  # REST must prove the unreadable position
            if side != "net":
                rows.pop(bucket, None)
                if watching:
                    feed.reject_position(key, position_mode_error(
                        "OKX private position requires one-way mode", source="ws", rows=[row],
                        event="positions", envelope=envelope,
                    ), stamp)
                continue
            position = feed.positions[key] if watching else None
            if (position is not None and position.frame is None and position.margin_mode == mode
                    and position.value is not None and position.value.signed_qty == 0
                    and position.value.read_at is not None and qty and trade_id
                    and (stamp, trade_id, qty) == (previous, prior_trade, prior_qty)):
                continue  # this trade's position was already superseded by the proved REST zero
            rows[mode] = stamp, trade_id, qty
            if position is None:
                continue
            # The leg is the row of its record's margin mode, flat or open;
            # a frame is one row: its quantity, mode and time together.
            held = [bucket for bucket, (_, _, size) in rows.items() if size]
            leg_mode = position.margin_mode
            if len(held) > 1 and qty and mode == leg_mode and position.value is not None:
                # A ready position in this bucket has already survived REST
                # reconciliation. Earlier competing rows no longer apply.
                for bucket in held:
                    if bucket != mode:
                        del rows[bucket]
                held = [mode]
            other_open = bool(held) and mode not in held
            conflicting_qty = previous == stamp and trade_id == prior_trade and trade_id > 0 and qty != prior_qty
            if (conflicting_qty or len(held) > 1 or (other_open and leg_mode == mode)
                    or (qty and leg_mode not in {None, mode})):
                # Keep both observations until REST establishes the baseline.
                feed.recheck(key=key)
                continue
            if other_open or leg_mode not in {None, mode}:
                continue  # another mode's empty row: the leg's row is unchanged
            if qty:
                qty = scale_qty(qty, await self.adapter._require_contract_value(position.leg))
                if feed.positions.get(key) is not position or position.margin_mode not in (None, mode):
                    continue  # the record may have changed during contract lookup
            # A row owns its clock even before REST confirms the quantity.
            position.margin_mode = mode
            if previous != stamp or trade_id != prior_trade:
                record_position_diagnostic(
                    logging.INFO, "okx_perp_position_frame", observed_at_ns=time.monotonic_ns(),
                    exchange="okx", market=MARKET_PERP, symbol=diagnostic_name(row["instId"]),
                    account_id=diagnostic_name(getattr(self.adapter, "account_id", None)),
                    generation=feed.generation, frame_time_ms=stamp or None, signed_qty=diagnostic_number(qty),
                    trade_id=diagnostic_name(row.get("tradeId")), margin_mode=diagnostic_name(mode),
                )
            position_trade = (mode, trade_id) if trade_id else None
            self.position(feed, instrument, qty, row["avgPx"], stamp,
                          liquidation_price=row.get("liqPx"), margin_mode=mode, position_trade=position_trade)


class BinanceStream(Stream):
    heartbeat_sec = 20.0

    def position_clock(self, leg):
        # Perp ACCOUNT_UPDATE.T is the fills' time; positionRisk.updateTime
        # runs on another clock (Aster +33 ms, observed 2026-12-03).
        # Aster inherits the same wire/native clock contract.
        return SHARED_CLOCK if leg.market == "spot" else FRAME_CLOCK

    def __init__(self, adapter, settings, credentials, market):
        self.adapter, self.settings, self.credentials = adapter, settings, credentials
        self.market = market
        self.listen_key = None
        self.last_keepalive = 0.0
        self.pending = []

    async def url(self):
        if self.market == "spot":
            return "wss://ws-api.binance.com:443/ws-api/v3"
        status, value = await self.adapter._fut.signed("POST", "/fapi/v1/listenKey")
        if status != 200 or not isinstance(value, dict) or not value.get("listenKey"):
            raise TransportError("Binance private subscription unavailable")
        self.listen_key = value["listenKey"]
        self.last_keepalive = time.monotonic()
        return f"wss://fstream.binance.com/private/ws/{self.listen_key}"

    async def subscribe(self, ws):
        if self.market != "spot":
            return
        if self.adapter._spot._time_offset_ms is None:
            await self.adapter._spot._sync_time()
        params = {"apiKey": self.credentials.require("apiKey"), "timestamp": int(time.time() * 1000) + (self.adapter._spot._time_offset_ms or 0)}
        payload = urlencode(sorted(params.items()))
        params["signature"] = hmac.new(self.credentials.require("apiSecret").encode(), payload.encode(), hashlib.sha256).hexdigest()
        await ws.send(json.dumps({"id": "positions", "method": "userDataStream.subscribe.signature", "params": params}))
        response = json.loads(await asyncio.wait_for(ws.recv(), self.settings.ws_data_timeout_sec))
        if response.get("id") != "positions" or response.get("status") != 200:
            raise TransportError("Binance private subscription rejected")

    async def keepalive(self, ws):
        if self.market == "perp" and time.monotonic() - self.last_keepalive >= LISTEN_KEY_RENEW_SEC:
            status, _ = await self.adapter._fut.signed("PUT", "/fapi/v1/listenKey")
            if status != 200:
                raise TransportError("Binance listen key renewal rejected")
            self.last_keepalive = time.monotonic()
        return False

    async def receive(self, feed, raw):
        value = json.loads(raw)
        value = value.get("event", value.get("data", value))
        kind = value.get("e")
        stamp = int(value.get("T", value.get("u", value.get("E", 0))))
        if kind in ("listenKeyExpired", "eventStreamTerminated", "serverShutdown"):
            raise TransportError("Binance private subscription ended")
        if kind in {"executionReport", "ORDER_TRADE_UPDATE"}:
            row = value if kind == "executionReport" else value["o"]
            market = "spot" if kind == "executionReport" else "perp"
            order = self.order(feed, market, row["s"], row.get("c"), row.get("i"), row.get("S"))
            if order is None:
                return
            filled = float(row["z"])
            price = (float(row["Z"]) / filled if filled > 0 else None) if market == "spot" else float(row.get("ap") or 0) or None
            if row.get("x") == "TRADE" and float(row.get("l") or 0) > 0:
                charges = (ExecutionFee(str(row["N"]), float(row["n"])),) if row.get("N") and row.get("n") is not None else ()
                feed.update_trade(order, identity=row["t"], qty=float(row["l"]), price=float(row["L"]),
                    fees=charges, stamp=int(row.get("T", stamp)) or None)
            fees = order.result.fees if order.result is not None and order.result.filled_qty == filled else ()
            feed.update_order(order, filled=filled, price=price,
                terminal=row["X"] in {"FILLED", "CANCELED", "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH"},
                fees=fees, needs_fill_time=market == "perp",
                allows_overfill=market == "spot" and order.side == "buy",
                reject_class=RejectClass.OTHER if row["X"] == "REJECTED" else None,
                reject_reason=str(row.get("r") or "rejected") if row["X"] == "REJECTED" else zero_fill_reason(row["X"], filled))
        elif kind == "outboundAccountPosition":
            for row in value["B"]:
                self.balance(feed, row["a"], lambda row=row: add_qty(_number(row["f"]), _number(row["l"])), row["f"], stamp)
        elif kind == "ACCOUNT_UPDATE":
            # T is the fills' own time (within 1 ms, observed 2026-12-03) and
            # proves them; updates can share it, so E orders the updates.
            fill_ms = venue_ms(value.get("T")) or None
            stamp = int(value.get("E", stamp))
            for row in value.get("a", {}).get("P", []):
                if not feed.watches("perp:" + row["s"]):
                    continue
                if row.get("ps") in {"LONG", "SHORT"}:
                    feed.reject_position("perp:" + row["s"], position_mode_error(
                        "Binance private position requires one-way mode", source="ws", rows=[row],
                        event=kind, envelope=value,
                    ), stamp)
                    continue
                if row.get("ps", "BOTH") != "BOTH":
                    raise TransportError("Binance private position side ambiguous")
                self.position(feed, row["s"], row["pa"], row["ep"], stamp, source_time_ms=fill_ms)


class AsterStream(BinanceStream):
    @property
    def subscription_valid(self) -> bool:
        return self.listen_key is not None and time.monotonic() < self.last_keepalive + LISTEN_KEY_TTL_SEC

    async def url(self):
        self._rest = self.adapter._spot if self.market == "spot" else self.adapter._fut
        self._path = "/api/v3/listenKey" if self.market == "spot" else "/fapi/v3/listenKey"
        status, value = await self._rest.signed("POST", self._path)
        if status != 200 or not isinstance(value, dict) or not value.get("listenKey"):
            raise TransportError("Aster private subscription unavailable")
        self.listen_key = value["listenKey"]
        self.last_keepalive = time.monotonic()
        self.renew_after = self.last_keepalive + LISTEN_KEY_RENEW_SEC
        endpoint = "sstream" if self.market == "spot" else "fstream"
        return f"wss://{endpoint}.asterdex.com/ws/{self.listen_key}"

    async def subscribe(self, ws):
        pass

    async def keepalive(self, ws):
        now = time.monotonic()
        expires = self.last_keepalive + LISTEN_KEY_TTL_SEC
        if now >= expires:
            raise TransportError("Aster listen key expired before renewal")
        if now < self.renew_after:
            return False
        try:
            status, _ = await self._rest.signed("PUT", self._path, {"listenKey": self.listen_key})
        except NotSentError as exc:
            if exc.reject_class is not RejectClass.RATE_LIMIT:
                raise
            delay = exc.retry_after_sec
            if delay is None or not math.isfinite(delay) or delay <= 0:
                raise
            now = time.monotonic()
            if now >= expires:
                raise TransportError("Aster listen key expired during renewal") from exc
            # Keep heartbeat and private evidence alive while the key is valid.
            # Never advance the successful renewal time on a local refusal.
            self.renew_after = min(expires, now + delay)
            return False
        if status != 200:
            raise TransportError("Aster listen key renewal rejected")
        now = time.monotonic()
        if now >= expires:
            raise TransportError("Aster listen key expired before renewal was confirmed")
        self.last_keepalive = now
        self.renew_after = self.last_keepalive + LISTEN_KEY_RENEW_SEC
        return False


class GateStream(Stream):
    handshake_headers = GATE_DECIMAL_SIZE

    def __init__(self, adapter, settings, credentials, market):
        super().__init__(adapter, settings, credentials, market)
        self.market = market
        self.channels = (("futures.positions", "futures.orders", "futures.usertrades") if market == "perp"
                         else ("spot.balances", "spot.orders", "spot.usertrades"))

    async def url(self):
        return "wss://api.gateio.ws/ws/v4/" if self.market == "spot" else "wss://fx-ws.gateio.ws/v4/ws/usdt"

    async def subscribe(self, ws):
        if self.market == "perp":
            status, account = await self.adapter._rest.signed("GET", "/api/v4/futures/usdt/accounts")
            if status != 200 or not isinstance(account, dict) or not account.get("user"):
                raise TransportError("Gate account identity unavailable")
            scope = [str(account["user"]), "!all"]
        else:
            scope = ["!all"]
        for channel in self.channels:
            stamp = int(time.time())
            request = {"time": stamp, "channel": channel, "event": "subscribe",
                "auth": {"method": "api_key", "KEY": self.credentials.require("apiKey"), "SIGN": self.sign(f"channel={channel}&event=subscribe&time={stamp}", digest=hashlib.sha512)}}
            if channel != "spot.balances":
                request["payload"] = scope
            await self.command(ws, request, lambda v: v.get("channel") == channel and v.get("event") == "subscribe" and (v.get("result") or {}).get("status") == "success")

    async def keepalive(self, ws):
        await ws.send(json.dumps({"time": int(time.time()), "channel": self.market.replace("perp", "futures") + ".ping"}))
        return True

    @staticmethod
    def _balance_fill(position, row, total, available, stamp):
        """Only an adjacent, exactly accounted credit and fee can share a clock tick."""
        previous = position.value
        if (not stamp or previous is None or position.as_of is None or previous.available_qty is None
                or row.get("change_type") not in ("order-match", "trade-fee-deduct")
                or not isinstance(row.get("change"), str) or row.get("available") is None):
            return None
        try:
            change = float(row["change"])
        except ValueError:
            return None
        if (not math.isfinite(change) or exact(total) - exact(previous.signed_qty) != exact(change)
                or exact(available) - exact(previous.available_qty) != exact(change)):
            return None
        if row["change_type"] == "order-match" and change > 0 and stamp > position.as_of:
            return change, None
        credit = position.balance_fill
        if (row["change_type"] == "trade-fee-deduct" and credit is not None and credit[1] is None
                and position.frame == previous and position.stamp == position.as_of == stamp
                and 0 < -change < credit[0]):
            return credit[0], -change
        return None

    async def receive(self, feed, raw):
        value = json.loads(raw)
        if value.get("error"):
            raise TransportError("Gate private stream rejected")
        channel = value.get("channel")
        # Gate also pushes updates of channels this socket never subscribed
        # (service notices): only a subscribed channel's rows are account data.
        if value.get("event") != "update" or channel not in self.channels:
            return
        rows = value.get("result")
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            # The channel name is one of ours, never a venue value.
            log.warning("Gate private update malformed channel=%s result=%s", channel, type(rows).__name__)
            feed.recheck()
            return
        for row in rows:
            if channel in {"spot.orders", "futures.orders", "spot.usertrades", "futures.usertrades"}:
                text = row.get("text")
                cid = text[2:] if isinstance(text, str) and text.startswith("t-") else text
                symbol = row["currency_pair"] if self.market == "spot" else row["contract"]
                exchange_id = row.get("order_id") if channel.endswith("usertrades") else row.get("id")
                order = self.order(feed, self.market, symbol, cid, exchange_id,
                                   side=row.get("side") if channel == "spot.usertrades" else None)
                if order is None:
                    continue
                multiplier = order.contract_multiplier
                if self.market == "perp" and multiplier is None:
                    continue
                if channel.endswith("usertrades"):
                    qty = scale_qty(abs(float(row["size"])), multiplier) if multiplier is not None else float(row["amount"])
                    fees = parse_fees([row], amount_field="fee", currency_field="fee_currency", default_currency="USDT" if self.market == "perp" else None)
                    feed.update_trade(order, identity=row["id"], qty=qty, price=float(row["price"]),
                        fees=tuple(ExecutionFee(c, a) for c, a in fees.items()), stamp=int(float(row["create_time_ms"])))
                else:
                    result = (self.adapter._fut_result(order.requested, row, multiplier) if multiplier is not None
                              else await self.adapter._spot_result(order.requested, row))
                    self.execution(feed, order, result, not result.unknown)
            elif channel == "spot.balances":
                key = "spot:" + row["currency"].upper()
                if not feed.watches(key):
                    continue
                # timestamp_ms is the balance change on the fills' clock: a
                # fill's balance carries the fill's own time. The response
                # time is another clock, so a row without its own keeps the
                # current order and REST confirms a new balance.
                row_time = venue_ms(row.get("timestamp_ms")) or None
                position = feed.positions[key]
                latest = position.frame if position.frame is not None else position.value
                # A freeze or unfreeze keeps the latest total and changes only
                # availability: its time orders the rows, but does not date the
                # total, or a fill of the same millisecond (a sell's freeze
                # precedes it) would look no newer.
                total, available = _number(row["total"]), _number(row["available"])
                total_kept = latest is not None and latest.signed_qty == total
                snapshot = PositionSnapshot(total, None, available, source_time_ms=None if total_kept else row_time)
                feed.update(key, snapshot, row_time or max(position.stamp, position.as_of or 0),
                            balance_fill=self._balance_fill(position, row, total, available, row_time))
            elif channel == "futures.positions":
                key = "perp:" + row["contract"]
                if not feed.watches(key):
                    continue
                # The row clock describes this position update; like other
                # venues, Gate leaves it empty (absent, null or 0) when it has
                # none. The outer time_ms is only the response time, not
                # publication evidence.
                row_time = row.get("time_ms") or None
                source_time_ms = None if row_time is None else int(row_time)
                if source_time_ms is not None and (isinstance(row_time, bool) or source_time_ms <= 0
                                                   or str(source_time_ms) != str(row_time)):
                    raise ValueError("Gate position time is invalid")
                # A missing position clock cannot borrow the response clock
                # or poison ordering of later rows with valid native times.
                position = feed.positions[key]
                stamp = (source_time_ms if source_time_ms is not None
                         else max(position.stamp, position.as_of or 0))
                if row.get("mode") in {"dual_long", "dual_short"}:
                    feed.reject_position(key, position_mode_error(
                        "Gate private position requires one-way mode", source="ws", rows=[row],
                        event=channel, envelope=value,
                    ), stamp)
                    continue
                if row.get("mode") != "single":
                    raise TransportError("Gate private position mode ambiguous")
                contracts = _number(row["size"])
                qty = scale_qty(contracts, await self.adapter._require_multiplier(position.leg)) if contracts else 0.0
                self.position(feed, row["contract"], qty, row["entry_price"], stamp,
                              source_time_ms=source_time_ms, liquidation_price=row.get("liq_price"))


class KucoinStream(Stream):
    carries_execution_fees = False
    balance_settlement_market = MARKET_SPOT

    def position_clock(self, leg):
        # REST confirms each new quantity: in hedge mode both sides of a
        # contract push into one record, and the order of position pushes is
        # unconfirmed. Perp frame time only proves a confirmed quantity.
        return REST_CLOCK

    def __init__(self, adapter, settings, credentials, market):
        super().__init__(adapter, settings, credentials, market)
        self.market = market
        # Futures margin mode by symbol, as pushed on every change. Only the
        # subscription that received a value keeps it current; None while
        # this subscription has no margin-mode pushes.
        self.margin_modes: dict[str, str] | None = None
        self.margin_revision = 0

    def set_margin_mode(self, symbol: str, mode: str | None) -> None:
        """Update or clear the stream's mode and retire earlier reads."""
        self.margin_revision += 1
        if self.margin_modes is not None:
            if mode in KUCOIN_MARGIN_MODES:
                self.margin_modes[symbol] = mode
            else:
                self.margin_modes.pop(symbol, None)

    async def url(self):
        rest = self.adapter._spot if self.market == "spot" else self.adapter._fut
        status, body = await rest.signed("POST", "/api/v1/bullet-private")
        data = body.get("data") if status == 200 and body.get("code") == "200000" else None
        if not isinstance(data, dict) or not data.get("instanceServers"):
            raise TransportError("KuCoin private subscription unavailable")
        server = data["instanceServers"][0]
        self.heartbeat_sec = float(server["pingInterval"]) / 1000 * 0.8
        self.ping_timeout = float(server["pingTimeout"]) / 1000
        return server["endpoint"] + "?" + urlencode({"token": data["token"], "connectId": str(time.time_ns())})

    async def subscribe(self, ws):
        self.margin_modes = None
        topics = (["/account/balance", "/spotMarket/tradeOrdersV2"] if self.market == "spot"
                  else ["/contract/positionAll", "/contractMarket/tradeOrders"])
        for idx, topic in enumerate(topics):
            await self.command(ws, {"id": str(idx), "type": "subscribe", "topic": topic, "privateChannel": True, "response": True}, lambda v: v.get("type") == "ack" and str(v.get("id")) == str(idx))
        if self.market == "perp":
            # Margin-mode pushes only spare orders a REST read. A refusal of
            # this topic keeps the positions and orders it does not carry.
            reply = await self.command(
                ws, {"id": "margin", "type": "subscribe", "topic": "/contract/marginMode", "privateChannel": True, "response": True},
                lambda v: str(v.get("id")) == "margin" and v.get("type") in {"ack", "error"})
            if reply["type"] == "ack":
                self.margin_modes = {}
            else:
                log.warning("KuCoin margin mode pushes unavailable; orders read the mode code=%s", reply.get("code"))

    async def keepalive(self, ws):
        await ws.send(json.dumps({"id": "heartbeat", "type": "ping"}))
        return True

    async def receive(self, feed, raw):
        value = json.loads(raw)
        if value.get("type") == "error":
            raise TransportError("KuCoin private stream rejected")
        if value.get("type") != "message":
            return
        row = value["data"]
        topic = value["topic"]
        stamp = int(row.get("time", 0))
        if stamp > 10**15:
            stamp //= 10**6
        if topic.startswith(("/spotMarket/tradeOrders", "/contractMarket/tradeOrders")):
            order = self.order(feed, self.market, row["symbol"], row.get("clientOid"), row.get("orderId"), row.get("side"))
            if order is None:
                return
            multiplier = await self.adapter._require_multiplier(order.leg) if self.market == "perp" else 1.0
            stamp = int(row["ts"]) // 10**6
            if row.get("type") == "match":
                feed.update_trade(order, identity=row["tradeId"], qty=scale_qty(float(row["matchSize"]), multiplier),
                    price=float(row["matchPrice"]), fees=(), stamp=stamp)
                if self.market == MARKET_SPOT:
                    record_position_diagnostic(
                        logging.INFO, "kucoin_spot_execution", observed_at_ns=time.monotonic_ns(),
                        exchange="kucoin", market=MARKET_SPOT, symbol=order.leg.raw_symbol,
                        account_id=diagnostic_name(getattr(self.adapter, "account_id", None)),
                        generation=feed.generation, client_order_id=order.client_id,
                        exchange_order_id=diagnostic_name(order.exchange_id),
                        trade_id=diagnostic_name(row["tradeId"]), fill_time_ms=stamp,
                    )
            if "filledSize" in row:
                filled = scale_qty(float(row["filledSize"]), multiplier)
                price = order.result.avg_price if order.result is not None and order.result.filled_qty == filled else None
                terminal = row.get("status") == "done"
                first_terminal = terminal and order.terminal_qty is None
                feed.update_order(order, filled=filled, price=price,
                    terminal=terminal,
                    reject_reason=zero_fill_reason(row.get("type"), filled) if terminal else None,
                    allows_overfill=self.market == "spot" and order.side == "buy")
                if first_terminal and self.market == "perp" and order.terminal_qty is not None:
                    log_futures_short_fill("ws", order.leg, row.get("clientOid") or order.client_id,
                                           row, filled, order.requested)
        elif topic == "/contract/marginMode":
            if self.margin_modes is None:
                return
            for symbol, mode in row.items():
                self.set_margin_mode(symbol, mode)
        elif topic == "/account/balance":
            event = str(row.get("relationEvent", ""))
            settlement = None
            if event == "trade.setted":
                context = row.get("relationContext")
                if isinstance(context, dict):
                    symbol, order_id, trade_id = map(diagnostic_name, (
                        context.get("symbol"), context.get("orderId"), context.get("tradeId")))
                    if symbol and order_id and trade_id and stamp > 0:
                        order = feed.find_order(MARKET_SPOT, symbol, exchange_id=order_id)
                        coin = row["currency"]
                        # Settlement can precede both the match and the placement reply.
                        if (order.leg.base_asset == coin if order is not None else any(
                            pending.owners and pending.exchange_id is None and pending.leg.market == MARKET_SPOT
                            and pending.leg.raw_symbol == symbol and pending.leg.base_asset == coin
                            for pending in feed.orders.values()
                        )):
                            settlement = (symbol, order_id, trade_id)
                            record_position_diagnostic(
                                logging.INFO, "kucoin_spot_settlement", observed_at_ns=time.monotonic_ns(),
                                exchange="kucoin", market=MARKET_SPOT, symbol=symbol, generation=feed.generation,
                                account_id=diagnostic_name(getattr(self.adapter, "account_id", None)),
                                client_order_id=order.client_id if order is not None else None,
                                exchange_order_id=order_id, trade_id=trade_id, frame_time_ms=stamp,
                                signed_qty=diagnostic_number(row["total"]), available_qty=diagnostic_number(row["available"]),
                            )
            if event.startswith("trade."):
                self.balance(feed, row["currency"], row["total"], row["available"], stamp, settlement=settlement)
        elif topic.startswith("/contract/position"):
            if "currentQty" not in row or "avgEntryPrice" not in row:
                # Settlement and risk-limit notifications are not position snapshots.
                return
            key = "perp:" + row["symbol"]
            if not feed.watches(key):
                return
            leg = feed.positions[key].leg
            qty = _number(row["currentQty"])
            if qty:
                qty = scale_qty(qty, await self.adapter._require_multiplier(leg))
            # Only operations (fills, margin, liquidation) push a quantity, and
            # currentTimestamp is that update on the matching clock: 1-3 ms
            # after the fill it shows (observed 2026-12-03). REST, which carries
            # no time, confirms the quantity; this time then proves it.
            self.position(feed, row["symbol"], qty, row["avgEntryPrice"], 0,
                          source_time_ms=venue_ms(row.get("currentTimestamp")) or None,
                          liquidation_price=row.get("liquidationPrice"))


class BitgetStream(Stream):
    unified = False  # the account type is known once connected

    def position_clock(self, leg):
        # A unified row's updatedTime is compared with its fills' execTime.
        # Nothing confirms that REST or the frame stamp runs on that clock.
        return FRAME_CLOCK if self.unified and leg.market == MARKET_PERP else SHARED_CLOCK

    async def url(self):
        from executor.adapters.bitget import _UnifiedApi
        self.api = await self.adapter._dialect()
        self.unified = isinstance(self.api, _UnifiedApi)
        return "wss://ws.bitget.com/v3/ws/private" if self.unified else "wss://ws.bitget.com/v2/ws/private"

    async def subscribe(self, ws):
        stamp = str(int(time.time()))
        await self.command(ws, {"op": "login", "args": [{"apiKey": self.credentials.require("apiKey"), "passphrase": self.credentials.require("passphrase"), "timestamp": stamp, "sign": self.sign(stamp + "GET/user/verify", encoded=True)}]}, lambda v: v.get("event") == "login" and str(v.get("code")) == "0")
        args = [{"instType": "UTA", "topic": topic} for topic in ("account", "position", "order", "fill")] if self.unified else [
            {"instType": "SPOT", "channel": "account", "coin": "default"},
            {"instType": "USDT-FUTURES", "channel": "positions", "instId": "default"},
            {"instType": "SPOT", "channel": "orders", "instId": "default"},
            {"instType": "USDT-FUTURES", "channel": "orders", "instId": "default"}]
        for arg in args:
            await self.command(ws, {"op": "subscribe", "args": [arg]}, lambda v: v.get("event") == "subscribe" and v.get("arg") == arg)

    async def keepalive(self, ws):
        await ws.send("ping")
        return True

    async def receive(self, feed, raw):
        if raw == "pong":
            return
        value = json.loads(raw)
        if value.get("event") == "error":
            raise TransportError("Bitget private stream rejected")
        arg = value.get("arg", {})
        channel = arg.get("topic") if self.unified else arg.get("channel")
        if channel in {"order", "orders", "fill"}:
            for row in value.get("data", []):
                if not isinstance(row, dict):
                    continue
                product = row.get("category") if self.unified else arg.get("instType", "").lower()
                market = MARKET_SPOT if product == "spot" else MARKET_PERP if product == "usdt-futures" else None
                symbol = row.get("symbol" if self.unified else "instId")
                cid, oid = row.get("clientOid"), row.get("orderId")
                tracked = feed.orders.get(cid) if isinstance(cid, str) else None
                if tracked is None and market is not None and isinstance(symbol, str) and oid is not None:
                    tracked = feed.orders.get(feed.order_ids.get((market, symbol, str(oid))))
                if tracked is None:
                    continue
                with feed.order_event(tracked, channel):
                    if market is None or not isinstance(symbol, str):
                        raise ValueError("invalid Bitget execution identity")
                    order = self.order(feed, market, symbol, cid, oid, row.get("side"))
                    if order is not tracked:
                        raise ValueError("Bitget private order identity mismatch")
                    fees = tuple(ExecutionFee(c, a) for c, a in parse_fees(
                        row.get("feeDetail"), amount_field="fee", currency_field="feeCoin",
                    ).items())
                    if channel == "fill":
                        feed.update_trade(order, identity=row["execId"], qty=float(row["execQty"]),
                            price=float(row["execPrice"]), fees=fees, stamp=int(row["execTime"]))
                        continue
                    filled = float(row["cumExecQty" if self.unified else "accBaseVolume"])
                    price = _number(row.get("avgPrice" if self.unified else "priceAvg")) or None
                    if price is None and filled > 0 and self.unified:
                        price = (_number(row.get("cumExecValue")) / filled) or None
                    status = row["orderStatus" if self.unified else "status"]
                    feed.update_order(order, filled=filled, price=price, terminal=status in {"filled", "cancelled"},
                        reject_reason=zero_fill_reason(status, filled),
                        fees=fees, allows_overfill=market == MARKET_SPOT and order.side == "buy")
                    if not self.unified and filled > 0 and price is None and order.result.unknown:
                        raise ValueError("Bitget classic execution omitted its average price")
            return
        stamp = int(value.get("ts", 0))
        snapshot = channel in ("position", "positions") and value.get("action") == "snapshot"
        if snapshot and not isinstance(value.get("data"), list):
            raise ValueError("Bitget position snapshot is missing its rows")
        seen = set()
        for row in value.get("data", []):
            if channel == "account":
                coins = row["coin"] if self.unified else [row]
                for coin in coins:
                    if self.unified:
                        self.balance(feed, coin["coin"], coin["balance"], coin["available"], stamp)
                    elif arg.get("instType") == "SPOT":
                        self.balance(feed, coin["coin"], lambda coin=coin: _number(coin["available"]) + _number(coin["frozen"]),
                                     coin["available"], stamp)
            elif channel in ("position", "positions"):
                symbol = row["symbol"] if self.unified else row["instId"]
                key = "perp:" + symbol
                if not feed.watches(key):
                    continue
                duplicate = key in seen
                seen.add(key)
                mode = row.get("holdMode") if self.unified else row.get("posMode")
                if mode == "hedge_mode":
                    feed.reject_position(key, position_mode_error(
                        "Bitget private position requires one-way mode", source="ws", rows=[row],
                        event="positions", envelope=value,
                    ), stamp)
                    continue
                if mode != "one_way_mode":
                    raise TransportError("Bitget private position mode ambiguous")
                qty = parse_nonnegative_quantity(row.get("size" if self.unified else "total"))
                if duplicate or qty is None:
                    # Only a unique row with a known size can prove this position.
                    feed.recheck(key=key)
                    continue
                side = row["posSide"] if self.unified else row["holdSide"]
                if side not in ("long", "short"):
                    raise TransportError("Bitget private position side ambiguous")
                updated = venue_ms(row.get("updatedTime"))
                if updated < (feed.positions[key].as_of or 1):
                    updated = None  # sent later with an earlier time: REST confirms it instead
                self.position(feed, symbol, -qty if side == "short" else qty,
                              row["avgPrice"] if self.unified else row["openPriceAvg"], stamp,
                              source_time_ms=updated,
                              order_margin_mode=row.get("marginMode"),
                              liquidation_price=row.get("liqPrice" if self.unified else "liquidationPrice"))
        if snapshot:
            for key, position in tuple(feed.positions.items()):
                if position.leg.market == "perp" and key not in seen:
                    self.position(feed, position.leg.raw_symbol, 0, 0, stamp)


class MexcStream(Stream):
    def __init__(self, adapter, settings, credentials, market):
        super().__init__(adapter, settings, credentials, market)
        self.market = market
        self.listen_key = None
        self.last_keepalive = 0.0

    async def _renew(self):
        status, _ = await self.adapter._rest.signed("PUT", "/api/v3/userDataStream", {"listenKey": self.listen_key})
        if status == 200:
            self.last_keepalive = time.monotonic()
            return True
        # A refused renewal can mean throttling or unavailable credentials.
        # Only the venue's valid-key list proves our own key has expired.
        status, value = await self.adapter._rest.signed("GET", "/api/v3/userDataStream")
        keys = value.get("listenKey") if isinstance(value, dict) else None
        if status == 200 and isinstance(keys, list) and all(isinstance(key, str) for key in keys) and self.listen_key not in keys:
            self.listen_key = None
            return False
        raise TransportError("MEXC listen key renewal unavailable")

    async def url(self):
        if self.market == "perp":
            return "wss://contract.mexc.com/edge"
        if self.listen_key is not None and time.monotonic() - self.last_keepalive >= LISTEN_KEY_RENEW_SEC:
            await self._renew()
        if self.listen_key is None:
            status, value = await self.adapter._rest.signed("POST", "/api/v3/userDataStream")
            if status != 200 or not isinstance(value, dict) or not value.get("listenKey"):
                raise TransportError("MEXC private subscription unavailable")
            self.listen_key = value["listenKey"]
            self.last_keepalive = time.monotonic()
        return "wss://wbs-api.mexc.com/ws?" + urlencode({"listenKey": self.listen_key})

    async def subscribe(self, ws):
        if self.market == "spot":
            await self.command(ws, {"id": 1, "method": "SUBSCRIPTION", "params": ["spot@private.account.v3.api.pb", "spot@private.orders.v3.api.pb", "spot@private.deals.v3.api.pb"]}, lambda v: v.get("id") == 1 and v.get("code") == 0)
        else:
            stamp = str(int(time.time() * 1000))
            key = self.credentials.require("apiKey")
            await self.command(ws, {"method": "login", "param": {"apiKey": key, "reqTime": stamp, "signature": self.sign(key + stamp)}}, lambda v: v.get("channel") == "rs.login" and v.get("data") == "success")

    async def keepalive(self, ws):
        await ws.send(json.dumps({"method": "PING" if self.market == "spot" else "ping"}))
        if self.market == "spot" and time.monotonic() - self.last_keepalive >= LISTEN_KEY_RENEW_SEC:
            if not await self._renew():
                raise TransportError("MEXC listen key renewal rejected")
        return True

    async def close(self):
        if self.listen_key is not None:
            key, self.listen_key = self.listen_key, None
            await self.adapter._rest.signed("DELETE", "/api/v3/userDataStream", {"listenKey": key})

    async def receive(self, feed, raw):
        if isinstance(raw, bytes) and self.market == "spot":
            from executor.common.mexc_proto.PushDataV3ApiWrapper_pb2 import (
                PushDataV3ApiWrapper,
            )
            value = PushDataV3ApiWrapper.FromString(raw)
            if value.HasField("privateAccount"):
                row = value.privateAccount
                self.balance(feed, row.vcoinName, lambda: add_qty(_number(row.balanceAmount), _number(row.frozenAmount)), row.balanceAmount, row.time)
            elif value.HasField("privateOrders"):
                row = value.privateOrders
                order = self.order(feed, "spot", value.symbol, row.clientId or None, row.id,
                    "buy" if row.tradeType == 1 else "sell" if row.tradeType == 2 else "invalid")
                if order is not None:
                    filled = float(row.cumulativeQuantity)
                    price = float(row.cumulativeAmount) / filled if filled > 0 else None
                    feed.update_order(order, filled=filled, price=price, terminal=row.status in {2, 4, 5},
                        allows_overfill=order.side == "buy")
            elif value.HasField("privateDeals"):
                row = value.privateDeals
                order = self.order(feed, "spot", value.symbol, row.clientOrderId or None, row.orderId,
                    "buy" if row.tradeType == 1 else "sell" if row.tradeType == 2 else "invalid")
                if order is not None:
                    fees = (ExecutionFee(row.feeCurrency, float(row.feeAmount)),) if row.feeCurrency and row.feeAmount else ()
                    feed.update_trade(order, identity=row.tradeId, qty=float(row.quantity), price=float(row.price), fees=fees, stamp=row.time)
            return
        value = json.loads(raw)
        if value.get("channel") == "rs.error" or value.get("code", 0) != 0:
            raise TransportError("MEXC private stream rejected")
        if value.get("channel") == "push.personal.order":
            row = value["data"]
            order = self.order(feed, "perp", row["symbol"], row.get("externalOid"), row.get("orderId"),
                "buy" if int(row["side"]) in {1, 2} else "sell" if int(row["side"]) in {3, 4} else "invalid")
            if order is not None:
                result = await self.adapter._perp_row_result(
                    order.leg, order.requested, order.client_id, row, order.exchange_id,
                    contract_size=order.contract_multiplier,
                )
                self.execution(feed, order, result, int(row["state"]) in {3, 4, 5})
        elif value.get("channel") == "push.personal.position":
            row = value["data"]
            key = "perp:" + row["symbol"]
            if not feed.watches(key):
                return
            size = await self.adapter._require_contract_size(feed.positions[key].leg)
            qty = scale_qty(_number(row["holdVol"]), size)
            if int(row["positionType"]) not in (1, 2):
                raise TransportError("MEXC private position side ambiguous")
            qty = -qty if int(row["positionType"]) == 2 else qty
            self.position(feed, row["symbol"], qty, row["holdAvgPrice"], int(value["ts"]),
                          liquidation_price=row.get("liquidatePrice") if str(row.get("openType")) == "1" else None)
        elif value.get("channel") == "push.personal.position.mode":
            mode = int(value["data"]["positionMode"])
            if mode == 1:
                for key, position in tuple(feed.positions.items()):
                    if position.leg.market == "perp":
                        feed.reject_position(key, position_mode_error(
                            "MEXC private position requires one-way mode", source="ws", rows=[value["data"]],
                            event="push.personal.position.mode", envelope=value,
                        ), int(value["ts"]))
            elif mode != 2:
                raise TransportError("MEXC private position mode ambiguous")


class PhemexStream(Stream):
    async def url(self):
        return "wss://ws.phemex.com"

    async def subscribe(self, ws):
        expiry = int(time.time()) + 60
        key = self.credentials.require("apiKey")
        await self.command(ws, {"id": 1, "method": "user.auth", "params": ["API", key, self.sign(key + str(expiry)), expiry]}, lambda v: v.get("id") == 1 and not v.get("error"))
        for idx, method in enumerate(("wo.subscribe", "aop_p.subscribe"), start=2):
            await self.command(ws, {"id": idx, "method": method, "params": []}, lambda v: v.get("id") == idx and not v.get("error"))

    async def keepalive(self, ws):
        await ws.send(json.dumps({"id": 0, "method": "server.ping", "params": []}))
        return True

    async def receive(self, feed, raw):
        value = json.loads(raw)
        if value.get("error"):
            raise TransportError("Phemex private stream rejected")
        stamp = int(value.get("timestamp", 0)) // 10**6
        groups = value.get("orders", {})
        spot_orders = (groups.get("open", []) + groups.get("closed", [])) if isinstance(groups, dict) else groups
        for market, rows in (("spot", spot_orders), ("perp", value.get("orders_p", []))):
            for row in rows:
                order = self.order(feed, market, row["symbol"], row.get("clOrdID"), row.get("orderID"), row.get("side"))
                if order is None:
                    continue
                normalized = ({**row, "cumQtyRq": row["cumQty"]} if market == "perp" else
                              {**row, "cumBaseValueEv": row["cumBaseQtyEv"], "cumQuoteValueEv": row["cumQuoteQtyEv"]})
                result = await self.adapter._row_result(order.leg, order.requested, order.client_id, normalized,
                    order.exchange_id)
                self.execution(feed, order, result, row["ordStatus"] in {"Filled", "Canceled", "Rejected", "Deactivated"})
        for row in value.get("wallets", []):
            def total(row=row):
                return _number(row["balanceEv"]) / 10**8
            self.balance(feed, row["currency"], total,
                         lambda row=row, total=total: max(0.0, add_qty(total(), -_number(row["lockedTradingBalanceEv"]) / 10**8)), stamp)
        for row in value.get("positions_p", []):
            if not feed.watches("perp:" + row["symbol"]):
                continue
            if row.get("posSide") in {"Long", "Short"}:
                feed.reject_position("perp:" + row["symbol"], position_mode_error(
                    "Phemex private position requires one-way mode", source="ws", rows=[row],
                    event="positions_p", envelope=value,
                ), stamp)
                continue
            if row.get("posSide") != "Merged":
                raise TransportError("Phemex private position side ambiguous")
            qty = _number(row["size"])
            if qty and row["side"] not in ("Buy", "Sell"):
                raise TransportError("Phemex private position side ambiguous")
            self.position(feed, row["symbol"], -qty if row["side"] == "Sell" else qty, row["avgEntryPriceRp"],
                          stamp, liquidation_price=row.get("liquidationPriceRp"))


class GrvtStream(Stream):
    wire_client_id = staticmethod(grvt_client_id)

    @property
    def subscription_valid(self):
        rest = self.adapter.rest
        return rest.session_valid and self.handshake_headers is rest.headers

    async def keepalive(self, ws):
        if not self.subscription_valid:
            raise TransportError("GRVT private session expired")
        return False

    async def url(self):
        self.handshake_headers = await self.adapter.rest.session()
        return f"wss://trades.{self.settings.grvt.domain}/ws/full"

    async def subscribe(self, ws):
        account = self.adapter.rest.account
        self.sequences = {}
        for request_id, stream in enumerate(("v1.order", "v1.fill", "v1.position"), 1):
            request = grvt_subscribe(stream, account, request_id)
            reply = await self.command(ws, request, lambda m, i=request_id: m.get("id") == i)
            self.sequences[stream] = StreamSequence(request, reply)

    async def receive(self, feed, raw):
        message = json.loads(raw)
        stream = message.get("stream")
        if not self.subscription_valid or message.get("error") or stream not in self.sequences:
            raise TransportError("GRVT private subscription lost")
        try:
            if not self.sequences[stream].accept(message):
                return
        except (KeyError, TypeError, ValueError) as exc:
            # A position read cannot restore the subscription's sequence.
            raise TransportError("GRVT private sequence gap") from exc
        row = message["feed"]
        if row["sub_account_id"] != self.adapter.rest.account:
            raise TransportError("GRVT private account mismatch")
        if stream == "v1.position":
            key = "perp:" + row["instrument"]
            if feed.watches(key):
                value = grvt_position(row)
                feed.update(key, value, value.source_time_ms)
            return
        if stream == "v1.order":
            item, = row["legs"]
            order = feed.find_order(MARKET_PERP, item["instrument"], row["metadata"]["client_order_id"])
            if order is None or order.dispatch is None:
                return
            pending = ExecutionResult(0, None, requested_qty=order.requested, client_order_id=order.client_id,
                                      exchange_order_id=order.exchange_id, unknown=True)
            result = self.adapter.order_state(order.leg, pending, row, order.side, order.dispatch)
            if result is pending:
                return
            feed.bind_order_id(order, result.exchange_order_id)
            self.execution(feed, order, result, terminal=not result.unknown)
            return
        order = feed.find_order(MARKET_PERP, row["instrument"], row["client_order_id"])
        if (order is None or order.needs_read or order.dispatch is None
                or order.exchange_id not in (None, row.get("order_id"))
                or not self.adapter.matches_fill(row, order.leg, order.client_id, order.side, order.dispatch["signer"])):
            return
        with feed.order_event(order, stream):
            # v1.fill has no signing nonce. Only the signed order can bind its ID.
            feed.update_trade(order, require_order_id=row["order_id"], identity=row["trade_id"],
                              qty=float(decimal_field(row, "size")), price=float(decimal_field(row, "price")),
                              fees=self.adapter.fees([row]), stamp=event_ms(row))


class HyperStream(Stream):
    wire_client_id = staticmethod(_cloid)
    rest_publication_market = MARKET_PERP

    def position_clock(self, leg):
        return REST_CLOCK  # wire order is a local sequence

    def __init__(self, adapter, settings, credentials, market):
        super().__init__(adapter, settings, credentials, market)
        self.sequence = 0

    async def url(self):
        self.user = await self.adapter.master_address()
        return self.settings.hyper_ws

    async def subscribe(self, ws):
        user = self.user.lower()
        for topic in ("allDexsClearinghouseState", "userFills", "spotState", "orderUpdates"):
            subscription = {"type": topic, "user": user}
            if topic == "userFills":
                subscription["aggregateByTime"] = False

            def accepted(value, topic=topic):
                data = value.get("data")
                if (value.get("channel") != "subscriptionResponse" or not isinstance(data, dict)
                        or data.get("method") != "subscribe"):
                    return False
                confirmed = data.get("subscription")
                if not isinstance(confirmed, dict) or not isinstance(confirmed.get("user"), str):
                    return False
                # Match this subscription's contract, not the venue's extra metadata.
                return (confirmed.get("type") == topic and confirmed["user"].lower() == user
                        and (topic != "userFills" or confirmed.get("aggregateByTime") is False))

            await self.command(ws, {"method": "subscribe", "subscription": subscription}, accepted)

    async def keepalive(self, ws):
        await ws.send(json.dumps({"method": "ping"}))
        return True

    async def receive(self, feed, raw):
        value = json.loads(raw)
        channel = value.get("channel")
        if channel == "error":
            raise TransportError("Hyperliquid private stream rejected")
        if channel == "orderUpdates":
            for item in value["data"]:
                row = item.get("order") if isinstance(item, dict) else None
                if not isinstance(row, dict):
                    continue
                cid = row.get("cloid")
                if not isinstance(cid, str):
                    continue
                tracked = feed.orders.get(cid)
                if tracked is None and item.get("status") != "openInterestCapCanceled":
                    continue
                with feed.order_event(tracked, channel):
                    oid, coin = row.get("oid"), row.get("coin")
                    side = "buy" if row.get("side") == "B" else "sell" if row.get("side") == "A" else None
                    if type(oid) is not int or oid <= 0 or not isinstance(coin, str) or side is None:
                        raise ValueError("Hyperliquid private order identity mismatch")
                    if tracked is not None:
                        if coin != tracked.leg.raw_symbol or side != tracked.side:
                            raise ValueError("Hyperliquid private order identity mismatch")
                        feed.find_order(tracked.leg.market, coin, tracked.client_id, oid)
                    status = item["status"]
                    if not isinstance(status, str):
                        raise ValueError("invalid Hyperliquid private order status")
                    filled, terminal, reject, reason = order_execution(row, status)
                    feed.update_order(tracked, filled=filled, price=None, terminal=terminal,
                                      reject_class=reject, reject_reason=reason,
                                      needs_fill_time=filled > 0)
                    if reason == OPEN_INTEREST_LIMIT and (tracked is None or not tracked.needs_read):
                        leg = tracked.leg if tracked is not None else LegKey("hyper", MARKET_PERP, coin)
                        feed.note_entry_limit(leg, side, cid, str(oid), filled)
            return
        if channel not in ("userFills", "spotState", "allDexsClearinghouseState"):
            return
        data = value["data"]
        if str(data["user"]).lower() != self.user.lower():
            raise TransportError("Hyperliquid private account identity mismatch")
        if channel == "userFills":
            for row in data["fills"]:
                if not isinstance(row, dict):
                    continue
                coin, oid = row.get("coin"), row.get("oid")
                if not isinstance(coin, str) or type(oid) is not int or oid <= 0:
                    continue
                order_id = str(oid)
                for market in (MARKET_PERP, MARKET_SPOT):
                    key = (market, coin, order_id)
                    order = feed.orders.get(feed.order_ids.get(key))
                    if order is None:
                        continue
                    with feed.order_event(order, channel):
                        if (order.leg.market, order.leg.raw_symbol, order.exchange_id) != key:
                            raise ValueError("Hyperliquid private trade order identity mismatch")
                        side = {"buy": "B", "sell": "A"}[order.side]
                        if row["side"] != side:
                            raise ValueError("Hyperliquid private trade side mismatch")
                        fee = float(row["fee"])
                        feed.update_trade(order, identity=str(row["time"]) + ":" + str(row["tid"]), qty=float(row["sz"]),
                            price=float(row["px"]), fees=(ExecutionFee(row["feeToken"], max(0.0, fee)),), stamp=int(row["time"]))
                    break
            return
        # Neither account channel has a timestamp comparable to its REST read.
        self.sequence += 1
        if channel == "spotState":
            for key in tuple(feed.positions):
                if key.startswith("spot:"):
                    total, free = spot_balance(data["spotState"], key.removeprefix("spot:"))
                    feed.update(key, PositionSnapshot(float(total), None, float(free)), self.sequence)
            return
        states = dict(data["clearinghouseStates"])
        seen = set()
        # The channel is a full account snapshot, including HIP-3 books.
        for state in states.values():
            for item in state["assetPositions"]:
                row = item["position"]
                seen.add("perp:" + row["coin"])
                self.position(feed, row["coin"], row["szi"], row["entryPx"], self.sequence,
                              liquidation_price=row.get("liquidationPx"))
        for key, position in tuple(feed.positions.items()):
            if key.startswith("perp:") and key not in seen:
                self.position(feed, position.leg.raw_symbol, 0, 0, self.sequence)


class LighterStream(Stream):
    """One authenticated socket for account state and execution.

    Subscription confirmations contain initial account data. Retain them in
    the existing pending buffer, so PrivateFeed publishes them only after all
    subscriptions have been proven on the same socket.
    """

    topics = ("account_all_positions", "account_all_assets", "account_all_orders", "account_all_trades", "account_tx")

    def position_clock(self, leg):
        # Spot frames carry push time. REST reports the last account transaction.
        return SHARED_CLOCK if leg.market == "perp" else REST_CLOCK

    def __init__(self, adapter, settings, credentials, market):
        super().__init__(adapter, settings, credentials, market)
        self.venue = settings.lighter[adapter.exchange]
        if MARKET_SPOT not in self.venue.markets:
            self.topics = tuple(topic for topic in self.topics if topic != "account_all_assets")
        self.auth_deadline = 0

    async def url(self):
        return self.venue.ws

    def _check_auth(self):
        # Keep the deadline of THIS socket's token. An unrelated REST request
        # refreshing adapter.auth_deadline does not renew existing subscriptions.
        if self.auth_deadline <= time.time() + 30:
            raise TransportError("Lighter private authentication requires renewal")

    def _validate(self, value):
        if not isinstance(value, dict):
            raise TransportError("Lighter private message is malformed")
        kind = value.get("type")
        for topic in self.topics:
            if kind in ("subscribed/" + topic, "update/" + topic):
                if value.get("channel") != f"{topic}:{self.adapter.account_index}":
                    raise TransportError("Lighter private account identity mismatch")
                if kind == "subscribed/" + topic and "code" in value and value["code"] != 200:
                    raise TransportError("Lighter private subscription rejected")
        if kind == "unsubscribed" and value.get("channel") in {
                f"{topic}:{self.adapter.account_index}" for topic in self.topics}:
            raise TransportError("Lighter private subscription ended")
        if kind == "shutdown":
            raise TransportError("Lighter private service is restarting")
        # A rejected financial send is an order acknowledgement, not proof that
        # the account socket died. The adapter owns its outcome classification.
        if kind == "error" or (kind != "jsonapi/sendtx" and value.get("error")):
            raise TransportError("Lighter private subscription rejected")

    async def _heartbeat(self, ws, value):
        if value.get("type") == "ping":
            await ws.send('{"type":"pong"}')
            return True
        return value.get("type") == "pong"

    async def command(self, ws, payload, accepted):
        self._check_auth()
        await ws.send(json.dumps(payload))
        timeout = min(self.settings.ws_data_timeout_sec, self.auth_deadline - time.time() - 30)
        try:
            async with asyncio.timeout(timeout):
                while True:
                    raw = await ws.recv()
                    value = json.loads(raw)
                    self._check_auth()
                    self._validate(value)
                    if await self._heartbeat(ws, value):
                        continue
                    if len(self.pending) >= 128:
                        raise TransportError("Lighter private subscription acknowledgement missing")
                    # Include accepted ACKs: their positions/orders/trades are
                    # part of the initial state, not disposable control data.
                    self.pending.append(raw)
                    if accepted(value):
                        return value
        except TimeoutError:
            raise TransportError("Lighter private subscription acknowledgement timed out") from None

    async def subscribe(self, ws):
        token = self.adapter.auth_token()
        self.auth_deadline = self.adapter.auth_deadline
        self._check_auth()
        if not isinstance(token, str) or not token:
            raise TransportError("Lighter private authentication unavailable")
        for topic in self.topics:
            await self.command(ws, {
                "type": "subscribe", "channel": f"{topic}/{self.adapter.account_index}", "auth": token,
            }, lambda value, topic=topic: value.get("type") == "subscribed/" + topic
               and value.get("channel") == f"{topic}:{self.adapter.account_index}")

    async def keepalive(self, ws):
        self._check_auth()
        await ws.send('{"type":"ping"}')
        return True

    @staticmethod
    def is_pong(raw):
        try:
            value = json.loads(raw)
        except (ValueError, TypeError):
            return False
        return isinstance(value, dict) and value.get("type") == "pong"

    async def receive(self, feed, raw):
        value = json.loads(raw)
        self._check_auth()
        self._validate(value)
        if await self._heartbeat(feed.ws, value):
            return
        self.adapter.on_private(value)
        if value.get("type") in ("subscribed/account_all_positions", "update/account_all_positions"):
            self.adapter.publish_positions(feed, value)
        elif value.get("type") in ("subscribed/account_all_assets", "update/account_all_assets"):
            self.adapter.publish_assets(feed, value)


_PRIVATE_STREAMS = {
    "grvt": GrvtStream,
    "binance": BinanceStream, "aster": AsterStream, "bybit": BybitStream,
    "gate": GateStream, "kucoin": KucoinStream, "bitget": BitgetStream,
    "mexc": MexcStream, "phemex": PhemexStream, "hyper": HyperStream,
    **dict.fromkeys(LIGHTER_VENUES, LighterStream), "okx": OkxStream,
}


def supports_fill_publication(leg: LegKey) -> bool:
    """Whether the stream can prove that the position has applied specific fills."""
    stream = _PRIVATE_STREAMS.get(leg.exchange)
    return stream is not None and leg.market in (stream.balance_settlement_market, stream.position_trade_market)


def supports_rest_publication(leg: LegKey) -> bool:
    stream = _PRIVATE_STREAMS.get(leg.exchange)
    return stream is not None and stream.rest_publication_market == leg.market


def configure_private(adapter, settings, credentials, connect):
    factory = _PRIVATE_STREAMS.get(adapter.exchange)
    if factory is None:
        return adapter
    per_market = factory in (BinanceStream, AsterStream, GateStream, KucoinStream, MexcStream)
    return attach_private_stream(adapter, settings, credentials, connect, factory, per_market=per_market)


def attach_private_stream(adapter, settings, credentials, connect, factory, *, per_market=False):
    from executor.adapters.private import track_private_orders

    def protocol(leg):
        key = leg.market if per_market else "account"
        feed = adapter.__dict__.get("_private_feeds", {}).get(key)
        # A protocol's listenKey/pending frames belong to one feed lifetime.
        # The existing feed registry is the only cache; a retired session's
        # cleanup must never close the next session's subscription.
        return feed.protocol if feed is not None and not feed.finished else factory(adapter, settings, credentials, key)
    adapter.private_protocol = protocol
    # Feeds of this adapter open their sockets through the route it was built for.
    adapter.private_connect = connect
    track_private_orders(adapter)
    return adapter
