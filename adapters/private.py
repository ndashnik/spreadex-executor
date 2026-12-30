"""Account-owned private positions, shared by all deals and alert readers.

One socket per account endpoint; one record per watched position. A record
keeps three facts apart: the latest wire frame, the confirmed position and the
one REST check that confirms a doubted quantity. A position is believed only
when nothing already seen contradicts it:

- an expired authenticated subscription cannot prove a current position,
  even while its transport remains connected;
- a frame with the same quantity updates its details and any proven venue time;
- a new quantity is accepted directly when the frame is newer than the
  confirmed state on the position's clock (``position_clock``);
- a separate fee debit at the same instant needs the exact matching trade;
- other unproven quantities are checked by REST against the latest wire quantity;
  native timestamps never go backwards, and order across channels is inferred
  only when their clocks are shared.

An unreadable message or one failing position never drops the socket.
Transport recovery never polls positions.
"""
from __future__ import annotations

import asyncio
import contextvars
import copy
import logging
import math
import os
import time
import traceback
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from dataclasses import dataclass, field, replace
from fractions import Fraction
from functools import partial, wraps
from itertools import count
from uuid import uuid4

from executor.adapters.dispatch import dispatch_details
from executor.adapters.rest import TransportError
from executor.budget import VenueBudget
from executor.capacity import add_qty, exact
from executor.common.websocket import PrivateWebSocketConnect
from executor.execution import (
    OPEN_INTEREST_LIMIT,
    ZERO_FILL_CAUSES,
    ExecutionFee,
    ExecutionResult,
    ExecutionStatus,
    PositionSnapshot,
    RejectClass,
    preserve_execution_evidence,
)
from executor.lighter import LIGHTER_VENUES
from executor.models import LegKey
from executor.observability import record_timing
from executor.position_diagnostics import (
    StalePositionRead,
    position_confirmed,
    report_position_refusal,
)
from executor.retry import backoff_delay

log = logging.getLogger(__name__)

# REST retry pause while a frame and the venue's REST disagree.
CHECK_RETRY_SEC = (0.25, 2.0)
# Give the order journal and its position frame a chance to meet before a GET.
POSITION_FRAME_LAG_SEC = 0.2
# A disagreement this old is logged; the position stays unconfirmed.
CHECK_DIVERGENCE_SEC = 10.0

# What dates a position (a stream protocol's ``position_clock(leg)``):
SHARED_CLOCK = "shared"  # frame stamps and REST time: one venue clock
FRAME_CLOCK = "frame"    # frames carry the fills' time; REST time is another clock
REST_CLOCK = "rest"      # REST confirms each new quantity; frame stamps only order frames

ReadPosition = Callable[[LegKey], Awaitable[PositionSnapshot]]
_order_context = contextvars.ContextVar("private_order", default=None)
_generations = count(uuid4().int)  # Never reuse a stream epoch after replacing an adapter or restarting Guard.


@dataclass
class _Order:
    leg: LegKey
    side: str
    requested: float
    client_id: str
    result: ExecutionResult | None = None
    terminal_qty: float | None = None
    private_terminal_observed: bool = False
    needs_read: bool = False
    exchange_id: str | None = None
    contract_multiplier: float | None = None
    dispatch: dict | None = None  # Public order identity shared with the independent socket reader.
    unbound_trades: list[tuple[str, dict]] | None = None
    trades: dict = field(default_factory=dict)
    trade_qty: Fraction = Fraction(0)
    trade_value: Fraction = Fraction(0)
    trade_fees: dict = field(default_factory=dict)
    trades_without_fees: int = 0
    trades_without_time: int = 0
    trade_time: int = 0
    position_scope: tuple[int, _Position] | None = None
    position_fill: tuple[str, int, float] | None = None
    owners: int = 0
    idle_until: float = float("inf")
    work: str = "trade"                    # budget class of the request that sent it

    @property
    def final_qty(self) -> float | None:
        """Final size reported by the stream or the placement reply."""
        if self.terminal_qty is not None:
            return self.terminal_qty
        return self.result.filled_qty if self.result is not None and not self.result.unknown else None

    def accept_quantity(self, filled: float, *, terminal: bool = False) -> bool:
        """Partial matches can build up to a final size, never change it."""
        final = self.final_qty
        regressed = terminal and self.result is not None and filled < self.result.filled_qty
        if regressed or (final is not None and (filled > final or (terminal and filled != final))):
            self.needs_read = True
            return False
        return True

    def merge_result(self, current: ExecutionResult) -> ExecutionResult:
        """Combine two reports bound to this order, whichever arrived first."""
        previous = self.result
        if previous is None:
            return current
        same_client = previous.client_order_id == current.client_order_id == self.client_id
        if self.needs_read:
            # A bad frame cannot erase an earlier fill for this order. Keep
            # that lower bound even if placement omitted the exchange ID.
            if (same_client and previous.filled and previous.exchange_order_id is not None
                    and current.exchange_order_id in (None, previous.exchange_order_id)):
                return preserve_execution_evidence(previous, current)
            return current
        # A terminal quantity can arrive without its average price. A delayed
        # cumulative update can supply that price only for the exact same fill.
        if (current.unknown and current.filled and current.avg_price is not None and previous.avg_price is None
                and self.terminal_qty == previous.filled_qty == current.filled_qty
                and same_client and self.exchange_id is not None
                and previous.exchange_order_id == self.exchange_id == current.exchange_order_id
                and not current.ambiguous_order_id and current.reject_reason is None):
            current = replace(current, unknown=False)
        if (not previous.unknown and not current.unknown and not previous.filled and not current.filled
                and same_client):
            # Keep the specific refusal or no-match cause when the other
            # source only confirms cancellation of this same order.
            if (previous.reject_class is not None and current.reject_class is not None
                    and (previous.reject_class, previous.reject_reason) != (current.reject_class, current.reject_reason)):
                self.needs_read = True
                return replace(current, exchange_order_id=self.exchange_id, unknown=True,
                               reject_class=None, reject_reason="conflicting private order evidence")
            if previous.reject_class is not None and current.reject_class is None:
                current = previous
            elif (current.reject_class is None and previous.reject_reason is not None
                    and (current.reject_reason is None or previous.reject_reason in ZERO_FILL_CAUSES)):
                current = replace(current, reject_reason=previous.reject_reason)
            return replace(current, exchange_order_id=self.exchange_id)
        return preserve_execution_evidence(previous, current)


@dataclass(eq=False)
class _Position:
    leg: LegKey
    owners: int = 0
    idle_until: float = 0.0
    value: PositionSnapshot | None = None  # confirmed; None while in doubt
    as_of: int | None = None               # confirmed native position-time floor
    margin_mode: str | None = None         # the margin bucket whose clock as_of and stamp follow
    frame: PositionSnapshot | None = None  # latest wire value
    stamp: int = 0                         # venue clock or sequence of `frame`
    frames: int = 0
    revision: int = 0                      # confirmed quantity changes and invalidations
    check: asyncio.Task | None = None
    refusal: TransportError | None = None  # stays in force until a fresh REST read succeeds
    needs_rest: bool = False               # another position under the key awaits REST proof
    changed_at: float | None = None        # perf_counter of the first frame of an unconfirmed quantity
    changed_stamp: int = 0                 # that frame's venue clock or sequence
    reads: int = 0                         # REST reads begun since that frame
    first_rest_delay_ms: float | None = None
    previous_flat: bool | None = None
    check_reason: str | None = None        # why that quantity needed a REST check
    recheck_qty: float | None = None       # REST quantity a repeated stale frame is checked against
    settlements: dict[tuple[str, str, str], int] | None = None
    frame_trade: tuple[str, int] | None = None
    balance_fill: tuple[float, float | None] | None = None  # gross credit and its separate fee, for this frame
    entry_order: tuple[str, str, str] | None = None  # authorization, side, wire client ID
    entry_fill: tuple[str, float] | None = None  # exchange order ID and cumulative quantity
    entry_cap: tuple[str, float] | None = None   # same pair from an open-interest cancellation
    before_disconnect: PositionSnapshot | None = None  # veto only, never proof of a position

    def disconnect(self) -> None:
        # Keep the last observation of a margin bucket separate from the
        # next subscription's frames, clocks and fill proofs.
        if self.margin_mode is not None and self.frame is not None:
            self.before_disconnect = self.value or self.frame
        self.value = self.as_of = self.margin_mode = self.frame = self.check = None
        self.settlements = self.frame_trade = self.balance_fill = None
        self.changed_at = self.check_reason = self.recheck_qty = None
        self.stamp = self.frames = self.changed_stamp = self.reads = 0


_ReadToken = tuple[int, _Position | None, int, int, PositionSnapshot | None]


def _parse_location(exc: BaseException) -> str:
    """Where parsing stopped (which identifies the channel branch), never the
    message: a built-in error can quote venue values."""
    stack = traceback.extract_tb(exc.__traceback__)[1:]
    return ">".join(f"{os.path.basename(frame.filename)}:{frame.lineno}" for frame in stack[-4:])


def _same_position(left: PositionSnapshot, right: PositionSnapshot) -> bool:
    """One position: the same quantity in the same margin bucket."""
    return left.signed_qty == right.signed_qty and left.margin_mode == right.margin_mode


def _with_newest_liquidation(current: PositionSnapshot, other: PositionSnapshot | None, *, prefer_other=False) -> PositionSnapshot:
    if other is None or not _same_position(current, other):
        return current
    current_stamp, other_stamp = current.liquidation_stamp or 0, other.liquidation_stamp or 0
    if other_stamp > current_stamp or (prefer_other and other_stamp == current_stamp):
        return replace(current, liquidation_price=other.liquidation_price, liquidation_stamp=other.liquidation_stamp)
    return current


class PrivateFeed:
    """One authenticated endpoint session; no task or socket per deal."""

    def __init__(self, adapter, protocol, read: ReadPosition, *,
                 connect=partial(PrivateWebSocketConnect, proxy=None)):
        self.adapter = adapter
        self.protocol = protocol
        self.read = read
        self.connect = connect
        self.positions: dict[str, _Position] = {}
        # Only orders sent by this adapter are retained. Account streams also
        # contain manual/foreign orders; those never allocate an order record.
        self.orders: dict[str, _Order] = {}
        self.order_ids: dict[tuple[str, str, str], str] = {}
        self.listeners: set[Callable[[], None]] = set()
        self.generation = next(_generations)
        # A pruned position can be watched again on the same socket. Its next
        # stamp must differ from every snapshot of its earlier record.
        self._position_revisions = count(1)
        self.attempts = 0  # finished connection attempts, successful or not
        self.connected = False
        self.closed = False
        self.task = None
        self.ws = None
        self._ready = asyncio.Event()
        self._pong = asyncio.Event()
        self._next_prune = float("inf")
        self._protocol_close_task = None

    def notify(self):
        self._ready.set()
        for listener in tuple(self.listeners):
            listener()

    def key(self, leg):
        return leg.position_key

    def watches(self, key: str) -> bool:
        return key in self.positions

    @property
    def finished(self):
        return (self.closed and self._protocol_close_task is not None and self._protocol_close_task.done()
                and (self.task is None or self.task.done()))

    def watch(self, leg):
        if self.closed:
            raise TransportError("private position stream has been retired")
        self._prune()
        key = self.key(leg)
        position = self.positions.get(key)
        if position is None:
            position = self.positions[key] = _Position(leg)
            self._check(position)
        position.owners += 1
        if self.task is None:
            # Every deal it serves waits for this stream, whoever started it.
            self.task = asyncio.create_task(self._run(), name=f"private:{self.adapter.exchange}:{self.protocol.market}",
                                            context=VenueBudget.context("trade"))
        # An owned record is never pruned; one that `recheck` renews passes
        # its owners on: the key names the current record.
        return lambda: self._release(self.positions[key])

    def _release(self, position: _Position):
        position.owners -= 1
        if not position.owners:
            # A brief grace lets a resubscription (a top-up's grant, a retired
            # adapter's successor, a reconnected channel) reclaim the same
            # confirmed position instead of reading it again.
            position.idle_until = max(position.idle_until, time.monotonic() + self.protocol.heartbeat_sec)
            self._next_prune = min(self._next_prune, position.idle_until)

    def _prune(self):
        now = time.monotonic()
        if now < self._next_prune:
            return
        for cid, order in tuple(self.orders.items()):
            if not order.owners and now >= order.idle_until:
                del self.orders[cid]
                if order.exchange_id is not None:
                    self.order_ids.pop((order.leg.market, order.leg.raw_symbol, order.exchange_id), None)
        for key, position in tuple(self.positions.items()):
            if position.settlements is not None:
                owned = {(o.leg.raw_symbol, o.exchange_id) for o in self.orders.values() if self.key(o.leg) == key}
                unbound = {symbol for symbol, order_id in owned if order_id is None}
                position.settlements = {identity: frame for identity, frame in position.settlements.items()
                                        if identity[:2] in owned or identity[0] in unbound}
            if position.owners or now < position.idle_until:
                continue
            del self.positions[key]
            if position.check is not None:
                position.check.cancel()
        self._next_prune = min(
            (record.idle_until for records in (self.positions, self.orders)
             for record in records.values() if not record.owners),
            default=float("inf"),
        )

    @asynccontextmanager
    async def order(self, leg, side, requested, client_id):
        """Register before sending: a fill can precede the placement reply."""
        self._prune()
        key = self._order_key(client_id)
        order = self.orders.get(key)
        new = order is None
        if new:
            order = self.orders[key] = _Order(leg, side, requested, client_id, work=VenueBudget.current_work())
        elif (order.leg, order.side, order.requested) != (leg, side, requested):
            raise ValueError("private order identity changed")
        order.owners += 1
        release = self.watch(leg)
        if new and self.connected:
            position = self.positions[self.key(leg)]
            if not position.needs_rest:
                order.position_scope = self.generation, position
        token = _order_context.set((self, order))
        try:
            yield order
        finally:
            _order_context.reset(token)
            release()
            order.owners -= 1
            if order.position_scope is not None and order.position_scope[1].balance_fill is not None:
                self._ready.set()  # the final quantity can rule out a pending fee
            order.idle_until = time.monotonic() + self.protocol.heartbeat_sec
            self._next_prune = min(self._next_prune, order.idle_until)

    def _order_key(self, client_id):
        wire_id = getattr(self.protocol, "wire_client_id", None)
        return wire_id(str(client_id)) if wire_id is not None else str(client_id)

    def find_order(self, market, symbol, client_id=None, exchange_id=None):
        cid = self._order_key(client_id) if client_id else self.order_ids.get((market, symbol, str(exchange_id)))
        order = self.orders.get(cid)
        if order is None or order.leg.market != market or order.leg.raw_symbol != symbol:
            return None
        if exchange_id is not None:
            oid = str(exchange_id)
            owner = self.order_ids.get((market, symbol, oid))
            if owner is not None and owner != cid:
                raise ValueError("private exchange order belongs to another client id")
            if order.exchange_id is not None and order.exchange_id != oid:
                raise ValueError("private order exchange identity changed")
            order.exchange_id = oid
            self.order_ids[(market, symbol, oid)] = cid
            if order.unbound_trades:
                # Only a verified order can establish which early trades belong to it.
                trades, order.unbound_trades = order.unbound_trades, None
                with self.order_event(order, "early trades"):
                    for trade_oid, trade in trades:
                        if trade_oid == oid:
                            self.update_trade(order, **trade)
        return order

    def record_entry(self, leg: LegKey, authorization_id: str, side: str, result: ExecutionResult) -> None:
        """Match cancellation and execution evidence in either order, even after order eviction."""
        position = self.positions.get(self.key(leg))
        if position is None:
            return
        if (not authorization_id or not result.client_order_id or result.ambiguous_order_id
                or result.status not in (ExecutionStatus.UNKNOWN, ExecutionStatus.PARTIAL)):
            position.entry_order = position.entry_fill = position.entry_cap = None
            return

        wire_id = self._order_key(result.client_order_id)
        key = authorization_id, side, wire_id
        if position.entry_order != key:
            position.entry_order = key
            position.entry_cap = None
        position.entry_fill = ((result.exchange_order_id, result.filled_qty)
                               if result.exchange_order_id and result.filled else None)
        if result.reject_reason == OPEN_INTEREST_LIMIT and position.entry_fill:
            position.entry_cap = position.entry_fill
            return
        # The stream can also win the race with the placement reply.
        order = self.orders.get(wire_id)
        if (order is not None and order.leg == leg and not order.needs_read and order.result is not None
                and order.result.reject_reason == OPEN_INTEREST_LIMIT):
            self.note_entry_limit(leg, order.side, wire_id, order.exchange_id, order.terminal_qty)

    def note_entry_limit(self, leg, side, wire_id, exchange_id, filled) -> None:
        position = self.positions.get(self.key(leg))
        if position is None or not position.entry_order or position.entry_order[1:] != (side, wire_id):
            return
        if not exchange_id or not filled:
            return
        # A lost POST may leave us with only the client ID. The event alone never proves a fill.
        cap = exchange_id, filled
        if position.entry_fill is None or position.entry_fill == cap:
            position.entry_cap = cap

    def entry_limited(self, leg: LegKey, authorization_id: str | None) -> bool:
        position = self.positions.get(self.key(leg))
        return (position is not None and position.entry_order is not None
                and position.entry_order[0] == authorization_id
                and position.entry_fill is not None and position.entry_fill == position.entry_cap)

    def bind_order_id(self, order: _Order, exchange_id: str | None) -> None:
        """An ID clash rules out the stream, never an addressed venue read."""
        if exchange_id is None:
            return
        try:
            self.find_order(order.leg.market, order.leg.raw_symbol, order.client_id, exchange_id)
        except ValueError:
            order.needs_read = True

    def merge_order_response(self, order: _Order, result: ExecutionResult) -> ExecutionResult:
        """Check a placement or recovery reply against events received during the request."""
        if order.needs_read:
            return order.merge_result(result)
        if result.exchange_order_id is not None:
            self.bind_order_id(order, result.exchange_order_id)
            if order.needs_read or not order.accept_quantity(result.filled_qty, terminal=not result.unknown):
                return order.merge_result(replace(
                    result, unknown=True, reject_class=None, reject_reason="conflicting private order evidence"))
        observed = order.result
        if result.unknown and observed is not None and not observed.unknown:
            order.result = preserve_execution_evidence(result, observed)
        else:
            order.result = order.merge_result(result)
        return order.result

    def update_order(self, order, *, filled, price, terminal, fees=(), stamp=None, allows_overfill=False,
                     reject_class=None, reject_reason=None, needs_fill_time=False, position_trade=None):
        if order is None:
            return
        if not isinstance(terminal, bool) or not math.isfinite(filled) or filled < 0:
            raise ValueError("invalid private cumulative execution")
        if price is not None and (not math.isfinite(price) or price <= 0):
            raise ValueError("invalid private execution price")
        if stamp is not None and (type(stamp) is not int or stamp <= 0):
            raise ValueError("invalid private execution time")
        previous = order.result
        if not terminal and previous is not None and filled < previous.filled_qty:
            return  # a late NEW/partial frame cannot roll back execution
        fees = tuple(ExecutionFee(fee.coin.strip().upper(), fee.amount) for fee in fees)
        if any(not fee.coin or not math.isfinite(fee.amount) or fee.amount < 0 for fee in fees):
            raise ValueError("invalid private execution commission")
        order.accept_quantity(filled, terminal=terminal)
        if order.needs_read:
            if previous is None or filled <= previous.filled_qty or order.exchange_id is None:
                self.notify()
                return
            # Conflicting frames prove a lower bound, never a final result.
            terminal = False
        private_terminal = terminal
        if terminal:
            order.terminal_qty = filled
        if previous is not None and not previous.unknown and filled == previous.filled_qty:
            terminal = True
            price = previous.avg_price
            if not private_terminal:
                reject_class, reject_reason = previous.reject_class, previous.reject_reason
        if price is None and previous is not None and filled == previous.filled_qty:
            price = previous.avg_price
        if stamp is None and previous is not None and filled == previous.filled_qty:
            stamp = previous.filled_at_ms
        result = ExecutionResult(filled, price, requested_qty=order.requested,
            client_order_id=order.client_id, exchange_order_id=order.exchange_id,
            fees=tuple(fees), filled_at_ms=stamp, allows_overfill=allows_overfill,
            reject_class=reject_class, reject_reason=reject_reason,
            needs_fill_time=stamp is None and (needs_fill_time or (previous is not None and previous.needs_fill_time)),
            unknown=not terminal or (filled > 0 and price is None))
        order.result = order.merge_result(result)
        if (private_terminal and position_trade is not None and order.position_scope is not None
                and filled and not order.result.unknown):
            mode, trade_id = position_trade
            evidence = mode, trade_id, filled
            if order.position_fill is not None and order.position_fill != evidence:
                order.needs_read = True
            else:
                order.position_fill = evidence
        observed_at = None
        if private_terminal and (filled == 0 or price is not None) and not order.private_terminal_observed:
            order.private_terminal_observed = True
            observed_at = time.perf_counter()
        self.notify()
        if observed_at is not None:
            record_timing("venue_private_terminal", observed_at, finished_at=observed_at,
                          force=True, exchange=self.adapter.exchange, client_order_id=order.client_id,
                          trade_time_ms=order.trade_time or None)

    @contextmanager
    def order_event(self, order, channel):
        """An unreadable execution must use the addressed order recovery path."""
        try:
            yield
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as exc:
            if order is not None:
                order.needs_read = True
                self.notify()
            log.warning("private order row unreadable exchange=%s channel=%s type=%s tracked=%s at=%s",
                        self.adapter.exchange, channel, type(exc).__name__, order is not None, _parse_location(exc))

    def update_trade(self, order, *, identity, qty, price, fees, stamp, require_order_id=None):
        if order is None:
            return
        if require_order_id is not None and order.exchange_id != require_order_id:
            if order.exchange_id is None:
                if order.unbound_trades is None:
                    order.unbound_trades = []
                order.unbound_trades.append((require_order_id, dict(
                    identity=identity, qty=qty, price=price, fees=fees, stamp=stamp)))
            return
        if not identity or not math.isfinite(qty) or qty <= 0 or not math.isfinite(price) or price <= 0:
            raise ValueError("invalid private trade")
        fees = tuple(ExecutionFee(fee.coin.strip().upper(), fee.amount) for fee in fees)
        if any(not fee.coin or not math.isfinite(fee.amount) or fee.amount < 0 for fee in fees):
            raise ValueError("invalid private execution commission")
        if stamp is not None and (type(stamp) is not int or stamp <= 0):
            raise ValueError("invalid private execution time")
        identity = str(identity)
        previous = order.trades.get(identity)
        if previous is not None:
            old_qty, old_price, old_fees, old_stamp = previous
            if ((qty, price) != (old_qty, old_price)
                    or old_fees and fees and old_fees != fees
                    or old_stamp is not None and stamp is not None and old_stamp != stamp):
                raise ValueError("private execution identity changed")
            fees, stamp = old_fees or fees, old_stamp or stamp
        value = (qty, price, fees, stamp)
        if previous == value:
            return
        quantity = float(order.trade_qty + (exact(qty) if previous is None else 0))
        current = order.result
        order.trades[identity] = value
        if previous is None:
            order.trade_qty += exact(qty)
            order.trade_value += exact(qty) * exact(price)
            order.trades_without_fees += not fees
            order.trades_without_time += stamp is None
        else:
            order.trades_without_fees -= not previous[2] and bool(fees)
            order.trades_without_time -= previous[3] is None and stamp is not None
        if previous is None or not previous[2]:
            for fee in fees:
                order.trade_fees[fee.coin] = add_qty(order.trade_fees.get(fee.coin, 0), fee.amount)
        order.trade_time = max(order.trade_time, stamp or 0)
        if current is not None and quantity < current.filled_qty:
            # A single match may explain a balance debit before all matches
            # of the HTTP result arrive. Keep the larger cumulative result.
            self._ready.set()
            return
        self.update_order(order, filled=quantity, price=float(order.trade_value / order.trade_qty),
            terminal=order.terminal_qty == quantity,
            fees=tuple(ExecutionFee(coin, amount) for coin, amount in order.trade_fees.items()) if not order.trades_without_fees else (),
            stamp=order.trade_time if not order.trades_without_time else None,
            allows_overfill=current.allows_overfill if current is not None else False)

    async def wait_connected(self, *, timeout):
        """Wait for the authenticated socket independently of position readiness."""
        async with asyncio.timeout(timeout):
            while not self.closed and not retired(self.adapter):
                if self.connected and self.protocol.subscription_valid and self.ws is not None:
                    return self.ws, self.generation
                self._ready.clear()
                await self._ready.wait()
        raise TransportError("private socket has been retired")

    async def wait_order(self, order, *, fees=False, fill_time=False, timeout=None):
        """One bounded event wait for a terminal or its remaining metadata."""
        generation = self.generation
        try:
            async with asyncio.timeout(self.protocol.settings.private_order_timeout_sec if timeout is None else timeout):
                while not order.needs_read:
                    self._ready.clear()
                    result = order.result
                    if (result is not None and not result.unknown and (not fees or result.fees)
                            and (not fill_time or not result.filled or result.filled_at_ms is not None)):
                        return result
                    if (not self.connected or not self.protocol.subscription_valid
                            or self.closed or self.generation != generation):
                        break
                    await self._ready.wait()
        except TimeoutError:
            pass
        return None

    def confirmed_position(self, leg) -> PositionSnapshot | None:
        position = self.positions.get(self.key(leg))
        if (not self.closed and not retired(self.adapter)
                and self.connected and self.protocol.subscription_valid
                and position is not None):
            return position.value

    def rest_publication(self, leg, quantity: float, since: float) -> PositionSnapshot | None:
        value = self.confirmed_position(leg)
        if (value is None or value.signed_qty != quantity
                or value.read_at is None or value.read_at < since):
            return None
        position = self.positions[self.key(leg)]
        return replace(value, feed=(self.generation, position.revision))

    def usable(self, leg) -> bool:
        return self.confirmed_position(leg) is not None

    def position(self, leg) -> PositionSnapshot:
        position = self.confirmed_position(leg)
        if position is None:
            raise TransportError("private position stream is not synchronized")
        return position

    def revision(self, leg) -> int:
        position = self.positions.get(self.key(leg))
        return position.revision if position is not None else 0

    def read_token(self, leg) -> _ReadToken:
        position = self.positions.get(self.key(leg))
        if position is None:
            return self.generation, None, 0, 0, None
        # Keep the frame reference for quote ordering. Snapshot equality
        # ignores liquidation metadata, so quote-only changes keep the token valid.
        return self.generation, position, position.frames, position.revision, position.frame

    def read_is_current(self, leg, token: _ReadToken) -> bool:
        """An untimed refusal can only describe an unchanged observation."""
        return not self.closed and not retired(self.adapter) and self.read_token(leg) == token

    def requires_position_read(self, leg, *, expected_flat: bool | None = None,
                               expected_mode: str | None = None) -> bool:
        position = self.positions.get(self.key(leg))
        if position is None:
            return False
        # A pending frame may veto an order, even on a fresh subscription
        # with no previous mode. A closing frame cannot dictate the next mode.
        frame = position.frame or position.before_disconnect
        if position.needs_rest or position.value is not None or frame is None:
            return position.needs_rest
        if frame.signed_qty == 0:
            return expected_flat is False
        return expected_flat is True or (expected_mode is not None and frame.margin_mode != expected_mode)

    def accept_read(self, leg, snapshot: PositionSnapshot, token: _ReadToken, *,
                    newer_read_completed: bool = False, publication_qty: float | None = None,
                    zero_probe: bool = False) -> bool | None:
        """Validate a native GET and publish matching wire proof to the feed.

        The caller's GET keeps its own clock: an older matching wire frame
        cannot make a new addressed read look like known stale REST data.
        None returns an unconfirmed zero sample to Guard without publishing it.
        """
        generation, watched, frames, revision, frame = token
        if generation != self.generation or self.closed or retired(self.adapter):
            return False
        position = self.positions.get(self.key(leg))
        if position is not watched:
            return False  # This GET belongs to a different lifetime of the watch.
        if position is None:
            return True
        if revision != position.revision and (position.needs_rest or position.refusal is not None):
            return False  # a GET begun before invalidation cannot clear it
        if newer_read_completed or frames != position.frames:
            # An undated GET cannot overwrite a mode that changed while it
            # was in flight, even when the position size stayed the same.
            latest = position.value or position.frame
            if latest is not None and snapshot.order_margin_mode != latest.order_margin_mode:
                return False
        if snapshot.margin_mode is not None and position.margin_mode not in {None, snapshot.margin_mode}:
            # Another margin bucket's position, which the stream has not shown
            # yet: its time does not order against this record's clock. A GET
            # begun on this record, with nothing observed or read since, proves
            # it as a new position.
            if newer_read_completed or (frames, revision) != (position.frames, position.revision):
                return False
            self._confirm(self._renew(position), snapshot, snapshot.source_time_ms)
            return True
        source = snapshot.source_time_ms
        if source is not None and position.as_of is not None and source < position.as_of:
            return False
        if (revision != position.revision and position.value is not None
                and not _same_position(position.value, snapshot)
                and (source is None or position.as_of is None or source <= position.as_of)):
            return False
        if not self.connected or not self.protocol.subscription_valid:
            position.before_disconnect = None
            position.needs_rest = False
            if position.refusal is not None:
                position.refusal = None
                self.notify()
            return True  # keep native ordering proof, retire only the expired wire frame
        expected = publication_qty if publication_qty is not None else position.recheck_qty
        published = expected is not None and expected == snapshot.signed_qty
        if (position.margin_mode is not None and position.frame is not None and position.frame.signed_qty
                and snapshot.signed_qty == 0 and source is None):
            # An empty margin position has no venue clock. An unchanged wire
            # record can admit a sample, while only a proved zero replaces it.
            if newer_read_completed or (frames, revision) != (position.frames, position.revision):
                return False
            if not published:
                return None if zero_probe else False
            flat = self._renew(position)
            flat.margin_mode = position.margin_mode
            flat.stamp = max(position.stamp, position.as_of or 0)
            self._confirm(flat, snapshot, None)
            return True
        if not self._agrees(position, snapshot, frames, published=published):
            return False
        confirmed = self._with_position_proof(position, snapshot)
        # Preserve a newer price from the same position. Without comparable
        # quote clocks, prefer a wire observation received during the GET.
        if position.frame is not frame or position.frames != frames:
            confirmed = _with_newest_liquidation(confirmed, position.frame, prefer_other=True)
        confirmed = _with_newest_liquidation(
            confirmed, position.value, prefer_other=newer_read_completed or revision != position.revision,
        )
        source = confirmed.source_time_ms
        if source is None and position.value is not None and _same_position(position.value, confirmed):
            source = position.as_of
        self._confirm(position, confirmed, source)
        return True

    async def settled(self, leg, *, timeout: float, after: tuple[int, int] | None = None) -> PositionSnapshot | None:
        """The confirmed position, waiting briefly while it is being confirmed.

        Given ``after``, the stamp of a position it returned, it waits for a
        newer revision in that generation and returns None on timeout or a
        generation change.
        """
        if after is not None and self.generation != after[0]:
            return None
        release = self.watch(leg)
        position = self.positions[self.key(leg)]
        # Periodic readers retain a quiet position between calls. No task per
        # position is needed: the socket heartbeat expires idle interests.
        position.idle_until = max(position.idle_until, time.monotonic() + max(timeout, self.protocol.heartbeat_sec))
        release()
        try:
            async with asyncio.timeout(timeout):
                while True:
                    if after is not None and self.generation != after[0]:
                        return None
                    if (snapshot := self.confirmed_position(leg)) is not None:
                        stamp = self.generation, self.revision(leg)
                        if stamp != after:
                            return replace(snapshot, feed=stamp)
                    self._ready.clear()
                    if failure := self.failure(leg):
                        # A fresh exception: re-raising the stored verdict would
                        # chain every waiter's frames into its traceback.
                        raise copy.copy(failure)
                    if self.closed:
                        raise TransportError("private position stream has been retired")
                    if self.connected and not self.protocol.subscription_valid:
                        raise TransportError("private subscription is no longer valid")
                    if not self.connected and self.attempts:
                        # Recovery belongs to the account task. Waiting here would
                        # occupy the callers' shared slots for nothing.
                        raise TransportError("private position stream is disconnected")
                    await self._ready.wait()
        except TimeoutError:
            if after is None:
                raise
            return None

    def failure(self, leg) -> TransportError | None:
        position = self.positions.get(self.key(leg))
        return position.refusal if position is not None else None

    def reject_position(self, key: str, failure: TransportError, stamp: int) -> None:
        """A current wire refusal belongs to this position, not the account socket."""
        position = self.positions.get(key)
        stamp = int(stamp)
        if position is None or self._older_frame(position, stamp):
            return
        if failure.reject_class is RejectClass.POSITION_MODE:
            report_position_refusal(self.adapter, position.leg, failure, source="ws", feed=self, stamp=stamp)
        if position.check is not None:
            position.check.cancel()
            position.check = None
        position.stamp = stamp
        self._refuse(position, failure)

    def accept_refusal(self, leg: LegKey, failure: TransportError,
                       token: _ReadToken) -> bool:
        """Only a current REST read can retire the feed's last observation."""
        if not self.read_is_current(leg, token):
            return False
        if failure.reject_class is RejectClass.POSITION_MODE:
            report_position_refusal(self.adapter, leg, failure, source="rest", feed=self)
        if (position := token[1]) is not None:
            self._refuse(position, failure)
        return True

    def _refuse(self, position: _Position, failure: TransportError) -> None:
        position.value = position.frame = position.frame_trade = position.balance_fill = None
        position.settlements = None
        position.frames += 1
        position.revision = next(self._position_revisions)
        position.refusal = failure
        self.notify()

    def update(self, key, value, stamp, *, settlement=None, position_trade=None, balance_fill=None):
        if not isinstance(value, PositionSnapshot):
            raise ValueError("private position must be normalized")
        position = self.positions.get(key)
        stamp = int(stamp)
        if position is None or self._older_frame(position, stamp):
            return
        if (value.source_time_ms is not None and position.as_of is not None
                and value.source_time_ms < position.as_of):
            return
        # The first row of another subscription cannot resolve a different
        # margin bucket. Keep the conflict through further outages until REST.
        if position.before_disconnect is not None:
            if position.before_disconnect.margin_mode != value.margin_mode:
                position.needs_rest = True
                position.revision = next(self._position_revisions)
            position.before_disconnect = None
        previous = position.frame
        repeated_trade = (position_trade is not None and settlement is None and stamp == position.stamp
                          and position_trade == position.frame_trade and value == previous)
        if (repeated_trade and value.liquidation_price == previous.liquidation_price
                and value.liquidation_stamp == previous.liquidation_stamp):
            return
        if settlement is not None:
            if position.settlements is None:
                position.settlements = {}
            if settlement in position.settlements:
                return
            position.settlements[settlement] = position.frames + 1
        trade_changed = position.frame_trade != position_trade
        balance_changed = position.balance_fill != balance_fill
        position.frame, position.stamp = value, stamp
        if not repeated_trade:
            position.frames += 1
        position.frame_trade = position_trade
        position.balance_fill = balance_fill
        proved_flat = (position.margin_mode is not None and value.signed_qty != 0.0
                       and (position.recheck_qty == 0.0 or (position.value is not None
                            and position.value.signed_qty == 0.0 and position.value.read_at is not None)))
        position.recheck_qty = 0.0 if proved_flat else None
        if position.value is not None and _same_position(position.value, value):
            value = self._with_position_proof(position, value)
            value = _with_newest_liquidation(value, position.value)
            source = value.source_time_ms
            if source is not None and (position.as_of is None or source > position.as_of):
                self._confirm(position, value, source)
            else:
                price_changed = position.value.liquidation_price != value.liquidation_price
                position.value = value  # price and availability details only
                if trade_changed:
                    position.revision = next(self._position_revisions)
                if price_changed or settlement is not None or trade_changed:
                    self.notify()
            return
        if position.changed_at is None or previous is None or not _same_position(previous, value):
            position.changed_at, position.changed_stamp = time.perf_counter(), stamp
            position.reads, position.check_reason = 0, None
            position.first_rest_delay_ms = None
            position.previous_flat = position.value.signed_qty == 0 if position.value is not None else None
        clock = self.protocol.position_clock(position.leg)
        if position.value is not None and position.as_of is not None:
            # A newer frame on the confirmed position's clock replaces it.
            # Shared stamps date it like REST. On a frame clock the position
            # keeps only frame time (PositionReader.rest): a frame with its
            # own time that got past the checks above is no older and comes
            # later in event order. A row of another margin mode is not known
            # to be the whole position.
            if clock == SHARED_CLOCK:
                if stamp > position.as_of:
                    self._confirm(position, value, stamp)
                    return
            elif (clock == FRAME_CLOCK and value.source_time_ms is not None
                  and value.order_margin_mode == position.value.order_margin_mode):
                self._confirm(position, value, value.source_time_ms)
                return
        # Revalidate a repeated, undated frame against the REST quantity that
        # already superseded it. A new wire quantity needs the normal check.
        if (getattr(self.protocol, "rest_publication_market", None) == position.leg.market
                and previous is not None and _same_position(previous, value)
                and previous.available_qty == value.available_qty
                and position.value is not None and position.value.read_at is not None):
            position.recheck_qty = position.value.signed_qty
        if position.check_reason is None:
            position.check_reason = (
                "repeated_frame" if position.recheck_qty is not None
                else "unconfirmed" if position.value is None
                else "undated_position" if position.as_of is None
                else "stale_stamp" if clock == SHARED_CLOCK
                else "undated_frame" if clock == FRAME_CLOCK
                else "rest_clock"
            )
        # Keep the quantity unavailable until the pending check proves it.
        if position.value is not None:
            position.value = None
            self.notify()
        elif settlement is not None or position_trade is not None or trade_changed or balance_changed:
            self.notify()
        self._check(position)

    def _last_position_fill(self, position: _Position, orders, margin_mode: str) -> int | None:
        latest = 0
        for client_id, symbol, order_id, filled in orders:
            order = self.orders.get(self._order_key(client_id))
            if (order is None or order.needs_read or order.leg.raw_symbol != symbol
                    or order.exchange_id != order_id or order.position_fill is None
                    or order.position_scope != (self.generation, position)):
                return None
            mode, trade_id, filled_qty = order.position_fill
            if mode != margin_mode or exact(filled) != exact(filled_qty):
                return None
            latest = max(latest, trade_id)
        return latest or None

    async def published_fills(self, leg: LegKey, orders, *, accept: Callable[[PositionSnapshot], bool],
                              timeout: float) -> tuple[PositionSnapshot | None, str | None]:
        """Return a proved snapshot, or the reason it needs an addressed read."""
        generation = self.generation
        position = self.positions.get(self.key(leg))
        if position is None:
            return None, "not_watched"
        try:
            async with asyncio.timeout(timeout):
                while (generation == self.generation and self.connected and self.protocol.subscription_valid
                       and not self.closed and not retired(self.adapter) and not position.needs_rest
                       and self.positions.get(self.key(leg)) is position and position.refusal is None):
                    self._ready.clear()
                    if ((value := position.value) is not None and value.read_at is not None
                            and accept(value)):
                        return replace(value, feed=(generation, position.revision)), None
                    if position.frame_trade is not None and (frame := position.frame) is not None:
                        mode, trade_id = position.frame_trade
                        if (position.margin_mode in (None, mode)
                                and (last_fill := self._last_position_fill(position, orders, mode)) is not None):
                            if trade_id > last_fill:
                                return None, "newer_frame"
                            if trade_id == last_fill:
                                if ((value is not None and not _same_position(value, frame))
                                        or position.stamp < (position.as_of or 0) or not accept(frame)):
                                    return None, "proof_mismatch"
                                if position.value is None:
                                    self._confirm(position, frame, position.stamp)
                                return replace(frame, feed=(generation, position.revision)), None
                    if position.settlements and position.frame is not None:
                        published = []
                        for client_id, symbol, order_id, filled in orders:
                            order = self.orders.get(self._order_key(client_id))
                            if order is not None and order.needs_read:
                                return None, "proof_mismatch"
                            if (order is None or order.leg.raw_symbol != symbol or order.exchange_id != order_id
                                    or exact(filled) != order.trade_qty):
                                break
                            frames = [position.settlements.get((symbol, order_id, trade_id))
                                      for trade_id in order.trades]
                            if not frames or None in frames:
                                break
                            published.extend(frames)
                        else:
                            if not published or not position.stamp:
                                return None, "missing_settlement"
                            if max(published) != position.frames:
                                return None, "newer_frame"
                            snapshot = replace(position.frame, source_time_ms=position.stamp, settled_balance=True)
                            if not accept(snapshot):
                                return None, "proof_mismatch"
                            previous = position.value
                            if (previous is None or not previous.settled_balance
                                    or previous.source_time_ms != position.stamp or previous != snapshot):
                                self._confirm(position, snapshot, position.stamp)
                            return replace(snapshot, feed=(generation, position.revision)), None
                    if timeout <= 0:
                        return None, "missing_proof"
                    await self._ready.wait()
        except TimeoutError:
            if generation == self.generation:
                return None, "timeout"
        if generation != self.generation:
            return None, "subscription_changed"
        return None, "feed_unavailable"

    def _older_frame(self, position: _Position, stamp: int) -> bool:
        return (stamp < position.stamp
                or (self.protocol.position_clock(position.leg) == SHARED_CLOCK and position.as_of is not None
                    and stamp < position.as_of))

    def recheck(self, *, key: str | None = None):
        """Retire wire proof after a missed update.

        A changed listing or ambiguous venue rows require REST to prove a new
        record. A missed update also invalidates the record for proofs tied to
        an order's lifetime. A record awaiting REST keeps its check and refuses
        every GET begun before this call.
        """
        positions = tuple(self.positions.values()) if key is None else (self.positions[key],)
        trade_market = getattr(self.protocol, "position_trade_market", None)
        for position in positions:
            if key is not None or position.leg.market == trade_market:
                if position.needs_rest:
                    position.revision = next(self._position_revisions)
                else:
                    position = self._renew(position)
                    position.needs_rest = True
            position.value = position.frame = position.frame_trade = position.balance_fill = None
            position.settlements = None
            position.frames += 1
            self._check(position)
        self.notify()

    def _renew(self, position: _Position) -> _Position:
        """Another position under the key, from the stream or a GET: a new
        record replaces ``position``, so no GET begun on the old one ever
        applies and its clock orders nothing."""
        if position.check is not None:
            position.check.cancel()
        renewed = self.positions[self.key(position.leg)] = _Position(
            position.leg, position.owners, position.idle_until, revision=next(self._position_revisions),
            refusal=position.refusal, entry_order=position.entry_order,
            entry_fill=position.entry_fill, entry_cap=position.entry_cap)
        return renewed

    def _confirm(self, position: _Position, value: PositionSnapshot, as_of: int | None):
        position.before_disconnect = None
        position.refusal = None  # retire the verdict only after an accepted fresh read
        previous, previous_as_of = position.value, position.as_of
        # A margin bucket's time stays the record's ordering floor only.
        position.value, position.as_of = value.without_bucket_time(), as_of
        position.margin_mode = value.margin_mode or position.margin_mode
        position.needs_rest = False
        position_confirmed(self.adapter, position.leg, value, source="position_feed")
        if previous is None or not _same_position(previous, value):
            position.revision = next(self._position_revisions)
        self.notify()
        if position.changed_at is not None:
            # From the first frame of the latest wire quantity to its confirmation.
            record_timing("venue_private_position", position.changed_at, force=True,
                          exchange=self.adapter.exchange, market=position.leg.market,
                          symbol=position.leg.raw_symbol, account_id=getattr(self.adapter, "account_id", None),
                          generation=self.generation, signed_qty=value.signed_qty,
                          wire_stamp=position.changed_stamp, source_time_ms=as_of, rest_reads=position.reads,
                          previous_as_of=previous_as_of, previous_flat=position.previous_flat,
                          first_rest_delay_ms=position.first_rest_delay_ms,
                          check=position.check_reason)
        position.changed_at, position.reads, position.check_reason, position.recheck_qty = None, 0, None, None

    def count_read(self, leg) -> None:
        """A REST read of this position begins."""
        position = self.positions.get(self.key(leg))
        if position is not None:
            if not position.reads and position.changed_at is not None:
                position.first_rest_delay_ms = round((time.perf_counter() - position.changed_at) * 1000, 3)
            position.reads += 1

    @staticmethod
    def _with_position_proof(position: _Position, value: PositionSnapshot) -> PositionSnapshot:
        # A matching accepted value or current wire frame proves this exact
        # quantity at its native position time, and a matching GET since it
        # began. Never turn the ordering stamp (which can be a sequence) into a
        # timestamp or borrow another quantity's proof.
        same = [item for item in (value, position.value, position.frame) if item is not None and _same_position(item, value)]
        source = max((item.source_time_ms for item in same if item.source_time_ms is not None
                      and (position.as_of is None or item.source_time_ms >= position.as_of)), default=None)
        read_at = max((item.read_at for item in same if item.read_at is not None), default=None)
        # A matching native read adds its own observation without undoing a
        # settlement already proven for this amount and clock.
        previous = position.value
        settled = (previous is not None and previous.settled_balance
                   and previous.source_time_ms == source and _same_position(previous, value))
        if (source, read_at, settled) == (value.source_time_ms, value.read_at, value.settled_balance):
            return value
        return replace(value, source_time_ms=source, read_at=read_at, settled_balance=settled)

    def _work(self, leg=None) -> str:
        """The budget class of the stream's next request for ``leg``, or for
        its subscription: a protective close whose own order is in flight or
        just ended waits for it; otherwise trading does."""
        now = time.monotonic()
        key = None if leg is None else self.key(leg)
        closing = any(order.work == "protect" and (order.owners or now < order.idle_until)
                      and (key is None or self.key(order.leg) == key) for order in self.orders.values())
        return "protect" if closing else "trade"

    def _check(self, position: _Position, *, reconnecting: bool = False):
        if position.recheck_qty is not None and position.check is not None and not position.check.done():
            # An in-flight check predates the repeated observation.
            position.check.cancel()
            position.check = None
        if (self.connected and (position.check is None or position.check.done())
                and (position.refusal is None or reconnecting)):
            # An unconfirmed position holds back its deals' next orders.
            position.check = asyncio.create_task(self._run_check(position, self.generation),
                                                 context=VenueBudget.context("trade"))

    def _agrees(self, position: _Position, snapshot: PositionSnapshot, frames: int, *, published=False) -> bool:
        if position.frame is None:
            return position.frames == frames  # no read begun before a wire refusal may erase it
        clock = self.protocol.position_clock(position.leg)
        frame = position.frame
        if (published and clock == REST_CLOCK and position.frames == frames
                and frame.source_time_ms is None and snapshot.source_time_ms is None
                and frame.available_qty is None and snapshot.available_qty is None):
            # A frame already seen when the GET began cannot veto the exact
            # net quantity this GET proves against the journal. Recheck a
            # later conflicting frame through the normal position check.
            return True
        if _same_position(snapshot, frame):
            available = frame.available_qty
            if snapshot.available_qty == available:
                return True
            if position.frames == frames and (available is None or snapshot.available_qty is None):
                return True  # a missing availability field cannot prove a conflicting balance
        source = snapshot.source_time_ms
        # A different total or available quantity needs newer wire-clock proof.
        return clock == SHARED_CLOCK and source is not None and source > position.stamp

    async def _confirm_balance_fee(self, position: _Position) -> None:
        """Join a separate debit to exactly one own buy on this subscription."""
        leg, frame = position.leg, position.frame
        if frame is None or position.balance_fill is None or position.balance_fill[1] is None:
            return
        qty, fee = position.balance_fill
        token = self.read_token(leg)
        scope = self.generation, position
        orders = [o for o in self.orders.values() if o.side == "buy" and o.leg == leg and o.position_scope == scope]
        if not orders:
            return
        amount = exact(qty)

        def pending(order):
            # A completed order can only provide the still unreported part
            # of its final size. A quote-sized buy can exceed its request.
            final = order.final_qty
            return bool(order.owners) if final is None else order.trade_qty + amount <= exact(final)

        # Trades and balances are independent channels. Never block the socket
        # reader or let a late trade authorize a subsequent balance.
        with suppress(TimeoutError):
            async with asyncio.timeout(self.protocol.settings.private_fill_time_sec):
                while self.read_is_current(leg, token) and self.connected and self.protocol.subscription_valid:
                    self._ready.clear()
                    matches = [fees for order in orders
                               if order.exchange_id and not order.needs_read and order.trade_time >= position.stamp
                               for size, _, fees, stamp in order.trades.values()
                               if stamp == position.stamp and size == qty]
                    if matches:
                        if matches == [(ExecutionFee(leg.base_asset, fee),)]:
                            position.check_reason = "trade_fee"
                            self._confirm(position, frame, position.stamp)
                        return
                    if not any(pending(order) for order in orders if not order.needs_read):
                        return
                    await self._ready.wait()

    async def _run_check(self, position: _Position, generation: int):
        delay = (CHECK_RETRY_SEC[0] if position.settlements
                 and position.frames in position.settlements.values() else 0.0)
        if position.frame_trade is not None:
            mode, trade_id = position.frame_trade
            scope = generation, position
            # A tracked order may still deliver its final event, or the final
            # event may precede the position updates for its partial fills.
            if any(order.position_scope == scope and not order.needs_read and (
                (order.position_fill is not None and order.position_fill[0] == mode
                 and trade_id <= order.position_fill[1])
                or (order.terminal_qty is None and (order.owners or (order.result and order.result.filled_qty)))
            ) for order in self.orders.values()):
                delay = POSITION_FRAME_LAG_SEC
        started, warned, failures = time.monotonic(), False, 0
        refusal = position.refusal

        def needs_check() -> bool:
            return (self.connected and generation == self.generation
                    and self.positions.get(self.key(position.leg)) is position
                    and position.check is asyncio.current_task() and position.value is None
                    and position.refusal is refusal)

        if position.balance_fill is not None and needs_check():
            await self._confirm_balance_fee(position)
        while needs_check():
            if delay:
                await asyncio.sleep(delay)
                if not needs_check():
                    return
            token = self.read_token(position.leg)
            try:
                # An observed flat or known-contract position requires no new lot rules.
                with VenueBudget.work(self._work(position.leg)):
                    snapshot = await self.read(position.leg)
            except asyncio.CancelledError:
                raise
            except StalePositionRead:
                snapshot = None  # the reader already found it older than this stream
            except Exception as exc:
                if not needs_check():
                    return
                if not isinstance(exc, TransportError) or exc.reject_class not in {
                    RejectClass.POSITION_MODE, RejectClass.PERMISSION,
                }:
                    # Log only bounded classifications, never venue response bodies.
                    log.warning("private position check unavailable exchange=%s market=%s account_id=%s "
                                "error=%s reject=%s code=%s failures=%d",
                                self.adapter.exchange, position.leg.market, getattr(self.adapter, "account_id", None),
                                type(exc).__name__, getattr(getattr(exc, "reject_class", None), "value", None),
                                getattr(exc, "diagnostic_code", None), failures + 1)
                    delay = backoff_delay(failures)
                    failures += 1
                    continue
                if position.refusal is exc or self.accept_refusal(position.leg, exc, token):
                    return
                snapshot = None
            failures = 0  # answered: the next outage starts the ladder anew
            if not needs_check():
                return
            if snapshot is not None and self.accept_read(position.leg, snapshot, token):
                return
            delay = min(max(delay * 2, CHECK_RETRY_SEC[0]), CHECK_RETRY_SEC[1])
            if not warned and time.monotonic() - started >= CHECK_DIVERGENCE_SEC:
                warned = True
                log.warning("private position disagrees with REST exchange=%s market=%s",
                            self.adapter.exchange, position.leg.market)

    async def _keeper(self, ws):
        while True:
            await asyncio.sleep(self.protocol.heartbeat_sec)
            self._prune()
            if not self.positions:
                return
            self._pong.clear()
            async with asyncio.timeout(self.protocol.heartbeat_sec):
                application_ping = await self.protocol.keepalive(ws)
                pong = await ws.ping()
                await pong
                if application_ping:
                    await asyncio.wait_for(self._pong.wait(), getattr(self.protocol, "ping_timeout", self.protocol.heartbeat_sec))

    async def _receive(self, raw):
        try:
            await self.protocol.receive(self, raw)
        except TransportError:
            raise  # the stream itself is unusable: hedge mode, refusal, identity
        except Exception as exc:
            log.warning("private message unreadable exchange=%s market=%s type=%s at=%s",
                        self.adapter.exchange, self.protocol.market, type(exc).__name__, _parse_location(exc))
            self.recheck()

    async def _reader(self, ws):
        pending, self.protocol.pending = self.protocol.pending, []
        for raw in pending:
            self._prune()
            await self._receive(raw)
        async for raw in ws:
            self._prune()
            if self.protocol.is_pong(raw):
                self._pong.set()
                continue
            await self._receive(raw)
        raise TransportError("private socket closed")

    async def _run(self):
        attempt = 0
        while not self.closed:
            tasks = []
            started = None
            try:
                self._prune()
                if not self.positions:
                    break
                self.protocol.pending.clear()
                async with AsyncExitStack() as connection:
                    # Restoring the subscription is protective while a close waits for it.
                    with VenueBudget.work(self._work()):
                        url = await self.protocol.url()
                        ws = self.ws = await connection.enter_async_context(
                            self.connect(url, ping_interval=None, close_timeout=self.protocol.heartbeat_sec,
                                         additional_headers=self.protocol.handshake_headers))
                        await self.protocol.subscribe(ws)
                    self.generation = next(_generations)
                    self.connected = True
                    started = time.monotonic()
                    for position in self.positions.values():
                        self._check(position, reconnecting=True)
                    self.notify()
                    tasks = [asyncio.create_task(self._reader(ws)), asyncio.create_task(self._keeper(ws))]
                    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        task.result()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # The error type and the socket's close code tell a venue
                # close from a missed heartbeat; messages may quote the venue.
                log.warning("private stream reconnect exchange=%s market=%s error=%s close=%s",
                            self.adapter.exchange, self.protocol.market, type(exc).__name__,
                            getattr(self.ws, "close_code", None))
            finally:
                if self.connected:
                    self.generation = next(_generations)
                self.connected = False
                self.attempts += 1
                self.ws = None
                checks = [position.check for position in self.positions.values() if position.check is not None]
                for position in self.positions.values():
                    position.disconnect()
                self.notify()
                pending = [*tasks, *checks]
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
            if not self.positions:
                break
            if not self.closed:
                if started is not None and time.monotonic() - started >= self.protocol.heartbeat_sec:
                    attempt = 0
                await asyncio.sleep(backoff_delay(attempt))
                attempt += 1
        self.closed = True
        await self._close_protocol()

    async def _close_protocol(self):
        if self._protocol_close_task is None:
            async def cleanup():
                try:
                    async with asyncio.timeout(self.protocol.heartbeat_sec):
                        await self.protocol.close()
                except Exception:
                    log.warning("private subscription cleanup unavailable exchange=%s market=%s", self.adapter.exchange, self.protocol.market)
            # Natural shutdown and the last adapter lease may overlap. They
            # must await the same DELETE before its REST transport is closed.
            self._protocol_close_task = asyncio.create_task(cleanup())
        await asyncio.shield(self._protocol_close_task)

    async def close(self):
        self.closed = True
        self.notify()
        if self.task is not None:
            self.task.cancel()
            with suppress(asyncio.CancelledError):
                await self.task
            self.task = None
        await self._close_protocol()


def tracked_private_order(adapter, leg, client_id, exchange_order_id=None, *, side=None):
    """Match the order identity. A stream requiring a read cannot settle it alone."""
    for feed in adapter.__dict__.get("_private_feeds", {}).values():
        try:
            order = feed.find_order(leg.market, leg.raw_symbol, client_id)
            if order is None or order.leg != leg or side not in (None, order.side):
                continue
            if order.dispatch is not None and order.dispatch != dispatch_details():
                continue
            # Only a matching attempt may bind a previously unseen venue ID.
            if exchange_order_id is not None and order.exchange_id != str(exchange_order_id):
                feed.find_order(leg.market, leg.raw_symbol, client_id, exchange_order_id)
        except ValueError:
            # A stream identity conflict cannot supply evidence for this order.
            # Keep the caller's identity for the addressed REST lookup.
            continue
        return feed, order
    return None, None


def cached_order_result(adapter, leg, requested, client_id, exchange_order_id=None, **fingerprint):
    """Already received order evidence; never connect, wait or query REST."""
    if adapter is None:
        return None
    read = getattr(adapter, "cached_order_result", None)
    if read is not None:
        result = read(leg, requested, client_id, exchange_order_id=exchange_order_id, **fingerprint)
        return result if result is not None and not result.unknown else None
    _, order = tracked_private_order(adapter, leg, client_id, exchange_order_id, side=fingerprint.get("side"))
    if order is not None and not order.needs_read and order.result is not None and not order.result.unknown:
        return replace(order.result, requested_qty=requested)
    return None


async def wait_for_order_result(adapter, leg, requested, client_id, *, delay, exchange_order_id=None):
    """Wait until the next REST check, waking early on conclusive private evidence."""
    until = time.monotonic() + delay
    feed, order = tracked_private_order(adapter, leg, client_id, exchange_order_id)
    if order is not None:
        result = await feed.wait_order(order, timeout=max(0, until - time.monotonic()))
        if result is not None:
            return replace(result, requested_qty=requested)
    if (remaining := until - time.monotonic()) > 0:
        await asyncio.sleep(remaining)
    return cached_order_result(adapter, leg, requested, client_id, exchange_order_id)


def market_feed(adapter, market: str) -> PrivateFeed | None:
    """The adapter's feed for a per-market protocol, if one exists."""
    return adapter.__dict__.get("_private_feeds", {}).get(market)


def placement_feed(adapter) -> PrivateFeed | None:
    """The account feed tracking the order this adapter is placing now."""
    context = _order_context.get()
    return context[0] if context is not None and context[0].adapter is adapter else None


def placement_order(adapter) -> _Order | None:
    """The same record the account reader sees before the first venue reply."""
    context = _order_context.get()
    return context[1] if context is not None and context[0].adapter is adapter else None


def bind_private_contract_multiplier(adapter, multiplier: float) -> None:
    if order := placement_order(adapter):
        order.contract_multiplier = multiplier


def bind_private_terminal_qty(adapter, filled: float) -> None:
    if order := placement_order(adapter):
        if not order.accept_quantity(filled, terminal=True):
            # This adapter explicitly binds an authoritative placement size.
            # A contradictory frame cannot supply its price, fees or quantity.
            order.result = None
        order.terminal_qty = filled


async def private_order_result(adapter, leg, requested, client_id, exchange_id=None, **fingerprint):
    """Wait on the account reader; an expired/disconnected wait needs recovery.

    Recovery never resends a financial action. Its addressed venue lookup is
    deliberately separate from this ordinary, event-driven placement path.
    """
    context = _order_context.get()
    if context is None or context[0].adapter is not adapter:
        return cached_order_result(adapter, leg, requested, client_id, exchange_id, **fingerprint)
    feed, order = context
    if leg != order.leg or client_id != order.client_id:
        raise ValueError("private order waiter identity changed")
    order.requested = requested
    feed.bind_order_id(order, exchange_id)
    result = await feed.wait_order(order)
    return replace(result, requested_qty=requested) if result is not None else None


def track_private_orders(adapter):
    """Use the existing account feed for the lifetime of a placement."""
    place = getattr(adapter, "place_order", None)
    if (place is None or getattr(place, "_private_order_tracker", False)
            or adapter.exchange in LIGHTER_VENUES or adapter.exchange == "binalpha"):
        return

    @wraps(place)
    async def tracked(leg, side, qty, planned_price, client_order_id=None, **kwargs):
        if not client_order_id:
            raise ValueError("live execution requires a client order id")
        feed = private_feed(adapter, leg, adapter.position_snapshot)
        if feed is None:
            raise ValueError("live execution has no private protocol")
        async with feed.order(leg, side, qty, client_order_id) as order:
            result = await place(leg, side, qty, planned_price,
                                 client_order_id=client_order_id, **kwargs)
            # The same event can supply both a missing price and the time
            # that dates the position. Give them a single bounded window.
            undated = result.filled and result.filled_at_ms is None
            pending = result.unknown and result.exchange_order_id is not None
            if (not result.submission_error and (undated or pending)
                    and feed.protocol.position_clock(leg) == FRAME_CLOCK):
                settings = feed.protocol.settings
                await feed.wait_order(order, fill_time=True,
                                      timeout=min(settings.private_fill_time_sec, settings.private_order_timeout_sec))
            return feed.merge_order_response(order, result)

    tracked._private_order_tracker = True
    adapter.place_order = tracked


def retired(adapter) -> bool:
    """The pool has replaced or dropped this adapter: it finishes what it already
    started, but nothing new begins on it."""
    return adapter.__dict__.get("_private_retired", False)


def private_feed(adapter, leg, read: ReadPosition):
    """The adapter registry supplies protocols; unprovided markets use REST."""
    factory = getattr(adapter, "private_protocol", None)
    if factory is None:
        return None
    if retired(adapter):
        raise TransportError("private adapter has been retired")
    protocol = factory(leg)
    if protocol is None:
        return None
    feeds = adapter.__dict__.setdefault("_private_feeds", {})
    if protocol.market not in feeds or feeds[protocol.market].finished:
        feeds[protocol.market] = PrivateFeed(adapter, protocol, read, connect=adapter.private_connect)
    return feeds[protocol.market]


def watched_legs(adapter) -> list[LegKey]:
    """Every position the adapter's live feeds hold, watched or briefly retained."""
    return [position.leg for feed in adapter.__dict__.get("_private_feeds", {}).values() if not feed.closed
            for position in feed.positions.values()]


async def close_private_feeds(adapter, *, retire=True):
    if retire:
        adapter.__dict__["_private_retired"] = True
    await asyncio.gather(*(feed.close() for feed in adapter.__dict__.get("_private_feeds", {}).values()))
