"""Authenticated, bounded RPC over one persistent executor connection.

TLS protects the connection. Ed25519 binds every frame to its installation and
session; sequence and deadline checks happen before business code is invoked.
Financial idempotency remains in the durable execution journal.
"""
from __future__ import annotations

import asyncio
import base64
import json
import logging
import math
import time
from collections import defaultdict
from uuid import uuid4

from cryptography.exceptions import InvalidSignature
from websockets.exceptions import ConnectionClosed
from websockets.protocol import State

from executor.budget import VenueBudget, request_work
from executor.command import command_permission
from executor.observability import (
    annotate_request,
    command_fields,
    detailed_guard_method,
    diagnostic_output,
    timing_context,
)
from executor.protocol import (
    HOSTED_IDENTITY,
    MAX_FRAME_BYTES,
    GuardProtocolError,
    canonical_json,
    encode_batches,
    execution_reply_payload,
    frame_limit,
    public_error_code,
    public_error_frame,
)

log = logging.getLogger(__name__)
# How far ordinary frames may run ahead of their read shares: a burst is read at once.
READ_AHEAD_SEC = 5.0
# A larger frame is never ordinary: many owners could send theirs at one moment.
ORDINARY_FRAME_BYTES = 32 * 1024


class ChannelClosed(ConnectionError):
    def __init__(self, *, may_have_reached: bool):
        super().__init__("executor connection unavailable")
        self.may_have_reached = may_have_reached


class Pace:
    """A steady rate per second, of which up to ``ahead`` seconds can be used at once."""

    def __init__(self, rate: float, ahead: float = 0.0):
        if not rate > 0:
            raise ValueError("invalid executor pace")
        self.rate, self.ahead, self.until = rate, ahead, 0.0
        self.turn = asyncio.Lock()  # first come, first served

    def wait(self) -> float:
        return max(0.0, self.until - self.ahead - time.perf_counter())

    def spend(self, amount: float) -> None:
        self.until = max(self.until, time.perf_counter()) + amount / self.rate


class ReadLimit:
    """Event-loop time that a group of owners may spend on checking their frames.

    Each owner has a small share that a new connection does not renew. Frames
    within it are ordinary; the rest, and large ones, are excess. Both kinds have
    one share for the whole group, where owners take turns, so neither the number
    of owners nor a busy one of them takes the loop from the others.
    """

    def __init__(self, *, own: float, ordinary: float, excess: float):
        self.owners = defaultdict(lambda: Pace(own, READ_AHEAD_SEC))
        self.ordinary = Pace(ordinary, READ_AHEAD_SEC)
        self.excess = Pace(excess)


def signed_frame(payload: dict, key, *, max_bytes: int = MAX_FRAME_BYTES) -> str:
    raw = canonical_json(payload).encode()
    signature = base64.b64encode(key.sign(raw)).decode()
    frame = canonical_json({"body": payload, "signature": signature})
    if len(frame.encode()) > max_bytes:
        raise GuardProtocolError("executor frame too large")
    return frame


def _wire_int(text: str) -> int:
    # The widest integers here are 128-bit stream generations. A wider one
    # would raise OverflowError in the first float comparison that meets it.
    value = int(text)
    if value.bit_length() > 128:
        raise ValueError("executor integer out of range")
    return value


def verified_frame(raw: str | bytes, key) -> dict:
    try:
        if len(raw.encode() if isinstance(raw, str) else raw) > MAX_FRAME_BYTES:
            raise ValueError()
        frame = json.loads(raw, parse_int=_wire_int)
        if not isinstance(frame, dict) or set(frame) != {"body", "signature"} or not isinstance(frame["body"], dict):
            raise ValueError()
        signature = base64.b64decode(frame["signature"], validate=True)
        key.verify(signature, canonical_json(frame["body"]).encode())
        return frame["body"]
    except (InvalidSignature, TypeError, ValueError, KeyError, RecursionError) as exc:
        raise GuardProtocolError("invalid executor signature or frame") from exc


class Channel:
    def __init__(self, socket, *, session: str, owner_id: int, key, peer_key,
                 handler, timeout: float, frame_ttl: float, clock=time.time, tasks=None, max_pending=64,
                 protection_reserve=0.25, read_limit: ReadLimit | None = None):
        if (not session or type(owner_id) is not int or owner_id < 0
                or not math.isfinite(timeout) or timeout <= 0
                or not math.isfinite(frame_ttl) or frame_ttl <= 0
                or type(max_pending) is not int or max_pending < 2
                or not math.isfinite(protection_reserve) or not 0 < protection_reserve < 1):
            raise ValueError("invalid executor channel configuration")
        self.socket, self.session, self.owner_id = socket, session, owner_id
        self.key, self.peer_key, self.handler = key, peer_key, handler
        self.timeout, self.frame_ttl, self.clock = timeout, frame_ttl, clock
        self.max_pending = max_pending
        self.max_frame_bytes = frame_limit(owner_id)
        self.read_limit = read_limit
        self.normal_pending = max(1, math.floor(max_pending * (1 - protection_reserve)))
        self.closed = False
        self._sent = self._received = 0
        self._send_lock = asyncio.Lock()
        self._pending = {}
        self._streams = {}
        self.on_sample = None
        self._changes = {}
        self._tasks = tasks if tasks is not None else set()

    async def _send(self, kind, request_id, payload):
        sending = False
        try:
            async with asyncio.timeout(self.timeout), self._send_lock:
                if self.closed:
                    raise ChannelClosed(may_have_reached=False)
                sequence = self._sent + 1
                now = self.clock()
                frame = signed_frame(dict(session=self.session, owner=self.owner_id, seq=sequence,
                                          issued=now, expires=now + self.frame_ttl, kind=kind,
                                          id=request_id, payload=payload), self.key,
                                     max_bytes=self.max_frame_bytes)
                self._sent = sequence
                sending = True
                await self.socket.send(frame)
        except asyncio.CancelledError:
            if sending:
                # A cancelled write may have delivered part or all of a frame.
                # Only a new connection can establish a known sequence again.
                await self.close()
            raise
        except (OSError, ConnectionClosed, TimeoutError) as exc:
            if sending:
                await self.close()
            raise ChannelClosed(may_have_reached=sending) from exc

    @property
    def can_report(self):
        # Never queue optional work behind order traffic.
        return not self.closed and not self._send_lock.locked() and not self.socket.transport.get_write_buffer_size()

    async def report(self, payload):
        if self.can_report:
            await self._send("sample", uuid4().hex, payload)

    async def _reply(self, kind, request_id, payload, *, execution=False):
        try:
            if execution:
                payload["result"] = execution_reply_payload(payload["result"])
            await self._send(kind, request_id, payload)
        except Exception:
            # The method may already have committed a fill. A serialization or
            # delivery error is an unknown outcome, never a new method refusal.
            await self.close()

    def _pending_limit(self, work: str) -> int:
        if work == "view":
            return self.normal_pending // 2  # a slow venue's balances leave room for commands
        return self.max_pending if work == "protect" else self.normal_pending

    async def call(self, domain: str, method: str, payload: dict):
        if len(self._pending) >= self._pending_limit(request_work(domain, method, payload)):
            raise ChannelClosed(may_have_reached=False)
        request_id = uuid4().hex
        annotate_request(rpc_id=request_id)
        future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        sent = False
        try:
            sent = True
            await self._send("request", request_id, dict(domain=domain, method=method, args=payload))
            async with asyncio.timeout(self.timeout):
                return await future
        except TimeoutError as exc:
            raise ChannelClosed(may_have_reached=sent) from exc
        finally:
            self._pending.pop(request_id, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()  # A send failure can race the reader's close.

    async def stream(self, domain: str, method: str, changes):
        request_id = uuid4().hex
        queue = asyncio.Queue(maxsize=self.max_pending)
        self._streams[request_id] = queue

        async def send_changes():
            first = True
            try:
                async for change in changes:
                    await self._send("subscribe" if first else "change", request_id,
                                     dict(domain=domain, method=method, args=change) if first else change)
                    first = False
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                await queue.put(exc)

        sending = asyncio.create_task(send_changes())
        try:
            while True:
                item = await asyncio.wait_for(queue.get(), self.timeout)
                if isinstance(item, BaseException):
                    raise item
                yield item
        finally:
            self._streams.pop(request_id, None)
            sending.cancel()
            await asyncio.gather(sending, return_exceptions=True)
            if not self.closed:
                await self._send("cancel", request_id, {})

    def _validate(self, body):
        if set(body) != {"session", "owner", "seq", "issued", "expires", "kind", "id", "payload"}:
            raise GuardProtocolError("invalid executor envelope")
        now = self.clock()
        if (body["session"] != self.session or type(body["owner"]) is not int or body["owner"] != self.owner_id
                or type(body["seq"]) is not int or body["seq"] != self._received + 1
                or not isinstance(body["id"], str) or len(body["id"]) != 32
                or type(body["issued"]) not in (int, float) or type(body["expires"]) not in (int, float)
                or not math.isfinite(body["issued"]) or not math.isfinite(body["expires"])
                or not body["issued"] <= body["expires"] <= body["issued"] + self.frame_ttl
                or not isinstance(body["payload"], dict)):
            raise GuardProtocolError("expired, repeated or foreign executor command")
        # Results and facts have no trading authority. They can arrive after
        # a receiver pause without expiring an already executed order.
        if body["kind"] in ("request", "subscribe", "change", "cancel") and (
                body["issued"] > now + self.frame_ttl or body["expires"] < now):
            raise GuardProtocolError("expired executor command")
        self._received = body["seq"]

    async def _dispatch(self, request_id, request, stream, *, work, deadline):
        try:
            if set(request) != {"domain", "method", "args"} or not isinstance(request["args"], dict):
                raise GuardProtocolError("invalid executor request")
            payload = request["args"]
            scope = payload.get("scope")
            claimed_owner = scope.get("userId") if isinstance(scope, dict) else payload.get("userId", self.owner_id)
            if self.owner_id != HOSTED_IDENTITY and claimed_owner != self.owner_id:
                raise PermissionError("executor owner does not match command")
            if stream:
                queue = self._changes[request_id]
                initial = payload

                async def updates():
                    yield initial
                    while True:
                        change = await queue.get()
                        if change is None:
                            return
                        yield change

                payload = {"heartbeatSec": payload["heartbeatSec"], "changes": updates()}
            with (
                timing_context(request_id=request_id, rpc_id=request_id, method=request["method"],
                               detailed=detailed_guard_method(request["method"], payload),
                               defer=request["method"] == "place_portion",
                               **command_fields(request["args"])),
                command_permission(lambda: not self.closed, deadline=deadline),
                VenueBudget.work(work),
            ):
                result = await self.handler(request["domain"], request["method"], payload)
                if stream:
                    try:
                        async for item in result:
                            if request["method"] == "position_events":
                                for frame in encode_batches(item.items(), dict, max_bytes=self.max_frame_bytes - 1024):
                                    await self._send("event", request_id, json.loads(frame))
                            else:
                                await self._send("event", request_id, item)
                    finally:
                        await result.aclose()
                elif not self.closed:
                    await self._reply(
                        "result", request_id, dict(ok=True, result=result),
                        execution=request["domain"] == "execution",
                    )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self.closed:
                await self._reply("event_error" if stream else "result", request_id,
                                  dict(ok=False, error=public_error_frame(exc, request.get("method"))))
        finally:
            self._changes.pop(request_id, None)

    def _verify(self, raw) -> dict:
        body = verified_frame(raw, self.peer_key)
        self._validate(body)
        return body

    async def _read(self, raw) -> dict:
        # Frames buffered during a pause arrive without suspending the
        # reader. One turn per frame lets consumers drain the bounded
        # queues as fast as they fill, so a backlog never overflows them.
        await asyncio.sleep(0)
        limit = self.read_limit
        if limit is None:
            return self._verify(raw)
        own = limit.owners[self.owner_id]
        ordinary = len(raw) <= ORDINARY_FRAME_BYTES and not own.wait()
        shares = (limit.ordinary, own) if ordinary else (limit.excess,)
        async with shares[0].turn:
            if wait := shares[0].wait():
                await asyncio.sleep(wait)
                if self.closed or self.socket.state is not State.OPEN:
                    # What an ended session left unread must not hold up the others.
                    raise ChannelClosed(may_have_reached=True)
            started = time.perf_counter()
            try:
                return self._verify(raw)
            finally:
                spent = time.perf_counter() - started
                for share in shares:
                    share.spend(spent)

    async def run(self):
        try:
            async for raw in self.socket:
                body = await self._read(raw)
                kind, request_id, payload = body["kind"], body["id"], body["payload"]
                if kind in ("request", "subscribe"):
                    if not isinstance(payload.get('args'),dict):
                        raise GuardProtocolError('invalid executor request arguments')
                    work = request_work(payload.get("domain"), payload.get("method"), payload["args"])
                    if len(self._tasks) >= self._pending_limit(work):
                        await self._send("event_error" if kind == "subscribe" else "result", request_id,
                                         dict(ok=False, error=dict(code="capacity_exhausted")))
                        continue
                    if kind == "subscribe":
                        if request_id in self._changes:
                            raise GuardProtocolError("duplicate executor subscription")
                        self._changes[request_id] = asyncio.Queue(maxsize=self.max_pending)
                    deadline = time.monotonic() + max(0, body["expires"] - self.clock())
                    task = asyncio.create_task(self._dispatch(
                        request_id, payload, kind == "subscribe", work=work, deadline=deadline,
                    ))
                    self._tasks.add(task)
                    task.add_done_callback(self._tasks.discard)
                elif kind == "sample" and self.on_sample is not None:
                    now = self.clock()
                    if not self.closed and body["issued"] - self.frame_ttl <= now <= body["expires"]:
                        with diagnostic_output():
                            self.on_sample(self, payload)
                elif kind == "result":
                    future = self._pending.get(request_id)
                    if future is not None and not future.done():
                        future.set_result(payload)
                elif kind in ("event", "event_error"):
                    queue = self._streams.get(request_id)
                    if queue is not None:
                        queue.put_nowait(payload if kind == "event" else GuardProtocolError("executor subscription refused"))
                elif kind in ("change", "cancel"):
                    queue = self._changes.get(request_id)
                    if queue is not None:
                        queue.put_nowait(None if kind == "cancel" else payload)
                else:
                    raise GuardProtocolError("unknown executor frame kind")
        except Exception as exc:
            log.warning("executor channel ended owner=%s type=%s code=%s",
                        self.owner_id, type(exc).__name__, public_error_code(exc))
            raise
        finally:
            self.closed = True
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(ChannelClosed(may_have_reached=True))
            for queue in self._streams.values():
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(ChannelClosed(may_have_reached=True))
            for queue in self._changes.values():
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)

    async def close(self):
        self.closed = True
        await self.socket.close()
