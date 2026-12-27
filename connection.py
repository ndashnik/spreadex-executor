"""Outbound executor connection with pinned identities and a fresh session.

TLS is required outside loopback. Each session authorizes only its own frames.
"""
from __future__ import annotations

import asyncio
import logging
import math
import random
import time
from contextlib import suppress
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import (
    load_pem_private_key,
    load_pem_public_key,
)

from executor.channel import Channel, signed_frame, verified_frame
from executor.command import finish_cleanup
from executor.common.private_file import open_private_file
from executor.common.websocket import PrivateWebSocketConnect
from executor.protocol import MAX_FRAME_BYTES, PROTOCOL_VERSION, GuardProtocolError

log = logging.getLogger(__name__)

# Grace period for offline restarts and server-side connection alerts.
CONNECTION_NOTICE_DELAY_SEC = 5 * 60


def load_identity(path: Path):
    with open_private_file(path, binary=True) as file:
        key = load_pem_private_key(file.read(), password=None)
    if not isinstance(key,Ed25519PrivateKey):
        raise ValueError("executor identity must be a private Ed25519 key")
    return key


def public_identity(path: Path):
    key = load_pem_public_key(path.read_bytes())
    if not isinstance(key,Ed25519PublicKey):
        raise ValueError("peer identity must be a public Ed25519 key")
    return key


def validate_endpoint(url: str):
    parsed = urlsplit(url)
    if (parsed.scheme not in ("ws", "wss") or not parsed.hostname or parsed.port == 0
            or parsed.username is not None or parsed.fragment or parsed.query
            or parsed.scheme == "ws" and parsed.hostname not in ("127.0.0.1", "::1", "localhost")):
        raise ValueError("executor endpoint requires TLS or loopback")
    return url


async def receive(socket, key, *, timeout):
    async with asyncio.timeout(timeout):
        return verified_frame(await socket.recv(), key)


def check_clock(stamp, now, tolerance):
    if type(stamp) not in (int, float) or not math.isfinite(stamp):
        raise GuardProtocolError("invalid handshake clock")
    if abs(now - stamp) > tolerance:
        raise GuardProtocolError("clock difference exceeds command lifetime; synchronize server clocks", code="clock_skew")


def protocol_mismatch(*, executor_version: int, server_version: int) -> GuardProtocolError:
    if 0 < executor_version < server_version:
        return GuardProtocolError("Executor update required. Choose a newer image.", code="update_required")
    if 0 < server_version < executor_version:
        return GuardProtocolError("Spreadex still uses an older protocol. Retry after the server update.",
                                  code="server_protocol_older")
    return GuardProtocolError("invalid protocol version mismatch")


async def executor_session(socket, *, owner_id, key, peer_key, timeout, frame_ttl, clock=time.time, confirm=True,
                           on_update_notice=None):
    nonce = uuid4().hex
    hello = dict(version=PROTOCOL_VERSION, owner=owner_id, nonce=nonce, maxAge=frame_ttl, clientTime=clock())
    await socket.send(signed_frame(hello, key))
    challenge = await receive(socket, peer_key, timeout=timeout)
    if (set(challenge) in ({"owner", "nonce", "requiredVersion"}, {"owner", "nonce", "requiredVersion", "notice"})
            and challenge["owner"] == owner_id and challenge["nonce"] == nonce
            and type(challenge["requiredVersion"]) is int):
        if on_update_notice and challenge["requiredVersion"] > PROTOCOL_VERSION:
            on_update_notice(challenge.get("notice"))
        raise protocol_mismatch(executor_version=PROTOCOL_VERSION, server_version=challenge["requiredVersion"])
    if (set(challenge) != set(hello) | {"session", "serverTime"}
            or any(challenge[k] != value for k, value in hello.items() if k != "maxAge")
            or type(challenge["maxAge"]) not in (int, float) or not math.isfinite(challenge["maxAge"])
            or not 0 < challenge["maxAge"] <= frame_ttl
            or not isinstance(challenge["session"], str) or len(challenge["session"]) != 32):
        raise GuardProtocolError("invalid executor handshake")
    check_clock(challenge["serverTime"], clock(), challenge["maxAge"])
    if confirm:
        await socket.send(signed_frame(challenge, key))
    return challenge["session"], challenge["maxAge"]


async def probe_connection(*, url, ssl_context=None, **session):
    """Verify the signed handshake without replacing a running connection."""
    validate_endpoint(url)
    async with PrivateWebSocketConnect(
        url, **({"ssl": ssl_context} if ssl_context is not None else {}),
        max_size=MAX_FRAME_BYTES, compression=None, close_timeout=0, open_timeout=session["timeout"],
    ) as socket:
        await executor_session(socket, **session, confirm=False)


async def _until_enabled(enabled: asyncio.Event, stop: asyncio.Event) -> None:
    waits = [asyncio.ensure_future(enabled.wait()), asyncio.ensure_future(stop.wait())]
    try:
        await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for wait in waits:
            wait.cancel()


async def run_outbound(*, url, owner_id, key, peer_key, handler, timeout, frame_ttl,
                       on_disconnect, stop: asyncio.Event, enabled: asyncio.Event, retry_sec=1.0,
                       ssl_context=None, on_connect=lambda channel: None, on_connection_error=lambda reason: None,
                       on_update_notice=None):
    """Keep one server session while the owner enables the connection."""
    validate_endpoint(url)
    tasks = set()
    try:
        while not stop.is_set():
            if not enabled.is_set():
                await _until_enabled(enabled, stop)
                continue
            connected = False
            channel = None
            try:
                # A closing channel has nothing left to deliver: unanswered
                # calls are already unknown outcomes for the journal. Waiting
                # for a goodbye from a peer that stopped reading only keeps
                # that peer sending orders into a dead link, so close at once.
                async with PrivateWebSocketConnect(
                    url, **({"ssl": ssl_context} if ssl_context is not None else {}),
                    additional_headers={"X-Spreadex-Update-Notice": "1"} if on_update_notice else None,
                    max_size=MAX_FRAME_BYTES, max_queue=16, compression=None,
                    ping_interval=frame_ttl / 2, ping_timeout=frame_ttl,
                    close_timeout=0, open_timeout=timeout,
                ) as socket:
                    session, agreed_ttl = await executor_session(socket, owner_id=owner_id, key=key,
                        peer_key=peer_key, timeout=timeout, frame_ttl=frame_ttl, on_update_notice=on_update_notice)
                    if not enabled.is_set():
                        continue  # Disabled during the handshake: no command is accepted.
                    connected = True
                    channel = Channel(socket, session=session, owner_id=owner_id, key=key,
                                      peer_key=peer_key, handler=handler, timeout=timeout,
                                      frame_ttl=agreed_ttl, tasks=tasks)
                    on_connect(channel)
                    await channel.run()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Never log raw frames, URLs, signatures or exception strings.
                reason = exc.code if isinstance(exc, GuardProtocolError) else "connection_error"
                log.warning("executor connection unavailable type=%s reason=%s", type(exc).__name__, reason)
                if not connected and enabled.is_set():
                    on_connection_error(reason)
            finally:
                if connected:
                    if channel is not None:
                        channel.closed = True
                    try:
                        await on_disconnect()
                    finally:
                        # Channel.run has fenced old handlers and ended their
                        # subscription inputs. A handler already inside its
                        # adapter may still finish a financial request: settle
                        # every accepted task before a new session can recover
                        # or admit work. Cancellation cannot bypass the drain.
                        if tasks:
                            await finish_cleanup(asyncio.gather(*tuple(tasks), return_exceptions=True))
            with suppress(TimeoutError):
                # Every executor loses a restarted server at the same moment.
                # The spread keeps them from returning at the same moment too.
                await asyncio.wait_for(stop.wait(), retry_sec * random.uniform(0.5, 1.5))
    finally:
        # Accepted financial work finishes even if its reply lost the link.
        # The process's shutdown deadline is enforced by its supervisor.
        if tasks:
            await finish_cleanup(asyncio.gather(*tuple(tasks), return_exceptions=True))
