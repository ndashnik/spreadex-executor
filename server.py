from __future__ import annotations

import asyncio
import logging
import os
import socket
import stat
import time
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from pathlib import Path

from executor.budget import VenueBudget, request_work
from executor.observability import (
    command_fields,
    detailed_guard_method,
    request_id,
    timed,
    timing_context,
)
from executor.protocol import (
    MAX_FRAME_BYTES,
    PROTOCOL_VERSION,
    GuardProtocolError,
    GuardPublicError,
    decode_frame,
    encode_frame,
    public_error_frame,
)

log = logging.getLogger("executor.server")

# A refusal that repeats on every poll (an expired session, a busy refresh) is
# one fact: it is logged when it starts and then once per interval, with the
# number of repeats, so the journal keeps the time before it for diagnosis.
REJECT_LOG_INTERVAL_SEC = 60.0
_reject_log: dict[tuple[str, str, str, str], list] = {}


def _log_rejection(domain: str, method: str, code: str, error: str) -> None:
    now = time.monotonic()
    key = (domain, method, code, error)
    last = _reject_log.setdefault(key, [-REJECT_LOG_INTERVAL_SEC, 0])
    if now - last[0] < REJECT_LOG_INTERVAL_SEC:
        last[1] += 1
        return
    log.warning(
        "Guard %s method=%s rejected code=%s type=%s repeats=%d",
        domain, method, code, error, last[1],
    )
    last[0], last[1] = now, 0

Handler = Callable[[str, Mapping[str, object]], Awaitable[object]]


def _unlink_owned_socket(path: Path, identity: tuple[int, int]) -> None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if (stat.S_ISSOCK(info.st_mode) and info.st_uid == os.geteuid()
            and (info.st_dev, info.st_ino) == identity):
        path.unlink()


def _prepare_socket_path(path: Path, *, shared: bool) -> None:
    path.parent.mkdir(mode=0o750 if shared else 0o700, parents=True, exist_ok=True)
    if not shared:
        directory = path.parent.lstat()
        if not (stat.S_ISDIR(directory.st_mode)
                and directory.st_uid == os.geteuid()
                and stat.S_IMODE(directory.st_mode) == 0o700):
            raise RuntimeError(
                f"operator socket directory must be owned by the executor uid with mode 0700: {path.parent}"
            )
    if not path.exists() and not path.is_symlink():
        return
    info = path.lstat()
    if not stat.S_ISSOCK(info.st_mode):
        raise RuntimeError(f"refusing to replace non-socket path: {path}")
    if info.st_uid != os.geteuid():
        raise RuntimeError(f"refusing to replace socket owned by another uid: {path}")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.settimeout(0.2)
    try:
        probe.connect(str(path))
    except (ConnectionRefusedError, FileNotFoundError):
        pass
    else:
        raise RuntimeError(f"another Execution Guard is already listening at {path}")
    finally:
        probe.close()
    path.unlink()


async def _serve_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    handler: Handler,
    domain: str,
) -> None:
    method = "<unparsed>"
    try:
        raw = await reader.readline()
        request = decode_frame(raw)
        if int(request.get("version") or 0) != PROTOCOL_VERSION:
            raise GuardProtocolError("unsupported Guard IPC protocol version")
        method = str(request.get("method") or "")
        payload = request.get("payload")
        if not method or not isinstance(payload, dict):
            raise GuardProtocolError("invalid Guard IPC request")
        if method == "health":
            if payload:
                raise GuardProtocolError("health takes no arguments")
            # Listeners begin dispatching only after startup journal cleanup.
            # Health never reads accounts or performs exchange/SQL work.
            result = {"status": "ok"}
        else:
            async def observed_handler(method, payload):
                with timing_context(
                    request_id=request_id(request.get("requestId")),
                    method=method,
                    detailed=detailed_guard_method(method, payload),
                    **command_fields(payload),
                ), timed("guard_handler", domain=domain, method=method):
                    return await handler(method, payload)

            with VenueBudget.work(request_work(domain, method, payload)):
                result = await observed_handler(method, payload)
        response = {"ok": True, "result": result}
    except asyncio.CancelledError:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()
        raise
    except Exception as exc:  # sanitized response; credential payload is never logged
        error = public_error_frame(exc, method)
        code = error["code"]
        if code == "service_unavailable" and not isinstance(exc, GuardPublicError):
            log.exception("Guard %s method=%s failed", domain, method)
        else:
            _log_rejection(domain, method, code, type(exc).__name__)
        response = {"ok": False, "error": {**error, "message": code}}
    try:
        writer.write(encode_frame(response))
        await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


class GuardSocketServer:
    def __init__(self, path: Path, handler: Handler, *, shared: bool = False) -> None:
        self._path = path
        self._handler = handler
        self._shared = shared
        self._listener: tuple[asyncio.AbstractServer, Path, tuple[int, int]] | None = None
        self._client_tasks: set[asyncio.Task] = set()
        self._closing = False

    def _accept_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        if self._closing:
            writer.close()
            return
        task = asyncio.create_task(
            _serve_client(reader, writer, self._handler, "control"),
            name="execution-guard-control-client",
        )
        self._client_tasks.add(task)
        task.add_done_callback(self._client_tasks.discard)

    async def bind(self) -> None:
        """Reserve the listener before accepting commands."""
        if self._listener is not None:
            return
        path = self._path
        _prepare_socket_path(path, shared=self._shared)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        identity = None
        try:
            sock.setblocking(False)
            sock.bind(str(path))
            info = path.lstat()
            identity = (info.st_dev, info.st_ino)
            # Reserve LISTEN before handing the socket to asyncio.
            sock.listen()
            os.chmod(path, 0o660 if self._shared else 0o600)
            server = await asyncio.start_unix_server(
                self._accept_client, sock=sock, start_serving=False, limit=MAX_FRAME_BYTES,
            )
        except BaseException:
            sock.close()
            if identity is not None:
                _unlink_owned_socket(path, identity)
            raise
        self._listener = (server, path, identity)

    async def start(self) -> None:
        await self.bind()
        self._closing = False
        server, path, _ = self._listener
        await server.start_serving()
        log.info("Execution Guard socket ready at %s", path)

    async def close(self) -> None:
        self._closing = True
        listener, self._listener = self._listener, None
        if listener is None:
            return
        server, path, identity = listener
        server.close()
        try:
            # wait_closed() also waits for live transports on Python 3.12. Cancel
            # their owners first; permanent book/position streams never end alone.
            while self._client_tasks:
                clients = tuple(self._client_tasks)
                for task in clients:
                    task.cancel()
                await asyncio.gather(*clients, return_exceptions=True)
                self._client_tasks.difference_update(clients)
            await server.wait_closed()
        finally:
            _unlink_owned_socket(path, identity)
