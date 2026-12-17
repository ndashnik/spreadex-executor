"""Local operator client and shared execution response handling."""
from __future__ import annotations

import asyncio
from collections.abc import Mapping
from contextlib import suppress
from pathlib import Path

from executor.common.public_errors import public_market_symbol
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
    decode_frame,
    encode_frame,
)


class GuardUnavailableError(RuntimeError):
    def __init__(
        self,
        message: str = "Execution Guard is unavailable",
        *,
        request_may_have_reached: bool = False,
    ) -> None:
        super().__init__(message)
        self.request_may_have_reached = bool(request_may_have_reached)


class GuardRejectedError(RuntimeError):
    def __init__(
        self,
        code: str,
        message: str = "",
        *,
        exchange: str | None = None,
        position_unchanged: bool = False,
        retry_after_seconds: float | None = None,
        account_id: str | None = None,
        symbol: object = None,
    ) -> None:
        super().__init__(message or code)
        self.code = code
        normalized = str(exchange or "").strip().lower()
        self.exchange = normalized or None
        self.position_unchanged = position_unchanged
        self.retry_after_seconds = retry_after_seconds
        self.account_id = account_id
        self.symbol = public_market_symbol(symbol)

    @property
    def params(self) -> dict[str, object]:
        return {key: value for key, value in (
            ("exchange", self.exchange), ("symbol", self.symbol), ("accountId", self.account_id),
            ("retryAfterSeconds", self.retry_after_seconds),
        ) if value is not None}


def guard_result(response: Mapping[str, object]):
    """Decode the same response envelope for both transports."""
    if response.get("ok") is not True:
        error = response.get("error") if isinstance(response.get("error"), dict) else {}
        if error.get("code") == "capacity_exhausted":
            # The peer refuses this frame before starting its handler.
            # Treat both sides of the channel's bound identically; a
            # temporary shortage must not end a closing instruction.
            raise GuardUnavailableError("executor capacity is exhausted")
        raise GuardRejectedError(
            str(error.get("code") or "service_unavailable"),
            str(error.get("message") or ""),
            exchange=(
                str(error["exchange"])
                if isinstance(error.get("exchange"), str) else None
            ),
            position_unchanged=error.get("positionUnchanged") is True,
            retry_after_seconds=error.get("retryAfterSeconds"),
            account_id=error.get("accountId") if isinstance(error.get("accountId"), str) else None,
            symbol=error.get("symbol"),
        )
    return response.get("result")

class UnixGuardClient:
    """Local operator socket for account management."""
    def __init__(self, socket_path: Path, timeout_sec: float, *, record_timings: bool = True) -> None:
        self._socket_path = str(socket_path)
        self._timeout = float(timeout_sec)
        self._record_timings = record_timings

    async def call(self, method: str, payload: Mapping[str, object] | None = None):
        if not self._record_timings:
            return await self._call(method, payload)
        with (timing_context(request_id=request_id(), detailed=detailed_guard_method(method, payload),
                             **command_fields(payload or {})),
              timed("guard_rpc", method=method)):
            return await self._call(method, payload)

    async def _call(self, method: str, payload: Mapping[str, object] | None = None):
        request = {
            "version": PROTOCOL_VERSION,
            "method": method,
            "payload": dict(payload or {}),
            "requestId": request_id(),  # Outside the signed/hashed command payload.
        }
        writer = None
        request_may_have_reached = False
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_unix_connection(self._socket_path, limit=MAX_FRAME_BYTES),
                timeout=self._timeout,
            )
            writer.write(encode_frame(request))
            # From this point the kernel may have delivered the frame even if
            # drain/read later fails. Callers must reuse the same idempotency key.
            request_may_have_reached = True
            await asyncio.wait_for(writer.drain(), timeout=self._timeout)
            raw = await asyncio.wait_for(reader.readline(), timeout=self._timeout)
            response = decode_frame(raw)
        except (TimeoutError, OSError, GuardProtocolError) as exc:
            raise GuardUnavailableError(
                request_may_have_reached=request_may_have_reached,
            ) from exc
        finally:
            if writer is not None:
                writer.close()
                with suppress(OSError):
                    await writer.wait_closed()
        return guard_result(response)
