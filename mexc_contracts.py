"""MEXC linear contract metadata shared by feeds and execution."""
import asyncio
import math
import time
from collections.abc import Awaitable, Callable
from typing import Literal

from executor.adapters.rest import TransportError
from executor.execution import RejectClass

PERP_CONTRACTS_PATH = "/api/v1/contract/detail"
PERP_CONTRACTS_TTL_SEC = 3600.0
PERP_RATE_LIMIT_CODE = "510"
_PERP_CONTRACTS_FETCH_INTERVAL_SEC = 5.0
_PERP_CONTRACTS_DISABLED_TTL_SEC = 60.0


class ContractMetadataError(TransportError):
    """Unusable contract metadata, with a distinct verdict for API access."""

    def __init__(self, message: str, *, api_access: Literal["disabled", "unverified"] | None = None,
                 reject_class: RejectClass | None = None) -> None:
        super().__init__(message, reject_class=reject_class)
        self.api_access = api_access


def perp_contract_rows(status: int, body: object) -> dict[str, dict]:
    """Decode the same public contract table for Guard and the book feed."""
    code = body.get("code") if isinstance(body, dict) else None
    rows = body.get("data") if (
        status == 200 and isinstance(body, dict)
        and type(code) is int and code == 0 and body.get("success", True) is True
    ) else None
    contracts = {
        row["symbol"]: row
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("symbol"), str) and row["symbol"]
    } if isinstance(rows, list) else {}
    if not contracts:
        rate_limited = status in {418, 429} or str(code) == PERP_RATE_LIMIT_CODE
        raise ContractMetadataError(
            f"mexc contract detail did not return a table (HTTP {status}, code={code!r})",
            api_access="unverified",
            reject_class=RejectClass.RATE_LIMIT if rate_limited else None,
        )
    return contracts


def _finite_positive(value: object) -> float | None:
    """A real, finite, positive number — or None.

    `float()` happily produces nan and inf, and `nan <= 0` is False, so a
    naive lower bound lets both through. On a boundary that decides order
    sizes, anything that is not an ordinary positive number is unusable.
    """
    # bool is an int subclass, and float(True) == 1.0. At a live sizing
    # boundary that coercion is never a meaningful contract size.
    if isinstance(value, bool):
        return None
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number) or number <= 0.0:
        return None
    return number


def perp_contract_size(row: object, symbol: str) -> float:
    """Convert receipts and positions for linear contracts to base units."""
    if not isinstance(row, dict):
        raise ContractMetadataError(f"mexc contract {symbol} has no metadata")
    quote = str(row.get("quoteCoin") or "")
    settle = str(row.get("settleCoin") or "")
    if not quote or not settle or quote != settle:
        raise ContractMetadataError(
            f"mexc {symbol} is an inverse contract (settles in {settle or '?'}, "
            f"quoted in {quote or '?'}) and this engine trades linear only"
        )
    size = _finite_positive(row.get("contractSize"))
    if size is None:
        raise ContractMetadataError(
            f"mexc contractSize unusable for {symbol}: {row.get('contractSize')!r}"
        )
    return size


def _api_allowed(row: dict | None) -> bool | None:
    if row is None:
        return None
    api_allowed = row.get("apiAllowed")
    if api_allowed is False:
        return False
    # A true flag alone does not prove a contract status. Only an actual
    # JSON integer can carry that status, including zero for live.
    return True if api_allowed is True and type(row.get("state")) is int else None


def tradable_perp_contract_size(row: dict, symbol: str) -> float:
    """Require the venue's API permission and a live state before trading."""
    api_allowed = _api_allowed(row)
    if api_allowed is False:
        raise ContractMetadataError(f"mexc contract {symbol} is not API-tradable", api_access="disabled")
    if api_allowed is None:
        raise ContractMetadataError(f"mexc contract {symbol} API access is unverified", api_access="unverified")
    if row["state"] != 0:
        raise ContractMetadataError(f"mexc contract {symbol} is not live (state={row['state']!r})")
    return perp_contract_size(row, symbol)


class PerpContracts:
    """One bulk table and one request window per process.

    Healthy rows use the normal cache lifetime. API access can change, so
    refused rows are rechecked sooner, and absent or unverified rows use the
    endpoint's five-second interval. A failed read does not update the table.
    """

    def __init__(self, ttl_sec: float) -> None:
        self._ttl_sec = ttl_sec
        self._rows: dict[str, dict] = {}
        self._fetched_at = float("-inf")
        self._retry_at = float("-inf")
        self._lock = asyncio.Lock()

    async def row(self, symbol: str, fetch: Callable[[], Awaitable[dict[str, dict]]]) -> dict:
        row = self._rows.get(symbol)
        if (row is not None and _api_allowed(row) is True
                and time.monotonic() - self._fetched_at < self._ttl_sec):
            return row
        async with self._lock:
            now = time.monotonic()
            row = self._rows.get(symbol)
            allowed = _api_allowed(row)
            ttl = self._ttl_sec
            if allowed is not True:
                ttl = min(ttl, _PERP_CONTRACTS_DISABLED_TTL_SEC if allowed is False
                          else _PERP_CONTRACTS_FETCH_INTERVAL_SEC)
            if now - self._fetched_at >= ttl:
                if now < self._retry_at:
                    raise ContractMetadataError(
                        "mexc contract table refresh pending", api_access="unverified",
                    )
                self._retry_at = now + _PERP_CONTRACTS_FETCH_INTERVAL_SEC
                self._rows = await fetch()
                self._fetched_at = time.monotonic()
                row = self._rows.get(symbol)
        if row is None:
            raise ContractMetadataError(
                f"mexc contract {symbol} is not in the venue's contract table", api_access="unverified",
            )
        return row
