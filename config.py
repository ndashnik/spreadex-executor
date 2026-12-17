from __future__ import annotations

import math
import os
from dataclasses import dataclass
from pathlib import Path

from executor.common.contracts import GUARD_REQUEST_TIMEOUT_SEC
from executor.common.position_change import zero_confirmation
from executor.instructions import SLIPPAGE_MAX_PCT
from executor.models import MARKET_DEX

_RESERVATION_QUOTE_MAX_AGE_MS = 120_000
_RESERVATION_QUOTE_OVERRIDES_MS = {(MARKET_DEX, "binalpha"): 180_000}


def reservation_quote_max_age_ms(market: str, exchange: str) -> int:
    """Upper bound for execution price evidence, in addition to the feed's own limit."""
    return _RESERVATION_QUOTE_OVERRIDES_MS.get((market, exchange), _RESERVATION_QUOTE_MAX_AGE_MS)


def _path(name: str, default: str) -> Path:
    value = str(os.environ.get(name) or default).strip()
    if not value:
        raise RuntimeError(f"{name} must not be empty")
    return Path(value)


def _positive_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, default))
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{name} must be a number") from exc
    if not math.isfinite(value) or value <= 0:
        raise RuntimeError(f"{name} must be finite and positive")
    return value


def _positive_int(name: str, default: int) -> int:
    try:
        value = int(os.environ.get(name, default))
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{name} must be an integer") from exc
    if value <= 0:
        raise RuntimeError(f"{name} must be positive")
    return value


def _non_negative_float(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, default))
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"{name} must be a number") from exc
    if not math.isfinite(value) or value < 0:
        raise RuntimeError(f"{name} must be finite and non-negative")
    return value


@dataclass(frozen=True)
class GuardSettings:
    control_socket: Path
    key_directory: Path
    active_key_id: str
    request_timeout_sec: float
    # How often a durable execution step is retried, the first pause doubling
    # each time. Used for command delivery and uncertain venue responses.
    execution_attempts: int
    execution_retry_backoff_sec: float
    # Automatic lookup ends this long after the durable dispatch was created.
    # UNKNOWN stays quarantined; an explicit owner check gets a fresh budget.
    execution_recovery_sec: float
    start_grant_ttl_sec: float
    reverify_cache_sec: float
    adapter_idle_sec: float
    position_zero_confirm_reads: int
    position_zero_confirm_sec: float
    # A known bot fill the venue position has not shown for this long makes
    # the position unconfirmed: never an outside change, never adopted.
    position_publication_deadline_sec: float
    liquidation_poll_sec: float = 5.0
    # Maximum age of a successful key check when a venue read is temporarily unavailable.
    reverify_max_age_sec: float = 300.0
    open_spread_tolerance_pct: float = 20.0
    open_price_tolerance_pct: float = 0.5


def load_guard_settings() -> GuardSettings:
    zero = zero_confirmation()
    settings = GuardSettings(
        control_socket=_path(
            "EXECUTION_GUARD_CONTROL_SOCKET",
            "/run/nda/guard-control/guard.sock",
        ),
        key_directory=_path(
            "EXECUTION_GUARD_KEY_DIR",
            "/var/lib/nda-runtime/identity",
        ),
        active_key_id=str(os.environ.get("EXECUTION_GUARD_ACTIVE_KEY_ID") or "").strip(),
        request_timeout_sec=_positive_float("EXECUTION_GUARD_REQUEST_TIMEOUT_SEC", GUARD_REQUEST_TIMEOUT_SEC),
        execution_attempts=_positive_int(
            "EXECUTION_GUARD_EXECUTION_ATTEMPTS",
            3,
        ),
        execution_retry_backoff_sec=_positive_float(
            "EXECUTION_GUARD_EXECUTION_RETRY_BACKOFF_SEC",
            0.25,
        ),
        execution_recovery_sec=_positive_float("EXECUTION_GUARD_RECOVERY_SEC", 60.0),
        start_grant_ttl_sec=_positive_float("EXECUTION_GUARD_GRANT_TTL_SEC", 300.0),
        reverify_cache_sec=_non_negative_float(
            "EXECUTION_GUARD_REVERIFY_CACHE_SEC",
            60.0,
        ),
        adapter_idle_sec=_positive_float(
            "EXECUTION_GUARD_ADAPTER_IDLE_SEC",
            1800.0,
        ),
        position_zero_confirm_reads=zero.reads,
        position_zero_confirm_sec=zero.sec,
        position_publication_deadline_sec=_positive_float("EXECUTION_GUARD_PUBLICATION_DEADLINE_SEC", 30.0),
        liquidation_poll_sec=_positive_float("EXECUTION_GUARD_LIQUIDATION_POLL_SEC", GuardSettings.liquidation_poll_sec),
        reverify_max_age_sec=_non_negative_float(
            "EXECUTION_GUARD_REVERIFY_MAX_AGE_SEC", GuardSettings.reverify_max_age_sec,
        ),
        open_spread_tolerance_pct=_non_negative_float(
            "EXECUTOR_OPEN_SPREAD_TOLERANCE_PCT", GuardSettings.open_spread_tolerance_pct,
        ),
        open_price_tolerance_pct=_non_negative_float(
            "EXECUTOR_OPEN_PRICE_TOLERANCE_PCT", GuardSettings.open_price_tolerance_pct,
        ),
    )
    if settings.request_timeout_sec <= settings.position_zero_confirm_sec:
        raise RuntimeError("EXECUTION_GUARD_REQUEST_TIMEOUT_SEC must exceed POSITION_ZERO_CONFIRM_SEC")
    if settings.position_publication_deadline_sec <= settings.position_zero_confirm_sec:
        raise RuntimeError("EXECUTION_GUARD_PUBLICATION_DEADLINE_SEC must exceed POSITION_ZERO_CONFIRM_SEC")
    if settings.open_spread_tolerance_pct >= 100:
        raise RuntimeError("EXECUTOR_OPEN_SPREAD_TOLERANCE_PCT must be less than 100")
    if settings.open_price_tolerance_pct > SLIPPAGE_MAX_PCT:
        raise RuntimeError(f"EXECUTOR_OPEN_PRICE_TOLERANCE_PCT must be at most {SLIPPAGE_MAX_PCT}")
    return settings
