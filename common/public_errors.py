"""Allowlisted error codes for the execution protocol."""

import re

MARKET_API_UNSUPPORTED = "market_api_unsupported"
ACCOUNT_MARGIN_UNSUPPORTED = "account_margin_unsupported"
ORDER_LEVERAGE_REQUIRED = "order_leverage_required"
RATE_LIMITED = "rate_limited"

CREDENTIAL_PERMISSION_ERRORS = (
    "account_read_permission_missing",
    "futures_not_activated",
    "trading_permission_missing",
    "withdrawal_permission_enabled",
    "withdrawal_permission_unverified",
)

EXECUTOR_ERROR_CODES = frozenset({
    *CREDENTIAL_PERMISSION_ERRORS,
    "access_denied",
    "account_already_connected",
    "account_check_required",
    "account_connect_unavailable",
    "account_has_open_positions",
    "account_label_taken",
    ACCOUNT_MARGIN_UNSUPPORTED,
    "adl_account_missing",
    "api_wallet_unrecognized",
    "binance_alpha_session_expired",
    "capacity_exhausted",
    "conflict",
    "continuous_limit_below_position",
    "credential_check_failed",
    "executor_accounts_unready",
    "executor_already_active",
    "executor_busy",
    "executor_candidate_changed",
    "executor_confirmation_invalid",
    "executor_confirmation_unavailable",
    "executor_not_connected",
    "executor_previous_unavailable",
    "executor_remove_hosted_accounts",
    "grant_expired",
    "input_invalid",
    "instrument_unverified",
    "insufficient_funds",
    "internal_error",
    "kucoin_signature_rejected",
    "management_stopped",
    "margin_mode_unavailable",
    MARKET_API_UNSUPPORTED,
    ORDER_LEVERAGE_REQUIRED,
    "market_not_ready",
    "not_found",
    "open_in_progress",
    "order_outcome_unknown",
    "owner_confirmation_required",
    "position_check_required",
    "position_direction_mismatch",
    "position_in_use",
    "position_mode_mismatch",
    "position_refresh_busy",
    "position_refresh_unsupported",
    RATE_LIMITED,
    "remote_account_changed",
    "service_unavailable",
    "symbol_not_whitelisted",
    "symbol_reduce_only",
    "trading_halted",
    "unsupported_exchange",
    "venue_setup_failed",
})


def public_market_symbol(value: object) -> str | None:
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_./:-]{1,80}", value) else None


def normalize_execution_error_code(code: object, *, fallback_code: str) -> str:
    """Keep venue and internal error text out of the execution protocol."""
    normalized_code = str(code or "").strip()
    if normalized_code in EXECUTOR_ERROR_CODES:
        return normalized_code
    return fallback_code if fallback_code in EXECUTOR_ERROR_CODES else "internal_error"
