"""Execution Guard boundary for adapter-owned credential verification."""

from __future__ import annotations

import asyncio

from executor.adapters.credentials import credential_spec
from executor.adapters.verification import (
    BINANCE_ALPHA_SESSION_EXPIRED,
    CredentialPolicyViolation,
    CredentialVerificationError,
    CredentialVerificationUnavailable,
    market_refusal,
)
from executor.budget import VenueBudget
from executor.execution import (
    TradeAdapter,
)

__all__ = ["BINANCE_ALPHA_SESSION_EXPIRED", "CredentialPolicyViolation", "CredentialVerificationError",
           "CredentialVerificationUnavailable", "market_refusal", "verify_adapter"]

_VERIFY_TIMEOUT_SEC = 15.0


async def verify_adapter(adapter: TradeAdapter) -> dict:
    """Fail-closed gate over an adapter's own read-only credential check.

    Venues whose credential spec promises withdrawal proof must return
    `withdrawalDisabled=True`. For other venues, callers apply the placement's
    policy to the facts the adapter returned.

    Each actual REST request is admitted by its client before signing, in the
    work class of whoever asked: a check before a close is part of that close.
    """
    spec = getattr(adapter, "credential_spec", None) or credential_spec(adapter.exchange)
    # Only credential verification may wait for an unspent request budget.
    # Waiting at admission preserves earlier steps and signs after the wait;
    # retrying the whole verifier could repeatedly spend its first endpoint.
    try:
        async with asyncio.timeout(_VERIFY_TIMEOUT_SEC) as deadline:
            with VenueBudget.wait_for_capacity(deadline.when()):
                result = await adapter.verify_credentials()
    except TimeoutError as exc:
        raise CredentialVerificationUnavailable("credential verification timed out") from exc
    if not isinstance(result, dict):
        raise CredentialVerificationError("credential_check_failed")
    if (
        spec.proves_withdrawal_isolation
        and result.get("withdrawalDisabled") is not True
    ):
        raise CredentialVerificationError("withdrawal_permission_unverified")
    return result
