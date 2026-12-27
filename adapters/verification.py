"""Read-only credential checks owned by the private trading adapters."""

from __future__ import annotations

from collections.abc import Awaitable, Mapping
from typing import Any
from uuid import UUID

from executor.adapters.credentials import API_KEY, SPECS, WEB_SESSION
from executor.adapters.rest import BinanceAlphaRest, KrakenRest, TransportError
from executor.budget import VenueBudget
from executor.execution import RejectClass
from executor.observability import timed


class CredentialVerificationError(ValueError):
    pass


class CredentialPolicyViolation(CredentialVerificationError):
    """The venue proved that a required key-safety invariant is violated."""

    def __init__(self, reason: str, *, close_markets: tuple[str, ...] = ()) -> None:
        super().__init__(reason)
        self.close_markets = close_markets


class CredentialVerificationUnavailable(RuntimeError):
    """The venue did not provide a usable answer to a read-only key check."""

    def __init__(self, message: str, *, status_code: int | None = None, reuse_recent: bool = False) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.reuse_recent = reuse_recent


BINANCE_ALPHA_SESSION_EXPIRED = "binance_alpha_session_expired"
BINANCE_ALPHA_SESSION_ERROR_CODES = frozenset(
    {"100001005", "100001006", "100002001"}
)
BINANCE_ALPHA_LISTEN_KEY_PATH = BinanceAlphaRest.LISTEN_KEY_PATH


def _raise_if_unavailable(status: int, *, reuse_recent: bool = False) -> None:
    if status in {418, 429} or status >= 500:
        raise CredentialVerificationUnavailable(
            f"credential verification endpoint returned HTTP {status}",
            status_code=status,
            reuse_recent=reuse_recent,
        )


async def _first_key_read(request: Awaitable[tuple[int, Any]]) -> tuple[int, Any]:
    """Only an outage before any new credential evidence may reuse old proof."""
    try:
        status, body = await request
    except TransportError as exc:
        if exc.reject_class is RejectClass.RATE_LIMIT:
            raise CredentialVerificationUnavailable("key check rate limited", status_code=429, reuse_recent=True) from exc
        if exc.reject_class in (None, RejectClass.ROUTE_UNAVAILABLE, RejectClass.VENUE_UNAVAILABLE):
            raise CredentialVerificationUnavailable("key check unavailable", reuse_recent=True) from exc
        raise
    _raise_if_unavailable(status, reuse_recent=True)
    return status, body


def _success(status: int, body: Any, *, code_field: str | None = None) -> bool:
    _raise_if_unavailable(status)
    if status != 200:
        return False
    if code_field is None:
        return True
    if not isinstance(body, dict):
        return False
    return str(body.get(code_field)) in {"0", "00000", "200000"}


def _market_issue(granted: bool, readable: bool) -> str | None:
    """Why this key cannot trade a market: its rights, or a refused account read."""
    if not granted:
        return "trading_permission_missing"
    return None if readable else "credential_check_failed"


def _market_access(issues: Mapping[str, str | None]) -> dict:
    """The markets a key opened and the reason for each one it did not."""
    return {
        "markets": [market for market, issue in issues.items() if issue is None],
        "marketIssues": {market: issue for market, issue in issues.items() if issue is not None},
    }


def balance_read_error(operation: str, status: int, *, denied: bool) -> TransportError:
    """Shared endpoints also serve live positions. Only the panel should forget its balance."""
    refusal = RejectClass.PERMISSION if denied and VenueBudget.current_work() == "view" else None
    return TransportError(f"{operation} failed: HTTP {status}", reject_class=refusal)


def market_refusal(verification: Mapping[str, Any], market: str) -> str | None:
    """Why the last check did not prove trading on this market; None when it did."""
    if market in verification.get("markets", ()):
        return None
    return verification.get("marketIssues", {}).get(market, "trading_permission_missing")


def check_binance_alpha_session(status: int, body: Any) -> None:
    """Share session-expiry and transient HTTP checks across Alpha reads."""
    _raise_if_unavailable(status)
    code = str(body.get("code") or "") if isinstance(body, dict) else ""
    message = (
        str(body.get("message") or body.get("msg") or "").lower()
        if isinstance(body, dict)
        else ""
    )
    if (
        status in {401, 403}
        or code in BINANCE_ALPHA_SESSION_ERROR_CODES
        or any(
            marker in message
            for marker in (
                "please login",
                "login first",
                "not logged",
                "session expired",
            )
        )
    ):
        raise CredentialVerificationError(BINANCE_ALPHA_SESSION_EXPIRED)


async def read_binance_alpha_wallet(rest) -> list:
    """The same authenticated wallet read proves access and supplies positions."""
    status, body = await rest.request(
        "GET", "/bapi/defi/v1/private/wallet-direct/cloud-wallet/alpha",
    )
    check_binance_alpha_session(status, body)
    data = body.get("data") if isinstance(body, dict) else None
    rows = data.get("list") if isinstance(data, dict) else None
    if (status != 200 or not isinstance(body, dict)
            or body.get("success") is not True or not isinstance(rows, list)):
        raise CredentialVerificationUnavailable(
            f"Alpha wallet balance failed: HTTP {status}", status_code=status,
        )
    return rows


async def read_binance_alpha_listen_key(rest) -> str:
    """The session's private-stream key. Asking again while it is live renews it;
    a different answer means the key a subscription was made with has lapsed."""
    status, body = await rest.request("POST", BINANCE_ALPHA_LISTEN_KEY_PATH, body={})
    check_binance_alpha_session(status, body)
    data = body.get("data") if isinstance(body, dict) else None
    key = data.get("listenKey") or data.get("key") if isinstance(data, dict) else data
    if (status != 200 or not isinstance(body, dict) or body.get("success") is not True
            or not isinstance(key, str) or not key):
        raise CredentialVerificationUnavailable(
            f"Alpha listen key failed: HTTP {status}", status_code=status,
        )
    return key


async def verify_binance_alpha(rest) -> dict:
    """Verify an Alpha browser session without pretending it is a restricted key."""

    status, account = await rest.request(
        "GET",
        "/bapi/accounts/v1/private/account/get-user-base-info",
    )
    check_binance_alpha_session(status, account)
    if (
        status != 200
        or not isinstance(account, dict)
        or account.get("success") is not True
        or not isinstance(account.get("data"), dict)
    ):
        raise CredentialVerificationError("credential_check_failed")
    user_id = account["data"].get("userId")
    if user_id is None:
        raise CredentialVerificationError("credential_check_failed")

    await read_binance_alpha_wallet(rest)

    for side in ("BUY", "SELL"):
        order_status, orders = await rest.request(
            "GET",
            "/bapi/defi/v1/private/alpha-trade/order/get-open-order",
            {"side": side},
        )
        check_binance_alpha_session(order_status, orders)
        if (
            order_status != 200
            or not isinstance(orders, dict)
            or orders.get("success") is not True
        ):
            raise CredentialVerificationError("credential_check_failed")

    await read_binance_alpha_listen_key(rest)
    return {
        "remoteAccountId": str(user_id),
        "markets": ["dex"],
        "credentialType": WEB_SESSION,
        # A browser session is deliberately reported honestly: unlike a
        # trade-only API key, it cannot prove withdrawal isolation.
        "withdrawalDisabled": False,
    }


async def verify_binance(spot_rest, futures_rest) -> dict:
    status, permissions = await _first_key_read(spot_rest.signed(
        "GET", "/sapi/v1/account/apiRestrictions"
    ))
    if status != 200 or not isinstance(permissions, dict):
        raise CredentialVerificationError("credential_check_failed")
    if permissions.get("enableWithdrawals") is True:
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    if permissions.get("enableWithdrawals") is not False:
        incomplete = ("enableSpotAndMarginTrading", "enableFutures")
        raise CredentialVerificationUnavailable("Binance permissions response lacks a withdrawal verdict",
            reuse_recent=all(permissions.get(flag) is not False for flag in incomplete))
    can_spot = permissions.get("enableSpotAndMarginTrading") is True
    can_perp = permissions.get("enableFutures") is True
    if not (can_spot or can_perp):
        raise CredentialPolicyViolation("trading_permission_missing")
    status, spot = await spot_rest.signed("GET", "/api/v3/account")
    spot_readable = _success(status, spot) and isinstance(spot, dict)
    # Prove futures access without depending on the wallet-balance service.
    # Account trading status and the key's own permissions are separate proofs.
    perp_readable = False
    if can_perp:
        status, fut = await futures_rest.signed("GET", "/fapi/v1/accountConfig")
        perp_readable = _success(status, fut) and isinstance(fut, dict) and fut.get("canTrade") is True
    access = _market_access({
        "spot": _market_issue(can_spot, spot_readable), "perp": _market_issue(can_perp, perp_readable),
    })
    if not access["markets"]:
        raise CredentialPolicyViolation("trading_permission_missing")
    remote = spot.get("uid") if isinstance(spot, dict) else None
    return {
        "remoteAccountId": str(remote) if remote is not None else None,
        **access,
        "withdrawalDisabled": True,
    }


async def verify_aster(spot_rest, futures_rest, user_address: str, signer_address: str) -> dict:
    # The agents list reports each API wallet's grants. The spot account's
    # canWithdraw reports the owner account's permission.
    status, agents = await _first_key_read(futures_rest.signed("GET", "/fapi/v3/agent", {"user": user_address}))
    if not _success(status, agents) or not isinstance(agents, list):
        raise CredentialVerificationError("withdrawal_permission_unverified")
    signer = signer_address.lower()
    matches = [
        agent for agent in agents
        if isinstance(agent, dict)
        and isinstance(agent.get("agentAddress"), str)
        and agent["agentAddress"].lower() == signer
    ]
    if len(matches) != 1:
        raise CredentialVerificationError("withdrawal_permission_unverified")
    agent = matches[0]
    can_withdraw = agent.get("canWithdraw")
    if can_withdraw is True:
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    if can_withdraw is not False:
        raise CredentialVerificationError("withdrawal_permission_unverified")

    can_spot = agent.get("canSpotTrade") is True
    can_perp = agent.get("canPerpTrade") is True
    if not (can_spot or can_perp):
        raise CredentialPolicyViolation("trading_permission_missing")
    spot_readable = perp_readable = False
    if can_spot:
        status, spot = await spot_rest.signed("GET", "/api/v3/account")
        spot_readable = _success(status, spot) and isinstance(spot, dict) and spot.get("canTrade") is True
    if can_perp:
        status, fut = await futures_rest.signed("GET", "/fapi/v3/positionRisk")
        perp_readable = _success(status, fut) and isinstance(fut, list)
    access = _market_access({
        "spot": _market_issue(can_spot, spot_readable), "perp": _market_issue(can_perp, perp_readable),
    })
    if not access["markets"]:
        raise CredentialVerificationError("credential_check_failed")
    return {
        "remoteAccountId": user_address.lower(),
        **access,
        "withdrawalDisabled": True,
    }


def require_bitget_unified_permissions(info: Any) -> set[str]:
    """Read the key's trading, account read and withdrawal grants from V3 account info."""
    granted = info.get("permissions") if isinstance(info, dict) else None
    if not isinstance(granted, list) or not granted:
        raise CredentialVerificationError("credential_check_failed")
    permissions = {str(value).lower() for value in granted}
    access = str(info.get("permType") or "").strip().lower().replace("-", "_")
    if "uta_trade" not in permissions or access in ("read_only", "readonly"):
        raise CredentialPolicyViolation("trading_permission_missing")
    if "uta_mgt" not in permissions:
        raise CredentialPolicyViolation("account_read_permission_missing")
    # Matched as a SUBSTRING: the exact spelling of the withdrawal grant has not
    # been observed on a live key that has it, and this proof works by absence —
    # an unrecognised spelling would silently pass a withdrawing key. Any token
    # that mentions withdrawal is a refusal until one is measured.
    if any("withdraw" in token for token in permissions):
        close_markets = ("spot", "perp") if access == "read_and_write" else ()
        raise CredentialPolicyViolation("withdrawal_permission_enabled", close_markets=close_markets)
    return permissions


async def verify_bitget_unified(rest, info: Any) -> dict:
    permissions = require_bitget_unified_permissions(info)
    status, settings = await rest.signed("GET", "/api/v3/account/settings")
    if not _success(status, settings, code_field="code"):
        raise CredentialVerificationError("credential_check_failed")
    account = settings.get("data") or {}
    return {
        "remoteAccountId": str(info.get("userId")) if info.get("userId") else None,
        # A unified account trades every category off one balance under the
        # single `uta_trade` grant read above — there is no per-market grant to
        # probe, unlike the classic account's stow/coow pair.
        "markets": ["spot", "perp"],
        "permissions": sorted(permissions),
        "accountMode": str(account.get("accountMode") or "") or None,
        # basic/isolated cannot borrow; advanced can, which is why the UI warns
        # on it.
        "accountLevel": str(account.get("accountLevel") or "") or None,
        "withdrawalDisabled": True,
    }


async def verify_bitget_classic(rest) -> dict:
    status, body = await rest.signed("GET", "/api/v2/spot/account/info")
    if not _success(status, body, code_field="code"):
        raise CredentialVerificationError("credential_check_failed")
    data = body.get("data")
    authorities = data.get("authorities") if isinstance(data, dict) else None
    if not isinstance(authorities, list) or any(not isinstance(value, str) for value in authorities):
        raise CredentialVerificationError("credential_check_failed")
    permissions = {authority.strip().lower() for authority in authorities}
    # Live Classic keys may return an empty authority list. In that case check
    # both market read paths. A populated list also has to grant trade access.
    if permissions and permissions.isdisjoint({"stow", "coow"}):
        raise CredentialPolicyViolation("trading_permission_missing")
    can_spot, can_perp = (not permissions or right in permissions for right in ("stow", "coow"))
    spot_readable = perp_readable = False
    if can_spot:
        status, spot = await rest.signed("GET", "/api/v2/spot/account/assets")
        spot_readable = _success(status, spot, code_field="code")

    # Futures account access is needed by prepare_leg. Reading it alone is
    # insufficient: execution must also snapshot the position before opening
    # and after a market order. Prove that exact scope without inventing a
    # symbol just for credential verification.
    if can_perp:
        status, fut = await rest.signed(
            "GET",
            "/api/v2/mix/account/accounts",
            {"productType": "USDT-FUTURES"},
        )
        if _success(status, fut, code_field="code"):
            status, positions = await rest.signed(
                "GET",
                "/api/v2/mix/position/all-position",
                {"productType": "USDT-FUTURES"},
            )
            perp_readable = _success(status, positions, code_field="code")
    access = _market_access({
        "spot": _market_issue(can_spot, spot_readable), "perp": _market_issue(can_perp, perp_readable),
    })
    if not access["markets"]:
        raise CredentialPolicyViolation("account_read_permission_missing")
    if "wwow" in permissions:
        raise CredentialPolicyViolation("withdrawal_permission_enabled", close_markets=tuple(access["markets"]))
    return {
        "remoteAccountId": str(data.get("userId")) if data.get("userId") else None,
        **access,
        "credentialType": API_KEY,
        "withdrawalDisabled": None,
    }


async def verify_bybit(rest) -> dict:
    status, body = await _first_key_read(rest.signed("GET", "/v5/user/query-api"))
    if not _success(status, body, code_field="retCode"):
        raise CredentialVerificationError("credential_check_failed")
    data = body.get("result") or {}
    permissions = data.get("permissions") or {}
    wallet_permissions = {
        str(value).lower()
        for value in permissions.get("Wallet", ())
    }
    if "withdraw" in wallet_permissions:
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    spot_permissions = {
        str(value).lower()
        for value in permissions.get("Spot", ())
    }
    contract_permissions = {
        str(value).lower()
        for key in ("ContractTrade", "Derivatives")
        for value in permissions.get(key, ())
    }
    access = _market_access({
        "spot": _market_issue("spottrade" in spot_permissions, True),
        "perp": _market_issue(not contract_permissions.isdisjoint({"order", "derivativestrade"}), True),
    })
    if not access["markets"] or bool(data.get("readOnly")):
        raise CredentialPolicyViolation("trading_permission_missing")
    return {
        "remoteAccountId": str(data.get("userID")) if data.get("userID") else None,
        **access,
        "withdrawalDisabled": True,
    }


def _gate_scope_forbidden(body: Any, scope: str) -> bool:
    """Gate names the permission group it refused, which is what separates a
    scope denial from an IP denial (`IP_FORBIDDEN`) or a rejected signature."""
    if not isinstance(body, dict) or str(body.get("label") or "") != "FORBIDDEN":
        return False
    return scope in str(body.get("message") or "").lower()


async def verify_gate(rest) -> dict:
    # Gate scopes a key by permission group and withdrawals live in `wallet`.
    # The key's own permission list sits behind the `account` group, which a
    # trade-only key must not carry: reading it would force the user to WIDEN
    # the key in order to pass a safety check. So the grant is proven the other
    # way round — a wallet endpoint that refuses this key cannot move its funds.
    # A key that can merely READ the wallet group is refused as well: Gate's
    # only write that would separate the two is the withdrawal itself.
    wallet_status, wallet = await _first_key_read(rest.signed("GET", "/api/v4/wallet/withdraw_status"))
    if wallet_status == 200:
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    if not _gate_scope_forbidden(wallet, "wallet"):
        raise CredentialVerificationError("withdrawal_permission_unverified")
    # Reachability of each trading group, not its read/write split: that split
    # was only visible through the same unreachable `account` group. A key that
    # can read a market but not trade it is rejected by the venue at order time
    # and classified like any other permission reject.
    issues: dict[str, str | None] = {"spot": None, "perp": None}
    user_id: Any = None
    status, fee = await rest.signed("GET", "/api/v4/spot/fee")
    if _success(status, fee) and isinstance(fee, dict):
        user_id = fee.get("user_id")
    else:
        issues["spot"] = _market_issue(not _gate_scope_forbidden(fee, "spot"), False)
    status, futures = await rest.signed("GET", "/api/v4/futures/usdt/accounts")
    if _success(status, futures) and isinstance(futures, dict):
        if user_id is None:
            user_id = futures.get("user")
    elif isinstance(futures, dict) and futures.get("label") == "USER_NOT_FOUND":
        # Gate creates the futures account on its first funding. Until then a
        # key with the futures right has nothing to trade from.
        issues["perp"] = "futures_not_activated"
    else:
        issues["perp"] = _market_issue(not _gate_scope_forbidden(futures, "futures"), False)
    access = _market_access(issues)
    if not access["markets"]:
        raise CredentialPolicyViolation(issues["perp"])
    return {
        "remoteAccountId": str(user_id) if user_id is not None else None,
        **access,
        "withdrawalDisabled": True,
    }


async def verify_kucoin(spot_rest, futures_rest) -> dict:
    status, body = await _first_key_read(spot_rest.signed("GET", "/api/v1/user/api-key"))
    if not _success(status, body, code_field="code"):
        # 400004/400005: KuCoin refused the encrypted passphrase or the
        # signature — a wrong secret/passphrase, or a legacy non-v3 key
        # (we sign v3 only; KuCoin issues nothing else nowadays).
        code = str(body.get("code")) if isinstance(body, dict) else ""
        if code in {"400004", "400005"}:
            raise CredentialVerificationError("kucoin_signature_rejected")
        raise CredentialVerificationError("credential_check_failed")
    data = body.get("data") or {}
    permissions = {
        value.strip().lower()
        for value in str(data.get("permission") or "").split(",")
        if value.strip()
    }
    if permissions.intersection({"withdrawal", "withdraw"}):
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    can_spot, can_perp = "spot" in permissions, "futures" in permissions
    spot_readable = perp_readable = False
    if can_spot:
        status, spot = await spot_rest.signed("GET", "/api/v1/accounts")
        spot_readable = _success(status, spot, code_field="code")
    if can_perp:
        status, fut = await futures_rest.signed(
            "GET", "/api/v1/account-overview", {"currency": "USDT"}
        )
        perp_readable = _success(status, fut, code_field="code")
    access = _market_access({
        "spot": _market_issue(can_spot, spot_readable), "perp": _market_issue(can_perp, perp_readable),
    })
    if not access["markets"]:
        raise CredentialPolicyViolation("trading_permission_missing")
    remote = data.get("uid") or data.get("userId")
    return {
        "remoteAccountId": str(remote) if remote else None,
        **access,
        "permissions": sorted(permissions),
        "withdrawalDisabled": True,
    }


async def verify_mexc(rest, fut) -> dict:
    """Spot proves trading and withdrawal scope; futures is a separate host
    with its own envelope, so it is proven separately and only added to
    `markets` when its private account actually answers."""
    status, account = await _first_key_read(rest.signed("GET", "/api/v3/account"))
    if status != 200 or not isinstance(account, dict):
        raise CredentialVerificationError("credential_check_failed")
    if account.get("canTrade") is not True:
        raise CredentialPolicyViolation("trading_permission_missing")
    # account.canWithdraw reflects the ACCOUNT wallet state, not the key grant
    # (live-proven true on a spot-trade-only key). The key-level withdrawal
    # group is only visible through MEXC's endpoint gate: wallet endpoints
    # answer 700007 for keys created without that group.
    wallet_status, wallet = await rest.signed(
        "GET", "/api/v3/capital/withdraw/history"
    )
    if wallet_status == 200:
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    _raise_if_unavailable(wallet_status)
    if not isinstance(wallet, dict) or str(wallet.get("code")) != "700007":
        raise CredentialVerificationError("withdrawal_permission_unverified")
    status, ident = await rest.signed("GET", "/api/v3/uid")
    uid = ident.get("uid") if status == 200 and isinstance(ident, dict) else None
    fut_status, fut_body = await fut.signed("GET", "/api/v1/private/account/assets")
    _raise_if_unavailable(fut_status)
    perp_readable = fut_status == 200 and isinstance(fut_body, dict) and fut_body.get("code") == 0
    return {
        "remoteAccountId": str(uid) if uid is not None else None,
        **_market_access({"spot": None, "perp": _market_issue(True, perp_readable)}),
        "withdrawalDisabled": True,
    }


async def verify_okx(rest) -> dict:
    status, body = await _first_key_read(rest.signed("GET", "/api/v5/account/config"))
    if not _success(status, body, code_field="code"):
        raise CredentialVerificationError("credential_check_failed")
    rows = body.get("data") or []
    if not rows:
        raise CredentialVerificationError("credential_check_failed")
    data = rows[0]
    permissions = {
        part.strip().lower()
        for part in str(data.get("perm") or "").split(",")
        if part.strip()
    }
    if "withdraw" in permissions:
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    if "trade" not in permissions:
        raise CredentialPolicyViolation("trading_permission_missing")
    # The account mode, not the key, decides whether derivatives can be traded.
    derivatives = str(data.get("acctLv") or "") in {"2", "3", "4"}
    return {
        "remoteAccountId": (
            str(data.get("uid") or data.get("mainUid"))
            if data.get("uid") or data.get("mainUid") else None
        ),
        **_market_access({"spot": None, "perp": None if derivatives else "futures_not_activated"}),
        "withdrawalDisabled": True,
    }


async def verify_phemex(rest) -> dict:
    # No `withdrawalDisabled`: Phemex key rights gate writes, not reads. A key
    # without the withdrawal right still answers 200 on withdraw asset info and
    # on the withdrawal history (probed 2026-07-27), so no read separates the
    # two and the only write that would is the withdrawal itself. The spec
    # carries that exception; see credentials.py.
    status, spot = await rest.signed("GET", "/spot/wallets")
    spot_readable = _success(status, spot, code_field="code") and isinstance(spot.get("data"), list)
    status, fut = await rest.signed(
        "GET", "/g-accounts/accountPositions", {"currency": "USDT"}
    )
    fut_data = fut.get("data") if _success(status, fut, code_field="code") else None
    perp_readable = isinstance(fut_data, dict) and isinstance(fut_data.get("positions"), list)
    access = _market_access({
        "spot": _market_issue(True, spot_readable), "perp": _market_issue(True, perp_readable),
    })
    if not access["markets"]:
        raise CredentialVerificationError("credential_check_failed")
    account = fut_data.get("account") if isinstance(fut_data, dict) else None
    remote = None
    for source in (account, fut_data):
        if isinstance(source, dict):
            remote = source.get("userID") or source.get("userId") or source.get("accountId")
            if remote is not None:
                break
    return {
        "remoteAccountId": str(remote) if remote is not None else None,
        **access,
        "credentialType": API_KEY,
    }


async def verify_kraken(rest: KrakenRest) -> dict:
    try:
        status, body = await _first_key_read(rest.signed("GET", "/api/auth/v1/api-keys/v3/check"))
    except TransportError as exc:
        if exc.reject_class is RejectClass.PERMISSION:
            raise CredentialVerificationError("credential_check_failed") from exc
        raise
    if KrakenRest.refusal(status, body) is RejectClass.RATE_LIMIT:
        raise CredentialVerificationUnavailable("key check rate limited", status_code=429, reuse_recent=True)
    if status != 200 or not isinstance(body, dict) or body.get("error") or body.get("result") == "error":
        raise CredentialVerificationError("credential_check_failed")
    uid, rights = body.get("accountUid"), body.get("permissions")
    if body.get("apiKey") != rest.api_key or not isinstance(uid, str) or not isinstance(rights, dict):
        raise CredentialVerificationError("credential_check_failed")
    try:
        uid = str(UUID(uid))
    except ValueError as exc:
        raise CredentialVerificationError("credential_check_failed") from exc
    if rights.get("transfer") == "FULL_ACCESS":
        raise CredentialPolicyViolation("withdrawal_permission_enabled")
    if rights.get("transfer") != "NO_ACCESS":
        raise CredentialVerificationError("withdrawal_permission_unverified")
    if rights.get("general") != "FULL_ACCESS":
        raise CredentialPolicyViolation("trading_permission_missing")
    return {"remoteAccountId": uid, "markets": ["perp"], "withdrawalDisabled": True}


def approving_account(role: Any) -> str | None:
    """Hyperliquid account that approved an agent, or None if unproven.

    Every field is type-checked because this single answer decides whether a key
    may trade: a malformed response must fail closed, not raise past the caller."""
    if not isinstance(role, dict) or role.get("role") != "agent":
        return None
    data = role.get("data")
    master = data.get("user") if isinstance(data, dict) else None
    if not isinstance(master, str) or not master.startswith("0x") or len(master) != 42:
        return None
    return master.lower()


async def verify_hyperliquid(rest, signer_address: str) -> dict:
    """Key safety is structural on this venue, so the proof is inverted.

    Withdrawals, transfers and agent approval are user-signed actions the L1
    only accepts from the account address itself, so an approved agent provably
    cannot move funds out — there is no permission flag to read. What has to be
    proven is that the supplied key IS an agent: a master key trades
    identically but can also withdraw, and nothing else would reveal it."""
    with timed("api_wallet_verification") as outcome:
        try:
            status, role = await _first_key_read(rest.info({"type": "userRole", "user": signer_address}))
            outcome["status"] = status
        except CredentialVerificationUnavailable as exc:
            if exc.status_code is not None:
                outcome["status"] = exc.status_code
            raise
        if status != 200:
            raise CredentialVerificationError("credential_check_failed")
        kind = role.get("role") if isinstance(role, dict) else None
        known_roles = ("agent", "user", "missing", "vault", "subAccount")
        outcome["wallet_role"] = kind if kind in known_roles else "unexpected"
        master = approving_account(role)
        outcome["owner_confirmed"] = master is not None
        if kind == "user":
            raise CredentialPolicyViolation("withdrawal_permission_enabled")
        if kind in ("missing", "vault", "subAccount"):
            raise CredentialPolicyViolation("api_wallet_unrecognized")
        if master is None:
            raise CredentialVerificationUnavailable("Hyperliquid role response lacks an agent identity", reuse_recent=True)
    # The agent signs, but every account query keys off the approving address.
    status, state = await rest.info(
        {"type": "clearinghouseState", "user": master}
    )
    _raise_if_unavailable(status)
    if status != 200 or not isinstance(state, dict) or "marginSummary" not in state:
        raise CredentialVerificationError("credential_check_failed")
    return {
        "remoteAccountId": master,
        "markets": list(SPECS["hyper"].markets),
        "withdrawalDisabled": True,
    }
