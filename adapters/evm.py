"""Native EVM clients, loaded on demand by user-owned executors."""
from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

# Keep the dynamically resolved keccak backend visible to standalone builders.
import eth_hash.backends.pycryptodome  # noqa: F401
import msgpack as _msgpack
from eth_account import Account as _EthAccount
from eth_account.messages import encode_typed_data as _encode_typed_data
from eth_keys.backends import CoinCurveECCBackend
from eth_keys.datatypes import PrivateKey as _EVMPrivateKey
from eth_utils import keccak as _keccak
from eth_utils import to_hex as _to_hex
from hexbytes import HexBytes as _HexBytes

from executor.adapters.dispatch import (
    checkpoint_dispatch,
    dispatch_details,
    execution_attempt_id,
    note_submission_error,
)
from executor.adapters.rest import (
    HttpResult,
    NotSentError,
    RestClient,
    SendFn,
    TransportError,
    _http_result,
    _query,
)
from executor.command import command_deadline

if TYPE_CHECKING:
    from executor.budget import Meter

# Selection happens once, before account verification or financial dispatch.
# A missing native backend fails account construction; there is no Python fallback.
_keccak(b"")
_EVM_BACKEND = CoinCurveECCBackend()


class AsterRest(RestClient):
    """Aster V3: EIP-712 signature by the API wallet over the urlencoded params
    (probe-verified 2026-07-20). All params travel in the query string, the
    signature is appended last; nonce is microseconds, kept strictly increasing
    (the venue rejects duplicates per signer). No clock sync endpoint needed —
    the nonce window is ±60s of server time, local clock is trusted (Bitget-style).
    """

    _DOMAIN = {
        "name": "AsterSignTransaction",
        "version": "1",
        "chainId": 1666,
        "verifyingContract": "0x0000000000000000000000000000000000000000",
    }
    _TYPES = {
        "EIP712Domain": [
            {"name": "name", "type": "string"},
            {"name": "version", "type": "string"},
            {"name": "chainId", "type": "uint256"},
            {"name": "verifyingContract", "type": "address"},
        ],
        "Message": [{"name": "msg", "type": "string"}],
    }

    def __init__(self, base: str, signer_address: str, signer_private_key: str,
                 send: SendFn | None = None, *, meter: Meter) -> None:
        if _EVM_BACKEND is None:
            raise RuntimeError("native secp256k1 signing is required for aster live trading")
        self.base = base.rstrip("/")
        self._signer = signer_address
        # Parse once per adapter, not once per request. Binding the backend to
        # the key avoids global eth-account configuration and environment fallback.
        self._private_key = _EVMPrivateKey(_HexBytes(signer_private_key), backend=_EVM_BACKEND)
        super().__init__(send, meter, ping=self.base + ("/fapi/v3/ping" if "fapi" in self.base else "/api/v3/ping"))
        self._last_nonce = 0

    async def public(self, path: str, params: dict | None = None) -> HttpResult:
        await self._admit("GET", f"{self.base}{path}", params)
        query = _query(params)
        url = f"{self.base}{path}" + (f"?{query}" if query else "")
        return _http_result(await self._request("GET", url, {}, None))

    def _nonce(self) -> int:
        now = int(time.time() * 1_000_000)
        if now <= self._last_nonce:
            now = self._last_nonce + 1
        self._last_nonce = now
        return now

    def _sign(self, query: str) -> str:
        typed = {"types": self._TYPES, "primaryType": "Message",
                 "domain": self._DOMAIN, "message": {"msg": query}}
        signed = _EthAccount.sign_message(
            _encode_typed_data(full_message=typed), private_key=self._private_key)
        signature = signed.signature.hex()
        return signature if signature.startswith("0x") else f"0x{signature}"

    async def signed(self, method: str, path: str, params: dict | None = None) -> HttpResult:
        await self._admit(method, f"{self.base}{path}", params)
        method = method.upper()
        payload = dict(params or {})
        payload["nonce"] = str(self._nonce())
        payload["signer"] = self._signer
        query = _query(payload)
        url = f"{self.base}{path}?{query}&signature={self._sign(query)}"
        # Content-Type only on write verbs: the SPOT gateway 500s on a GET that
        # carries it with no body (probe 2026-07-20; futures tolerates it).
        headers = {} if method == "GET" else {"Content-Type": "application/x-www-form-urlencoded"}
        return _http_result(await self._request(method, url, headers, None))


class HyperliquidRest(RestClient):
    """Hyperliquid L1: EIP-712 over a msgpack action hash (probe-verified 2026-07-27).

    Unlike every other venue here there is no API key/secret — the caller holds
    the private key of an *API wallet* (agent) that the account owner approved.
    The agent may trade but cannot withdraw or transfer: those are user-signed
    actions the L1 only accepts from the account address itself.

    Both endpoints are POST with a JSON body; `/info` is public, `/exchange`
    carries the signature. The domain is a fixed phantom (`chainId` 1337 is not
    a real network) and mainnet/testnet differ only by the `source` letter.

    Two hazards handled here rather than in the adapter:
    - the wire hash is byte-exact, so numbers must already be normalized strings
      ("1.50" and "1.5" hash differently) and field order must not be disturbed;
    - the nonce is tracked per *signer*, so one client owns one monotonic
      sequence — sharing an agent key across processes desynchronizes it.
    """

    BASE = "https://api.hyperliquid.xyz"
    _ABSENT_VAULT = b"\x00"  # wire marker for "no vault/sub-account scope"
    _DOMAIN = {
        "name": "Exchange",
        "version": "1",
        "chainId": 1337,
        "verifyingContract": "0x" + "00" * 20,
    }
    _TYPES = {
        "EIP712Domain": [
            {"name": "name", "type": "string"},
            {"name": "version", "type": "string"},
            {"name": "chainId", "type": "uint256"},
            {"name": "verifyingContract", "type": "address"},
        ],
        "Agent": [
            {"name": "source", "type": "string"},
            {"name": "connectionId", "type": "bytes32"},
        ],
    }

    TESTNET_HOST = "api.hyperliquid-testnet.xyz"

    def __init__(self, private_key: str, send: SendFn | None = None,
                 base: str | None = None, *, meter: Meter) -> None:
        if _EthAccount is None or _msgpack is None:
            raise RuntimeError(
                "eth_account and msgpack are required for hyperliquid live trading"
            )
        self.base = (base or self.BASE).rstrip("/")
        try:
            self._account = _EthAccount.from_key(private_key)
        except (ValueError, TypeError):
            # `from None`: the cause is raised by the key parser and must not be
            # chained anywhere the credential could reach a log.
            raise ValueError(
                "apiWalletPrivateKey is not a valid 32-byte hex private key"
            ) from None
        self.signer_address = self._account.address.lower()
        # Mainnet and testnet share every byte of the signature except this
        # letter, so it must follow the endpoint rather than be configured
        # beside it: a mismatch produces a valid signature for a stranger.
        self._source = "b" if self.TESTNET_HOST in self.base else "a"
        super().__init__(send, meter, ping=f"{self.base}/info")
        self._last_nonce = 0

    def _nonce(self) -> int:
        now = int(time.time() * 1000)
        if now <= self._last_nonce:
            now = self._last_nonce + 1
        self._last_nonce = now
        return now

    def _sign(self, action: Any, nonce: int, expires_after: int | None = None) -> dict:
        payload = _msgpack.packb(action) + nonce.to_bytes(8, "big") + self._ABSENT_VAULT
        if expires_after is not None:
            payload += b"\x00" + expires_after.to_bytes(8, "big")
        typed = {
            "types": self._TYPES,
            "primaryType": "Agent",
            "domain": self._DOMAIN,
            "message": {"source": self._source, "connectionId": _keccak(payload)},
        }
        signed = self._account.sign_message(_encode_typed_data(full_message=typed))
        return {"r": _to_hex(signed.r), "s": _to_hex(signed.s), "v": signed.v}

    async def _post(self, path: str, payload: dict, *, read_only: bool = False) -> HttpResult:
        return _http_result(await self._request(
            "POST", f"{self.base}{path}",
            {"Content-Type": "application/json"}, json.dumps(payload),
            requires_authority=not read_only,
        ))

    async def info(self, payload: dict) -> HttpResult:
        """Public read. Every account query keys off the *master* address —
        querying the agent address instead returns an empty result, not an error."""
        await self._admit("POST", f"{self.base}/info", body=payload)
        return await self._post("/info", payload, read_only=True)

    async def ping(self) -> None:
        await self.info({"type": "exchangeStatus"})

    async def action(self, action: Any, *, ttl_sec: float | None = None,
                     reply_timeout_sec: float | None = None) -> HttpResult:
        await self._admit("POST", f"{self.base}/exchange", body=action)
        deadline, expires_after = None, None
        if ttl_sec is not None:
            now = time.time()
            deadline = command_deadline()
            if deadline is not None:
                ttl_sec = min(ttl_sec, deadline - time.monotonic())
                if ttl_sec <= 0:
                    raise NotSentError("execution command expired before dispatch")
            expires_after = int((now + ttl_sec) * 1000)
        nonce = self._nonce()
        if expires_after is not None and execution_attempt_id() is not None:
            await checkpoint_dispatch({"nonce": nonce, "signer": self.signer_address,
                                       "source": self._source, "expiresAfter": expires_after})
        if expires_after is not None and time.time() * 1000 >= expires_after:
            raise NotSentError("Hyperliquid order expired before dispatch")
        if reply_timeout_sec is not None:
            reply_deadline = time.monotonic() + reply_timeout_sec
            deadline = min(deadline, reply_deadline) if deadline is not None else reply_deadline
        try:
            async with asyncio.timeout_at(deadline):
                return await self._send_action(action, nonce, expires_after)
        except TimeoutError as exc:
            note_submission_error("transport:TimeoutError")
            raise TransportError("Hyperliquid placement reply timed out") from exc

    async def invalidate_pending_order(self) -> bool:
        evidence = dispatch_details() or {}
        nonce, expires_after = evidence.get("nonce"), evidence.get("expiresAfter")
        # The saved nonce is meaningful only to its original signer and network.
        if (type(nonce) is not int or nonce <= 0 or type(expires_after) is not int
                or not 0 < expires_after <= time.time() * 1000
                or evidence.get("signer") != self.signer_address or evidence.get("source") != self._source):
            return False
        action = {"type": "noop"}
        await self._admit("POST", f"{self.base}/exchange", body=action)
        status, reply = await self._send_action(action, nonce)
        return (status == 200 and isinstance(reply, dict) and reply.get("status") == "ok"
                and reply.get("response") == {"type": "default"})

    async def _send_action(self, action: Any, nonce: int, expires_after: int | None = None) -> HttpResult:
        payload = {
            "action": action,
            "nonce": nonce,
            "signature": self._sign(action, nonce, expires_after),
            "vaultAddress": None,
        }
        if expires_after is not None:
            payload["expiresAfter"] = expires_after
        return await self._post("/exchange", payload)

