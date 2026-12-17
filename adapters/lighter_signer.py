"""Local-only Lighter signing with explicit Guard-owned nonces.

The official library keeps clients in a process-global map keyed by account
and API index. Installing credentials and signing must be one atomic action:
two generations of the same key may coexist during rotation/recovery.
Neither SignerClient nor its networking/nonce manager is instantiated here.
"""

from __future__ import annotations

import re
import threading
from contextlib import contextmanager

from lighter.signer_client import decode_and_free, get_signer

_MAX_I64 = (1 << 63) - 1
_MAX_U32 = (1 << 32) - 1
_NATIVE_LOCK = threading.Lock()


def _integer(value: object, name: str, minimum: int = 0, maximum: int = _MAX_I64) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"invalid Lighter {name}")
    return value


def _boolean(value: object, name: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"invalid Lighter {name}")
    return value


def _decode(result: object, fields: tuple[str, ...]) -> dict[str, str | None]:
    """Free every returned allocation, including native error responses."""
    values = {}
    failed = False
    for name in fields:
        try:
            values[name] = decode_and_free(getattr(result, name))
        except Exception:
            failed = True
    if failed or values.get("err"):
        # Native errors can include input material. Keep their text entirely
        # outside exceptions, log records and Guard's persisted error payloads.
        raise RuntimeError("Lighter local signing failed")
    return values


def _transaction(result: object) -> tuple[int, str, str]:
    values = _decode(result, ("err", "txInfo", "txHash", "messageToSign"))
    if not values["txInfo"] or not values["txHash"]:
        raise RuntimeError("Lighter local signing returned no transaction")
    return result.txType, values["txInfo"], values["txHash"]


class LighterSigner:
    __slots__ = ("account_index", "api_key_index", "chain_id", "__private_key")

    def __init__(self, account_index: int, api_key_index: int, private_key: str, *, chain_id: int) -> None:
        self.account_index = _integer(account_index, "account index")
        # 255 is the SDK's implicit/default-key sentinel, never an explicit key.
        self.api_key_index = _integer(api_key_index, "API key index", maximum=254)
        self.chain_id = _integer(chain_id, "signing chain ID", minimum=1, maximum=(1 << 31) - 1)
        if not isinstance(private_key, str):
            raise ValueError("invalid Lighter API private key")
        key = private_key[2:] if private_key.startswith("0x") else private_key
        # The native signer picks the scheme by length: secp256k1 ECDSA keys
        # have 32 bytes, legacy Schnorr keys 40.
        if re.fullmatch(r"[0-9a-fA-F]{64}|[0-9a-fA-F]{80}", key) is None:
            raise ValueError("invalid Lighter API private key")
        self.__private_key = key.encode("ascii")

    @contextmanager
    def _client(self):
        with _NATIVE_LOCK:
            try:
                native = get_signer()
                # An empty URL prevents SDK/native HTTP from becoming an
                # accidental alternative to the account's assigned egress.
                error = decode_and_free(native.CreateClient(
                    b"", self.__private_key, self.chain_id, self.api_key_index, self.account_index,
                ))
                if error is not None:
                    raise RuntimeError("Lighter local signer initialization failed")
                yield native
            except Exception:
                raise RuntimeError("Lighter local signing failed") from None

    def auth_token(self, expires_at: int) -> str:
        expires_at = _integer(expires_at, "auth expiry", minimum=1)
        with self._client() as native:
            values = _decode(native.CreateAuthToken(
                expires_at, self.api_key_index, self.account_index,
            ), ("str", "err"))
            if not values["str"]:
                raise RuntimeError("Lighter local signing returned no auth token")
            return values["str"]

    def order(
        self,
        *,
        market_id: int,
        client_index: int,
        base_amount: int,
        price: int,
        is_ask: bool,
        reduce_only: bool,
        nonce: int,
    ) -> tuple[int, str, str]:
        market_id = _integer(market_id, "market ID")
        client_index = _integer(client_index, "client index")
        base_amount = _integer(base_amount, "base amount", minimum=1)
        price = _integer(price, "price", minimum=1, maximum=_MAX_U32)
        is_ask = _boolean(is_ask, "is_ask")
        reduce_only = _boolean(reduce_only, "reduce_only")
        nonce = _integer(nonce, "nonce")
        with self._client() as native:
            return _transaction(native.SignCreateOrder(
                market_id, client_index, base_amount, price, int(is_ask),
                1,  # market: price is the worst permitted execution price
                0,  # immediate-or-cancel
                int(reduce_only), 0, 0,  # no trigger; IOC expiry
                0, 0, 0,  # no integrator account or integrator fees
                1, 1,  # expire taker; compare the whole master account
                0, nonce, self.api_key_index, self.account_index,
            ))

    def leverage(
        self, *, market_id: int, fraction: int, margin_mode: int, nonce: int,
    ) -> tuple[int, str, str]:
        market_id = _integer(market_id, "market ID")
        fraction = _integer(fraction, "initial margin fraction", minimum=1, maximum=10_000)
        margin_mode = _integer(margin_mode, "margin mode", maximum=1)
        nonce = _integer(nonce, "nonce")
        with self._client() as native:
            return _transaction(native.SignUpdateLeverage(
                market_id, fraction, margin_mode, 0, nonce, self.api_key_index, self.account_index,
            ))
