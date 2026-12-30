"""Typed exchange credential payloads.

Credentials enter the runtime only inside Execution Guard.  Exchange adapters
consume this value object instead of reading process-wide environment
variables, which makes an adapter instance belong to one user account and one
credential version.
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Mapping
from dataclasses import dataclass

from executor.lighter import LIGHTER_VENUES


@dataclass(frozen=True)
class CredentialField:
    name: str
    label: str
    secret: bool = True
    default: str | None = None
    max_length: int = 4096
    multiline: bool = False

    def as_payload(self) -> dict:
        payload = {
            "name": self.name,
            "label": self.label,
            "secret": self.secret,
        }
        if self.default is not None:
            payload["default"] = self.default
        if self.max_length != 4096:
            payload["maxLength"] = self.max_length
        if self.multiline:
            payload["multiline"] = True
        return payload


MARGIN_MODES = ("isolated", "cross")
API_KEY = "api_key"
WEB_SESSION = "web_session"


@dataclass(frozen=True)
class CredentialSpec:
    exchange: str
    fields: tuple[CredentialField, ...]
    markets: tuple[str, ...]
    # Supported modes. An account-wide mode is read from the selected account.
    margin_modes: tuple[str, ...] = MARGIN_MODES
    # Whether this venue lets a read-only check settle the withdrawal grant of
    # the credential itself. False is a named, evidenced exception: the account
    # then activates with the grant reported as unknown rather than proven. It
    # must never become a fallback for a venue whose check merely broke —
    # everywhere else an unproven grant stays a refusal.
    proves_withdrawal_isolation: bool = True
    # Whether the venue refuses a key from an IP the user has not whitelisted.
    # Wallet-signed venues have no such list, yet their traffic still leaves
    # through the user's egress and its shared per-IP limits.
    ip_whitelist: bool = True
    # Credential type allowed on a personal server without a withdrawal proof.
    self_hosted_credential_type: str | None = None
    # Modes in which an opening order carries an explicit leverage.
    order_leverage_modes: tuple[str, ...] = ()
    # A flat instrument has independent leverage settings for each order mode.
    order_margin_mode: bool = False
    # Entry must use the account's existing mode and cannot switch it.
    account_margin_mode: bool = False

    @property
    def required_fields(self) -> tuple[str, ...]:
        return tuple(field.name for field in self.fields if field.default is None)

    def normalize(self, raw: Mapping[str, object]) -> TradingCredentials:
        allowed = {field.name for field in self.fields}
        if not isinstance(raw, Mapping) or not allowed.issuperset(raw):
            # A misplaced secret can be a JSON key. Never echo unknown field names.
            raise ValueError(f"unsupported credential fields for {self.exchange}")
        values: dict[str, str] = {}
        for field in self.fields:
            item = raw.get(field.name, field.default or "")
            if type(item) not in (str, int):
                raise ValueError(f"invalid value for {field.label}")
            value = str(item).strip()
            if not value:
                raise ValueError(f"credential field {field.name} is required")
            if len(value) > field.max_length:
                raise ValueError(f"credential field {field.name} is too long")
            # Reject NUL and undecodable terminal bytes while preserving multiline sessions.
            if re.search(r"[\x00\ud800-\udfff]", value):
                raise ValueError(f"{field.label} contains invalid characters.")
            values[field.name] = value
        return TradingCredentials(exchange=self.exchange, values=values)

    def as_payload(self) -> dict:
        return {
            "exchange": self.exchange,
            "markets": list(self.markets),
            "marginModes": list(self.margin_modes),
            "orderLeverageModes": list(self.order_leverage_modes),
            **({"orderMarginMode": True} if self.order_margin_mode else {}),
            **({"accountMarginMode": True} if self.account_margin_mode else {}),
            "ipWhitelist": self.ip_whitelist,
            "fields": [field.as_payload() for field in self.fields],
        }


@dataclass(frozen=True)
class TradingCredentials:
    exchange: str
    # Decrypted keys (or a whole Binance Alpha session): never part of a repr, so an object
    # that ends up in a log line or a traceback does not carry them along.
    values: Mapping[str, str] = dataclasses.field(repr=False)

    def require(self, name: str) -> str:
        value = str(self.values.get(name) or "").strip()
        if not value:
            raise ValueError(
                f"credential field {name} is required for {self.exchange}"
            )
        return value


_KEY_SECRET = (
    CredentialField("apiKey", "API key"),
    CredentialField("apiSecret", "API secret"),
)

SPECS: dict[str, CredentialSpec] = {
    "aster": CredentialSpec(
        exchange="aster",
        markets=("spot", "perp"),
        fields=(
            CredentialField("userAddress", "Account address", secret=False),
            CredentialField("signerAddress", "API wallet address", secret=False),
            CredentialField("signerPrivateKey", "API wallet private key"),
        ),
        ip_whitelist=False,
    ),
    # A browser session carries the whole account, so isolation from withdrawal
    # cannot exist here, let alone be proven.
    "binalpha": CredentialSpec(
        exchange="binalpha",
        markets=("dex",),
        fields=(
            CredentialField(
                "sessionCurl",
                "Binance Alpha cURL",
                max_length=32768,
                multiline=True,
            ),
        ),
        proves_withdrawal_isolation=False,
        ip_whitelist=False,
        self_hosted_credential_type=WEB_SESSION,
    ),
    "binance": CredentialSpec("binance", _KEY_SECRET, ("spot", "perp")),
    "bitget": CredentialSpec(
        "bitget",
        (*_KEY_SECRET, CredentialField("passphrase", "Passphrase")),
        ("spot", "perp"),
        # Classic V2 can report a withdrawal grant, but its authority list can
        # be empty for a live key. UTA verifies isolation in its own verifier.
        proves_withdrawal_isolation=False,
        self_hosted_credential_type=API_KEY,
    ),
    "bybit": CredentialSpec(
        "bybit", _KEY_SECRET, ("spot", "perp"), account_margin_mode=True,
    ),
    "gate": CredentialSpec("gate", _KEY_SECRET, ("spot", "perp")),
    "grvt": CredentialSpec(
        "grvt", (
            CredentialField("apiKey", "Trading Account API key"),
            CredentialField("subAccountId", "Trading Account ID", secret=False),
            CredentialField("signerAddress", "API signer address", secret=False),
            CredentialField("signerPrivateKey", "Trade-only API signer private key"),
        ), ("perp",),
        # Login identifies a Trading Account key but exposes no signer grants.
        proves_withdrawal_isolation=False, self_hosted_credential_type=API_KEY,
    ),
    # One field on purpose: the account address is derived from the key by the
    # venue itself (userRole answers which account approved this agent), so
    # asking for it would only add a way to bind the wrong account.
    "hyper": CredentialSpec(
        exchange="hyper",
        markets=("spot", "perp"),
        fields=(CredentialField("apiWalletPrivateKey", "API wallet private key"),),
        ip_whitelist=False,
    ),
    "kucoin": CredentialSpec(
        "kucoin",
        (*_KEY_SECRET, CredentialField("passphrase", "Passphrase")),
        ("spot", "perp"),
        order_leverage_modes=("isolated",),
    ),
    **{exchange: CredentialSpec(
        exchange,
        (
            CredentialField("accountIndex", "Account Index", secret=False),
            CredentialField("apiKeyIndex", "API Key Index", secret=False),
            CredentialField("publicKey", "API public key", secret=False),
            CredentialField("privateKey", "API private key"),
        ),
        venue.markets,
        # Core proves isolation for market-restricted keys. Robinhood API
        # keys may trade on a personal server with withdrawal rights unknown.
        proves_withdrawal_isolation=False,
        ip_whitelist=False,  # Core optionally binds the key to an IP.
        self_hosted_credential_type=API_KEY if exchange == "lighterrh" else None,
    ) for exchange, venue in LIGHTER_VENUES.items()},
    "mexc": CredentialSpec("mexc", _KEY_SECRET, ("spot", "perp")),
    "okx": CredentialSpec(
        "okx",
        (*_KEY_SECRET, CredentialField("passphrase", "Passphrase")),
        ("spot", "perp"),
        order_margin_mode=True,
    ),
    "kraken": CredentialSpec("kraken", _KEY_SECRET, ("perp",), margin_modes=("isolated",)),
    # Probed 2026-07-27: key rights gate writes only. A key without the
    # withdrawal right still reads withdraw asset info and the withdrawal
    # history, so no read-only answer separates the two.
    "phemex": CredentialSpec(
        "phemex", _KEY_SECRET, ("spot", "perp"), proves_withdrawal_isolation=False,
        self_hosted_credential_type=API_KEY,
    ),
}


def credential_spec(exchange: str, specs: Mapping[str, CredentialSpec] = SPECS) -> CredentialSpec:
    normalized = str(exchange or "").strip().lower()
    try:
        return specs[normalized]
    except KeyError as exc:
        raise ValueError(f"live trading is not supported for exchange {normalized!r}") from exc


def credential_specs_payload(specs: Mapping[str, CredentialSpec] = SPECS) -> list[dict]:
    return [specs[name].as_payload() for name in sorted(specs)]


def requires_order_leverage(exchange: str, mode: str | None) -> bool:
    spec = SPECS.get(exchange)
    return spec is not None and mode in spec.order_leverage_modes
