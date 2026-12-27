"""Lighter execution through Guard's account-owned route.

The signer never performs I/O. A remote key is serialized across adapter
generations; every order identity is durable before its sole submission.
Order/transaction evidence, rather than an acknowledgement or missing lookup,
decides the outcome. The existing Guard journal owns crash recovery.
"""
from __future__ import annotations

import asyncio
import json
import re
import time
import weakref
from collections import OrderedDict
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from functools import partial
from urllib.parse import urlencode

from executor.adapters.credentials import API_KEY, TradingCredentials
from executor.adapters.dispatch import (
    checkpoint_dispatch,
    dispatch_details,
    execution_attempt_id,
    expected_fee_pct,
    protective_dispatch,
    submit_request,
)
from executor.adapters.private import retired
from executor.adapters.quant import prepare_order
from executor.adapters.rest import HttpResult, NotSentError, RestClient, TransportError
from executor.adapters.verification import (
    CredentialVerificationError,
    CredentialVerificationUnavailable,
)
from executor.capacity import exact
from executor.command import command_is_current
from executor.execution import (
    SYMBOL_NOT_WHITELISTED,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    classify_reject,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.instructions import LegMargin, PositionLeverage
from executor.lighter import LighterMarket, LighterMarkets, canonical_symbol
from executor.models import MARKET_PERP, MARKET_SPOT, LegKey
from executor.observability import record_timing
from executor.position_diagnostics import position_mode_error

_KEY_LOCKS: weakref.WeakValueDictionary = weakref.WeakValueDictionary()
_LIMITS_TTL_SEC = 30.0
_HISTORY_LIMIT = 1024
_EXECUTED_TX = (2, 3, 4)
_TERMINAL = frozenset({"filled", "canceled", "canceled-post-only", "canceled-reduce-only",
    "canceled-position-not-allowed", "canceled-margin-not-allowed", "canceled-too-much-slippage",
    "canceled-not-enough-liquidity", "canceled-self-trade", "canceled-expired", "canceled-oco",
    "canceled-child", "canceled-liquidation", "canceled-invalid-balance"})
_CODES = {"21706": RejectClass.SIZE_INVALID, "21738": RejectClass.NO_POSITION,
          "21739": RejectClass.INSUFFICIENT_FUNDS}


def _key_lock(identity):
    lock = _KEY_LOCKS.get(identity)
    if lock is None:
        lock = asyncio.Lock()
        _KEY_LOCKS[identity] = lock
    return lock


def _decimal(value, name: str, *, negative=False) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise ValueError(f"invalid Lighter {name}")
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"invalid Lighter {name}") from exc
    if not parsed.is_finite() or (not negative and parsed < 0):
        raise ValueError(f"invalid Lighter {name}")
    return parsed


def _integer(value, name: str, *, minimum=0, maximum=(1 << 63) - 1):
    parsed = _decimal(value, name)
    if parsed != parsed.to_integral_value() or not minimum <= parsed <= maximum:
        raise ValueError(f"invalid Lighter {name}")
    return int(parsed)


def _object(value) -> dict:
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError("invalid Lighter object")
    return value


def _classify(code, message: str, status: int = 200) -> RejectClass:
    if status in (405, 429) or "volume quota" in message.lower():
        return RejectClass.RATE_LIMIT
    if status in (401, 403):
        return RejectClass.PERMISSION
    return classify_reject(code, message, _CODES)


def _cache(cache: OrderedDict, key, value) -> None:
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > _HISTORY_LIMIT:
        cache.popitem(last=False)


def _receipt_fills(info, event, market_id):
    # Express the execution in units of the signed IOC's size and notional.
    # The order record independently supplies the final fill to compare with.
    if (type(info.get("Type")) is not int or info["Type"] != 1
            or type(info.get("TimeInForce")) is not int or info["TimeInForce"] != 0
            or type(event.get("m")) is not int or event["m"] != market_id):
        return None
    order_size, order_price = info.get("BaseAmount"), info.get("Price")
    if any(type(value) is not int or value <= 0 for value in (order_size, order_price)):
        return None
    trades = event.get("t")
    if isinstance(trades, dict):
        trades = [trades]
    if not isinstance(trades, list) or not trades:
        return None
    size_units = quote_units = 0
    zero_fee = True
    for trade in trades:
        if not isinstance(trade, dict) or any(type(trade.get(key)) is not int for key in ("s", "p", "tf", "itf")):
            return None
        if trade["s"] <= 0 or trade["p"] <= 0:
            return None
        size_units += trade["s"]
        quote_units += trade["s"] * trade["p"]
        zero_fee = zero_fee and trade["tf"] == 0 and trade["itf"] == 0
    if size_units > order_size:
        return None
    return Fraction(size_units, order_size), Fraction(quote_units, order_size * order_price), zero_fee


def _executed_transaction(tx):
    if not isinstance(tx, dict) or tx.get("status") not in _EXECUTED_TX or not isinstance(tx.get("hash"), str):
        return None
    try:
        info, event = _object(tx.get("info")), _object(tx.get("event_info"))
        market_id = _integer(info.get("MarketIndex"), "transaction market")
        client_index = _integer(info.get("ClientOrderIndex"), "transaction client index")
        identity = (
            _integer(tx.get("account_index"), "transaction owner"),
            _integer(tx.get("api_key_index"), "transaction key"),
            _integer(tx.get("nonce"), "transaction nonce"),
            market_id, client_index,
        )
        created = event.get("to")
        native_id = created.get("i") if isinstance(created, dict) else None
        order_id = None
        if native_id not in (None, 0, "", "0"):
            order_id = str(native_id)
            if (not re.fullmatch(r"[1-9][0-9]*", order_id)
                    or _integer(created.get("u"), "created order client index") != client_index):
                return None
    except (ValueError, TypeError):
        return None
    error = None
    if event.get("ae"):
        with suppress(ValueError, TypeError):
            error = _object(event["ae"]) or None
    if order_id is None and error is None:
        return None
    return {"hash": tx["hash"].removeprefix("0x"), "identity": identity, "order_id": order_id,
            "error": error, "fills": _receipt_fills(info, event, market_id)}


def _registered_key(public_key: str, private_key: str) -> str:
    """Return the identity reported by Lighter's apikeys endpoint."""
    if re.fullmatch(r"[0-9a-fA-F]{80}", private_key) and re.fullmatch(r"[0-9a-f]{80}", public_key):
        return public_key  # Schnorr
    if not re.fullmatch(r"[0-9a-fA-F]{64}", private_key):
        raise ValueError("invalid Lighter API key format")

    from coincurve import PublicKey
    from eth_hash.auto import keccak

    # The SDK supplies a compressed key. Lighter registers the last 20 bytes
    # of the domain-separated hash of the uncompressed x and y coordinates.
    point = PublicKey.from_secret(bytes.fromhex(private_key))
    if public_key != point.format().hex():
        raise ValueError("Lighter API key pair mismatch")
    return keccak(b"LIGHTER_L2_ECDSA_V1" + point.format(compressed=False)[1:])[12:].hex()


class LighterAdapter:
    execution_mode = "ioc"  # native market IOC still has a hard worst-price bound
    fee_refresh_interval_sec = _LIMITS_TTL_SEC / 2

    def __init__(self, settings, credentials: TradingCredentials, *, send, meter,
                 signer=None, confirmation_timeout_sec=2.0, clock=time.monotonic):
        self.exchange = credentials.exchange
        self.venue = settings.lighter[self.exchange]
        self.account_index = _integer(credentials.require("accountIndex"), "account index", minimum=1, maximum=(1 << 48) - 2)
        self.api_key_index = _integer(credentials.require("apiKeyIndex"), "key index", minimum=4, maximum=254)
        public_key = credentials.require("publicKey").lower().removeprefix("0x")
        private_key = credentials.require("privateKey").removeprefix("0x")
        self._registered_key = _registered_key(public_key, private_key)
        if signer is None:
            from executor.adapters.lighter_signer import LighterSigner
            signer = LighterSigner(self.account_index, self.api_key_index, private_key, chain_id=self.venue.chain_id)
        self._signer = signer
        self._rest = RestClient(send, meter)
        self._meter = meter
        self._base = self.venue.rest
        self.nonce_key = (self.exchange, self.account_index, self.api_key_index)
        self.nonce_guard = None
        self._clock = clock
        self._timeout = confirmation_timeout_sec
        self._auth = None
        self.auth_deadline = 0
        self._owner = None
        self.require_market_restriction = False
        self._allowed_market_ids: frozenset[int] | None = None
        self._key_expires_at = 0
        self._limits = None
        self._limits_at = float("-inf")
        self._limits_lock = asyncio.Lock()
        self._closed = False
        self.markets = LighterMarkets(self._fetch_markets, market_types=self.venue.markets, clock=clock,
                                      on_refresh=self._retire_listings)
        self._orders, self._txs, self._trades, self._acks = (OrderedDict() for _ in range(4))
        self._changed = asyncio.Event()

    def auth_token(self) -> str:
        if self._auth is None or time.time() >= self.auth_deadline - 60:
            deadline = int(time.time()) + 600
            token = self._signer.auth_token(deadline)
            self._auth, self.auth_deadline = token, deadline
        return self._auth

    async def _request(self, path: str, params=None, *, method="GET", data=None, market=None) -> HttpResult:
        if self._closed:
            raise NotSentError("Lighter account transport is closed")
        url = self._base + "/api/v1/" + path
        await self._rest._admit(method, url, params, data)
        if market is not None:
            self._require_current_market(market)
        headers = {"Authorization": self.auth_token()}
        body = None
        if data is not None:
            headers["Content-Type"] = "application/x-www-form-urlencoded"
            body = urlencode(data)
        if params:
            url += "?" + urlencode(params)
        return await self._rest._request(method, url, headers, body)

    @staticmethod
    def _ok(reply: HttpResult) -> dict:
        body = reply.body
        if reply.status != 200 or not isinstance(body, dict) or body.get("code") != 200:
            message = str(body.get("message", ""))[:200] if isinstance(body, dict) else "invalid response"
            code = body.get("code") if isinstance(body, dict) else None
            category = (RejectClass.VENUE_UNAVAILABLE if reply.status >= 500 or code is None
                        else _classify(code, message, reply.status))
            raise TransportError(f"Lighter HTTP {reply.status} code {code}: {message}", reject_class=category)
        return body

    async def _fetch_markets(self):
        return self._ok(await self._request("orderBookDetails"))

    def _retire_listings(self, previous, updated):
        feed = self.__dict__.get("_private_feeds", {}).get("account")
        if feed is None or not previous:
            return
        for key, watched in tuple(feed.positions.items()):
            leg = watched.leg
            identity = leg.market, canonical_symbol(leg.market, leg.raw_symbol)
            old, new = previous.get(identity), updated.get(identity)
            if old is None or (new is not None and (old.market_id, old.base_asset_id) == (new.market_id, new.base_asset_id)):
                continue
            feed.recheck(key=key)

    def _require_current_market(self, market: LighterMarket, *, reducing=False) -> None:
        if not self.markets.current(market):
            raise NotSentError("Lighter instrument metadata changed before dispatch")
        if self._key_expires_at and time.time() >= self._key_expires_at:
            raise NotSentError("trading_permission_missing", reject_class=RejectClass.PERMISSION)
        if self._allowed_market_ids is not None:
            if market.market_id not in self._allowed_market_ids:
                raise NotSentError(SYMBOL_NOT_WHITELISTED, reject_class=RejectClass.PERMISSION)
        elif self.require_market_restriction and not reducing:
            raise NotSentError("withdrawal_permission_unverified", reject_class=RejectClass.PERMISSION)

    async def _verify_api_key(self) -> None:
        keys = self._ok(await self._request("apikeys", {
            "account_index": self.account_index, "api_key_index": self.api_key_index,
        }))
        # Discard old permissions before interpreting this answer, even when
        # the row is malformed or the public key no longer matches.
        self._allowed_market_ids = frozenset()
        self._key_expires_at = 0
        rows = keys.get("api_keys")
        if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
            raise ValueError("API key missing")
        key = rows[0]
        registered = key.get("public_key")
        if (_integer(key.get("account_index"), "account index") != self.account_index
                or _integer(key.get("api_key_index"), "key index") != self.api_key_index
                or not isinstance(registered, str)
                or registered.lower().removeprefix("0x") != self._registered_key):
            raise ValueError("API key identity mismatch")
        # Only Core reports market restrictions that prohibit both transfers and withdrawals.
        restrictions = key.get("restrictions")
        if self.exchange != "lighter" or restrictions is None:
            self._allowed_market_ids = None
            return
        if not isinstance(restrictions, dict):
            raise ValueError("invalid Lighter key restrictions")
        ids = restrictions.get("market_ids")
        if (not isinstance(ids, list) or len(ids) > 16
                or any(type(market_id) is not int or not 0 <= market_id < 2**63 for market_id in ids)):
            raise ValueError("invalid Lighter key markets")
        expiry = restrictions.get("valid_until")
        if type(expiry) is not int or expiry < 0 or (expiry and time.time() >= expiry):
            raise ValueError("invalid or expired Lighter key")
        self._key_expires_at = expiry
        # Series-only keys cannot trade any of the spot/perpetual books we support.
        if ids or restrictions.get("series"):
            self._allowed_market_ids = frozenset(ids)
        else:
            self._allowed_market_ids = None

    async def rotation_coverage(self) -> list[str] | None:
        """Resolve the verified key's market IDs to the symbols and balances held in the journal."""
        if self._allowed_market_ids is None:
            return None
        covered = set()
        for (kind, symbol), market in (await self.markets.all()).items():
            if market.market_id not in self._allowed_market_ids:
                continue
            covered.add(f"{kind}:{symbol}".upper())
            if kind == MARKET_SPOT:
                covered.add(f"SPOT:{symbol.split('/')[0]}")
            elif symbol.startswith("K"):
                covered.add(f"PERP:1000{symbol[1:]}")
        return sorted(covered)

    async def _market(self, leg: LegKey) -> LighterMarket:
        if leg.exchange != self.exchange or leg.market not in self.venue.markets:
            raise ValueError("unsupported Lighter market")
        try:
            market = await self.markets.get(leg.market, leg.raw_symbol)
        except (KeyError, ValueError) as exc:
            raise TransportError("Lighter instrument metadata is unavailable") from exc
        if market.multiplier != 1 or market.quote_multiplier != 1:
            raise TransportError("Lighter instrument units are unsupported")
        if leg.market == MARKET_SPOT and market.symbol.upper() != f"{leg.base_asset}/{leg.quote_asset}".upper():
            raise TransportError("Lighter spot assets do not match the catalog")
        return market

    async def _account(self) -> dict:
        body = self._ok(await self._request("account", {"by": "index", "value": str(self.account_index)}))
        accounts = body.get("accounts")
        if not isinstance(accounts, list) or len(accounts) != 1:
            raise TransportError("Lighter account identity is ambiguous")
        account = accounts[0]
        if _integer(account.get("account_index"), "account index") != self.account_index or not isinstance(account.get("positions"), list):
            raise TransportError("Lighter account identity is invalid")
        if self._owner is not None and account.get("l1_address", "").lower() != self._owner:
            raise TransportError("Lighter account owner changed", reject_class=RejectClass.PERMISSION)
        return account

    @asynccontextmanager
    async def _nonce(self):
        if self.nonce_guard is None:
            raise NotSentError("Lighter signing requires Guard key coordination")
        async with _key_lock(self.nonce_key), self.nonce_guard(self.nonce_key):
            yield

    def _accept_limits(self, limits: dict, owner: str) -> None:
        limits = dict(limits)
        tier = limits.get("user_tier")
        if tier not in ("standard", "plus", "premium"):
            raise ValueError("unsupported Lighter account tier")
        for key in ("current_maker_fee_tick", "current_taker_fee_tick"):
            limits[key] = _integer(limits.get(key), key, maximum=49999)
        stake = _decimal(limits.get("effective_lit_stakes"), "staked LIT")
        self._meter.bind_owner(owner, tier=tier, stake=int(stake))
        self._limits, self._limits_at = limits, self._clock()

    async def verify_credentials(self) -> dict:
        async with self._limits_lock:
            try:
                await self._verify_api_key()
                # This authenticated endpoint proves possession of the matching
                # private key; a public account GET alone does not prove it.
                limits = self._ok(await self._request("accountLimits", {"account_index": self.account_index}))
                account = await self._account()
                owner = str(account.get("l1_address", "")).lower()
                if not re.fullmatch("0x[0-9a-f]{40}", owner):
                    raise ValueError("account owner missing")
                maker = self._ok(await self._request("getMakerOnlyApiKeys", {"account_index": self.account_index}))
                indices = maker.get("api_key_indexes")
                if (not isinstance(indices, list) or any(type(i) is not int or not 0 <= i <= 254 for i in indices)
                        or self.api_key_index in indices):
                    raise ValueError("key does not permit taker orders")
                markets = list(self.venue.markets)
                if self._allowed_market_ids is not None:
                    listings = await self.markets.all()
                    markets = sorted({market.market_type for market in listings.values()
                                      if market.market_id in self._allowed_market_ids})
                    if not markets:
                        raise CredentialVerificationError("trading_permission_missing")
                self._accept_limits(limits, owner)
                self._owner = owner
            except (NotSentError, CredentialVerificationError, CredentialVerificationUnavailable):
                raise
            except TransportError as exc:
                if exc.reject_class in (RejectClass.RATE_LIMIT, RejectClass.ROUTE_UNAVAILABLE, RejectClass.VENUE_UNAVAILABLE):
                    raise CredentialVerificationUnavailable("Lighter credential check unavailable") from exc
                raise CredentialVerificationError("credential_check_failed") from exc
            except (ValueError, KeyError, TypeError) as exc:
                raise CredentialVerificationError("credential_check_failed") from exc
            verification = {"remoteAccountId": str(self.account_index), "markets": markets,
                            "owner": owner, "tier": limits["user_tier"]}
            if self.exchange == "lighterrh":
                verification.update(credentialType=API_KEY, withdrawalDisabled=None)
            else:
                verification["withdrawalDisabled"] = bool(self._allowed_market_ids)
        return verification

    async def _terms(self, *, protection=False, max_age=_LIMITS_TTL_SEC) -> dict:
        if self._owner is None:
            await self.verify_credentials()
        if protection or self._clock() - self._limits_at < max_age:
            return self._limits
        async with self._limits_lock:
            if self._clock() - self._limits_at < max_age:
                return self._limits
            if self.require_market_restriction:
                await self._verify_api_key()
            body = self._ok(await self._request("accountLimits", {"account_index": self.account_index}))
            self._accept_limits(body, self._owner)
        return self._limits

    async def refresh_taker_fees(self) -> None:
        """Refresh the account quote before its dispatch proof expires.

        An unsuccessful early read does not invalidate a still-current proof
        or extend its lifetime. The regular quote/dispatch gates retain the
        full TTL, including their cold/expired-cache failure handling.
        """
        try:
            await self._terms(max_age=self.fee_refresh_interval_sec)
        except (TransportError, ValueError, CredentialVerificationUnavailable):
            if self._limits is None or self._clock() - self._limits_at >= _LIMITS_TTL_SEC:
                raise

    async def taker_fee(self, leg: LegKey) -> float:
        limits = await self._terms()
        market = await self._market(leg)
        return limits["current_taker_fee_tick"] / 10000 if market.is_taker_fee_enabled else 0.0

    async def instrument(self, leg: LegKey) -> InstrumentMeta:
        return self._instrument(await self._market(leg))

    def _instrument(self, market: LighterMarket) -> InstrumentMeta:
        step = float(Decimal(10) ** -market.size_decimals)
        spot = market.market_type == MARKET_SPOT
        base, quote = market.symbol.split("/") if spot else (market.symbol, self.venue.quote_asset)
        return InstrumentMeta(price_tick=float(Decimal(10) ** -market.price_decimals),
            base_asset=base, quote_asset=quote,
            qty_step=step,
            min_qty=max(step, float(market.min_base_amount)) if spot else step,
            min_notional=float(market.min_quote_amount) if spot else 0,
            buy_price_floor_frac=None, buy_price_cap_frac=None,
            max_qty=float(Decimal((1 << 48) - 1) * Decimal(str(step))),
            max_notional=float(market.order_quote_limit) if market.order_quote_limit > 0 else None,
            min_notional_reduce_only="apply" if spot else "exempt")

    @staticmethod
    def _position(account: dict, market: LighterMarket, *, source="rest") -> PositionSnapshot:
        endpoint = "/api/v1/account" if source == "rest" else None
        current_symbol = canonical_symbol(MARKET_PERP, market.symbol)
        rows = []
        for row in account["positions"]:
            if _integer(row.get("market_id"), "position market") == market.market_id:
                rows.append(row)
            elif (isinstance(symbol := row.get("symbol"), str)
                  and canonical_symbol(MARKET_PERP, symbol) == current_symbol
                  and _decimal(row.get("position"), "retired position quantity")):
                raise position_mode_error("Lighter position belongs to a previous listing", source=source,
                    check="ambiguous_position", endpoint=endpoint, rows=[row])
        if len(rows) > 1:
            raise position_mode_error("Lighter position is ambiguous", source=source,
                check="ambiguous_position", endpoint=endpoint, rows=rows)
        qty, price, liquidation_price = Decimal(0), None, None
        if rows:
            row = rows[0]
            qty = _decimal(row.get("position"), "position quantity")
            sign = _integer(row.get("sign"), "position side", maximum=1) if row.get("sign") != -1 else -1
            if qty and sign not in (-1, 1):
                raise ValueError("invalid Lighter position direction")
            if qty:
                price = float(_decimal(row.get("avg_entry_price"), "entry price"))
                liquidation_price = parse_liquidation_price(row.get("liquidation_price"), allow_negative=sign > 0)
                if price <= 0:
                    raise ValueError("invalid Lighter entry price")
            qty *= sign
        stamp = _integer(account.get("transaction_time"), "position timestamp", minimum=1)
        return PositionSnapshot(float(qty), price, source_time_ms=stamp // 1000,
                                liquidation_price=liquidation_price, liquidation_stamp=stamp if qty else None)

    async def position_snapshot(self, leg: LegKey) -> PositionSnapshot:
        market = await self._market(leg)
        account = await self._account()
        if self.markets.known(leg.market, leg.raw_symbol) != market:
            raise NotSentError("Lighter position metadata changed during read", reject_class=RejectClass.POSITION_PENDING)
        if market.market_type == MARKET_PERP:
            return self._position(account, market)
        rows = account.get("assets")
        if not isinstance(rows, list):
            raise ValueError("invalid Lighter account assets")
        matches = [row for row in rows if _integer(row.get("asset_id"), "asset ID") == market.base_asset_id]
        if len(matches) > 1:
            raise ValueError("ambiguous Lighter spot balance")
        stamp = _integer(account.get("transaction_time"), "balance transaction time", minimum=1) // 1000
        return self._spot_balance(market, matches[0] if matches else None, source_time_ms=stamp)

    async def available_funds(self, leg: LegKey):
        account = await self._account()
        margin = float(account["available_balance"])
        if leg.market == MARKET_PERP:
            return margin
        cash = next((row for row in account["assets"] if row["symbol"].upper() == leg.quote_asset), None)
        if cash is None:
            return 0
        spot = float(cash["balance"]) - float(cash["locked_balance"])
        # A unified account pays for spot from its free collateral too.
        return spot + margin if cash["margin_mode"] == "enabled" else spot

    @staticmethod
    def _spot_balance(market, row, *, source_time_ms=None):
        if row is None:
            return PositionSnapshot(0.0, None, 0.0, source_time_ms=source_time_ms)
        symbol = row.get("symbol")
        if (_integer(row.get("asset_id"), "asset ID") != market.base_asset_id
                or not isinstance(symbol, str) or symbol.upper() != market.symbol.split("/", 1)[0].upper()):
            raise ValueError("Lighter spot asset identity mismatch")
        spot = _decimal(row.get("balance"), "spot balance")
        locked = _decimal(row.get("locked_balance"), "locked spot balance")
        mode = row.get("margin_mode")
        if mode not in ("enabled", "disabled"):
            raise ValueError("invalid Lighter spot margin mode")
        if locked > spot and mode == "disabled":
            raise ValueError("invalid Lighter locked spot balance")
        # Unified trades can settle the asset directly to collateral. Venue
        # risk checks still decide how much of that collateral can be sold.
        total = spot
        if mode == "enabled":
            total += _decimal(row.get("margin_balance"), "spot margin balance", negative=True)
        if total < 0:
            raise position_mode_error("Lighter spot asset has a net margin liability", check="negative_spot_balance",
                                      endpoint="/api/v1/account", rows=[row])
        return PositionSnapshot(float(total), None, float(max(total - locked, 0)), source_time_ms=source_time_ms)

    def publish_assets(self, feed, value):
        rows = value.get("assets")
        if not isinstance(rows, dict):
            raise ValueError("invalid Lighter private assets")
        stamp = _integer(value.get("timestamp"), "private balance timestamp", minimum=1)
        full = value.get("type") == "subscribed/account_all_assets"
        for key, watched in tuple(feed.positions.items()):
            leg = watched.leg
            if leg.market != MARKET_SPOT:
                continue
            market = self.markets.known(leg.market, leg.raw_symbol)
            if market is None:
                continue  # cold REST check resolves a new watch
            asset_key = str(market.base_asset_id)
            if asset_key not in rows and not full:
                continue
            row = rows.get(asset_key)
            if asset_key in rows and not isinstance(row, dict):
                raise ValueError("invalid Lighter private spot balance")
            try:
                snapshot = self._spot_balance(market, row)
            except TransportError as exc:
                feed.reject_position(key, exc, stamp)
            else:
                feed.update(key, snapshot, stamp)

    def publish_positions(self, feed, value):
        rows = value.get("positions")
        if not isinstance(rows, dict):
            raise ValueError("invalid Lighter private positions")
        stamp = _integer(value.get("transaction_time"), "private position timestamp", minimum=1)
        full = value.get("type") == "subscribed/account_all_positions"
        by_symbol = {}
        for row in rows.values():
            if isinstance(row, dict) and isinstance(symbol := row.get("symbol"), str):
                by_symbol.setdefault(canonical_symbol(MARKET_PERP, symbol), []).append(row)
        for key, watched in tuple(feed.positions.items()):
            leg = watched.leg
            if leg.market != MARKET_PERP:
                continue
            market = self.markets.known(leg.market, leg.raw_symbol)
            if market is None:
                # The feed's existing cold REST check resolves a new watch.
                # Never block ACKs/order events on metadata inside its reader.
                continue
            if market.multiplier != 1 or market.quote_multiplier != 1:
                raise ValueError("unsupported Lighter private position units")
            market_key = str(market.market_id)
            row = rows.get(market_key)
            if market_key in rows and not isinstance(row, dict):
                raise ValueError("Lighter private position identity mismatch")
            relevant = [candidate for candidate in by_symbol.get(canonical_symbol(MARKET_PERP, market.symbol), ())
                        if candidate is not row]
            if row is not None:
                relevant.append(row)
            if not relevant and not full:
                continue
            # Include other listings of the ticker in the same identity check
            # as REST. A delta for a retired listing cannot prove a new zero.
            if any(rows.get(str(_integer(candidate.get("market_id"), "private position market"))) is not candidate
                   for candidate in relevant):
                raise ValueError("Lighter private position identity mismatch")
            try:
                snapshot = self._position({"positions": relevant, "transaction_time": stamp}, market, source="ws")
            except TransportError as exc:
                feed.reject_position(key, exc, stamp // 1000)
            else:
                if row is not None or full:
                    feed.update(key, snapshot, snapshot.source_time_ms)

    @staticmethod
    def _market_refusal(market, *, reduce_only=False):
        if market.status != "active" or market.is_frozen or market.order_quote_limit <= 0:
            return RejectClass.VENUE_UNAVAILABLE, "Lighter market is unavailable"
        if market.force_reduce_only and not reduce_only:
            return RejectClass.SYMBOL_REDUCE_ONLY, "Lighter market permits reductions only"
        return None

    async def _next_nonce(self) -> int:
        data = self._ok(await self._request("nextNonce", {"account_index": self.account_index, "api_key_index": self.api_key_index}))
        return _integer(data.get("nonce"), "nonce", maximum=(1 << 48) - 1)

    def _margin_row(self, account: dict, market: LighterMarket) -> dict | None:
        self._require_current_market(market)
        rows = [row for row in account["positions"] if row.get("market_id") == market.market_id]
        if len(rows) > 1:
            raise TransportError("Lighter margin position is ambiguous")
        return rows[0] if rows else None

    async def read_margin(self, leg: LegKey) -> LegMargin | PositionLeverage | None:
        market = await self._market(leg)
        row = self._margin_row(await self._account(), market)
        if row is None:
            return None
        mode = "isolated" if _integer(row.get("margin_mode"), "margin mode", maximum=1) else "cross"
        fraction = _integer(_decimal(row.get("initial_margin_fraction"), "margin fraction") * 100,
                            "margin fraction in basis points")
        if fraction == 0:
            return None
        leverage = 10000 // fraction
        if leverage and 10000 // leverage == fraction:
            return LegMargin(mode, leverage)
        return PositionLeverage(mode, 10000 / fraction)

    async def prepare_leg(self, leg, margin_mode, leverage):
        if leg.market != MARKET_PERP:
            return None
        try:
            await self.set_leverage(leg, leverage, mode=margin_mode, initial=True)
        except NotSentError:
            raise
        except TransportError as exc:
            return str(exc)
        return None

    async def set_leverage(self, leg: LegKey, leverage: int, *, mode: str, initial: bool = False) -> None:
        await self._terms()
        market = await self._market(leg)
        self._require_current_market(market)
        refusal = self._market_refusal(market)
        if refusal:
            raise TransportError(refusal[1])
        if market.market_type != MARKET_PERP or mode not in ("cross", "isolated") or type(leverage) is not int or leverage < 1:
            raise TransportError("invalid Lighter margin settings")
        fraction = 10000 // leverage
        if fraction < _integer(market.min_initial_margin_fraction, "minimum margin", minimum=1):
            raise TransportError("requested Lighter leverage exceeds the market maximum")
        wire_mode = int(mode == "isolated")

        def applied(row):
            return (row is not None and _integer(row.get("margin_mode"), "margin mode", maximum=1) == wire_mode
                    and _decimal(row.get("initial_margin_fraction"), "margin fraction") * 100 == fraction)

        async with self._nonce():
            if retired(self):
                raise NotSentError("Lighter credential generation was retired")
            if initial and applied(self._margin_row(await self._account(), market)):
                return None
            nonce = await self._next_nonce()
            if not initial:
                row = self._margin_row(await self._account(), market)
                if row is None or _integer(row.get("margin_mode"), "margin mode", maximum=1) != wire_mode:
                    raise TransportError("Lighter margin mode changed before leverage update")
                if applied(row):
                    return None
            self._require_current_market(market)
            if retired(self) or not command_is_current():
                raise NotSentError("Lighter leverage change is no longer admissible")
            kind, info, _ = self._signer.leverage(market_id=market.market_id, fraction=fraction, margin_mode=wire_mode, nonce=nonce)
            reply = await self._request("sendTx", method="POST", data={"tx_type": kind, "tx_info": info}, market=market)
            self._ok(reply)
            for _ in range(5):
                if applied(self._margin_row(await self._account(), market)):
                    return None
                await asyncio.sleep(.2)
        raise TransportError("Lighter did not confirm the requested leverage and margin mode")

    def on_private(self, value: dict) -> None:
        if value.get("type", "").startswith("jsonapi/") and value.get("id") is not None:
            _cache(self._acks, str(value["id"]), value)
        for raw in value.get("txs", []):
            if tx := _executed_transaction(raw):
                self._remember_transaction(tx)
        for field, cache in (("orders", self._orders), ("trades", self._trades)):
            groups = value.get(field)
            if not isinstance(groups, dict):
                continue
            for rows in groups.values():
                if not isinstance(rows, list):
                    continue
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    if field == "orders":
                        try:
                            owner = _integer(row.get("owner_account_index"), "order owner")
                            market_id = _integer(row.get("market_index"), "order market")
                            order_id = row["order_id"]
                            client_index = _integer(row.get("client_order_index"), "client order index")
                            amounts = {name: _decimal(row.get(name), name) for name in (
                                "initial_base_amount", "price", "filled_base_amount", "filled_quote_amount")}
                        except (KeyError, ValueError):
                            continue
                        if owner != self.account_index:
                            raise TransportError("Lighter private order owner mismatch")
                        if not isinstance(order_id, str) or not order_id:
                            continue
                        identity = market_id, order_id
                        filled = amounts["filled_base_amount"]
                        if filled > amounts["initial_base_amount"] or (filled and not amounts["filled_quote_amount"]):
                            continue
                        if previous := cache.get(identity):
                            if previous["filled_base_amount"] > filled or (
                                    previous.get("status") in _TERMINAL and row.get("status") not in _TERMINAL):
                                continue
                        row = row | amounts | {"client_order_index": client_index}
                    else:
                        identity = str(row.get("trade_id_str", row.get("trade_id")))
                    _cache(cache, identity, row)
        self._changed.set()

    def _remember_transaction(self, tx, *, replace_current=True):
        tx_hash = tx["hash"]
        previous = self._txs.get(tx_hash)
        if previous is not None and all(previous[key] == tx[key] for key in ("identity", "order_id", "error")):
            old, new = previous["fills"], tx["fills"]
            old_coverage = old[0] if old is not None else 0
            new_coverage = new[0] if new is not None else 0
            # Prefer the receipt covering more of this order's execution.
            # Take one whole receipt, since composing two lists can double-count fills.
            if new_coverage != old_coverage:
                replace_current = new_coverage > old_coverage
        if previous is None or replace_current:
            _cache(self._txs, tx_hash, tx)

    def _transaction(self, evidence, tx):
        if tx is not None and tx["hash"] == evidence["txHash"] and tx["identity"] == (
                self.account_index, evidence["apiKeyIndex"], evidence["nonce"], evidence["marketId"], evidence["clientIndex"]):
            return tx
        return None

    def _with_trade_fees(self, leg, evidence, result, *, filled_quote=None):
        if result.fees:
            return result
        spot = leg.market == MARKET_SPOT
        # The spot match deducts commission from the asset each side receives.
        base_fee = spot and not evidence["isAsk"]
        currency = (leg.base_asset if base_fee else leg.quote_asset) if spot else self.venue.quote_asset
        if not result.filled:
            return replace(result, fees=(ExecutionFee(currency, 0),))
        side, other_side = ("ask", "bid") if evidence["isAsk"] else ("bid", "ask")
        total, quote, amount = Decimal(0), Decimal(0), Decimal(0)
        for trade in self._trades.values():
            if (trade.get("market_id") != evidence["marketId"]
                    or trade.get(f"{side}_account_id") != self.account_index):
                continue
            # A subsequent match can carry a different transaction hash.
            if str(trade.get(f"{side}_id_str") or trade.get(f"{side}_id")) != result.exchange_order_id:
                continue
            if trade.get(f"{other_side}_account_id") == self.account_index or type(trade.get("is_maker_ask")) is not bool:
                return result
            maker = evidence["isAsk"] == trade["is_maker_ask"]
            raw_ticks = trade.get("maker_fee" if maker else "taker_fee")
            if raw_ticks is None:
                return result
            try:
                ticks = _integer(raw_ticks, "execution fee ticks", maximum=49999)
                size = _decimal(trade.get("size"), "trade quantity")
                notional = (size * _decimal(trade.get("price"), "trade price") if spot
                            else _decimal(trade.get("usd_amount"), "trade notional"))
                total += size
                quote += notional
                amount += (size if base_fee else notional) * ticks / 1000000
            except (ValueError, TypeError):
                return result
        if total != _decimal(result.filled_qty, "filled quantity"):
            return result
        # The saved terminal receipt stores the same normalized average as
        # _result. Fresh order evidence still supplies an exact quote total.
        if (quote != filled_quote if filled_quote is not None else float(quote / total) != result.avg_price):
            return result
        return replace(result, fees=(ExecutionFee(currency, float(amount)),))

    def _result(self, leg, requested, client_order_id, evidence):
        receipt = self._transaction(evidence, self._txs.get(evidence["txHash"]))
        if receipt is None:
            return None
        error, order_id = receipt["error"], receipt["order_id"]
        if order_id is None:
            message = str(error.get("message", ""))[:200]
            return ExecutionResult.rejected(_classify(error.get("code"), message),
                f"Lighter {error.get('code')}: {message}", client_order_id)
        order = self._orders.get((evidence["marketId"], order_id))
        if (order is None or order.get("client_order_index") != evidence["clientIndex"]
                or order.get("is_ask") is not evidence["isAsk"]
                or order.get("reduce_only") is not evidence["reduceOnly"]
                or order["initial_base_amount"] != Decimal(evidence["quantity"])
                or order["price"] != Decimal(evidence["price"])):
            return None
        filled, quote = order["filled_base_amount"], order["filled_quote_amount"]
        terminal = order.get("status") in _TERMINAL
        reason = None
        if terminal and not filled:
            if error:
                message = str(error.get("message", ""))[:200]
                return ExecutionResult.rejected(_classify(error.get("code"), message), message, client_order_id)
            refusal = {
                "canceled-reduce-only": RejectClass.NO_POSITION,
                "canceled-invalid-balance": RejectClass.INSUFFICIENT_FUNDS,
                "canceled-too-much-slippage": RejectClass.PRICE_LIMIT,
                "canceled-position-not-allowed": RejectClass.OTHER,
                "canceled-margin-not-allowed": RejectClass.OTHER,
            }.get(order.get("status"))
            if refusal is not None:
                return ExecutionResult.rejected(refusal, "Lighter " + order["status"], client_order_id)
            reason = {"canceled": "cancelled", "canceled-expired": "expired",
                      "canceled-not-enough-liquidity": "ioc_no_match"}.get(order["status"])
        filled_at = None
        if filled:
            # Missing timing cannot erase independently proven fills.
            with suppress(ValueError, TypeError):
                filled_at = _integer(order.get("transaction_time"), "execution timestamp", minimum=1000) // 1000
        result = ExecutionResult(float(filled), float(quote / filled) if filled else None,
            requested_qty=requested, client_order_id=client_order_id, exchange_order_id=order_id,
            unknown=not terminal, filled_at_ms=filled_at, reject_reason=reason)
        result = self._with_trade_fees(leg, evidence, result, filled_quote=quote)
        if leg.market == MARKET_PERP and terminal and filled and not result.fees and receipt["fills"] is not None:
            size_ratio, quote_ratio, zero_fee = receipt["fills"]
            quantity, price = exact(evidence["quantity"]), exact(evidence["price"])
            if zero_fee and filled == quantity * size_ratio and quote == quantity * price * quote_ratio:
                return replace(result, fees=(ExecutionFee(self.venue.quote_asset, 0),))
        return result

    @staticmethod
    def _unknown(requested, client_order_id, reason):
        return ExecutionResult(0, None, requested_qty=requested, client_order_id=client_order_id,
                               unknown=True, reject_reason=reason)

    async def _lookup(self, leg, requested, client_order_id, evidence, *, settled=None):
        fee_only = settled is not None
        receipt_fees = fee_only and leg.market == MARKET_PERP

        def observed():
            if not fee_only:
                with suppress(ValueError, KeyError, TypeError):
                    return self._result(leg, requested, client_order_id, evidence)
                return None
            if receipt_fees and not settled.fees:
                proved = self.cached_order_result(leg, requested, client_order_id)
                if (proved is not None and proved.fees and proved.exchange_order_id == settled.exchange_order_id
                        and proved.filled_qty == settled.filled_qty and proved.avg_price == settled.avg_price):
                    return replace(settled, fees=proved.fees)
            return self._with_trade_fees(leg, evidence, settled)

        def needs_receipt(result):
            return result is None or result.unknown or (receipt_fees and result.filled and not result.fees)

        known = observed()
        if needs_receipt(known):
            tx_hash = evidence["txHash"]
            before_read = self._txs.get(tx_hash)
            if fee_only or self._transaction(evidence, before_read) is None:
                with suppress(TransportError, ValueError, KeyError, TypeError):
                    reply = await self._request("tx", {"by": "hash", "value": tx_hash})
                    if reply.status == 200 and isinstance(reply.body, dict) and reply.body.get("code") == 200:
                        tx = _executed_transaction(reply.body)
                        if self._transaction(evidence, tx) is not None:
                            self._remember_transaction(tx, replace_current=self._txs.get(tx_hash) is before_read)
                if (current := observed()) is not None:
                    known = preserve_execution_evidence(known, current)
            if needs_receipt(known) and (not fee_only or (
                    self._transaction(evidence, self._txs.get(tx_hash)) is not None
                    and self.cached_order_result(leg, requested, client_order_id) is None)):
                with suppress(TransportError, ValueError, KeyError, TypeError):
                    reply = self._ok(await self._request("accountOrders", {
                        "account_index": self.account_index, "client_order_indexes": str(evidence["clientIndex"])}))
                    self.on_private({"orders": {str(evidence["marketId"]): reply.get("orders", [])}})
                if (current := observed()) is not None:
                    known = preserve_execution_evidence(known, current)
        try:
            if known is not None and known.filled and not known.fees:
                params = {"account_index": self.account_index, "market_id": evidence["marketId"],
                          "order_index_str": known.exchange_order_id, "sort_by": "timestamp", "sort_dir": "desc"}
                page_size = 100
                for offset in range(0, _HISTORY_LIMIT, page_size):
                    params["limit"] = min(page_size, _HISTORY_LIMIT - offset)
                    body = self._ok(await self._request("trades", params))
                    self.on_private({"trades": {str(evidence["marketId"]): body["trades"]}})
                    current = observed()
                    if current is not None:
                        known = preserve_execution_evidence(known, current)
                    cursor = body.get("next_cursor")
                    if known.fees or not isinstance(cursor, str) or not cursor or cursor == params.get("cursor"):
                        break
                    params["cursor"] = cursor
        except (TransportError, ValueError, KeyError, TypeError):
            # A failed metadata read never erases a proven cumulative fill.
            pass
        return known or self._unknown(requested, client_order_id, "Lighter execution evidence is unavailable")

    @staticmethod
    def _spot_inventory_fits(balance, quantity):
        return Decimal(quantity) <= _decimal(balance.available_qty, "available spot balance")

    async def _order_inputs(self, leg, side, qty, planned_price, client_order_id, reduce_only):
        try:
            market = await self._market(leg)
            self._require_current_market(market, reducing=reduce_only)
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            return ExecutionResult.rejected(exc.reject_class or RejectClass.ROUTE_UNAVAILABLE,
                                            "Lighter instrument metadata is unavailable", client_order_id)
        venue_reduce_only = reduce_only and market.market_type == MARKET_PERP
        blocked = self._market_refusal(market, reduce_only=venue_reduce_only)
        if blocked:
            return ExecutionResult.rejected(*blocked, client_order_id)
        quantity, price, rejection = prepare_order(self._instrument(market), side, qty, planned_price,
                                                   client_order_id, reduce_only=venue_reduce_only)
        if rejection is not None:
            return rejection
        amount, limit = Decimal(quantity), Decimal(price)
        try:
            base_units = _integer(amount * 10 ** market.size_decimals, "integer size", minimum=1, maximum=(1 << 48) - 1)
        except ValueError:
            return ExecutionResult.rejected(RejectClass.SIZE_INVALID, "Lighter order size is outside the wire range", client_order_id)
        try:
            price_units = _integer(limit * 10 ** market.price_decimals, "integer price", minimum=1, maximum=(1 << 32) - 1)
        except ValueError:
            return ExecutionResult.rejected(RejectClass.PRICE_LIMIT, "Lighter order price is outside the wire range", client_order_id)
        if amount * limit > market.order_quote_limit:
            return ExecutionResult.rejected(RejectClass.SIZE_INVALID, "Lighter order exceeds market quote limit", client_order_id)
        feed = self.__dict__.get("_private_feeds", {}).get("account")
        if (market.market_type == MARKET_SPOT and side == "sell" and feed is not None and feed.usable(leg)
                and not self._spot_inventory_fits(feed.position(leg), quantity)):
            return ExecutionResult.rejected(RejectClass.INSUFFICIENT_FUNDS, "insufficient Lighter spot balance", client_order_id)
        return market, quantity, price, base_units, price_units

    async def prepare_submission(self, leg, side, qty, planned_price, *, client_order_id, reduce_only, margin=None):
        if self.require_market_restriction or self._owner is None:
            await self._terms(protection=reduce_only and protective_dispatch())
        prepared = await self._order_inputs(leg, side, qty, planned_price, client_order_id, reduce_only)
        if isinstance(prepared, ExecutionResult):
            return prepared
        return partial(self._submit_order, leg, side, qty, planned_price, client_order_id, reduce_only, prepared=prepared)

    async def place_order(self, leg, side, qty, planned_price, client_order_id=None,
                          reduce_only=False, slippage_pct=None, margin=None, *, submission=None):
        if submission is not None:
            return await submission()
        return await self._submit_order(leg, side, qty, planned_price, client_order_id, reduce_only)

    async def _submit_order(self, leg, side, qty, planned_price, client_order_id, reduce_only, *, prepared=None):
        submitted = False
        observed = None
        try:
            protective = reduce_only and protective_dispatch()
            await self._terms(protection=protective)
            cap = expected_fee_pct()
            if cap is None and not protective:
                raise NotSentError("Lighter order has no confirmed fee estimate", reject_class=RejectClass.PERMISSION)
            if prepared is None:
                prepared = await self._order_inputs(leg, side, qty, planned_price, client_order_id, reduce_only)
                if isinstance(prepared, ExecutionResult):
                    return prepared
            market, quantity, price, base_units, price_units = prepared
            spot = market.market_type == MARKET_SPOT
            spot_sale = spot and side == "sell"
            venue_reduce_only = reduce_only and not spot
            client_index = _integer(execution_attempt_id(), "execution attempt index", minimum=1, maximum=(1 << 48) - 1)
            feed = self.__dict__.get("_private_feeds", {}).get("account")
            close_balance = None
            close_balance_token = None

            def position_ready():
                if feed is None:
                    return False
                if (failure := feed.failure(leg)) is not None and failure.reject_class is RejectClass.POSITION_MODE:
                    raise NotSentError(str(failure), reject_class=RejectClass.POSITION_MODE)
                if feed.requires_position_read(leg):
                    raise NotSentError("Lighter market listing needs a fresh position", reject_class=RejectClass.POSITION_PENDING)
                return feed.usable(leg)

            def check_spot_sale(ready):
                balance = feed.position(leg) if ready else close_balance
                if balance is None:
                    raise NotSentError("Lighter spot balance is not synchronized", reject_class=RejectClass.POSITION_STREAM)
                if not ready and feed is not None and feed.read_token(leg) != close_balance_token:
                    raise NotSentError("Lighter spot balance changed during preparation", reject_class=RejectClass.POSITION_PENDING)
                if not self._spot_inventory_fits(balance, quantity):
                    raise NotSentError("insufficient Lighter spot balance", reject_class=RejectClass.INSUFFICIENT_FUNDS)

            def send_socket():
                if not command_is_current() or retired(self):
                    raise NotSentError("Lighter execution is no longer current")
                self._require_current_market(market, reducing=reduce_only)
                if not protective:
                    if self._clock() - self._limits_at >= _LIMITS_TTL_SEC:
                        raise NotSentError("Lighter fee estimate expired before dispatch")
                    fee = self._limits["current_taker_fee_tick"] / 10000 if market.is_taker_fee_enabled else 0
                    if fee > cap:
                        raise NotSentError("Lighter fee changed before dispatch", reject_class=RejectClass.FEE_CHANGED)
                ready = position_ready()
                ws = feed.ws if feed is not None and feed.connected else None
                if not reduce_only and (not ready or ws is None):
                    raise NotSentError("Lighter private position is not synchronized", reject_class=RejectClass.POSITION_STREAM)
                if spot_sale:
                    check_spot_sale(ready)
                return ws

            async with self._nonce():
                self._require_current_market(market, reducing=reduce_only)
                ready = position_ready()
                if spot_sale:
                    if reduce_only and not ready:
                        read = feed.read if feed is not None else self.position_snapshot
                        close_balance = await read(leg)
                        if feed is not None:
                            close_balance_token = feed.read_token(leg)
                            ready = position_ready()
                    check_spot_sale(ready)
                nonce = await self._next_nonce()
                self._require_current_market(market, reducing=reduce_only)
                kind, info, tx_hash = self._signer.order(market_id=market.market_id, client_index=client_index,
                    base_amount=base_units, price=price_units, is_ask=side == "sell", reduce_only=venue_reduce_only, nonce=nonce)
                wire = _object(info)
                evidence = {"accountIndex": self.account_index, "apiKeyIndex": self.api_key_index,
                    "marketId": market.market_id, "marketType": market.market_type,
                    "symbol": canonical_symbol(market.market_type, market.symbol),
                    "clientIndex": client_index, "nonce": nonce,
                    "txHash": tx_hash.removeprefix("0x"), "expiry": wire["ExpiredAt"],
                    "quantity": quantity, "price": price, "isAsk": side == "sell", "reduceOnly": venue_reduce_only}
                url = self._base + "/api/v1/sendTx"
                await checkpoint_dispatch(evidence)
                ws = send_socket()
                if ws is None:
                    headers = {"Authorization": self.auth_token(), "Content-Type": "application/x-www-form-urlencoded"}
                    payload = urlencode({"tx_type": kind, "tx_info": info})
                else:
                    payload = json.dumps({"type": "jsonapi/sendtx", "data": {
                        "id": evidence["txHash"], "tx_type": kind, "tx_info": wire}}, separators=(",", ":"))
                # Charge the same send policy for HTTP/WS only after local
                # gates succeed, so a refused checkpoint/fee/stream does not
                # consume the owner's finite volume quota.
                await submit_request(self._rest._admit, "POST", url, body={"tx_type": kind})
                if send_socket() is not ws:
                    raise NotSentError("Lighter private stream changed before dispatch", reject_class=RejectClass.POSITION_STREAM)
                if ws is None:
                    try:
                        submitted = True
                        reply = await self._rest._request("POST", url, headers, payload)
                    except NotSentError as exc:
                        return exc.refusal(client_order_id)
                    ack = reply.body
                    status = reply.status
                else:
                    submitted = True
                    sent_at = time.perf_counter()
                    await ws.send(payload)
                    record_timing("venue_ws_send", sent_at, exchange=self.exchange, client_order_id=client_order_id)
                    ack, status = None, 200
                # Capture any already received fill before lock cleanup can
                # fail; a DB-session error cannot erase that venue evidence.
                observed = self._result(leg, qty, client_order_id, evidence)
            # The committed in-flight attempt now excludes this key. Waiting
            # for venue evidence does not need a PostgreSQL connection or lock.
            deadline = self._clock() + self._timeout
            if ws is None:
                # HTTP protection has no stream to wake this waiter. Use
                # the venue's predicted execution time, then look up the
                # same transaction instead of waiting the full WS budget.
                predicted = ack.get("predicted_execution_time_ms") if isinstance(ack, dict) else None
                delay = max(0.0, predicted / 1000 - time.time()) if type(predicted) is int else 0.0
                deadline = min(deadline, self._clock() + delay)
            while True:
                self._changed.clear()
                if ws is not None and evidence["txHash"] in self._acks:
                    ack = self._acks.pop(evidence["txHash"])
                    self._meter.observe("POST", url, HttpResult(200, ack))
                    ws = None  # ACK is consumed exactly once; order still awaits evidence
                result = self._result(leg, qty, client_order_id, evidence)
                if result is not None:
                    observed = preserve_execution_evidence(observed, result)
                if isinstance(ack, dict) and ack.get("code") != 200:
                    if status < 500 and ack.get("code") is not None:
                        message = str(ack.get("message", ""))[:200]
                        refused = ExecutionResult.rejected(_classify(ack.get("code"), message, status), message, client_order_id)
                        return preserve_execution_evidence(observed, refused)
                terminal = observed is not None and not observed.unknown
                if terminal:
                    return observed
                remaining = deadline - self._clock()
                if remaining <= 0:
                    break
                try:
                    await asyncio.wait_for(self._changed.wait(), remaining)
                except TimeoutError:
                    continue
            return preserve_execution_evidence(observed, await self._lookup(leg, qty, client_order_id, evidence))
        except NotSentError as exc:
            if submitted:
                return preserve_execution_evidence(observed, self._unknown(qty, client_order_id, "Lighter recovery read could not be sent"))
            return exc.refusal(client_order_id)
        except asyncio.CancelledError:
            raise
        except TransportError as exc:
            if submitted:
                return preserve_execution_evidence(observed, self._unknown(qty, client_order_id, "Lighter outcome requires reconciliation"))
            return ExecutionResult.rejected(exc.reject_class or RejectClass.ROUTE_UNAVAILABLE,
                "Lighter pre-dispatch request failed", client_order_id)
        except Exception:
            # Before checkpoint there cannot have been an order. Afterwards
            # Guard resolves the same durable identity, never a new send.
            if not submitted:
                return ExecutionResult.rejected(RejectClass.ROUTE_UNAVAILABLE,
                    "Lighter pre-dispatch data unavailable", client_order_id)
            return preserve_execution_evidence(observed, self._unknown(qty, client_order_id, "Lighter outcome requires reconciliation"))

    def _recovery_identity_matches(self, leg, evidence):
        return (evidence is not None and evidence.get("accountIndex") == self.account_index
                and leg.exchange == self.exchange and leg.market in self.venue.markets
                # Journals preceding spot could only record perpetual orders.
                and evidence.get("marketType", MARKET_PERP) == leg.market
                and evidence.get("symbol") == canonical_symbol(leg.market, leg.raw_symbol))

    def cached_order_result(self, leg, requested, client_order_id, **_fingerprint):
        """Reuse proved account events under the original durable dispatch."""
        evidence = dispatch_details()
        if not self._recovery_identity_matches(leg, evidence):
            return None
        try:
            result = self._result(leg, requested, client_order_id, evidence)
        except (ValueError, KeyError, TypeError):
            return None
        return result if result is not None and not result.unknown else None

    async def reconcile_order(self, leg, requested_qty, client_order_id, **fingerprint):
        evidence = dispatch_details()
        if evidence is None:
            # Another process may still be signing this dispatching attempt.
            # Absence of a checkpoint alone never proves a zero execution.
            return self._unknown(requested_qty, client_order_id, "Lighter dispatch identity missing")
        if not self._recovery_identity_matches(leg, evidence):
            return self._unknown(requested_qty, client_order_id, "Lighter recovery identity mismatch")
        try:
            # Historical execution uses the committed market identity and
            # decimal quantities. Delisting or a metadata outage must not
            # block proof of an order already submitted to that market.
            return await self._lookup(leg, requested_qty, client_order_id, evidence)
        except (TransportError, ValueError, KeyError, TypeError):
            return self._unknown(requested_qty, client_order_id, "Lighter reconciliation unavailable")

    async def execution_fees(self, leg, result, **fingerprint):
        evidence = dispatch_details()
        if not self._recovery_identity_matches(leg, evidence) or result.unknown or not result.exchange_order_id:
            return self._unknown(result.requested_qty, result.client_order_id, "Lighter commission identity missing")
        return await self._lookup(leg, result.requested_qty, result.client_order_id, evidence, settled=result)

    async def close(self):
        self._closed = True
        self._changed.set()
        await self._rest.close()
