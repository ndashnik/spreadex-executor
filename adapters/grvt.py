"""GRVT USDT perpetuals. Full REST, EIP-712 orders and account stream decoding."""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
import secrets
import time
from dataclasses import replace
from decimal import Decimal
from functools import partial

from executor.adapters.credentials import API_KEY, MARGIN_MODES
from executor.adapters.dispatch import (
    checkpoint_dispatch,
    checkpoint_order,
    dispatch_details,
    execution_attempt_id,
    history_start_ms,
    note_interrupted_order,
    submit_request,
)
from executor.adapters.private import placement_feed, placement_order, private_order_result, tracked_private_order
from executor.adapters.quant import (
    confirmed_fees,
    entry_validator,
    fills_cover_quantity,
    minimum_order_qty,
    parse_nonnegative_quantity,
    parse_position_leverage,
    prepare_order,
    snap,
)
from executor.adapters.rest import (
    REQUEST_LIFETIME_SEC,
    NotSentError,
    RestClient,
    TransportError,
)
from executor.adapters.verification import (
    CredentialPolicyViolation,
    CredentialVerificationError,
    CredentialVerificationUnavailable,
)
from executor.capacity import exact
from executor.command import command_deadline
from executor.execution import (
    SETUP_ERROR_MARGIN_MODE_UNAVAILABLE,
    ExecutionFee,
    ExecutionResult,
    InstrumentMeta,
    PositionSnapshot,
    RejectClass,
    parse_liquidation_price,
    preserve_execution_evidence,
)
from executor.grvt import MAX_OPEN_ORDERS_EXCEEDED, RATE_LIMIT, array_field, decimal_field, event_ms, orderbook_status
from executor.instructions import PositionLeverage
from executor.instruments import INSTRUMENT_TTL_SEC
from executor.models import MARKET_PERP

# Protocol units and field order from GRVT's signing schemas. The base scale
# belongs to the instrument. Quote prices always use nine decimals.
_MARGIN_TYPES = {"isolated": 1, "cross": 2}
_IOC = "IMMEDIATE_OR_CANCEL"
_JSON = {"Content-Type": "application/json"}


def _fields(**types):
    return [{"name": key, "type": value} for key, value in types.items()]


_ORDER = {
    "Order": _fields(subAccountID="uint64", isMarket="bool", timeInForce="uint8", postOnly="bool",
                     reduceOnly="bool", legs="OrderLeg[]", nonce="uint32", expiration="int64"),
    "OrderLeg": _fields(assetID="uint256", contractSize="uint64", limitPrice="uint64", isBuyingContract="bool"),
}
_MARGIN = {
    "SetSubAccountPositionMarginConfig": _fields(subAccountID="uint64", asset="uint256", marginType="uint8",
                                                 leverage="int32", nonce="uint32", expiration="int64"),
}


def wire_client_id(value: str) -> str:
    """GRVT reserves the upper half of uint64 for API clients. Reproducible after restart."""
    if value.isascii() and value.isdecimal() and 1 << 63 <= int(value) < 1 << 64:
        return value
    digest = hashlib.blake2b(value.encode(), digest_size=8).digest()
    return str(int.from_bytes(digest) | (1 << 63))


def _order_id(value: object) -> str | None:
    # A PENDING create can echo 0x00 before the matching engine assigns an ID.
    # Binding that sentinel breaks both client-ID lookup and subsequent stream fills.
    if not isinstance(value, str) or not value or re.fullmatch(r"(?:0[xX])?0+", value):
        return None
    return value


def _scaled(value, decimals, bits=64):
    scaled = Decimal(value).scaleb(decimals)
    if not 0 < scaled < 1 << bits or scaled != scaled.to_integral_value():
        raise ValueError("GRVT value outside signing grid")
    return int(scaled)


class GrvtRest(RestClient):
    def __init__(self, network, credentials, send, meter):
        from eth_account import Account

        super().__init__(send, meter)
        self.network = network
        self._api_key = credentials.require("apiKey")
        self.account = credentials.require("subAccountId")
        if not re.fullmatch("[1-9][0-9]{0,19}", self.account) or int(self.account) >= 1 << 64:
            raise ValueError("invalid GRVT trading account ID")
        try:
            self._signer = Account.from_key(credentials.require("signerPrivateKey"))
        except (TypeError, ValueError, OverflowError):
            raise ValueError("invalid GRVT API signing key") from None
        self.signer = self._signer.address.lower()
        if credentials.require("signerAddress").lower() != self.signer:
            raise ValueError("GRVT signing key does not match API signer address")
        self._lock = asyncio.Lock()
        self.headers = None
        self._expires = 0.0
        self._owner = None

    @property
    def session_valid(self):
        return self.headers is not None and time.monotonic() < self._expires

    async def session(self):
        async with self._lock:
            if self.session_valid:
                return self.headers
            url = f"https://edge.{self.network.domain}/auth/api_key/login"
            await self._admit("POST", url)
            reply = await self._request("POST", url, _JSON, json.dumps({"api_key": self._api_key}),
                                        requires_authority=False)
            status, body = reply
            if status in (401, 403):
                raise CredentialVerificationError("credential_check_failed")
            if status != 200 or not isinstance(body, dict) or body.get("status") != "success":
                raise CredentialVerificationUnavailable("GRVT login unavailable", status_code=status)
            owner = body.get("funding_account_address")
            if (body.get("sub_account_id") != self.account or not isinstance(owner, str)
                    or not re.fullmatch("0x[0-9a-fA-F]{40}", owner)
                    or self._owner and self._owner != owner.lower()):
                raise CredentialPolicyViolation("credential_check_failed")
            if owner.lower() == self.signer:
                raise CredentialPolicyViolation("withdrawal_permission_enabled")
            headers = reply.session_headers
            if (not headers or not headers.get("X-Grvt-Account-Id")
                    or not re.fullmatch("gravity=.+", headers.get("Cookie", "")) or reply.session_ttl_sec == 0):
                raise CredentialVerificationUnavailable("GRVT login missing session headers")
            self._owner = owner.lower()
            self._meter.bind_owner(self._owner)
            self.headers = headers
            # Same renewal point and unspecified lifetime as the GRVT SDK.
            self._expires = time.monotonic() + 0.8 * (reply.session_ttl_sec or 3600)
            return headers

    def signing_identity(self):
        ttl = REQUEST_LIFETIME_SEC
        if (deadline := command_deadline()) is not None:
            ttl = min(ttl, deadline - time.monotonic())
        if ttl <= 0:
            raise NotSentError("GRVT command expired")
        expiration = time.time_ns() + int(ttl * 1_000_000_000)
        return {"signer": self.signer, "nonce": secrets.randbits(32),
                "expiration": str(expiration), "chain_id": str(self.network.chain_id)}

    def signature(self, types, fields, identity):
        from eth_account.messages import encode_typed_data

        domain = {"name": "GRVT Exchange", "version": "0", "chainId": self.network.chain_id}
        message = dict(fields, subAccountID=int(self.account), nonce=identity["nonce"],
                       expiration=int(identity["expiration"]))
        signed = self._signer.sign_message(encode_typed_data(domain, types, message))
        return {**identity, "r": f"0x{signed.r:064x}", "s": f"0x{signed.s:064x}", "v": signed.v}

    async def request(self, endpoint, params, *, typed=None, identity=None):
        # Orders already have a session. Login must never claim a paired placement slot.
        placement = endpoint == "create_order"
        headers = self.headers if placement else await self.session()
        url = f"https://trades.{self.network.domain}/full/v1/{endpoint}"
        payload = {"sub_account_id": self.account, **params}
        body = {"order": payload} if placement else payload
        await self._admit("POST", url, body=body)
        if typed is not None:
            payload["signature"] = self.signature(*typed, identity or self.signing_identity())
        reply = await self._request("POST", url, {**_JSON, **headers}, json.dumps(body),
                                    requires_authority=typed is not None, budget_body=body)
        if reply.status == 401 and headers is self.headers:
            self.headers = None
        return reply

    async def read(self, endpoint, params=None, *, field="result", typed=None):
        status, body = await self.request(endpoint, params or {}, typed=typed)
        if status != 200 or not isinstance(body, dict) or body.get("code") or field not in body:
            reject = RejectClass.RATE_LIMIT if status == 429 else _REFUSALS.get(_error_code(status, body))
            raise TransportError(f"GRVT {endpoint} failed: HTTP {status}", reject_class=reject)
        return body


# The same refusal can arrive as a numeric 4xx code or a named order state.
# Duplicate ID (2012), server errors and unknown codes still require a lookup.
_REFUSALS: dict[int | str, RejectClass] = {
    **dict.fromkeys((1000, 1001, 1008, 1012, 1400, *range(2000, 2008), 2148,
                     "NO_TRADE_PERMISSION", "UNAUTHORISED", "SESSION_KEY_EXPIRED", "SUB_ACCOUNT_NOT_FOUND",
                     "INVALID_CHAIN_ID", "VAULT_NON_QUOTE_INVESTMENT_CURRENCY"), RejectClass.PERMISSION),
    **dict.fromkeys((2060, 2061, 7303, "INSTRUMENT_DEACTIVATED", "INSTRUMENT_INVALID", "SESSION_CLOSED"),
                    RejectClass.VENUE_UNAVAILABLE),
    **dict.fromkeys((2080, "BELOW_MARGIN", "BELOW_MARGIN_WITH_PENALTY_DEVIATION", "INSUFFICIENT_BALANCE",
                     "BORROW_LIMIT_EXCEEDED_AFTER_TRADE"), RejectClass.INSUFFICIENT_FUNDS),
    **dict.fromkeys((2081, 2083, "EXCEED_MAX_POSITION_SIZE"), RejectClass.POSITION_LIMIT),
    **dict.fromkeys((2400, 2401, 2402, "FAIL_REDUCE_ONLY", "REDUCE_ONLY_LIMIT"), RejectClass.NO_POSITION),
    **dict.fromkeys((2064, "TRADE_PRICE_WORSE_THAN_BANKRUPTCY_PRICE"), RejectClass.PRICE_LIMIT),
    **dict.fromkeys((2062, 2066, 2067), RejectClass.SIZE_LIMIT),
    **dict.fromkeys((2091, 7304), RejectClass.SYMBOL_REDUCE_ONLY),
    **dict.fromkeys((1003, 2082, 2084, MAX_OPEN_ORDERS_EXCEEDED), RejectClass.OTHER),
    RATE_LIMIT: RejectClass.RATE_LIMIT,
    2065: RejectClass.SIZE_INVALID,
}


def _error_code(status, body):
    code = body.get("code") if isinstance(body, dict) else None
    return code if 400 <= status < 500 and type(code) is int else None


def position(row):
    qty = float(decimal_field(row, "size"))
    entry = parse_nonnegative_quantity(row["entry_price"])
    stamp = event_ms(row)
    mode = row["margin_type"].lower()
    if not math.isfinite(qty) or (qty and not entry) or not stamp or mode not in MARGIN_MODES:
        raise ValueError("invalid GRVT position")
    return PositionSnapshot(qty, entry if qty else None, source_time_ms=stamp,
                            margin_mode=mode if qty else None,
                            liquidation_price=parse_liquidation_price(row.get("est_liquidation_price")) if qty else None,
                            liquidation_stamp=stamp if qty else None)


class GrvtAdapter:
    exchange = "grvt"
    execution_mode = "ioc"
    instrument_refresh_interval_sec = INSTRUMENT_TTL_SEC / 2

    def __init__(self, settings, credentials, *, send, meter, catalogs):
        self.rest = GrvtRest(settings.grvt, credentials, send, meter)
        self._catalogs = catalogs

    async def close(self):
        await self.rest.close()

    async def verify_credentials(self):
        try:
            await self._positions()
        except TransportError as exc:
            if exc.reject_class is RejectClass.PERMISSION:
                raise CredentialVerificationError("credential_check_failed") from exc
            raise CredentialVerificationUnavailable("GRVT verification unavailable") from exc
        # Only a Trading Account login names a sub-account. Neither the login
        # nor the matching account summary lists the signer's permissions.
        return {"remoteAccountId": self.rest.account, "markets": [MARKET_PERP],
                "credentialType": API_KEY, "withdrawalDisabled": None}

    async def _positions(self):
        row = (await self.rest.read("account_summary"))["result"]
        positions = array_field(row, "positions")
        if (positions is None or row.get("sub_account_id") != self.rest.account or not (stamp := event_ms(row))
                or any(not isinstance(p, dict) or p.get("sub_account_id") != self.rest.account
                       or not isinstance(p.get("instrument"), str) or not p["instrument"] for p in positions)):
            raise TransportError("invalid GRVT account summary")
        return positions, stamp

    async def position_snapshot(self, leg):
        positions, stamp = await self._positions()
        try:
            matches = [p for p in positions if p["instrument"] == leg.raw_symbol]
            if not matches:
                return PositionSnapshot(0, None, source_time_ms=stamp)
            item, = matches
            return position(item)
        except (AttributeError, TypeError, KeyError, ValueError) as exc:
            raise TransportError("invalid GRVT position") from exc

    async def available_funds(self, leg):
        return (await self.rest.read("account_summary"))["result"]["available_balance"]

    async def _instrument(self, leg, *, opening=False):
        try:
            row = await self._catalogs.row(leg)
        except (RuntimeError, ValueError) as exc:
            raise TransportError("GRVT instrument metadata unavailable") from exc
        return self._rules(leg, row, opening=opening)

    @staticmethod
    def _rules(leg, row, *, opening):
        try:
            status = orderbook_status(row)
            if (status is None or leg.market != MARKET_PERP or row["kind"] != "PERPETUAL" or row["quote"] != "USDT"
                    or row["instrument"] != leg.raw_symbol
                    or leg.raw_symbol != f'{row["base"]}_{row["quote"]}_Perp'):
                raise TransportError("GRVT market unavailable", reject_class=RejectClass.VENUE_UNAVAILABLE)
            if opening and status == "REDUCE_ONLY":
                raise TransportError("GRVT market permits reductions only", reject_class=RejectClass.SYMBOL_REDUCE_ONLY)
            decimals = row["base_decimals"]
            if type(decimals) is not int or not 0 <= decimals <= 18:
                raise ValueError
            asset = int(row["instrument_hash"], 16)
            if not 0 < asset < (1 << 256):
                raise ValueError
            step = float(decimal_field(row, "min_size"))
            tick = float(decimal_field(row, "tick_size"))
            minimum = float(decimal_field(row, "min_notional"))
            meta = InstrumentMeta(tick, step, step, minimum, None, None,
                                  min_notional_reduce_only="full_close", full_close_qty_step=10.0 ** -decimals,
                                  base_asset=row["base"], quote_asset=row["quote"])
            return meta, asset, decimals
        except (KeyError, TypeError, ValueError) as exc:
            raise TransportError("GRVT instrument metadata unavailable") from exc

    async def instrument(self, leg):
        return (await self._instrument(leg))[0]

    async def refresh_instruments(self, legs):
        await self._catalogs.refresh(legs)

    async def opening_instrument(self, leg):
        return (await self._instrument(leg, opening=True))[0]

    async def read_margin(self, leg):
        rows = (await self.rest.read("get_all_initial_leverage", field="results"))["results"]
        try:
            row, = (r for r in rows if r["instrument"] == leg.raw_symbol)
            mode = row["margin_type"].lower()
            if mode not in MARGIN_MODES:
                raise ValueError
            return PositionLeverage(mode, parse_position_leverage(row["leverage"]))
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            raise TransportError("GRVT margin configuration unavailable") from exc

    async def set_leverage(self, leg, leverage, *, mode):
        _, asset, _ = await self._instrument(leg)
        params = {"instrument": leg.raw_symbol, "leverage": str(leverage), "margin_type": mode.upper()}
        fields = {"asset": asset, "marginType": _MARGIN_TYPES[mode], "leverage": _scaled(str(leverage), 6, 31)}
        reply = await self.rest.read("set_position_config", params, field="ack", typed=(_MARGIN, fields))
        if reply["ack"] is not True:
            raise TransportError("GRVT margin change refused")

    async def prepare_leg(self, leg, margin_mode, leverage):
        if margin_mode is None:
            return None
        if margin_mode not in _MARGIN_TYPES or not leverage:
            return f"{SETUP_ERROR_MARGIN_MODE_UNAVAILABLE}: GRVT requires margin mode and leverage"
        target = PositionLeverage(margin_mode, leverage)
        if await self.read_margin(leg) != target:
            await self.set_leverage(leg, leverage, mode=margin_mode)
            if await self.read_margin(leg) != target:
                return "GRVT margin configuration not confirmed"
        return None

    async def prepare_submission(self, leg, side, qty, planned_price, *, client_order_id, reduce_only, margin=None):
        if not client_order_id or side not in ("buy", "sell"):
            raise ValueError("GRVT requires a client ID and side")
        try:
            meta, asset, decimals = await self._instrument(leg, opening=not reduce_only)
            buying = side == "buy"
            position_qty = None
            if reduce_only and qty > 0 and (
                snap(qty, meta.qty_step) != qty or qty < minimum_order_qty(meta, side, planned_price, reduce_only=True)
            ):
                # A waiver of either rule needs an exact live balance on the reducing side.
                if (not meta.allows_full_close_exemption(qty)
                        or (await self.position_snapshot(leg)).signed_qty != (-qty if buying else qty)):
                    return ExecutionResult.rejected(
                        RejectClass.SIZE_LIMIT, "GRVT order requires an exact position close", client_order_id,
                    )
                position_qty = qty
            size, price, refusal = prepare_order(meta, side, qty, planned_price, client_order_id,
                                                 reduce_only=reduce_only, position_qty=position_qty, exact_entry=True)
            if refusal is not None:
                return refusal
            fields = dict(isMarket=False, timeInForce=3, postOnly=False, reduceOnly=reduce_only, legs=[
                dict(assetID=asset, contractSize=_scaled(size, decimals),
                     limitPrice=_scaled(price, 9), isBuyingContract=buying)])
            await self.rest.session()
        except NotSentError as exc:
            return exc.refusal(client_order_id)
        except TransportError as exc:
            return ExecutionResult.rejected(exc.reject_class or RejectClass.ROUTE_UNAVAILABLE, str(exc), client_order_id)
        except CredentialVerificationUnavailable:
            return ExecutionResult.rejected(RejectClass.ROUTE_UNAVAILABLE, "GRVT login unavailable", client_order_id)
        except CredentialVerificationError:
            return ExecutionResult.rejected(RejectClass.PERMISSION, "GRVT login unavailable", client_order_id)
        except ValueError:
            return ExecutionResult.rejected(RejectClass.SIZE_INVALID, "invalid GRVT order grid", client_order_id)
        order = dict(is_market=False, time_in_force=_IOC, post_only=False, reduce_only=reduce_only,
                     legs=[dict(instrument=leg.raw_symbol, size=size, limit_price=price, is_buying_asset=buying)],
                     metadata={"client_order_id": wire_client_id(client_order_id)})
        submit = partial(self._send, leg, client_order_id, side, order, fields)
        if not reduce_only:
            def cached_rules():
                current, asset_id, precision = self._rules(leg, self._catalogs.cached_row(leg), opening=True)
                if (asset_id, precision) != (asset, decimals):
                    raise TransportError("GRVT contract changed before submission", reject_class=RejectClass.QUOTE_CHANGED)
                return current

            submit.validate_opening = entry_validator(meta, cached_rules)
        return submit

    async def place_order(self, leg, side, qty, planned_price, client_order_id=None,
                          reduce_only=False, slippage_pct=None, margin=None, *, submission=None):
        if submission is None:
            submission = await self.prepare_submission(leg, side, qty, planned_price,
                client_order_id=client_order_id, reduce_only=reduce_only, margin=margin)
        if isinstance(submission, ExecutionResult):
            return submission
        return await self._observe(submission(), placement_order(self))

    @staticmethod
    async def _observe(request, tracked):
        """Keep signed stream evidence if the caller stops waiting for REST."""
        try:
            return await request
        except (asyncio.CancelledError, Exception):
            if (tracked is not None and tracked.dispatch is not None and tracked.dispatch == dispatch_details()
                    and (observed := tracked.result) is not None and observed.exchange_order_id):
                note_interrupted_order(replace(observed, unknown=True, reject_class=None))
            raise

    def _order_refusal(self, leg, reason):
        reject = _REFUSALS.get(reason)
        # Stop other prepared entries. The next command reloads the rules without replaying this order.
        if reject in (RejectClass.PRICE_LIMIT, RejectClass.SIZE_INVALID, RejectClass.SIZE_LIMIT,
                      RejectClass.SYMBOL_REDUCE_ONLY, RejectClass.VENUE_UNAVAILABLE):
            self._catalogs.invalidate(leg)
        return reject

    async def _send(self, leg, cid, side, order, fields):
        item = order["legs"][0]
        requested = float(item["size"])
        pending = ExecutionResult(0, None, requested_qty=requested, client_order_id=cid, unknown=True)
        try:
            headers = self.rest.headers
            identity = self.rest.signing_identity()
            evidence = {**identity, "size": item["size"], "price": item["limit_price"],
                        "reduce_only": order["reduce_only"]}

            def validate():
                if not self.rest.session_valid or self.rest.headers is not headers:
                    raise NotSentError("GRVT session expired")
                if time.time_ns() >= int(identity["expiration"]):
                    raise NotSentError("GRVT order expired before dispatch")

            # A failed journal write must stop both legs *before* paired admission.
            # Only the public identity is recorded. Signing still follows admission.
            if execution_attempt_id() is not None:
                await checkpoint_dispatch(evidence)
            validate()
            if tracked := placement_order(self):
                tracked.requested = requested
                tracked.dispatch = evidence
            reply = await submit_request(self.rest.request, "create_order", order,
                                         typed=(_ORDER, fields), identity=identity, validate=validate)
        except NotSentError as exc:
            return exc.refusal(cid)
        except TransportError:
            pass  # A lost reply is a lookup, never another create.
        else:
            code = _error_code(reply.status, reply.body)
            if reject := self._order_refusal(leg, code):
                return ExecutionResult.rejected(reject, f"GRVT error {code}", cid, reply.retry_after_sec)
            if reply.status == 200 and isinstance(reply.body, dict) and not reply.body.get("code"):
                pending = await self._rest_order(leg, pending, reply.body.get("result"), side, evidence)
                if not pending.unknown:
                    return pending
                if pending.exchange_order_id:
                    note_interrupted_order(pending)
                    await checkpoint_order(pending)
        return await self._lookup(leg, pending, side, evidence)

    def order_state(self, leg, pending, order, side, evidence):
        """Verify the signed order. A final cumulative quantity may still need a price."""
        try:
            item, = order["legs"]
            oid = _order_id(order["order_id"])
            signature = order["signature"]
            if (oid is None or pending.exchange_order_id not in (None, oid)
                    or order["sub_account_id"] != self.rest.account
                    or signature["signer"].lower() != evidence["signer"]
                    or any(signature[k] != evidence[k] for k in ("nonce", "expiration", "chain_id"))
                    or order["metadata"]["client_order_id"] != wire_client_id(pending.client_order_id)
                    or order["time_in_force"] != _IOC or order.get("is_market", False) is not False
                    or order.get("post_only", False) is not False
                    or order.get("reduce_only", False) is not evidence["reduce_only"]
                    or item["instrument"] != leg.raw_symbol
                    or side is not None and item["is_buying_asset"] is not (side == "buy")
                    or Decimal(decimal_field(item, "size")) != Decimal(evidence["size"])
                    or Decimal(decimal_field(item, "limit_price")) != Decimal(evidence["price"])):
                return pending
            state = order.get("state") or {}
            if state.get("reject_reason") == "OVERLAPPING_CLIENT_ORDER_ID":
                return pending
            pending = replace(pending, exchange_order_id=oid)
            status, reason = state["status"], state["reject_reason"]
            if not isinstance(reason, str) or reason == "SYSTEM_FAILOVER" or not isinstance(state["traded_size"], list):
                return pending
            amount, = state["traded_size"]
            filled = parse_nonnegative_quantity(amount)
            if filled is None or filled > pending.requested_qty or filled < pending.filled_qty:
                return pending
            prices = state.get("avg_fill_price")
            price = None
            if filled and isinstance(prices, list) and len(prices) == 1:
                price = parse_nonnegative_quantity(prices[0])
            terminal = (status == "FILLED" and filled == pending.requested_qty
                        or status == "CANCELLED" or status == "REJECTED" and not filled)
            reject = None
            if not filled and terminal and (status == "REJECTED" or reason != "IOC_CANCEL"):
                reject = self._order_refusal(leg, reason) or RejectClass.OTHER
            return preserve_execution_evidence(pending, ExecutionResult(
                filled, price or None, requested_qty=pending.requested_qty, client_order_id=pending.client_order_id,
                exchange_order_id=oid, unknown=not terminal,
                reject_class=reject, reject_reason=reason if reject else (
                    "ioc_no_match" if terminal and not filled and reason == "IOC_CANCEL" else None)))
        except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError):
            return pending

    async def _rest_order(self, leg, pending, row, side, evidence, *, created_at_ms=None):
        result = self.order_state(leg, pending, row, side, evidence)
        if result is pending:
            return result
        # Bind every signed reply before accepting a terminal, checkpointing
        # an ID or reading its fills. The stream may have bound it during HTTP.
        feed, tracked = placement_feed(self), placement_order(self)
        if tracked is None:
            feed, tracked = tracked_private_order(self, leg, pending.client_order_id, pending.exchange_order_id, side=side)
        matched = tracked is not None and tracked.dispatch == evidence
        if matched:
            feed.bind_order_id(tracked, result.exchange_order_id)
            if tracked.exchange_id != result.exchange_order_id:
                return preserve_execution_evidence(tracked.result, pending)
        if result.unknown or not result.filled or result.avg_price is not None:
            return result
        if matched and not tracked.needs_read:
            feed.update_order(tracked, filled=result.filled_qty, price=None, terminal=True)
            if not tracked.needs_read and not tracked.result.unknown:
                return preserve_execution_evidence(result, tracked.result)
        unresolved = replace(result, unknown=True)
        if not created_at_ms:
            return unresolved
        # Only journal recovery has a bounded history window. Preserve the
        # signed quantity even if the history read fails or is interrupted.
        note_interrupted_order(unresolved)
        await checkpoint_order(unresolved)
        try:
            priced = await self._fill_details(leg, unresolved, side, created_at_ms, evidence["signer"])
        except (TransportError, CredentialVerificationError, CredentialVerificationUnavailable):
            return unresolved
        return replace(priced, unknown=priced.avg_price is None)

    async def _lookup(self, leg, pending, side, evidence, *, created_at_ms=None):
        # Placement waits on the stream. Recovery only consumes already received evidence.
        observed = await private_order_result(
            self, leg, pending.requested_qty, pending.client_order_id, pending.exchange_order_id, side=side)
        if observed is not None:
            pending = preserve_execution_evidence(pending, observed)
            if not pending.unknown:
                return pending
        params = ({"order_id": pending.exchange_order_id} if pending.exchange_order_id
                  else {"client_order_id": wire_client_id(pending.client_order_id)})
        try:
            reply = await self.rest.read("order", params)
        except (TransportError, CredentialVerificationError, CredentialVerificationUnavailable):
            return pending
        return await self._rest_order(leg, pending, reply["result"], side, evidence, created_at_ms=created_at_ms)

    def _signed_on_this_network(self, details):
        return (details is not None and details.get("chain_id") == str(self.rest.network.chain_id)
                and bool(details.get("signer")))

    async def reconcile_order(self, leg, requested_qty, client_order_id, *, exchange_order_id=None,
                              known_fill=None, side=None, reduce_only=False, created_at_ms=None, **_):
        pending = known_fill or ExecutionResult(0, None)
        oid = _order_id(pending.exchange_order_id) or _order_id(exchange_order_id)
        pending = replace(pending, requested_qty=requested_qty, unknown=True,
                          exchange_order_id=oid, client_order_id=client_order_id)
        details = dispatch_details()
        if not self._signed_on_this_network(details) or details.get("reduce_only") is not reduce_only:
            return pending
        feed, tracked = tracked_private_order(self, leg, client_order_id, oid, side=side)
        lookup = self._lookup(leg, replace(pending, requested_qty=float(details["size"])), side, details,
                              created_at_ms=created_at_ms)
        result = await self._observe(lookup, tracked)
        # As on placement, include partial fills received before or during the REST reads.
        if tracked is None or tracked.dispatch != details:
            return result
        return feed.merge_order_response(tracked, result)

    @staticmethod
    def fees(fills):
        fees = confirmed_fees(fills, amount_field="fee", currency_field="fee_currency", zero_currency="USDT")
        return tuple(ExecutionFee(coin, amount) for coin, amount in fees.items())

    def matches_fill(self, row, leg, cid, side, signer):
        """A fill has no nonce. Check its signer and order references before using it."""
        return (row.get("sub_account_id") == self.rest.account and row.get("instrument") == leg.raw_symbol
                and row.get("client_order_id") == wire_client_id(cid)
                and isinstance(row.get("signer"), str) and row["signer"].lower() == signer
                and (side is None or row.get("is_buyer") is (side == "buy"))
                and _order_id(row.get("order_id")) is not None
                and isinstance(row.get("trade_id"), str) and bool(row["trade_id"]))

    async def execution_fees(self, leg, result, *, side=None, created_at_ms=None, **_):
        if not result.filled or not result.exchange_order_id or not result.client_order_id:
            return result
        details = dispatch_details()
        if self._signed_on_this_network(details):
            signer = details["signer"]
        elif details is None and execution_attempt_id() is None:
            signer = self.rest.signer  # A standalone probe reads its own fill without a journal.
        else:
            return result
        return await self._fill_details(leg, result, side, created_at_ms, signer)

    async def _fill_details(self, leg, result, side, created_at_ms, signer):
        params = {"kind": ["PERPETUAL"], "base": [leg.raw_symbol.rsplit("_", 2)[0]], "quote": ["USDT"]}
        if created_at_ms:
            params["start_time"] = str(history_start_ms(created_at_ms, result.exchange_order_id) * 1_000_000)
        trades, cursors = {}, set()
        while True:
            reply = await self.rest.read("fill_history", params)
            rows = array_field(reply, "result")
            if rows is None:
                raise TransportError("invalid GRVT fill page")
            for row in rows:
                if not isinstance(row, dict) or row.get("order_id") != result.exchange_order_id:
                    continue
                uid = row.get("trade_id")
                if (not self.matches_fill(row, leg, result.client_order_id, side, signer)
                        or trades.get(uid, row) != row or not parse_nonnegative_quantity(row.get("size"))):
                    return result
                trades[uid] = row
            fills = list(trades.values())
            if fills_cover_quantity(fills, result.filled_qty, quantity_field="size"):
                price = result.avg_price
                if price is None:
                    value = 0
                    for fill in fills:
                        if not (trade_price := parse_nonnegative_quantity(fill.get("price"))):
                            return result
                        value += exact(fill["size"]) * exact(trade_price)
                    price = float(value / exact(result.filled_qty))
                times = [event_ms(fill) for fill in fills]
                return replace(result, avg_price=price, fees=self.fees(fills) or result.fees,
                               filled_at_ms=max(times) if all(times) else result.filled_at_ms)
            cursor = reply.get("next")
            if not cursor:
                return result
            if not isinstance(cursor, str) or cursor in cursors:
                raise TransportError("invalid GRVT fill cursor")
            cursors.add(cursor)
            params["cursor"] = cursor
