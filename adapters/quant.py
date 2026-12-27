"""Exchange-precision rounding and wire formatting (Decimal-exact).

Instructions carry float sizes and prices; venues demand exact steps and reject anything off
grid. All rounding is conservative: quantity always floors (never order more
than planned), buy prices floor and sell prices ceil (never cross the planned
price bound). Local minimum checks reject before the venue would, saving rate
limit and doomed immediate-order penalties. The adapter's instrument metadata
owns minimum-notional exemptions; closing intent alone does not waive a minimum.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from dataclasses import replace
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from fractions import Fraction
from typing import Any

from executor.adapters.rest import NotSentError, TransportError
from executor.capacity import add_qty
from executor.execution import (
    ENTRY_GRID_CHANGED,
    ExecutionResult,
    InstrumentMeta,
    RejectClass,
)
from executor.instructions import LegMargin
from executor.models import MARKET_SPOT, LegKey


def parse_leverage(value: object) -> int:
    """Read an explicit venue integer; neither bool nor fractions are leverage."""
    if type(value) is int:
        leverage = value
    elif isinstance(value, str) and value.isascii() and value.isdecimal():
        leverage = int(value)
    else:
        raise TransportError("venue leverage is not a confirmed integer", diagnostic_code="invalid_response:200")
    if leverage <= 0:
        raise TransportError("venue leverage must be positive", diagnostic_code="invalid_response:200")
    return leverage


def parse_margin_settings(row: dict) -> LegMargin:
    """Normalize explicit Binance/Aster symbol settings, never derive from margin."""
    raw_mode = row.get("marginType")
    modes = {"cross": "cross", "crossed": "cross", "isolated": "isolated"}
    mode = modes.get(raw_mode.lower()) if isinstance(raw_mode, str) else None
    if mode is None:
        raise TransportError("venue margin type is not confirmed")
    return LegMargin(mode, parse_leverage(row.get("leverage")))


def market_lot_filter(
    filters: Mapping[str, Mapping[str, Any]],
) -> Mapping[str, Any]:
    """Intersect the enabled LOT_SIZE and MARKET_LOT_SIZE rules.

    A zero disables only that field: a market row with stepSize=0 can still
    impose a tighter maximum. Both enabled grids must accept the quantity.
    """
    rows = (filters.get("LOT_SIZE", {}), filters.get("MARKET_LOT_SIZE", {}))

    def enabled(field: str) -> list[Decimal]:
        values = [Decimal(str(row.get(field, 0) or 0)) for row in rows]
        return [value for value in values if value > 0]

    steps = enabled("stepSize")
    step = Decimal(0)
    if steps:
        scale = Decimal(10) ** max(0, -min(value.as_tuple().exponent for value in steps))
        step = Decimal(math.lcm(*(int(value * scale) for value in steps))) / scale
    return {
        "stepSize": step,
        "minQty": max(enabled("minQty"), default=Decimal(0)),
        "maxQty": min(enabled("maxQty"), default=Decimal(0)),
    }


def positive_filter_value(filter_row: Mapping[str, Any], field: str) -> float | None:
    """Return an enabled positive numeric exchange filter, otherwise None."""
    value = float(filter_row.get(field, 0) or 0)
    return value if value > 0.0 else None


def spot_market_min_notional(filters: Mapping[str, Mapping[str, Any]]) -> float:
    """Return the lower notional filter that the venue applies to MARKET.

    Binance-style spot APIs may declare that the minimum applies only to limit
    orders. Missing applicability flags mean the published minimum applies.
    """
    notional = filters.get("NOTIONAL")
    if notional is not None:
        if notional.get("applyMinToMarket") in (False, "false", "False", 0, "0"):
            return 0.0
        return float(notional.get("minNotional", 0) or 0)
    minimum = filters.get("MIN_NOTIONAL")
    if minimum is None or minimum.get("applyToMarket") in (False, "false", "False", 0, "0"):
        return 0.0
    return float(minimum.get("minNotional", 0) or 0)


def zero_fill_reason(status: object, filled: float = 0.0) -> str | None:
    """Only explicit terminal statuses, never arbitrary venue text."""
    if filled or not isinstance(status, str):
        return None
    status = status.lower()
    if status in ("expired", "expired_in_match"):
        return "expired"
    if status in ("cancelled", "canceled", "mmp_canceled"):
        return "cancelled"
    return None


def parse_nonnegative_quantity(value: object) -> float | None:
    """Parse a required venue quantity without inventing a missing zero."""
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) and parsed >= 0.0 else None


async def spot_funds(adapter, leg: LegKey) -> float | None:
    """The free quote asset, which a spot account holds like any other coin."""
    coin = replace(leg, market=MARKET_SPOT, base_asset=leg.quote_asset)
    return (await adapter.position_snapshot(coin)).available_qty


def parse_position_leverage(value: object) -> float:
    """Read a configured venue value on a grid that can include fractions."""
    leverage = parse_nonnegative_quantity(value)
    if leverage is None or leverage == 0:
        raise TransportError("venue leverage is not a confirmed positive number", diagnostic_code="invalid_response:200")
    return leverage


def fills_cover_quantity(fills: list[Mapping[str, Any]], quantity: float | Fraction, *, quantity_field: str = "qty",
                         order_id=None, order_field: str = "orderId") -> bool:
    """Only a complete execution list proves cumulative price, fees or time."""
    if not fills or quantity <= 0:
        return False
    total = Fraction(0)
    for fill in fills:
        if not isinstance(fill, Mapping):
            return False
        if order_id is not None and str(fill.get(order_field)) != str(order_id):
            return False
        value = fill.get(quantity_field)
        if parse_nonnegative_quantity(value) is None:
            return False
        total += Fraction(str(value))
    return total == Fraction(str(quantity))


def last_fill_time(fills: list[Mapping[str, Any]]) -> int | None:
    """Matching clock only when every addressed fill supplies a valid ms time."""
    stamps = [parse_nonnegative_quantity(fill.get("time")) for fill in fills]
    if not stamps or any(value is None or value <= 0 or not value.is_integer() for value in stamps):
        return None
    return int(max(stamps))


def parse_fees(rows, *, amount_field: str, currency_field: str, default_currency: str | None = None) -> dict[str, float]:
    """Per-coin commission charged by rows that cover the final execution.

    Missing or malformed commission is unknown metadata, never a missing fill:
    it yields no fees, as does a history without any charge.
    """
    if not isinstance(rows, list):
        return {}
    fees: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            return {}
        raw = row.get(amount_field)
        if raw is None or isinstance(raw, bool) or raw == "":
            return {}
        try:
            amount = abs(float(raw))
        except (ValueError, TypeError, OverflowError):
            return {}
        coin = row.get(currency_field) or default_currency
        if not math.isfinite(amount) or (amount and (not isinstance(coin, str) or not coin.strip())):
            return {}
        if amount:
            coin = coin.strip().upper()
            fees[coin] = add_qty(fees.get(coin, 0.0), amount)
    return fees


def confirmed_fees(rows, *, amount_field: str, currency_field: str, zero_currency: str,
                   default_currency: str | None = None) -> dict[str, float]:
    """Commission from trade history covering the entire execution.

    Placement/order zero fields can be placeholders. A complete addressed
    execution history can prove zero; callers first validate its quantity.
    """
    fees = parse_fees(rows, amount_field=amount_field, currency_field=currency_field,
                      default_currency=default_currency)
    if fees or not isinstance(rows, list) or not rows:
        return fees
    try:
        if all(isinstance(row, Mapping) and not isinstance(row.get(amount_field), bool)
               and row.get(amount_field) not in (None, "") and Decimal(str(row[amount_field])) == 0 for row in rows):
            return {zero_currency: 0.0} if zero_currency else {}
    except (ValueError, TypeError, ArithmeticError):
        pass
    return {}


def snap(value: float, step: float, mode: str = "floor") -> float:
    """Snap value onto the step grid; step<=0 returns value unchanged."""
    if step <= 0:
        return value
    dv, ds = Decimal(str(value)), Decimal(str(step))
    rounding = ROUND_FLOOR if mode == "floor" else ROUND_CEILING
    return float((dv / ds).to_integral_value(rounding=rounding) * ds)


def to_wire(value: float, step: float = 0.0) -> str:
    """Decimal-exact string for the venue: no float garbage, no exponent."""
    dv = Decimal(str(value))
    if step > 0:
        ds = Decimal(str(step))
        dv = (dv / ds).to_integral_value(rounding=ROUND_FLOOR) * ds
    text = format(dv, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def market_buy_quote(base_qty: str, planned_price: float,
                     quote_step: float = 0.0) -> str:
    """Quote budget for a base-sized spot MARKET buy.

    The engine's instruction remains in base units. Venues whose market-buy
    wire amount is quote currency receive that base amount at the pre-send
    planned price; a published quote grid, when present, is floored exactly.
    """
    value = Decimal(base_qty) * Decimal(str(planned_price))
    if quote_step > 0.0:
        step = Decimal(str(quote_step))
        value = (value / step).to_integral_value(rounding=ROUND_FLOOR) * step
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def order_price_tick(meta: InstrumentMeta, price: float) -> float:
    """Effective venue price grid, shared by planning and wire preparation."""
    if meta.price_significant_figures is None or price <= 0.0:
        return meta.price_tick
    exponent = Decimal(str(price)).adjusted() - (meta.price_significant_figures - 1)
    # Hyperliquid permits integer prices regardless of their significant figures.
    return max(meta.price_tick, float(Decimal(1).scaleb(min(0, exponent))))


def maximum_order_qty(
    meta: InstrumentMeta | None, side: str, planned_price: float,
) -> float:
    """Venue's per-order maximum in base units, including quote-sized buys."""
    if meta is None:
        return math.inf
    maximum = Decimal(str(meta.max_qty)) if meta.max_qty is not None else Decimal("Infinity")
    if meta.max_notional is not None:
        if not math.isfinite(planned_price) or planned_price <= 0.0:
            return 0.0
        bounded_price = snap(planned_price, order_price_tick(meta, planned_price),
                             "floor" if side == "buy" else "ceil")
        if bounded_price <= 0.0:
            return 0.0
        maximum = min(maximum, Decimal(str(meta.max_notional)) / Decimal(str(bounded_price)))
    if side == "buy" and meta.market_buy_max_quote is not None:
        if not math.isfinite(planned_price) or planned_price <= 0.0:
            return 0.0
        maximum = min(maximum, Decimal(str(meta.market_buy_max_quote)) / Decimal(str(planned_price)))
    if maximum.is_infinite():
        return math.inf
    step = Decimal(str(meta.qty_step))
    return float((maximum / step).to_integral_value(rounding=ROUND_FLOOR) * step)


def minimum_order_notional(meta: InstrumentMeta | None, side: str) -> Decimal:
    """Quote required to plan a sale or encode a native BUY budget."""
    if meta is None:
        return Decimal(0)
    minimum = Decimal(str(meta.min_notional))
    if side == "sell" and meta.market_sell_min_buffer_pct:
        return minimum * (1 + Decimal(str(meta.market_sell_min_buffer_pct)) / 100)
    if side == "buy" and meta.market_buy_quote_step is not None:
        step = Decimal(str(meta.market_buy_quote_step))
        # A smaller positive budget would be sent as zero after flooring.
        minimum = max(step, (minimum / step).to_integral_value(rounding=ROUND_CEILING) * step)
    return minimum


def _order_price_mode(meta: InstrumentMeta, side: str) -> str:
    # A MARKET sale has no enforceable limit price. Rounding the estimate
    # up like a SELL limit would overstate its executable quote value.
    return "floor" if side == "buy" or meta.market_sell_min_buffer_pct else "ceil"


def minimum_order_qty(
    meta: InstrumentMeta | None,
    side: str,
    limit_price: float,
    *,
    reduce_only: bool,
    position_qty: float | None = None,
) -> float:
    """Smallest on-grid quantity at the planned price, including sale headroom.

    A full-close waiver needs the live position and an exact encoding on
    the venue's closing grid. A rounded order cannot prove a full close.
    """
    if meta is None:
        return 0.0
    snapped_price = snap(limit_price, order_price_tick(meta, limit_price), _order_price_mode(meta, side))
    step = Decimal(str(meta.qty_step))
    lot_minimum = max(step, Decimal(str(meta.min_qty)))
    floor = (lot_minimum / step).to_integral_value(rounding=ROUND_CEILING) * step
    exempt = reduce_only and meta.min_notional_reduce_only == "exempt"
    quote_minimum = minimum_order_notional(meta, side)
    # Slippage on a one-tick bid can leave a positive sub-tick estimate.
    # A market sale sends no price, so keep that conservative estimate.
    if side == "sell" and meta.market_sell_min_buffer_pct and snapped_price == 0:
        snapped_price = limit_price
    if not exempt and quote_minimum > 0 and snapped_price > 0.0:
        required = quote_minimum / Decimal(str(snapped_price))
        required = (
            (required / step).to_integral_value(rounding=ROUND_CEILING) * step
        )
        floor = max(floor, required)
    if reduce_only and meta.allows_full_close_exemption(position_qty):
        floor = min(floor, Decimal(str(position_qty)))
    return float(floor)


def inventory_dust(
    meta: InstrumentMeta, qty: float, *, bid: float | None = None, max_usd: float | None = None,
) -> bool:
    """The total inventory cannot make one SELL at the venue minimum.

    A sub-lot quantity is untradeable without a price. A notional check needs
    a fresh bid and may also be capped by the caller's small-value allowance.
    Locked inventory is part of ``qty``; an available balance is not proof.
    """
    if not math.isfinite(qty) or qty <= 0:
        return False
    rounded = snap(qty, meta.qty_step)
    if rounded < minimum_order_qty(meta, "sell", 0.0, reduce_only=False):
        return True
    if bid is None or not math.isfinite(bid) or bid <= 0:
        return False
    if max_usd is not None and Decimal(str(qty)) * Decimal(str(bid)) > Decimal(str(max_usd)):
        return False
    if meta.market_sell_min_buffer_pct:
        # Planning headroom must never retire inventory the venue can sell.
        return Decimal(str(rounded)) * Decimal(str(bid)) < Decimal(str(meta.min_notional))
    return rounded < minimum_order_qty(meta, "sell", bid, reduce_only=False)


def entry_validator(prepared: InstrumentMeta, read_cached: Callable[[], InstrumentMeta]) -> Callable[[], None]:
    """Recheck local rules without I/O before Guard admits either leg."""
    def validate():
        try:
            current = read_cached()
        except TransportError as exc:
            raise NotSentError(str(exc), reject_class=exc.reject_class or RejectClass.ROUTE_UNAVAILABLE) from exc
        except RuntimeError as exc:
            raise NotSentError(str(exc)) from exc
        if current.quantity_grid() != prepared.quantity_grid():
            raise NotSentError(ENTRY_GRID_CHANGED, reject_class=RejectClass.SIZE_INVALID)
        if current != prepared:
            raise NotSentError("instrument rules changed before submission", reject_class=RejectClass.QUOTE_CHANGED)

    return validate


def prepare_order(
    meta: InstrumentMeta | None,
    side: str,
    qty: float,
    limit_price: float,
    client_order_id: str | None,
    *,
    reduce_only: bool,
    position_qty: float | None = None,
    exact_entry: bool = False,
) -> tuple[str, str, ExecutionResult | None]:
    """Round to venue grid and run local minimum checks.

    Returns (qty_wire, price_wire, local_reject). With exact_entry the planner
    owns both opening quantities. A changed lot must stop the pair before
    either leg is sent. Reductions still use the venue's own closing rules.
    Missing metadata keeps the order waiting for a usable route.
    """
    if meta is None:
        return "0", "0", ExecutionResult.rejected(
            RejectClass.ROUTE_UNAVAILABLE,
            "instrument metadata unavailable",
            client_order_id,
        )
    full_close = reduce_only and qty == position_qty and meta.allows_full_close_exemption(qty)
    qty_step = meta.position_step if full_close else meta.qty_step
    snapped_qty = snap(qty, qty_step, "floor")
    price_tick = order_price_tick(meta, limit_price)
    snapped_price = snap(limit_price, price_tick, _order_price_mode(meta, side))
    if snapped_qty <= 0:
        return "0", to_wire(snapped_price, price_tick), ExecutionResult.rejected(
            RejectClass.SIZE_LIMIT, f"qty {qty:.10g} below lot step {qty_step:.10g}",
            client_order_id)
    maximum_qty = maximum_order_qty(meta, side, limit_price)
    if snapped_qty > maximum_qty:
        return (
            to_wire(snapped_qty, qty_step),
            to_wire(snapped_price, price_tick),
            ExecutionResult.rejected(
                RejectClass.SIZE_INVALID,
                f"qty {snapped_qty:.10g} above venue maximum {maximum_qty:.10g}",
                client_order_id,
            ),
        )
    minimum_qty = minimum_order_qty(
        meta,
        side,
        limit_price,
        reduce_only=reduce_only,
        position_qty=position_qty,
    )
    if snapped_qty < minimum_qty:
        if side == "sell" and meta.market_sell_min_buffer_pct and snapped_qty >= max(meta.qty_step, meta.min_qty):
            return to_wire(snapped_qty, qty_step), to_wire(snapped_price, price_tick), ExecutionResult.rejected(
                RejectClass.MARKET_MIN_NOTIONAL, "market_min_notional", client_order_id)
        notional = snapped_qty * snapped_price
        reason = (
            f"notional {notional:.6g} below venue minimum "
            f"{meta.min_notional:.10g}"
            if (
                snapped_qty >= max(meta.qty_step, meta.min_qty)
                and meta.min_notional > 0.0
                and notional < meta.min_notional
            )
            else (
                f"qty {snapped_qty:.10g} below venue minimum "
                f"{minimum_qty:.10g}"
            )
        )
        return (
            to_wire(snapped_qty, qty_step),
            to_wire(snapped_price, price_tick),
            ExecutionResult.rejected(RejectClass.SIZE_LIMIT, reason, client_order_id),
        )
    # A paired preflight can still refuse both legs if the lot changed after planning.
    if exact_entry and not reduce_only and snapped_qty != qty:
        return "0", "0", ExecutionResult.rejected(RejectClass.SIZE_INVALID, ENTRY_GRID_CHANGED, client_order_id)
    return to_wire(snapped_qty, qty_step), to_wire(snapped_price, price_tick), None
