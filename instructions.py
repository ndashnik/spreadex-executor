"""Parameters and validation for the executor's opening authorization."""
from collections.abc import Mapping
from dataclasses import dataclass
from fractions import Fraction

from executor.adapters.credentials import MARGIN_MODES, SPECS, requires_order_leverage
from executor.capacity import exact
from executor.models import MARKET_PERP, OPEN_SIZE_UNITS, LegKey

PHASE_OPEN = "open"
PHASE_CLOSE = "close"
SLIPPAGE_MIN_PCT = 0.01
SLIPPAGE_MAX_PCT = 5.0
LEVERAGE_MIN = 1
LEVERAGE_MAX = 50
AUTO_APPROVAL_DAILY_LIMITS = 3
LEVERAGE_CONFIRMATION_SEC = 120
ANCHOR_SOURCES = ("parity", "manual")

class DealValidationError(ValueError):
    def __init__(
        self,
        message: str,
        *,
        code: str = "input_invalid",
        status_code: int = 400,
        params: Mapping[str, object] | None = None,
        confirmation_invalidated: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status_code = int(status_code)
        self.params = dict(params or {})
        self.confirmation_invalidated = confirmation_invalidated



def _require_number(value: object, name: str) -> float:
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise DealValidationError(f"{name} must be a number")
    number = float(value)
    if number != number or number in (float("inf"), float("-inf")):
        raise DealValidationError(f"{name} must be finite")
    return number



@dataclass(frozen=True)
class LegMargin:
    """Venue account setup for one perp leg.

    Per leg rather than per deal because the two venues do not share caps or
    capabilities: a leverage tier legal on one exchange can be rejected on the
    other, and some venues (Bybit UTA) fix the margin mode account-wide.
    """

    mode: str
    leverage: int | float
    account_mode: bool = False

    @classmethod
    def parse(cls, payload: object, name: str) -> "LegMargin":
        if not isinstance(payload, dict):
            raise DealValidationError(f"{name} must be an object")
        mode = str(payload.get("mode") or "")
        if mode not in MARGIN_MODES:
            raise DealValidationError(f"{name}.mode must be one of {MARGIN_MODES}")
        value = _require_number(payload.get("leverage"), f"{name}.leverage")
        # A confirmed account observation can contain fractional leverage.
        # The guard separately restricts every leverage write to integers.
        account_mode = payload.get("scope") == "account"
        if not account_mode and not value.is_integer():
            raise DealValidationError(f"{name}.leverage must be an integer")
        if value <= 0:
            raise DealValidationError(f"{name}.leverage must be positive")
        return cls(mode=mode, leverage=int(value) if value.is_integer() else value, account_mode=account_mode)

    def as_payload(self) -> dict:
        return {"mode": self.mode, "leverage": self.leverage, **({"scope": "account"} if self.account_mode else {})}


@dataclass(frozen=True)
class PositionLeverage:
    """A fractional setting or an effective leverage for a known margin mode."""

    mode: str
    leverage: float | None
    effective: bool = False

    def as_payload(self) -> dict:
        key = "effectiveLeverage" if self.effective else "leverage"
        return {"mode": self.mode, key: self.leverage}


def uses_order_margin(leg: LegKey) -> bool:
    spec = SPECS.get(leg.exchange)
    return leg.market == MARKET_PERP and spec is not None and spec.order_margin_mode


def uses_renewed_margin(leg: LegKey, margin: Mapping, *, flat: bool, require_order_scope: bool = True) -> bool:
    """Account mode binds every entry. An order mode selects the bucket only from flat."""
    spec = SPECS.get(leg.exchange)
    if leg.market != MARKET_PERP or spec is None:
        return False
    if requires_order_leverage(leg.exchange, margin["mode"]):
        return True
    if spec.account_margin_mode:
        return margin.get("scope") == "account"
    return flat and spec.order_margin_mode and (not require_order_scope or margin.get("scope") == "order")


def opening_authorization_params(
    params: Mapping[str, object] | None, buy: LegKey, sell: LegKey, *, renewal: bool, require_order_scope: bool = False,
) -> dict | None:
    """Renew explicit entry terms without replaying historical account setup."""
    if params is None:
        return None
    result = dict(params)
    if renewal:
        setup = result.pop("margin", None) or {}
        margin = {
            role: setup[role] for role, leg in (("buy", buy), ("sell", sell))
            if role in setup and uses_renewed_margin(leg, setup[role], flat=True, require_order_scope=require_order_scope)
        }
        if margin:
            result["margin"] = margin
    return result


def validate_spread_threshold(name: str, value: float | None) -> None:
    if value is not None and not -200.0 < value < 200.0:
        raise DealValidationError(f"{name} must be strictly between -200% and 200%")


def parse_slippage(value: object, phase: str) -> float:
    slippage = _require_number(value, f"{phase}.slippagePct")
    if not SLIPPAGE_MIN_PCT <= slippage <= SLIPPAGE_MAX_PCT:
        raise DealValidationError(
            f"{phase}.slippagePct must be within [{SLIPPAGE_MIN_PCT}, {SLIPPAGE_MAX_PCT}]"
        )
    return slippage


OPENING_POLICY_FIELDS = frozenset({"triggerSpreadPct", "slippagePct", "orderLimit", "manualPortionPct"})


def parse_opening_policy(payload: object) -> dict:
    """The complete set of terms an existing opening may change."""
    if not isinstance(payload, Mapping) or set(payload) != OPENING_POLICY_FIELDS:
        raise DealValidationError("invalid opening policy")
    trigger = _require_number(payload["triggerSpreadPct"], "triggerSpreadPct")
    validate_spread_threshold("triggerSpreadPct", trigger)
    limit, manual = payload["orderLimit"], payload["manualPortionPct"]
    if manual is None:
        limit = _require_number(limit, "orderLimit")
        if limit <= 0:
            raise DealValidationError("orderLimit must be positive")
    else:
        manual = _require_number(manual, "manualPortionPct")
        if limit is not None or not 0 < manual <= 100:
            raise DealValidationError("invalid manual portion")
    return {
        "triggerSpreadPct": trigger or 0.0,
        "slippagePct": parse_slippage(payload["slippagePct"], PHASE_OPEN),
        "orderLimit": limit, "manualPortionPct": manual,
    }


def narrows_order(candidate: Mapping, approved: Mapping) -> bool:
    """Only mechanically provable reductions inherit an owner approval."""
    old, new = approved["open_params"], candidate["open_params"]
    compared = {"size", "triggerSpreadPct", "slippagePct", "manualPortionPct", "orderLimit"}
    if ({k: v for k, v in old.items() if k not in compared}
            != {k: v for k, v in new.items() if k not in compared}
            or new["triggerSpreadPct"] < old["triggerSpreadPct"]
            or new["slippagePct"] > old["slippagePct"]
            or new["size"]["unit"] != old["size"]["unit"]
            or (new["manualPortionPct"] is None) != (old["manualPortionPct"] is None)):
        return False
    if new["manualPortionPct"] is not None and new["manualPortionPct"] > old["manualPortionPct"]:
        return False
    if old["orderLimit"] is not None and (new["orderLimit"] is None or new["orderLimit"] > old["orderLimit"]):
        return False
    for role in ("buy", "sell"):
        if new["size"][role + "Value"] > old["size"][role + "Value"]:
            return False
        if new["size"]["unit"] == "usd":
            continue  # Both versions spend against the original order's USD fills.
        # Renewals include prior fills in allowance_base. Comparing just the
        # newly requested amount would silently expand the original allowance.
        key = role + "Qty"
        requested = exact(candidate["open_target"][key]) + exact(candidate["allowance_base"][key])
        previous = exact(approved["open_target"][key]) + exact(approved["allowance_base"][key])
        if requested > previous:
            return False
    return True


def opening_portion_limit(size: float, manual_pct: float | None, order_limit: float | None) -> Fraction:
    """The ceiling per leg, expressed in the unit of the approved opening size."""
    if manual_pct is not None:
        return exact(size) * exact(manual_pct) / 100
    if order_limit is None:
        raise ValueError("opening order limit is required")
    return exact(order_limit)


# A rollback returns its volume to a one-time order, and a continuous order
# enters again after every exit, so entries alone never stop repeating. Their
# turnover is bounded instead: a one-time order may open 40% and one portion
# more than its size, a continuous order ten sizes within the last day. Past
# that, only a new order opens more.
ENTRY_TURNOVER_RESERVE = Fraction(2, 5)
CONTINUOUS_DAILY_TURNOVER = 10


def entry_turnover_limit(size: float | Fraction, portion: Fraction, *, continuous: bool) -> Fraction:
    """What one order's entries may open per leg, in the unit of its size."""
    size = exact(size)
    if continuous:
        return size * CONTINUOUS_DAILY_TURNOVER
    return size * (1 + ENTRY_TURNOVER_RESERVE) + min(portion, size)


def opening_spread_floor(threshold: float, tolerance_pct: float) -> float:
    """Soften a positive entry threshold by the installation's relative tolerance."""
    return float(exact(threshold) - max(0, exact(threshold)) * exact(tolerance_pct) / 100)


def parse_opening_permission(payload: object) -> dict:
    """Parse only what Executor enforces or displays for owner consent."""
    if not isinstance(payload, Mapping) or set(payload) - {"margin"} != OPENING_POLICY_FIELDS | {"budget", "size"}:
        raise DealValidationError("invalid opening permission")
    budget = payload["budget"]
    if budget not in ("cumulative", "position"):
        raise DealValidationError("invalid opening budget")
    size = payload["size"]
    if not isinstance(size, dict) or set(size) != {"unit", "buyValue", "sellValue"}:
        raise DealValidationError("invalid opening size")
    unit = size["unit"]
    buy = _require_number(size["buyValue"], "size.buyValue")
    sell = _require_number(size["sellValue"], "size.sellValue")
    if unit not in OPEN_SIZE_UNITS or min(buy, sell) <= 0:
        raise DealValidationError("invalid opening size")
    margin = payload.get("margin", {})
    if not isinstance(margin, dict) or set(margin) - {"buy", "sell"}:
        raise DealValidationError("invalid opening margin")
    return {
        "budget": budget,
        "size": {"unit": unit, "buyValue": buy, "sellValue": sell},
        **parse_opening_policy({key: payload[key] for key in OPENING_POLICY_FIELDS}),
        **({"margin": {role: LegMargin.parse(value, f"margin.{role}").as_payload()
                       for role, value in margin.items()}} if margin else {}),
    }


@dataclass(frozen=True)
class PriceAnchor:
    value: float
    source: str
    set_ms: int

    @classmethod
    def parse(cls, payload: object) -> "PriceAnchor":
        if not isinstance(payload, dict):
            raise DealValidationError("anchor must be an object")
        value = _require_number(payload.get("value"), "anchor.value")
        source = str(payload.get("source") or "")
        set_ms = payload.get("setAt")
        if value <= 0.0 or source not in ANCHOR_SOURCES:
            raise DealValidationError("anchor is invalid")
        if not isinstance(set_ms, int) or isinstance(set_ms, bool) or set_ms <= 0:
            raise DealValidationError("anchor.setAt must be a positive integer")
        return cls(value=value, source=source, set_ms=set_ms)

    def as_payload(self) -> dict:
        return {"value": self.value, "source": self.source, "setAt": self.set_ms}
