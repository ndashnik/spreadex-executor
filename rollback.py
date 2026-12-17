"""Proven reversals that restore the opening allowance of a live order."""
from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from fractions import Fraction

from executor.capacity import exact, net_fill_qty

_ZERO = Fraction(0)
_ROLES = ("buy", "sell")


def _wire_floor(value: Fraction) -> float:
    """A planned allocation must not round above its proven source quantity."""
    result = float(value)
    return math.nextafter(result, -math.inf) if exact(result) > value else result


def _number(value: object, *, positive: bool = False) -> Fraction:
    if isinstance(value, bool) or not isinstance(value, (float, int, Fraction)):
        raise ValueError("invalid execution amount")
    if not math.isfinite(value) or value < 0 or positive and value == 0:
        raise ValueError("invalid execution amount")
    return exact(value)


def _pair(value: object) -> tuple[Fraction, Fraction]:
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        raise ValueError("invalid execution scope")
    return _number(value[0]), _number(value[1])


def _metadata(request: Mapping) -> dict:
    raw = request.get("metrics")
    if not isinstance(raw, Mapping):
        raise ValueError("execution purpose is unknown")
    group = raw.get("group")
    if isinstance(group, bool) or not isinstance(group, int) or group <= 0:
        raise ValueError("invalid execution group")
    rollback = raw.get("rollback", False)
    sources = raw.get("sources", [])
    if not isinstance(raw.get("complete", True), bool):
        raise ValueError("invalid metrics completeness")
    if not isinstance(rollback, bool) or not isinstance(sources, list):
        raise ValueError("invalid rollback purpose")
    if sources and not rollback:
        raise ValueError("normal execution has rollback sources")
    if request.get("phase") == "open" or rollback:
        scope, target = _pair(raw.get("scope")), _pair(raw.get("target"))
        if min(target) <= 0:
            raise ValueError("invalid execution target")
    else:
        scope = target = None
    if rollback and request.get("phase") != "close":
        raise ValueError("an opening cannot be a rollback")
    return {**raw, "rollback": rollback, "sources": sources,
            "scope": scope, "target": target}


def _source(raw: object) -> tuple[str, Fraction, Fraction, Fraction | None]:
    if not isinstance(raw, Mapping):
        raise ValueError("invalid rollback source")
    cid = raw.get("clientOrderId")
    if not isinstance(cid, str) or not cid:
        raise ValueError("missing rollback source identity")
    gross = _number(raw.get("openGrossQty"), positive=True)
    covered = _number(raw.get("rollbackQty"), positive=True)
    notional = raw.get("openNotional")
    return cid, gross, covered, (_number(notional, positive=True) if notional is not None else None)


def rollback_credit(context: Mapping | None, response: Mapping) -> dict | None:
    """Credit only the proven amount of the original opening allowance."""
    if (not isinstance(context, Mapping) or context.get("complete", True) is not True
            or response.get("unknown", False) is not False):
        return None
    if context.get("rollback", False) is False:
        return {"qty": 0.0, "cost": 0.0, "covered": 0.0}
    try:
        if context["rollback"] is not True or not isinstance(context.get("sources"), list):
            raise ValueError("invalid rollback sources")
        sources = [_source(source) for source in context["sources"]]
        if (len({source[0] for source in sources}) != len(sources)
                or any(source[3] is None for source in sources)):
            raise ValueError("original execution cost is unknown")
        remaining = _number(response.get("filledQty", 0))
        if remaining:
            _number(response.get("avgPrice"), positive=True)
        opened = original_cost = covered = _ZERO
        for _, gross, coverage, notional in sources:
            used = min(remaining, coverage)
            opened += gross * used / coverage
            original_cost += notional * used / coverage
            covered += used
            remaining -= used
        return {"qty": float(opened), "cost": float(original_cost), "covered": float(covered)}
    except (TypeError, ValueError, OverflowError, ZeroDivisionError):
        return None


@dataclass
class _Opening:
    id: int
    cid: str
    role: str
    price: Fraction
    remaining: Fraction
    remaining_coverage: Fraction
    coverage_known: bool
    metrics: dict


def _eligible(openings: list[_Opening], metrics: dict, checkpoint: int) -> list[tuple[_Opening, Fraction]]:
    """Original execution suffix constituting this scope's unmatched excess."""
    matching = [opening for opening in openings
                if opening.id > checkpoint and opening.metrics["scope"] == metrics["scope"]
                and opening.metrics["target"] == metrics["target"]]
    totals = {role: sum((o.remaining for o in matching if o.role == role), _ZERO) for role in _ROLES}
    target = dict(zip(_ROLES, metrics["target"]))
    matched = min(totals[role] / target[role] for role in _ROLES)
    excess = {role: totals[role] - matched * target[role] for role in _ROLES}
    result = []
    for opening in reversed(matching):
        amount = min(opening.remaining, excess[opening.role])
        if amount > 0:
            result.append((opening, amount))
            excess[opening.role] -= amount
    return result


def _facts(facts: Sequence[Mapping]) -> list[Mapping]:
    """Deduplicate snapshots of canonical attempts without replaying a fill."""
    by_cid: dict[str, Mapping] = {}
    for fact in facts:
        cid = fact.get("client_order_id") if isinstance(fact, Mapping) else None
        identifier = fact.get("id") if isinstance(fact, Mapping) else None
        if not isinstance(cid, str) or not cid or isinstance(identifier, bool) or not isinstance(identifier, int):
            raise ValueError("invalid execution identity")
        previous = by_cid.get(cid)
        if previous is not None and previous != fact:
            # The caller must supply one current database row, not conflicting
            # revisions whose ordering cannot be proved by the stable row id.
            raise ValueError("conflicting snapshots of an execution")
        by_cid[cid] = fact
    return sorted(by_cid.values(), key=lambda fact: (fact["id"], fact["client_order_id"]))


def _replay(facts: Sequence[Mapping]) -> tuple[list[_Opening], int]:
    """Validate history and recover the openings still available for allocation."""
    openings: list[_Opening] = []
    checkpoint = -1
    for fact in _facts(facts):
        request = fact.get("request")
        response = fact.get("response")
        if not isinstance(request, Mapping):
            raise ValueError("missing order request")
        role, phase = request.get("legRole"), request.get("phase")
        if role not in _ROLES or phase not in ("open", "close"):
            raise ValueError("invalid order role")
        if fact.get("state") not in ("terminal", "acknowledged") or not isinstance(response, Mapping):
            raise ValueError("execution is unresolved")
        if response.get("unknown", False) is not False:
            raise ValueError("execution outcome is unknown")
        qty = _number(response.get("filledQty", 0))
        if qty == 0:
            continue
        metrics = _metadata(request)
        if metrics.get("complete", True) is not True:
            raise ValueError("execution provenance is incomplete")
        price = _number(response.get("avgPrice"), positive=True)
        if phase == "open":
            leg = request.get("leg") or {}
            coverage = qty
            coverage_known = True
            if role == "buy" and leg.get("market") != "perp":
                coverage = exact(net_fill_qty(float(qty), "buy", str(leg.get("baseAsset", "")), response.get("fees") or []))
                coverage_known = fact.get("paper") is True or bool(response.get("fees"))
            if coverage < 0 or coverage > qty:
                raise ValueError("invalid base fee quantity")
            openings.append(_Opening(
                fact["id"], fact["client_order_id"], role, price,
                remaining=qty, remaining_coverage=coverage, coverage_known=coverage_known, metrics=metrics,
            ))
            continue
        if not metrics["rollback"]:
            checkpoint = fact["id"]
            continue
        by_cid = {opening.cid: opening for opening in openings}
        eligible = {opening.cid: amount for opening, amount in _eligible(openings, metrics, checkpoint)
                    if opening.role == role}
        sources = []
        seen: set[str] = set()
        for raw in metrics["sources"]:
            cid, gross, coverage, notional = _source(raw)
            opening = by_cid.get(cid)
            if cid in seen or opening is None or opening.role != role or gross > eligible.get(cid, _ZERO):
                raise ValueError("rollback source is not eligible excess")
            if not opening.coverage_known:
                raise ValueError("rollback source net quantity is unproven")
            seen.add(cid)
            if notional is not None and notional != gross * opening.price:
                # Floating wire notionals may round an exact decimal
                # product once. Accept that representation, not new prices.
                if float(notional) != float(gross * opening.price):
                    raise ValueError("rollback original cost changed")
            sources.append({"clientOrderId": cid, "openGrossQty": float(gross),
                            "rollbackQty": float(coverage), "openNotional": float(gross * opening.price)})
        if rollback_credit({**metrics, "sources": sources}, response) is None:
            raise ValueError("invalid rollback adjustment")
        remaining = qty
        for source in sources:
            cid, gross, coverage, _ = _source(source)
            used = min(remaining, coverage)
            by_cid[cid].remaining -= gross * used / coverage
            by_cid[cid].remaining_coverage = max(_ZERO, by_cid[cid].remaining_coverage - used)
            remaining -= used
        if remaining > 0:
            checkpoint = fact["id"]
    return openings, checkpoint


def plan_rollback(facts: Sequence[Mapping], metrics: Mapping, role: str, qty: float) -> list[dict]:
    """Allocate only proven unmatched openings; uncovered risk-off is a real exit.

    Save this allocation in the request before sending the order.  It remains
    stable when fees arrive later, and it is independent of position adoption.
    """
    try:
        if role not in _ROLES:
            raise ValueError("invalid rollback role")
        requested = _number(qty, positive=True)
        normalized = _metadata({"phase": "close", "metrics": {**metrics, "rollback": True, "sources": []}})
        openings, checkpoint = _replay(facts)
        result = []
        for opening, excess in _eligible(openings, normalized, checkpoint):
            if opening.role != role or opening.remaining <= 0 or opening.remaining_coverage <= 0:
                continue
            if not opening.coverage_known:
                raise ValueError("rollback source net quantity is unproven")
            coverage_ratio = opening.remaining_coverage / opening.remaining
            covered = exact(_wire_floor(min(requested, excess * coverage_ratio)))
            if covered <= 0:
                continue
            gross = exact(_wire_floor(covered / coverage_ratio))
            result.append({"clientOrderId": opening.cid, "openGrossQty": float(gross),
                           "rollbackQty": float(covered), "openNotional": float(gross * opening.price)})
            requested -= covered
            if requested == 0:
                break
        return result
    except (TypeError, ValueError, OverflowError, ZeroDivisionError) as exc:
        raise ValueError("rollback source allocation is unproven") from exc
