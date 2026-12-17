"""Public REST allowances for metadata and order-book snapshots.

Each allowance takes a share of the venue's published IP limit and leaves the
rest to other requests.
"""
from dataclasses import dataclass
from types import MappingProxyType

from executor.lighter import LIGHTER_VENUES


@dataclass(frozen=True)
class SnapshotBudget:
    """Paced allowance for public snapshots on one venue and egress IP.

    `weight_tiers` are inclusive (maximum requested depth, request weight).
    The allocated rate leaves capacity for writes and avoids bursts.
    """

    rate_group: str
    allocated_weight_per_second: float
    weight_tiers: tuple[tuple[int, float], ...]

    def __post_init__(self) -> None:
        if self.allocated_weight_per_second <= 0:
            raise ValueError("snapshot weight rate must be positive")
        if not self.weight_tiers:
            raise ValueError("snapshot weight tiers must not be empty")
        previous_maximum = 0
        previous_weight = 0.0
        for maximum, weight in self.weight_tiers:
            if (
                maximum <= previous_maximum
                or weight <= 0
                or weight < previous_weight
            ):
                raise ValueError("invalid snapshot weight tiers")
            previous_maximum = maximum
            previous_weight = weight

    def weight(self, limit: int) -> float:
        if limit <= 0:
            raise ValueError(f"snapshot limit must be positive, got {limit}")
        for maximum, weight in self.weight_tiers:
            if limit <= maximum:
                return weight
        raise ValueError(
            f"snapshot limit {limit} exceeds verified maximum "
            f"{self.weight_tiers[-1][0]} for {self.rate_group}"
        )


# Quote identities, book metadata and REST confirmations share each venue's
# public allowance. Private account requests have their own meter.
LIGHTER_PUBLIC_BUDGETS = {
    exchange: SnapshotBudget(f'{exchange}:public', venue.requests_per_second, ((1, 1),))
    for exchange, venue in LIGHTER_VENUES.items()
}


SNAPSHOT_BUDGETS = MappingProxyType({
    ('binance', 'spot'): SnapshotBudget(
        rate_group="binance:spot-rest",
        # Official /api/v3/depth tiers; 50% of the documented 6000
        # weight/minute IP allowance.
        allocated_weight_per_second=50,
        weight_tiers=((100, 5), (500, 25), (1000, 50), (5000, 250)),
    ),
    ('binance', 'perp'): SnapshotBudget(
        rate_group="binance:perp-rest",
        # Official /fapi/v1/depth tiers; 50% of the documented 2400
        # weight/minute IP allowance.
        allocated_weight_per_second=20,
        weight_tiers=((50, 2), (100, 5), (500, 10), (1000, 20)),
    ),
    ('aster', 'spot'): SnapshotBudget(
        rate_group="aster:spot-rest",
        # Official Aster spot depth tiers; 50% of 6000 weight/minute.
        allocated_weight_per_second=50,
        weight_tiers=((50, 2), (100, 5), (500, 10), (1000, 20)),
    ),
    ('aster', 'perp'): SnapshotBudget(
        rate_group="aster:perp-rest",
        # Official Aster futures depth tiers; 50% of the IP allowance.
        allocated_weight_per_second=20,
        weight_tiers=((50, 2), (100, 5), (500, 10), (1000, 20)),
    ),
    ('binalpha', 'dex'): SnapshotBudget(
        rate_group="binalpha:dex-rest",
        # No published weight contract: one request per second.
        allocated_weight_per_second=1,
        weight_tiers=((100, 1),),
    ),
    ('mexc', 'spot'): SnapshotBudget(
        rate_group="mexc:spot-rest",
        # MEXC depth weight; 50% of the published request rate.
        allocated_weight_per_second=50,
        weight_tiers=((5000, 10),),
    ),
})
