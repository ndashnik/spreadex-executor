"""Registry for private exchange adapters owned by Execution Guard.

The guard creates one adapter per active exchange account from typed credentials.
Adding a venue is intentionally one registry entry plus its adapter and
credential specification.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from functools import partial

from executor.adapters.aster import AsterAdapter
from executor.adapters.binance import BinanceAdapter
from executor.adapters.binance_alpha import BinanceAlphaAdapter
from executor.adapters.bitget import BitgetAdapter
from executor.adapters.bybit import BybitAdapter
from executor.adapters.credentials import SPECS, CredentialSpec, TradingCredentials
from executor.adapters.egress import EgressLink
from executor.adapters.gate import GateAdapter
from executor.adapters.grvt import GrvtAdapter
from executor.adapters.hyperliquid import HyperliquidAdapter
from executor.adapters.kraken import KrakenAdapter
from executor.adapters.kucoin import KucoinAdapter
from executor.adapters.lighter import LighterAdapter
from executor.adapters.mexc import MexcAdapter
from executor.adapters.okx import OkxAdapter
from executor.adapters.phemex import PhemexAdapter
from executor.adapters.private_venues import configure_private
from executor.budget import Meter, VenueBudget
from executor.execution import (
    TradeAdapter,
)
from executor.instruments import InstrumentCatalogs
from executor.lighter import LIGHTER_VENUES
from executor.mexc_contracts import PERP_CONTRACTS_TTL_SEC, PerpContracts
from executor.settings import Settings

AdapterFactory = Callable[..., TradeAdapter]


@dataclass(frozen=True)
class VenueAdapter:
    """An additional exchange supplied by the application running Guard."""

    spec: CredentialSpec
    factory: AdapterFactory
    request_limits: Callable[..., Iterable[tuple]]
    socket_limits: tuple[int, int]  # direct, proxy

# Execution Guard creates one adapter per account. MEXC's contract metadata is
# public and identical for all of them, so the process must own one table and
# one single-flight lock rather than making every account hit the same endpoint.
_MEXC_PERP_CONTRACTS = PerpContracts(PERP_CONTRACTS_TTL_SEC)


def _routed(adapter_class) -> AdapterFactory:
    """An adapter whose REST requests leave through the account's egress link."""
    def build(settings: Settings, credentials: TradingCredentials, link: EgressLink, meter: Meter, **public) -> TradeAdapter:
        return adapter_class(settings, credentials, send=link.request, meter=meter, **public)
    return build


def _build_mexc(
    settings: Settings,
    credentials: TradingCredentials,
    link: EgressLink,
    meter: Meter,
    *, catalogs: InstrumentCatalogs,
) -> TradeAdapter:
    return MexcAdapter(
        settings,
        credentials,
        perp_contracts=_MEXC_PERP_CONTRACTS,
        catalogs=catalogs,
        send=link.request,
        meter=meter,
    )


def _build_alpha(
    settings: Settings,
    credentials: TradingCredentials,
    link: EgressLink,
    meter: Meter,
) -> TradeAdapter:
    # Cookies stay account-owned; HTTP and WS use the same user's proxy.
    return BinanceAlphaAdapter(settings, credentials, link=link, meter=meter)


ADAPTER_FACTORIES: dict[str, AdapterFactory] = {
    "aster": _routed(AsterAdapter),
    "binalpha": _build_alpha,
    "binance": _routed(BinanceAdapter),
    "bitget": _routed(BitgetAdapter),
    "bybit": _routed(BybitAdapter),
    "gate": _routed(GateAdapter),
    "grvt": _routed(GrvtAdapter),
    "hyper": _routed(HyperliquidAdapter),
    "kraken": _routed(KrakenAdapter),
    "kucoin": _routed(KucoinAdapter),
    **dict.fromkeys(LIGHTER_VENUES, _routed(LighterAdapter)),
    "mexc": _build_mexc,
    "okx": _routed(OkxAdapter),
    "phemex": _routed(PhemexAdapter),
}

if set(ADAPTER_FACTORIES) != set(SPECS):
    missing_adapter = sorted(set(SPECS) - set(ADAPTER_FACTORIES))
    missing_spec = sorted(set(ADAPTER_FACTORIES) - set(SPECS))
    raise RuntimeError(
        "trading registry mismatch: "
        f"missing adapters={missing_adapter}, missing credential specs={missing_spec}"
    )


def build_trade_adapter(
    settings: Settings,
    credentials: TradingCredentials,
    link: EgressLink,
    *, account_id: str, budget: VenueBudget, nonce_guard=None,
    catalogs: InstrumentCatalogs | None = None,
    extra_venues: Mapping[str, VenueAdapter] | None = None,
) -> TradeAdapter:
    """The account's adapter: every client it builds meters its requests
    through `budget` as this account on this egress."""
    extra = extra_venues.get(credentials.exchange) if extra_venues else None
    factory = extra.factory if extra is not None else ADAPTER_FACTORIES.get(credentials.exchange)
    if factory is None:
        raise ValueError(
            f"live trading is not supported for exchange {credentials.exchange!r}"
        )
    public = {}
    if credentials.exchange in InstrumentCatalogs.EXCHANGES:
        if catalogs is None:
            raise ValueError(f"{credentials.exchange} adapters require Guard's public instrument catalogs")
        if credentials.exchange == 'binance':
            public['exchange_info'] = catalogs.binance
        else:
            public['catalogs'] = catalogs
    meter = Meter(budget, account_id, credentials.exchange, link.egress.id)
    adapter = factory(settings, credentials, link, meter, **public)
    if extra is not None:
        adapter.credential_spec = extra.spec
    adapter.account_id = account_id
    adapter._request_meter = meter
    # Built-in adapters meet at the actual placement. A shared signing nonce
    # requires the first result to be durable before the next placement.
    adapter.paired_order_budget = extra is None and getattr(adapter, "nonce_key", None) is None
    if credentials.exchange in LIGHTER_VENUES:
        adapter.nonce_guard = nonce_guard
    # Venues that meter by IP are budgeted per egress, so readers need to know it.
    adapter.egress_id = link.egress.id
    return configure_private(
        adapter,
        settings,
        credentials,
        partial(link.connect, meter=meter),
    )


