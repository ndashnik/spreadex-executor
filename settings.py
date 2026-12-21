"""Exchange connection settings shared by the host and execution adapters."""
import math
import os
from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from executor.common.environment import get_env_str as _env_str
from executor.lighter import LIGHTER_VENUES, LighterVenue


@dataclass(frozen=True)
class GrvtNetwork:
    """Keep signing, authentication and both market data clients on one network."""
    domain: str
    chain_id: int

    @property
    def market_ws(self) -> str:
        return f"wss://market-data.{self.domain}/ws/full"

    @property
    def market_api(self) -> str:
        return f"https://market-data.{self.domain}/full/v1"


GRVT_NETWORKS = {
    "mainnet": GrvtNetwork("grvt.io", 325),
    "testnet": GrvtNetwork("testnet.grvt.io", 326),
}


def grvt_network() -> GrvtNetwork:
    network = GRVT_NETWORKS.get(_env_str("TRADING_GRVT_NETWORK", "mainnet").lower())
    if network is None:
        raise ValueError("TRADING_GRVT_NETWORK must be mainnet or testnet")
    return network


@dataclass(frozen=True)
class Settings:
    ws_data_timeout_sec: float
    private_order_timeout_sec: float
    fees_file: str
    # Price-dependent inventory retirement is bounded in USD; sub-lot dust is price-independent.
    inventory_dust_max_usd: float
    bybit_rest: str
    binance_rest_spot: str
    binance_rest_fut: str
    aster_rest_spot: str
    aster_rest_fut: str
    hyper_ws: str
    hyper_rest: str
    lighter: Mapping[str, LighterVenue]
    okx_rest: str
    bitget_rest: str
    gate_rest: str
    grvt: GrvtNetwork
    kucoin_rest_fut: str
    phemex_rest: str
    kraken_rest: str
    mexc_rest_spot: str
    mexc_rest_fut: str
    kucoin_rest_spot: str
    hyper_ioc_ttl_sec: float
    hyper_reconcile_delays_sec: tuple[float, float]
    # How long a placement whose terminal reply has no fill time waits for the
    # account stream to date it where only that time proves the position
    # (FRAME_CLOCK). The stream usually dates it within tens of milliseconds.
    private_fill_time_sec: float = field(default=0.2, kw_only=True)
    alpha_history_sample_rate: float = field(default=0.0, kw_only=True)
    alpha_history_probe_delay_sec: float = field(default=0.04, kw_only=True)


def load_settings() -> Settings:
    def _env_float(name, default, *, allow_zero=False):
        try:
            value = float(os.environ.get(name, default))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name} must be a number") from exc
        if not math.isfinite(value) or value < 0 or (value == 0 and not allow_zero):
            bound = "non-negative" if allow_zero else "positive"
            raise ValueError(f"{name} must be finite and {bound}")
        return value
    hyper_reconcile_delays = (
        _env_float("TRADING_HYPER_FIRST_RECONCILE_SEC", 3.0),
        _env_float("TRADING_HYPER_FINAL_RECONCILE_SEC", 5.0),
    )
    if hyper_reconcile_delays[0] >= hyper_reconcile_delays[1]:
        raise ValueError("Hyperliquid reconciliation delays must be increasing")
    alpha_history_sample_rate = _env_float(
        "TRADING_ALPHA_HISTORY_SAMPLE_RATE", Settings.alpha_history_sample_rate, allow_zero=True,
    )
    if alpha_history_sample_rate > 1:
        raise ValueError("TRADING_ALPHA_HISTORY_SAMPLE_RATE must be between 0 and 1")
    return Settings(
        ws_data_timeout_sec=_env_float("TRADING_WS_DATA_TIMEOUT_SEC", 60.0),
        private_order_timeout_sec=_env_float("TRADING_PRIVATE_ORDER_TIMEOUT_SEC", 2.0),
        fees_file=_env_str("TRADING_FEES_FILE", ""),
        inventory_dust_max_usd=_env_float("TRADING_INVENTORY_DUST_MAX_USD", 0.10),
        bybit_rest=_env_str("TRADING_BYBIT_REST", "https://api.bybit.com"),
        binance_rest_spot=_env_str("TRADING_BINANCE_REST_SPOT", "https://api.binance.com"),
        binance_rest_fut=_env_str("TRADING_BINANCE_REST_FUT", "https://fapi.binance.com"),
        aster_rest_spot=_env_str("TRADING_ASTER_REST_SPOT", "https://sapi.asterdex.com"),
        aster_rest_fut=_env_str("TRADING_ASTER_REST_FUT", "https://fapi.asterdex.com"),
        hyper_ws=_env_str("TRADING_HYPER_WS", "wss://api.hyperliquid.xyz/ws"),
        hyper_rest=_env_str("TRADING_HYPER_REST", "https://api.hyperliquid.xyz"),
        hyper_ioc_ttl_sec=_env_float("TRADING_HYPER_IOC_TTL_SEC", 5.0),
        hyper_reconcile_delays_sec=hyper_reconcile_delays,
        lighter={exchange: replace(
            venue,
            rest=_env_str(f"TRADING_{exchange.upper()}_REST", venue.rest).rstrip("/"),
            ws=_env_str(f"TRADING_{exchange.upper()}_WS", venue.ws),
        ) for exchange, venue in LIGHTER_VENUES.items()},
        okx_rest=_env_str("TRADING_OKX_REST", "https://www.okx.com"),
        bitget_rest=_env_str("TRADING_BITGET_REST", "https://api.bitget.com"),
        gate_rest=_env_str("TRADING_GATE_REST", "https://api.gateio.ws"),
        grvt=grvt_network(),
        kucoin_rest_fut=_env_str("TRADING_KUCOIN_REST_FUT", "https://api-futures.kucoin.com"),
        phemex_rest=_env_str("TRADING_PHEMEX_REST", "https://api.phemex.com"),
        kraken_rest=_env_str("TRADING_KRAKEN_REST", "https://futures.kraken.com"),
        mexc_rest_spot=_env_str("TRADING_MEXC_REST_SPOT", "https://api.mexc.com"),
        mexc_rest_fut=_env_str("TRADING_MEXC_REST_FUT", "https://contract.mexc.com"),
        kucoin_rest_spot=_env_str("TRADING_KUCOIN_REST_SPOT", "https://api.kucoin.com"),
        private_fill_time_sec=_env_float("TRADING_PRIVATE_FILL_TIME_SEC", Settings.private_fill_time_sec, allow_zero=True),
        alpha_history_sample_rate=alpha_history_sample_rate,
        alpha_history_probe_delay_sec=_env_float(
            "TRADING_ALPHA_HISTORY_PROBE_DELAY_SEC", Settings.alpha_history_probe_delay_sec, allow_zero=True,
        ),
    )
