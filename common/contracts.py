"""Shared execution timeouts and venue protocol settings."""
GUARD_REQUEST_TIMEOUT_SEC = 60.0
ACCOUNT_RETRY_SEC = 30.0
# Maximum age of the regular Alpha health check and reserve-IP evidence.
ALPHA_SESSION_CHECK_SEC = 10 * 60.0
# Gate Futures rounds fractional contract sizes down without this opt-in
# on REST requests and both public and private WebSocket handshakes.
GATE_DECIMAL_SIZE = {"X-Gate-Size-Decimal": "1"}
# Kraken's flexible_futures family also contains dated contracts.
KRAKEN_LINEAR_PERP_PREFIX = "PF_"
# The writer and Trading may share an egress IP. Each gets half of the
# 120 attempts per 10 minutes, including its own cold-start burst.
KRAKEN_WS_BURST = 20
KRAKEN_WS_ATTEMPTS_PER_SEC = (120 / 2 - KRAKEN_WS_BURST) / 600
BINANCE_ALPHA_DEPTH_URL = "https://www.binance.com/bapi/defi/v1/public/alpha-trade/fullDepth"
BINANCE_ALPHA_TOKEN_LIST_URL = (
    "https://www.binance.com/bapi/defi/v1/public/wallet-direct/buw/wallet/cex/alpha/all/token/list"
)
