"""Transport policy for outbound WebSocket streams."""

import logging
import ssl

from websockets.asyncio.client import connect

# One verified context per process. Without it every wss:// connection builds
# its own and reloads the CA bundle inside the event loop.
VENUE_TLS = ssl.create_default_context()

# Callers log sanitized failures. Protocol traces can contain private data.
PRIVATE_WEBSOCKET_LOGGER = logging.Logger(__name__)
PRIVATE_WEBSOCKET_LOGGER.disabled = True


class PrivateWebSocketConnect(connect):
    def __init__(self, uri: str, **options):
        if uri.startswith('wss://'):
            options.setdefault('ssl', VENUE_TLS)
        super().__init__(uri, logger=PRIVATE_WEBSOCKET_LOGGER, **options)

    def process_redirect(self, exc: Exception) -> Exception:
        # A successful connection is followed by authentication in the stream.
        return exc
