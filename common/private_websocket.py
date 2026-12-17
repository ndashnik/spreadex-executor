"""Transport policy for private WebSocket streams."""

import logging

from websockets.asyncio.client import connect

# Callers log sanitized failures. Protocol traces can contain private data.
PRIVATE_WEBSOCKET_LOGGER = logging.Logger(__name__)
PRIVATE_WEBSOCKET_LOGGER.disabled = True


class PrivateWebSocketConnect(connect):
    def __init__(self, uri: str, **options):
        super().__init__(uri, logger=PRIVATE_WEBSOCKET_LOGGER, **options)

    def process_redirect(self, exc: Exception) -> Exception:
        # A successful connection is followed by authentication in the stream.
        return exc
