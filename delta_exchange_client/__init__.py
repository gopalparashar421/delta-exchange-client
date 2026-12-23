"""Standalone Delta Exchange v2 REST and WebSocket client."""

from .client import (
    CANDLE_RESOLUTION_SECONDS,
    MAX_CANDLES_PER_REQUEST,
    DeltaExchangeClient,
    DeltaWebSocketStream,
    candle_windows,
    resolution_seconds,
)
from .http import (
    DEFAULT_REST_BASE_URL,
    DEFAULT_WS_PRIVATE_URL,
    DEFAULT_WS_PUBLIC_URL,
    DeltaApiError,
    DeltaCredentials,
    DeltaExchangeError,
    DeltaHttpClient,
    DeltaHttpError,
    DeltaRateLimitError,
    DeltaSignatureExpiredError,
    DeltaUnauthorizedError,
    generate_signature,
)

__all__ = [
    "CANDLE_RESOLUTION_SECONDS",
    "DEFAULT_REST_BASE_URL",
    "DEFAULT_WS_PRIVATE_URL",
    "DEFAULT_WS_PUBLIC_URL",
    "MAX_CANDLES_PER_REQUEST",
    "DeltaApiError",
    "DeltaCredentials",
    "DeltaExchangeClient",
    "DeltaExchangeError",
    "DeltaHttpClient",
    "DeltaHttpError",
    "DeltaRateLimitError",
    "DeltaSignatureExpiredError",
    "DeltaUnauthorizedError",
    "DeltaWebSocketStream",
    "candle_windows",
    "generate_signature",
    "resolution_seconds",
]
