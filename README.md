# delta-exchange-client

A standalone Python client for Delta Exchange v2 REST and WebSocket APIs. It provides
signed HTTP requests, common market/account endpoints, raw candle history fetching,
WebSocket authentication/subscriptions, and a reconnecting heartbeat-aware stream.

The library does not read environment variables or application configuration. Pass
credentials explicitly for private endpoints:

```python
from delta_exchange_client import DeltaCredentials, DeltaExchangeClient

client = DeltaExchangeClient(
    credentials=DeltaCredentials(api_key="...", api_secret="..."),
)
products = await client.get_products()
candles = await client.fetch_ohlcv(
    symbol="ETHUSD", resolution="1m", start=1_700_000_000,
    end=1_700_003_600, bar_seconds=60,
)
```

For streaming, pass channel definitions and an async message callback to
`DeltaWebSocketStream`. This layer yields decoded exchange messages; it deliberately
does not impose application schemas or mutate application state.

Install from PyPI after publishing:

```text
pip install delta-exchange-client
```
