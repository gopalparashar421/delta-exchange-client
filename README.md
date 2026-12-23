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
    symbol="ETHUSD", resolution="1m", start=1_700_000_000, end=1_700_003_600,
)
```

`fetch_ohlcv` treats `start` and `end` as inclusive candle times (epoch seconds). It splits
the range into non-overlapping requests of at most 2,000 candles, runs at most
`max_concurrency` (default 8) at a time, and returns rows de-duplicated by `time` in
ascending order. Delta itself returns each page newest first.

The same candle history serves derived series through symbol prefixes, with the same
batching:

| Method | Delta symbol | Values |
| --- | --- | --- |
| `fetch_funding_ohlcv` | `FUNDING:{symbol}` | Funding rate in percent |
| `fetch_mark_price_ohlcv` | `MARK:{symbol}` | Mark price |
| `fetch_open_interest_ohlcv` | `OI:{symbol}` | Open interest in the underlying asset (not contracts) |

For streaming, pass channel definitions and an async message callback to
`DeltaWebSocketStream`. This layer yields decoded exchange messages; it deliberately
does not impose application schemas or mutate application state.

Install from PyPI after publishing:

```text
pip install delta-exchange-client
```
