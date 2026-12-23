import asyncio
import hashlib
import hmac
import json
from unittest.mock import AsyncMock

import pytest

from delta_exchange_client import (
    DeltaCredentials,
    DeltaExchangeClient,
    DeltaExchangeError,
    DeltaWebSocketStream,
    candle_windows,
    resolution_seconds,
)


def test_signature_matches_hmac_sha256() -> None:
    client = DeltaExchangeClient(
        credentials=DeltaCredentials(api_key="key", api_secret="secret"),
    )
    headers = client._headers("GET", "/v2/products", "?a=1", "", True)
    expected = hmac.new(
        b"secret", b"GET" + headers["timestamp"].encode() + b"/v2/products?a=1", hashlib.sha256
    ).hexdigest()
    assert headers["signature"] == expected
    assert headers["api-key"] == "key"


def test_query_parameters_are_deterministic_and_repeat_list_values() -> None:
    client = DeltaExchangeClient()
    path, query, url = client._normalize_request(
        "/v2/products", {"z": "last", "a": ["x y", "z"], "ignore": None}
    )
    assert path == "/v2/products"
    assert query == "?a=x+y&a=z&z=last"
    assert url.endswith(query)


def test_private_auth_and_subscription_messages_are_json() -> None:
    client = DeltaExchangeClient(
        credentials=DeltaCredentials(api_key="key", api_secret="secret"),
    )
    auth = json.loads(client.ws_auth_message())
    subscribe = json.loads(client.ws_subscribe_message([{"name": "ticker", "symbols": ["ETHUSD"]}]))
    assert auth["type"] == "key-auth"
    assert auth["payload"]["api-key"] == "key"
    assert subscribe == {
        "type": "subscribe",
        "payload": {"channels": [{"name": "ticker", "symbols": ["ETHUSD"]}]},
    }


def test_candle_windows_are_inclusive_and_never_overlap() -> None:
    assert candle_windows(0, 250, bar_seconds=1, max_candles=100) == [(0, 99), (100, 199), (200, 250)]
    assert candle_windows(0, 600, bar_seconds=300, max_candles=2) == [(0, 300), (600, 600)]
    assert candle_windows(60, 60, bar_seconds=60, max_candles=2000) == [(60, 60)]
    assert candle_windows(61, 60, bar_seconds=60, max_candles=2000) == []
    with pytest.raises(ValueError):
        candle_windows(0, 10, bar_seconds=0, max_candles=10)


def test_resolution_seconds_rejects_unknown_resolution() -> None:
    assert resolution_seconds("5m") == 300
    assert resolution_seconds("1d") == 86_400
    with pytest.raises(ValueError, match="7m"):
        resolution_seconds("7m")


def _candles_between(times: dict[tuple[int, int], list[int]]):
    async def get_ohlcv(*, symbol: str, resolution: str, start: int, end: int):
        return [{"time": t, "close": float(t)} for t in reversed(times[(start, end)])]  # Delta pages are newest first

    return get_ohlcv


@pytest.mark.asyncio
async def test_fetch_ohlcv_batches_under_request_limit() -> None:
    client = DeltaExchangeClient()
    client.get_ohlcv = AsyncMock(
        side_effect=_candles_between({(0, 99): [0, 50], (100, 199): [100, 150], (200, 250): [200, 250]})
    )

    rows = await client.fetch_ohlcv(
        symbol="ETHUSD", resolution="1m", start=0, end=250, bar_seconds=1, max_candles=100
    )

    assert [row["time"] for row in rows] == [0, 50, 100, 150, 200, 250]
    calls = sorted((c.kwargs["start"], c.kwargs["end"]) for c in client.get_ohlcv.await_args_list)
    assert calls == [(0, 99), (100, 199), (200, 250)]


@pytest.mark.asyncio
async def test_fetch_ohlcv_derives_bar_seconds_and_fetches_a_single_candle() -> None:
    client = DeltaExchangeClient()
    client.get_ohlcv = AsyncMock(side_effect=_candles_between({(300, 300): [300]}))

    rows = await client.fetch_ohlcv(symbol="ETHUSD", resolution="5m", start=300, end=300)

    assert rows == [{"time": 300, "close": 300.0}]
    assert await client.fetch_ohlcv(symbol="ETHUSD", resolution="5m", start=600, end=300) == []


@pytest.mark.asyncio
async def test_fetch_ohlcv_dedupes_rows_by_candle_time() -> None:
    client = DeltaExchangeClient()
    client.get_ohlcv = AsyncMock(side_effect=_candles_between({(0, 60): [0, 60], (120, 120): [60, 120]}))

    rows = await client.fetch_ohlcv(symbol="ETHUSD", resolution="1m", start=0, end=120, max_candles=2)

    assert [row["time"] for row in rows] == [0, 60, 120]


@pytest.mark.asyncio
async def test_fetch_ohlcv_bounds_concurrent_requests() -> None:
    in_flight = peak = 0

    async def get_ohlcv(*, symbol: str, resolution: str, start: int, end: int):
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0)
        in_flight -= 1
        return [{"time": start}]

    client = DeltaExchangeClient()
    client.get_ohlcv = get_ohlcv

    rows = await client.fetch_ohlcv(
        symbol="ETHUSD", resolution="1m", start=0, end=60 * 99, max_candles=1, max_concurrency=3
    )

    assert len(rows) == 100
    assert peak == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("method", "prefix"),
    [
        ("fetch_funding_ohlcv", "FUNDING:"),
        ("fetch_mark_price_ohlcv", "MARK:"),
        ("fetch_open_interest_ohlcv", "OI:"),
    ],
)
async def test_derived_candle_helpers_use_the_symbol_prefix(method: str, prefix: str) -> None:
    client = DeltaExchangeClient()
    client.get_ohlcv = AsyncMock(side_effect=_candles_between({(0, 300): [0, 300]}))

    rows = await getattr(client, method)(symbol="ETHUSD", resolution="5m", start=0, end=300)

    assert [row["time"] for row in rows] == [0, 300]
    assert client.get_ohlcv.await_args.kwargs == {
        "symbol": f"{prefix}ETHUSD", "resolution": "5m", "start": 0, "end": 300,
    }


@pytest.mark.asyncio
async def test_fetch_ohlcv_rejects_non_list_pages() -> None:
    client = DeltaExchangeClient()
    client.get_ohlcv = AsyncMock(return_value={"error": "unexpected"})
    with pytest.raises(DeltaExchangeError, match="expected a list"):
        await client.fetch_ohlcv(symbol="ETHUSD", resolution="1m", start=0, end=60)


@pytest.mark.asyncio
async def test_private_auth_rejects_missing_credentials() -> None:
    client = DeltaExchangeClient()
    with pytest.raises(DeltaExchangeError):
        client.ws_auth_message()


@pytest.mark.asyncio
async def test_private_stream_requires_credentials_before_reconnect_loop() -> None:
    stream = DeltaWebSocketStream(DeltaExchangeClient(), [], AsyncMock(), private=True)
    with pytest.raises(DeltaExchangeError):
        await stream.run()


@pytest.mark.asyncio
async def test_public_stream_sends_subscriptions_and_dispatches_messages() -> None:
    class FakeSocket:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def send(self, message: str) -> None:
            self.sent.append(message)

        async def recv(self) -> str:
            return json.dumps({"type": "ticker", "symbol": "ETHUSD"})

        async def close(self) -> None:
            return None

    client = DeltaExchangeClient()
    socket = FakeSocket()
    client.ws_connect = AsyncMock(return_value=socket)
    received: list[dict] = []
    stream: DeltaWebSocketStream

    async def on_message(message: dict) -> None:
        received.append(message)
        stream.stop()

    stream = DeltaWebSocketStream(
        client, [{"name": "ticker", "symbols": ["ETHUSD"]}], on_message
    )
    await stream._run_session()

    assert received == [{"type": "ticker", "symbol": "ETHUSD"}]
    assert json.loads(socket.sent[0]) == {"type": "enable_heartbeat"}
    assert json.loads(socket.sent[1])["type"] == "subscribe"
