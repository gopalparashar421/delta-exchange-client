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


@pytest.mark.asyncio
async def test_fetch_ohlcv_batches_under_request_limit() -> None:
    client = DeltaExchangeClient()
    client.get_ohlcv = AsyncMock(side_effect=[[1], [2], [3]])

    rows = await client.fetch_ohlcv(
        symbol="ETHUSD", resolution="1m", start=0, end=250, bar_seconds=1, max_candles=100
    )

    assert rows == [1, 2, 3]
    assert [call.kwargs["start"] for call in client.get_ohlcv.await_args_list] == [0, 100, 200]
    assert [call.kwargs["end"] for call in client.get_ohlcv.await_args_list] == [100, 200, 250]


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
