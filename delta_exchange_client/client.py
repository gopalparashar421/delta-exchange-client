from __future__ import annotations

import asyncio
from typing import Any

import websockets

from .http import (
    DEFAULT_WS_PRIVATE_URL,
    DEFAULT_WS_PUBLIC_URL,
    DeltaCredentials,
    DeltaExchangeError,
    DeltaHttpClient,
    DeltaUnauthorizedError,
    _json_dumps_compact,
    generate_signature,
)

MAX_CANDLES_PER_REQUEST = 2000
DEFAULT_MAX_CONCURRENCY = 8
CANDLE_RESOLUTION_SECONDS: dict[str, int] = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1_800,
    "1h": 3_600,
    "2h": 7_200,
    "4h": 14_400,
    "6h": 21_600,
    "1d": 86_400,
    "1w": 604_800,
}


def resolution_seconds(resolution: str) -> int:
    """Length of one candle of a Delta ``resolution`` such as ``"5m"``."""
    try:
        return CANDLE_RESOLUTION_SECONDS[resolution]
    except KeyError:
        raise ValueError(f"unsupported candle resolution: {resolution!r}") from None


def candle_windows(start: int, end: int, *, bar_seconds: int, max_candles: int) -> list[tuple[int, int]]:
    """Split ``[start, end]`` into non-overlapping inclusive windows of at most ``max_candles`` candles."""
    if bar_seconds <= 0 or max_candles <= 0:
        raise ValueError("bar_seconds and max_candles must be positive")
    windows: list[tuple[int, int]] = []
    cursor = start
    while cursor <= end:
        right = min(cursor + (max_candles - 1) * bar_seconds, end)
        windows.append((cursor, right))
        cursor = right + bar_seconds
    return windows


class DeltaExchangeClient(DeltaHttpClient):
    """Delta v2 REST client and WebSocket protocol helpers.

    This class returns raw decoded exchange data. Applications can layer their
    own schemas, DataFrame conversions, and state handling on top.
    """

    def __init__(
        self,
        *,
        ws_url: str = DEFAULT_WS_PUBLIC_URL,
        ws_private_url: str = DEFAULT_WS_PRIVATE_URL,
        credentials: DeltaCredentials | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(credentials=credentials, **kwargs)
        self.ws_url = ws_url
        self.ws_private_url = ws_private_url

    async def get_products(
        self,
        *,
        contract_types: str | None = "perpetual_futures",
        states: str | None = None,
        after: str | None = None,
        before: str | None = None,
        page_size: int | None = None,
    ) -> list[dict[str, Any]]:
        params = {
            key: value for key, value in {
                "contract_types": contract_types,
                "states": states,
                "after": after,
                "before": before,
                "page_size": page_size,
            }.items() if value is not None
        }
        result = await self.request_async("GET", "/v2/products", params=params or None)
        return result if isinstance(result, list) else []

    async def get_product(self, symbol: str) -> Any:
        return await self.request_async("GET", f"/v2/products/{symbol}")

    async def get_ticker(self, symbol: str) -> Any:
        return await self.request_async("GET", f"/v2/tickers/{symbol}")

    async def get_tickers(self, *, contract_types: str | None = None) -> Any:
        params = {"contract_types": contract_types} if contract_types else None
        return await self.request_async("GET", "/v2/tickers", params=params)

    async def get_ohlcv(
        self, *, symbol: str, resolution: str = "1h", start: int, end: int
    ) -> Any:
        return await self.request_async(
            "GET", "/v2/history/candles",
            params={"resolution": resolution, "symbol": symbol, "start": start, "end": end},
        )

    async def fetch_ohlcv(
        self,
        *,
        symbol: str,
        resolution: str,
        start: int,
        end: int,
        bar_seconds: int | None = None,
        max_candles: int = MAX_CANDLES_PER_REQUEST,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    ) -> list[dict[str, Any]]:
        """Fetch candle rows for ``[start, end]`` (inclusive, epoch seconds), ascending by ``time``.

        The range is split into non-overlapping requests of at most ``max_candles`` candles
        that run with at most ``max_concurrency`` in flight. Rows are de-duplicated by
        candle ``time``. ``bar_seconds`` defaults to the length of ``resolution``.
        """
        if bar_seconds is None:
            bar_seconds = resolution_seconds(resolution)
        if max_concurrency <= 0:
            raise ValueError("max_concurrency must be positive")
        if end < start:
            return []
        gate = asyncio.Semaphore(max_concurrency)

        async def window(left: int, right: int) -> list[dict[str, Any]]:
            async with gate:
                rows = await self.get_ohlcv(symbol=symbol, resolution=resolution, start=left, end=right)
            if not isinstance(rows, list):
                raise DeltaExchangeError(f"candle history for {symbol} returned {type(rows).__name__}, expected a list")
            return rows

        parts = await asyncio.gather(*(
            window(left, right)
            for left, right in candle_windows(start, end, bar_seconds=bar_seconds, max_candles=max_candles)
        ))
        by_time: dict[int, dict[str, Any]] = {}
        for part in parts:
            for row in part:
                by_time.setdefault(int(row["time"]), row)
        return [by_time[t] for t in sorted(by_time)]

    async def fetch_funding_ohlcv(
        self, *, symbol: str, resolution: str, start: int, end: int, **kwargs: Any
    ) -> list[dict[str, Any]]:
        """Funding-rate candles (``FUNDING:{symbol}``); values are the funding rate in percent."""
        return await self.fetch_ohlcv(
            symbol=f"FUNDING:{symbol}", resolution=resolution, start=start, end=end, **kwargs
        )

    async def fetch_mark_price_ohlcv(
        self, *, symbol: str, resolution: str, start: int, end: int, **kwargs: Any
    ) -> list[dict[str, Any]]:
        """Mark-price candles (``MARK:{symbol}``)."""
        return await self.fetch_ohlcv(
            symbol=f"MARK:{symbol}", resolution=resolution, start=start, end=end, **kwargs
        )

    async def fetch_open_interest_ohlcv(
        self, *, symbol: str, resolution: str, start: int, end: int, **kwargs: Any
    ) -> list[dict[str, Any]]:
        """Open-interest candles (``OI:{symbol}``); values are in the underlying asset, not contracts."""
        return await self.fetch_ohlcv(
            symbol=f"OI:{symbol}", resolution=resolution, start=start, end=end, **kwargs
        )

    async def get_orders(self, *, product_id: int | None = None, state: str | None = None) -> Any:
        params = {key: value for key, value in {"product_id": product_id, "state": state}.items() if value is not None}
        return await self.request_async("GET", "/v2/orders", params=params or None, require_auth=True)

    async def get_positions(self, *, product_id: int | None = None) -> Any:
        params = {"product_id": product_id} if product_id is not None else None
        return await self.request_async("GET", "/v2/positions", params=params, require_auth=True)

    async def get_positions_margined(self, *, product_id: int | None = None) -> Any:
        params = {"product_id": product_id} if product_id is not None else None
        return await self.request_async(
            "GET", "/v2/positions/margined", params=params, require_auth=True
        )

    async def get_orders_history(
        self,
        *,
        product_id: int | None = None,
        after: str | None = None,
        before: str | None = None,
        page_size: int | None = None,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> Any:
        params = {
            key: value for key, value in {
                "product_id": product_id, "after": after, "before": before,
                "page_size": page_size, "start_time": start_time, "end_time": end_time,
            }.items() if value is not None
        }
        return await self.request_async(
            "GET", "/v2/orders/history", params=params or None, require_auth=True
        )

    async def get_fills(
        self,
        *,
        product_id: int | None = None,
        after: str | None = None,
        before: str | None = None,
        page_size: int | None = None,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> Any:
        params = {
            key: value for key, value in {
                "product_id": product_id, "after": after, "before": before,
                "page_size": page_size, "start_time": start_time, "end_time": end_time,
            }.items() if value is not None
        }
        return await self.request_async("GET", "/v2/fills", params=params or None, require_auth=True)

    async def get_wallet_transactions(
        self,
        *,
        after: str | None = None,
        before: str | None = None,
        page_size: int | None = None,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> Any:
        params = {
            key: value for key, value in {
                "after": after, "before": before, "page_size": page_size,
                "start_time": start_time, "end_time": end_time,
            }.items() if value is not None
        }
        return await self.request_async(
            "GET", "/v2/wallet/transactions", params=params or None, require_auth=True
        )

    async def get_product_leverage(self, product_id: int) -> Any:
        if product_id is None:
            raise DeltaExchangeError("get_product_leverage: product_id required")
        return await self.request_async(
            "GET", f"/v2/products/{product_id}/orders/leverage", require_auth=True
        )

    async def get_order(self, order_id: str | int) -> Any:
        return await self.request_async("GET", f"/v2/orders/{order_id}", require_auth=True)

    async def get_l2_order_book(self, symbol: str, *, depth: int | None = None) -> Any:
        params = {"depth": depth} if depth is not None else None
        return await self.request_async("GET", f"/v2/l2orderbook/{symbol}", params=params)

    async def get_recent_trades(self, symbol: str) -> list[dict[str, Any]]:
        result = await self.request_async("GET", f"/v2/trades/{symbol.upper()}")
        return result if isinstance(result, list) else []

    async def get_balance(self) -> Any:
        return await self.request_async("GET", "/v2/wallet/balances", require_auth=True)

    @staticmethod
    def _payload_dict(payload: Any) -> dict[str, Any]:
        if hasattr(payload, "model_dump"):
            return payload.model_dump(exclude_none=True)
        if isinstance(payload, dict):
            return payload
        raise TypeError("payload must be a dict or expose model_dump()")

    async def place_order(self, payload: Any) -> Any:
        return await self.request_async(
            "POST", "/v2/orders", payload=self._payload_dict(payload), require_auth=True
        )

    async def edit_order(self, payload: Any) -> Any:
        return await self.request_async(
            "PUT", "/v2/orders", payload=self._payload_dict(payload), require_auth=True
        )

    async def cancel_order(self, order_id: str | int, *, product_id: int | None = None) -> Any:
        payload: dict[str, Any] = {"id": int(order_id)}
        if product_id is not None:
            payload["product_id"] = product_id
        return await self.request_async("DELETE", "/v2/orders", payload=payload, require_auth=True)

    async def place_bracket_order(self, payload: Any) -> Any:
        return await self.request_async(
            "PUT", "/v2/orders/bracket", payload=self._payload_dict(payload), require_auth=True
        )

    def ws_auth_message(self) -> str:
        credentials = self._require_credentials()
        timestamp = self._timestamp()
        signature = generate_signature(credentials.api_secret, "GET" + timestamp + "/live")
        return _json_dumps_compact({
            "type": "key-auth",
            "payload": {
                "api-key": credentials.api_key,
                "timestamp": timestamp,
                "signature": signature,
            },
        })

    async def ws_connect(self, *, url: str | None = None, open_timeout_s: float = 30.0) -> Any:
        """Open a socket; authentication and subscription remain explicit."""
        return await websockets.connect(url or self.ws_url, open_timeout=open_timeout_s)

    @staticmethod
    def ws_subscribe_message(channels: list[dict[str, Any]]) -> str:
        return _json_dumps_compact({"type": "subscribe", "payload": {"channels": channels}})

    async def ws_connect_private(self, *, open_timeout_s: float = 30.0) -> Any:
        return await self.ws_connect(url=self.ws_private_url, open_timeout_s=open_timeout_s)


class DeltaWebSocketStream:
    """Generic reconnecting Delta WebSocket stream with heartbeat supervision.

    ``on_message`` receives parsed JSON objects. Channel-specific routing and
    application state are intentionally left to the caller.
    """

    def __init__(
        self,
        client: DeltaExchangeClient,
        channels: list[dict[str, Any]],
        on_message: Any,
        *,
        private: bool = False,
        reconnect_max_delay_s: float = 30.0,
        heartbeat_timeout_s: float = 35.0,
    ) -> None:
        self.client = client
        self.channels = channels
        self.on_message = on_message
        self.private = private
        self.reconnect_max_delay_s = reconnect_max_delay_s
        self.heartbeat_timeout_s = heartbeat_timeout_s
        self._stop = asyncio.Event()
        self._ws: Any = None

    def stop(self) -> None:
        self._stop.set()
        if self._ws is not None:
            asyncio.create_task(self._ws.close())

    async def run(self) -> None:
        """Run until stop is requested, reconnecting after transient closure."""
        if self.private:
            self.client._require_credentials()
        delay = 1.0
        self._stop.clear()
        while not self._stop.is_set():
            try:
                await self._run_session()
                delay = 1.0
            except asyncio.CancelledError:
                raise
            except DeltaUnauthorizedError:
                raise
            except Exception:
                if self._stop.is_set():
                    break
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, self.reconnect_max_delay_s)

    async def _run_session(self) -> None:
        ws = await (
            self.client.ws_connect_private() if self.private else self.client.ws_connect()
        )
        self._ws = ws
        last_heartbeat = asyncio.get_running_loop().time()
        try:
            async with ws:
                await ws.send('{"type":"enable_heartbeat"}')
                if self.private:
                    await ws.send(self.client.ws_auth_message())
                else:
                    await self._subscribe(ws)
                while not self._stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                    except TimeoutError:
                        if asyncio.get_running_loop().time() - last_heartbeat > self.heartbeat_timeout_s:
                            raise DeltaExchangeError("WebSocket heartbeat timed out")
                        continue
                    import json
                    message = json.loads(raw)
                    if not isinstance(message, dict):
                        continue
                    if message.get("type") == "heartbeat":
                        last_heartbeat = asyncio.get_running_loop().time()
                    elif self.private and message.get("type") == "key-auth":
                        if not message.get("success"):
                            raise DeltaUnauthorizedError(
                                code=str(message.get("status") or "websocket_auth_failed"),
                                message=str(message.get("message") or "Private WebSocket authentication failed"),
                                raw_error=message,
                            )
                        await self._subscribe(ws)
                    result = self.on_message(message)
                    if asyncio.iscoroutine(result):
                        await result
        finally:
            self._ws = None

    async def _subscribe(self, ws: Any) -> None:
        if self.channels:
            await ws.send(self.client.ws_subscribe_message(self.channels))
