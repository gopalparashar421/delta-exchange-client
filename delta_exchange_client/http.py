from __future__ import annotations

import hashlib
import hmac
import json
import logging
import time
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode, urljoin
from urllib.request import Request, urlopen

import aiohttp
from tenacity import RetryCallState, retry, retry_if_exception, wait_exponential

logger = logging.getLogger(__name__)

DEFAULT_REST_BASE_URL = "https://api.india.delta.exchange"
DEFAULT_WS_PUBLIC_URL = "wss://public-socket.india.delta.exchange"
DEFAULT_WS_PRIVATE_URL = "wss://socket.india.delta.exchange"


class DeltaExchangeError(Exception):
    """Base error for Delta Exchange client failures."""


class DeltaHttpError(DeltaExchangeError):
    def __init__(
        self,
        *,
        status_code: int,
        message: str,
        url: str | None = None,
        response_text: str | None = None,
        rate_limit_reset_ms: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.url = url
        self.response_text = response_text
        self.rate_limit_reset_ms = rate_limit_reset_ms


class DeltaApiError(DeltaExchangeError):
    def __init__(
        self,
        *,
        code: str | None,
        message: str,
        raw_error: Any = None,
        request_id: str | None = None,
    ) -> None:
        super().__init__(f"{code + ': ' if code else ''}{message}")
        self.code = code
        self.message = message
        self.raw_error = raw_error
        self.request_id = request_id


class DeltaSignatureExpiredError(DeltaApiError):
    """Raised when Delta rejects an expired request signature."""


class DeltaUnauthorizedError(DeltaApiError):
    """Raised when Delta rejects API credentials."""


class DeltaRateLimitError(DeltaHttpError):
    """Raised when Delta returns HTTP 429."""


@dataclass(frozen=True)
class DeltaCredentials:
    api_key: str
    api_secret: str


def generate_signature(secret: str, message: str) -> str:
    return hmac.new(secret.encode(), message.encode(), hashlib.sha256).hexdigest()


def _json_dumps_compact(payload: Any) -> str:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def _build_query_string(params: dict[str, Any] | None) -> str:
    if not params:
        return ""
    items: list[tuple[str, Any]] = []
    for key in sorted(params):
        value = params[key]
        if value is None:
            continue
        values = value if isinstance(value, list | tuple) else (value,)
        items.extend((key, item) for item in values if item is not None)
    return "?" + urlencode(items, doseq=True) if items else ""


def _split_path_query(path: str) -> tuple[str, str]:
    if "?" not in path:
        return path, ""
    path_only, query = path.split("?", 1)
    return path_only, "?" + query


def _try_parse_json(text: str) -> Any | None:
    if not text:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return None


class DeltaHttpClient:
    """Signed Delta Exchange HTTP transport with async retries.

    Credentials are explicit and optional; no application settings or environment
    variables are read by this library. Signatures use method + Unix-seconds
    timestamp + request path + query string + compact JSON body.
    """

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_REST_BASE_URL.rstrip("/"),
        credentials: DeltaCredentials | None = None,
        user_agent: str = "delta-exchange-client",
        timeout_s: float = 30.0,
        max_retries: int = 3,
        retry_base_delay_s: float = 1.0,
        retry_max_delay_s: float = 60.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.credentials = credentials
        self.user_agent = user_agent
        self.timeout_s = timeout_s
        self.max_retries = max_retries
        self.retry_base_delay_s = retry_base_delay_s
        self.retry_max_delay_s = retry_max_delay_s

    def _timestamp(self) -> str:
        return str(int(time.time()))

    def _require_credentials(self) -> DeltaCredentials:
        if not self.credentials or not self.credentials.api_key or not self.credentials.api_secret:
            raise DeltaExchangeError("Authenticated request requires Delta API credentials")
        return self.credentials

    def _signature(self, method: str, timestamp: str, path: str, query: str, body: str) -> str:
        credentials = self._require_credentials()
        return generate_signature(
            credentials.api_secret,
            method.upper() + timestamp + path + query + body,
        )

    def _headers(
        self, method: str, path: str, query: str, body: str, require_auth: bool
    ) -> dict[str, str]:
        headers = {
            "User-Agent": self.user_agent,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        if require_auth:
            credentials = self._require_credentials()
            timestamp = self._timestamp()
            headers.update(
                {
                    "api-key": credentials.api_key,
                    "timestamp": timestamp,
                    "signature": self._signature(method, timestamp, path, query, body),
                }
            )
        return headers

    @staticmethod
    def _extract_api_error(payload: Any) -> tuple[str | None, str, Any, str | None]:
        request_id = None
        raw_error = None
        code = None
        message = "Unknown API error"
        if isinstance(payload, dict):
            request_id = payload.get("request_id") or payload.get("requestId")
            raw_error = payload.get("error") or payload.get("errors")
            if isinstance(raw_error, str):
                code = raw_error
                message = str(payload.get("message") or payload.get("error_description") or raw_error)
            elif isinstance(raw_error, dict):
                code = raw_error.get("code") or raw_error.get("error")
                raw_message = raw_error.get("message") or payload.get("message")
                if raw_message:
                    message = str(raw_message)
                elif code:
                    message = str(code).replace("_", " ").title()
                context = raw_error.get("context")
                if context and not raw_message:
                    message = f"{message} ({context})"
            elif payload.get("message"):
                message = str(payload["message"])
        return code, message, raw_error, request_id

    @classmethod
    def _raise_for_api_payload(cls, payload: Any) -> None:
        if isinstance(payload, list):
            if payload and isinstance(payload[0], dict) and ("error" in payload[0] or "errors" in payload[0]):
                cls._raise_api_error(payload[0])
            return
        if not isinstance(payload, dict):
            raise DeltaApiError(code=None, message="Unexpected response format", raw_error=payload)
        if payload.get("success") is True:
            return
        if payload.get("success") is False or "error" in payload or "errors" in payload:
            cls._raise_api_error(payload)

    @classmethod
    def _raise_api_error(cls, payload: Any) -> None:
        code, message, raw_error, request_id = cls._extract_api_error(payload)
        code_lower = (code or "").lower()
        message_lower = message.lower()
        error_type: type[DeltaApiError] = DeltaApiError
        if code_lower in {"signatureexpired", "expired_signature"} or "signature has expired" in message_lower or "expired signature" in message_lower:
            error_type = DeltaSignatureExpiredError
        elif code_lower in {"invalidapikey", "unauthorizedapiaccess", "invalid_api_key", "unauthorized"}:
            error_type = DeltaUnauthorizedError
        raise error_type(code=code, message=message, raw_error=raw_error, request_id=request_id)

    def _normalize_request(
        self, path: str, params: dict[str, Any] | None
    ) -> tuple[str, str, str]:
        if "?" in path:
            path_only, query = _split_path_query(path)
            if params:
                raise DeltaExchangeError("Use either inline query parameters or params, not both")
        else:
            path_only, query = path, _build_query_string(params)
        url = urljoin(self.base_url + "/", path_only.lstrip("/") + query)
        return path_only, query, url

    @staticmethod
    def _is_retryable(exc: BaseException) -> bool:
        return isinstance(exc, DeltaRateLimitError) or (
            isinstance(exc, DeltaHttpError) and exc.status_code >= 500
        ) or isinstance(exc, (aiohttp.ClientError, TimeoutError)) or type(exc) is DeltaExchangeError

    def _retry_stop(self, state: RetryCallState) -> bool:
        return state.attempt_number >= self.max_retries + 1

    def _retry_wait(self, state: RetryCallState) -> float:
        exc = state.outcome.exception() if state.outcome else None
        if isinstance(exc, DeltaRateLimitError) and exc.rate_limit_reset_ms:
            delay = exc.rate_limit_reset_ms / 1000.0 - time.time()
            return max(0.0, min(delay, self.retry_max_delay_s))
        return float(wait_exponential(
            multiplier=self.retry_base_delay_s,
            min=self.retry_base_delay_s,
            max=self.retry_max_delay_s,
        )(state))

    def _before_sleep(self, state: RetryCallState) -> None:
        logger.warning(
            "Retrying %s %s (attempt %s/%s) due to: %s",
            state.args[1], state.args[2], state.attempt_number, self.max_retries,
            state.outcome.exception() if state.outcome else None,
        )

    async def _execute(
        self, method: str, path: str, query: str, url: str, body: str,
        headers: dict[str, str], timeout_s: float | None,
    ) -> Any:
        timeout = aiohttp.ClientTimeout(total=timeout_s or self.timeout_s)
        async with (
            aiohttp.ClientSession(timeout=timeout) as session,
            session.request(method.upper(), url, data=body or None, headers=headers) as response,
        ):
            text = await response.text()
            payload = _try_parse_json(text)
            if response.status == 429:
                try:
                    reset_ms = int(response.headers.get("X-RATE-LIMIT-RESET") or "")
                except ValueError:
                    reset_ms = None
                if isinstance(payload, dict):
                    self._raise_for_api_payload(payload)
                raise DeltaRateLimitError(
                    status_code=response.status, message="Rate limit exceeded", url=url,
                    response_text=text, rate_limit_reset_ms=reset_ms,
                )
            if response.status == 502:
                raise DeltaHttpError(
                    status_code=502, message="Scheduled Delta Exchange Maintenance (HTTP 502)",
                    url=url, response_text=text,
                )
            if response.status < 200 or response.status >= 300:
                if isinstance(payload, dict):
                    self._raise_for_api_payload(payload)
                raise DeltaHttpError(
                    status_code=response.status, message=f"HTTP {response.status} from Delta Exchange",
                    url=url, response_text=text,
                )
            data = payload if payload is not None else {}
            self._raise_for_api_payload(data)
            return data.get("result", data) if isinstance(data, dict) else data

    @retry(
        stop=lambda state: state.args[0]._retry_stop(state),
        wait=lambda state: state.args[0]._retry_wait(state),
        retry=retry_if_exception(lambda exc: DeltaHttpClient._is_retryable(exc)),
        before_sleep=lambda state: state.args[0]._before_sleep(state),
        reraise=True,
    )
    async def request_async(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | list[Any] | None = None,
        require_auth: bool = False,
        timeout_s: float | None = None,
    ) -> Any:
        body = _json_dumps_compact(payload) if payload is not None else ""
        path_only, query, url = self._normalize_request(path, params)
        headers = self._headers(method, path_only, query, body, require_auth)
        try:
            return await self._execute(method, path_only, query, url, body, headers, timeout_s)
        except aiohttp.ClientConnectorError as exc:
            raise DeltaExchangeError(f"Delta connection failed: {exc}") from exc
        except (DeltaExchangeError, aiohttp.ClientError):
            raise
        except Exception as exc:
            raise DeltaExchangeError(f"Delta request failed: {exc}") from exc

    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        payload: dict[str, Any] | list[Any] | None = None,
        require_auth: bool = False,
        timeout_s: float | None = None,
    ) -> Any:
        body = _json_dumps_compact(payload) if payload is not None else ""
        path_only, query, url = self._normalize_request(path, params)
        headers = self._headers(method, path_only, query, body, require_auth)
        request = Request(
            url=url, method=method.upper(), data=body.encode() if body else None, headers=headers
        )
        try:
            with urlopen(request, timeout=timeout_s or self.timeout_s) as response:
                raw = response.read().decode("utf-8")
        except HTTPError as exc:
            raw = exc.read().decode("utf-8") if hasattr(exc, "read") else ""
            parsed = _try_parse_json(raw)
            if isinstance(parsed, dict):
                self._raise_for_api_payload(parsed)
            raise DeltaHttpError(
                status_code=exc.code,
                message=f"HTTP {exc.code} from Delta Exchange",
                url=url,
                response_text=raw,
            ) from exc
        except Exception as exc:
            raise DeltaExchangeError(f"Delta request failed: {exc}") from exc
        data = _try_parse_json(raw) or {}
        self._raise_for_api_payload(data)
        return data.get("result", data) if isinstance(data, dict) else data
