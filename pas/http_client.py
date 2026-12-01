from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import requests


RETRYABLE_STATUSES = {429, 500, 502, 503, 504}
SENSITIVE_PARAMS = {"key", "registrationkey", "api_key", "token"}


def redact_url(url: str) -> str:
    """Удаляет секретные query-параметры перед журналированием."""
    parts = urlsplit(url)
    query = [
        (key, "***" if key.lower() in SENSITIVE_PARAMS else value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
    ]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


@dataclass
class HttpResult:
    content: bytes
    status_code: int
    attempts: int
    url: str
    headers: dict[str, Any]


class HttpError(RuntimeError):
    def __init__(
        self,
        error_type: str,
        message: str,
        *,
        attempts: int,
        url: str,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.attempts = attempts
        self.url = redact_url(url)
        self.status_code = status_code


class HttpClient:
    def __init__(self, settings: dict[str, Any], session: requests.Session | None = None) -> None:
        self.timeout = (float(settings["timeout_connect"]), float(settings["timeout_read"]))
        self.retries = int(settings["retries"])
        self.backoff = float(settings["backoff_seconds"])
        self.max_response_bytes = int(settings["max_response_bytes"])
        self.max_retry_after = float(settings.get("max_retry_after_seconds", 10))
        self.session = session or requests.Session()
        self.session.headers.update({
            "User-Agent": settings.get("user_agent", "pas-educational-project/1.0"),
            "Accept": "*/*",
        })

    def request(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        max_bytes: int | None = None,
    ) -> HttpResult:
        max_bytes = max_bytes or self.max_response_bytes
        last_error: HttpError | None = None
        for attempt in range(1, self.retries + 1):
            response = None
            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json_body,
                    headers=headers,
                    timeout=self.timeout,
                    stream=True,
                    allow_redirects=True,
                )
                status = int(response.status_code)
                response_url = redact_url(response.url)
                if status in RETRYABLE_STATUSES:
                    retry_after = response.headers.get("Retry-After")
                    response.close()
                    last_error = HttpError(
                        "rate_limit" if status == 429 else "http_status",
                        f"Источник вернул HTTP {status}",
                        attempts=attempt,
                        url=response_url,
                        status_code=status,
                    )
                    if attempt < self.retries:
                        self._sleep_before_retry(attempt, retry_after)
                        continue
                    raise last_error
                if status >= 400:
                    error_type = "unavailable" if status in {401, 403} else "http_status"
                    raise HttpError(
                        error_type,
                        f"Источник вернул HTTP {status}",
                        attempts=attempt,
                        url=response_url,
                        status_code=status,
                    )

                chunks: list[bytes] = []
                size = 0
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    size += len(chunk)
                    if size > max_bytes:
                        raise HttpError(
                            "too_large",
                            f"Ответ превысил ограничение {max_bytes} байт",
                            attempts=attempt,
                            url=response_url,
                            status_code=status,
                        )
                    chunks.append(chunk)
                result = HttpResult(
                    content=b"".join(chunks),
                    status_code=status,
                    attempts=attempt,
                    url=response_url,
                    headers=dict(response.headers),
                )
                response.close()
                return result
            except HttpError as exc:
                if response is not None:
                    response.close()
                raise exc
            except requests.Timeout as exc:
                if response is not None:
                    response.close()
                last_error = HttpError(
                    "timeout", f"Таймаут обращения к источнику: {exc}",
                    attempts=attempt, url=url,
                )
            except requests.ConnectionError as exc:
                if response is not None:
                    response.close()
                last_error = HttpError(
                    "connection", f"Ошибка соединения: {exc}",
                    attempts=attempt, url=url,
                )
            except requests.RequestException as exc:
                if response is not None:
                    response.close()
                last_error = HttpError(
                    "unexpected", f"Ошибка HTTP-запроса: {exc}",
                    attempts=attempt, url=url,
                )
            if attempt < self.retries:
                self._sleep_before_retry(attempt, None)
        assert last_error is not None
        raise last_error

    def get(self, url: str, **kwargs: Any) -> HttpResult:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> HttpResult:
        return self.request("POST", url, **kwargs)

    def _sleep_before_retry(self, attempt: int, retry_after: str | None) -> None:
        delay = self.backoff * (2 ** (attempt - 1))
        if retry_after:
            try:
                delay = max(delay, min(float(retry_after), self.max_retry_after))
            except ValueError:
                pass
        if delay > 0:
            time.sleep(delay)
