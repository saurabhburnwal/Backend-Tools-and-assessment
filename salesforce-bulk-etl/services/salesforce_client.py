"""Salesforce Bulk API v2 client with OAuth2, sliding-window rate limiting, and exponential backoff."""

import random
import threading
import time
from collections import deque
from typing import Any, Callable, Dict, Iterator, Optional, Tuple

import httpx


class SalesforceAPIError(Exception):
    def __init__(self, message: str, status_code: Optional[int] = None):
        self.status_code = status_code
        super().__init__(message)


class SlidingWindowRateLimiter:
    def __init__(self, max_requests: int = 100, window_seconds: float = 10.0):
        self.max_requests = max(1, int(max_requests))
        self.window_seconds = float(window_seconds)
        self._timestamps: deque = deque()
        self._lock = threading.Lock()

    def acquire(self) -> float:
        waited = 0.0
        while True:
            with self._lock:
                now = time.monotonic()
                while self._timestamps and now - self._timestamps[0] >= self.window_seconds:
                    self._timestamps.popleft()
                if len(self._timestamps) < self.max_requests:
                    self._timestamps.append(now)
                    return waited
                sleep_for = self.window_seconds - (now - self._timestamps[0]) + 0.01
            time.sleep(sleep_for)
            waited += sleep_for


class SalesforceBulkClient:
    """Client for Salesforce OAuth2 + Bulk API v2 Query and Ingest endpoints."""

    RETRYABLE_STATUS = {429, 500, 502, 503, 504}

    def __init__(
        self,
        auth_url: str,
        instance_url: str,
        api_version: str = "v59.0",
        client_id: str = "",
        client_secret: str = "",
        access_token: str = "",
        timeout: float = 30.0,
        rate_limit_requests: int = 100,
        rate_limit_window_seconds: float = 10.0,
        max_retries: int = 5,
        retry_backoff_seconds: float = 0.5,
        transport: Optional[httpx.BaseTransport] = None,
    ):
        self.auth_url = auth_url
        self.instance_url = instance_url.rstrip("/")
        self.api_version = api_version
        self.client_id = client_id
        self.client_secret = client_secret
        self.access_token = access_token
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self.rate_limiter = SlidingWindowRateLimiter(rate_limit_requests, rate_limit_window_seconds)
        self.client = httpx.Client(timeout=timeout, transport=transport)

    def close(self) -> None:
        self.client.close()

    def authenticate(self) -> str:
        if self.access_token:
            return self.access_token
        resp = self.client.post(
            self.auth_url,
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
        )
        if resp.status_code >= 400:
            raise SalesforceAPIError(f"OAuth2 auth failed ({resp.status_code}): {resp.text}", resp.status_code)
        payload = resp.json()
        self.access_token = payload["access_token"]
        if payload.get("instance_url"):
            self.instance_url = payload["instance_url"].rstrip("/")
        return self.access_token

    def _headers(self) -> Dict[str, str]:
        if not self.access_token:
            self.authenticate()
        return {
            "Authorization": f"Bearer {self.access_token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _request_with_retry(
        self,
        method: str,
        path: str,
        json_body: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers_override: Optional[Dict[str, str]] = None,
        content: Optional[bytes] = None,
        on_retry: Optional[Callable[[int, float, str], None]] = None,
    ) -> httpx.Response:
        url = f"{self.instance_url}{path}"
        for attempt in range(self.max_retries + 1):
            self.rate_limiter.acquire()
            headers = self._headers()
            if headers_override:
                headers.update(headers_override)
            try:
                resp = self.client.request(
                    method, url, json=json_body, params=params, headers=headers, content=content
                )
            except httpx.RequestError as exc:
                if attempt >= self.max_retries:
                    raise SalesforceAPIError(f"Network error after {attempt} retries: {exc}") from exc
                delay = self._backoff_delay(attempt, None)
                if on_retry:
                    on_retry(attempt + 1, delay, f"network error: {exc}")
                time.sleep(delay)
                continue

            if resp.status_code == 401 and attempt == 0 and self.client_id and self.client_secret:
                # Token expired -> refresh once
                self.access_token = ""
                self.authenticate()
                continue

            if resp.status_code in self.RETRYABLE_STATUS and attempt < self.max_retries:
                delay = self._backoff_delay(attempt, resp.headers.get("Retry-After"))
                reason = f"HTTP {resp.status_code}: {resp.text[:160]}"
                if on_retry:
                    on_retry(attempt + 1, delay, reason)
                time.sleep(delay)
                continue

            if resp.status_code >= 400:
                raise SalesforceAPIError(
                    f"Salesforce Bulk API error ({resp.status_code}) at {path}: {resp.text[:300]}",
                    resp.status_code,
                )
            return resp
        raise SalesforceAPIError(f"Exhausted retries calling {path}")

    def _backoff_delay(self, attempt: int, retry_after: Optional[str]) -> float:
        if retry_after:
            try:
                return max(0.1, float(retry_after))
            except ValueError:
                pass
        base = self.retry_backoff_seconds * (2 ** attempt)
        jitter = random.uniform(0.0, 0.25 * self.retry_backoff_seconds)
        return round(base + jitter, 3)

    # ------------------------------------------------------------------ #
    # Bulk API v2 Query Lifecycle
    # ------------------------------------------------------------------ #
    def create_query_job(
        self,
        soql: str,
        operation: str = "query",
        on_retry: Optional[Callable[[int, float, str], None]] = None,
    ) -> Dict[str, Any]:
        resp = self._request_with_retry(
            "POST",
            f"/services/data/{self.api_version}/jobs/query",
            json_body={"operation": operation, "query": soql, "contentType": "CSV"},
            on_retry=on_retry,
        )
        return resp.json()

    def get_query_job(
        self,
        job_id: str,
        on_retry: Optional[Callable[[int, float, str], None]] = None,
    ) -> Dict[str, Any]:
        resp = self._request_with_retry(
            "GET",
            f"/services/data/{self.api_version}/jobs/query/{job_id}",
            on_retry=on_retry,
        )
        return resp.json()

    def wait_for_query_job(
        self,
        job_id: str,
        poll_interval: float = 0.3,
        timeout: float = 120.0,
        should_stop: Optional[Callable[[], bool]] = None,
        on_retry: Optional[Callable[[int, float, str], None]] = None,
    ) -> Dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if should_stop and should_stop():
                return {"id": job_id, "state": "Paused"}
            info = self.get_query_job(job_id, on_retry=on_retry)
            state = info.get("state")
            if state == "JobComplete":
                return info
            if state in ("Failed", "Aborted"):
                raise SalesforceAPIError(
                    f"Bulk query job {job_id} ended in state={state}: {info.get('errorMessage')}"
                )
            time.sleep(poll_interval)
        raise SalesforceAPIError(f"Timed out waiting for Bulk query job {job_id}")

    def iter_query_results(
        self,
        job_id: str,
        max_records: int = 250,
        start_locator: Optional[str] = None,
        on_retry: Optional[Callable[[int, float, str], None]] = None,
    ) -> Iterator[Tuple[str, Optional[str]]]:
        """Yield (csv_text, next_locator) pages following Sforce-Locator."""
        locator = start_locator
        while True:
            params: Dict[str, Any] = {"maxRecords": max_records}
            if locator:
                params["locator"] = locator
            resp = self._request_with_retry(
                "GET",
                f"/services/data/{self.api_version}/jobs/query/{job_id}/results",
                params=params,
                headers_override={"Accept": "text/csv"},
                on_retry=on_retry,
            )
            next_loc = resp.headers.get("Sforce-Locator")
            if next_loc in (None, "", "null"):
                next_loc = None
            yield resp.text, next_loc
            if not next_loc:
                return
            locator = next_loc

    # ------------------------------------------------------------------ #
    # Bulk API v2 Ingest Lifecycle (Create -> Upload CSV -> Close -> Status)
    # ------------------------------------------------------------------ #
    def create_ingest_job(self, object_name: str, operation: str = "insert") -> Dict[str, Any]:
        resp = self._request_with_retry(
            "POST",
            f"/services/data/{self.api_version}/jobs/ingest",
            json_body={"object": object_name, "operation": operation, "contentType": "CSV"},
        )
        return resp.json()

    def upload_ingest_batch(self, job_id: str, csv_bytes: bytes) -> None:
        self._request_with_retry(
            "PUT",
            f"/services/data/{self.api_version}/jobs/ingest/{job_id}/batches",
            content=csv_bytes,
            headers_override={"Content-Type": "text/csv", "Accept": "application/json"},
        )

    def close_ingest_job(self, job_id: str, state: str = "UploadComplete") -> Dict[str, Any]:
        resp = self._request_with_retry(
            "PATCH",
            f"/services/data/{self.api_version}/jobs/ingest/{job_id}",
            json_body={"state": state},
        )
        return resp.json()
