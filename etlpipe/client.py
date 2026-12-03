"""API client: token handling, retries with backoff and transparent token refresh."""
from __future__ import annotations

import random
import time
from collections import Counter
from typing import Callable, Iterator

import requests

from .errors import ApiError, AuthError

RETRY_STATUS = {429, 502, 503, 504}


class PmsClient:
    def __init__(
        self,
        base_url: str,
        client_id: str,
        client_secret: str,
        *,
        max_attempts: int = 6,
        backoff_base: float = 0.5,
        backoff_cap: float = 20.0,
        timeout: float = 15.0,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.client_id = client_id
        self._secret = client_secret
        self.max_attempts = max_attempts
        self.backoff_base = backoff_base
        self.backoff_cap = backoff_cap
        self.timeout = timeout
        self._sleep = sleep
        self._jitter = random.Random()
        self._http = requests.Session()
        self._bearer: str | None = None
        self.stats: Counter[str] = Counter()

    def authenticate(self) -> None:
        self.stats["tokens"] += 1
        response = self._send(
            "POST", "/oauth/token", data={"client_id": self.client_id, "client_secret": self._secret}
        )
        if response.status_code in (400, 401):
            raise AuthError(f"Credentials rejected for client {self.client_id}")
        response.raise_for_status()
        self._bearer = response.json()["access_token"]

    def get(self, path: str, params: dict | None = None) -> dict:
        if self._bearer is None:
            self.authenticate()
        for _ in range(2):
            response = self._send("GET", path, params=params, headers={"Authorization": f"Bearer {self._bearer}"})
            if response.status_code == 401:  # expired token: get a new one and repeat once
                self.stats["token_refreshes"] += 1
                self.authenticate()
                continue
            if response.status_code >= 400:
                raise ApiError(f"GET {path} returned {response.status_code}")
            return response.json()
        raise AuthError("Still unauthorized after refreshing the token")

    def iter_pages(self, tenant: str, table: str, updated_since: str | None = None, limit: int = 50) -> Iterator[list[dict]]:
        page = 1
        while True:
            params = {"page": page, "limit": limit}
            if updated_since:
                params["updated_since"] = updated_since
            body = self.get(f"/v1/{tenant}/{table}", params)
            if body["data"]:
                yield body["data"]
            if not body["has_more"]:
                return
            page += 1

    def _delay(self, attempt: int, retry_after: str | None) -> float:
        delay = min(self.backoff_cap, self.backoff_base * 2 ** (attempt - 1)) * self._jitter.uniform(0.5, 1.0)
        if retry_after and retry_after.replace(".", "", 1).isdigit():
            delay = max(delay, float(retry_after))
        return delay

    def _send(self, method: str, path: str, **kwargs) -> requests.Response:
        reason: object = "no attempt made"
        for attempt in range(1, self.max_attempts + 1):
            retry_after = None
            try:
                response = self._http.request(method, self.base_url + path, timeout=self.timeout, **kwargs)
            except (requests.ConnectionError, requests.Timeout) as exc:
                reason = exc
            else:
                if response.status_code not in RETRY_STATUS:
                    return response
                reason = f"HTTP {response.status_code}"
                retry_after = response.headers.get("Retry-After")
            if attempt < self.max_attempts:
                self.stats["retries"] += 1
                self._sleep(self._delay(attempt, retry_after))
        raise ApiError(f"{method} {path} failed after {self.max_attempts} attempts: {reason}")
