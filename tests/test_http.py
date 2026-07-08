"""Unit tests for the retry/backoff HTTP helper."""
from __future__ import annotations

import pytest
import requests

from src.utils import http as http_mod
from src.utils.http import FetchError, fetch_json


class FakeResponse:
    def __init__(self, status_code: int = 200, payload: dict | None = None):
        self.status_code = status_code
        self._payload = payload or {"ok": True}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            err = requests.HTTPError(f"HTTP {self.status_code}")
            err.response = self
            raise err

    def json(self) -> dict:
        return self._payload


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    """Backoff should not slow the test suite down."""
    monkeypatch.setattr(http_mod.time, "sleep", lambda _s: None)


def test_success_first_attempt(monkeypatch):
    monkeypatch.setattr(http_mod.requests, "get",
                        lambda *a, **k: FakeResponse(200, {"hello": "world"}))
    assert fetch_json("https://example.com")["hello"] == "world"


def test_retries_transient_errors_then_succeeds(monkeypatch):
    calls = {"n": 0}

    def flaky(*_a, **_k):
        calls["n"] += 1
        if calls["n"] < 3:
            raise requests.ConnectionError("boom")
        return FakeResponse(200, {"attempt": calls["n"]})

    monkeypatch.setattr(http_mod.requests, "get", flaky)
    assert fetch_json("https://example.com", max_retries=4)["attempt"] == 3
    assert calls["n"] == 3


def test_retries_5xx_then_gives_up(monkeypatch):
    monkeypatch.setattr(http_mod.requests, "get", lambda *a, **k: FakeResponse(503))
    with pytest.raises(FetchError):
        fetch_json("https://example.com", max_retries=3)


def test_non_retryable_4xx_fails_immediately(monkeypatch):
    calls = {"n": 0}

    def not_found(*_a, **_k):
        calls["n"] += 1
        return FakeResponse(404)

    monkeypatch.setattr(http_mod.requests, "get", not_found)
    with pytest.raises(FetchError):
        fetch_json("https://example.com", max_retries=5)
    assert calls["n"] == 1  # no pointless retries on 404
