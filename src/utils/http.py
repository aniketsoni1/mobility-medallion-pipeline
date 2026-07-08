"""HTTP helpers with retry + exponential backoff.

Public APIs occasionally return 5xx/429 or drop connections; Bronze ingestion
must survive that without failing the whole daily run.
"""
from __future__ import annotations

import logging
import random
import time
from typing import Any

import requests

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class FetchError(RuntimeError):
    """Raised when a URL cannot be fetched after all retries."""


def fetch_json(
    url: str,
    *,
    params: dict[str, Any] | None = None,
    timeout: int = 30,
    max_retries: int = 4,
    backoff_base: float = 2.0,
    logger: logging.Logger | None = None,
) -> dict[str, Any]:
    """GET a URL and parse the JSON body, retrying transient failures.

    Retries network errors, retryable HTTP statuses (429/5xx) and malformed
    JSON bodies with exponential backoff plus jitter:
    ``sleep = backoff_base * 2**attempt + U(0, 1)``.

    Args:
        url: Target URL.
        params: Optional query-string parameters.
        timeout: Per-request timeout in seconds.
        max_retries: Total attempts before giving up.
        backoff_base: Base of the exponential backoff, in seconds.
        logger: Optional logger for attempt-level diagnostics.

    Returns:
        Parsed JSON payload as a dict.

    Raises:
        FetchError: After exhausting all retries.
    """
    log = logger or logging.getLogger(__name__)
    last_error: Exception | None = None

    for attempt in range(max_retries):
        try:
            response = requests.get(url, params=params, timeout=timeout)
            if response.status_code in RETRYABLE_STATUS:
                raise requests.HTTPError(
                    f"Retryable status {response.status_code} from {url}"
                )
            response.raise_for_status()  # non-retryable 4xx fails immediately below
            return response.json()
        except (requests.ConnectionError, requests.Timeout, ValueError) as exc:
            last_error = exc  # transient network / truncated JSON — retry
        except requests.HTTPError as exc:
            last_error = exc
            status = getattr(exc.response, "status_code", None)
            if status is not None and status not in RETRYABLE_STATUS:
                raise FetchError(f"Non-retryable HTTP {status} for {url}") from exc

        if attempt < max_retries - 1:
            sleep_s = backoff_base * (2**attempt) + random.uniform(0, 1)
            log.warning(
                "Attempt %d/%d for %s failed (%s); retrying in %.1fs",
                attempt + 1, max_retries, url, last_error, sleep_s,
            )
            time.sleep(sleep_s)

    raise FetchError(f"Failed to fetch {url} after {max_retries} attempts") from last_error
