"""
Slack webhook client with retry logic.

Retry policy:
- Retries on HTTP 429 (rate limit) and 5xx (server error)
- Exponential backoff: min(cap, base * 2^attempt) + jitter
- Honors Retry-After header on 429 — uses that sleep time instead of backoff
- Non-retriable failures (4xx except 429) are recorded immediately

In production: if the run volume is large, move retries to an async queue
(Cloud Tasks, Celery) so the HTTP request doesn't block for the full backoff
window. The spec requires synchronous blocking, so this implementation is correct
for the take-home.
"""

from __future__ import annotations

import logging
import random
import time
from typing import Optional, Tuple

import requests

from app.config import config

logger = logging.getLogger(__name__)

RETRIABLE_STATUS = {429, 500, 502, 503, 504}


def _backoff_sleep(attempt: int, retry_after: Optional[int] = None) -> None:
    if retry_after is not None:
        time.sleep(retry_after)
        return
    delay = min(config.slack_backoff_cap, config.slack_backoff_base * (2 ** attempt))
    jitter = random.uniform(0, delay * 0.1)
    time.sleep(delay + jitter)


def _resolve_url(channel: str) -> str:
    if config.slack_webhook_base_url:
        base = config.slack_webhook_base_url.rstrip("/")
        return f"{base}/{channel}"
    if config.slack_webhook_url:
        return config.slack_webhook_url
    raise RuntimeError(
        "No Slack endpoint configured. Set SLACK_WEBHOOK_BASE_URL or SLACK_WEBHOOK_URL."
    )


def send_slack_message(channel: str, payload: dict) -> Tuple[bool, Optional[str]]:
    """
    POST payload to the Slack webhook for channel.

    Returns (success: bool, error_message: str | None).
    """
    url = _resolve_url(channel)

    for attempt in range(config.slack_max_retries):
        try:
            resp = requests.post(url, json=payload, timeout=10)
        except requests.RequestException as exc:
            logger.warning("Slack request error (attempt %d): %s", attempt + 1, exc)
            if attempt < config.slack_max_retries - 1:
                _backoff_sleep(attempt)
            continue

        if resp.status_code == 200:
            return True, None

        if resp.status_code in RETRIABLE_STATUS:
            retry_after_raw = resp.headers.get("Retry-After")
            retry_after = int(retry_after_raw) if retry_after_raw else None
            logger.warning(
                "Slack %s (attempt %d/%d), sleeping before retry",
                resp.status_code, attempt + 1, config.slack_max_retries,
            )
            if attempt < config.slack_max_retries - 1:
                _backoff_sleep(attempt, retry_after)
            continue

        # Non-retriable (e.g. 400, 401, 403)
        return False, f"HTTP {resp.status_code}: {resp.text[:200]}"

    return False, f"Max retries ({config.slack_max_retries}) exhausted"
