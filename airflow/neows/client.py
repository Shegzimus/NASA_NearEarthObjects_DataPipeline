"""HTTP client for the NASA NeoWs feed API."""

from __future__ import annotations

import logging
import re
from datetime import date

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger(__name__)

FEED_URL = "https://api.nasa.gov/neo/rest/v1/feed"
MAX_WINDOW_DAYS = 7  # NeoWs rejects feed windows longer than 7 days

_KEY_RE = re.compile(r"(api_key=)[^&\s\"']+")


class NeoWsError(RuntimeError):
    """Raised when the API call fails. The message never contains the API key."""


def redact(text: str) -> str:
    return _KEY_RE.sub(r"\1REDACTED", text)


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def fetch_feed(
    start: date,
    end: date,
    api_key: str,
    session: requests.Session | None = None,
    timeout: float = 60,
) -> dict:
    """Fetch the NeoWs feed for [start, end] (inclusive, at most 7 days)."""
    if end < start:
        raise ValueError(f"end {end} is before start {start}")
    if (end - start).days >= MAX_WINDOW_DAYS:
        raise ValueError(f"NeoWs feed windows may span at most {MAX_WINDOW_DAYS} days")

    session = session or make_session()
    params = {"start_date": start.isoformat(), "end_date": end.isoformat(), "api_key": api_key}
    try:
        resp = session.get(FEED_URL, params=params, timeout=timeout)
        resp.raise_for_status()
    except requests.RequestException as exc:
        # requests embeds the full URL (with the key) in its messages.
        raise NeoWsError(f"NeoWs request {start}..{end} failed: {redact(str(exc))}") from None

    remaining = resp.headers.get("X-RateLimit-Remaining")
    log.info("Fetched feed %s..%s (rate limit remaining: %s)", start, end, remaining)
    return resp.json()
