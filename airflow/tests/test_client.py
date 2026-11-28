from datetime import date
from unittest.mock import MagicMock

import pytest
import requests

from neows.client import NeoWsError, fetch_feed, redact


def test_fetch_feed_passes_key_as_param_not_in_url():
    session = MagicMock()
    session.get.return_value.json.return_value = {"near_earth_objects": {}}
    session.get.return_value.headers = {}
    fetch_feed(date(2024, 1, 1), date(2024, 1, 7), "KEY", session=session)
    args, kwargs = session.get.call_args
    assert "KEY" not in args[0] and kwargs["params"]["api_key"] == "KEY"


def test_error_message_never_leaks_key():
    session = MagicMock()
    session.get.side_effect = requests.HTTPError("429 for url: https://x/feed?a=1&api_key=SECRET")
    with pytest.raises(NeoWsError) as exc:
        fetch_feed(date(2024, 1, 1), date(2024, 1, 7), "SECRET", session=session)
    assert "SECRET" not in str(exc.value)


def test_window_longer_than_seven_days_rejected():
    with pytest.raises(ValueError):
        fetch_feed(date(2024, 1, 1), date(2024, 1, 8), "k", session=MagicMock())
    with pytest.raises(ValueError):
        fetch_feed(date(2024, 1, 7), date(2024, 1, 1), "k", session=MagicMock())


def test_redact():
    assert redact("a?api_key=abc&b=2") == "a?api_key=REDACTED&b=2"
