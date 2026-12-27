"""The TTN webhook is reachable from the internet, so it never runs without a secret."""
import base64
import logging
import sys
from pathlib import Path

import pytest
from werkzeug.datastructures import Authorization

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402


def basic(password):
    return Authorization.from_header("Basic " + base64.b64encode(f"wesense:{password}".encode()).decode())


def test_only_the_secret_is_accepted():
    assert main.ttn_authorised(basic("right"), "right")
    assert not main.ttn_authorised(basic("wrong"), "right")
    assert not main.ttn_authorised(None, "right")
    assert not main.ttn_authorised(Authorization.from_header("Bearer right"), "right")


def test_webhook_refuses_to_start_without_a_secret(monkeypatch):
    monkeypatch.delenv("TTN_WEBHOOK_SECRET", raising=False)
    ing = object.__new__(main.WeSenseIngester)
    ing.logger = logging.getLogger("test")
    with pytest.raises(SystemExit, match="TTN_WEBHOOK_SECRET"):
        ing._start_ttn_webhook()
