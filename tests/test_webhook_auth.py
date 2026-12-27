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


def test_every_ttn_route_is_refused_without_the_secret_and_says_why(monkeypatch, caplog):
    monkeypatch.setenv("TTN_WEBHOOK_SECRET", "right")
    monkeypatch.setattr(main, "TTN_WEBHOOK_PORT", 0)
    ing = object.__new__(main.WeSenseIngester)
    ing.logger = logging.getLogger("test")
    ing._start_ttn_webhook()
    client = ing.ttn_app.test_client()
    good = {"Authorization": "Basic " + base64.b64encode(b"wesense:right").decode()}
    bad = {"Authorization": "Basic " + base64.b64encode(b"wesense:TTN_WEBHOOK_SECRET=right").decode()}
    for path in ("/ttn/uplink", "/ttn/join", "/ttn/downlink/ack"):
        assert client.post(path, json={}).status_code == 401
        assert client.post(path, json={}, headers=bad).status_code == 401
        assert client.post(path, json={}, headers=good).status_code != 401
    assert "no basic authentication" in caplog.text
    assert "wrong password (24 characters, expected 5)" in caplog.text
    assert client.get("/health").status_code != 401
