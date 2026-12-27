"""An owner's own TTN application may send readings for the owner's boards, and no others."""
import base64
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402

OWNER, HOOK = "owner-0123456789abcdef", "h" * 64


def post(monkeypatch, user=OWNER, mine=("90da722c5b10",), logins="true", mac=0x90DA722C5B10, port=1):
    monkeypatch.setenv("TTN_WEBHOOK_SECRET", "operator-secret")
    monkeypatch.setenv("MQTT_OWNER_LOGINS", logins)
    monkeypatch.setattr(main, "TTN_WEBHOOK_PORT", 0)
    asked, taken = [], []
    monkeypatch.setattr(main.threading, "Thread", lambda *a, **k: type("Idle", (), {"start": lambda self: None})())

    def claims(owner, password, board):
        asked.append((owner, password, board))
        return board in mine
    monkeypatch.setattr(main, "claims_allow", claims)
    ing = object.__new__(main.WeSenseIngester)
    ing.logger, ing.stats = logging.getLogger("test"), {"ttn_uplinks": 0}
    ing._process_lora_reading = lambda *a, **k: taken.append("reading")
    ing._process_lora_metadata = lambda *a, **k: taken.append("metadata")
    ing._start_ttn_webhook()
    message = main.proto.DeviceMetadataV2 if port == 2 else main.proto.SensorReadingV2
    payload = message(device_id=mac, node_name="x").SerializeToString()
    login = {"Authorization": "Basic " + base64.b64encode(f"{user}:{HOOK}".encode()).decode()}
    reply = ing.ttn_app.test_client().post("/ttn/uplink", headers=login, json={
        "end_device_ids": {"device_id": "eui-1", "dev_eui": "0011223344556677"},
        "uplink_message": {"frm_payload": base64.b64encode(payload).decode(), "f_port": port}})
    return reply.status_code, taken, asked


def test_an_owners_board_is_taken(monkeypatch):
    status, taken, asked = post(monkeypatch)
    assert (status, taken) == (200, ["reading"])
    assert asked == [("0123456789abcdef", HOOK, "90da722c5b10")]


def test_device_information_from_an_owners_board_is_taken(monkeypatch):
    status, taken, asked = post(monkeypatch, port=2)
    assert (status, taken) == (200, ["metadata"])
    assert asked[0][2] == "90da722c5b10"


def test_another_board_is_refused(monkeypatch):
    status, taken, _ = post(monkeypatch, mac=0x48CA43DAEDF0)
    assert (status, taken) == (403, [])


def test_without_owner_logins_only_the_station_secret_works(monkeypatch):
    status, taken, asked = post(monkeypatch, logins="false")
    assert (status, taken, asked) == (401, [], [])


def test_any_other_name_needs_the_station_secret(monkeypatch):
    status, taken, asked = post(monkeypatch, user="wesense")
    assert (status, taken, asked) == (401, [], [])
