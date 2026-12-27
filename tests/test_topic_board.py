"""The broker limits who may publish to a topic, so a WiFi reading must be from the board its topic names."""
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402


def route(topic, inside="wesense_0000b8f862d9201c"):
    """Where a message goes: 'wifi', 'lora' or None (dropped)."""
    ing = object.__new__(main.WeSenseIngester)
    ing.logger = logging.getLogger("test")
    went = []
    ing._decode_sensor_reading = lambda payload: {"device_id": inside, "timestamp": 0}
    ing._check_future_timestamp = lambda *a: went.append("wifi") or True   # stops right after the check
    ing._process_lora_reading = lambda *a: went.append("lora")
    ing._process_lora_metadata = lambda *a: went.append("lora")
    ing._on_message(None, None, SimpleNamespace(topic=topic, payload=b"\x08\x01"))
    return went[0] if went else None


def test_a_reading_from_the_board_the_topic_names_is_taken():
    assert route("wesense/v2/wifi/nz/auk/office_1c20d962f8b8") == "wifi"
    assert route("wesense/v2/wifi/nz/auk/Office_105b2cfeff72da90", "wesense_000090da722c5b10") == "wifi"


def test_a_reading_claiming_to_be_another_board_is_dropped(caplog):
    assert route("wesense/v2/wifi/nz/auk/shed_010203040506") is None
    assert route("wesense/v2/wifi/nz/auk/shed") is None
    assert "not the board its topic names" in caplog.text


def test_padding_a_name_with_zeros_does_not_make_it_another_board():
    assert route("wesense/v2/wifi/nz/auk/x_1c20d962f8b80000") is None


def test_a_name_with_control_characters_is_dropped():
    assert route("wesense/v2/wifi/nz/auk/a\nb_1c20d962f8b8") is None


def test_a_wifi_topic_is_never_handled_as_lora():
    assert route("wesense/v2/wifi/lora/x/shed_010203040506") is None
    assert route("wesense/v2/wifi/nz/lora/metadata/shed_010203040506") is None
    assert route("wesense/v2/lora/abc") == "lora"
    assert route("wesense/v2/lora/metadata/abc") == "lora"
