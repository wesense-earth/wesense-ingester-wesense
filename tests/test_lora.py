"""LoRaWAN messages arrive cut into several packets (see the sensor firmware's lora_split.h)."""
import logging
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402
import wesense_homebrew_v2_pb2 as proto  # noqa: E402

DEVICE = 0xFCE8C0741230


class Pipeline:
    def __init__(self):
        self.seen = []
        self.geocoder = self

    def reverse_geocode(self, lat, lon):
        return {"geo_country": "nz", "geo_subdivision": "auk"}

    def process(self, reading):
        self.seen.append(reading)


def ingester():
    ing = object.__new__(main.WeSenseIngester)
    ing.pipeline = Pipeline()
    ing.metadata_cache = main.MetadataCache()
    ing.stats = defaultdict(int)
    ing.logger = logging.getLogger("test")
    ing._check_future_timestamp = lambda *a: False
    return ing


def details(**fields):
    return proto.DeviceMetadataV2(device_id=DEVICE, timestamp=1_798_325_000, **fields).SerializeToString()


WHERE = {"latitude_e5": -3685687, "longitude_e5": 17475770, "deployment_type": 2}


def reading(*types):
    values = [proto.SensorValue(reading_type=t, value=20.0) for t in types]
    return proto.SensorReadingV2(device_id=DEVICE, timestamp=1_798_325_000,
                                 measurements=values).SerializeToString()


def test_details_packets_merge():
    ing = ingester()
    ing._process_lora_metadata("t", details(node_name="Office", **WHERE))
    ing._process_lora_metadata("t", details(firmware_version="v1.0.0-alpha.8"))   # no location in this one
    cached = ing.metadata_cache.get(DEVICE)
    assert cached["node_name"] == "Office" and cached["firmware_version"] == "v1.0.0-alpha.8"
    assert cached["latitude"] == -36.85687 and cached["geo_country"] == "nz"
    assert cached["deployment_type"] == "OUTDOOR"


def test_later_packet_alone_gives_location():
    ing = ingester()
    ing._process_lora_metadata("t", details(node_info="on the fence", **WHERE))   # the first was lost
    assert ing.metadata_cache.get(DEVICE)["longitude"] == 174.7577


def test_expired_entry_not_merged():
    ing = ingester()
    ing._process_lora_metadata("t", details(node_name="Old", **WHERE))
    ing.metadata_cache.cache[DEVICE]["cached_at"] -= ing.metadata_cache.max_age_seconds + 1
    ing._process_lora_metadata("t", details(firmware_version="v2"))
    assert not ing.metadata_cache.get(DEVICE).get("node_name")


def test_ttn_radio_picks_strongest_gateway():
    uplink = {"settings": {"data_rate": {"lora": {"spreading_factor": 9}}},
              "rx_metadata": [{"rssi": -118, "snr": -9.0}, {"rssi": -101, "snr": -2.5}]}
    assert main.ttn_radio(uplink) == {"lora_spreading_factor": 9, "lora_rssi": -101, "lora_snr": -2.5}


def test_ttn_radio_missing_fields():
    empty = {"lora_spreading_factor": None, "lora_rssi": None, "lora_snr": None}
    assert main.ttn_radio({}) == empty
    assert main.ttn_radio({"rx_metadata": [], "settings": {}}) == empty


def test_split_readings_share_time_and_carry_radio():
    ing = ingester()
    ing._process_lora_metadata("t", details(**WHERE))
    radio = {"lora_spreading_factor": 9, "lora_rssi": -101, "lora_snr": -2.5}
    ing._process_lora_reading("t", reading(1, 2), "ttn", radio)
    ing._process_lora_reading("t", reading(3), "ttn", radio)
    seen = ing.pipeline.seen
    assert len(seen) == 3 and len({r["timestamp"] for r in seen}) == 1
    assert len({r["reading_type"] for r in seen}) == 3
    assert all(r["lora_spreading_factor"] == 9 and r["lora_snr"] == -2.5 for r in seen)


def test_no_radio_figures_without_the_webhook():
    ing = ingester()
    ing._process_lora_metadata("t", details(**WHERE))
    ing._process_lora_reading("t", reading(1))
    assert ing.pipeline.seen[0]["lora_rssi"] is None


def test_ttn_radio_rejects_values_the_database_cannot_hold():
    """The webhook is outside input: one bad number must not fail a whole batch of inserts."""
    for sf, rssi, snr in [("9", "x", "y"), (99, 10**9, float("nan")), (True, False, float("inf")),
                          (9.5, -40000, 1e9)]:
        uplink = {"settings": {"data_rate": {"lora": {"spreading_factor": sf}}},
                  "rx_metadata": [{"rssi": rssi, "snr": snr}]}
        assert set(main.ttn_radio(uplink).values()) == {None}, (sf, rssi, snr)
    for bad in [{"settings": None}, {"rx_metadata": None}, {"rx_metadata": ["x"]},
                {"settings": {"data_rate": "SF9"}}]:
        assert set(main.ttn_radio(bad).values()) == {None}, bad


def test_field_no_longer_sent_expires():
    """A name or note cleared on the node goes once it has not been sent for max_age."""
    ing = ingester()
    cache = ing.metadata_cache
    ing._process_lora_metadata("t", details(node_info="private note", node_name="Office", **WHERE))
    cache.cache[DEVICE]["cached_at"] -= 3600
    cache.cache[DEVICE]["seen"] = {k: v - cache.max_age_seconds - 1 if k == "node_info" else v
                                   for k, v in cache.cache[DEVICE]["seen"].items()}
    ing._process_lora_metadata("t", details(node_name="Office", **WHERE))
    cached = cache.get(DEVICE)
    assert not cached.get("node_info") and cached["node_name"] == "Office"


def test_entry_cached_by_the_previous_version_keeps_its_fields():
    cache = main.MetadataCache()
    cache.cache[7] = {"latitude": -36.8, "cached_at": main.time.time() - 60}
    cache.update(7, {"node_name": "Office"})
    assert cache.get(7)["latitude"] == -36.8
