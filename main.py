#!/usr/bin/env python3
"""
WeSense Ingester (Unified)

Handles all WeSense sensor protocols in a single adapter:
- WiFi: Full SensorReadingV2 messages via MQTT (wesense/v2/wifi/#)
- LoRa: Split SensorReadingV2 + DeviceMetadataV2 via MQTT (wesense/v2/lora/#)
- TTN Webhook: HTTP POST from The Things Network (optional, TTN_WEBHOOK_ENABLED=true)

Uses wesense-ingester-core ReadingPipeline for shared infrastructure:
  - Geocoding, Ed25519 signing, MQTT publishing, storage gateway
  - setup_logging for colored console + rotating file logs

Replaces the separate wesense-ingester-wesense (WiFi),
wesense-ingester-wesense-lora, and wesense-ttn-webhook services.

Usage:
    python wesense_ingester.py
    TTN_WEBHOOK_ENABLED=true python wesense_ingester.py
"""

import base64
import hmac
import json
import logging
import os
import re
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import paho.mqtt.client as mqtt

from wesense_ingester import ReadingPipeline, Shutdown, setup_logging
from wesense_ingester.mqtt.publisher import MQTTPublisherConfig, configure_mqtt_tls

# Protobuf support
sys.path.insert(0, str(Path(__file__).parent / "proto"))
import wesense_homebrew_v2_pb2 as proto  # noqa: E402

# ── Configuration ─────────────────────────────────────────────────────

FUTURE_TIMESTAMP_TOLERANCE = 30  # seconds
DEBUG = os.getenv("DEBUG", "false").lower() in ("true", "1", "yes")
STATS_INTERVAL = int(os.getenv("STATS_INTERVAL", "60"))

# TTN webhook (optional)
TTN_WEBHOOK_ENABLED = os.getenv("TTN_WEBHOOK_ENABLED", "false").lower() in ("true", "1", "yes")
TTN_WEBHOOK_HOST = os.getenv("TTN_WEBHOOK_HOST", "0.0.0.0")
TTN_WEBHOOK_PORT = int(os.getenv("TTN_WEBHOOK_PORT", "5000"))

# ── Mapping tables ────────────────────────────────────────────────────

READING_TYPE_MAP = {
    "READING_UNKNOWN": "unknown",
    "TEMPERATURE": "temperature",
    "HUMIDITY": "humidity",
    "CO2": "co2",
    "PRESSURE": "pressure",
    "PM1": "pm1_0",
    "PM2_5": "pm2_5",
    "PM25": "pm2_5",       # v2.0 backward compat
    "PM10": "pm10",
    "VOC_INDEX": "voc_index",
    "NOX_INDEX": "nox_index",
    "VOLTAGE": "voltage",
    "CURRENT": "current",
    "POWER": "power",
    "BATTERY_LEVEL": "battery_level",
    "GAS_RESISTANCE": "gas_resistance",
    "PC_03UM": "pc_03um",
    "PC_05UM": "pc_05um",
    "PC_10UM": "pc_10um",
    "PC_25UM": "pc_25um",
    "PC_50UM": "pc_50um",
    "PC_100UM": "pc_100um",
}

READING_UNITS = {
    "temperature": "\u00b0C",
    "humidity": "%",
    "co2": "ppm",
    "pressure": "hPa",
    "pm1_0": "\u00b5g/m\u00b3",
    "pm2_5": "\u00b5g/m\u00b3",
    "pm10": "\u00b5g/m\u00b3",
    "voc_index": "",
    "nox_index": "",
    "voltage": "V",
    "current": "mA",
    "power": "mW",
    "battery_level": "%",
    "gas_resistance": "kOhm",
    "pc_03um": "/L",
    "pc_05um": "/L",
    "pc_10um": "/L",
    "pc_25um": "/L",
    "pc_50um": "/L",
    "pc_100um": "/L",
}

READING_DECIMALS = {
    "temperature": 2,
    "humidity": 1,
    "co2": 0,
    "pressure": 2,
    "pm1_0": 1,
    "pm2_5": 1,
    "pm10": 1,
    "voc_index": 0,
    "nox_index": 0,
    "voltage": 2,
    "current": 2,
    "power": 2,
    "battery_level": 0,
    "gas_resistance": 2,
    "pc_03um": 0,
    "pc_05um": 0,
    "pc_10um": 0,
    "pc_25um": 0,
    "pc_50um": 0,
    "pc_100um": 0,
}

SENSOR_MODEL_MAP = {
    "SENSOR_UNKNOWN": None,
    "SHT4X": "SHT4x",
    "AHT20": "AHT20",
    "SCD4X": "SCD4x",
    "SCD30": "SCD30",
    "BMP280": "BMP280",
    "BMP390": "BMP390",
    "BME280": "BME280",
    "BME680": "BME680",
    "SGP41": "SGP41",
    "PMS5003": "PMS5003",
    "INA219": "INA219",
    "CM1106C": "CM1106-C",
    "TMP117": "TMP117",
    "AXP2101": "AXP2101",
    "MS5611": "MS5611",
}

BOARD_TYPE_MAP = {
    "BOARD_UNKNOWN": "UNKNOWN",
    # LilyGo boards (1-19)
    "LILYGO_T3_S3": "LilyGo T3 S3",
    "LILYGO_T_BEAM": "LilyGo T-Beam",
    "LILYGO_T_BEAM_S3": "LilyGo T-Beam S3",
    "LILYGO_T3_LORA32": "LilyGo T3 LoRa32",
    "LILYGO_T3_S3_V1_3": "LilyGo T3 S3 v1.3",
    "LILYGO_T3_S3_LR1121": "LilyGo T3 S3 LR1121",
    "LILYGO_T_BEAM_V0_7": "LilyGo T-Beam v0.7",
    "LILYGO_T_BEAM_S3_CORE": "LilyGo T-Beam S3 Core",
    "LILYGO_T_ECHO": "LilyGo T-Echo",
    "LILYGO_T_DECK": "LilyGo T-Deck",
    "LILYGO_TLORA_V1": "LilyGo T-LoRa V1",
    "LILYGO_TLORA_V2_1_1P6": "LilyGo T-LoRa V2.1 1.6",
    # Heltec boards (20-29)
    "HELTEC_WIFI_LORA_32_V2": "Heltec WiFi LoRa 32 V2",
    "HELTEC_WIFI_LORA_32_V3": "Heltec WiFi LoRa 32 V3",
    "HELTEC_WIRELESS_STICK_LITE_V3": "Heltec Wireless Stick Lite V3",
    "HELTEC_WIRELESS_TRACKER": "Heltec Wireless Tracker",
    "HELTEC_WIRELESS_PAPER": "Heltec Wireless Paper",
    "HELTEC_HT62": "Heltec HT62",
    # RAK Wireless boards (30-39)
    "RAK4631": "RAK4631",
    "RAK11200": "RAK11200",
    "RAK11310": "RAK11310",
    # Generic ESP32 variants (40-59)
    "ESP32_DEVKIT": "ESP32 DevKit",
    "ESP32_S2_DEVKIT": "ESP32-S2 DevKit",
    "ESP32_S3_DEVKIT": "ESP32-S3 DevKit",
    "ESP32_C3_DEVKIT": "ESP32-C3 DevKit",
    "ESP32_C6_DEVKIT": "ESP32-C6 DevKit",
    "ESP32_C2_DEVKIT": "ESP32-C2 DevKit",
    "ESP32_H2_DEVKIT": "ESP32-H2 DevKit",
    "ESP8266_D1_MINI": "ESP8266 D1 Mini",
    # DFRobot boards (60-69)
    "DFROBOT_ESP32_C6_BEETLE": "DFRobot ESP32-C6 Beetle",
    # Other manufacturers (70-79)
    "STATION_G2": "Station G2",
    "CDEBYTE_EORA_S3": "CDEBYTE EORA S3",
    "RP2040_LORA": "RP2040 LoRa",
    "RPI_PICO": "Raspberry Pi Pico",
    # DIY / Custom (80-89)
    "CUSTOM_HOMEBREW": "Custom Homebrew",
    "DIY_V1": "DIY V1",
    "NRF52_PROMICRO_DIY": "nRF52 ProMicro DIY",
    "PORTDUINO": "Portduino",
    "PRIVATE_HW": "Private Hardware",
    # Pre-calibrated commercial (100+)
    "WESENSE_SENTINEL": "WeSense Sentinel",
    "WESENSE_SCOUT": "WeSense Scout",
}

DEPLOYMENT_TYPE_MAP = {
    "DEPLOYMENT_UNKNOWN": "UNKNOWN",
    "INDOOR": "INDOOR",
    "OUTDOOR": "OUTDOOR",
    "MIXED": "MIXED",
}


def ttn_radio(uplink_message: Dict[str, Any]) -> Dict[str, Any]:
    """Speed and signal of an uplink as The Things Network reports them, at its strongest gateway.

    The webhook is outside input: anything that is not a sensible number is left empty,
    because one value the database cannot hold would fail a whole batch of inserts.
    """
    def get(obj, key):
        return obj.get(key) if isinstance(obj, dict) else None

    def number(value, low, high, kind):
        ok = type(value) in (int, float) and low <= value <= high and kind(value) == value
        return kind(value) if ok else None

    lora = get(get(get(uplink_message, "settings"), "data_rate"), "lora")
    gateways = get(uplink_message, "rx_metadata")
    heard = [(rssi, g) for g in (gateways if isinstance(gateways, list) else [])
             if (rssi := number(get(g, "rssi"), -200, 50, int)) is not None]
    rssi, best = max(heard, key=lambda pair: pair[0]) if heard else (None, None)
    return {
        "lora_spreading_factor": number(get(lora, "spreading_factor"), 5, 12, int),
        "lora_rssi": rssi,
        "lora_snr": number(get(best, "snr"), -50, 50, float),
    }


# ── MetadataCache (LoRa split-message support) ───────────────────────

def ttn_authorised(auth, secret: str) -> bool:
    """The Things Network does not sign webhooks; it sends basic authentication."""
    return bool(auth and auth.type == "basic" and hmac.compare_digest((auth.password or "").encode(), secret.encode()))


def claims_allow(owner: str, password: str, mac: str) -> bool:
    """Asks the station's claims service whether this owner's webhook may send for this board."""
    body = json.dumps({"owner": owner, "password": password, "mac": mac}).encode()
    request = urllib.request.Request("http://claims:8080/webhook", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=10) as reply:
        return json.load(reply)["result"] == "allow"


class MetadataCache:
    """
    In-memory cache for LoRa device metadata with disk persistence.

    LoRa sensors send DeviceMetadataV2 (location, board_type, node_name, etc.)
    separately from SensorReadingV2 (measurements). This cache stores the
    metadata so readings can be enriched when they arrive.
    """

    def __init__(self, cache_file: Optional[str] = None, max_age_hours: int = 72):
        self.cache: Dict[int, Dict[str, Any]] = {}
        self.cache_file = cache_file
        self.max_age_seconds = max_age_hours * 3600
        self.lock = threading.RLock()
        self.logger = logging.getLogger("MetadataCache")

        if cache_file:
            self._load_from_disk()

    def _load_from_disk(self):
        if not self.cache_file or not os.path.exists(self.cache_file):
            return
        try:
            with open(self.cache_file) as f:
                data = json.load(f)
            self.cache = {int(k): v for k, v in data.items()}
            self.logger.info("Loaded %d cached devices from %s", len(self.cache), self.cache_file)
        except Exception as e:
            self.logger.warning("Failed to load metadata cache: %s", e)

    def _save_to_disk(self):
        if not self.cache_file:
            return
        try:
            with open(self.cache_file, "w") as f:
                json.dump({str(k): v for k, v in self.cache.items()}, f)
        except Exception as e:
            self.logger.warning("Failed to save metadata cache: %s", e)

    def update(self, device_id: int, metadata: Dict[str, Any]):
        # A node splits its details over several packets when the radio is slow, so an
        # empty field means "not in this packet" and keeps what an earlier one said.
        # Each field ages on its own: one cleared on the node goes after max_age.
        with self.lock:
            now = time.time()
            said = {k: v for k, v in metadata.items() if v not in (None, "", {})}
            old = self.get(device_id) or {}
            # An entry saved without "seen" had all its fields said when it was cached.
            before = old["seen"] if "seen" in old else {
                k: old["cached_at"] for k, v in old.items() if k != "cached_at" and v not in (None, "", {})}
            seen = {k: t for k, t in before.items() if now - t <= self.max_age_seconds}
            seen.update(dict.fromkeys(said, now))
            kept = {k: old[k] for k in seen if k in old}
            self.cache[device_id] = {**metadata, **kept, **said, "seen": seen, "cached_at": now}
            self._save_to_disk()

    def get(self, device_id: int) -> Optional[Dict[str, Any]]:
        with self.lock:
            if device_id not in self.cache:
                return None
            metadata = self.cache[device_id]
            if time.time() - metadata.get("cached_at", 0) > self.max_age_seconds:
                return None
            return metadata

    def get_stats(self) -> Dict[str, int]:
        with self.lock:
            return {"total_devices": len(self.cache)}


# ── WeSenseIngester ───────────────────────────────────────────────────


def topic_device_id(topic: str):
    """The device ID a board's messages carry, from the name it has in its topic (the MAC, reversed)."""
    # Read exactly as the deploy repo's claims service reads it: a name the two took differently
    # would get past the broker's claim check.
    found = re.fullmatch(r"wesense/v2/wifi/[^/]+/[^/]+/[^/]*_([0-9a-f]{12}|[0-9a-f]{16})", topic)
    if not found or not topic.isprintable():
        return None
    mac = bytes.fromhex(found[1])[::-1]
    if len(mac) == 8 and mac[3:5] == b"\xff\xfe":   # C6 reports the 6-byte address inside its 8-byte one
        mac = mac[:3] + mac[5:]
    return f"wesense_{mac.hex():0>16}" if len(mac) == 6 else None


class WeSenseIngester:
    """
    Unified WeSense ingester handling WiFi, LoRa, and TTN webhook inputs.

    Uses wesense-ingester-core ReadingPipeline for geocoding, Ed25519 signing,
    MQTT publishing, and storage gateway writes. This adapter only implements
    WeSense-specific logic: protobuf decoding, LoRa metadata caching, topic
    routing, and TTN webhook HTTP receiver.
    """

    def __init__(self):
        # Logging
        self.logger = setup_logging(
            "wesense_ingester",
            enable_future_timestamp_log=True,
        )
        self.ft_logger = logging.getLogger("wesense_ingester.future_timestamps")

        # Reading pipeline — handles geocoding, signing, MQTT publish, gateway POST
        mqtt_config = MQTTPublisherConfig(
            broker=os.getenv("WESENSE_OUTPUT_BROKER", "localhost"),
            port=int(os.getenv("WESENSE_OUTPUT_PORT", "1883")),
            username=os.getenv("WESENSE_OUTPUT_USERNAME"),
            password=os.getenv("WESENSE_OUTPUT_PASSWORD"),
            client_id="wesense_unified_publisher",
            use_tls=os.getenv("MQTT_USE_TLS", "").lower() in ("true", "1", "yes"),
            ca_certfile=os.getenv("TLS_CA_CERTFILE"),
        )
        self.pipeline = ReadingPipeline(
            name="wesense", mqtt_config=mqtt_config, enable_dedup=False,
        )

        # LoRa metadata cache
        cache_file = os.getenv("METADATA_CACHE_FILE", "cache/metadata_cache.json")
        os.makedirs(os.path.dirname(cache_file) or ".", exist_ok=True)
        self.metadata_cache = MetadataCache(cache_file=cache_file)

        # MQTT input client
        self.mqtt_client = None

        # Stats
        self.stats = {
            "wifi_readings": 0,
            "lora_readings": 0,
            "lora_metadata": 0,
            "ttn_uplinks": 0,
            "future_timestamps": 0,
            "cache_hits": 0,
            "cache_misses": 0,
        }

    # ── Protobuf decoding ─────────────────────────────────────────

    def _decode_sensor_reading(self, payload: bytes) -> Optional[Dict[str, Any]]:
        """Decode a SensorReadingV2 protobuf message."""
        try:
            msg = proto.SensorReadingV2()
            msg.ParseFromString(payload)

            measurements = []
            for sv in msg.measurements:
                reading_type_name = proto.ReadingType.Name(sv.reading_type)
                sensor_model_name = (
                    proto.SensorModel.Name(sv.sensor_model) if sv.sensor_model else None
                )

                measurements.append({
                    "reading_type": READING_TYPE_MAP.get(
                        reading_type_name, reading_type_name.lower()
                    ),
                    "reading_type_raw": reading_type_name,
                    "value": sv.value,
                    "sensor_model": SENSOR_MODEL_MAP.get(sensor_model_name, sensor_model_name),
                    "timestamp": msg.timestamp,
                })

            deployment_type_name = proto.DeploymentType.Name(msg.deployment_type)
            board_type_name = (
                proto.BoardType.Name(msg.board_type) if msg.board_type else None
            )
            altitude = (
                msg.altitude_cm / 100.0
                if hasattr(msg, "altitude_cm") and msg.altitude_cm
                else None
            )

            return {
                "device_id": f"wesense_{msg.device_id:016x}",
                "device_id_raw": msg.device_id,
                "timestamp": msg.timestamp,
                "latitude": msg.latitude_e5 / 100000.0 if msg.latitude_e5 else None,
                "longitude": msg.longitude_e5 / 100000.0 if msg.longitude_e5 else None,
                "altitude": altitude,
                "board_type": (
                    BOARD_TYPE_MAP.get(board_type_name, board_type_name)
                    if board_type_name
                    else None
                ),
                "node_name": msg.node_name or None,
                "node_info": msg.node_info or None,
                "node_info_url": msg.node_info_url or None,
                "firmware_version": msg.firmware_version or None,
                "deployment_type": DEPLOYMENT_TYPE_MAP.get(
                    deployment_type_name, "UNKNOWN"
                ),
                "measurements": measurements,
            }
        except Exception as e:
            self.logger.error("Failed to decode SensorReadingV2: %s", e)
            if DEBUG:
                self.logger.debug("Raw payload (first 50 bytes): %s", payload[:50].hex())
            return None

    def _decode_device_metadata(self, payload: bytes) -> Optional[Dict[str, Any]]:
        """Decode a DeviceMetadataV2 protobuf message."""
        try:
            msg = proto.DeviceMetadataV2()
            msg.ParseFromString(payload)

            metadata = {
                "device_id_raw": msg.device_id,
                "latitude": msg.latitude_e5 / 100000.0 if msg.latitude_e5 else None,
                "longitude": msg.longitude_e5 / 100000.0 if msg.longitude_e5 else None,
                "altitude": msg.altitude_cm / 100.0 if msg.altitude_cm else None,
                "board_type": (
                    proto.BoardType.Name(msg.board_type) if msg.board_type else ""
                ),
                "deployment_type": (
                    proto.DeploymentType.Name(msg.deployment_type)
                    if msg.deployment_type
                    else ""
                ),
                "node_name": msg.node_name or "",
                "node_info": msg.node_info or "",
                "node_info_url": msg.node_info_url or "",
                "firmware_version": msg.firmware_version or "",
                "calibrations": {},
            }

            for cal in msg.calibrations:
                sensor = proto.SensorModel.Name(cal.sensor_model)
                metadata["calibrations"][sensor] = {
                    "status": proto.CalibrationStatus.Name(cal.status),
                    "method": proto.CalibrationMethod.Name(cal.method),
                    "date": cal.calibration_date,
                }

            # Geocode if we have location
            if metadata["latitude"] and metadata["longitude"]:
                geo = self.pipeline.geocoder.reverse_geocode(
                    metadata["latitude"], metadata["longitude"]
                )
                if geo:
                    metadata["geo_country"] = geo["geo_country"]
                    metadata["geo_subdivision"] = geo["geo_subdivision"]

            return metadata
        except Exception as e:
            self.logger.error("Failed to decode DeviceMetadataV2: %s", e)
            return None

    # ── Future timestamp check ────────────────────────────────────

    def _check_future_timestamp(
        self, timestamp: int, device_id: str, node_name: str = None
    ) -> bool:
        """Check if timestamp is too far in the future. Returns True if rejected."""
        current_time = int(time.time())
        time_delta = timestamp - current_time
        if time_delta <= FUTURE_TIMESTAMP_TOLERANCE:
            return False

        self.stats["future_timestamps"] += 1

        if time_delta > 86400:
            delta_str = f"{time_delta / 86400:.1f} days"
        elif time_delta > 3600:
            delta_str = f"{time_delta / 3600:.1f} hours"
        elif time_delta > 60:
            delta_str = f"{time_delta / 60:.1f} minutes"
        else:
            delta_str = f"{time_delta} seconds"

        self.ft_logger.warning(
            "FUTURE_TIMESTAMP | node_name=%s | device_id=%s | "
            "timestamp=%s | ahead_by=%s | raw_delta_seconds=%d",
            node_name or device_id,
            device_id,
            datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S"),
            delta_str,
            time_delta,
        )
        return True

    # ── Process WiFi reading ──────────────────────────────────────

    def _process_wifi_reading(self, topic: str, payload: bytes):
        """Process a WiFi SensorReadingV2 (full message with all fields)."""
        decoded = self._decode_sensor_reading(payload)
        if not decoded:
            return

        device_id = decoded["device_id"]
        timestamp = decoded["timestamp"]

        # The broker decides who may publish to a topic, so the message must be from that board.
        if topic.startswith("wesense/v2/wifi/") and topic_device_id(topic) != device_id:
            self.logger.warning("Dropped a reading from %s: not the board its topic names (%r)", device_id, topic)
            return

        if self._check_future_timestamp(timestamp, device_id, decoded.get("node_name")):
            return

        latitude = decoded.get("latitude")
        longitude = decoded.get("longitude")

        # Geocode
        geo_country = ""
        geo_subdivision = ""
        if latitude and longitude:
            geo = self.pipeline.geocoder.reverse_geocode(latitude, longitude)
            if geo:
                geo_country = geo["geo_country"]
                geo_subdivision = geo["geo_subdivision"]

        # Fall back to topic-based geo if not available from coordinates
        topic_parts = topic.split("/")
        if not geo_country:
            if len(topic_parts) >= 6 and topic_parts[2] == "wifi":
                geo_country = topic_parts[3].lower()
                geo_subdivision = topic_parts[4]
            elif len(topic_parts) >= 5:
                geo_country = topic_parts[2].lower()
                geo_subdivision = topic_parts[3]

        deployment_type = decoded.get("deployment_type", "UNKNOWN")
        deployment_type_source = "manual" if deployment_type != "UNKNOWN" else "unknown"

        for measurement in decoded.get("measurements", []):
            reading_type = measurement["reading_type"]
            raw_value = measurement["value"]
            sensor_model = measurement.get("sensor_model")
            unit = READING_UNITS.get(reading_type, "")
            decimals = READING_DECIMALS.get(reading_type, 2)
            value = round(float(raw_value), decimals)
            reading_timestamp = measurement.get("timestamp", timestamp)

            self.pipeline.process({
                "device_id": device_id,
                "timestamp": reading_timestamp,
                "reading_type": reading_type,
                "value": value,
                "unit": unit,
                "latitude": latitude,
                "longitude": longitude,
                "altitude": decoded.get("altitude"),
                "data_source": "wesense",
                "data_source_name": "WeSense",
                "sensor_transport": "wifi",
                "geo_country": geo_country,
                "geo_subdivision": geo_subdivision,
                "board_model": decoded.get("board_type") or "",
                "sensor_model": sensor_model or "",
                "deployment_type": deployment_type,
                "deployment_type_source": deployment_type_source,
                "node_name": decoded.get("node_name") or "",
                "node_info": decoded.get("node_info") or "",
                "node_info_url": decoded.get("node_info_url") or "",
                "firmware_version": decoded.get("firmware_version") or "",
                "location_source": "gps",
                "network_source": "mqtt",
            })

        self.stats["wifi_readings"] += 1

        self.logger.info(
            "[%s/%s] Buffered %d WiFi readings from %s",
            geo_country, geo_subdivision,
            len(decoded.get("measurements", [])),
            device_id,
        )

    # ── Process LoRa reading ──────────────────────────────────────

    def _process_lora_reading(self, topic: str, payload: bytes, network_source: str = "chirpstack",
                              radio: Optional[Dict[str, Any]] = None):
        """Process a LoRa SensorReadingV2 (merged with cached metadata)."""
        decoded = self._decode_sensor_reading(payload)
        if not decoded:
            return

        device_id = decoded["device_id"]
        device_id_raw = decoded["device_id_raw"]
        timestamp = decoded["timestamp"]

        if self._check_future_timestamp(timestamp, device_id):
            return

        # Get cached metadata for this device
        cached = self.metadata_cache.get(device_id_raw)
        if cached:
            self.stats["cache_hits"] += 1
        else:
            self.stats["cache_misses"] += 1

        # Start with reading values, fill gaps from cache
        latitude = decoded.get("latitude")
        longitude = decoded.get("longitude")
        altitude = decoded.get("altitude")
        board_type = decoded.get("board_type") or ""
        deployment_type = decoded.get("deployment_type", "UNKNOWN")
        node_name = decoded.get("node_name") or ""
        node_info = decoded.get("node_info") or ""
        node_info_url = decoded.get("node_info_url") or ""
        firmware_version = decoded.get("firmware_version") or ""
        geo_country = ""
        geo_subdivision = ""

        if cached:
            if not latitude:
                latitude = cached.get("latitude")
            if not longitude:
                longitude = cached.get("longitude")
            if not altitude:
                altitude = cached.get("altitude")
            if not board_type or board_type == "UNKNOWN":
                cached_bt = cached.get("board_type", "")
                if cached_bt:
                    board_type = BOARD_TYPE_MAP.get(cached_bt, cached_bt)
            if deployment_type == "UNKNOWN":
                cached_dt = cached.get("deployment_type", "")
                if cached_dt and cached_dt != "DEPLOYMENT_UNKNOWN":
                    deployment_type = DEPLOYMENT_TYPE_MAP.get(cached_dt, cached_dt)
            if not node_name:
                node_name = cached.get("node_name", "")
            if not node_info:
                node_info = cached.get("node_info", "")
            if not node_info_url:
                node_info_url = cached.get("node_info_url", "")
            if not firmware_version:
                firmware_version = cached.get("firmware_version", "")
            geo_country = cached.get("geo_country", "")
            geo_subdivision = cached.get("geo_subdivision", "")

        # Geocode if we have coords but no geo data
        if latitude and longitude and not geo_country:
            geo = self.pipeline.geocoder.reverse_geocode(latitude, longitude)
            if geo:
                geo_country = geo["geo_country"]
                geo_subdivision = geo["geo_subdivision"]

        # Skip writing if no location — readings are useless without coordinates.
        # Location arrives via DeviceMetadataV2 (cached); subsequent readings will have it.
        if not latitude or not longitude:
            self.logger.info(
                "Skipping %d readings from %s — no location yet (waiting for metadata)",
                len(decoded.get("measurements", [])), device_id,
            )
            return

        deployment_type_source = (
            "manual" if deployment_type not in ("UNKNOWN", "DEPLOYMENT_UNKNOWN", "") else "unknown"
        )

        # Map board_type from enum name to display name if still an enum name
        if board_type in BOARD_TYPE_MAP:
            board_type = BOARD_TYPE_MAP[board_type]

        for measurement in decoded.get("measurements", []):
            reading_type = measurement["reading_type"]
            raw_value = measurement["value"]
            sensor_model = measurement.get("sensor_model") or ""
            unit = READING_UNITS.get(reading_type, "")
            decimals = READING_DECIMALS.get(reading_type, 2)
            value = round(float(raw_value), decimals)

            self.pipeline.process({
                "device_id": device_id,
                "timestamp": timestamp,
                "reading_type": reading_type,
                "value": value,
                "unit": unit,
                "latitude": latitude,
                "longitude": longitude,
                "altitude": altitude,
                "data_source": "wesense",
                "data_source_name": "WeSense",
                "sensor_transport": "lorawan",
                "geo_country": geo_country,
                "geo_subdivision": geo_subdivision,
                "board_model": board_type or "",
                "sensor_model": sensor_model or "",
                "deployment_type": deployment_type if deployment_type != "DEPLOYMENT_UNKNOWN" else "UNKNOWN",
                "deployment_type_source": deployment_type_source,
                "node_name": node_name or "",
                "node_info": node_info or "",
                "node_info_url": node_info_url or "",
                "firmware_version": firmware_version,
                "location_source": "gps",
                "network_source": network_source,
                **(radio or ttn_radio({})),
            })

        self.stats["lora_readings"] += 1

        self.logger.info(
            "Processed %d LoRa readings from %s (cache %s, network %s)",
            len(decoded.get("measurements", [])),
            device_id,
            "hit" if cached else "miss",
            network_source,
        )

    # ── Process LoRa metadata ─────────────────────────────────────

    def _process_lora_metadata(self, topic: str, payload: bytes):
        """Process a DeviceMetadataV2 message and cache it."""
        metadata = self._decode_device_metadata(payload)
        if not metadata:
            return

        device_id_raw = metadata["device_id_raw"]
        device_id_str = f"wesense_{device_id_raw:016x}"

        self.metadata_cache.update(device_id_raw, metadata)
        self.stats["lora_metadata"] += 1

        self.logger.info(
            "Cached metadata for %s (%s)",
            device_id_str,
            metadata.get("node_name") or "unnamed",
        )

    # ── MQTT callbacks ────────────────────────────────────────────

    def _on_connect(self, client, userdata, flags, rc, properties=None):
        if rc == 0:
            self._mqtt_ever_connected = True
            self.logger.info("Connected to MQTT broker")

            # Allow custom topic override
            topics_env = os.getenv("MQTT_SUBSCRIBE_TOPICS")
            if topics_env:
                topics = [(t.strip(), 0) for t in topics_env.split(",")]
            else:
                topics = [
                    ("wesense/v2/wifi/#", 0),
                    ("wesense/v2/lora/#", 0),
                ]

            for topic, qos in topics:
                client.subscribe(topic, qos)
                self.logger.info("Subscribed to %s", topic)
        else:
            self.logger.error("MQTT connection failed (rc=%d)", rc)

    def _on_disconnect(self, client, userdata, flags, rc, properties=None):
        if rc != 0:
            if getattr(self, '_mqtt_ever_connected', False):
                self.logger.warning("Unexpected MQTT disconnection (rc=%s)", rc)
            else:
                self.logger.debug("MQTT connection attempt failed (rc=%s), will retry", rc)

    def _on_message(self, client, userdata, msg):
        try:
            topic_parts = msg.topic.split("/")

            # Skip non-sensor topics
            if "diagnostic" in topic_parts or "status" in topic_parts:
                return

            # Skip Meshtastic topics
            if msg.topic.startswith("msh/"):
                return

            # Check payload is protobuf (not JSON)
            if len(msg.payload) == 0 or msg.payload[0] in (0x7B, 0x5B):
                return

            # Route by topic
            wifi = msg.topic.startswith("wesense/v2/wifi/")   # its other parts are the sender's choice
            if not wifi and "/lora/metadata/" in msg.topic:
                self._process_lora_metadata(msg.topic, msg.payload)
            elif not wifi and ("/lora/" in msg.topic or msg.topic.endswith("/lora")):
                self._process_lora_reading(msg.topic, msg.payload)
            else:
                self._process_wifi_reading(msg.topic, msg.payload)

        except Exception as e:
            self.logger.error("Error processing message on %s: %s", msg.topic, e)

    # ── TTN Webhook ───────────────────────────────────────────────

    def _start_ttn_webhook(self):
        """Start Flask TTN webhook server in a daemon thread."""
        try:
            from flask import Flask, request, jsonify  # noqa: F811
        except ImportError:
            self.logger.error(
                "Flask not installed - TTN webhook disabled. "
                "Install with: pip install flask"
            )
            return

        # The endpoint is meant to be reached from the internet, and what it accepts is signed
        # as this station's, so it never runs open.
        webhook_secret = os.getenv("TTN_WEBHOOK_SECRET")
        if not webhook_secret:
            raise SystemExit(
                "TTN_WEBHOOK_ENABLED is true but TTN_WEBHOOK_SECRET is empty. Set it in .env to a long "
                "random value, and give the same value as the password of the webhook's basic "
                "authentication in The Things Network."
            )

        app = Flask("ttn_webhook")
        app.logger.setLevel(logging.WARNING)
        app.config["MAX_CONTENT_LENGTH"] = 1 * 1024 * 1024  # 1MB — TTN payloads are tiny

        MAX_BASE64_PAYLOAD = 10_000  # ~7.5KB decoded — sensor readings are <1KB

        @app.route("/health", methods=["GET"])
        def health():
            mqtt_connected = (
                self.pipeline._publisher.is_connected()
                if self.pipeline._publisher else False
            )
            return jsonify({
                "status": "healthy",
                "mqtt_connected": mqtt_connected,
            }), 200

        owner_logins = os.getenv("MQTT_OWNER_LOGINS") == "true"

        def owner_of(auth):
            """The owner ID, for a webhook that names one on a station with owner logins."""
            found = re.fullmatch("owner-([0-9a-f]{16})", (auth and auth.username) or "")
            return found[1] if found and owner_logins and auth.type == "basic" else None

        @app.before_request
        def ttn_refuse_strangers():
            auth = request.authorization
            if not request.path.startswith("/ttn/") or ttn_authorised(auth, webhook_secret):
                return None
            if owner_of(auth):   # may send uplinks only; each is checked against the board it is from
                return None if request.path == "/ttn/uplink" else (jsonify({"status": "ok"}), 200)
            why = (f"wrong password ({len(auth.password or '')} characters, expected {len(webhook_secret)})"
                   if auth and auth.type == "basic" else "no basic authentication")
            self.logger.warning("[TTN] Refused %s: %s", request.path, why)
            return jsonify({"error": "Unauthorised"}), 401

        @app.route("/ttn/uplink", methods=["POST"])
        def ttn_uplink():
            try:
                data = request.get_json()
                if not data:
                    return jsonify({"error": "Empty payload"}), 400

                end_device_ids = data.get("end_device_ids", {})
                device_id = end_device_ids.get("device_id", "unknown")
                dev_eui = end_device_ids.get("dev_eui", "")

                uplink_message = data.get("uplink_message", {})
                frm_payload_b64 = uplink_message.get("frm_payload")
                f_port = uplink_message.get("f_port", 0)

                if not frm_payload_b64:
                    return jsonify({"status": "ok", "message": "No payload"}), 200

                if not isinstance(frm_payload_b64, str) or len(frm_payload_b64) > MAX_BASE64_PAYLOAD:
                    return jsonify({"error": "Payload too large"}), 400

                try:
                    payload_bytes = base64.b64decode(frm_payload_b64)
                except Exception:
                    return jsonify({"error": "Invalid base64"}), 400

                auth = request.authorization
                if not ttn_authorised(auth, webhook_secret):
                    decode = self._decode_device_metadata if f_port == 2 else self._decode_sensor_reading
                    message = decode(payload_bytes)
                    mac = f"{message['device_id_raw']:012x}" if message else ""
                    if not message or not claims_allow(owner_of(auth), auth.password or "", mac):
                        self.logger.warning("[TTN] Refused an uplink from %s: board %s is not %s's",
                                            device_id, mac, auth.username)
                        return jsonify({"error": "Not your board"}), 403

                # Build topic-style device ID
                topic_device_id = (
                    f"{device_id}_{dev_eui[-6:].lower()}" if dev_eui else device_id
                )

                # Process directly (skip MQTT round-trip)
                if f_port == 2:
                    self._process_lora_metadata(
                        f"wesense/v2/lora/metadata/{topic_device_id}",
                        payload_bytes,
                    )
                else:
                    self._process_lora_reading(
                        f"wesense/v2/lora/{topic_device_id}",
                        payload_bytes,
                        network_source="ttn",
                        radio=ttn_radio(uplink_message),
                    )

                self.stats["ttn_uplinks"] += 1

                rx_meta = uplink_message.get("rx_metadata", [{}])
                rssi = rx_meta[0].get("rssi", "N/A") if rx_meta else "N/A"
                self.logger.info(
                    "[TTN] %s | %d bytes | port=%d | rssi=%s",
                    device_id, len(payload_bytes), f_port, rssi,
                )

                return jsonify({"status": "ok"}), 200

            except Exception as e:
                self.logger.error("Error processing TTN uplink: %s", e)
                return jsonify({"error": "Internal processing error"}), 500

        @app.route("/ttn/join", methods=["POST"])
        def ttn_join():
            data = request.get_json() or {}
            device_id = data.get("end_device_ids", {}).get("device_id", "unknown")
            self.logger.info("[TTN] Device %s joined network", device_id)
            return jsonify({"status": "ok"}), 200

        @app.route("/ttn/downlink/ack", methods=["POST"])
        def ttn_downlink_ack():
            data = request.get_json() or {}
            device_id = data.get("end_device_ids", {}).get("device_id", "unknown")
            self.logger.info("[TTN] Device %s acknowledged downlink", device_id)
            return jsonify({"status": "ok"}), 200

        def run_server():
            try:
                from waitress import serve
                self.logger.info(
                    "TTN webhook server starting on %s:%d (waitress)",
                    TTN_WEBHOOK_HOST, TTN_WEBHOOK_PORT,
                )
                serve(
                    app,
                    host=TTN_WEBHOOK_HOST,
                    port=TTN_WEBHOOK_PORT,
                    _quiet=True,
                    channel_timeout=30,
                    connection_limit=100,
                    recv_bytes=65536,
                )
            except ImportError:
                self.logger.info(
                    "TTN webhook server starting on %s:%d (flask dev server)",
                    TTN_WEBHOOK_HOST, TTN_WEBHOOK_PORT,
                )
                app.run(
                    host=TTN_WEBHOOK_HOST, port=TTN_WEBHOOK_PORT, use_reloader=False
                )

        self.ttn_app = app
        thread = threading.Thread(target=run_server, daemon=True)
        thread.start()

    # ── Stats ─────────────────────────────────────────────────────

    def print_stats(self):
        pipeline_stats = self.pipeline.get_stats()
        storage_stats = pipeline_stats.get(
            "gateway", {"total_written": 0, "buffer_size": 0}
        )
        cache_stats = self.metadata_cache.get_stats()

        # Resource telemetry — diagnose memory pressure from logs after a crash
        import resource
        rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024  # macOS=bytes, Linux=KB
        # On Linux ru_maxrss is in KB; on macOS it's in bytes
        if sys.platform == "darwin":
            rss_mb = rss_mb / 1024
        self.logger.info(
            "RESOURCES | rss=%.0fMB | threads=%d",
            rss_mb, threading.active_count(),
        )

        self.logger.info(
            "STATS | wifi=%d | lora=%d | lora_meta=%d | ttn=%d | "
            "cache_hits=%d | cache_misses=%d | cached_devices=%d | "
            "written=%d | buffer=%d | future_ts=%d",
            self.stats["wifi_readings"],
            self.stats["lora_readings"],
            self.stats["lora_metadata"],
            self.stats["ttn_uplinks"],
            self.stats["cache_hits"],
            self.stats["cache_misses"],
            cache_stats["total_devices"],
            storage_stats["total_written"],
            storage_stats["buffer_size"],
            self.stats["future_timestamps"],
        )

    # ── Lifecycle ─────────────────────────────────────────────────

    def _cleanup(self):
        self.logger.info("Shutting down...")

        if self.mqtt_client:
            self.mqtt_client.loop_stop()
            self.mqtt_client.disconnect()
        self.pipeline.close()

        self.logger.info("Shutdown complete")

    def run(self):
        shutdown = Shutdown(name="wesense")

        self.logger.info("=" * 60)
        self.logger.info("WeSense Ingester (Unified: WiFi + LoRa + TTN)")
        self.logger.info("=" * 60)

        # Connect MQTT input
        input_broker = os.getenv("MQTT_BROKER", "localhost")
        input_port = int(os.getenv("MQTT_PORT", "1883"))
        client_id = os.getenv("MQTT_INPUT_CLIENT_ID", "wesense_unified_input")

        self.mqtt_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
        )

        username = os.getenv("MQTT_USERNAME")
        password = os.getenv("MQTT_PASSWORD")
        if username:
            self.mqtt_client.username_pw_set(username, password)
        configure_mqtt_tls(self.mqtt_client)

        self.mqtt_client.on_connect = self._on_connect
        self.mqtt_client.on_disconnect = self._on_disconnect
        self.mqtt_client.on_message = self._on_message

        self.logger.info("Connecting to MQTT broker %s:%d", input_broker, input_port)
        retry_delay = 5
        while not shutdown.requested:
            try:
                self.mqtt_client.connect(input_broker, input_port, keepalive=60)
                break
            except (ConnectionRefusedError, OSError) as e:
                self.logger.warning(
                    "MQTT broker not available (%s), retrying in %ds", e, retry_delay,
                )
                if shutdown.sleep(retry_delay):
                    break
                retry_delay = min(retry_delay * 2, 60)

        if shutdown.requested:
            self._cleanup()
            return

        self.mqtt_client.loop_start()

        # Start TTN webhook if enabled
        if TTN_WEBHOOK_ENABLED:
            self._start_ttn_webhook()
        else:
            self.logger.info("TTN webhook disabled (set TTN_WEBHOOK_ENABLED=true to enable)")

        # Main loop with periodic stats
        while not shutdown.requested:
            if shutdown.sleep(STATS_INTERVAL):
                break
            self.print_stats()

        self._cleanup()


def main():
    ingester = WeSenseIngester()
    ingester.run()


if __name__ == "__main__":
    main()
