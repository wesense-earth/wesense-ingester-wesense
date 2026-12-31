"""The SHT4x model a board reports is stored as it is."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402


def test_the_sht4x_variants_are_named():
    for number, name in ((16, "SHT40"), (17, "SHT41"), (18, "SHT45")):
        assert main.SENSOR_MODEL_MAP[main.proto.SensorModel.Name(number)] == name


def test_every_sensor_model_has_a_name():
    assert set(main.proto.SensorModel.keys()) <= set(main.SENSOR_MODEL_MAP)


def test_the_new_sensors_are_named():
    names = {19: "BMP58x", 20: "BMP580", 21: "BMP581", 22: "BMP585", 23: "INA226",
             24: "TSL2591", 25: "LTR-390UV", 26: "SPS30", 27: "IM73D122"}
    for number, name in names.items():
        assert main.SENSOR_MODEL_MAP[main.proto.SensorModel.Name(number)] == name


def test_the_new_reading_types_are_stored():
    for number, name in ((15, "light_level"), (16, "uv_index"), (17, "noise_level")):
        stored = main.READING_TYPE_MAP[main.proto.ReadingType.Name(number)]
        assert stored == name
        assert stored in main.READING_UNITS and stored in main.READING_DECIMALS
