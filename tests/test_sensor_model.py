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
