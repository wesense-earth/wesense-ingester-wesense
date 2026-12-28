"""The name a board type is stored under; "My sensors" picks its picture by this."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402


def test_the_solar_node_is_named():
    number = main.proto.BoardType.Value("WESENSE_SOLAR_NODE")
    assert number == 102
    assert main.BOARD_TYPE_MAP[main.proto.BoardType.Name(number)] == "WeSense solar node"


def test_every_board_type_has_a_name():
    assert set(main.proto.BoardType.keys()) <= set(main.BOARD_TYPE_MAP)
