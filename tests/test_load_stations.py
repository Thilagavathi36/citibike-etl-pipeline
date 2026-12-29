"""These tests check the file reading. They need no database."""
import json

import pytest

from src.ingestion import load_stations as loader


def test_newest_file_is_picked(tmp_path):
    folder = tmp_path / "station_information"
    folder.mkdir()
    for time_text in ("20261224T100000Z", "20261225T100000Z"):
        (folder / f"station_information_{time_text}.json").write_text("{}")
    assert "20261225" in loader.newest_file(tmp_path).name


def test_no_file_gives_clear_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        loader.newest_file(tmp_path)


def test_missing_column_becomes_none(tmp_path):
    station = {"station_id": "1", "name": "Grove St", "capacity": 20, "extra": "x"}
    file_path = tmp_path / "stations.json"
    file_path.write_text(json.dumps({"data": {"stations": [station]}}))
    assert loader.read_stations(file_path) == [
        ("1", None, "Grove St", 20, None, None, None)
    ]
