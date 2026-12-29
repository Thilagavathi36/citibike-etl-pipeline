"""These tests check names and SQL text. They do not connect to Databricks."""
import pytest

from src.common import config
from src.transformations import bronze


def test_table_name_changes_with_env():
    assert config.table_name("dev", "bronze", "trips") == "workspace.dev_bronze.trips"
    assert config.table_name("prod", "bronze", "trips") == "workspace.prod_bronze.trips"


def test_wrong_env_is_an_error():
    with pytest.raises(ValueError):
        config.table_name("test", "bronze", "trips")


def test_each_stream_has_its_own_checkpoint():
    first = config.checkpoint_path("dev", "bronze_weather")
    second = config.checkpoint_path("dev", "bronze_station_status")
    assert first != second


def test_all_trip_columns_are_text():
    sql = bronze.create_trips_sql("t")
    assert sql.count(" STRING") == len(bronze.TRIP_COLUMNS) + 1
