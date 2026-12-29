"""Check that facts join to the correct version of a station."""
import pytest

from src.transformations import gold

HISTORY = [
    # JC002 changed from 14 to 19 docks on 29 December
    ("a", "JC002", "Paulus Hook", 14, "2026-12-29 09:00:00", "2026-12-29 10:00:00"),
    ("a", "JC002", "Paulus Hook", 19, "2026-12-29 10:00:00", None),
    ("b", "JC003", "City Hall", 22, "2026-12-29 09:00:00", None),
]


@pytest.fixture(scope="module")
def dim_station(spark):
    df = spark.createDataFrame(
        HISTORY, "station_id STRING, short_name STRING, name STRING, capacity INT, s STRING, e STRING")
    return gold.build_dim_station(df.selectExpr(
        "station_id", "short_name", "name", "capacity", "40.7D AS lat", "-74.0D AS lon",
        "CAST(s AS TIMESTAMP) AS __START_AT", "CAST(e AS TIMESTAMP) AS __END_AT"))


def make_trips(spark, *rows):
    df = spark.createDataFrame(
        list(rows), "ride_id STRING, start STRING, start_station_id STRING, end_station_id STRING")
    return df.selectExpr(
        "ride_id", "CAST(start AS TIMESTAMP) AS started_at",
        "CAST(start AS TIMESTAMP) + INTERVAL 10 MINUTES AS ended_at",
        "start_station_id", "end_station_id", "'member' AS rider_type",
        "'classic_bike' AS bike_type", "10.0D AS duration_minutes")


def test_trip_gets_the_version_that_was_valid_then(spark, dim_station):
    trips = make_trips(
        spark,
        ("old", "2026-11-05 08:00:00", "JC002", "JC003"),
        ("new", "2026-12-30 08:00:00", "JC002", "JC003"),
    )
    fact = gold.build_fact_trips(trips, dim_station)
    joined = fact.join(dim_station, fact.start_station_key == dim_station.station_key)
    capacity = {row.ride_id: row.capacity for row in joined.select("ride_id", "capacity").collect()}
    assert capacity == {"old": 14, "new": 19}


def test_missing_station_becomes_unknown(spark, dim_station):
    trips = make_trips(spark, ("1", "2026-11-05 08:00:00", "JC002", None))
    row = gold.build_fact_trips(trips, dim_station).first()
    assert row.end_station_key == gold.UNKNOWN
    assert row.start_station_key != gold.UNKNOWN
    assert row.date_key == 20261105


def test_station_has_only_one_current_row(dim_station):
    current = dim_station.where("is_current AND station_id = 'a'").select("capacity").collect()
    assert [row.capacity for row in current] == [19]


def test_date_table_has_no_missing_days(spark):
    trips = make_trips(spark, ("1", "2026-11-28 08:00:00", None, None))
    status = spark.sql("SELECT TIMESTAMP '2026-12-01 09:00:00' AS snapshot_at")
    rows = gold.build_dim_date(trips, status).orderBy("date").collect()
    assert [row.date_key for row in rows] == [20261128, 20261129, 20261130, 20261201]
    assert [row.is_weekend for row in rows] == [True, True, False, False]


def test_status_gets_the_closest_weather(spark, dim_station):
    status = spark.sql("""SELECT 'a' AS station_id, TIMESTAMP '2026-12-29 09:30:00' AS snapshot_at,
        5 AS bikes_available, 1 AS ebikes_available, 9 AS docks_available""")
    weather = gold.build_dim_weather(spark.sql("""
        SELECT TIMESTAMP '2026-12-29 09:30:05' AS snapshot_at, 3.0D AS temperature_c,
               0.0D AS precipitation_mm, 9.0D AS wind_speed_kmh
        UNION ALL SELECT TIMESTAMP '2026-12-24 09:30:00', 30.0D, 1.0D, 9.0D"""))
    fact = gold.build_fact_station_status(status, dim_station, weather)
    rows = fact.join(weather, "weather_key").collect()
    assert [row.temperature_group for row in rows] == ["Cold"]
