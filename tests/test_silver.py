"""Give a few good and bad rows to the silver code, and check where they go."""
import json

from src.common import quality
from src.transformations import silver
from src.transformations.bronze import TRIP_COLUMNS

START, END = "2026-11-05 10:00:00", "2026-11-05 10:15:00"


def trips(spark, *rows):
    """Each row is (ride_id, started_at, ended_at, end_station_id, rider_type)."""
    data = [
        (ride_id, "classic_bike", start, end, "Grove St", "JC005", "City Hall", station,
         "40.7", "-74.0", "40.7", "-74.0", rider, "file.csv", "2026-12-29")
        for ride_id, start, end, station, rider in rows
    ]
    schema = ", ".join(f"{c} STRING" for c in TRIP_COLUMNS + ["source_file", "loaded_at"])
    return silver.clean_trips(spark.createDataFrame(data, schema))


def failed_rules(df, rules):
    return [row.failed_rules for row in quality.check_rows(df, rules).collect()]


def test_good_trip_is_kept(spark):
    df = trips(spark, ("1", START, END, "JC003", "member"))
    row = quality.good_rows(quality.check_rows(df, silver.TRIP_RULES)).first()
    assert row.duration_minutes == 15


def test_bad_trips_are_caught(spark):
    df = trips(
        spark,
        ("1", END, START, "JC003", "member"),
        ("2", START, "2026-11-07 10:00:00", "JC003", "member"),
        ("3", START, END, "JC003", "robot"),
    )
    reasons = sorted(rule for row in failed_rules(df, silver.TRIP_RULES) for rule in row)
    assert reasons == ["ends_after_start", "known_rider_type", "under_24_hours"]


def test_bad_date_does_not_stop_the_job(spark):
    df = trips(spark, ("1", "hello", END, "JC003", "member"))
    assert "valid_start_time" in failed_rules(df, silver.TRIP_RULES)[0]


def test_only_second_copy_is_a_duplicate(spark):
    good = ("1", START, END, "JC003", "member")
    result = failed_rules(trips(spark, good, good), silver.TRIP_RULES)
    assert sorted(result) == [[], ["not_duplicate"]]


def test_missing_end_station_is_only_a_warning(spark):
    df = trips(spark, ("1", START, END, None, "casual"))
    counts = quality.count_failures(
        quality.check_rows(df, silver.TRIP_RULES), silver.TRIP_RULES)
    assert counts["good_rows"] == 1
    assert counts["has_end_station"] == 1


def test_one_status_file_becomes_many_rows(spark):
    stations = [
        {"station_id": "a", "num_bikes_available": 5, "num_docks_available": 9},
        {"station_id": "b", "num_bikes_available": -1, "num_docks_available": 9},
    ]
    raw = json.dumps({"data": {"stations": stations}})
    bronze = spark.createDataFrame(
        [(raw, "station_status_20261224T135401013502Z.json", "2026-12-29")],
        "raw_json STRING, source_file STRING, loaded_at STRING")
    df = silver.clean_station_status(bronze)
    assert sorted(failed_rules(df, silver.STATUS_RULES)) == [[], ["bikes_not_negative"]]
    time_text = df.selectExpr("CAST(snapshot_at AS STRING) AS t").first().t
    assert time_text == "2026-12-24 13:54:01"
