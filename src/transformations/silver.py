"""Silver layer: correct data types, remove bad rows, and log every check.

Example: python -m src.transformations.silver --env dev
"""
import argparse
import uuid

from pyspark.sql import functions as F

from src.common import config, quality

TRIP_RULES = [
    ("has_ride_id", "ride_id IS NOT NULL", "quarantine"),
    ("not_duplicate", "copy_number = 1", "quarantine"),
    ("valid_start_time", "started_at IS NOT NULL", "quarantine"),
    ("valid_end_time", "ended_at IS NOT NULL", "quarantine"),
    ("ends_after_start", "ended_at > started_at", "quarantine"),
    ("under_24_hours", "duration_minutes < 1440", "quarantine"),
    ("known_rider_type", "rider_type IN ('member', 'casual')", "quarantine"),
    ("has_start_station", "start_station_id IS NOT NULL", "warn"),
    ("has_end_station", "end_station_id IS NOT NULL", "warn"),
]

STATUS_RULES = [
    ("has_station_id", "station_id IS NOT NULL", "quarantine"),
    ("not_duplicate", "copy_number = 1", "quarantine"),
    ("valid_snapshot_time", "snapshot_at IS NOT NULL", "quarantine"),
    ("bikes_not_negative", "bikes_available >= 0", "quarantine"),
    ("docks_not_negative", "docks_available >= 0", "quarantine"),
]

WEATHER_RULES = [
    ("not_duplicate", "copy_number = 1", "quarantine"),
    ("valid_snapshot_time", "snapshot_at IS NOT NULL", "quarantine"),
    ("realistic_temperature", "temperature_c BETWEEN -40 AND 50", "quarantine"),
]

STATUS_JSON = """data STRUCT<stations: ARRAY<STRUCT<
    station_id: STRING, num_bikes_available: INT, num_ebikes_available: INT,
    num_docks_available: INT, last_reported: BIGINT>>>"""

WEATHER_JSON = """current STRUCT<
    temperature_2m: DOUBLE, precipitation: DOUBLE, wind_speed_10m: DOUBLE>"""

LOG_COLUMNS = """run_id STRING, table_name STRING, rule_name STRING,
    status STRING, total_rows BIGINT, failed_rows BIGINT"""


def time_from_file_name():
    """Our API file names hold the UTC time, like weather_20261224T135406...json"""
    text = F.regexp_extract("source_file", r"_(\d{8}T\d{6})", 1)
    return F.try_to_timestamp(text, F.lit("yyyyMMdd'T'HHmmss"))


def clean_trips(bronze):
    # try_cast gives NULL for a bad value, so the job does not stop
    df = quality.keep_raw_copy(bronze).select(
        "ride_id",
        F.col("rideable_type").alias("bike_type"),
        F.expr("try_cast(started_at AS TIMESTAMP)").alias("started_at"),
        F.expr("try_cast(ended_at AS TIMESTAMP)").alias("ended_at"),
        "start_station_id",
        "start_station_name",
        "end_station_id",
        "end_station_name",
        F.lower(F.trim("member_casual")).alias("rider_type"),
        "source_file",
        "loaded_at",
        "raw_record",
    )
    seconds = F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")
    df = df.withColumn("duration_minutes", F.round(seconds / 60, 2))
    return quality.number_copies(df, ["ride_id"])


def clean_station_status(bronze):
    # One file holds all stations. explode makes one row for each station.
    df = bronze.select(
        time_from_file_name().alias("snapshot_at"),
        F.explode(F.from_json("raw_json", STATUS_JSON)["data"]["stations"]).alias("s"),
        "source_file",
        "loaded_at",
    ).select(
        F.col("s.station_id").alias("station_id"),
        "snapshot_at",
        F.col("s.num_bikes_available").alias("bikes_available"),
        F.col("s.num_ebikes_available").alias("ebikes_available"),
        F.col("s.num_docks_available").alias("docks_available"),
        F.timestamp_seconds("s.last_reported").alias("last_reported_at"),
        "source_file",
        "loaded_at",
        F.to_json("s").alias("raw_record"),
    )
    return quality.number_copies(df, ["station_id", "snapshot_at"])


def clean_weather(bronze):
    current = F.from_json("raw_json", WEATHER_JSON)["current"]
    df = bronze.select(
        time_from_file_name().alias("snapshot_at"),
        current["temperature_2m"].alias("temperature_c"),
        current["precipitation"].alias("precipitation_mm"),
        current["wind_speed_10m"].alias("wind_speed_kmh"),
        "source_file",
        "loaded_at",
        F.col("raw_json").alias("raw_record"),
    )
    return quality.number_copies(df, ["snapshot_at"])


SOURCES = {
    "trips": (clean_trips, TRIP_RULES),
    "station_status": (clean_station_status, STATUS_RULES),
    "weather": (clean_weather, WEATHER_RULES),
}


def run_silver(spark, env):
    run_id = str(uuid.uuid4())
    quarantine, log = None, []

    for table, (clean, rules) in SOURCES.items():
        bronze = spark.table(config.table_name(env, "bronze", table))
        checked = quality.check_rows(clean(bronze), rules)

        counts = quality.count_failures(checked, rules)
        log += quality.log_rows(counts, rules, table, run_id)
        bad = counts["total_rows"] - counts["good_rows"]
        print(f"{table}: {counts['total_rows']} checked, "
              f"{counts['good_rows']} good, {bad} quarantined")

        # Silver is rebuilt from bronze each time, so running twice is safe
        (quality.good_rows(checked).write.mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(config.table_name(env, "silver", table)))

        bad_df = quality.bad_rows(checked, table, run_id)
        quarantine = bad_df if quarantine is None else quarantine.unionByName(bad_df)

    # Quarantine shows the bad rows of the latest run
    (quarantine.write.mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(config.table_name(env, "ops", "quarantine")))

    # The DQ log keeps the history of all runs
    (spark.createDataFrame(log, LOG_COLUMNS)
        .withColumn("checked_at", F.current_timestamp())
        .write.mode("append").saveAsTable(config.table_name(env, "ops", "dq_log")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev", choices=config.ENVIRONMENTS)
    env = parser.parse_args().env
    spark = config.get_spark()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run_silver(spark, env)


if __name__ == "__main__":
    main()
