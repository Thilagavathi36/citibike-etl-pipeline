"""Gold layer: build a star schema (facts and dimensions) for reports.

Example: python -m src.transformations.gold --env dev
"""
import argparse
import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.common import config
from src.transformations.silver import LOG_COLUMNS

UNKNOWN = -1  # used when a trip has no station, or a station we don't know


# ---------- DIMENSIONS: who, where, when ----------

def build_dim_station(history):
    """One row for each VERSION of a station, taken from the SCD Type 2 table."""
    first_version = F.row_number().over(
        Window.partitionBy("station_id").orderBy("__START_AT")) == 1
    stations = history.select(
        F.xxhash64("station_id", F.col("__START_AT").cast("string")).alias("station_key"),
        "station_id",
        "short_name",
        F.col("name").alias("station_name"),
        "capacity",
        "lat",
        "lon",
        # We started to track stations in Dec 2026, but trips can be older.
        # So the first version is valid from a very old date.
        F.when(first_version, F.lit("1900-01-01").cast("timestamp"))
            .otherwise(F.col("__START_AT")).alias("valid_from"),
        F.coalesce("__END_AT", F.lit("9999-12-31").cast("timestamp")).alias("valid_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    )
    unknown = stations.sparkSession.sql(f"""
        SELECT {UNKNOWN}L AS station_key, 'unknown' AS station_id, 'unknown' AS short_name,
               'Unknown station' AS station_name, CAST(NULL AS INT) AS capacity,
               CAST(NULL AS DOUBLE) AS lat, CAST(NULL AS DOUBLE) AS lon,
               TIMESTAMP '1900-01-01' AS valid_from, TIMESTAMP '9999-12-31' AS valid_to,
               true AS is_current""")
    return stations.unionByName(unknown)


def build_dim_date(trips, status):
    """One row for each day, from the first day in our data to the last day."""
    days = trips.select(F.to_date("started_at").alias("d")).unionByName(
        status.select(F.to_date("snapshot_at").alias("d")))
    return (
        days.agg(F.min("d").alias("first"), F.max("d").alias("last"))
        .select(F.explode(F.sequence("first", "last")).alias("date"))
        .select(
            date_key("date").alias("date_key"),
            "date",
            F.year("date").alias("year"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
    )


def build_dim_weather(weather):
    """One row for each weather reading, with simple words for reports."""
    return weather.select(
        F.xxhash64(F.col("snapshot_at").cast("string")).alias("weather_key"),
        "snapshot_at",
        "temperature_c",
        "precipitation_mm",
        "wind_speed_kmh",
        F.when(F.col("temperature_c") < 10, "Cold")
            .when(F.col("temperature_c") < 25, "Mild")
            .otherwise("Hot").alias("temperature_group"),
        (F.col("precipitation_mm") > 0).alias("is_wet"),
    )


# ---------- FACTS: what happened, with numbers ----------

def date_key(column):
    """2026-11-05 becomes the number 20261105."""
    return F.date_format(column, "yyyyMMdd").cast("int")


def add_station_key(fact, dim_station, match_column, id_column, time_column, new_key):
    """Find the station version that was valid when the event happened."""
    versions = (
        dim_station.where(F.col("station_key") != UNKNOWN)
        .select(
            F.col(match_column).alias("_id"),
            F.col("station_key").alias(new_key),
            F.col("valid_from").alias("_from"),
            F.col("valid_to").alias("_to"),
        )
        .dropDuplicates(["_id", "_from"])
    )
    condition = (
        (F.col(id_column) == F.col("_id"))
        & (F.col(time_column) >= F.col("_from"))
        & (F.col(time_column) < F.col("_to"))
    )
    return (
        fact.join(versions, condition, "left")
        .withColumn(new_key, F.coalesce(new_key, F.lit(UNKNOWN).cast("bigint")))
        .drop("_id", "_from", "_to")
    )


def build_fact_trips(trips, dim_station):
    """One row for each trip. Trip files use the station's short name, like JC002."""
    df = add_station_key(trips, dim_station, "short_name",
                         "start_station_id", "started_at", "start_station_key")
    df = add_station_key(df, dim_station, "short_name",
                         "end_station_id", "started_at", "end_station_key")
    return df.select(
        "ride_id",
        date_key("started_at").alias("date_key"),
        "start_station_key",
        "end_station_key",
        "rider_type",
        "bike_type",
        F.hour("started_at").alias("start_hour"),
        "started_at",
        "ended_at",
        "duration_minutes",
    )


def build_fact_station_status(status, dim_station, dim_weather):
    """One row for each station in each snapshot, with the closest weather reading."""
    snapshots = status.select("snapshot_at").distinct()
    weather = dim_weather.select("weather_key", F.col("snapshot_at").alias("weather_at"))
    gap = F.abs(F.unix_timestamp("snapshot_at") - F.unix_timestamp("weather_at"))
    closest = (
        snapshots.crossJoin(weather)
        .withColumn("n", F.row_number().over(
            Window.partitionBy("snapshot_at").orderBy(gap, "weather_at")))
        .where("n = 1")
        .select("snapshot_at", "weather_key")
    )
    df = add_station_key(status, dim_station, "station_id",
                         "station_id", "snapshot_at", "station_key")
    return df.join(closest, "snapshot_at", "left").select(
        date_key("snapshot_at").alias("date_key"),
        "station_key",
        "weather_key",
        "snapshot_at",
        "bikes_available",
        "ebikes_available",
        "docks_available",
    )


# ---------- CHECKS: before we publish gold ----------

def check_gold(trips, status, dim_station, fact_trips, fact_status):
    """Return (table, rule, status, total rows, failed rows) for each check."""
    def result(table, rule, total, failed, action):
        return (table, rule, "PASS" if failed == 0 else action, total, failed)

    trip_total, status_total = trips.count(), status.count()
    keys = dim_station.agg(
        F.count("station_key").alias("n"), F.countDistinct("station_key").alias("d")).first()
    unknown = fact_trips.agg(
        F.count_if(F.col("start_station_key") == UNKNOWN).alias("s"),
        F.count_if(F.col("end_station_key") == UNKNOWN).alias("e")).first()
    return [
        # A wrong join can add or lose rows, so the counts must stay the same
        result("fact_trips", "same_rows_as_silver", trip_total,
               abs(trip_total - fact_trips.count()), "FAIL"),
        result("fact_station_status", "same_rows_as_silver", status_total,
               abs(status_total - fact_status.count()), "FAIL"),
        result("dim_station", "unique_station_key", keys.n, keys.n - keys.d, "FAIL"),
        result("fact_trips", "start_station_found", trip_total, unknown.s, "WARN"),
        result("fact_trips", "end_station_found", trip_total, unknown.e, "WARN"),
    ]


def run_gold(spark, env):
    def silver(table):
        return spark.table(config.table_name(env, "silver", table))

    trips, status = silver("trips"), silver("station_status")
    dim_station = build_dim_station(silver("stations_history"))
    dim_weather = build_dim_weather(silver("weather"))
    fact_trips = build_fact_trips(trips, dim_station)
    fact_status = build_fact_station_status(status, dim_station, dim_weather)

    run_id = str(uuid.uuid4())
    checks = check_gold(trips, status, dim_station, fact_trips, fact_status)
    (spark.createDataFrame([(run_id, *c) for c in checks], LOG_COLUMNS)
        .withColumn("checked_at", F.current_timestamp())
        .write.mode("append").saveAsTable(config.table_name(env, "ops", "dq_log")))
    for table, rule, state, total, failed in checks:
        print(f"{state}  {table}.{rule}: {failed} of {total}")
    if any(state == "FAIL" for _, _, state, _, _ in checks):
        raise RuntimeError("Gold was not updated because a check failed")

    tables = {
        "dim_station": dim_station,
        "dim_date": build_dim_date(trips, status),
        "dim_weather": dim_weather,
        "fact_trips": fact_trips,
        "fact_station_status": fact_status,
    }
    for name, df in tables.items():
        full_name = config.table_name(env, "gold", name)
        (df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name))
        print(f"{full_name}: {spark.table(full_name).count()} rows")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev", choices=config.ENVIRONMENTS)
    env = parser.parse_args().env
    spark = config.get_spark()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    run_gold(spark, env)


if __name__ == "__main__":
    main()
