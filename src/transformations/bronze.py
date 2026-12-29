"""Bronze layer: copy raw files into tables without cleaning anything.

Example: python -m src.transformations.bronze --env dev
"""
import argparse

from pyspark.sql import functions as F

from src.common import config

TRIP_COLUMNS = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]


# ---------- BATCH: monthly trip files ----------

def create_trips_sql(table):
    """Every column is STRING, so a bad value can never stop the load."""
    columns = ", ".join(f"{name} STRING" for name in TRIP_COLUMNS)
    return (
        f"CREATE TABLE IF NOT EXISTS {table} "
        f"({columns}, source_file STRING, loaded_at TIMESTAMP)"
    )


def copy_trips_sql(table, folder):
    """COPY INTO remembers loaded files and skips them the next time."""
    columns = ", ".join(TRIP_COLUMNS)
    return f"""
        COPY INTO {table}
        FROM (
            SELECT {columns},
                   _metadata.file_name AS source_file,
                   current_timestamp() AS loaded_at
            FROM '{folder}'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true')
    """


def load_trips(spark, env):
    table = config.table_name(env, "bronze", "trips")
    spark.sql(create_trips_sql(table))
    spark.sql(copy_trips_sql(table, config.landing_path(env, "trips"))).collect()


# ---------- STREAM: API files that keep arriving ----------

def read_new_files(spark, folder):
    """Auto Loader finds new files. Each API file becomes one row of text."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .schema("value STRING")
        .load(folder)
    )


def add_load_details(df):
    """Keep the raw JSON, and note which file it came from and when."""
    return df.select(
        F.col("value").alias("raw_json"),
        F.col("_metadata.file_name").alias("source_file"),
        F.current_timestamp().alias("loaded_at"),
    )


def write_stream(df, table, checkpoint):
    """Read everything new, save it, remember it in the checkpoint, then stop."""
    query = (
        df.writeStream.option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .toTable(table)
    )
    query.awaitTermination()


def load_api_files(spark, env, source):
    files = read_new_files(spark, config.landing_path(env, source))
    write_stream(
        add_load_details(files),
        config.table_name(env, "bronze", source),
        config.checkpoint_path(env, f"bronze_{source}"),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev", choices=config.ENVIRONMENTS)
    env = parser.parse_args().env
    spark = config.get_spark()

    load_trips(spark, env)
    load_api_files(spark, env, "station_status")
    load_api_files(spark, env, "weather")

    for table in ("trips", "station_status", "weather"):
        full_name = config.table_name(env, "bronze", table)
        print(f"{full_name}: {spark.table(full_name).count()} rows")


if __name__ == "__main__":
    main()
