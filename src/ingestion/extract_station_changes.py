"""Copy new rows of the PostgreSQL change log into Bronze.

Example: python -m src.ingestion.extract_station_changes --env dev
"""
import argparse

from src.common import config
from src.common.postgres import connect_to_postgres

COLUMNS = ["change_id", "operation", "changed_at", "station_id", "short_name",
           "name", "capacity", "lat", "lon", "region_id"]

SCHEMA = """change_id BIGINT, operation STRING, changed_at TIMESTAMP, station_id STRING,
    short_name STRING, name STRING, capacity INT, lat DOUBLE, lon DOUBLE, region_id STRING"""


def last_change_id(spark, table):
    """The biggest change_id we already copied, or 0 the first time."""
    if not spark.catalog.tableExists(table):
        return 0
    return spark.sql(f"SELECT COALESCE(MAX(change_id), 0) AS id FROM {table}").first().id


def read_new_changes(connection, after_id):
    """Read only the changes that are newer than after_id."""
    sql = (f"SELECT {', '.join(COLUMNS)} FROM station_changes "
           "WHERE change_id > %s ORDER BY change_id")
    return connection.execute(sql, (after_id,)).fetchall()


def copy_changes(spark, connection, table):
    after_id = last_change_id(spark, table)
    rows = read_new_changes(connection, after_id)
    if rows:
        # Only append. The pipeline reads this table as a stream.
        spark.createDataFrame(rows, SCHEMA).write.mode("append").saveAsTable(table)
    print(f"last copied change_id was {after_id}, copied {len(rows)} new changes")
    return len(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev", choices=config.ENVIRONMENTS)
    env = parser.parse_args().env
    with connect_to_postgres() as connection:
        copy_changes(config.get_spark(), connection,
                     config.table_name(env, "bronze", "station_changes"))


if __name__ == "__main__":
    main()
