"""Copy the gold tables from Databricks to BigQuery.

Example: python -m src.load.to_bigquery --env dev
"""
import argparse
import io
import json

import pyarrow.parquet as pq

from src.common import config

GOLD_TABLES = ["dim_station", "dim_date", "dim_weather", "fact_trips", "fact_station_status"]
SECRET_SCOPE = "citibike"
SECRET_KEY = "bigquery-key"


def connect_to_bigquery():
    """Read the Google key from Databricks secrets. It is never saved in our code."""
    from databricks.sdk import WorkspaceClient
    from google.cloud import bigquery

    client = WorkspaceClient() if config.inside_databricks() else WorkspaceClient(profile="citibike")
    key = json.loads(client.dbutils.secrets.get(SECRET_SCOPE, SECRET_KEY))
    return bigquery.Client.from_service_account_info(key)


def to_parquet(df):
    """Turn a Spark table into one Parquet file in memory. Parquet keeps the data types."""
    buffer = io.BytesIO()
    pq.write_table(df.toArrow(), buffer)
    buffer.seek(0)
    return buffer


def load_table(client, df, table_id):
    """Replace the whole BigQuery table, then check that no row was lost."""
    from google.cloud import bigquery

    settings = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    client.load_table_from_file(to_parquet(df), table_id, job_config=settings).result()

    expected, loaded = df.count(), client.get_table(table_id).num_rows
    if expected != loaded:
        raise RuntimeError(f"{table_id}: expected {expected} rows, but BigQuery has {loaded}")
    print(f"{table_id}: {loaded} rows")


def load_gold(spark, client, env):
    from google.cloud import bigquery

    dataset = bigquery.Dataset(f"{client.project}.citibike_{config.check_env(env)}")
    dataset.location = "US"
    client.create_dataset(dataset, exists_ok=True)
    for table in GOLD_TABLES:
        load_table(client, spark.table(config.table_name(env, "gold", table)),
                   f"{dataset.project}.{dataset.dataset_id}.{table}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev", choices=config.ENVIRONMENTS)
    env = parser.parse_args().env
    spark = config.get_spark()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    load_gold(spark, connect_to_bigquery(), env)


if __name__ == "__main__":
    main()
