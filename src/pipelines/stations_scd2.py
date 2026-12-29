"""Databricks pipeline: build the station history (SCD Type 2) with Auto CDC.

This file runs only inside a Databricks pipeline, not on a laptop.
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# The value comes from resources/stations_scd2.pipeline.yml
env = spark.conf.get("citibike.env")  # noqa: F821 (Databricks creates "spark")


@dp.view
def station_changes_feed():
    """Read the change log as a stream, so each run takes only new changes."""
    return spark.readStream.table(f"workspace.{env}_bronze.station_changes")  # noqa: F821


dp.create_streaming_table(
    name="stations_history",
    comment="Station history. The current row has __END_AT = NULL.",
)

dp.create_auto_cdc_flow(
    target="stations_history",
    source="station_changes_feed",
    keys=["station_id"],                              # what identifies a station
    sequence_by=F.col("changed_at"),                  # which change came first
    apply_as_deletes=F.expr("operation = 'DELETE'"),  # close the row, don't add one
    except_column_list=["operation", "change_id", "changed_at"],
    stored_as_scd_type=2,                             # keep the history
)
