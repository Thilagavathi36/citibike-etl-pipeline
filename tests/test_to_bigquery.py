"""These tests use a fake BigQuery, so they need no Google login."""
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from src.load import to_bigquery


class FakeBigQuery:
    """Counts the rows of the file it gets. It can also lose rows on purpose."""
    def __init__(self, lose=0):
        self.lose = lose

    def load_table_from_file(self, file, table_id, job_config):
        self.settings = job_config
        self.rows = pq.read_table(file).num_rows - self.lose
        return SimpleNamespace(result=lambda: None)

    def get_table(self, table_id):
        return SimpleNamespace(num_rows=self.rows)


def test_very_old_and_far_dates_are_kept(spark):
    df = spark.sql("SELECT TIMESTAMP '1900-01-01' AS a, TIMESTAMP '9999-12-31' AS b")
    table = pq.read_table(to_bigquery.to_parquet(df))
    as_text = [str(column[0].cast("string")) for column in table.columns]
    assert as_text[0].startswith("1900-01-01") and as_text[1].startswith("9999-12-31")


def test_table_is_replaced_not_added(spark):
    client = FakeBigQuery()
    to_bigquery.load_table(client, spark.range(5), "p.d.t")
    assert client.rows == 5
    assert client.settings.write_disposition == "WRITE_TRUNCATE"


def test_lost_rows_are_an_error(spark):
    with pytest.raises(RuntimeError):
        to_bigquery.load_table(FakeBigQuery(lose=1), spark.range(5), "p.d.t")
