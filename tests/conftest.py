"""Gives a Spark session to the tests that need one."""
import os

import pytest

from src.common import config


@pytest.fixture(scope="session")
def spark():
    if os.environ.get("LOCAL_SPARK") == "1":
        # Used later in CI/CD, where Spark runs without Databricks
        from pyspark.sql import SparkSession
        session = SparkSession.builder.master("local[2]").getOrCreate()
    else:
        session = config.get_spark()
    session.conf.set("spark.sql.session.timeZone", "UTC")
    return session
