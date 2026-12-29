"""All table names and folder paths live here, so dev, stage and prod use the same code."""
import os

CATALOG = "workspace"
ENVIRONMENTS = ("dev", "stage", "prod")


def check_env(env):
    if env not in ENVIRONMENTS:
        raise ValueError(f"env must be one of {ENVIRONMENTS}, but got '{env}'")
    return env


def table_name(env, layer, table):
    """Example: table_name('dev', 'bronze', 'trips') -> workspace.dev_bronze.trips"""
    return f"{CATALOG}.{check_env(env)}_{layer}.{table}"


def landing_path(env, source):
    """Folder where the raw files arrive."""
    return f"/Volumes/{CATALOG}/{check_env(env)}_landing/raw_files/{source}"


def checkpoint_path(env, stream):
    """Folder where a stream remembers which files it has already read."""
    return f"/Volumes/{CATALOG}/{check_env(env)}_ops/checkpoints/{stream}"


def inside_databricks():
    """True in a Databricks job or notebook, False on a laptop."""
    return "CITIBIKE_IN_DATABRICKS" in os.environ or "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark():
    """Use the ready session inside Databricks. On a laptop, connect to Databricks."""
    if inside_databricks():
        from pyspark.sql import SparkSession
        return SparkSession.builder.getOrCreate()

    from databricks.connect import DatabricksSession
    return DatabricksSession.builder.profile("citibike").serverless(True).getOrCreate()
