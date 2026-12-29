"""Connect to PostgreSQL (Lakebase) with your Databricks login."""
import psycopg

from src.common import config

BRANCH = "projects/citibike/branches/production"


def connect_to_postgres():
    """The token is made here for each run, and it is never saved."""
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient() if config.inside_databricks() else WorkspaceClient(profile="citibike")
    endpoint = next(iter(client.postgres.list_endpoints(BRANCH)))
    token = client.postgres.generate_database_credential(endpoint.name).token
    return psycopg.connect(
        host=endpoint.status.hosts.host,
        user=client.current_user.me().user_name,
        password=token,
        dbname="databricks_postgres",
        sslmode="require",
    )
