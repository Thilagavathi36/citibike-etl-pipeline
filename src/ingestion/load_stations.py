"""Load the newest station_information file into PostgreSQL (Lakebase).

Example:
python -m src.ingestion.load_stations --data data
"""
import argparse
import json
from pathlib import Path

from src.common.postgres import connect_to_postgres

COLUMNS = ["station_id", "short_name", "name", "capacity", "lat", "lon", "region_id"]

# Add new stations. Update old ones only when something really changed.
UPSERT_SQL = """
INSERT INTO stations (station_id, short_name, name, capacity, lat, lon, region_id)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (station_id) DO UPDATE SET
    short_name = EXCLUDED.short_name,
    name       = EXCLUDED.name,
    capacity   = EXCLUDED.capacity,
    lat        = EXCLUDED.lat,
    lon        = EXCLUDED.lon,
    region_id  = EXCLUDED.region_id,
    updated_at = clock_timestamp()
WHERE (stations.short_name, stations.name, stations.capacity,
       stations.lat, stations.lon, stations.region_id)
   IS DISTINCT FROM
      (EXCLUDED.short_name, EXCLUDED.name, EXCLUDED.capacity,
       EXCLUDED.lat, EXCLUDED.lon, EXCLUDED.region_id)
"""


def newest_file(data_folder):
    """File names contain the time, so the last name is the newest file."""
    files = sorted(Path(data_folder).glob("station_information/*.json"))
    if not files:
        raise FileNotFoundError("No station file found. Run run_ingestion.py first.")
    return files[-1]


def read_stations(file_path):
    """Turn the JSON file into rows, keeping only the columns we need."""
    data = json.loads(Path(file_path).read_text(encoding="utf-8"))
    return [tuple(s.get(c) for c in COLUMNS) for s in data["data"]["stations"]]


def load_stations(connection, rows):
    """Write all rows together. If one row fails, nothing is saved."""
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(UPSERT_SQL, rows)
        return cursor.rowcount  # how many rows were added or changed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", default="data")
    args = parser.parse_args()

    file_path = newest_file(args.data)
    rows = read_stations(file_path)
    print(f"read {len(rows)} stations from {file_path}")
    with connect_to_postgres() as connection:
        print(f"added or changed {load_stations(connection, rows)} stations")


if __name__ == "__main__":
    main()
