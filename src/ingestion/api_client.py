"""Small functions that get data from the internet and save it as raw files."""
import io
import json
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests

STATION_STATUS_URL = "https://gbfs.citibikenyc.com/gbfs/en/station_status.json"
STATION_INFO_URL = "https://gbfs.citibikenyc.com/gbfs/en/station_information.json"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
TRIPS_URL = "https://s3.amazonaws.com/tripdata"

# Location of Jersey City, used for the weather call
WEATHER_PARAMS = {
    "latitude": 40.72,
    "longitude": -74.04,
    "current": "temperature_2m,precipitation,wind_speed_10m",
}


def call_url(url, params=None, max_tries=3, wait_seconds=2):
    """Call a URL. If the problem is temporary, wait and try again."""
    for attempt in range(1, max_tries + 1):
        try:
            response = requests.get(url, params=params, timeout=30)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == max_tries:
                raise
        else:
            # 429 = too many calls, 500 and above = the server has a problem
            temporary = response.status_code == 429 or response.status_code >= 500
            if not temporary or attempt == max_tries:
                response.raise_for_status()  # stops here if the call failed
                return response
        time.sleep(wait_seconds * attempt)


def get_stations(url):
    """Get station data and check that it really contains stations."""
    data = call_url(url).json()
    if not data.get("data", {}).get("stations"):
        raise ValueError(f"No stations found in the response from {url}")
    return data


def get_weather():
    """Get the current weather for Jersey City."""
    return call_url(WEATHER_URL, params=WEATHER_PARAMS).json()


def save_json(data, base_folder, source):
    """Save data as a new file with the UTC time in its name."""
    folder = Path(base_folder) / source
    folder.mkdir(parents=True, exist_ok=True)
    time_text = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    file_path = folder / f"{source}_{time_text}.json"
    file_path.write_text(json.dumps(data), encoding="utf-8")
    return file_path


def download_trips(month, base_folder):
    """Download one month of Jersey City trips, for example month='202611'."""
    # Citi Bike uses two different file name endings, so we try both
    for ending in (".csv.zip", ".zip"):
        url = f"{TRIPS_URL}/JC-{month}-citibike-tripdata{ending}"
        try:
            response = call_url(url)
            break
        except requests.HTTPError as error:
            # 403 or 404 means there is no file with this name
            if error.response.status_code not in (403, 404):
                raise
    else:
        raise FileNotFoundError(f"No trip file found for month {month}")

    folder = Path(base_folder) / "trips"
    folder.mkdir(parents=True, exist_ok=True)
    saved = []
    with zipfile.ZipFile(io.BytesIO(response.content)) as zip_file:
        for name in zip_file.namelist():
            # Skip hidden files that Mac computers add to zip files
            if name.endswith(".csv") and not name.startswith("__MACOSX"):
                file_path = folder / Path(name).name
                file_path.write_bytes(zip_file.read(name))
                saved.append(file_path)
    if not saved:
        raise ValueError(f"The zip file for {month} has no CSV inside")
    return saved
