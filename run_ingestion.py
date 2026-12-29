"""Run all four sources once.

Example: python run_ingestion.py --month 202611 --output data
"""
import argparse
from datetime import date, timedelta

from src.ingestion import api_client as api


def months_to_try(month, today):
    """'latest' means last month. If that file is not published yet, try one month older."""
    if month != "latest":
        return [month]
    last_month = today.replace(day=1) - timedelta(days=1)
    older_month = last_month.replace(day=1) - timedelta(days=1)
    return [last_month.strftime("%Y%m"), older_month.strftime("%Y%m")]


def download_first_available(months, output):
    for month in months:
        try:
            return api.download_trips(month, output)
        except FileNotFoundError:
            print(f"no trip file for {month}")
    raise FileNotFoundError(f"No trip file found for {months}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="latest", help="YYYYMM, or latest")
    parser.add_argument("--output", default="data", help="Folder to save files in")
    args = parser.parse_args()

    status = api.get_stations(api.STATION_STATUS_URL)
    print("saved", api.save_json(status, args.output, "station_status"))

    info = api.get_stations(api.STATION_INFO_URL)
    print("saved", api.save_json(info, args.output, "station_information"))

    print("saved", api.save_json(api.get_weather(), args.output, "weather"))

    for file_path in download_first_available(
            months_to_try(args.month, date.today()), args.output):
        print("saved", file_path)


if __name__ == "__main__":
    main()
