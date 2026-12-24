"""Run all four sources once.

Example: python run_ingestion.py --month 202611 --output data
"""
import argparse

from src.ingestion import api_client as api


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", default="202611", help="Trip month, as YYYYMM")
    parser.add_argument("--output", default="data", help="Folder to save files in")
    args = parser.parse_args()

    status = api.get_stations(api.STATION_STATUS_URL)
    print("saved", api.save_json(status, args.output, "station_status"))

    info = api.get_stations(api.STATION_INFO_URL)
    print("saved", api.save_json(info, args.output, "station_information"))

    print("saved", api.save_json(api.get_weather(), args.output, "weather"))

    for file_path in api.download_trips(args.month, args.output):
        print("saved", file_path)


if __name__ == "__main__":
    main()
