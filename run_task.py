"""The Databricks job starts every step through this one file.

Example: run_task.py <project folder> src.transformations.bronze --env dev
"""
import importlib
import os
import sys


def main():
    project_folder, module_name, *arguments = sys.argv[1:]
    sys.path.insert(0, project_folder)          # so Python can find our src folder
    os.environ["CITIBIKE_IN_DATABRICKS"] = "1"  # so our code does not look for a laptop login
    sys.argv = [module_name, *arguments]
    importlib.import_module(module_name).main()


if __name__ == "__main__":
    main()
