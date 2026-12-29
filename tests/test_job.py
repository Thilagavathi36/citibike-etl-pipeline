"""Check the small pieces that the Databricks job needs."""
import sys
from datetime import date

import run_ingestion
import run_task


def test_latest_month_in_january():
    assert run_ingestion.months_to_try("latest", date(2027, 1, 2)) == ["202612", "202611"]


def test_chosen_month_is_used():
    assert run_ingestion.months_to_try("202610", date(2027, 1, 2)) == ["202610"]


def test_older_month_is_used_when_new_one_is_missing(monkeypatch):
    def fake_download(month, output):
        if month == "202612":
            raise FileNotFoundError
        return [f"{month}.csv"]

    monkeypatch.setattr(run_ingestion.api, "download_trips", fake_download)
    assert run_ingestion.download_first_available(["202612", "202611"], "x") == ["202611.csv"]


def test_run_task_starts_the_right_code(tmp_path, monkeypatch):
    (tmp_path / "small_step.py").write_text(
        "import sys\nresult = []\ndef main():\n    result.append(sys.argv[1:])\n")
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setenv("CITIBIKE_IN_DATABRICKS", "1")
    monkeypatch.setattr(sys, "argv", ["run_task.py", str(tmp_path), "small_step", "--env", "dev"])
    run_task.main()
    assert sys.modules["small_step"].result == [["--env", "dev"]]
