"""Tests use fake responses, so they are fast and need no internet."""
import io
import json
import zipfile

import pytest
import requests

from src.ingestion import api_client as api


def fake_response(status=200, body=b"{}"):
    response = requests.Response()
    response.status_code = status
    response._content = body
    return response


@pytest.fixture
def fake_internet(monkeypatch):
    """Replace the real internet with a list of answers that we choose."""
    answers, calls = [], []

    def fake_get(url, **kwargs):
        calls.append(url)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(api.requests, "get", fake_get)
    monkeypatch.setattr(api.time, "sleep", lambda seconds: None)
    return answers, calls


def make_zip(files):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as zip_file:
        for name, text in files.items():
            zip_file.writestr(name, text)
    return buffer.getvalue()


def test_tries_again_after_server_error(fake_internet):
    answers, calls = fake_internet
    answers += [fake_response(500), fake_response(200)]
    assert api.call_url("http://test").status_code == 200
    assert len(calls) == 2


def test_tries_again_after_lost_connection(fake_internet):
    answers, calls = fake_internet
    answers += [requests.ConnectionError(), fake_response(200)]
    assert api.call_url("http://test").status_code == 200
    assert len(calls) == 2


def test_stops_after_three_tries(fake_internet):
    answers, calls = fake_internet
    answers += [fake_response(500)] * 3
    with pytest.raises(requests.HTTPError):
        api.call_url("http://test")
    assert len(calls) == 3


def test_does_not_retry_wrong_url(fake_internet):
    answers, calls = fake_internet
    answers += [fake_response(404)]
    with pytest.raises(requests.HTTPError):
        api.call_url("http://test")
    assert len(calls) == 1


def test_empty_station_list_is_an_error(fake_internet):
    answers, _ = fake_internet
    answers += [fake_response(200, b'{"data": {"stations": []}}')]
    with pytest.raises(ValueError):
        api.get_stations("http://test")


def test_save_json_keeps_the_data(tmp_path):
    data = {"station": "Grove St"}
    file_path = api.save_json(data, tmp_path, "weather")
    assert file_path.parent.name == "weather"
    assert json.loads(file_path.read_text(encoding="utf-8")) == data


def test_trips_tries_second_file_name(fake_internet, tmp_path):
    answers, calls = fake_internet
    body = make_zip({"JC-trips.csv": "ride_id\n1\n", "__MACOSX/JC-trips.csv": "x"})
    answers += [fake_response(404), fake_response(200, body)]
    saved = api.download_trips("202611", tmp_path)
    assert [path.name for path in saved] == ["JC-trips.csv"]
    assert saved[0].read_text() == "ride_id\n1\n"
    assert calls[1].endswith("tripdata.zip")


def test_missing_month_gives_clear_error(fake_internet, tmp_path):
    answers, _ = fake_internet
    answers += [fake_response(404), fake_response(404)]
    with pytest.raises(FileNotFoundError):
        api.download_trips("209901", tmp_path)
