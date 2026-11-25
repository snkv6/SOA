import time
import uuid

import requests

from conftest import PRODUCER_URL


def find_event(ch, event_id):
    for _ in range(90):
        rows = list(ch.query(
            "SELECT * FROM movie.events WHERE event_id = {id:UUID}",
            parameters={"id": event_id},
        ).named_results())
        if rows:
            return rows
        time.sleep(1)
    raise AssertionError(f"event {event_id} did not get to clickhouse")


def test_event_goes_from_producer_to_clickhouse(ch):
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": f"test_{uuid.uuid4()}",
        "movie_id": "movie_test",
        "event_type": "VIEW_PAUSED",
        "timestamp": "2020-02-01T12:30:15.250Z",
        "device_type": "TV",
        "session_id": str(uuid.uuid4()),
        "progress_seconds": 754,
    }
    response = requests.post(f"{PRODUCER_URL}/events", json=event)
    assert response.status_code == 200
    event_id = response.json()["event_id"]
    assert event_id == event["event_id"]

    rows = find_event(ch, event_id)
    ch.command("DELETE FROM movie.events WHERE event_id = {id:UUID}", parameters={"id": event_id})

    assert len(rows) == 1
    row = rows[0]
    assert str(row["event_id"]) == event_id
    assert row["user_id"] == event["user_id"]
    assert row["movie_id"] == "movie_test"
    assert row["event_type"] == "VIEW_PAUSED"
    assert row["timestamp"].strftime("%Y-%m-%d %H:%M:%S.%f") == "2020-02-01 12:30:15.250000"
    assert row["device_type"] == "TV"
    assert row["session_id"] == event["session_id"]
    assert row["progress_seconds"] == 754

