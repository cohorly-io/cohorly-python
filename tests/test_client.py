import datetime
import json
from typing import List, Tuple

import pytest

import cohorly
from cohorly import Cohorly

TOKEN = "tok-123"


class LogConsumer:
    """Captures (endpoint, decoded message) pairs instead of sending."""

    def __init__(self) -> None:
        self.log: List[Tuple[str, dict]] = []

    def send(self, endpoint: str, json_message: str) -> None:
        self.log.append((endpoint, json.loads(json_message)))


@pytest.fixture()
def consumer():
    return LogConsumer()


@pytest.fixture()
def client(consumer):
    return Cohorly(TOKEN, consumer=consumer)


class TestTrack:
    def test_default_properties(self, client, consumer):
        before = int(__import__("time").time() * 1000)
        client.track("user-1", "button clicked")
        after = int(__import__("time").time() * 1000)

        (endpoint, message), = consumer.log
        assert endpoint == "events"
        assert message["event"] == "button clicked"
        props = message["properties"]
        assert props["token"] == TOKEN
        assert props["distinct_id"] == "user-1"
        assert isinstance(props["time"], int)
        assert before <= props["time"] <= after
        assert props["$lib"] == "python"
        assert props["$lib_version"] == cohorly.__version__
        # uuid4 hex
        assert isinstance(props["$insert_id"], str)
        assert len(props["$insert_id"]) == 32
        int(props["$insert_id"], 16)

    def test_insert_ids_are_unique(self, client, consumer):
        client.track("u", "e")
        client.track("u", "e")
        ids = {msg["properties"]["$insert_id"] for _, msg in consumer.log}
        assert len(ids) == 2

    def test_user_properties_merge_over_defaults(self, client, consumer):
        client.track("user-1", "purchase", {"plan": "pro", "$lib": "custom"})
        props = consumer.log[0][1]["properties"]
        assert props["plan"] == "pro"
        assert props["$lib"] == "custom"
        # untouched defaults survive
        assert props["distinct_id"] == "user-1"

    def test_caller_can_override_time_and_insert_id(self, client, consumer):
        client.track("user-1", "e", {"time": 1234, "$insert_id": "abc"})
        props = consumer.log[0][1]["properties"]
        assert props["time"] == 1234
        assert props["$insert_id"] == "abc"

    def test_datetime_serialization(self, client, consumer):
        when = datetime.datetime(2026, 7, 4, 12, 30, 0)
        client.track("user-1", "e", {"at": when})
        assert consumer.log[0][1]["properties"]["at"] == "2026-07-04T12:30:00"

    def test_meta_merges_into_envelope(self, client, consumer):
        client.track("user-1", "e", meta={"extra": 1})
        assert consumer.log[0][1]["extra"] == 1


class TestImportData:
    def test_explicit_timestamp_ms(self, client, consumer):
        client.import_data("user-1", "old event", 1600000000000, {"a": 1})
        (endpoint, message), = consumer.log
        assert endpoint == "events"
        props = message["properties"]
        assert props["time"] == 1600000000000
        assert props["a"] == 1
        assert props["token"] == TOKEN
        assert props["$lib"] == "python"
        assert "$insert_id" in props


class TestAlias:
    def test_payload_shape(self, client, consumer):
        client.alias("new-id", "anon-42")
        (endpoint, message), = consumer.log
        assert endpoint == "alias"
        assert message == {
            "alias": "new-id",
            "distinct_id": "anon-42",
            "token": TOKEN,
        }


class TestPeople:
    def test_people_set(self, client, consumer):
        client.people_set("user-1", {"$first_name": "Ada", "plan": "pro"})
        (endpoint, message), = consumer.log
        assert endpoint == "people"
        assert message == {
            "token": TOKEN,
            "distinct_id": "user-1",
            "$set": {"$first_name": "Ada", "plan": "pro"},
        }

    def test_people_set_once(self, client, consumer):
        client.people_set_once("user-1", {"created": "2026-01-01"})
        assert consumer.log[0][1] == {
            "token": TOKEN,
            "distinct_id": "user-1",
            "$set_once": {"created": "2026-01-01"},
        }

    def test_people_increment_maps_to_add(self, client, consumer):
        client.people_increment("user-1", {"logins": 1, "credits": -5})
        assert consumer.log[0][1] == {
            "token": TOKEN,
            "distinct_id": "user-1",
            "$add": {"logins": 1, "credits": -5},
        }

    def test_people_unset(self, client, consumer):
        client.people_unset("user-1", ["plan", "$email"])
        assert consumer.log[0][1] == {
            "token": TOKEN,
            "distinct_id": "user-1",
            "$unset": ["plan", "$email"],
        }

    def test_people_delete(self, client, consumer):
        client.people_delete("user-1")
        assert consumer.log[0][1] == {
            "token": TOKEN,
            "distinct_id": "user-1",
            "$delete": True,
        }

    def test_people_update_raw(self, client, consumer):
        client.people_update({"distinct_id": "u", "$set": {"x": 1}}, meta={"m": 2})
        assert consumer.log[0][1] == {
            "token": TOKEN,
            "distinct_id": "u",
            "$set": {"x": 1},
            "m": 2,
        }


def test_default_consumer_is_sync_consumer():
    client = Cohorly(TOKEN, api_host="http://example.test:4000")
    assert isinstance(client._consumer, cohorly.Consumer)
    assert client._consumer._request_url("events") == "http://example.test:4000/track"
