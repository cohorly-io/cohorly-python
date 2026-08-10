import json
from typing import Any, List, Tuple

import pytest

from cohorly import Cohorly, CohorlyException, Consumer, _Response

TOKEN = "tok-f"

FLAGS = {
    "checkout": {"enabled": True, "variant": None, "payload": None, "reason": "rule:0"},
    "banner": {
        "enabled": True,
        "variant": "blue",
        "payload": {"color": "#00f"},
        "reason": "rule:1",
    },
    "hidden": {"enabled": False, "variant": None, "payload": None, "reason": "no_match"},
}


class StubConsumer:
    """Records flag requests and replays a canned response body."""

    def __init__(self, body: Any = None) -> None:
        self.body = body if body is not None else {"flags": FLAGS}
        self.requests: List[Tuple[str, dict]] = []

    def send(self, endpoint: str, json_message: str) -> None:  # pragma: no cover
        raise AssertionError("flags must not go through send()")

    def request(self, endpoint: str, json_message: str) -> Any:
        self.requests.append((endpoint, json.loads(json_message)))
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


@pytest.fixture()
def consumer():
    return StubConsumer()


@pytest.fixture()
def client(consumer):
    return Cohorly(TOKEN, consumer=consumer)


class TestRequestShape:
    def test_single_key_sends_flag_keys_filter(self, client, consumer):
        assert client.is_feature_enabled("checkout", "u1") is True
        (endpoint, body), = consumer.requests
        assert endpoint == "flags"
        assert body == {
            "distinct_id": "u1",
            "token": TOKEN,
            "flag_keys": ["checkout"],
        }

    def test_get_all_flags_omits_flag_keys(self, client, consumer):
        assert client.get_all_flags("u1") == FLAGS
        (_, body), = consumer.requests
        assert body == {"distinct_id": "u1", "token": TOKEN}

    def test_every_call_is_a_request_no_cache(self, client, consumer):
        client.is_feature_enabled("checkout", "u1")
        client.is_feature_enabled("checkout", "u1")
        assert len(consumer.requests) == 2

    def test_distinct_id_is_required(self, client):
        with pytest.raises(ValueError):
            client.is_feature_enabled("checkout", "")


class TestResults:
    def test_is_feature_enabled(self, client):
        assert client.is_feature_enabled("checkout", "u1") is True
        assert client.is_feature_enabled("hidden", "u1") is False
        assert client.is_feature_enabled("nope", "u1") is False

    def test_get_feature_flag(self, client):
        assert client.get_feature_flag("banner", "u1") == "blue"
        assert client.get_feature_flag("checkout", "u1") is True
        assert client.get_feature_flag("hidden", "u1") is False
        assert client.get_feature_flag("nope", "u1") is False

    def test_get_feature_flag_payload(self, client):
        assert client.get_feature_flag_payload("banner", "u1") == {"color": "#00f"}
        assert client.get_feature_flag_payload("checkout", "u1") is None
        assert client.get_feature_flag_payload("nope", "u1") is None

    def test_malformed_response_yields_empty_flags(self):
        client = Cohorly(TOKEN, consumer=StubConsumer({"oops": 1}))
        assert client.get_all_flags("u1") == {}
        assert client.is_feature_enabled("checkout", "u1") is False

    def test_request_failure_propagates(self):
        client = Cohorly(TOKEN, consumer=StubConsumer(CohorlyException("boom")))
        with pytest.raises(CohorlyException):
            client.is_feature_enabled("checkout", "u1")


class FakeConsumer(Consumer):
    """Consumer with a scripted transport (same shape as test_consumer)."""

    def __init__(self, responses: List[_Response], **kwargs) -> None:
        super().__init__(**kwargs)
        self.responses = list(responses)
        self.posts: List[Tuple[str, str]] = []
        self.sleeps: List[float] = []
        self._sleep = self.sleeps.append
        self._jitter = lambda: 0.0


    def _post(self, url: str, payload: str) -> _Response:
        self.posts.append((url, payload))
        return self.responses.pop(0)


class TestConsumerRequest:
    def test_posts_to_flags_evaluate_and_parses_body(self):
        c = FakeConsumer(
            [_Response(200, json.dumps({"flags": FLAGS}))], api_host="http://h"
        )
        assert c.request("flags", '{"distinct_id":"u1"}') == {"flags": FLAGS}
        assert c.posts == [("http://h/flags/evaluate", '{"distinct_id":"u1"}')]

    def test_retries_rate_limits_then_succeeds(self):
        c = FakeConsumer(
            [_Response(429, "", 3.0), _Response(200, '{"flags":{}}')],
            api_host="http://h",
        )
        assert c.request("flags", "{}") == {"flags": {}}
        assert c.sleeps == [3.0]

    def test_invalid_token_raises(self):
        c = FakeConsumer([_Response(401, "invalid token")], api_host="http://h")
        with pytest.raises(CohorlyException):
            c.request("flags", "{}")

    def test_non_json_body_raises(self):
        c = FakeConsumer([_Response(200, "not json")], api_host="http://h")
        with pytest.raises(CohorlyException):
            c.request("flags", "{}")
