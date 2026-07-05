import json
from typing import List, Optional, Tuple

import pytest

from cohorly import Consumer, CohorlyException
from cohorly import _Response


class FakeConsumer(Consumer):
    """Consumer with a scripted transport and recorded sleeps."""

    def __init__(self, responses: List[_Response], **kwargs) -> None:
        super().__init__(**kwargs)
        self.responses = list(responses)
        self.posts: List[Tuple[str, str]] = []
        self.sleeps: List[float] = []
        self._sleep = self.sleeps.append
        self._jitter = lambda: 0.0  # deterministic backoff

    def _post(self, url: str, payload: str) -> _Response:
        self.posts.append((url, payload))
        return self.responses.pop(0)


def ok() -> _Response:
    return _Response(200, '{"status":1,"inserted":1}')


def test_send_posts_to_correct_url():
    c = FakeConsumer([ok()], api_host="http://localhost:4000")
    c.send("events", '{"event":"e","properties":{}}')
    assert c.posts == [
        ("http://localhost:4000/track", '{"event":"e","properties":{}}')
    ]


def test_endpoint_mapping():
    c = FakeConsumer([ok(), ok(), ok()], api_host="http://h")
    c.send("events", "{}")
    c.send("people", "{}")
    c.send("alias", "{}")
    assert [url for url, _ in c.posts] == ["http://h/track", "http://h/engage", "http://h/alias"]


def test_unknown_endpoint_raises():
    c = FakeConsumer([])
    with pytest.raises(CohorlyException):
        c.send("imports", "{}")


def test_retries_on_5xx_with_backoff_then_succeeds():
    c = FakeConsumer([_Response(500), _Response(503), ok()])
    c.send("events", "{}")
    assert len(c.posts) == 3
    # base 2s, doubling per consecutive failure (jitter zeroed)
    assert c.sleeps == [2.0, 4.0]


def test_retries_on_network_error():
    c = FakeConsumer([_Response(None, "conn refused"), ok()])
    c.send("events", "{}")
    assert len(c.posts) == 2
    assert c.sleeps == [2.0]


def test_429_honors_retry_after():
    c = FakeConsumer([_Response(429, "", retry_after=7.0), ok()])
    c.send("events", "{}")
    assert c.sleeps == [7.0]


def test_retry_limit_exhaustion_raises():
    c = FakeConsumer([_Response(500)] * 3, retry_limit=2)
    with pytest.raises(CohorlyException):
        c.send("events", "{}")
    assert len(c.posts) == 3  # initial + 2 retries


def test_400_raises_immediately_without_retry():
    c = FakeConsumer([_Response(400, '{"status":0}')])
    with pytest.raises(CohorlyException):
        c.send("events", "{}")
    assert len(c.posts) == 1
    assert c.sleeps == []


def test_401_raises_immediately():
    c = FakeConsumer([_Response(401, '{"status":0,"error":"invalid token"}')])
    with pytest.raises(CohorlyException):
        c.send("events", "{}")
    assert len(c.posts) == 1


def test_flush_is_noop():
    c = FakeConsumer([])
    assert c.flush() is True
