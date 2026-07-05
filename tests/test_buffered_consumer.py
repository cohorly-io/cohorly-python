import json
from typing import Callable, List, Optional, Tuple, Union

import pytest

from cohorly import BufferedConsumer, CohorlyException, MAX_RETRY_DELAY_SECONDS
from cohorly import _Response


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeBuffered(BufferedConsumer):
    """BufferedConsumer with a scripted transport and a fake clock."""

    def __init__(self, responses=None, **kwargs) -> None:
        super().__init__(**kwargs)
        self.responses: List[Union[_Response, Callable[[], _Response]]] = list(
            responses or []
        )
        self.posts: List[Tuple[str, str]] = []
        self.clock = FakeClock()
        self._clock = self.clock
        self._jitter = lambda: 0.0

    def _post(self, url: str, payload: str) -> _Response:
        self.posts.append((url, payload))
        item = self.responses.pop(0)
        return item() if callable(item) else item


def ok(inserted: int = 1) -> _Response:
    return _Response(200, json.dumps({"status": 1, "inserted": inserted}))


def event(i: int) -> str:
    return json.dumps({"event": "e%d" % i, "properties": {"n": i}})


def batch_events(payload: str) -> list:
    return json.loads(payload)


class TestBatching:
    def test_buffers_until_max_size(self):
        c = FakeBuffered([ok()], max_size=3)
        c.send("events", event(1))
        c.send("events", event(2))
        assert c.posts == []  # nothing sent yet
        c.send("events", event(3))
        assert len(c.posts) == 1
        url, payload = c.posts[0]
        assert url.endswith("/track")
        assert [e["properties"]["n"] for e in batch_events(payload)] == [1, 2, 3]
        assert c._buffers["events"] == []

    def test_explicit_flush_drains_partial_buffer(self):
        c = FakeBuffered([ok()], max_size=50)
        c.send("events", event(1))
        c.send("events", event(2))
        assert c.flush() is True
        assert len(batch_events(c.posts[0][1])) == 2

    def test_flush_empty_is_true_and_posts_nothing(self):
        c = FakeBuffered([])
        assert c.flush() is True
        assert c.posts == []

    def test_max_size_capped_at_server_batch_limit(self):
        c = FakeBuffered([], max_size=2000)
        assert c._max_size == 500

    def test_alias_flushes_one_message_per_request(self):
        c = FakeBuffered([ok(), ok()], max_size=50)
        c.send("alias", '{"alias":"a","distinct_id":"d","token":"t"}')
        c.send("alias", '{"alias":"b","distinct_id":"d","token":"t"}')
        assert c.flush() is True
        assert len(c.posts) == 2
        # single object, not an array
        assert json.loads(c.posts[0][1])["alias"] == "a"

    def test_people_batched_as_array(self):
        c = FakeBuffered([ok()], max_size=50)
        c.send("people", '{"distinct_id":"u","$set":{"a":1},"token":"t"}')
        c.send("people", '{"distinct_id":"u","$set":{"b":2},"token":"t"}')
        c.flush()
        assert c.posts[0][0].endswith("/engage")
        assert len(json.loads(c.posts[0][1])) == 2


class TestRetryContract:
    def test_429_keeps_queue_and_honors_retry_after(self):
        c = FakeBuffered([_Response(429, "", retry_after=30.0), ok()], max_size=50)
        c.send("events", event(1))
        assert c.flush() is False
        assert len(c._buffers["events"]) == 1  # queue kept

        # still inside the Retry-After window: no network attempt
        c.clock.advance(29.0)
        assert c.flush() is False
        assert len(c.posts) == 1

        # after the window: retried and drained
        c.clock.advance(2.0)
        assert c.flush() is True
        assert len(c.posts) == 2
        assert c._buffers["events"] == []

    def test_backoff_doubles_per_consecutive_failure(self):
        c = FakeBuffered([_Response(500)] * 3, max_size=50)
        c.send("events", event(1))
        delays = []
        for _ in range(3):
            assert c.flush() is False
            delays.append(c._next_attempt_at - c.clock.now)
            c.clock.advance(delays[-1] + 0.001)
        assert delays == [2.0, 4.0, 8.0]

    def test_backoff_caps_at_ten_minutes(self):
        c = FakeBuffered([_Response(None)] * 12, max_size=50)
        c.send("events", event(1))
        last_delay = 0.0
        for _ in range(12):
            c.flush()
            last_delay = c._next_attempt_at - c.clock.now
            c.clock.advance(last_delay + 0.001)
        assert last_delay == MAX_RETRY_DELAY_SECONDS

    def test_success_resets_backoff(self):
        c = FakeBuffered([_Response(500), ok(), _Response(500)], max_size=50)
        c.send("events", event(1))
        c.flush()
        c.clock.advance(3.0)
        assert c.flush() is True  # success resets failure count

        c.send("events", event(2))
        c.flush()
        assert c._next_attempt_at - c.clock.now == 2.0  # back to base delay

    def test_network_error_keeps_queue(self):
        c = FakeBuffered([_Response(None, "boom"), ok()], max_size=50)
        c.send("events", event(1))
        assert c.flush() is False
        assert len(c._buffers["events"]) == 1
        c.clock.advance(3.0)
        assert c.flush() is True

    def test_400_drops_batch_permanently_and_raises(self):
        c = FakeBuffered([_Response(400, '{"status":0}'), ok()], max_size=50)
        c.send("events", event(1))
        c.send("events", event(2))
        with pytest.raises(CohorlyException):
            c.flush()
        assert c._buffers["events"] == []  # dropped, not retried
        # subsequent traffic unaffected
        c.send("events", event(3))
        assert c.flush() is True
        assert len(batch_events(c.posts[1][1])) == 1

    def test_413_halves_batch_size_and_retries_immediately(self):
        c = FakeBuffered([_Response(413), ok(), ok()], max_size=8)
        for i in range(8):
            c.send("events", event(i))  # auto-flush at 8
        # one 413 on the batch of 8, then two successful batches of 4
        assert len(c.posts) == 3
        assert len(batch_events(c.posts[0][1])) == 8
        assert len(batch_events(c.posts[1][1])) == 4
        assert len(batch_events(c.posts[2][1])) == 4
        assert c._flush_batch_size == 4
        assert c._buffers["events"] == []

    def test_413_batch_size_floor_is_one_and_oversized_single_dropped(self):
        c = FakeBuffered([_Response(413), _Response(413)], max_size=2)
        c.send("events", event(1))
        # auto-flush: 413 on batch of 2 halves to 1, then 413 on the single
        # message drops it and raises (propagates through send's auto-flush)
        with pytest.raises(CohorlyException):
            c.send("events", event(2))
        assert c._flush_batch_size == 1
        # the oversized head was dropped; the second message is still queued
        assert len(c._buffers["events"]) == 1
        assert json.loads(c._buffers["events"][0])["properties"]["n"] == 2

    def test_413_on_single_message_raises_and_drops(self):
        c = FakeBuffered([_Response(413)], max_size=50)
        c._flush_batch_size = 1
        c.send("events", event(1))
        with pytest.raises(CohorlyException):
            c.flush()
        assert c._buffers["events"] == []

    def test_401_keeps_queue_at_max_backoff(self):
        c = FakeBuffered(
            [_Response(401, '{"status":0,"error":"invalid token"}'), ok()],
            max_size=50,
        )
        c.send("events", event(1))
        assert c.flush() is False
        assert len(c._buffers["events"]) == 1
        assert c._next_attempt_at - c.clock.now == MAX_RETRY_DELAY_SECONDS
        c.clock.advance(MAX_RETRY_DELAY_SECONDS + 1)
        assert c.flush() is True

    def test_queue_capped_at_1000_drops_oldest(self):
        # permanently failing transport keeps everything queued
        c = FakeBuffered([_Response(500)] * 100, max_size=50)
        for i in range(1005):
            c.send("events", event(i))
        buf = c._buffers["events"]
        assert len(buf) == 1000
        # oldest five dropped: first remaining is event 5
        assert json.loads(buf[0])["properties"]["n"] == 5
        assert json.loads(buf[-1])["properties"]["n"] == 1004

    def test_no_post_during_backoff_window_when_sending(self):
        c = FakeBuffered([_Response(500)], max_size=2)
        c.send("events", event(1))
        c.send("events", event(2))  # auto-flush fails, backoff armed
        posts_after_failure = len(c.posts)
        c.send("events", event(3))
        c.send("events", event(4))  # would auto-flush, but window is active
        assert len(c.posts) == posts_after_failure
        assert len(c._buffers["events"]) == 4


class TestJitter:
    def test_jitter_applied_within_20_percent(self):
        from cohorly import _backoff_delay

        delays = {
            _backoff_delay(1, None, lambda: j) for j in (-0.2, 0.0, 0.2)
        }
        assert delays == {1.6, 2.0, 2.4}

    def test_retry_after_capped(self):
        from cohorly import _backoff_delay

        assert _backoff_delay(1, 9999.0, lambda: 0.0) == MAX_RETRY_DELAY_SECONDS
