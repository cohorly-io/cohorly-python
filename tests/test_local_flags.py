"""Local flag evaluation (ADR-0011): hashing, routing, refresh, exposure."""

import json
from typing import Any, Dict, List, Optional, Tuple

import pytest

from cohorly import (
    Cohorly,
    CohorlyException,
    evaluate_flag_locally,
    flag_bucket,
    flag_variant_hash,
)

TOKEN = "tok-l"


class StubConsumer:
    """Records tracked events and flag requests; replays a canned body."""

    def __init__(self, body: Any = None) -> None:
        self.body = body if body is not None else {"flags": {}}
        self.sent: List[Tuple[str, dict]] = []
        self.requests: List[Tuple[str, dict]] = []

    def send(self, endpoint: str, json_message: str) -> None:
        self.sent.append((endpoint, json.loads(json_message)))

    def request(self, endpoint: str, json_message: str) -> Any:
        self.requests.append((endpoint, json.loads(json_message)))
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


def flag_def(
    key: str,
    rules: List[Dict[str, Any]],
    variants: Optional[List[Dict[str, Any]]] = None,
    active: bool = True,
    local_evaluable: bool = True,
) -> Dict[str, Any]:
    return {
        "key": key,
        "name": key,
        "active": active,
        "variants": variants or [],
        "rules": rules,
        "localEvaluable": local_evaluable,
    }


class FakeClient(Cohorly):
    """Cohorly with a scripted definitions endpoint and an injected clock."""

    def __init__(self, definitions: Optional[List[Dict[str, Any]]], **kwargs: Any):
        super().__init__(TOKEN, flag_secret="fs-1", **kwargs)
        self.script: List[Optional[List[Dict[str, Any]]]] = []
        self.definitions = definitions
        self.fetches = 0
        self.now = 1000.0
        self._clock = lambda: self.now

    def _fetch_flag_definitions(self):  # type: ignore[override]
        self.fetches += 1
        if self.script:
            return self.script.pop(0)
        return self.definitions


class TestHashVectors:
    """Frozen vectors for the (flag, id) hash.

    Generated once with this same formula in Python and cross-checked against
    a Node one-liner replicating apps/server/src/store.ts's `sha1Unit`:

        node -e "const {createHash}=require('crypto');
          const u=s=>parseInt(createHash('sha1').update(s).digest('hex')
            .slice(0,15),16)/2**60;
          console.log(u('checkout.u1'), u('checkout.u1variant'))"
        -> 0.42195181415092653 0.7192194727448631

    All three pairs below matched Node exactly; they are hardcoded here so a
    drift in this implementation cannot silently redefine "correct".
    """

    def test_bucket_vectors(self):
        assert flag_bucket("checkout", "u1") == 0.42195181415092653
        assert flag_bucket("checkout", "u2") == 0.17579012172539332
        assert flag_bucket("banner", "user-42") == 0.2801821362870451

    def test_variant_hash_vectors(self):
        assert flag_variant_hash("checkout", "u1") == 0.7192194727448631
        assert flag_variant_hash("checkout", "u2") == 0.22920165749432192
        assert flag_variant_hash("banner", "user-42") == 0.316960544167491

    def test_hashes_are_in_the_unit_interval(self):
        for i in range(50):
            assert 0.0 <= flag_bucket("f", str(i)) < 1.0
            assert 0.0 <= flag_variant_hash("f", str(i)) < 1.0


class TestEvaluate:
    def test_inactive_flag(self):
        result = evaluate_flag_locally(flag_def("f", [], active=False), "u1")
        assert result == {
            "enabled": False,
            "variant": None,
            "payload": None,
            "reason": "inactive",
        }

    def test_no_rules_is_no_match(self):
        assert evaluate_flag_locally(flag_def("f", []), "u1") == {
            "enabled": False,
            "variant": None,
            "payload": None,
            "reason": "no_match",
        }

    def test_bucket_gate(self):
        # bucket("checkout", "u1") = 0.4219..., bucket("checkout", "u2") = 0.1757...
        flag = flag_def("checkout", [{"rolloutPct": 30}])
        assert evaluate_flag_locally(flag, "u1")["enabled"] is False
        hit = evaluate_flag_locally(flag, "u2")
        assert hit["enabled"] is True and hit["reason"] == "rule:0"

    def test_first_matching_rule_wins_and_reason_carries_its_index(self):
        flag = flag_def(
            "checkout",
            [{"rolloutPct": 0}, {"rolloutPct": 100, "variant": "b"}],
            variants=[
                {"key": "a", "rolloutPct": 50},
                {"key": "b", "rolloutPct": 50, "payload": {"x": 1}},
            ],
        )
        assert evaluate_flag_locally(flag, "u1") == {
            "enabled": True,
            "variant": "b",
            "payload": {"x": 1},
            "reason": "rule:1",
        }

    def test_distinct_ids_match_the_raw_id_only(self):
        # An id outside the list skips the rule; one inside still faces the
        # rollout gate, exactly like the server.
        flag = flag_def(
            "checkout",
            [{"rolloutPct": 100, "distinctIds": ["qa-1"]}, {"rolloutPct": 0}],
        )
        assert evaluate_flag_locally(flag, "qa-1")["reason"] == "rule:0"
        assert evaluate_flag_locally(flag, "u1")["reason"] == "no_match"

    def test_empty_distinct_ids_list_matches_nobody(self):
        # Server parity: `rule.distinctIds && !includes(...)` treats an empty
        # array as an override list containing nobody, never as "no override".
        flag = flag_def("checkout", [{"rolloutPct": 100, "distinctIds": []}])
        assert evaluate_flag_locally(flag, "u1")["reason"] == "no_match"

    def test_variant_hash_selection_walks_cumulative_ranges(self):
        # variant hash("checkout", "u1") = 0.7192... -> falls in the second
        # 50/50 range; ("checkout", "u2") = 0.2292... -> the first.
        flag = flag_def(
            "checkout",
            [{"rolloutPct": 100}],
            variants=[
                {"key": "a", "rolloutPct": 50, "payload": "A"},
                {"key": "b", "rolloutPct": 50, "payload": "B"},
            ],
        )
        assert evaluate_flag_locally(flag, "u1")["variant"] == "b"
        assert evaluate_flag_locally(flag, "u2")["variant"] == "a"

    def test_variant_selection_falls_back_to_the_last_variant(self):
        # Ranges that sum below the hash must not fall through to None.
        flag = flag_def(
            "checkout",
            [{"rolloutPct": 100}],
            variants=[{"key": "only", "rolloutPct": 1}],
        )
        assert evaluate_flag_locally(flag, "u1")["variant"] == "only"

    def test_cohort_rule_is_not_evaluable_locally(self):
        flag = flag_def("checkout", [{"rolloutPct": 100, "cohortId": 7}])
        assert evaluate_flag_locally(flag, "u1") is None


class TestRouting:
    def test_local_when_definitions_are_loaded(self):
        client = FakeClient([flag_def("checkout", [{"rolloutPct": 100}])])
        consumer = StubConsumer()
        client._consumer = consumer

        assert client.is_feature_enabled("checkout", "u1") is True
        assert consumer.requests == []  # no /flags/evaluate call
        assert client.fetches == 1

    def test_unknown_key_falls_back_to_remote(self):
        client = FakeClient([flag_def("checkout", [{"rolloutPct": 100}])])
        consumer = StubConsumer(
            {"flags": {"other": {"enabled": True, "variant": "x", "payload": None}}}
        )
        client._consumer = consumer

        assert client.get_feature_flag("other", "u1") == "x"
        assert consumer.requests[0][1]["flag_keys"] == ["other"]

    def test_non_locally_evaluable_flag_falls_back_to_remote(self):
        client = FakeClient(
            [
                flag_def(
                    "cohorted",
                    [{"rolloutPct": 100, "cohortId": 7}],
                    local_evaluable=False,
                )
            ]
        )
        consumer = StubConsumer(
            {"flags": {"cohorted": {"enabled": True, "variant": None, "payload": None}}}
        )
        client._consumer = consumer

        assert client.is_feature_enabled("cohorted", "u1") is True
        assert len(consumer.requests) == 1

    def test_no_flag_secret_never_evaluates_locally(self):
        consumer = StubConsumer(
            {"flags": {"checkout": {"enabled": True, "variant": None, "payload": None}}}
        )
        client = Cohorly(TOKEN, consumer=consumer)

        assert client.is_feature_enabled("checkout", "u1") is True
        assert len(consumer.requests) == 1

    def test_failed_first_fetch_leaves_no_definitions_and_uses_remote(self):
        client = FakeClient(None)
        consumer = StubConsumer(
            {"flags": {"checkout": {"enabled": False, "variant": None, "payload": None}}}
        )
        client._consumer = consumer

        assert client.is_feature_enabled("checkout", "u1") is False
        assert len(consumer.requests) == 1

    def test_get_all_flags_merges_local_and_remote(self):
        client = FakeClient(
            [
                flag_def("checkout", [{"rolloutPct": 100}]),
                flag_def("cohorted", [{"rolloutPct": 100, "cohortId": 7}], local_evaluable=False),
            ]
        )
        remote = {"enabled": True, "variant": "z", "payload": None, "reason": "rule:0"}
        consumer = StubConsumer({"flags": {"cohorted": remote}})
        client._consumer = consumer

        result = client.get_all_flags("u1")
        assert result["checkout"]["reason"] == "rule:0"
        assert result["cohorted"] == remote
        assert consumer.requests[0][1]["flag_keys"] == ["cohorted"]

    def test_get_all_flags_omits_remote_keys_when_the_call_fails(self):
        client = FakeClient(
            [
                flag_def("checkout", [{"rolloutPct": 100}]),
                flag_def("cohorted", [{"rolloutPct": 100, "cohortId": 7}], local_evaluable=False),
            ]
        )
        client._consumer = StubConsumer(CohorlyException("boom"))

        result = client.get_all_flags("u1")
        assert list(result) == ["checkout"]

    def test_get_all_flags_without_definitions_is_one_remote_call(self):
        consumer = StubConsumer({"flags": {"a": {"enabled": True}}})
        client = Cohorly(TOKEN, consumer=consumer)

        assert client.get_all_flags("u1") == {"a": {"enabled": True}}
        assert consumer.requests[0][1] == {"distinct_id": "u1", "token": TOKEN}


class TestLazyRefresh:
    def test_definitions_are_reused_inside_the_interval(self):
        client = FakeClient([flag_def("checkout", [{"rolloutPct": 100}])])
        client._consumer = StubConsumer()

        client.is_feature_enabled("checkout", "u1")
        client.now += 29.0
        client.is_feature_enabled("checkout", "u1")
        assert client.fetches == 1

    def test_stale_definitions_are_refreshed_on_the_next_call(self):
        client = FakeClient([flag_def("checkout", [{"rolloutPct": 100}])])
        client._consumer = StubConsumer()
        client.script = [
            [flag_def("checkout", [{"rolloutPct": 100}])],
            [flag_def("checkout", [{"rolloutPct": 0}])],
        ]

        assert client.is_feature_enabled("checkout", "u1") is True
        client.now += 31.0
        assert client.is_feature_enabled("checkout", "u1") is False
        assert client.fetches == 2

    def test_a_failed_refresh_keeps_the_stale_definitions(self):
        client = FakeClient(None)
        client._consumer = StubConsumer()
        client.script = [[flag_def("checkout", [{"rolloutPct": 100}])], None]

        assert client.is_feature_enabled("checkout", "u1") is True
        client.now += 31.0
        assert client.is_feature_enabled("checkout", "u1") is True
        assert client.fetches == 2

    def test_a_failed_refresh_is_not_retried_until_the_next_interval(self):
        client = FakeClient(None)
        client._consumer = StubConsumer({"flags": {}})

        client.is_feature_enabled("checkout", "u1")
        client.is_feature_enabled("checkout", "u1")
        assert client.fetches == 1
        client.now += 31.0
        client.is_feature_enabled("checkout", "u1")
        assert client.fetches == 2

    def test_custom_poll_interval_is_honored(self):
        client = FakeClient(
            [flag_def("checkout", [{"rolloutPct": 100}])],
            flag_poll_interval_seconds=5,
        )
        client._consumer = StubConsumer()

        client.is_feature_enabled("checkout", "u1")
        client.now += 6.0
        client.is_feature_enabled("checkout", "u1")
        assert client.fetches == 2


class TestExposure:
    def _client(self):
        client = FakeClient(
            [
                flag_def(
                    "checkout",
                    [{"rolloutPct": 100}],
                    variants=[{"key": "blue", "rolloutPct": 100, "payload": {"c": 1}}],
                ),
                flag_def("off", [{"rolloutPct": 0}]),
            ]
        )
        consumer = StubConsumer()
        client._consumer = consumer
        return client, consumer

    def test_no_exposure_event_by_default(self):
        client, consumer = self._client()
        client.is_feature_enabled("checkout", "u1")
        assert consumer.sent == []

    def test_exposure_event_body(self):
        client, consumer = self._client()
        assert client.is_feature_enabled("checkout", "u1", send_exposure_event=True)

        (endpoint, event), = consumer.sent
        assert endpoint == "events"
        assert event["event"] == "$feature_flag_called"
        props = event["properties"]
        assert props["distinct_id"] == "u1"
        assert props["token"] == TOKEN
        assert props["$feature_flag"] == "checkout"
        assert props["$feature_flag_response"] == "blue"
        assert props["$lib"] == "python"
        assert "$insert_id" in props and "time" in props

    def test_exposure_response_is_the_boolean_without_a_variant(self):
        client, consumer = self._client()
        client.is_feature_enabled("off", "u1", send_exposure_event=True)
        assert consumer.sent[0][1]["properties"]["$feature_flag_response"] is False

    def test_every_single_key_method_can_send_exposure(self):
        client, consumer = self._client()
        client.get_feature_flag("checkout", "u1", send_exposure_event=True)
        client.get_feature_flag_payload("checkout", "u1", send_exposure_event=True)
        assert len(consumer.sent) == 2

    def test_unknown_flag_sends_no_exposure(self):
        client, consumer = self._client()
        consumer.body = {"flags": {}}
        assert client.is_feature_enabled("nope", "u1", send_exposure_event=True) is False
        assert consumer.sent == []

    def test_remote_evaluations_also_send_exposure(self):
        client, consumer = self._client()
        consumer.body = {
            "flags": {"remote": {"enabled": True, "variant": None, "payload": None}}
        }
        client.is_feature_enabled("remote", "u1", send_exposure_event=True)
        assert consumer.sent[0][1]["properties"]["$feature_flag_response"] is True
