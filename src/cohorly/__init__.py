"""Cohorly server-side Python SDK.

Mirrors the mixpanel-python API surface, targeting the hosted Cohorly
server (`/track`, `/engage`, `/alias`).

Basic usage::

    from cohorly import Cohorly

    ch = Cohorly("YOUR_PROJECT_TOKEN", api_host="https://cohorly-service.velloalabs.com")
    ch.track("user-1", "Signed Up", {"plan": "pro"})
"""

from __future__ import annotations

import datetime
import hashlib
import json
import random
import time as _time_module
import urllib.error
import urllib.request
import uuid
from typing import Any, Callable, Dict, List, Optional, Type

__version__ = "0.2.0"

__all__ = [
    "Cohorly",
    "Consumer",
    "BufferedConsumer",
    "CohorlyException",
    "DatetimeSerializer",
    "evaluate_flag_locally",
    "flag_bucket",
    "flag_variant_hash",
    "__version__",
]

DEFAULT_API_HOST = "https://cohorly-service.velloalabs.com"

# Retry contract shared by all Cohorly SDKs.
BASE_RETRY_DELAY_SECONDS = 2.0
MAX_RETRY_DELAY_SECONDS = 600.0
RETRY_JITTER = 0.2
MAX_QUEUE_SIZE = 1000
# Server rejects batches larger than 500 events.
MAX_BATCH_SIZE = 500

# Local flag evaluation (ADR-0011).
LOCAL_EVALUATION_PATH = "/flags/local-evaluation"
DEFAULT_FLAG_POLL_INTERVAL_SECONDS = 30.0
EXPOSURE_EVENT = "$feature_flag_called"
# parseInt("fffffffffffffff", 16) rounds to exactly 2 ** 60 as a double, which
# is what apps/server/src/store.ts divides by - keep the two in lockstep.
FLAG_HASH_DENOMINATOR = float(2**60)


def _sha1_unit(value: str) -> float:
    """The first 15 hex digits of sha1(value), scaled into [0, 1)."""
    return int(hashlib.sha1(value.encode("utf-8")).hexdigest()[:15], 16) / (
        FLAG_HASH_DENOMINATOR
    )


def flag_bucket(flag_key: str, distinct_id: str) -> float:
    """Rollout bucket for a (flag, user) pair, in [0, 1)."""
    return _sha1_unit("{}.{}".format(flag_key, distinct_id))


def flag_variant_hash(flag_key: str, distinct_id: str) -> float:
    """Variant-selection hash for a (flag, user) pair, in [0, 1)."""
    return _sha1_unit("{}.{}variant".format(flag_key, distinct_id))


def _select_variant(
    flag_key: str, variants: List[Dict[str, Any]], distinct_id: str
) -> Optional[Dict[str, Any]]:
    """Walk variants in stored order over cumulative rolloutPct/100 ranges."""
    if not variants:
        return None
    vhash = flag_variant_hash(flag_key, distinct_id)
    cumulative = 0.0
    for variant in variants:
        cumulative += float(variant.get("rolloutPct", 0)) / 100.0
        if vhash < cumulative:
            return variant
    # Float drift guard on the last boundary (sums are validated to exactly
    # 100 at write time).
    return variants[-1]


def evaluate_flag_locally(
    definition: Dict[str, Any], distinct_id: str
) -> Optional[Dict[str, Any]]:
    """Evaluate one flag definition in-process (ADR-0011).

    Buckets on the RAW distinct_id - a local SDK cannot resolve the identity
    cluster. Returns None when the definition cannot be decided locally (any
    rule referencing a cohort), so the caller falls back to /flags/evaluate.
    """
    if not definition.get("active"):
        return {"enabled": False, "variant": None, "payload": None, "reason": "inactive"}
    key = str(definition.get("key", ""))
    variants = list(definition.get("variants") or [])
    for i, rule in enumerate(definition.get("rules") or []):
        distinct_ids = rule.get("distinctIds")
        # Server parity: an empty distinctIds list matches NOBODY (the server's
        # truthy-array check skips everyone), never everybody.
        if distinct_ids is not None and distinct_id not in distinct_ids:
            continue
        if rule.get("cohortId") is not None:
            # Cohort membership is a server-side query; never guess locally.
            return None
        if flag_bucket(key, distinct_id) >= float(rule.get("rolloutPct", 0)) / 100.0:
            continue
        named = None
        if rule.get("variant"):
            named = next(
                (v for v in variants if v.get("key") == rule.get("variant")), None
            )
        variant = named if named is not None else _select_variant(key, variants, distinct_id)
        return {
            "enabled": True,
            "variant": variant.get("key") if variant else None,
            "payload": variant.get("payload") if variant else None,
            "reason": "rule:{}".format(i),
        }
    return {"enabled": False, "variant": None, "payload": None, "reason": "no_match"}


class CohorlyException(Exception):
    """Raised when a message cannot be delivered to the Cohorly server."""


class DatetimeSerializer(json.JSONEncoder):
    """JSON encoder that serializes datetime/date values as ISO-8601 strings."""

    def default(self, o: Any) -> Any:
        if isinstance(o, (datetime.datetime, datetime.date)):
            return o.isoformat()
        return super().default(o)


def json_dumps(data: Any, cls: Optional[Type[json.JSONEncoder]] = None) -> str:
    # Separators are specified to eliminate whitespace.
    return json.dumps(data, separators=(",", ":"), cls=cls)


def _now_ms() -> int:
    return int(_time_module.time() * 1000)


class _Response:
    """Outcome of a single HTTP POST (no exception escapes the transport)."""

    __slots__ = ("status", "body", "retry_after")

    def __init__(
        self,
        status: Optional[int],
        body: str = "",
        retry_after: Optional[float] = None,
    ) -> None:
        self.status = status  # None means network error / timeout
        self.body = body
        self.retry_after = retry_after

    @property
    def ok(self) -> bool:
        return self.status is not None and 200 <= self.status < 300

    @property
    def retryable(self) -> bool:
        """429, any 5xx, or a network error."""
        return self.status is None or self.status == 429 or self.status >= 500


def _parse_retry_after(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        return max(float(value), 0.0)
    except ValueError:
        return None


def _backoff_delay(
    consecutive_failures: int,
    retry_after: Optional[float],
    jitter_fn: Callable[[], float],
) -> float:
    """Delay before the next attempt, honoring Retry-After when present.

    Exponential: base 2s, doubling per consecutive failure, capped at 10 min,
    with +/-20% jitter. Retry-After (when given) wins, capped at 10 min.
    """
    if retry_after is not None:
        return min(retry_after, MAX_RETRY_DELAY_SECONDS)
    exponent = max(consecutive_failures - 1, 0)
    delay = min(BASE_RETRY_DELAY_SECONDS * (2**exponent), MAX_RETRY_DELAY_SECONDS)
    return min(delay * (1.0 + jitter_fn()), MAX_RETRY_DELAY_SECONDS)


class Consumer:
    """Synchronous consumer: sends every message immediately.

    On 429/5xx/network errors it retries inline with the Cohorly backoff
    schedule (base 2s doubling, +/-20% jitter, Retry-After honored) up to
    ``retry_limit`` times, then raises :class:`CohorlyException`. Any other
    HTTP error raises immediately.
    """

    _ENDPOINTS = {
        "events": "/track",
        "people": "/engage",
        "alias": "/alias",
        "flags": "/flags/evaluate",
    }

    def __init__(
        self,
        api_host: str = DEFAULT_API_HOST,
        request_timeout: float = 10.0,
        retry_limit: int = 4,
    ) -> None:
        self._api_host = api_host.rstrip("/")
        self._request_timeout = request_timeout
        self._retry_limit = retry_limit
        # Injection points for tests.
        self._sleep: Callable[[float], None] = _time_module.sleep
        self._jitter: Callable[[], float] = lambda: random.uniform(
            -RETRY_JITTER, RETRY_JITTER
        )

    def _request_url(self, endpoint: str) -> str:
        return self._api_host + self._ENDPOINTS[endpoint]

    def _check_endpoint(self, endpoint: str) -> None:
        if endpoint not in self._ENDPOINTS:
            raise CohorlyException(
                "unknown endpoint {!r} (valid: {})".format(
                    endpoint, ", ".join(sorted(self._ENDPOINTS))
                )
            )

    def send(self, endpoint: str, json_message: str) -> None:
        """Immediately deliver one JSON message to the given endpoint."""
        self._check_endpoint(endpoint)
        url = self._request_url(endpoint)
        failures = 0
        while True:
            response = self._post(url, json_message)
            if response.ok:
                return
            if response.retryable and failures < self._retry_limit:
                failures += 1
                self._sleep(_backoff_delay(failures, response.retry_after, self._jitter))
                continue
            raise CohorlyException(
                "POST {} failed (status={}): {}".format(
                    url, response.status, response.body
                )
            )

    def flush(self) -> bool:
        """No-op for the synchronous consumer (messages are never buffered)."""
        return True

    def request(self, endpoint: str, json_message: str) -> Any:
        """POST one JSON message and return the parsed response body.

        Same transport and retry behaviour as :meth:`send` - the difference is
        that the response body is read and JSON-decoded, which read endpoints
        (``/flags/evaluate``) need and the fire-and-forget write endpoints do
        not. Never buffers, so :class:`BufferedConsumer` inherits it unchanged.
        Raises :class:`CohorlyException` when the request permanently fails or
        the server returns a body that is not JSON.
        """
        self._check_endpoint(endpoint)
        url = self._request_url(endpoint)
        failures = 0
        while True:
            response = self._post(url, json_message)
            if response.ok:
                try:
                    return json.loads(response.body)
                except ValueError as exc:
                    raise CohorlyException(
                        "POST {} returned a non-JSON body: {}".format(url, exc)
                    ) from exc
            if response.retryable and failures < self._retry_limit:
                failures += 1
                self._sleep(_backoff_delay(failures, response.retry_after, self._jitter))
                continue
            raise CohorlyException(
                "POST {} failed (status={}): {}".format(
                    url, response.status, response.body
                )
            )

    def _post(self, url: str, payload: str) -> _Response:
        data = payload.encode("utf-8")
        request = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self._request_timeout) as raw:
                return _Response(raw.status, raw.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as exc:
            try:
                body = exc.read().decode("utf-8", "replace")
            except Exception:
                body = ""
            return _Response(
                exc.code, body, _parse_retry_after(exc.headers.get("Retry-After"))
            )
        except (urllib.error.URLError, OSError, ValueError) as exc:
            return _Response(None, str(exc))


class BufferedConsumer(Consumer):
    """Batching consumer with the full Cohorly retry contract.

    Messages accumulate in per-endpoint buffers and are sent in batches of up
    to ``max_size`` (default 50, hard cap 500 - the server batch limit). A
    buffer auto-flushes when it reaches ``max_size``; call :meth:`flush` to
    drain everything (e.g. before process exit).

    Retry contract:

    - 429 / 5xx / network error: queue kept; exponential backoff (base 2s,
      doubling, cap 10 min, +/-20% jitter), Retry-After honored when present.
      Flush attempts before the backoff deadline are no-ops.
    - 413: flush batch size halved (floor 1), queue kept, retried immediately.
      A single message over the server body cap is dropped (raises).
    - 400: that batch is dropped permanently (raises CohorlyException).
    - 401: queue kept, backoff forced to the maximum delay.
    - Buffers capped at ``max_queue_size`` (default 1000) messages each; the
      OLDEST message is dropped on overflow.
    """

    def __init__(
        self,
        max_size: int = 50,
        api_host: str = DEFAULT_API_HOST,
        request_timeout: float = 10.0,
        max_queue_size: int = MAX_QUEUE_SIZE,
    ) -> None:
        super().__init__(
            api_host=api_host, request_timeout=request_timeout, retry_limit=0
        )
        self._max_size = min(max(max_size, 1), MAX_BATCH_SIZE)
        self._max_queue_size = max(max_queue_size, 1)
        self._buffers: Dict[str, List[str]] = {name: [] for name in self._ENDPOINTS}
        self._flush_batch_size = self._max_size
        self._consecutive_failures = 0
        self._next_attempt_at = 0.0
        # Injection point for tests.
        self._clock: Callable[[], float] = _time_module.time

    def send(self, endpoint: str, json_message: str) -> None:
        """Buffer one JSON message; auto-flushes when the buffer is full."""
        self._check_endpoint(endpoint)
        buf = self._buffers[endpoint]
        buf.append(json_message)
        if len(buf) > self._max_queue_size:
            del buf[0 : len(buf) - self._max_queue_size]  # drop oldest
        if len(buf) >= self._max_size:
            self._flush_endpoint(endpoint)

    def flush(self) -> bool:
        """Attempt to drain all buffers.

        Returns True when every buffer is empty afterwards; False when
        messages remain queued (backoff window active or delivery failing).
        Raises CohorlyException when the server permanently rejects a batch
        (the rejected batch is dropped, the rest of the queue is kept).
        """
        drained = True
        for endpoint in self._ENDPOINTS:
            drained = self._flush_endpoint(endpoint) and drained
        return drained

    # -- internals ---------------------------------------------------------

    def _flush_endpoint(self, endpoint: str) -> bool:
        buf = self._buffers[endpoint]
        url = self._request_url(endpoint)
        while buf:
            if self._clock() < self._next_attempt_at:
                return False  # inside a backoff window; keep the queue
            if endpoint == "alias":
                batch_len = 1  # /alias takes a single object, not an array
                payload = buf[0]
            else:
                batch_len = min(len(buf), max(self._flush_batch_size, 1))
                payload = "[" + ",".join(buf[:batch_len]) + "]"
            response = self._post(url, payload)
            if response.ok:
                del buf[:batch_len]
                self._consecutive_failures = 0
                self._next_attempt_at = 0.0
                continue
            if response.retryable:
                self._register_failure(retry_after=response.retry_after)
                return False
            if response.status == 401:
                # Invalid token: keep the queue, back off at the max delay.
                self._register_failure(delay=MAX_RETRY_DELAY_SECONDS)
                return False
            if response.status == 413:
                if batch_len > 1:
                    # Halve the batch size (floor 1) and retry immediately.
                    self._flush_batch_size = max(batch_len // 2, 1)
                    continue
                # A single message is over the server body cap; it can never
                # succeed, so drop it rather than wedging the queue.
                del buf[:1]
                raise CohorlyException(
                    "message exceeds the server payload limit and was dropped"
                )
            # 400 (or another non-retryable client error): drop the batch.
            del buf[:batch_len]
            raise CohorlyException(
                "POST {} rejected batch (status={}): {}".format(
                    url, response.status, response.body
                )
            )
        return True

    def _register_failure(
        self,
        retry_after: Optional[float] = None,
        delay: Optional[float] = None,
    ) -> None:
        self._consecutive_failures += 1
        if delay is None:
            delay = _backoff_delay(
                self._consecutive_failures, retry_after, self._jitter
            )
        self._next_attempt_at = self._clock() + delay


class Cohorly:
    """Cohorly tracking client (mirrors the ``Mixpanel`` class).

    :param token: project token (from the Cohorly dashboard).
    :param api_host: base URL of the Cohorly server.
    :param consumer: message consumer; defaults to a synchronous
        :class:`Consumer` pointed at ``api_host``. Pass a
        :class:`BufferedConsumer` for batching.
    :param serializer: JSON encoder class used to serialize messages.
    :param flag_secret: project flag secret (ADR-0011). When set, flag
        definitions are pulled from ``GET /flags/local-evaluation`` and flags
        are evaluated in-process; without it every flag read is a request.
    :param flag_poll_interval_seconds: how long fetched flag definitions stay
        fresh (default 30). Refresh is lazy - no background thread is ever
        started; a flag call whose definitions are older than the interval
        refreshes them synchronously first.
    """

    def __init__(
        self,
        token: str,
        api_host: str = DEFAULT_API_HOST,
        consumer: Optional[Consumer] = None,
        serializer: Type[json.JSONEncoder] = DatetimeSerializer,
        flag_secret: Optional[str] = None,
        flag_poll_interval_seconds: float = DEFAULT_FLAG_POLL_INTERVAL_SECONDS,
        request_timeout: float = 10.0,
    ) -> None:
        self._token = token
        self._api_host = api_host.rstrip("/")
        self._consumer = consumer if consumer is not None else Consumer(api_host)
        self._serializer = serializer
        self._flag_secret = flag_secret
        self._flag_poll_interval = max(float(flag_poll_interval_seconds), 0.0)
        self._request_timeout = request_timeout
        self._flag_definitions: Optional[Dict[str, Dict[str, Any]]] = None
        self._flag_definitions_at = 0.0
        # Injection point for tests.
        self._clock: Callable[[], float] = _time_module.time

    # -- events ------------------------------------------------------------

    def track(
        self,
        distinct_id: str,
        event_name: str,
        properties: Optional[Dict[str, Any]] = None,
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Record an event.

        Default properties (``token``, ``distinct_id``, ``time`` in unix ms,
        ``$insert_id``, ``$lib``, ``$lib_version``) are stamped first; user
        ``properties`` merge over them, so a custom ``time`` or ``$insert_id``
        (for deduplication) may be supplied.
        """
        all_properties: Dict[str, Any] = {
            "token": self._token,
            "distinct_id": distinct_id,
            "time": _now_ms(),
            "$insert_id": uuid.uuid4().hex,
            "$lib": "python",
            "$lib_version": __version__,
        }
        if properties:
            all_properties.update(properties)
        event: Dict[str, Any] = {"event": event_name, "properties": all_properties}
        if meta:
            event.update(meta)
        self._consumer.send("events", json_dumps(event, cls=self._serializer))

    def import_data(
        self,
        distinct_id: str,
        event_name: str,
        timestamp: int,
        properties: Optional[Dict[str, Any]] = None,
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Record a historical event with an explicit timestamp.

        ``timestamp`` is unix **milliseconds** (Cohorly convention - note this
        differs from mixpanel-python's seconds). Uses the same ``/track``
        endpoint; Cohorly has no separate import endpoint or api_key.
        """
        props = dict(properties) if properties else {}
        props["time"] = int(timestamp)
        self.track(distinct_id, event_name, props, meta)

    def alias(self, alias_id: str, original: str) -> None:
        """Link ``alias_id`` to the ``original`` distinct_id."""
        record = {
            "alias": alias_id,
            "distinct_id": original,
            "token": self._token,
        }
        self._consumer.send("alias", json_dumps(record, cls=self._serializer))

    # -- people ------------------------------------------------------------

    def people_set(
        self,
        distinct_id: str,
        properties: Dict[str, Any],
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Set profile properties (overwrites existing values)."""
        self.people_update({"distinct_id": distinct_id, "$set": properties}, meta)

    def people_set_once(
        self,
        distinct_id: str,
        properties: Dict[str, Any],
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Set profile properties only if they are not already set."""
        self.people_update({"distinct_id": distinct_id, "$set_once": properties}, meta)

    def people_increment(
        self,
        distinct_id: str,
        properties: Dict[str, float],
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Increment numeric profile properties by the given amounts."""
        self.people_update({"distinct_id": distinct_id, "$add": properties}, meta)

    def people_unset(
        self,
        distinct_id: str,
        properties: List[str],
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Remove the named properties from a profile."""
        self.people_update({"distinct_id": distinct_id, "$unset": properties}, meta)

    def people_delete(
        self, distinct_id: str, meta: Optional[Dict[str, Any]] = None
    ) -> None:
        """Delete a profile entirely."""
        self.people_update({"distinct_id": distinct_id, "$delete": True}, meta)

    def people_update(
        self, message: Dict[str, Any], meta: Optional[Dict[str, Any]] = None
    ) -> None:
        """Send a raw engage operation (must include ``distinct_id``)."""
        record: Dict[str, Any] = {"token": self._token}
        record.update(message)
        if meta:
            record.update(meta)
        self._consumer.send("people", json_dumps(record, cls=self._serializer))

    # -- feature flags -----------------------------------------------------

    def _evaluate_flags(
        self, distinct_id: str, flag_keys: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """POST /flags/evaluate and return the ``flags`` map.

        Server-side semantics: there is no cache, every call is one request.
        ``flag_keys`` (when given) asks the server to evaluate only those keys.
        Propagates :class:`CohorlyException` on a failed request, like every
        other call path in this SDK - flags are read synchronously, so a
        failure is the caller's to handle (wrap the call if you want a
        fail-open default).
        """
        if not distinct_id:
            raise ValueError("distinct_id is required to evaluate feature flags")
        body: Dict[str, Any] = {"distinct_id": distinct_id, "token": self._token}
        if flag_keys is not None:
            body["flag_keys"] = list(flag_keys)
        payload = self._consumer.request(
            "flags", json_dumps(body, cls=self._serializer)
        )
        flags = payload.get("flags") if isinstance(payload, dict) else None
        return flags if isinstance(flags, dict) else {}

    # -- local evaluation (ADR-0011) ---------------------------------------

    def _fetch_flag_definitions(self) -> Optional[List[Dict[str, Any]]]:
        """GET /flags/local-evaluation. None on any failure (never raises)."""
        request = urllib.request.Request(
            self._api_host + LOCAL_EVALUATION_PATH,
            headers={"Authorization": "Bearer {}".format(self._flag_secret)},
            method="GET",
        )
        try:
            with urllib.request.urlopen(request, timeout=self._request_timeout) as raw:
                payload = json.loads(raw.read().decode("utf-8", "replace"))
        except Exception:
            return None
        flags = payload.get("flags") if isinstance(payload, dict) else None
        return flags if isinstance(flags, list) else None

    def _refresh_flag_definitions(self) -> None:
        """Refresh definitions when they are missing or older than the interval.

        Lazy by design: no thread is started, the refresh happens on the flag
        call that finds them stale. A failed refresh keeps the stale
        definitions (and resets the clock, so a broken endpoint is polled once
        per interval rather than on every call).
        """
        if not self._flag_secret:
            return
        now = self._clock()
        if (
            self._flag_definitions_at
            and now - self._flag_definitions_at < self._flag_poll_interval
        ):
            return
        self._flag_definitions_at = now
        flags = self._fetch_flag_definitions()
        if flags is None:
            return
        self._flag_definitions = {
            str(f.get("key")): f for f in flags if isinstance(f, dict) and f.get("key")
        }

    def _local_definition(self, key: str) -> Optional[Dict[str, Any]]:
        """The locally-evaluable definition for ``key``, else None."""
        self._refresh_flag_definitions()
        if not self._flag_definitions:
            return None
        definition = self._flag_definitions.get(key)
        if definition is None or not definition.get("localEvaluable"):
            return None
        return definition

    def _flag_result(self, key: str, distinct_id: str) -> Optional[Dict[str, Any]]:
        """One flag's evaluation - locally when possible, else remotely.

        None means "no value determined" (unknown flag).
        """
        definition = self._local_definition(key)
        if definition is not None:
            local = evaluate_flag_locally(definition, distinct_id)
            if local is not None:
                return local
        flag = self._evaluate_flags(distinct_id, [key]).get(key)
        return flag if isinstance(flag, dict) else None

    def _send_exposure(self, key: str, distinct_id: str, flag: Dict[str, Any]) -> None:
        variant = flag.get("variant")
        self.track(
            distinct_id,
            EXPOSURE_EVENT,
            {
                "$feature_flag": key,
                "$feature_flag_response": (
                    variant if variant is not None else bool(flag.get("enabled"))
                ),
            },
        )

    def _flag_result_with_exposure(
        self, key: str, distinct_id: str, send_exposure_event: bool
    ) -> Optional[Dict[str, Any]]:
        flag = self._flag_result(key, distinct_id)
        if send_exposure_event and flag is not None:
            self._send_exposure(key, distinct_id, flag)
        return flag

    # -- public flag API ---------------------------------------------------

    def is_feature_enabled(
        self, key: str, distinct_id: str, send_exposure_event: bool = False
    ) -> bool:
        """Whether the flag is enabled for this user. False for unknown flags.

        Raises CohorlyException if a remote evaluation request fails.
        """
        flag = self._flag_result_with_exposure(key, distinct_id, send_exposure_event)
        return bool(flag.get("enabled")) if flag else False

    def get_feature_flag(
        self, key: str, distinct_id: str, send_exposure_event: bool = False
    ) -> Any:
        """The flag's variant key when it has one, else its enabled boolean.

        False for unknown flags. Raises CohorlyException on request failure.
        """
        flag = self._flag_result_with_exposure(key, distinct_id, send_exposure_event)
        if flag is None:
            return False
        variant = flag.get("variant")
        return variant if variant is not None else bool(flag.get("enabled"))

    def get_feature_flag_payload(
        self, key: str, distinct_id: str, send_exposure_event: bool = False
    ) -> Any:
        """The matched variant's payload, or None when absent / flag unknown.

        Raises CohorlyException if a remote evaluation request fails.
        """
        flag = self._flag_result_with_exposure(key, distinct_id, send_exposure_event)
        return flag.get("payload") if flag else None

    def get_all_flags(self, distinct_id: str) -> Dict[str, Any]:
        """Every flag result for this user, keyed by flag key.

        With definitions loaded, locally-evaluable flags are computed
        in-process and the remainder (cohort-targeted flags) is fetched in a
        single ``/flags/evaluate`` call; if that call fails those keys are
        omitted rather than the whole read failing. Without definitions this
        is one remote call, and it raises CohorlyException on failure.
        """
        self._refresh_flag_definitions()
        if not self._flag_definitions:
            return self._evaluate_flags(distinct_id)

        out: Dict[str, Any] = {}
        remote_keys: List[str] = []
        for key, definition in self._flag_definitions.items():
            local = (
                evaluate_flag_locally(definition, distinct_id)
                if definition.get("localEvaluable")
                else None
            )
            if local is None:
                remote_keys.append(key)
            else:
                out[key] = local
        if remote_keys:
            try:
                out.update(self._evaluate_flags(distinct_id, remote_keys))
            except CohorlyException:
                pass
        return out
