"""Tests for lib.qoder_client: retry policy, idempotency, secret hygiene."""

import json

import httpx2
import pytest

from lib.qoder_client import (
    DEFAULT_SSE_MAX_EVENT_SIZE_BYTES,
    MANAGED_SESSION_NAMESPACE,
    MAX_SSE_EVENT_SIZE_BYTES,
    EventStream,
    QoderApiError,
    QoderClient,
)


def _client(handler, sleeps: list[float]) -> QoderClient:
    return QoderClient(
        "pat-secret-value",
        transport=httpx2.MockTransport(handler),
        sleep=sleeps.append,
    )


class _RecordingStream(httpx2.SyncByteStream):
    """Stream body that records whether the response owning it was closed."""

    def __init__(self, data: bytes):
        self._data = data
        self.closed = False

    def __iter__(self):
        yield self._data

    def close(self) -> None:
        self.closed = True


class _ChunkedStream(_RecordingStream):
    """将事件分块传输以覆盖未遇到换行时的 pending buffer 检查。"""

    def __iter__(self):
        for offset in range(0, len(self._data), 65536):
            yield self._data[offset : offset + 65536]


def _sse_body(text: str) -> bytes:
    data = json.dumps({"type": "agent.mcp_tool_result", "content": text}, ensure_ascii=False)
    return f"id: evt_large\ndata: {data}\n\n".encode()


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
def test_default_sse_limit_accepts_event_larger_than_one_mib(namespace):
    text = "x" * 1_542_606
    body = _ChunkedStream(_sse_body(text))
    seen = []

    def handler(request):
        seen.append(request.url.path)
        return httpx2.Response(200, stream=body, headers={"Content-Type": "text/event-stream"})

    with QoderClient(
        "pat_test", session_namespace=namespace, transport=httpx2.MockTransport(handler)
    ) as client:
        with client.stream_session_events("sess_test") as stream:
            events = list(stream)
    assert json.loads(events[0].data)["content"] == text
    assert body.closed
    assert seen == [f"/api/v1/{namespace}/sessions/sess_test/events/stream"]


@pytest.mark.parametrize(
    ("limit", "length", "allowed"),
    [
        (1024 * 1024, 1_542_606, False),
        (4 * 1024 * 1024, 3 * 1024 * 1024, True),
        (DEFAULT_SSE_MAX_EVENT_SIZE_BYTES, 9 * 1024 * 1024, False),
    ],
)
def test_custom_sse_limit_is_enforced_and_response_is_closed(limit, length, allowed):
    body = _ChunkedStream(_sse_body("x" * length))
    seen = []
    sleeps = []

    def handler(request):
        seen.append(request)
        return httpx2.Response(200, stream=body, headers={"Content-Type": "text/event-stream"})

    with QoderClient(
        "pat_test",
        sse_max_event_size_bytes=limit,
        transport=httpx2.MockTransport(handler),
        sleep=sleeps.append,
    ) as client:
        if allowed:
            with client.stream_session_events("sess_test") as stream:
                assert len(list(stream)) == 1
        else:
            with pytest.raises(httpx2.SSEError, match=f"{limit} byte limit"):
                with client.stream_session_events("sess_test") as stream:
                    list(stream)
    assert body.closed
    assert len(seen) == 1
    assert sleeps == []


@pytest.mark.parametrize(("length", "allowed"), [(250, True), (251, False)])
def test_sse_size_boundary_is_inclusive(length, allowed):
    body = _RecordingStream(b"data: " + b"x" * length + b"\n\n")
    response = httpx2.Response(
        200,
        stream=body,
        headers={"Content-Type": "text/event-stream"},
        request=httpx2.Request("GET", "https://api.qoder.com/fake"),
    )
    if allowed:
        with EventStream(response, max_event_size=256) as stream:
            assert [event.data for event in stream] == ["x" * length]
    else:
        with pytest.raises(httpx2.SSEError, match="256 byte limit"):
            with EventStream(response, max_event_size=256) as stream:
                list(stream)
    assert body.closed


@pytest.mark.parametrize("terminator", [b"", b"\n\n"])
def test_sse_limit_counts_utf8_bytes_in_pending_and_complete_lines(terminator):
    body = _RecordingStream(b"data: " + ("中" * 300).encode() + terminator)
    response = httpx2.Response(
        200,
        stream=body,
        headers={"Content-Type": "text/event-stream"},
        request=httpx2.Request("GET", "https://api.qoder.com/fake"),
    )
    with pytest.raises(httpx2.SSEError, match="512 byte limit"):
        with EventStream(response, max_event_size=512) as stream:
            list(stream)
    assert body.closed


def test_sse_limit_is_per_event_not_total_stream_size():
    body = _RecordingStream(_sse_body("x" * 200) * 3)
    response = httpx2.Response(
        200,
        stream=body,
        headers={"Content-Type": "text/event-stream"},
        request=httpx2.Request("GET", "https://api.qoder.com/fake"),
    )
    with EventStream(response, max_event_size=300) as stream:
        assert len(list(stream)) == 3
    assert body.closed


@pytest.mark.parametrize("limit", [1, MAX_SSE_EVENT_SIZE_BYTES])
def test_client_accepts_sse_limit_bounds(limit):
    QoderClient("pat_test", sse_max_event_size_bytes=limit)


@pytest.mark.parametrize(
    "limit", [None, 0, -1, MAX_SSE_EVENT_SIZE_BYTES + 1, True, False, 8.0, "8"]
)
def test_client_rejects_invalid_or_unbounded_sse_limit(limit):
    with pytest.raises(ValueError, match="sse_max_event_size_bytes"):
        QoderClient("pat_test", sse_max_event_size_bytes=limit)


def test_get_retries_503_then_succeeds():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx2.Response(503, text='{"error":{"type":"unavailable"}}')
        return httpx2.Response(200, json={"data": []})

    with _client(handler, sleeps) as client:
        result = client.list_templates(limit=1)
    assert result == {"data": []}
    assert len(calls) == 2
    assert sleeps == [1.0]


def test_post_retries_keep_one_idempotency_key():
    sleeps: list[float] = []
    keys: list[str | None] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        keys.append(request.headers.get("Idempotency-Key"))
        if len(keys) < 3:
            return httpx2.Response(429, text='{"error":{"type":"rate_limited"}}')
        return httpx2.Response(200, json={"id": "sess_1"})

    with _client(handler, sleeps) as client:
        client.create_session({"identity_id": "idn_1", "template_id": "tmpl_1"})
    assert len(keys) == 3
    assert keys[0] is not None
    assert keys[0] == keys[1] == keys[2]
    assert sleeps == [1.0, 2.0]


def _in_progress_response() -> httpx2.Response:
    return httpx2.Response(
        409,
        text=json.dumps(
            {"error": {"type": "conflict_error", "code": "idempotency_key_in_progress"}}
        ),
    )


def test_post_retries_idempotency_in_progress_on_slower_backoff():
    # The 409 means our own first attempt is still running upstream; the
    # replay must keep the key and wait longer than the standard backoff.
    sleeps: list[float] = []
    keys: list[str | None] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        keys.append(request.headers.get("Idempotency-Key"))
        if len(keys) < 3:
            return _in_progress_response()
        return httpx2.Response(200, json={"id": "sess_1"})

    with _client(handler, sleeps) as client:
        result = client.create_session({"identity_id": "idn_1", "template_id": "tmpl_1"})
    assert result == {"id": "sess_1"}
    assert len(keys) == 3
    assert keys[0] is not None
    assert keys[0] == keys[1] == keys[2]
    assert sleeps == [5.0, 10.0]


def test_idempotency_in_progress_exhaustion_raises_api_error():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        return _in_progress_response()

    with _client(handler, sleeps) as client:
        try:
            client.create_session({})
            raise AssertionError("expected QoderApiError")
        except QoderApiError as exc:
            assert exc.status_code == 409
            assert exc.error_type == "conflict_error"
            assert exc.error_code == "idempotency_key_in_progress"
    assert len(calls) == 4
    assert sleeps == [5.0, 10.0, 20.0]


def test_idempotency_in_progress_honors_retry_after():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx2.Response(
                409,
                text=json.dumps(
                    {"error": {"type": "conflict_error", "code": "idempotency_key_in_progress"}}
                ),
                headers={"Retry-After": "30"},
            )
        return httpx2.Response(200, json={"id": "sess_1"})

    with _client(handler, sleeps) as client:
        client.create_session({})
    assert sleeps == [30.0]


def test_other_409_still_fails_immediately():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        return httpx2.Response(
            409,
            text=json.dumps({"error": {"type": "conflict_error", "code": "turn_already_running"}}),
        )

    with _client(handler, sleeps) as client:
        try:
            client.send_session_events("sess_1", [{"type": "user.message"}])
            raise AssertionError("expected QoderApiError")
        except QoderApiError as exc:
            assert exc.status_code == 409
            assert exc.error_code == "turn_already_running"
    assert len(calls) == 1
    assert sleeps == []


def test_retry_exhaustion_raises_api_error():
    sleeps: list[float] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(503, text='{"error":{"type":"unavailable"}}')

    with _client(handler, sleeps) as client:
        try:
            client.list_templates()
            raise AssertionError("expected QoderApiError")
        except QoderApiError as exc:
            assert exc.status_code == 503
            assert exc.error_type == "unavailable"
    assert sleeps == [1.0, 2.0, 4.0]


def test_non_retryable_status_raises_immediately():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        return httpx2.Response(
            404,
            text=json.dumps({"error": {"type": "not_found_error", "code": "template_not_found"}}),
        )

    with _client(handler, sleeps) as client:
        try:
            client.get_template("tmpl_missing")
            raise AssertionError("expected QoderApiError")
        except QoderApiError as exc:
            assert exc.status_code == 404
            assert exc.error_type == "not_found_error"
            assert exc.error_code == "template_not_found"
    assert len(calls) == 1
    assert sleeps == []


def test_error_never_leaks_response_body():
    body = json.dumps(
        {
            "error": {
                "type": "authentication_error",
                "code": "authentication_required",
                "message": "invalid PAT pat-secret-value",
            }
        }
    )

    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(401, text=body)

    with _client(handler, []) as client:
        try:
            client.list_templates()
            raise AssertionError("expected QoderApiError")
        except QoderApiError as exc:
            assert "pat-secret-value" not in str(exc)
            assert exc.error_type == "authentication_error"


def test_stream_retry_closes_discarded_response():
    sleeps: list[float] = []
    failed_body = _RecordingStream(b'{"error":{"type":"unavailable"}}')
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx2.Response(503, stream=failed_body)
        return httpx2.Response(
            200, text="id: evt_1\ndata: {}\n\n", headers={"Content-Type": "text/event-stream"}
        )

    with _client(handler, sleeps) as client:
        with client.stream_session_events(
            "sess_1", event_deltas=["agent.message"]
        ) as resp:
            events = list(resp)
    assert [e.data for e in events] == ["{}"]
    assert failed_body.closed is True
    assert len(calls) == 2
    assert sleeps == [1.0]


def test_retry_after_header_wins_over_scheduled_backoff():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx2.Response(
                429, text='{"error":{"type":"rate_limited"}}', headers={"Retry-After": "7"}
            )
        return httpx2.Response(200, json={"data": []})

    with _client(handler, sleeps) as client:
        client.list_templates()
    assert sleeps == [7.0]


def test_retry_after_shorter_than_backoff_keeps_backoff():
    sleeps: list[float] = []
    calls: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx2.Response(
                429, text='{"error":{"type":"rate_limited"}}', headers={"Retry-After": "0.5"}
            )
        return httpx2.Response(200, json={"data": []})

    with _client(handler, sleeps) as client:
        client.list_templates()
    assert sleeps == [1.0]


def test_authorization_header_carries_pat():
    seen: list[str | None] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request.headers.get("Authorization"))
        return httpx2.Response(200, json={"data": []})

    with _client(handler, []) as client:
        client.list_templates()
    assert seen == ["Bearer pat-secret-value"]


def test_stream_sets_accept_and_last_event_id():
    seen: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(
            200, text="id: evt_1\ndata: {}\n\n", headers={"Content-Type": "text/event-stream"}
        )

    with _client(handler, []) as client:
        with client.stream_session_events(
            "sess_1", event_deltas=["agent.message"], last_event_id="evt_prev"
        ) as resp:
            events = list(resp)
    assert [e.id for e in events] == ["evt_1"]
    request = seen[0]
    assert request.headers["Accept"] == "text/event-stream"
    assert request.headers["Last-Event-ID"] == "evt_prev"
    assert "event_deltas%5B%5D=agent.message" in str(request.url)


def test_list_sessions_serializes_documented_filters():
    seen: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(200, json={"data": []})

    with _client(handler, []) as client:
        client.list_sessions(
            identity_ids="idn_1",
            template_id="tmpl_1",
            source_type="api",
            order="desc",
            limit=100,
            after_id="sess_prev",
        )
    url = str(seen[0].url)
    assert url.startswith("https://api.qoder.com/api/v1/forward/sessions?")
    assert "identity_ids=idn_1" in url
    assert "template_id=tmpl_1" in url
    assert "source_type=api" in url
    assert "order=desc" in url
    assert "limit=100" in url
    assert "after_id=sess_prev" in url


def test_list_sessions_omits_unset_filters():
    seen: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(200, json={"data": []})

    with _client(handler, []) as client:
        client.list_sessions(identity_ids="idn_1")
    url = str(seen[0].url)
    assert "identity_ids=idn_1" in url
    assert "template_id" not in url
    assert "after_id" not in url


def test_list_events_serializes_type_order_and_cursor():
    seen: list[httpx2.Request] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request)
        return httpx2.Response(200, json={"data": []})

    with _client(handler, []) as client:
        client.list_events("sess_1", event_type="session.status_idle", limit=100)
        client.list_events("sess_1", order="desc", limit=1, after_id="evt_prev")
    count_url = str(seen[0].url)
    assert count_url.startswith("https://api.qoder.com/api/v1/forward/sessions/sess_1/events?")
    assert "type=session.status_idle" in count_url
    assert "limit=100" in count_url
    seed_url = str(seen[1].url)
    assert "order=desc" in seed_url
    assert "limit=1" in seed_url
    assert "after_id=evt_prev" in seed_url
    assert "type=" not in seed_url


def _managed_client(handler) -> QoderClient:
    return QoderClient(
        "pat-secret-value",
        session_namespace=MANAGED_SESSION_NAMESPACE,
        transport=httpx2.MockTransport(handler),
        sleep=lambda _delay: None,
    )


def test_managed_namespace_addresses_cloud_sessions():
    # Managed and Forward expose the same session endpoints under sibling
    # namespaces, so one set of methods serves both: only the segment moves.
    seen: list[str] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request.url.path)
        if request.url.path.endswith("/events/stream"):
            return httpx2.Response(
                200,
                text="id: evt_1\ndata: {}\n\n",
                headers={"Content-Type": "text/event-stream"},
            )
        return httpx2.Response(200, json={"data": []})

    with _managed_client(handler) as client:
        client.create_session({"agent": {"id": "agt_1", "type": "agent"}})
        client.get_session("sess_1")
        client.send_session_events("sess_1", [{"type": "user.message"}])
        client.list_events("sess_1", limit=1)
        with client.stream_session_events("sess_1") as resp:
            list(resp)
        client.cancel_session("sess_1")
        client.archive_session("sess_1")
    assert seen == [
        "/api/v1/cloud/sessions",
        "/api/v1/cloud/sessions/sess_1",
        "/api/v1/cloud/sessions/sess_1/events",
        "/api/v1/cloud/sessions/sess_1/events",
        "/api/v1/cloud/sessions/sess_1/events/stream",
        "/api/v1/cloud/sessions/sess_1/cancel",
        "/api/v1/cloud/sessions/sess_1/archive",
    ]


def test_managed_namespace_keeps_identities_and_templates_on_forward():
    # Identities and templates are Forward-only concepts, and the session
    # listing carries Forward-only filters: a Managed client still reaches
    # all three through the forward namespace.
    seen: list[str] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(request.url.path)
        return httpx2.Response(200, json={"data": []})

    with _managed_client(handler) as client:
        client.list_identities(limit=1)
        client.list_templates()
        client.list_sessions(identity_ids="idn_1")
    assert seen == [
        "/api/v1/forward/identities",
        "/api/v1/forward/templates",
        "/api/v1/forward/sessions",
    ]


def test_unknown_session_namespace_rejected():
    # The URL segment is "cloud", not "managed": the mode name is not the
    # namespace name, so a wrong value must fail at construction instead of
    # producing 404s at every call site.
    try:
        QoderClient("pat-secret-value", session_namespace="managed")
        raise AssertionError("expected ValueError")
    except ValueError as exc:
        assert "managed" in str(exc)
