"""Shared fakes and SSE fixtures for bridge tests. No dify_plugin imports."""

import json
from typing import TYPE_CHECKING, Any

import httpx2

from lib.qoder_client import QoderApiError

if TYPE_CHECKING:
    from collections.abc import Callable

# Fixture frames follow the shapes documented in
# qoder-cloud-agent-docs/cloud-agents/events-stream.md and
# qoder-cloud-agent-docs/cloud-agents/api/forward/sessions/stream-events.md.

HEARTBEAT = [": heartbeat", ""]


def event_start(event_id: str, event_type: str = "agent.message") -> list[str]:
    data = json.dumps({"event": {"id": event_id, "type": event_type}, "type": "event_start"})
    return [f"id: {event_id}", "event: event_start", f"data: {data}", ""]


def event_delta(event_id: str, text: str) -> list[str]:
    data = json.dumps(
        {
            "delta": {
                "content": {"text": text, "type": "text"},
                "index": 0,
                "type": "content_delta",
            },
            "event_id": event_id,
            "type": "event_delta",
        }
    )
    return [f"id: {event_id}", "event: event_delta", f"data: {data}", ""]


def buffered_message(event_id: str, text: str) -> list[str]:
    data = json.dumps(
        {
            "id": event_id,
            "type": "agent.message",
            "session_id": "sess_test",
            "content": [{"type": "text", "text": text}],
            "processed_at": "2026-06-22T11:00:03Z",
        }
    )
    return [f"id: {event_id}", "event: agent.message", f"data: {data}", ""]


def span_model_request_end(event_id: str, credits: float) -> list[str]:
    data = json.dumps(
        {
            "id": event_id,
            "type": "span.model_request_end",
            "is_error": False,
            "model_request_start_id": "evt_start",
            "model_usage": {"credits": credits},
            "processed_at": "2026-06-22T11:00:01Z",
        }
    )
    return [f"id: {event_id}", "event: span.model_request_end", f"data: {data}", ""]


def tool_use(event_id: str, name: str, permission: str) -> list[str]:
    data = json.dumps(
        {
            "id": event_id,
            "type": "agent.tool_use",
            "name": name,
            "input": {"command": "ls"},
            "evaluated_permission": permission,
            "processed_at": "2026-06-22T11:00:02Z",
        }
    )
    return [f"id: {event_id}", "event: agent.tool_use", f"data: {data}", ""]


def custom_tool_use(event_id: str, name: str) -> list[str]:
    data = json.dumps(
        {
            "id": event_id,
            "type": "agent.custom_tool_use",
            "name": name,
            "input": {"query": "weather"},
            "processed_at": "2026-06-22T11:00:02Z",
        }
    )
    return [f"id: {event_id}", "event: agent.custom_tool_use", f"data: {data}", ""]


def status(
    event_type: str,
    stop_reason: dict | None = None,
    event_id: str = "evt_status",
) -> list[str]:
    data: dict = {"id": event_id, "type": event_type}
    if stop_reason is not None:
        data["stop_reason"] = stop_reason
    return [f"id: {event_id}", "event: " + event_type, f"data: {json.dumps(data)}", ""]


def event_record(
    event_id: str, event_type: str, stop_reason: dict | None = None
) -> dict:
    """A listing-style event record, as GET .../events returns it."""
    record: dict = {"id": event_id, "type": event_type}
    if stop_reason is not None:
        record["stop_reason"] = stop_reason
    return record


STATUS_RUNNING = status("session.status_running")
STATUS_IDLE = status("session.status_idle", {"type": "end_turn"})
# Mid-turn pause: the session waits on pending tool actions and resumes the
# same turn afterwards; must not be treated as a terminal.
STATUS_IDLE_REQUIRES_ACTION = status(
    "session.status_idle",
    {"type": "requires_action", "event_ids": ["evt_tool1"]},
    "evt_pause",
)
STATUS_TERMINATED = status("session.status_terminated")


class _LineStream(httpx2.SyncByteStream):
    """SSE wire lines as a byte stream, optionally dropping the connection."""

    def __init__(self, lines: list[str], exc: Exception | None):
        self._body = "\n".join(lines) + "\n"
        self._exc = exc

    def __iter__(self):
        yield self._body.encode()
        if self._exc is not None:
            raise self._exc


class FakeStream:
    """Context-manager stand-in for an EventStream of ServerSentEvent values."""

    def __init__(self, lines: list[str], exc: Exception | None = None):
        response = httpx2.Response(
            200,
            headers={"Content-Type": "text/event-stream"},
            stream=_LineStream(lines, exc),
            request=httpx2.Request("GET", "https://api.qoder.com/fake"),
        )
        self._events = httpx2.EventSource(response)

    def __enter__(self) -> "FakeStream":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def __iter__(self):
        return iter(self._events)


class FakeClient:
    """Scripted stand-in for QoderClient covering the bridge surface."""

    def __init__(self, streams: list[FakeStream | Exception]):
        self._streams = list(streams)
        # Which namespace the real client would address. prepare_session
        # checks it against the target, so tests that mix modes on purpose
        # override it.
        self.session_namespace = "forward"
        self.create_bodies: list[dict] = []
        self.sent_events: list[tuple[str, list[dict]]] = []
        self.stream_calls: list[dict[str, Any]] = []
        self.cancelled_sessions: list[str] = []
        self.archived_sessions: list[str] = []
        self.send_error: Exception | Callable[[], Exception] | None = None
        self.identities_listing: dict = {"data": []}
        self.created_identities: list[dict] = []
        self.create_identity_error: Exception | None = None
        self.session_pages: list[dict] = []
        self.sessions_listing_queries: list[dict] = []
        self.latest_event_id: str | None = None
        self.events_pages: list[dict] = []
        self.list_events_error: Exception | None = None
        self.events_listing_queries: list[tuple[str, dict]] = []
        self.identities_queries: list[dict] = []
        # Teardown error injection: the bridge catches and logs a failed
        # cancel or archive, so tests need a way to make one fail.
        self.cancel_error: Exception | None = None
        self.archive_error: Exception | None = None
        # Sessions visible to GET lookup: created ones register themselves;
        # pre-existing ones are scripted by tests. A lookup miss raises 404.
        self.known_sessions: dict[str, dict] = {}
        self.get_session_error: Exception | Callable[[str], Exception | None] | None = None
        self.session_lookups: list[str] = []

    def __enter__(self) -> "FakeClient":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def create_session(self, body: dict) -> dict:
        self.create_bodies.append(body)
        session = {
            "id": "sess_test",
            "status": "idle",
            "metadata": dict(body.get("metadata", {})),
        }
        self.known_sessions["sess_test"] = session
        return session

    def get_session(self, session_id: str) -> dict:
        self.session_lookups.append(session_id)
        if self.get_session_error is not None:
            error = (
                self.get_session_error(session_id)
                if callable(self.get_session_error)
                else self.get_session_error
            )
            if error is not None:
                raise error
        if session_id in self.known_sessions:
            return self.known_sessions[session_id]
        raise QoderApiError(404, "not_found_error", "session_not_found")

    def list_sessions(
        self,
        *,
        identity_ids: str | None = None,
        template_id: str | None = None,
        source_type: str | None = None,
        order: str | None = None,
        limit: int | None = None,
        after_id: str | None = None,
    ) -> dict:
        self.sessions_listing_queries.append(
            {
                "identity_ids": identity_ids,
                "template_id": template_id,
                "source_type": source_type,
                "order": order,
                "limit": limit,
                "after_id": after_id,
            }
        )
        if len(self.session_pages) > 0:
            return self.session_pages.pop(0)
        return {"data": [], "has_more": False}

    def list_events(
        self,
        session_id: str,
        *,
        event_type: str | None = None,
        order: str | None = None,
        limit: int | None = None,
        after_id: str | None = None,
    ) -> dict:
        self.events_listing_queries.append(
            (
                session_id,
                {"type": event_type, "order": order, "limit": limit, "after_id": after_id},
            )
        )
        if len(self.events_pages) > 0:
            return self.events_pages.pop(0)
        if self.list_events_error is not None:
            raise self.list_events_error
        if order == "desc" and limit == 1:
            if self.latest_event_id is not None:
                return {"data": [{"id": self.latest_event_id, "type": "user.message"}]}
            return {"data": [], "has_more": False}
        return {"data": [], "has_more": False}

    def send_session_events(self, session_id: str, events: list[dict]) -> dict:
        if self.send_error is not None:
            error = self.send_error() if callable(self.send_error) else self.send_error
            if error is not None:
                raise error
        self.sent_events.append((session_id, events))
        return {"data": events}

    def stream_session_events(
        self,
        session_id: str,
        *,
        event_deltas: list[str] | None = None,
        last_event_id: str | None = None,
        **query: Any,
    ) -> FakeStream:
        self.stream_calls.append(
            {
                "session_id": session_id,
                "event_deltas": event_deltas,
                "last_event_id": last_event_id,
                "query": query,
            }
        )
        spec = self._streams.pop(0)
        if isinstance(spec, Exception):
            raise spec
        return spec

    def cancel_session(self, session_id: str) -> dict:
        self.cancelled_sessions.append(session_id)
        if self.cancel_error is not None:
            raise self.cancel_error
        return {}

    def archive_session(self, session_id: str) -> dict:
        self.archived_sessions.append(session_id)
        if self.archive_error is not None:
            raise self.archive_error
        return {}

    def list_identities(self, **query: Any) -> dict:
        self.identities_queries.append(query)
        return self.identities_listing

    def create_identity(self, body: dict) -> dict:
        if self.create_identity_error is not None:
            raise self.create_identity_error
        self.created_identities.append(body)
        return {"id": "idn_new", "external_id": body["external_id"]}


def disconnect_after(lines: list[str]) -> FakeStream:
    """A stream that yields the given frames, then drops the connection."""
    return FakeStream(lines, exc=httpx2.ReadError("connection reset"))
