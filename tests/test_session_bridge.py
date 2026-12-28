"""Tests for lib.session_bridge: session picking, event handling, turn lifecycle."""

import itertools
import json
import logging
from types import SimpleNamespace

import attrs
import httpx2
import pytest

from lib import session_bridge
from lib.qoder_client import QoderApiError, QoderClient
from tests.fakes import (
    HEARTBEAT,
    STATUS_IDLE,
    STATUS_IDLE_REQUIRES_ACTION,
    STATUS_RUNNING,
    STATUS_TERMINATED,
    FakeClient,
    FakeStream,
    buffered_message,
    custom_tool_use,
    disconnect_after,
    event_delta,
    event_record,
    event_start,
    span_model_request_end,
    status,
    tool_use,
)

# The default target for tests about session picking: that logic is shared by
# both modes, so it is exercised through Forward and the Managed-specific
# tests cover what actually differs — the create body and the namespace.
_FORWARD_TARGET = session_bridge.ForwardTarget(
    identity_id="idn_1", template_id="tmpl_1"
)


def note_labels(events: list[object]) -> list[str]:
    return [
        e.label for e in events if isinstance(e, session_bridge.ProgressNote)
    ]


def register_session(
    client: FakeClient,
    session_id: str = "sess_test",
    *,
    keyed: bool = False,
    status: str = "idle",
    archived_at: str | None = None,
) -> None:
    """Script a pre-existing session visible to GET lookup."""
    metadata: dict = {"created_by": "dify-plugin:qca"}
    if keyed:
        metadata["dify_session_key"] = "conv-abc"
    client.known_sessions[session_id] = {
        "id": session_id,
        "status": status,
        "metadata": metadata,
        "archived_at": archived_at,
    }


def _full_turn_lines() -> list[str]:
    return (
        STATUS_RUNNING
        + HEARTBEAT
        + event_start("evt_msg1")
        + event_delta("evt_msg1", "Hello")
        + event_delta("evt_msg1", " world")
        + buffered_message("evt_msg1", "Hello world")
        + span_model_request_end("evt_span1", 0.42)
        + event_start("evt_msg2")
        + event_delta("evt_msg2", "Done.")
        + buffered_message("evt_msg2", "Done.")
        + span_model_request_end("evt_span2", 0.83)
        + STATUS_IDLE
    )


# --- prepare_session ---------------------------------------------------


def test_prepare_session_creates_keyed_fresh_without_cache():
    client = FakeClient(streams=[])
    prepared = session_bridge.prepare_session(
        client,
        target=_FORWARD_TARGET,
        session_title="bridge turn",
        session_key="conv-abc",
    )
    assert prepared.session_id == "sess_test"
    assert prepared.origin == "created"
    assert prepared.seed_event_id is None
    assert client.create_bodies[0] == {
        "identity_id": "idn_1",
        "template_id": "tmpl_1",
        "metadata": {
            "created_by": "dify-plugin:qca",
            "dify_session_key": "conv-abc",
        },
        "title": "bridge turn",
    }


def test_prepare_session_creates_unkeyed_without_session_key():
    client = FakeClient(streams=[])
    prepared = session_bridge.prepare_session(
        client, target=_FORWARD_TARGET
    )
    assert prepared.origin == "created"
    # Pure workflows carry no conversation id: the session stays untracked.
    assert "dify_session_key" not in client.create_bodies[0]["metadata"]
    # 未绑定 Dify 会话的新建请求只包含公开创建标记。
    assert client.create_bodies[0]["metadata"] == {"created_by": "dify-plugin:qca"}


@pytest.mark.parametrize("session_key", [None, "conv-test"])
@pytest.mark.parametrize("target", [
    _FORWARD_TARGET,
    session_bridge.ManagedTarget(agent_id="agt_1", environment_id="env_1"),
])
def test_new_session_metadata_has_no_business_source(target, session_key):
    client = FakeClient(streams=[])
    client.session_namespace = target.session_namespace
    session_bridge.prepare_session(client, target=target, session_key=session_key)
    expected = {"created_by": "dify-plugin:qca"}
    if session_key:
        expected["dify_session_key"] = session_key
    assert client.create_bodies[0]["metadata"] == expected


def test_prepare_session_reuses_cached_with_cursor():
    client = FakeClient(streams=[])
    register_session(client, "sess_persistent", keyed=True)
    # 续接已有会话不清除或重写调用方的历史元数据。
    client.known_sessions["sess_persistent"]["metadata"]["source"] = "existing-client"
    original_metadata = dict(client.known_sessions["sess_persistent"]["metadata"])
    prepared = session_bridge.prepare_session(
        client,
        target=_FORWARD_TARGET,
        session_key="conv-abc",
        resume_session_id="sess_persistent",
        resume_cursor="evt_seed",
    )
    assert prepared == session_bridge.PreparedSession(
        session_id="sess_persistent", origin="reused", seed_event_id="evt_seed"
    )
    # No creation and no events listing: the cursor comes from the cache.
    assert client.create_bodies == []
    assert client.events_listing_queries == []
    assert client.session_lookups == ["sess_persistent"]
    assert client.known_sessions["sess_persistent"]["metadata"] == original_metadata


def test_prepare_session_bare_cache_seeds_from_events_listing():
    # Caches written before cursors carry the bare session id; the seed
    # falls back to the newest event id.
    client = FakeClient(streams=[])
    register_session(client, "sess_persistent", keyed=True)
    client.latest_event_id = "evt_latest"
    prepared = session_bridge.prepare_session(
        client,
        target=_FORWARD_TARGET,
        resume_session_id="sess_persistent",
    )
    assert prepared.seed_event_id == "evt_latest"
    assert client.events_listing_queries == [
        ("sess_persistent", {"type": None, "order": "desc", "limit": 1, "after_id": None}),
    ]


def test_prepare_session_missing_cached_creates_fresh_keyed():
    client = FakeClient(streams=[])
    prepared = session_bridge.prepare_session(
        client,
        target=_FORWARD_TARGET,
        session_key="conv-abc",
        resume_session_id="sess_gone",
    )
    assert prepared.origin == "gone_fallback"
    assert prepared.session_id == "sess_test"
    assert client.create_bodies[0]["metadata"]["dify_session_key"] == "conv-abc"


def test_prepare_session_archived_status_creates_fresh_keyed():
    client = FakeClient(streams=[])
    register_session(client, "sess_archived", keyed=True, status="archived")
    prepared = session_bridge.prepare_session(
        client,
        target=_FORWARD_TARGET,
        session_key="conv-abc",
        resume_session_id="sess_archived",
        resume_cursor="evt_seed",
    )
    assert prepared.origin == "gone_fallback"
    assert len(client.create_bodies) == 1


def test_prepare_session_archived_at_timestamp_creates_fresh_keyed():
    # The documented marker for an archived session: status stays idle
    # while archived_at carries a timestamp. Reusing such a session would
    # fail the turn at send time with a 409 session_archived.
    client = FakeClient(streams=[])
    register_session(
        client,
        "sess_archived",
        keyed=True,
        archived_at="2026-09-04T10:00:00Z",
    )
    prepared = session_bridge.prepare_session(
        client,
        target=_FORWARD_TARGET,
        session_key="conv-abc",
        resume_session_id="sess_archived",
        resume_cursor="evt_seed",
    )
    assert prepared.origin == "gone_fallback"
    assert len(client.create_bodies) == 1


def test_prepare_session_busy_status_raises_turn_already_running():
    # Another turn owns the session: concurrent turns on one conversation
    # are exceptional, so fail cleanly instead of substituting a session
    # the caller cannot tail.
    client = FakeClient(streams=[])
    register_session(client, "sess_persistent", keyed=True, status="busy")
    with pytest.raises(session_bridge.TurnAlreadyRunningError):
        session_bridge.prepare_session(
            client,
            target=_FORWARD_TARGET,
            session_key="conv-abc",
            resume_session_id="sess_persistent",
            resume_cursor="evt_old",
        )
    # Nothing was created; the busy session is left alone.
    assert client.create_bodies == []


def test_prepare_session_running_status_counts_busy():
    # The documented busy value plus running; both mean another turn
    # owns the session.
    client = FakeClient(streams=[])
    register_session(client, "sess_persistent", keyed=True, status="running")
    with pytest.raises(session_bridge.TurnAlreadyRunningError):
        session_bridge.prepare_session(
            client,
            target=_FORWARD_TARGET,
            resume_session_id="sess_persistent",
        )


def test_prepare_session_rescheduling_status_counts_busy():
    # The server is retrying a recoverable model error, so the current
    # turn has not ended and still owns the session.
    client = FakeClient(streams=[])
    register_session(client, "sess_persistent", keyed=True, status="rescheduling")
    with pytest.raises(session_bridge.SessionBusyError) as excinfo:
        session_bridge.prepare_session(
            client,
            target=_FORWARD_TARGET,
            resume_session_id="sess_persistent",
        )
    assert client.create_bodies == []
    # Detected locally from the session record, so the error names the status
    # seen and does not pose as an upstream answer that never came.
    assert "rescheduling" in str(excinfo.value)
    assert "qoder api error" not in str(excinfo.value)
    # Still catchable as the conflict it reports.
    assert isinstance(excinfo.value, session_bridge.TurnAlreadyRunningError)


def managed_client() -> FakeClient:
    """A FakeClient standing in for one built against the Managed namespace."""
    client = FakeClient(streams=[])
    client.session_namespace = "cloud"
    return client


def test_prepare_session_managed_body_carries_agent_and_byoc():
    # Managed binds the agent plus its BYOC wiring per session, where Forward
    # would have all of it fixed on the template.
    client = managed_client()
    prepared = session_bridge.prepare_session(
        client,
        target=session_bridge.ManagedTarget(
            agent_id="agt_1",
            environment_id="env_1",
            tunnel_id="tnl_1",
            vault_ids=("vault_1", "vault_2"),
            environment_variables=(("AUTHD_TOKEN_PRO", "sk-1"), ("REGION", "cn")),
        ),
        session_title="bridge turn",
        session_key="conv-abc",
    )
    assert prepared.origin == "created"
    assert client.create_bodies[0] == {
        "agent": {"id": "agt_1", "type": "agent"},
        "environment_id": "env_1",
        "tunnel_id": "tnl_1",
        # A list, not the id-keyed map a Forward template takes: the same
        # wire shape the API answers with.
        "vault_ids": ["vault_1", "vault_2"],
        # Rebuilt into a map from the ordered pairs the target holds; this
        # is what actually reaches the sandbox shell.
        "environment_variables": {"AUTHD_TOKEN_PRO": "sk-1", "REGION": "cn"},
        "metadata": {
            "created_by": "dify-plugin:qca",
            "dify_session_key": "conv-abc",
        },
        "title": "bridge turn",
    }


def test_prepare_session_managed_body_omits_absent_tunnel_and_vaults():
    # No tunnel means no internal-network access is needed, no vault means
    # no MCP server needs credentials, and no env vars means the skill reads
    # nothing from the environment; every one of these keys must be absent
    # rather than null or empty.
    client = managed_client()
    session_bridge.prepare_session(
        client,
        target=session_bridge.ManagedTarget(agent_id="agt_1", environment_id="env_1"),
    )
    assert "tunnel_id" not in client.create_bodies[0]
    assert "vault_ids" not in client.create_bodies[0]
    assert "environment_variables" not in client.create_bodies[0]
    assert "identity_id" not in client.create_bodies[0]
    assert "template_id" not in client.create_bodies[0]


def test_prepare_session_managed_reuses_cached_session():
    # Reuse, status checks and cursor seeding are namespace-independent: the
    # Managed path goes through the exact same logic.
    client = managed_client()
    register_session(client, "sess_persistent", keyed=True)
    prepared = session_bridge.prepare_session(
        client,
        target=session_bridge.ManagedTarget(agent_id="agt_1", environment_id="env_1"),
        session_key="conv-abc",
        resume_session_id="sess_persistent",
        resume_cursor="evt_seed",
    )
    assert prepared == session_bridge.PreparedSession(
        session_id="sess_persistent", origin="reused", seed_event_id="evt_seed"
    )
    assert client.create_bodies == []


def test_prepare_session_rejects_client_target_mode_mismatch():
    # Session ids look the same in both modes, so a mismatched pair cannot be
    # detected later: it has to fail here instead of 404-ing per call.
    client = FakeClient(streams=[])
    with pytest.raises(ValueError, match="forward"):
        session_bridge.prepare_session(
            client,
            target=session_bridge.ManagedTarget(
                agent_id="agt_1", environment_id="env_1"
            ),
        )
    assert client.create_bodies == []


def test_prepare_session_lookup_error_translates():
    client = FakeClient(streams=[])
    client.get_session_error = QoderApiError(500, "api_error", None)
    with pytest.raises(session_bridge.BridgeServerError):
        session_bridge.prepare_session(
            client,
            target=_FORWARD_TARGET,
            resume_session_id="sess_persistent",
        )


def test_parse_resume_cache():
    assert session_bridge.parse_resume_cache("sess_a evt_b") == ("sess_a", "evt_b")
    assert session_bridge.parse_resume_cache("sess_a") == ("sess_a", None)
    assert session_bridge.parse_resume_cache("  ") == (None, None)
    assert session_bridge.parse_resume_cache(None) == (None, None)


# --- run_turn ------------------------------------------------------------


def test_run_turn_streams_deltas_accumulates_credits_and_archives():
    client = FakeClient(streams=[FakeStream(_full_turn_lines())])
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    deltas = [e for e in events if isinstance(e, session_bridge.AssistantDelta)]
    assert [d.text for d in deltas] == ["Hello", " world", "Done."]
    # Every upstream frame rides along verbatim, first to last; heartbeat
    # comments are not events and stay out.
    upstream = [e for e in events if isinstance(e, session_bridge.UpstreamEvent)]
    assert upstream[0].event == "session.status_running"
    assert upstream[-1].event == "session.status_idle"
    assert not [u for u in upstream if u.event == ""]
    assert upstream[-1].id == "evt_status"
    assert '"type": "session.status_idle"' in upstream[-1].data
    outcomes = [e for e in events if isinstance(e, session_bridge.TurnOutcome)]
    assert len(outcomes) == 1
    outcome = outcomes[0]
    assert outcome.status == "idle"
    assert outcome.message == "Done."  # buffered agent.message is authoritative
    assert outcome.message_event_id == "evt_msg2"
    assert outcome.credits == pytest.approx(1.25)
    # An untracked turn still carries a resume value: the ephemeral
    # session's id plus its last frame; the session node treats it as
    # gone on the next turn.
    assert outcome.cache_session_id is None
    assert outcome.cache_raw == "sess_test evt_status"
    assert client.sent_events[0][1][0]["type"] == "user.message"
    assert client.stream_calls[0]["event_deltas"] == ["agent.message"]
    assert client.stream_calls[0]["last_event_id"] is None
    assert client.archived_sessions == ["sess_test"]
    assert client.cancelled_sessions == []


def test_run_turn_keyed_session_stays_idle_and_caches_new_cursor():
    client = FakeClient(streams=[FakeStream(_full_turn_lines())])
    register_session(client, keyed=True)
    events = list(
        session_bridge.run_turn(
            client, session_id="sess_test", prompt_text="hi", seed_event_id="evt_seed"
        )
    )
    # The stream cursor is seeded from the prepared value.
    assert client.stream_calls[0]["last_event_id"] == "evt_seed"
    # The persistent session stays idle for the next turn.
    assert client.archived_sessions == []
    assert client.cancelled_sessions == []
    outcome = next(e for e in events if isinstance(e, session_bridge.TurnOutcome))
    assert outcome.cache_session_id == "sess_test"
    # The cache carries the positionally-last consumed frame id.
    assert outcome.cache_raw == "sess_test evt_status"


def test_run_turn_cancellation_cancels_the_turn_and_keeps_persistent_session():
    client = FakeClient(streams=[FakeStream(_full_turn_lines())])
    register_session(client, keyed=True)
    turn = session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    # Cancel mid-stream, right after the first assistant delta.
    for event in turn:
        if isinstance(event, session_bridge.AssistantDelta):
            break
    turn.close()
    assert client.cancelled_sessions == ["sess_test"]
    # The persistent session stays idle so the conversation can resume.
    assert client.archived_sessions == []


def test_run_turn_cancellation_archives_ephemeral_session():
    client = FakeClient(streams=[FakeStream(_full_turn_lines())])
    register_session(client)
    turn = session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    for event in turn:
        if isinstance(event, session_bridge.AssistantDelta):
            break
    turn.close()
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_teardown_failure_is_logged_and_does_not_mask_the_run(caplog):
    # Teardown runs from a finally while the generator is closing, so it
    # cannot yield a note into the node log. A failure leaves the session
    # running or unarchived and is invisible every other way, so it goes to
    # the plugin log — and stays out of the run's own outcome.
    client = FakeClient(streams=[FakeStream(_full_turn_lines())])
    client.cancel_error = QoderApiError(500, "api_error", "boom")
    client.archive_error = QoderApiError(500, "api_error", "boom")
    register_session(client)
    turn = session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    with caplog.at_level(logging.WARNING, logger="lib.session_bridge"):
        for event in turn:
            if isinstance(event, session_bridge.AssistantDelta):
                break
        turn.close()
    assert "could not cancel session sess_test" in caplog.text
    assert "could not archive session sess_test" in caplog.text
    # Both were attempted.
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_missing_session_is_a_clean_error():
    client = FakeClient(streams=[])
    with pytest.raises(session_bridge.BridgeNotFoundError):
        list(session_bridge.run_turn(client, session_id="sess_gone", prompt_text="hi"))
    # Nothing was sent and nothing was torn down on the missing session.
    assert client.sent_events == []
    assert client.cancelled_sessions == []
    assert client.archived_sessions == []


def test_run_turn_404_names_the_namespace_searched():
    # Both modes issue ids of the same shape, so a mode set wrong on the
    # node reads exactly like a deleted session. The message has to name the
    # namespace searched, or the node configuration is not what gets checked
    # first.
    client = managed_client()
    with pytest.raises(session_bridge.SessionNotFoundError) as excinfo:
        list(session_bridge.run_turn(client, session_id="sess_gone", prompt_text="hi"))
    message = str(excinfo.value)
    assert "sess_gone" in message
    assert "cloud" in message
    assert "Session mode" in message
    # Upstream facts stay on the exception as they came back.
    assert excinfo.value.status_code == 404
    assert excinfo.value.error_code == "session_not_found"
    # Still catchable as the 404 it reports.
    assert isinstance(excinfo.value, session_bridge.BridgeNotFoundError)


def test_start_turn_posts_the_user_message_and_leaves_the_session_running():
    # The fire-and-forget half of run_turn: the message is posted so the
    # agent runs the turn server-side, and nothing else happens — no stream
    # is opened and the session is neither cancelled nor archived, so the
    # caller can poll it later.
    client = FakeClient(streams=[])
    register_session(client)
    result = session_bridge.start_turn(
        client, session_id="sess_test", prompt_text="analyze this pcap"
    )
    assert result is None
    assert client.sent_events == [
        (
            "sess_test",
            [
                {
                    "type": "user.message",
                    "content": [{"type": "text", "text": "analyze this pcap"}],
                }
            ],
        )
    ]
    assert client.stream_calls == []
    assert client.cancelled_sessions == []
    assert client.archived_sessions == []


def test_start_turn_posts_multimodal_content_blocks_verbatim():
    client = FakeClient(streams=[])
    register_session(client)
    content = [
        {"type": "text", "text": "describe"},
        {"type": "image", "source": {"type": "file", "file_id": "file_pic"}},
    ]
    session_bridge.start_turn(
        client,
        session_id="sess_test",
        prompt_text="describe",
        content_blocks=content,
    )
    assert client.sent_events == [
        ("sess_test", [{"type": "user.message", "content": content}])
    ]


def test_run_turn_posts_multimodal_content_blocks_verbatim():
    client = FakeClient(streams=[FakeStream(_full_turn_lines())])
    register_session(client)
    content = [
        {"type": "text", "text": "listen"},
        {"type": "audio", "source": {"type": "file", "file_id": "file_audio"}},
    ]
    list(
        session_bridge.run_turn(
            client,
            session_id="sess_test",
            prompt_text="listen",
            content_blocks=content,
        )
    )
    assert client.sent_events[0][1][0]["content"] == content


def test_start_turn_busy_session_is_turn_already_running():
    # A 409 on the send means another turn already owns the session; it
    # surfaces as the same busy error run_turn raises, so both nodes handle
    # a contended session the same way.
    client = FakeClient(streams=[])
    client.send_error = QoderApiError(409, "invalid_request_error", "turn_already_running")
    with pytest.raises(session_bridge.TurnAlreadyRunningError):
        session_bridge.start_turn(client, session_id="sess_test", prompt_text="hi")


def test_start_turn_404_names_the_namespace_searched():
    # A mode set wrong on the node reads exactly like a deleted session, so
    # the 404 has to name the namespace the send addressed.
    client = managed_client()
    client.send_error = QoderApiError(404, "not_found_error", "session_not_found")
    with pytest.raises(session_bridge.SessionNotFoundError) as excinfo:
        session_bridge.start_turn(client, session_id="sess_gone", prompt_text="hi")
    assert "cloud" in str(excinfo.value)
    assert excinfo.value.session_namespace == "cloud"


def test_fetch_task_result_idle_turn_is_finished_with_its_last_message():
    # The reason this exists instead of paging: doneness and the answer both
    # come from one page of the newest events, so a turn that emitted
    # thousands of frames costs the same single listing as one that just
    # started. The page is newest-first: the terminal idle frame leads, the
    # turn's final agent.message sits a frame behind it, and the answer is
    # scanned out rather than trusting a server-side type filter.
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_status", "session.status_idle", {"type": "end_turn"}),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "pcap looks clean."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(
        finished=True, status="idle", answer="pcap looks clean."
    )
    assert client.events_listing_queries == [
        ("sess_test", {"type": None, "order": "desc", "limit": 100, "after_id": None}),
    ]


def test_fetch_task_result_terminated_turn_is_finished():
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_status", "session.status_terminated"),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "stopped early."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result.finished is True
    assert result.status == "terminated"
    assert result.answer == "stopped early."


def test_fetch_task_result_answer_is_the_newest_message_not_a_mid_run_remark():
    # A turn that spoke more than once ends with its conclusion newest; the
    # scan takes that, not an earlier progress remark deeper in the page.
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_status", "session.status_idle", {"type": "end_turn"}),
                {
                    "id": "evt_msg2",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "final verdict."}],
                },
                event_record("evt_tool", "agent.tool_use"),
                {
                    "id": "evt_msg1",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "still working."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result.answer == "final verdict."


def test_fetch_task_result_mid_turn_is_not_finished_and_reads_no_answer():
    # A running turn's latest event is not a terminal, so it is reported as
    # still running and no answer is read from the page.
    client = managed_client()
    client.events_pages = [{"data": [event_record("evt_tool", "agent.tool_use")]}]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(
        finished=False, status="running", answer=None
    )
    assert len(client.events_listing_queries) == 1


def test_fetch_task_result_idle_awaiting_action_is_still_running():
    # A mid-turn pause waiting on tool actions is an idle frame too; taking
    # it as a terminal would report the task done while it has not answered.
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record(
                    "evt_pause",
                    "session.status_idle",
                    {"type": "requires_action", "event_ids": ["evt_tool1"]},
                )
            ]
        }
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result.finished is False
    assert result.status == "requires_action"
    assert len(client.events_listing_queries) == 1


def test_fetch_task_result_silent_session_is_pending():
    # The session exists but has emitted nothing: the turn has not started
    # rather than not finished.
    client = managed_client()
    client.events_pages = [{"data": []}]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(
        finished=False, status="pending", answer=None
    )


def test_fetch_task_result_finished_turn_without_text_has_no_answer():
    # A turn can end having sent no text at all; the page then holds a
    # terminal frame but no agent.message, and the node reports finished
    # with a blank answer rather than failing.
    client = managed_client()
    client.events_pages = [
        {"data": [event_record("evt_status", "session.status_idle", {"type": "end_turn"})]},
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result.finished is True
    assert result.answer is None


def test_fetch_task_result_404_names_the_namespace_searched():
    client = managed_client()
    client.list_events_error = QoderApiError(404, "not_found_error", "session_not_found")
    with pytest.raises(session_bridge.SessionNotFoundError) as excinfo:
        session_bridge.fetch_task_result(client, "sess_gone")
    assert "cloud" in str(excinfo.value)
    assert excinfo.value.session_namespace == "cloud"


def test_fetch_task_result_idle_turn_is_finished_despite_a_trailing_update():
    # The server appends a bare session.updated a couple of minutes after a
    # turn ends, so the terminal frame is no longer the newest event. Frames
    # without session state are skipped; reading the newest one alone would
    # report a finished turn as running forever.
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_updated", "session.updated"),
                event_record("evt_status", "session.status_idle", {"type": "end_turn"}),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "lag cleared."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(finished=True, status="idle", answer="lag cleared.")
    assert len(client.events_listing_queries) == 1


def test_fetch_task_result_terminated_turn_is_finished_despite_a_trailing_update():
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_updated", "session.updated"),
                event_record("evt_usage", "session.usage"),
                event_record("evt_status", "session.status_terminated"),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "stopped early."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(
        finished=True, status="terminated", answer="stopped early."
    )


def test_fetch_task_result_pause_behind_a_trailing_update_is_still_requires_action():
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_updated", "session.updated"),
                event_record(
                    "evt_pause",
                    "session.status_idle",
                    {"type": "requires_action", "event_ids": ["evt_tool1"]},
                ),
            ]
        }
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result.finished is False
    assert result.status == "requires_action"


def test_fetch_task_result_new_turn_running_over_an_old_terminal_is_running():
    # A follow-up turn opens with a fresh running frame; the previous turn's
    # idle frame and answer further down the page must not be read back as
    # this turn's result.
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_tool", "agent.tool_use"),
                event_record("evt_running", "session.status_running"),
                event_record("evt_user", "user.message"),
                event_record("evt_updated", "session.updated"),
                event_record("evt_status", "session.status_idle", {"type": "end_turn"}),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "previous answer."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(finished=False, status="running", answer=None)


def test_fetch_task_result_follow_up_sent_before_running_frame_is_running():
    # A follow-up's user.message (and a session.updated) land a beat before
    # the server emits its running frame; in that window the newest status
    # frame is still the previous turn's idle, which must not be read back
    # as the follow-up's answer.
    client = managed_client()
    client.events_pages = [
        {
            "data": [
                event_record("evt_updated2", "session.updated"),
                event_record("evt_user", "user.message"),
                event_record("evt_updated1", "session.updated"),
                event_record("evt_status", "session.status_idle", {"type": "end_turn"}),
                {
                    "id": "evt_msg",
                    "type": "agent.message",
                    "content": [{"type": "text", "text": "previous answer."}],
                },
            ]
        },
    ]
    result = session_bridge.fetch_task_result(client, "sess_test")
    assert result == session_bridge.TaskResult(finished=False, status="running", answer=None)


def test_fetch_events_404_names_the_namespace_searched():
    client = managed_client()
    client.list_events_error = QoderApiError(404, "not_found_error", "session_not_found")
    with pytest.raises(session_bridge.SessionNotFoundError) as excinfo:
        session_bridge.fetch_events(client, "sess_gone")
    assert "cloud" in str(excinfo.value)
    assert excinfo.value.session_namespace == "cloud"


def test_run_turn_tool_confirmation_allow():
    lines = (
        STATUS_RUNNING
        + tool_use("evt_tool1", "Bash", "ask")
        + buffered_message("evt_msg1", "ok")
        + STATUS_IDLE
    )
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client)
    events = list(
        session_bridge.run_turn(
            client,
            session_id="sess_test",
            prompt_text="run it",
            auto_approve_tool_confirmations=True,
        )
    )
    confirmations = [e for e in events if isinstance(e, session_bridge.ToolConfirmation)]
    assert confirmations == [
        session_bridge.ToolConfirmation(
            tool_use_id="evt_tool1", tool_name="Bash", decision="allow"
        )
    ]
    sent = [event for _, events_ in client.sent_events for event in events_]
    confirm = next(e for e in sent if e["type"] == "user.tool_confirmation")
    assert confirm["result"] == "allow"
    assert confirm["tool_use_id"] == "evt_tool1"
    assert "deny_message" not in confirm


def test_run_turn_tool_confirmation_deny_with_message():
    lines = STATUS_RUNNING + tool_use("evt_tool1", "Bash", "ask") + STATUS_IDLE
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client)
    events = list(
        session_bridge.run_turn(
            client,
            session_id="sess_test",
            prompt_text="run it",
            auto_approve_tool_confirmations=False,
        )
    )
    confirmations = [e for e in events if isinstance(e, session_bridge.ToolConfirmation)]
    assert confirmations[0].decision == "deny"
    sent = [event for _, events_ in client.sent_events for event in events_]
    confirm = next(e for e in sent if e["type"] == "user.tool_confirmation")
    assert confirm["result"] == "deny"
    assert "non-interactively" in confirm["deny_message"]
    assert outcome_status(events) == "idle"


def test_run_turn_ignores_auto_allowed_tool_use():
    lines = (
        STATUS_RUNNING
        + tool_use("evt_tool1", "Read", "allow")
        + buffered_message("evt_msg1", "ok")
        + STATUS_IDLE
    )
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="read")
    )
    assert not [e for e in events if isinstance(e, session_bridge.ToolConfirmation)]
    sent = [event for _, events_ in client.sent_events for event in events_]
    assert not [e for e in sent if e["type"] == "user.tool_confirmation"]


def test_run_turn_fails_fast_on_custom_tool_use():
    lines = (
        STATUS_RUNNING
        + custom_tool_use("evt_ctool1", "weather_lookup")
        + buffered_message("evt_msg1", "never reached")
        + STATUS_IDLE
    )
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client)
    with pytest.raises(session_bridge.BridgeError, match="custom tool"):
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    sent = [event for _, events_ in client.sent_events for event in events_]
    assert not [e for e in sent if e["type"] == "user.custom_tool_result"]
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def _session_error_lines(error: object, event_id: str = "evt_error") -> list[str]:
    """构造与线上 session.error 相同结构的 SSE 帧。"""
    payload = {"id": event_id, "type": "session.error", "error": error}
    return [f"id: {event_id}", "event: session.error", f"data: {json.dumps(payload)}", ""]


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
@pytest.mark.parametrize("keyed", [False, True])
@pytest.mark.parametrize("terminal", ["session.status_idle", "session.status_terminated"])
def test_run_turn_retrying_error_waits_for_recovery(namespace, keyed, terminal, caplog):
    error = {
        "type": "model_request_failed_error",
        "qoder_error_code": "504",
        "message": "First Token Timeout or Upstream Timeout",
        "retry_status": {"type": "retrying"},
    }
    lines = (
        STATUS_RUNNING
        + _session_error_lines(error)
        + status("session.status_rescheduled", event_id="evt_rescheduled")
        + _session_error_lines(error, "evt_error2")
        + STATUS_RUNNING
        + STATUS_IDLE_REQUIRES_ACTION
        + event_delta("evt_final", "recovered")
        + buffered_message("evt_final", "recovered")
        + span_model_request_end("evt_span", 0.5)
        + status(terminal, event_id="evt_end")
    )
    client = FakeClient(streams=[FakeStream(lines)])
    client.session_namespace = namespace
    register_session(client, keyed=keyed)
    with caplog.at_level(logging.WARNING, logger="lib.session_bridge"):
        events = list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    outcomes = [e for e in events if isinstance(e, session_bridge.TurnOutcome)]
    assert len(outcomes) == 1
    assert outcomes[0].message == "recovered"
    assert outcomes[0].status == ("idle" if terminal == "session.status_idle" else "terminated")
    assert outcomes[0].cache_raw == "sess_test evt_end"
    assert outcomes[0].credits == pytest.approx(0.5)
    assert [e.text for e in events if isinstance(e, session_bridge.AssistantDelta)] == ["recovered"]
    upstream = [e for e in events if isinstance(e, session_bridge.UpstreamEvent)]
    assert len([e for e in upstream if e.event == "session.error"]) == 2
    assert len(client.sent_events) == 1
    assert len(client.stream_calls) == 1
    assert client.cancelled_sessions == []
    assert client.archived_sessions == ([] if keyed else ["sess_test"])
    assert "waiting for upstream retry" in caplog.text
    assert "504" in caplog.text


@pytest.mark.parametrize("retry_status", [
    None, {}, "retrying", ["retrying"], False,
    {"type": "unknown"}, {"type": "RETRYING"}, {"type": None},
])
@pytest.mark.parametrize("code", ["504", 504])
def test_run_turn_non_retrying_error_keeps_failure_cleanup(retry_status, code):
    error = {
        "type": "model_request_failed_error",
        "qoder_error_code": code,
        "message": "First Token Timeout or Upstream Timeout",
    }
    if retry_status is not None:
        error["retry_status"] = retry_status
    client = FakeClient(streams=[FakeStream(_session_error_lines(error) + STATUS_IDLE)])
    register_session(client, keyed=True)
    with pytest.raises(session_bridge.BridgeError) as excinfo:
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    message = str(excinfo.value)
    assert "session sess_test reported an error" in message
    assert "type=model_request_failed_error" in message
    assert "qoder_error_code=504" in message
    assert "message=First Token Timeout or Upstream Timeout" in message
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


@pytest.mark.parametrize("error", [None, "retrying", [], {}, {"retry_status": None}])
def test_run_turn_malformed_error_still_raises_bridge_error(error):
    client = FakeClient(streams=[FakeStream(_session_error_lines(error))])
    register_session(client)
    with pytest.raises(session_bridge.BridgeError, match="session sess_test reported an error"):
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_missing_error_body_does_not_accept_top_level_retry_status():
    payload = {"type": "session.error", "retry_status": {"type": "retrying"}}
    lines = ["id: evt_error", "event: session.error", f"data: {json.dumps(payload)}", ""]
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client)
    with pytest.raises(session_bridge.BridgeError, match="session sess_test reported an error"):
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert client.cancelled_sessions == ["sess_test"]


def test_run_turn_retrying_error_reconnects_from_error_cursor(sleeps):
    first = disconnect_after(_session_error_lines({"retry_status": {"type": "retrying"}}))
    second = FakeStream(buffered_message("evt_final", "recovered") + STATUS_IDLE)
    client = FakeClient(streams=[first, second])
    register_session(client, keyed=True)
    events = list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert outcome_status(events) == "idle"
    assert client.stream_calls[1]["last_event_id"] == "evt_error"
    assert len(client.sent_events) == 1
    assert client.cancelled_sessions == []
    assert client.archived_sessions == []
    assert sleeps == []


def test_run_turn_retrying_then_unrecoverable_error_fails():
    lines = (
        _session_error_lines({"retry_status": {"type": "retrying"}})
        + _session_error_lines({"message": "retry failed"}, "evt_final_error")
        + STATUS_IDLE
    )
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client, keyed=True)
    with pytest.raises(session_bridge.BridgeError, match="message=retry failed"):
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_requires_action_idle_is_a_pause_not_a_terminal():
    # Mirrors the live log: the session idles with stop_reason
    # requires_action while tool actions are pending, then resumes the
    # same turn; only the end_turn idle terminates the bridge.
    lines = (
        STATUS_RUNNING
        + tool_use("evt_tool1", "Bash", "ask")
        + STATUS_IDLE_REQUIRES_ACTION
        + event_start("evt_msg1")
        + event_delta("evt_msg1", "Done")
        + buffered_message("evt_msg1", "Done")
        + STATUS_IDLE
    )
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client, keyed=True)
    events = list(
        session_bridge.run_turn(
            client,
            session_id="sess_test",
            prompt_text="hi",
            auto_approve_tool_confirmations=True,
        )
    )
    # The pending tool was confirmed and the turn kept running past the
    # pause; deltas after the pause reached the caller.
    deltas = [e.text for e in events if isinstance(e, session_bridge.AssistantDelta)]
    assert deltas == ["Done"]
    confirmations = [e for e in events if isinstance(e, session_bridge.ToolConfirmation)]
    assert [c.decision for c in confirmations] == ["allow"]
    outcomes = [e for e in events if isinstance(e, session_bridge.TurnOutcome)]
    assert len(outcomes) == 1
    assert outcomes[0].status == "idle"
    # The cache cursor is the true terminal frame, not the pause.
    assert outcomes[0].cache_raw == "sess_test evt_status"


@pytest.fixture
def sleeps(monkeypatch) -> list[float]:
    """Records reconnect backoff instead of sleeping."""
    recorded: list[float] = []
    monkeypatch.setattr(session_bridge.time, "sleep", recorded.append)
    return recorded


def stream_ages(monkeypatch, seconds: float) -> None:
    """Makes every connection look ``seconds`` old by the time it drops.

    Swaps only the bridge's own ``time`` reference so the stepping clock
    never leaks into pytest or httpx; ``sleep`` keeps whatever the
    ``sleeps`` fixture installed.
    """
    clock = itertools.count(0.0, seconds)
    monkeypatch.setattr(
        session_bridge,
        "time",
        SimpleNamespace(monotonic=lambda: next(clock), sleep=session_bridge.time.sleep),
    )


def test_run_turn_keyed_turn_failure_archives_session(sleeps):
    client = FakeClient(streams=[httpx2.ConnectError("refused")] * 4)
    register_session(client, keyed=True)
    with pytest.raises(session_bridge.BridgeConnectionError):
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
def test_run_turn_large_tool_result_reaches_final_answer_without_cancellation(namespace, sleeps):
    # 使用真实客户端和 SSE 解码器。不能用默认仍为 1 MiB 的 FakeStream 验证新默认值。
    data = json.dumps(
        {"id": "evt_log", "type": "agent.mcp_tool_result", "content": "x" * 1_542_606}
    )
    lines = [*STATUS_RUNNING, "id: evt_log", f"data: {data}", "", *_full_turn_lines()]
    wire = "\n".join(lines) + "\n"
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path))
        if request.url.path.endswith("/events/stream"):
            return httpx2.Response(200, text=wire, headers={"Content-Type": "text/event-stream"})
        if request.method == "GET":
            return httpx2.Response(
                200, json={"id": "sess_test", "metadata": {"dify_session_key": "conv-abc"}}
            )
        return httpx2.Response(200, json={})

    with QoderClient(
        "pat_test", session_namespace=namespace, transport=httpx2.MockTransport(handler)
    ) as client:
        events = list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    outcome = next(event for event in events if isinstance(event, session_bridge.TurnOutcome))
    assert outcome.status == "idle"
    assert outcome.message == "Done."
    deltas = [event.text for event in events if isinstance(event, session_bridge.AssistantDelta)]
    assert "".join(deltas) == "Hello worldDone."
    assert outcome.cache_raw == "sess_test evt_status"
    assert len([path for _, path in calls if path.endswith("/events/stream")]) == 1
    assert not any(path.endswith(("/cancel", "/archive")) for _, path in calls)
    assert sleeps == []


@pytest.mark.parametrize("keyed", [False, True])
def test_run_turn_oversized_sse_is_not_retried_and_preserves_failure_cleanup(keyed, sleeps):
    data = json.dumps(
        {"id": "evt_log", "type": "agent.mcp_tool_result", "content": "x" * 1_542_606}
    )
    stream = FakeStream([*STATUS_RUNNING, "id: evt_log", f"data: {data}", ""])
    client = FakeClient(streams=[stream])
    register_session(client, keyed=keyed)
    with pytest.raises(session_bridge.BridgeSSEError, match="1048576 byte limit") as raised:
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert isinstance(raised.value.__cause__, httpx2.SSEError)
    assert "sse_max_event_size_mb" in str(raised.value)
    assert "sess_test" in str(raised.value)
    assert len(client.stream_calls) == 1
    assert sleeps == []
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_sse_protocol_error_is_not_a_network_reconnect(sleeps):
    error = httpx2.SSEError("Expected response header Content-Type to contain 'text/event-stream'")
    client = FakeClient(streams=[error])
    register_session(client)
    with pytest.raises(session_bridge.BridgeSSEError, match="Content-Type") as raised:
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert raised.value.__cause__ is error
    assert len(client.stream_calls) == 1
    assert sleeps == []
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_reconnects_once_with_last_event_id(sleeps):
    first = disconnect_after(
        STATUS_RUNNING + event_start("evt_msg1") + event_delta("evt_msg1", "Hello")
    )
    second = FakeStream(
        event_delta("evt_msg1", " world")
        + buffered_message("evt_msg1", "Hello world")
        + span_model_request_end("evt_span1", 0.5)
        + STATUS_IDLE
    )
    client = FakeClient(streams=[first, second])
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    deltas = [e.text for e in events if isinstance(e, session_bridge.AssistantDelta)]
    assert deltas == ["Hello", " world"]
    assert len(client.stream_calls) == 2
    assert client.stream_calls[1]["last_event_id"] == "evt_msg1"
    outcome = next(e for e in events if isinstance(e, session_bridge.TurnOutcome))
    assert outcome.credits == pytest.approx(0.5)
    assert client.cancelled_sessions == []
    # The dropped connection advanced the cursor: no backoff.
    assert sleeps == []


def test_run_turn_survives_repeated_server_cuts(sleeps):
    # Mirrors the live failure: the server cuts the stream every ten
    # minutes, so a 20+ minute turn spans three or more connections.
    # Each cut follows progress, so none of them uses up the budget.
    streams = [
        disconnect_after(STATUS_RUNNING + tool_use(f"evt_tool{i}", "Bash", "allow"))
        for i in range(5)
    ]
    streams.append(FakeStream(buffered_message("evt_msg1", "done") + STATUS_IDLE))
    client = FakeClient(streams=streams)
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    assert outcome_status(events) == "idle"
    assert len(client.stream_calls) == 6
    assert [c["last_event_id"] for c in client.stream_calls[1:]] == [
        "evt_tool0",
        "evt_tool1",
        "evt_tool2",
        "evt_tool3",
        "evt_tool4",
    ]
    assert sleeps == []
    assert client.cancelled_sessions == []
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_long_lived_connection_counts_as_progress(sleeps, monkeypatch):
    # A long model call emits nothing but heartbeats, which never reach
    # the consumer: a connection that lived past the threshold still made
    # progress, however many times in a row that happens.
    stream_ages(monkeypatch, 600)
    streams = [disconnect_after(HEARTBEAT) for _ in range(6)]
    streams.append(FakeStream(buffered_message("evt_msg1", "done") + STATUS_IDLE))
    client = FakeClient(streams=streams)
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    assert outcome_status(events) == "idle"
    assert len(client.stream_calls) == 7
    assert sleeps == []


def test_run_turn_read_timeout_is_never_progress(sleeps, monkeypatch):
    # A read timeout means even the heartbeats stopped: no progress, no
    # matter how long the connection lived.
    stream_ages(monkeypatch, 600)
    client = FakeClient(
        streams=[FakeStream(HEARTBEAT, exc=httpx2.ReadTimeout("silent")) for _ in range(4)]
    )
    register_session(client)
    with pytest.raises(session_bridge.BridgeConnectionError, match="4 times in a row"):
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert sleeps == [1.0, 2.0, 4.0]


def test_run_turn_stalled_disconnects_raise_after_backoff(sleeps):
    first = disconnect_after(STATUS_RUNNING + event_delta("evt_msg1", "Hello"))
    dropped = [httpx2.ReadError("dropped again") for _ in range(4)]
    client = FakeClient(streams=[first, *dropped])
    register_session(client)
    with pytest.raises(
        session_bridge.BridgeConnectionError, match="4 times in a row"
    ) as raised:
        list(session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi"))
    assert raised.value.__cause__ is dropped[-1]
    assert len(client.stream_calls) == 5
    assert sleeps == [1.0, 2.0, 4.0]
    assert client.cancelled_sessions == ["sess_test"]
    assert client.archived_sessions == ["sess_test"]


def test_run_turn_progress_resets_the_stalled_budget(sleeps):
    # Stalls separated by progress never add up to a failure.
    streams: list[FakeStream | Exception] = []
    for i in range(3):
        streams += [
            httpx2.ConnectError("refused"),
            httpx2.ConnectError("refused"),
            httpx2.ConnectError("refused"),
            disconnect_after(event_delta(f"evt_msg{i}", "x")),
        ]
    streams.append(FakeStream(STATUS_IDLE))
    client = FakeClient(streams=streams)
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    assert outcome_status(events) == "idle"
    assert sleeps == [1.0, 2.0, 4.0] * 3


def test_run_turn_clean_close_without_terminal_reconnects(sleeps):
    # The server ending the stream without a terminal frame is a drop
    # like any other: reconnect from the cursor.
    first = FakeStream(STATUS_RUNNING + event_delta("evt_msg1", "Hi"))
    second = FakeStream(buffered_message("evt_msg1", "Hi") + STATUS_IDLE)
    client = FakeClient(streams=[first, second])
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    assert outcome_status(events) == "idle"
    assert client.stream_calls[1]["last_event_id"] == "evt_msg1"
    assert sleeps == []


def test_run_turn_busy_send_leaves_the_session_alone():
    # A 409 on the send means another turn owns the session: fail clean,
    # touch nothing. The documented code plus the live API's
    # invalid_request_error both mean busy.
    for error_code in ("turn_already_running", None):
        client = FakeClient(streams=[])
        register_session(client, keyed=True)
        client.send_error = QoderApiError(409, "conflict_error", error_code)
        with pytest.raises(session_bridge.TurnAlreadyRunningError):
            list(
                session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
            )
        assert client.cancelled_sessions == []
        assert client.archived_sessions == []


def test_run_turn_gone_send_leaves_the_session_alone():
    # The session vanished or got archived between lookup and send.
    for error in (
        QoderApiError(404, "not_found_error", "session_not_found"),
        QoderApiError(409, "conflict_error", "session_archived"),
    ):
        client = FakeClient(streams=[])
        register_session(client, keyed=True)
        client.send_error = error
        with pytest.raises(session_bridge.BridgeApiError):
            list(
                session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
            )
        assert client.cancelled_sessions == []
        assert client.archived_sessions == []


def test_run_turn_terminated_session_yields_terminated_outcome():
    lines = STATUS_RUNNING + buffered_message("evt_msg1", "partial") + STATUS_TERMINATED
    client = FakeClient(streams=[FakeStream(lines)])
    register_session(client)
    events = list(
        session_bridge.run_turn(client, session_id="sess_test", prompt_text="hi")
    )
    outcome = next(e for e in events if isinstance(e, session_bridge.TurnOutcome))
    assert outcome.status == "terminated"
    assert outcome.message == "partial"


# --- fetch_events ------------------------------------------------------


def test_fetch_events_returns_page_and_cursor():
    client = FakeClient(streams=[])
    client.events_pages = [
        {
            "data": [
                event_record("evt_a", "session.status_running"),
                event_record("evt_b", "agent.message"),
            ],
            "has_more": False,
        }
    ]
    batch = session_bridge.fetch_events(client, "sess_test", after_id="evt_seed")
    assert [r["id"] for r in batch.records] == ["evt_a", "evt_b"]
    assert batch.next_cursor == "evt_b"
    assert batch.finished is False
    assert client.events_listing_queries == [
        ("sess_test", {"type": None, "order": "asc", "limit": 100, "after_id": "evt_seed"}),
    ]


def test_fetch_events_stops_at_terminal_idle():
    client = FakeClient(streams=[])
    client.events_pages = [
        {
            "data": [
                event_record("evt_a", "agent.message"),
                event_record("evt_status", "session.status_idle", {"type": "end_turn"}),
                event_record("evt_later", "user.message"),
            ],
            "has_more": False,
        }
    ]
    batch = session_bridge.fetch_events(client, "sess_test")
    # The page stops at the terminal frame: records of a later turn never
    # leak into this one's batch.
    assert [r["id"] for r in batch.records] == ["evt_a", "evt_status"]
    assert batch.next_cursor == "evt_status"
    assert batch.finished is True


def test_fetch_events_requires_action_idle_is_not_terminal():
    client = FakeClient(streams=[])
    client.events_pages = [
        {
            "data": [
                event_record(
                    "evt_pause",
                    "session.status_idle",
                    {"type": "requires_action", "event_ids": ["evt_tool1"]},
                ),
                event_record("evt_b", "agent.message"),
            ],
            "has_more": False,
        }
    ]
    batch = session_bridge.fetch_events(client, "sess_test")
    assert batch.finished is False
    assert batch.next_cursor == "evt_b"


def test_fetch_events_terminated_is_terminal():
    client = FakeClient(streams=[])
    client.events_pages = [
        {
            "data": [event_record("evt_end", "session.status_terminated")],
            "has_more": False,
        }
    ]
    batch = session_bridge.fetch_events(client, "sess_test")
    assert batch.finished is True


def test_fetch_events_empty_page_keeps_cursor():
    client = FakeClient(streams=[])
    batch = session_bridge.fetch_events(client, "sess_test", after_id="evt_seed")
    assert batch.records == []
    assert batch.next_cursor == "evt_seed"
    assert batch.finished is False


def test_fetch_events_error_translates():
    client = FakeClient(streams=[])
    client.list_events_error = QoderApiError(500, "api_error", None)
    with pytest.raises(session_bridge.BridgeServerError):
        session_bridge.fetch_events(client, "sess_test")


# --- shared helpers -------------------------------------------------------


def test_resolve_identity_matches_existing():
    client = FakeClient(streams=[])
    client.identities_listing = {
        "data": [
            {"id": "idn_other", "external_id": "someone-else"},
            {"id": "idn_target", "external_id": "dify-workspace"},
        ]
    }
    identity_id = session_bridge.resolve_identity(client, "dify-workspace")
    assert identity_id == "idn_target"
    assert client.created_identities == []


def test_resolve_identity_creates_when_missing():
    client = FakeClient(streams=[])
    identity_id = session_bridge.resolve_identity(
        client, "dify-workspace", display_name="Dify workspace"
    )
    assert identity_id == "idn_new"
    assert client.created_identities == [
        {"external_id": "dify-workspace", "name": "Dify workspace"}
    ]


def test_resolve_identity_recovers_from_create_conflict():
    client = FakeClient(streams=[])
    client.create_identity_error = QoderApiError(409, "conflict_error", None)

    calls = {"count": 0}
    original_listing = client.identities_listing

    def list_identities(**query: object) -> dict:
        calls["count"] += 1
        if calls["count"] == 1:
            return original_listing
        return {"data": [{"id": "idn_raced", "external_id": "dify-workspace"}]}

    client.list_identities = list_identities  # type: ignore[method-assign]
    identity_id = session_bridge.resolve_identity(client, "dify-workspace")
    assert identity_id == "idn_raced"


def outcome_status(events: list[object]) -> str:
    outcome = next(e for e in events if isinstance(e, session_bridge.TurnOutcome))
    return outcome.status


def test_finish_reason_idle_is_stop():
    outcome = session_bridge.TurnOutcome(
        session_id="s", status="idle", message="ok", message_event_id=None, credits=0.0
    )
    assert session_bridge.finish_reason_for(outcome) == "stop"


def test_finish_reason_terminated_is_length():
    outcome = session_bridge.TurnOutcome(
        session_id="s", status="terminated", message="partial", message_event_id=None, credits=0.0
    )
    assert session_bridge.finish_reason_for(outcome) == "length"


def test_bridge_events_are_frozen():
    delta = session_bridge.AssistantDelta(text="x")
    with pytest.raises(attrs.exceptions.FrozenInstanceError):
        delta.text = "y"  # type: ignore[misc]
