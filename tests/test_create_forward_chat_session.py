"""Tests for tools.create_forward_chat_session: outputs, parameters, credentials."""

from types import SimpleNamespace
from typing import Any

import pytest
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import session_bridge
from tests.fakes import FakeClient
from tools import create_forward_chat_session

MessageType = ToolInvokeMessage.MessageType

_CREDENTIALS = {
    "qoder_pat": "pat_test",
    "base_url": "https://api.qoder.com/api/v1",
    "auto_approve_tool_confirmations": True,
    "session_title": "bridge turn",
}

_TOOL_PARAMETERS = {
    "template_id": "tmpl_1",
    "identity_external_id": "dify-workspace",
    "resume_session_id": "sess_cached",
    "resume_cursor": "evt_seed",
}


def make_tool(
    credentials: dict | None = None, conversation_id: str | None = "conv-abc"
) -> create_forward_chat_session.CreateForwardChatSessionTool:
    runtime = SimpleNamespace(credentials=credentials or dict(_CREDENTIALS))
    session = SimpleNamespace(conversation_id=conversation_id)
    return create_forward_chat_session.CreateForwardChatSessionTool(runtime, session)


def scripted_prepare(
    prepared: session_bridge.PreparedSession, calls: dict[str, Any], client: FakeClient
):
    """Patch set wiring prepare_session through a canned outcome."""

    def fake_build_client(
        credentials: object, *, session_namespace: str = "forward"
    ) -> FakeClient:
        calls["credentials"] = credentials
        calls["session_namespace"] = session_namespace
        return client

    def fake_resolve(client_arg: object, external_id: str) -> str:
        calls["identity_external_id"] = external_id
        return "idn_1"

    def fake_prepare(
        client_arg: object,
        *,
        target: session_bridge.SessionTarget,
        session_title: str | None = None,
        session_key: str | None = None,
        resume_session_id: str | None = None,
        resume_cursor: str | None = None,
    ) -> session_bridge.PreparedSession:
        calls.update(
            client=client_arg,
            target=target,
            session_title=session_title,
            session_key=session_key,
            resume_session_id=resume_session_id,
            resume_cursor=resume_cursor,
        )
        return prepared

    return fake_build_client, fake_resolve, fake_prepare


def variable_pairs(messages: list[Any]) -> list[tuple[str, Any]]:
    return [
        (m.message.variable_name, m.message.variable_value)
        for m in messages
        if m.type == MessageType.VARIABLE
    ]


def test_invoke_emits_session_id_seed_and_log(monkeypatch):
    prepared = session_bridge.PreparedSession(
        session_id="sess_cached", origin="reused", seed_event_id="evt_seed"
    )
    calls: dict[str, Any] = {}
    client = FakeClient(streams=[])
    fake_build_client, fake_resolve, fake_prepare = scripted_prepare(
        prepared, calls, client
    )
    monkeypatch.setattr(create_forward_chat_session, "build_client", fake_build_client)
    monkeypatch.setattr(session_bridge, "resolve_identity", fake_resolve)
    monkeypatch.setattr(session_bridge, "prepare_session", fake_prepare)

    messages = list(make_tool()._invoke(dict(_TOOL_PARAMETERS)))

    # The session id and the stream seed are out before any turn runs.
    assert variable_pairs(messages) == [
        ("session_id", "sess_cached"),
        ("seed_event_id", "evt_seed"),
        ("identity_id", "idn_1"),
        ("attachments", []),
        ("attachment_count", 0),
        ("attachment_paths", ""),
    ]
    logs = [m for m in messages if m.type == MessageType.LOG]
    assert [m.message.label for m in logs] == ["prepared session"]
    assert logs[0].message.data == {"session_id": "sess_cached", "origin": "reused"}
    # Template and identity come from the node parameters and are handed on
    # as a Forward target; the two conversation variables ride in as session
    # id and cursor; the conversation id rides along as the session key.
    assert calls["target"] == session_bridge.ForwardTarget(
        identity_id="idn_1", template_id="tmpl_1"
    )
    # The client is built for the namespace the target needs, which is what
    # prepare_session checks the pair against.
    assert calls["session_namespace"] == calls["target"].session_namespace
    assert calls["identity_external_id"] == "dify-workspace"
    assert calls["resume_session_id"] == "sess_cached"
    assert calls["resume_cursor"] == "evt_seed"
    assert calls["session_key"] == "conv-abc"
    assert calls["session_title"] == "bridge turn"
    assert calls["credentials"].qoder_pat == "pat_test"


def test_invoke_legacy_combined_cache_still_parses(monkeypatch):
    # Caches written before the two-variable wiring carry
    # "<session_id> <cursor>" in the session id variable alone.
    prepared = session_bridge.PreparedSession(
        session_id="sess_cached", origin="reused", seed_event_id="evt_seed"
    )
    calls: dict[str, Any] = {}
    client = FakeClient(streams=[])
    fake_build_client, fake_resolve, fake_prepare = scripted_prepare(
        prepared, calls, client
    )
    monkeypatch.setattr(create_forward_chat_session, "build_client", fake_build_client)
    monkeypatch.setattr(session_bridge, "resolve_identity", fake_resolve)
    monkeypatch.setattr(session_bridge, "prepare_session", fake_prepare)

    parameters = dict(_TOOL_PARAMETERS)
    parameters["resume_session_id"] = "sess_cached evt_seed"
    parameters["resume_cursor"] = ""
    list(make_tool()._invoke(parameters))

    assert calls["resume_session_id"] == "sess_cached"
    assert calls["resume_cursor"] == "evt_seed"


def test_invoke_fresh_session_emits_blank_seed(monkeypatch):
    # Fresh sessions have nothing to seed; the seed still rides out
    # blank so downstream assigners always find the variable.
    prepared = session_bridge.PreparedSession(session_id="sess_new", origin="created")
    calls: dict[str, Any] = {}
    client = FakeClient(streams=[])
    fake_build_client, fake_resolve, fake_prepare = scripted_prepare(
        prepared, calls, client
    )
    monkeypatch.setattr(create_forward_chat_session, "build_client", fake_build_client)
    monkeypatch.setattr(session_bridge, "resolve_identity", fake_resolve)
    monkeypatch.setattr(session_bridge, "prepare_session", fake_prepare)

    parameters = dict(_TOOL_PARAMETERS)
    parameters["resume_session_id"] = ""
    parameters["resume_cursor"] = ""
    messages = list(make_tool()._invoke(parameters))

    assert variable_pairs(messages) == [
        ("session_id", "sess_new"),
        ("seed_event_id", ""),
        ("identity_id", "idn_1"),
        ("attachments", []),
        ("attachment_count", 0),
        ("attachment_paths", ""),
    ]
    # Blank conversation variables stay uncached.
    assert calls["resume_session_id"] is None
    assert calls["resume_cursor"] is None


def test_invoke_workflow_run_carries_no_session_key(monkeypatch):
    prepared = session_bridge.PreparedSession(session_id="sess_new", origin="created")
    calls: dict[str, Any] = {}
    client = FakeClient(streams=[])
    fake_build_client, fake_resolve, fake_prepare = scripted_prepare(
        prepared, calls, client
    )
    monkeypatch.setattr(create_forward_chat_session, "build_client", fake_build_client)
    monkeypatch.setattr(session_bridge, "resolve_identity", fake_resolve)
    monkeypatch.setattr(session_bridge, "prepare_session", fake_prepare)

    list(make_tool(conversation_id=None)._invoke(dict(_TOOL_PARAMETERS)))

    assert calls["session_key"] is None


def test_invoke_missing_node_parameter_is_clean_error():
    parameters = dict(_TOOL_PARAMETERS)
    parameters["template_id"] = ""
    with pytest.raises(ValueError, match="template_id"):
        list(make_tool()._invoke(parameters))


def test_invoke_malformed_credentials_lists_fields():
    tool = make_tool(credentials={"base_url": "https://api.qoder.com/api/v1"})
    with pytest.raises(ValueError, match="qoder_pat"):
        list(tool._invoke(dict(_TOOL_PARAMETERS)))
