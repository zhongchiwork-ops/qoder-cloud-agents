"""Tests for tools.create_managed_chat_session: target, namespace, outputs."""

from types import SimpleNamespace
from typing import Any

import pytest
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import session_bridge
from tests.fakes import FakeClient
from tools import create_managed_chat_session

MessageType = ToolInvokeMessage.MessageType

_CREDENTIALS = {
    "qoder_pat": "pat_test",
    "base_url": "https://api.qoder.com/api/v1",
    "auto_approve_tool_confirmations": True,
    "session_title": "bridge turn",
}

_TOOL_PARAMETERS = {
    "agent_id": "agt_1",
    "environment_id": "env_1",
    "tunnel_id": "tnl_1",
    "vault_ids": "vault_1, vault_2",
    "environment_variables": "AUTHD_TOKEN_PRO=sk-1\nREGION=cn",
    "resume_session_id": "sess_cached",
    "resume_cursor": "evt_seed",
}


def make_tool(
    credentials: dict | None = None, conversation_id: str | None = "conv-abc"
) -> create_managed_chat_session.CreateManagedChatSessionTool:
    runtime = SimpleNamespace(credentials=credentials or dict(_CREDENTIALS))
    session = SimpleNamespace(conversation_id=conversation_id)
    return create_managed_chat_session.CreateManagedChatSessionTool(runtime, session)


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
            target=target,
            session_title=session_title,
            session_key=session_key,
            resume_session_id=resume_session_id,
            resume_cursor=resume_cursor,
        )
        return prepared

    return fake_build_client, fake_prepare


def variable_pairs(messages: list[Any]) -> list[tuple[str, Any]]:
    return [
        (m.message.variable_name, m.message.variable_value)
        for m in messages
        if m.type == MessageType.VARIABLE
    ]


def patched(monkeypatch, prepared, calls, client) -> None:
    fake_build_client, fake_prepare = scripted_prepare(prepared, calls, client)
    monkeypatch.setattr(create_managed_chat_session, "build_client", fake_build_client)
    monkeypatch.setattr(session_bridge, "prepare_session", fake_prepare)


def test_invoke_builds_a_managed_target_on_the_cloud_namespace(monkeypatch):
    prepared = session_bridge.PreparedSession(
        session_id="sess_cached", origin="reused", seed_event_id="evt_seed"
    )
    calls: dict[str, Any] = {}
    patched(monkeypatch, prepared, calls, FakeClient(streams=[]))

    messages = list(make_tool()._invoke(dict(_TOOL_PARAMETERS)))

    # The outputs match the forward node's exactly, so the same downstream
    # nodes and assigners consume either one.
    assert variable_pairs(messages) == [
        ("session_id", "sess_cached"),
        ("seed_event_id", "evt_seed"),
        ("attachments", []),
        ("attachment_count", 0),
        ("attachment_paths", ""),
    ]
    # Agent, environment, tunnel and vaults come from the node parameters;
    # there is no identity to resolve in this mode. The vault field is one
    # string on the canvas and a list of ids by the time it reaches here,
    # and the env-var field is one KEY=value-per-line string that arrives as
    # ordered pairs.
    assert calls["target"] == session_bridge.ManagedTarget(
        agent_id="agt_1",
        environment_id="env_1",
        tunnel_id="tnl_1",
        vault_ids=("vault_1", "vault_2"),
        environment_variables=(("AUTHD_TOKEN_PRO", "sk-1"), ("REGION", "cn")),
    )
    # The client must address cloud/sessions, not forward/sessions: the
    # default would silently create the session in the wrong namespace.
    assert calls["session_namespace"] == "cloud"
    assert calls["resume_session_id"] == "sess_cached"
    assert calls["resume_cursor"] == "evt_seed"
    assert calls["session_key"] == "conv-abc"
    assert calls["session_title"] == "bridge turn"
    assert calls["credentials"].qoder_pat == "pat_test"


def test_invoke_blank_tunnel_leaves_the_target_without_one(monkeypatch):
    prepared = session_bridge.PreparedSession(session_id="sess_new", origin="created")
    calls: dict[str, Any] = {}
    patched(monkeypatch, prepared, calls, FakeClient(streams=[]))

    parameters = dict(_TOOL_PARAMETERS)
    parameters["tunnel_id"] = ""
    messages = list(make_tool()._invoke(parameters))

    # A blank tunnel means none, so it must not reach the create body as an
    # empty string the API would reject.
    assert calls["target"].tunnel_id is None
    assert variable_pairs(messages) == [
        ("session_id", "sess_new"),
        ("seed_event_id", ""),
        ("attachments", []),
        ("attachment_count", 0),
        ("attachment_paths", ""),
    ]


def test_invoke_legacy_combined_cache_still_parses(monkeypatch):
    # Managed nodes inherit the same conversation variables, so the caches
    # written before the two-variable wiring have to keep working here too.
    prepared = session_bridge.PreparedSession(
        session_id="sess_cached", origin="reused", seed_event_id="evt_seed"
    )
    calls: dict[str, Any] = {}
    patched(monkeypatch, prepared, calls, FakeClient(streams=[]))

    parameters = dict(_TOOL_PARAMETERS)
    parameters["resume_session_id"] = "sess_cached evt_seed"
    parameters["resume_cursor"] = ""
    list(make_tool()._invoke(parameters))

    assert calls["resume_session_id"] == "sess_cached"
    assert calls["resume_cursor"] == "evt_seed"


def test_invoke_missing_environment_is_a_clean_error():
    # Managed has no default environment, so a session without one has
    # nowhere to run: the node fails before touching the API.
    parameters = dict(_TOOL_PARAMETERS)
    parameters["environment_id"] = ""
    with pytest.raises(ValueError, match="environment_id"):
        list(make_tool()._invoke(parameters))


def test_invoke_missing_agent_is_a_clean_error():
    parameters = dict(_TOOL_PARAMETERS)
    parameters["agent_id"] = ""
    with pytest.raises(ValueError, match="agent_id"):
        list(make_tool()._invoke(parameters))


def test_invoke_malformed_credentials_lists_fields():
    tool = make_tool(credentials={"base_url": "https://api.qoder.com/api/v1"})
    with pytest.raises(ValueError, match="qoder_pat"):
        list(tool._invoke(dict(_TOOL_PARAMETERS)))
