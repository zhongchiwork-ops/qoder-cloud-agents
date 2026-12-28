"""Tests for tools.start_managed_task_on_session."""

from types import SimpleNamespace
from typing import Any

import pytest
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import attachments, session_bridge
from tests.fakes import FakeClient
from tools import start_managed_task_on_session

MessageType = ToolInvokeMessage.MessageType

_CREDENTIALS = {
    "qoder_pat": "pat_test",
    "base_url": "https://api.qoder.com/api/v1",
    "auto_approve_tool_confirmations": True,
    "session_title": "bridge turn",
}


def make_tool() -> start_managed_task_on_session.StartManagedTaskOnSessionTool:
    runtime = SimpleNamespace(credentials=dict(_CREDENTIALS))
    session = SimpleNamespace(conversation_id="conv-abc")
    return start_managed_task_on_session.StartManagedTaskOnSessionTool(runtime, session)


def variable_pairs(messages: list[Any]) -> list[tuple[str, object]]:
    return [
        (message.message.variable_name, message.message.variable_value)
        for message in messages
        if message.type == MessageType.VARIABLE
    ]


def test_invoke_starts_managed_turn_and_returns_session(monkeypatch):
    calls: dict[str, Any] = {}

    def fake_build_client(
        credentials: object, *, session_namespace: str = "forward"
    ) -> FakeClient:
        calls["credentials"] = credentials
        calls["session_namespace"] = session_namespace
        return FakeClient(streams=[])

    def fake_start_turn(
        client: object,
        *,
        session_id: str,
        prompt_text: str,
        content_blocks: list[dict] | None = None,
    ) -> None:
        calls["session_id"] = session_id
        calls["prompt_text"] = prompt_text
        calls["content_blocks"] = content_blocks

    monkeypatch.setattr(
        start_managed_task_on_session, "build_client", fake_build_client
    )
    monkeypatch.setattr(session_bridge, "start_turn", fake_start_turn)

    messages = list(
        make_tool()._invoke({"query": "diagnose latency", "session_id": "sess_1"})
    )

    assert variable_pairs(messages) == [("session_id", "sess_1")]
    assert calls["session_namespace"] == "cloud"
    assert calls["session_id"] == "sess_1"
    assert calls["prompt_text"] == "diagnose latency"
    assert calls["credentials"].qoder_pat == "pat_test"


@pytest.mark.parametrize("name", ["query", "session_id"])
def test_invoke_missing_required_parameter_is_a_clean_error(name):
    parameters = {"query": "diagnose latency", "session_id": "sess_1"}
    parameters[name] = ""

    with pytest.raises(ValueError, match=name):
        list(make_tool()._invoke(parameters))


def test_invoke_uploads_attachments_into_content_blocks(monkeypatch):
    calls: dict[str, Any] = {}

    monkeypatch.setattr(
        start_managed_task_on_session,
        "build_client",
        lambda credentials, *, session_namespace="forward": FakeClient(streams=[]),
    )
    monkeypatch.setattr(
        attachments,
        "load_attachments",
        lambda raw, namespace: [
            attachments.Attachment("clip.m4a", "audio/m4a", b"audio")
        ],
    )

    def fake_prepare(client, session_id, items):
        calls.update(session_id=session_id, items=items)
        return [
            {
                "file_id": "file_audio",
                "filename": "clip.m4a",
                "mount_path": None,
                "size_bytes": 5,
                "mime_type": "audio/m4a",
            }
        ]

    monkeypatch.setattr(attachments, "prepare_turn_attachments", fake_prepare)

    def fake_start_turn(client, *, session_id, prompt_text, content_blocks=None):
        calls.update(prompt_text=prompt_text, content_blocks=content_blocks)

    monkeypatch.setattr(session_bridge, "start_turn", fake_start_turn)

    messages = list(
        make_tool()._invoke(
            {"query": "转写音频", "session_id": "sess_1", "attachments": [object()]}
        )
    )

    assert calls["content_blocks"] == [
        {"type": "text", "text": "转写音频"},
        {"type": "audio", "source": {"type": "file", "file_id": "file_audio"}},
    ]
    logs = [m for m in messages if m.type == MessageType.LOG]
    assert logs[0].message.data == {"session_id": "sess_1", "attachment_count": 1}
