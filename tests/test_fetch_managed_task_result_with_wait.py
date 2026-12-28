"""Tests for tools.fetch_managed_task_result_with_wait."""

from types import SimpleNamespace
from typing import Any

import pytest
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import session_bridge
from tests.fakes import FakeClient
from tools import fetch_managed_task_result_with_wait

MessageType = ToolInvokeMessage.MessageType

_CREDENTIALS = {
    "qoder_pat": "pat_test",
    "base_url": "https://api.qoder.com/api/v1",
    "auto_approve_tool_confirmations": True,
    "session_title": "bridge turn",
}


def make_tool() -> (
    fetch_managed_task_result_with_wait.FetchManagedTaskResultWithWaitTool
):
    runtime = SimpleNamespace(credentials=dict(_CREDENTIALS))
    session = SimpleNamespace(conversation_id="conv-abc")
    return fetch_managed_task_result_with_wait.FetchManagedTaskResultWithWaitTool(
        runtime, session
    )


def variable_pairs(messages: list[Any]) -> list[tuple[str, object]]:
    return [
        (message.message.variable_name, message.message.variable_value)
        for message in messages
        if message.type == MessageType.VARIABLE
    ]


def text_bodies(messages: list[Any]) -> list[str]:
    return [message.message.text for message in messages if message.type == MessageType.TEXT]


def patched(monkeypatch, results: list[session_bridge.TaskResult], calls: dict) -> None:
    remaining = iter(results)

    def fake_build_client(
        credentials: object, *, session_namespace: str = "forward"
    ) -> FakeClient:
        calls["credentials"] = credentials
        calls["session_namespace"] = session_namespace
        return FakeClient(streams=[])

    def fake_fetch(client: object, session_id: str) -> session_bridge.TaskResult:
        calls.setdefault("session_ids", []).append(session_id)
        return next(remaining)

    monkeypatch.setattr(
        fetch_managed_task_result_with_wait, "build_client", fake_build_client
    )
    monkeypatch.setattr(session_bridge, "fetch_task_result", fake_fetch)


def fake_clock(monkeypatch, calls: dict) -> None:
    current = [0.0]

    def sleep(seconds: float) -> None:
        calls.setdefault("sleeps", []).append(seconds)
        current[0] += seconds

    monkeypatch.setattr(
        fetch_managed_task_result_with_wait,
        "time",
        SimpleNamespace(monotonic=lambda: current[0], sleep=sleep),
    )


def test_invoke_checks_once_without_waiting(monkeypatch):
    calls: dict[str, Any] = {}
    patched(
        monkeypatch,
        [session_bridge.TaskResult(finished=False, status="running")],
        calls,
    )
    fake_clock(monkeypatch, calls)

    messages = list(make_tool()._invoke({"session_id": "sess_1"}))

    assert variable_pairs(messages) == [
        ("finished", False),
        ("answer", ""),
        ("status", "running"),
        ("session_id", "sess_1"),
    ]
    assert calls["session_ids"] == ["sess_1"]
    assert calls.get("sleeps", []) == []
    assert calls["session_namespace"] == "cloud"
    assert text_bodies(messages) == []


def test_invoke_waits_until_task_finishes(monkeypatch):
    calls: dict[str, Any] = {}
    patched(
        monkeypatch,
        [
            session_bridge.TaskResult(finished=False, status="running"),
            session_bridge.TaskResult(finished=True, status="idle", answer="done"),
        ],
        calls,
    )
    fake_clock(monkeypatch, calls)

    messages = list(
        make_tool()._invoke(
            {"session_id": "sess_1", "wait_timeout": 30, "poll_interval": 15}
        )
    )

    assert variable_pairs(messages) == [
        ("finished", True),
        ("answer", "done"),
        ("status", "idle"),
        ("session_id", "sess_1"),
    ]
    assert calls["sleeps"] == [15.0]
    assert text_bodies(messages) == ["done"]


def test_invoke_returns_running_at_soft_timeout(monkeypatch):
    calls: dict[str, Any] = {}
    patched(
        monkeypatch,
        [session_bridge.TaskResult(finished=False, status="running") for _ in range(3)],
        calls,
    )
    fake_clock(monkeypatch, calls)

    messages = list(
        make_tool()._invoke(
            {"session_id": "sess_1", "wait_timeout": 30, "poll_interval": 15}
        )
    )

    assert variable_pairs(messages)[:3] == [
        ("finished", False),
        ("answer", ""),
        ("status", "running"),
    ]
    assert calls["sleeps"] == [15.0, 15.0]
    assert calls["session_ids"] == ["sess_1", "sess_1", "sess_1"]


@pytest.mark.parametrize(
    ("parameters", "name"),
    [
        ({"session_id": ""}, "session_id"),
        ({"session_id": "sess_1", "wait_timeout": -1}, "wait_timeout"),
        (
            {"session_id": "sess_1", "wait_timeout": 1, "poll_interval": 0},
            "poll_interval",
        ),
    ],
)
def test_invoke_rejects_invalid_parameters(parameters, name):
    with pytest.raises(ValueError, match=name):
        list(make_tool()._invoke(parameters))
