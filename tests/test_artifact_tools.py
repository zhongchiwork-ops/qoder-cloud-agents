"""新产物节点的参数、注册、清单输出与 SDK 附件输出测试。"""

from pathlib import Path
from types import SimpleNamespace

import httpx2
import pytest
import yaml
from dify_plugin.entities.tool import ToolConfiguration, ToolInvokeMessage

from lib import artifacts
from lib.qoder_client import QoderApiError, QoderClient
from tools import download_artifact, list_session_artifacts

MessageType = ToolInvokeMessage.MessageType


def make_tool(tool_class):
    # 新会话没有 conversation_id 或任何历史会话变量。仍可操作显式 QCA ID。
    return tool_class(SimpleNamespace(credentials={"qoder_pat": "pat_test"}), SimpleNamespace())


def variables(messages):
    return {
        message.message.variable_name: message.message.variable_value
        for message in messages if message.type == MessageType.VARIABLE
    }


def patch_client(monkeypatch, module, handler, calls):
    def build(credentials, *, session_namespace):
        calls.append(session_namespace)
        return QoderClient(
            credentials.qoder_pat, session_namespace=session_namespace,
            transport=httpx2.MockTransport(handler), sleep=lambda delay: None,
        )
    monkeypatch.setattr(module, "build_client", build)


@pytest.mark.parametrize(("mode", "namespace"), [("forward", "forward"), ("managed", "cloud")])
def test_list_tool_outputs_metadata_and_text_without_downloading(monkeypatch, mode, namespace):
    calls = []
    requests = []

    def handler(request):
        requests.append(request)
        assert request.url.path == f"/api/v1/{namespace}/sessions/sess_1/events"
        return httpx2.Response(200, json={
            "data": [{
                "id": "evt_1", "type": "agent.artifact_delivered", "file_id": "file_1",
                "original_filename": "报告.pdf", "size": 10, "content_type": "application/pdf",
            }], "has_more": False, "last_id": "evt_1",
        })

    patch_client(monkeypatch, list_session_artifacts, handler, calls)
    messages = list(make_tool(list_session_artifacts.ListSessionArtifactsTool)._invoke({
        "session_id": " sess_1 ", "mode": mode, "after_id": " evt_before ",
    }))
    output = variables(messages)
    assert output["artifact_count"] == 1
    assert output["session_id"] == "sess_1"
    assert output["mode"] == mode
    assert output["next_cursor"] == "evt_1"
    assert output["artifacts"][0]["file_id"] == "file_1"
    assert requests[0].url.params["after_id"] == "evt_before"
    assert calls == [namespace]
    assert all(message.type != MessageType.BLOB for message in messages)
    text = next(message.message.text for message in messages if message.type == MessageType.TEXT)
    assert "报告.pdf" in text and "file_1" in text
    payload = next(message.message.json_object for message in messages
                   if message.type == MessageType.JSON)
    assert payload["artifacts"] == output["artifacts"]


def test_empty_list_is_not_a_download_error(monkeypatch):
    patch_client(monkeypatch, list_session_artifacts,
                 lambda request: httpx2.Response(200, json={"data": [], "has_more": False}), [])
    messages = list(make_tool(list_session_artifacts.ListSessionArtifactsTool)._invoke({
        "session_id": "sess_1",
    }))
    assert variables(messages)["artifacts"] == []
    assert variables(messages)["artifact_count"] == 0
    assert any("No artifacts have been delivered" in message.message.text for message in messages
               if message.type == MessageType.TEXT)


@pytest.mark.parametrize(("mode", "namespace"), [("forward", "forward"), ("managed", "cloud")])
def test_download_tool_outputs_blob_without_session_id(monkeypatch, mode, namespace):
    calls = []
    selected = []
    patch_client(
        monkeypatch, download_artifact, lambda request: pytest.fail("unexpected HTTP"), calls
    )

    def download(client, file_id, **kwargs):
        selected.append((file_id, kwargs))
        return artifacts.DownloadedArtifact(b"pdf", "报告.pdf", "application/pdf")

    monkeypatch.setattr(artifacts, "download_artifact", download)
    messages = list(make_tool(download_artifact.DownloadArtifactTool)._invoke({
        "file_id": " file_1 ", "mode": mode, "max_file_size_mb": 20,
    }))
    assert variables(messages) == {
        "file_id": "file_1", "mode": mode, "filename": "报告.pdf",
        "mime_type": "application/pdf", "size_bytes": 3,
    }
    assert calls == [namespace]
    assert selected == [("file_1", {"identity_id": None, "max_bytes": 20 * 1024 * 1024})]
    blobs = [message for message in messages if message.type == MessageType.BLOB]
    assert len(blobs) == 1
    assert blobs[0].message.blob == b"pdf"
    assert blobs[0].meta == {"filename": "报告.pdf", "mime_type": "application/pdf"}
    assert "session_id" not in variables(messages)


def test_forward_download_passes_identity(monkeypatch):
    selected = []
    patch_client(monkeypatch, download_artifact, lambda request: pytest.fail("unexpected HTTP"), [])

    def download(client, file_id, **kwargs):
        selected.append(kwargs["identity_id"])
        return artifacts.DownloadedArtifact(b"", "empty.txt", "text/plain")

    monkeypatch.setattr(artifacts, "download_artifact", download)
    list(make_tool(download_artifact.DownloadArtifactTool)._invoke({
        "file_id": "file_1", "identity_id": " idn_1 ",
    }))
    assert selected == ["idn_1"]


@pytest.mark.parametrize(("tool_class", "parameters", "error"), [
    (list_session_artifacts.ListSessionArtifactsTool, {}, "session_id"),
    (list_session_artifacts.ListSessionArtifactsTool,
     {"session_id": "sess_1", "mode": "bad"}, "mode"),
    (download_artifact.DownloadArtifactTool, {}, "file_id"),
    (download_artifact.DownloadArtifactTool, {"file_id": "file_1", "mode": "bad"}, "mode"),
    (download_artifact.DownloadArtifactTool,
     {"file_id": "file_1", "mode": "managed", "identity_id": "idn_1"}, "identity_id"),
    (download_artifact.DownloadArtifactTool,
     {"file_id": "file_1", "max_file_size_mb": float("nan")}, "max_file_size_mb"),
])
def test_tool_invalid_parameters(tool_class, parameters, error):
    with pytest.raises(ValueError, match=error):
        list(make_tool(tool_class)._invoke(parameters))


def test_unauthorized_file_yields_no_attachment(monkeypatch):
    patch_client(monkeypatch, download_artifact, lambda request: httpx2.Response(403, json={
        "error": {"type": "permission_error", "message": "pat_test"},
    }), [])
    invocation = make_tool(download_artifact.DownloadArtifactTool)._invoke({"file_id": "file_1"})
    with pytest.raises(QoderApiError) as raised:
        next(invocation)
    assert "pat_test" not in str(raised.value)


@pytest.mark.parametrize("name", ["list_session_artifacts", "download_artifact"])
def test_new_tools_registered_and_sdk_schemas_valid(name):
    root = Path(__file__).resolve().parents[1]
    provider = yaml.safe_load((root / "qca.yaml").read_text())
    path = f"tools/{name}.yaml"
    assert provider["tools"].count(path) == 1
    config = ToolConfiguration.model_validate(yaml.safe_load((root / path).read_text()))
    assert config.identity.name == name
    assert config.extra.python.source == f"tools/{name}.py"
    assert (root / config.extra.python.source).exists()
    parameters = {parameter.name: parameter for parameter in config.parameters}
    assert parameters["mode"].type.value == "select"
    assert parameters["mode"].form.value == "form"
    assert parameters["mode"].default == "forward"
    assert [option.value for option in parameters["mode"].options] == ["forward", "managed"]
    if name == "download_artifact":
        assert "session_id" not in parameters
        assert parameters["file_id"].required
        assert parameters["max_file_size_mb"].default == 15
    else:
        assert parameters["session_id"].required
        assert config.output_schema["properties"]["artifacts"]["type"] == "array"
