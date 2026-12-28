"""附件读取、上传幂等、会话挂载及工具输出的真实 SDK 契约测试。"""

import json
from email import policy
from email.parser import BytesParser
from pathlib import Path
from types import SimpleNamespace

import httpx2
import pytest
import yaml
from dify_plugin.entities.tool import ToolInvokeMessage, ToolParameter
from dify_plugin.file.file import File

from lib import attachments
from lib.qoder_client import QoderApiError, QoderClient
from tools import create_forward_chat_session, create_managed_chat_session


def input_file(**changes):
    return File(
        **{
            "url": "http://dify-internal/files/input?signature=private",
            "filename": "输入.txt",
            "extension": ".txt",
            "mime_type": "text/plain",
            "size": 4,
            "type": "document",
            **changes,
        }
    )


def load(raw, namespace="forward", content=b"test", **response):
    seen = []

    def handler(request):
        seen.append(request)
        assert "authorization" not in request.headers
        return httpx2.Response(200, content=content, **response)

    result = attachments.load_attachments(raw, namespace, transport=httpx2.MockTransport(handler))
    return result, seen


@pytest.mark.parametrize("raw", [None, "", []])
def test_empty_files_do_not_request(raw):
    assert load(raw) == ([], [])


@pytest.mark.parametrize("raw", [{"url": "http://internal"}, ["url"]])
def test_invalid_input_rejected_before_network(raw):
    with pytest.raises(ValueError):
        load(raw)


def test_batch_size_not_capped():
    result, seen = load([input_file()] * 8)
    assert len(result) == 8
    assert len(seen) == 8


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
def test_declared_size_rejected_before_network(namespace):
    with pytest.raises(ValueError, match="500 MiB limit"):
        load([input_file(size=attachments.MAX_FILE_BYTES + 1)], namespace)


def test_filename_utf8_safety_and_internal_url():
    result, seen = load([input_file(filename="../\\输入\x00.txt")])
    assert result == [attachments.Attachment("输入.txt", "text/plain", b"test")]
    assert seen[0].url.host == "dify-internal"
    assert "test" not in repr(result[0])
    result, _ = load([input_file(filename="中" * 200)])
    assert len(result[0].filename.encode()) <= 200


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
@pytest.mark.parametrize(
    "changes,content,mime_type",
    [
        ({"extension": ".pdf", "mime_type": "application/pdf"}, b"%PDF", "application/pdf"),
        ({"extension": ".png", "mime_type": "image/png"}, b"\x89PNG", "image/png"),
        ({}, b"a\x00bc", "text/plain"),
        ({}, b"\xffabc", "text/plain"),
        ({"size": 6}, "中文".encode(), "text/plain"),
    ],
)
def test_all_file_types_accepted_in_both_modes(namespace, changes, content, mime_type):
    result, _ = load([input_file(**changes)], namespace, content=content)
    assert result[0].content == content
    assert result[0].mime_type == mime_type


@pytest.mark.parametrize(
    "headers",
    [{"Content-Length": str(attachments.MAX_FILE_BYTES + 1)}, {"Content-Length": "bad"}],
)
def test_response_size_header_checked(headers):
    with pytest.raises((ValueError, RuntimeError)):
        load([input_file(size=None)], headers=headers)


def test_actual_size_and_incomplete_read_checked(monkeypatch):
    monkeypatch.setattr(attachments, "MAX_FILE_BYTES", 3)
    with pytest.raises(ValueError, match="QCA API limit"):
        load([input_file(size=None)])
    monkeypatch.setattr(attachments, "MAX_FILE_BYTES", 10)
    with pytest.raises(RuntimeError, match="incompletely"):
        load([input_file(size=5)])


@pytest.mark.parametrize("url", ["/files/foo", "ftp://dify/file", "https://user:secret@host/file"])
def test_bad_file_url_clean_error(url):
    with pytest.raises(ValueError) as exc:
        load([input_file(url=url)])
    assert url not in str(exc.value)


def test_network_error_and_redirect_do_not_leak_url():
    def failed(request):
        raise httpx2.ConnectError(str(request.url))

    with pytest.raises(RuntimeError) as exc:
        attachments.load_attachments(
            [input_file()], "forward", transport=httpx2.MockTransport(failed)
        )
    assert "signature" not in str(exc.value)
    seen = []

    def redirect(request):
        seen.append(request)
        return httpx2.Response(302, headers={"Location": "http://other/private"})

    with pytest.raises(RuntimeError, match="302"):
        attachments.load_attachments(
            [input_file()], "forward", transport=httpx2.MockTransport(redirect)
        )
    assert len(seen) == 1


def multipart(request):
    envelope = b"Content-Type: " + request.headers["content-type"].encode() + b"\r\n\r\n"
    message = BytesParser(policy=policy.default).parsebytes(envelope + request.read())
    return {
        part.get_param("name", header="content-disposition"): part for part in message.iter_parts()
    }


@pytest.mark.parametrize("namespace,identity", [("forward", "idn_1"), ("cloud", None)])
def test_upload_retries_same_multipart_bytes_and_key(namespace, identity):
    requests, sleeps = [], []

    def handler(request):
        requests.append(request)
        if len(requests) == 1:
            return httpx2.Response(503, json={"error": {"type": "api_error"}})
        if len(requests) == 2:
            return httpx2.Response(409, json={"error": {"code": "idempotency_key_in_progress"}})
        return httpx2.Response(201, json={"id": "file_ok"})

    with QoderClient(
        "pat-secret",
        session_namespace=namespace,
        transport=httpx2.MockTransport(handler),
        sleep=sleeps.append,
    ) as client:
        assert (
            client.upload_file("中文.txt", b"test", mime_type="text/plain", identity_id=identity)[
                "id"
            ]
            == "file_ok"
        )
    assert sleeps == [1, 10]
    assert len({request.read() for request in requests}) == 1
    assert len({request.headers["Idempotency-Key"] for request in requests}) == 1
    assert requests[0].url.path == f"/api/v1/{namespace}/files"
    assert dict(requests[0].url.params) == ({"identity_id": identity} if identity else {})
    fields = multipart(requests[0])
    assert fields["file"].get_payload(decode=True) == b"test"
    assert fields["file"].get_filename() == "中文.txt"
    assert fields["name"].get_payload(decode=True).decode() == "中文.txt"


def test_managed_identity_and_path_traversal_rejected():
    with QoderClient("pat", session_namespace="cloud") as client:
        with pytest.raises(ValueError, match="identity_id"):
            client.upload_file("a", b"b", identity_id="idn_1")
        with pytest.raises(ValueError, match="session_id"):
            client.add_session_file("../x", "file_ok", mount_path="/data/a")
        with pytest.raises(ValueError, match="file_id"):
            client.add_session_file("sess_ok", "../x", mount_path="/data/a")


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
@pytest.mark.parametrize("resume", ["", "sess_cached", "sess_gone"])
def test_create_tool_mounts_new_resumed_or_fallback_session(monkeypatch, namespace, resume):
    module = create_forward_chat_session if namespace == "forward" else create_managed_chat_session
    cls = (
        module.CreateForwardChatSessionTool
        if namespace == "forward"
        else module.CreateManagedChatSessionTool
    )
    seen, count = [], 0

    def handler(request):
        nonlocal count
        seen.append(request)
        path = request.url.path
        if path.endswith("/identities"):
            return httpx2.Response(200, json={"data": [{"id": "idn_1", "external_id": "dify"}]})
        if path.endswith("/sess_cached"):
            return httpx2.Response(200, json={"id": "sess_cached", "status": "idle"})
        if path.endswith("/sess_gone"):
            return httpx2.Response(404, json={"error": {"type": "not_found_error"}})
        if path.endswith("/sessions"):
            assert "resources" not in json.loads(request.read())
            return httpx2.Response(200, json={"id": "sess_new"})
        if path.endswith("/files"):
            count += 1
            assert multipart(request)["file"].get_payload(decode=True) == b"test"
            return httpx2.Response(201, json={"id": f"file_{count}"})
        if path.endswith("/resources"):
            return httpx2.Response(200, json={"id": f"sesr_{count}", **json.loads(request.read())})
        raise AssertionError(f"unexpected request {path}")

    client = QoderClient(
        "pat-secret", session_namespace=namespace, transport=httpx2.MockTransport(handler)
    )
    monkeypatch.setattr(module, "build_client", lambda *a, **k: client)
    real_load = attachments.load_attachments
    file_transport = httpx2.MockTransport(lambda r: httpx2.Response(200, content=b"test"))
    monkeypatch.setattr(
        attachments,
        "load_attachments",
        lambda raw, ns: real_load(raw, ns, transport=file_transport),
    )
    tool = cls(
        SimpleNamespace(credentials={"qoder_pat": "pat-secret"}),
        SimpleNamespace(conversation_id="conv"),
    )
    parameters = {
        "template_id": "tmpl_1",
        "identity_external_id": "dify",
        "agent_id": "agent_1",
        "environment_id": "env_1",
        "attachments": [input_file(), input_file()],
        "resume_session_id": resume,
        "resume_cursor": "evt_seed",
    }
    messages = list(tool._invoke(parameters))
    outputs = {
        m.message.variable_name: m.message.variable_value
        for m in messages
        if m.type == ToolInvokeMessage.MessageType.VARIABLE
    }
    sid = "sess_cached" if resume == "sess_cached" else "sess_new"
    assert outputs["session_id"] == sid
    assert outputs["seed_event_id"] == ("evt_seed" if resume == "sess_cached" else "")
    assert outputs["attachment_count"] == 2
    paths = [item["mount_path"] for item in outputs["attachments"]]
    assert len(set(paths)) == 2
    assert outputs["attachment_paths"] == "\n".join(paths)
    assert all(
        request.url.path.endswith(f"/{sid}/resources")
        for request in seen
        if request.url.path.endswith("/resources")
    )
    uploads = [request for request in seen if request.url.path.endswith("/files")]
    assert all(
        dict(request.url.params) == ({"identity_id": "idn_1"} if namespace == "forward" else {})
        for request in uploads
    )
    assert not any(request.url.path.endswith("/events") for request in seen)


@pytest.mark.parametrize("stage", ["upload", "mount", "bad_response", "invalid_json"])
def test_partial_failure_reports_session_without_leaking_secret(stage):
    class Client:
        count = 0

        def upload_file(self, *args, **kwargs):
            self.count += 1
            if self.count == 2 and stage == "upload":
                raise QoderApiError(400, "invalid_request_error")
            return {"id": f"file_{self.count}"}

        def add_session_file(self, sid, file_id, *, mount_path):
            if self.count == 2 and stage == "mount":
                raise httpx2.ConnectError("https://api/?token=secret")
            if self.count == 2 and stage == "invalid_json":
                raise ValueError("unexpected secret response")
            if self.count == 2 and stage == "bad_response":
                return {}
            return {"file_id": file_id, "mount_path": mount_path}

    with pytest.raises(RuntimeError) as exc:
        attachments.mount_attachments(
            Client(), "sess_test", [attachments.Attachment("a.txt", "text/plain", b"secret")] * 2
        )
    message = str(exc.value)
    assert "session_id=sess_test" in message and "1/2" in message
    assert "secret" not in message
    if stage != "upload":
        assert "file_2" in message


@pytest.mark.parametrize("name", ["create_forward_chat_session", "create_managed_chat_session"])
def test_yaml_files_parameter_and_outputs_validated_by_sdk(name):
    doc = yaml.safe_load((Path(__file__).parents[1] / "tools" / f"{name}.yaml").read_text())
    parameters = [ToolParameter.model_validate(item) for item in doc["parameters"]]
    files = next(item for item in parameters if item.name == "attachments")
    assert files.type == ToolParameter.ToolParameterType.FILES
    assert files.form == ToolParameter.ToolParameterForm.LLM and not files.required
    assert doc["output_schema"]["properties"]["attachments"]["type"] == "array"


@pytest.mark.parametrize(
    "name",
    [
        "start_forward_task",
        "start_managed_task_on_session",
    ],
)
def test_turn_tools_expose_optional_attachments_param(name):
    doc = yaml.safe_load((Path(__file__).parents[1] / "tools" / f"{name}.yaml").read_text())
    parameters = [ToolParameter.model_validate(item) for item in doc["parameters"]]
    files = next(item for item in parameters if item.name == "attachments")
    assert files.type == ToolParameter.ToolParameterType.FILES
    assert files.form == ToolParameter.ToolParameterForm.LLM and not files.required


@pytest.mark.parametrize("namespace,identity", [("forward", "idn_1"), ("cloud", None)])
def test_prepare_turn_attachments_uploads_media_and_mounts_other_files(namespace, identity):
    uploaded, mounted = [], []

    class Client:
        def upload_file(self, filename, content, *, mime_type, identity_id=None):
            uploaded.append((filename, content, mime_type, identity_id))
            return {"id": f"file_{len(uploaded)}"}

        def add_session_file(self, session_id, file_id, *, mount_path):
            mounted.append((session_id, file_id, mount_path))
            return {"file_id": file_id, "mount_path": mount_path}

    items = [
        attachments.Attachment("pic.png", "image/png", b"png"),
        attachments.Attachment("clip.wav", "audio/wav", b"wav"),
        attachments.Attachment("doc.pdf", "application/pdf", b"pdf"),
    ]
    result = attachments.prepare_turn_attachments(
        Client(), "sess_1", items, identity_id=identity
    )
    assert [item["file_id"] for item in result] == ["file_1", "file_2", "file_3"]
    assert [item["mount_path"] for item in result[:2]] == [None, None]
    assert result[2]["mount_path"] == "/data/attachments/file_3/doc.pdf"
    assert mounted == [("sess_1", "file_3", "/data/attachments/file_3/doc.pdf")]
    assert all(item[3] == identity for item in uploaded)


def test_build_user_content_sends_media_blocks_and_embeds_mounted_paths():
    mounted = [
        {
            "file_id": "file_pic",
            "filename": "pic.png",
            "mount_path": None,
            "size_bytes": 3,
            "mime_type": "image/png",
        },
        {
            "file_id": "file_audio",
            "filename": "clip.mp3",
            "mount_path": None,
            "size_bytes": 3,
            "mime_type": "audio/mpeg",
        },
        {
            "file_id": "file_pdf",
            "filename": "report.pdf",
            "mount_path": "/data/attachments/file_pdf/report.pdf",
            "size_bytes": 3,
            "mime_type": "application/pdf",
        },
        {
            "file_id": "file_svg",
            "filename": "icon.svg",
            "mount_path": "/data/attachments/file_svg/icon.svg",
            "size_bytes": 3,
            "mime_type": "image/svg+xml",
        },
    ]
    content = attachments.build_user_content("看看这些附件", mounted)
    assert content == [
        {
            "type": "text",
            "text": (
                "看看这些附件\n\n"
                "Attached files mounted in the session workspace:\n"
                "- /data/attachments/file_pdf/report.pdf\n"
                "- /data/attachments/file_svg/icon.svg"
            ),
        },
        {"type": "image", "source": {"type": "file", "file_id": "file_pic"}},
        {"type": "audio", "source": {"type": "file", "file_id": "file_audio"}},
    ]


def test_build_user_content_without_attachments_is_plain_text_block():
    assert attachments.build_user_content("hello", []) == [
        {"type": "text", "text": "hello"}
    ]
