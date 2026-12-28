"""产物分页、文件 API 与无凭据的安全流式下载测试。"""

from typing import Any

import httpx2
import pytest

from lib import artifacts
from lib.qoder_client import QoderApiError, QoderClient


class EventClient:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.calls = []

    def list_events(self, session_id, **query):
        self.calls.append((session_id, query))
        return next(self.pages)


def event(index, file_id=None, filename="报告.pdf"):
    return {
        "id": f"evt_{index}",
        "type": "agent.artifact_delivered",
        "file_id": file_id or f"file_{index}",
        "original_filename": filename,
        "size": 3,
        "content_type": "application/pdf",
        "processed_at": "2026-06-22T11:00:03Z",
    }


def test_lists_more_than_one_hundred_artifacts_across_turns():
    first_page = [event(index) for index in range(100)]
    first_page.insert(1, {"id": "evt_idle", "type": "session.status_idle"})
    client = EventClient([
        {"data": first_page, "has_more": True, "last_id": "evt_99"},
        {"data": [event(100), event(101)], "has_more": False, "last_id": "evt_101"},
    ])
    result = artifacts.list_session_artifacts(client, "sess_1")
    assert len(result.artifacts) == 102
    assert result.artifacts[-1]["index"] == 102
    assert result.next_cursor == "evt_101"
    assert client.calls == [
        ("sess_1", {
            "event_type": "agent.artifact_delivered", "order": "asc", "limit": 100,
            "after_id": None,
        }),
        ("sess_1", {
            "event_type": "agent.artifact_delivered", "order": "asc", "limit": 100,
            "after_id": "evt_99",
        }),
    ]


def test_deduplicates_by_file_id_not_filename():
    client = EventClient([
        {"data": [event(1)], "has_more": True, "last_id": "evt_1"},
        {"data": [event(2, "file_1"), event(3)], "has_more": False},
    ])
    result = artifacts.list_session_artifacts(client, "sess_1", after_id="evt_before")
    assert [item["file_id"] for item in result.artifacts] == ["file_1", "file_3"]
    assert [item["filename"] for item in result.artifacts] == ["报告.pdf", "报告.pdf"]
    assert result.artifacts[0]["event_id"] == "evt_1"
    assert result.next_cursor == "evt_3"
    assert client.calls[0][1]["after_id"] == "evt_before"


def test_empty_listing_retains_incremental_cursor():
    client = EventClient([{"data": [], "has_more": False, "last_id": None}])
    result = artifacts.list_session_artifacts(client, "sess_1", after_id="evt_before")
    assert result.artifacts == []
    assert result.next_cursor == "evt_before"


def test_optional_event_metadata_is_safe_and_typed():
    client = EventClient([{
        "data": [{"id": "evt_1", "type": "agent.artifact_delivered", "file_id": "file_1"}],
        "has_more": False,
    }])
    item = artifacts.list_session_artifacts(client, "sess_1").artifacts[0]
    assert item["filename"] == "file_1"
    assert item["size_bytes"] == -1
    assert item["mime_type"] == "application/octet-stream"


@pytest.mark.parametrize("page", [
    {}, {"data": {}}, {"data": [], "has_more": "false"},
    {"data": [], "has_more": True},
    {"data": [event(1)], "has_more": True, "last_id": "evt_before"},
    {"data": [{"type": "agent.artifact_delivered"}], "has_more": False},
    {"data": [None], "has_more": False},
    {"data": [event(1)], "has_more": False, "last_id": 42},
])
def test_malformed_pages_fail_without_partial_list(page):
    with pytest.raises(RuntimeError):
        artifacts.list_session_artifacts(EventClient([page]), "sess_1", after_id="evt_before")


def test_cursor_cycle_is_rejected():
    client = EventClient([
        {"data": [event(1)], "has_more": True, "last_id": "evt_1"},
        {"data": [event(2)], "has_more": True, "last_id": "evt_2"},
        {"data": [event(1)], "has_more": True, "last_id": "evt_1"},
    ])
    with pytest.raises(RuntimeError, match="cursor did not advance"):
        artifacts.list_session_artifacts(client, "sess_1")


def test_listing_page_cap_does_not_silently_truncate(monkeypatch):
    monkeypatch.setattr(artifacts, "_MAX_EVENT_PAGES", 1)
    client = EventClient([{"data": [event(1)], "has_more": True, "last_id": "evt_1"}])
    with pytest.raises(RuntimeError, match="page limit"):
        artifacts.list_session_artifacts(client, "sess_1")


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
def test_file_api_namespace_auth_and_identity(namespace):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx2.Response(200, json={"id": "file_1"})

    identity_id = "idn_1" if namespace == "forward" else None
    with QoderClient("pat-secret", session_namespace=namespace,
                     transport=httpx2.MockTransport(handler)) as client:
        client.get_file("file_1", identity_id=identity_id)
        client.get_file_content_link("file_1", identity_id=identity_id)
    assert [request.url.path for request in seen] == [
        f"/api/v1/{namespace}/files/file_1", f"/api/v1/{namespace}/files/file_1/content",
    ]
    assert all(request.headers["Authorization"] == "Bearer pat-secret" for request in seen)
    assert all(dict(request.url.params) == (
        {"identity_id": "idn_1"} if namespace == "forward" else {}
    ) for request in seen)


@pytest.mark.parametrize("file_id", ["../sessions", "file_1/content", "file_1?x=y", ""])
def test_file_api_rejects_path_injection(file_id):
    with QoderClient("pat-secret") as client, pytest.raises(ValueError, match="file_id"):
        client.get_file(file_id)


def test_cloud_file_api_rejects_identity_before_request():
    with QoderClient("pat-secret", session_namespace="cloud") as client:
        with pytest.raises(ValueError, match="identity_id"):
            client.get_file_content_link("file_1", identity_id="idn_1")


def test_file_api_retries_and_sanitizes_errors():
    calls = []
    sleeps = []

    def handler(request):
        calls.append(request)
        return httpx2.Response(503, json={
            "error": {"type": "api_error", "message": "pat-secret signed-url"},
        })

    with QoderClient("pat-secret", transport=httpx2.MockTransport(handler),
                     sleep=sleeps.append) as client:
        with pytest.raises(QoderApiError) as raised:
            client.get_file_content_link("file_1")
    assert len(calls) == 4
    assert sleeps == [1.0, 2.0, 4.0]
    assert "pat-secret" not in str(raised.value)
    assert "signed-url" not in str(raised.value)


class FileClient:
    def __init__(self, **metadata):
        self.metadata = {
            "id": "file_1", "filename": "报告.pdf", "mime_type": "application/pdf",
            "size_bytes": 3, "downloadable": True,
        } | metadata
        self.link: Any = {"url": "https://files.example.com/report?signature=secret"}
        self.calls = []

    def get_file(self, file_id, **query):
        self.calls.append(("metadata", file_id, query))
        return self.metadata

    def get_file_content_link(self, file_id, **query):
        self.calls.append(("content", file_id, query))
        return self.link


@pytest.fixture(autouse=True)
def public_dns(monkeypatch):
    monkeypatch.setattr(artifacts.socket, "getaddrinfo", lambda *args, **kwargs: [
        (2, 1, 6, "", ("8.8.8.8", 443)),
    ])


class RecordingStream(httpx2.SyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closed = False

    def __iter__(self):
        yield from self.chunks

    def close(self):
        self.closed = True


def test_download_preserves_filename_and_pins_dns_without_auth(monkeypatch):
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9999")
    client = FileClient()
    seen = []
    stream = RecordingStream([b"pdf"])

    def handler(request):
        seen.append(request)
        return httpx2.Response(200, stream=stream)

    result = artifacts.download_artifact(
        client, "file_1", identity_id="idn_1", transport=httpx2.MockTransport(handler)
    )
    assert result.content == b"pdf"
    assert result.filename == "报告.pdf"
    assert result.mime_type == "application/pdf"
    assert stream.closed
    assert client.calls == [
        ("metadata", "file_1", {"identity_id": "idn_1"}),
        ("content", "file_1", {"identity_id": "idn_1"}),
    ]
    assert seen[0].url.host == "8.8.8.8"
    assert seen[0].url.query == b"signature=secret"
    assert seen[0].headers["Host"] == "files.example.com"
    assert seen[0].extensions["sni_hostname"] == "files.example.com"
    assert "authorization" not in seen[0].headers
    assert "cookie" not in seen[0].headers


@pytest.mark.parametrize("metadata", [{"downloadable": False}, {"size_bytes": 20}])
def test_undownloadable_or_oversized_file_never_requests_link(metadata):
    client = FileClient(**metadata)
    with pytest.raises(RuntimeError):
        artifacts.download_artifact(client, "file_1", max_bytes=10)
    assert len(client.calls) == 1


@pytest.mark.parametrize("url", [
    None, "http://files.example.com/file", "https://user:pass@files.example.com/file",
    "https://files.example.com:8443/file", "https://files.example.com/file#fragment",
    "https://files.example.com/\nfile", "not-a-url",
])
def test_unsafe_urls_rejected_without_network(url):
    client = FileClient()
    client.link = {"url": url}
    with pytest.raises(RuntimeError, match="download URL"):
        artifacts.download_artifact(client, "file_1")


@pytest.mark.parametrize("address", [
    "127.0.0.1", "10.0.0.1", "169.254.169.254", "192.168.1.1", "0.0.0.0",
    "::1", "fe80::1", "::ffff:127.0.0.1", "100.64.0.1",
])
def test_private_dns_target_is_rejected(monkeypatch, address):
    monkeypatch.setattr(artifacts.socket, "getaddrinfo", lambda *args, **kwargs: [
        (2, 1, 6, "", (address, 443)),
    ])
    with pytest.raises(RuntimeError, match="public HTTPS"):
        artifacts.download_artifact(FileClient(), "file_1")


def test_dns_failure_is_sanitized(monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("secret signature")
    monkeypatch.setattr(artifacts.socket, "getaddrinfo", fail)
    with pytest.raises(RuntimeError) as raised:
        artifacts.download_artifact(FileClient(), "file_1")
    assert "secret" not in str(raised.value)


@pytest.mark.parametrize("status", [302, 403, 500])
def test_error_and_redirect_never_leak_url_or_response_body(status):
    seen = []
    stream = RecordingStream([b"secret response body"])

    def handler(request):
        seen.append(request)
        return httpx2.Response(status, stream=stream,
                               headers={"Location": "https://127.0.0.1/secret"})

    with pytest.raises(RuntimeError) as raised:
        artifacts.download_artifact(FileClient(), "file_1", transport=httpx2.MockTransport(handler))
    assert len(seen) == 1
    assert stream.closed
    assert "secret" not in str(raised.value)
    assert "https://" not in str(raised.value)


@pytest.mark.parametrize("headers", [{"Content-Length": "20"}, {}])
def test_download_enforces_header_and_stream_size_limits(headers):
    stream = RecordingStream([b"12345", b"6789012345"])
    with pytest.raises(RuntimeError, match="download limit"):
        artifacts.download_artifact(
            FileClient(size_bytes=None), "file_1", max_bytes=10,
            transport=httpx2.MockTransport(lambda request: httpx2.Response(
                200, headers=headers, stream=stream,
            )),
        )
    assert stream.closed


def test_partial_download_is_rejected():
    with pytest.raises(RuntimeError, match="incomplete"):
        artifacts.download_artifact(FileClient(), "file_1", transport=httpx2.MockTransport(
            lambda request: httpx2.Response(200, content=b"p")
        ))


def test_network_errors_are_sanitized():
    def handler(request):
        raise httpx2.ReadTimeout(f"failed: {request.url}")
    with pytest.raises(RuntimeError) as raised:
        artifacts.download_artifact(FileClient(), "file_1", transport=httpx2.MockTransport(handler))
    assert "signature" not in str(raised.value)
    assert raised.value.__suppress_context__


def test_filename_and_mime_are_sanitized():
    result = artifacts.download_artifact(
        FileClient(filename="../目录\\报\x00告.pdf\n", mime_type="application/pdf; charset=utf-8"),
        "file_1",
        transport=httpx2.MockTransport(lambda request: httpx2.Response(200, content=b"pdf")),
    )
    assert result.filename == "报告.pdf"
    assert result.mime_type == "application/pdf"


@pytest.mark.parametrize("raw", [-1, 0, 101, float("nan"), float("inf"), True, "abc", {}])
def test_invalid_download_limits(raw):
    with pytest.raises(ValueError, match="max_file_size_mb"):
        artifacts.max_file_size_bytes(raw)


def test_default_and_custom_download_limits():
    assert artifacts.max_file_size_bytes(None) == 15 * 1024 * 1024
    assert artifacts.max_file_size_bytes("") == 15 * 1024 * 1024
    assert artifacts.max_file_size_bytes("1.5") == int(1.5 * 1024 * 1024)
