"""产物历史分页与独立文件下载。不依赖 Dify 会话状态。"""

from __future__ import annotations

import ipaddress
import re
import socket
import time
import unicodedata
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import httpx2

if TYPE_CHECKING:
    from lib.qoder_client import QoderClient

DEFAULT_MAX_FILE_SIZE_MB = 15
MAX_FILE_SIZE_MB = 100
_MIB = 1024 * 1024
_DOWNLOAD_TIMEOUT = httpx2.Timeout(connect=10.0, read=60.0, write=30.0, pool=10.0)
_OPERATION_TIMEOUT_SECONDS = 120.0
_MAX_EVENT_PAGES = 1000


@dataclass(frozen=True)
class ArtifactListing:
    artifacts: list[dict[str, Any]]
    next_cursor: str


@dataclass(frozen=True)
class DownloadedArtifact:
    content: bytes
    filename: str
    mime_type: str


def list_session_artifacts(
    client: QoderClient, session_id: str, *, after_id: str | None = None
) -> ArtifactListing:
    """查询游标之后的所有交付事件。按 file_id 去重。不受历史 idle 影响。"""
    artifacts: dict[str, dict[str, Any]] = {}
    cursor = after_id
    seen_cursors = {after_id} if after_id else set()
    deadline = time.monotonic() + _OPERATION_TIMEOUT_SECONDS
    for _ in range(_MAX_EVENT_PAGES):
        if time.monotonic() >= deadline:
            raise RuntimeError("The artifact listing timed out. Retry later.")
        page = client.list_events(
            session_id,
            event_type="agent.artifact_delivered",
            order="asc",
            limit=100,
            after_id=cursor,
        )
        if not isinstance(page, dict) or not isinstance(page.get("data"), list):
            raise RuntimeError("Invalid QCA artifact event response")
        events = page["data"]
        for event in events:
            if not isinstance(event, dict):
                raise RuntimeError("Invalid QCA artifact event response")
            if event.get("type") != "agent.artifact_delivered":
                continue
            file_id = event.get("file_id")
            if not isinstance(file_id, str) or not file_id.strip():
                raise RuntimeError("A QCA artifact event is missing file_id")
            if file_id in artifacts:
                continue
            size = _optional_size(event.get("size"))
            artifacts[file_id] = {
                "index": len(artifacts) + 1,
                "file_id": file_id,
                "filename": _safe_filename(event.get("original_filename"), file_id),
                "size_bytes": size if size is not None else -1,
                "mime_type": _safe_mime_type(event.get("content_type")),
                "event_id": event.get("id") or "",
                "processed_at": event.get("processed_at") or "",
            }
        has_more = page.get("has_more")
        if not isinstance(has_more, bool):
            raise RuntimeError("A QCA artifact event page is missing its pagination flag")
        next_cursor = page.get("last_id") or (events[-1].get("id") if events else None)
        if next_cursor is not None and (
            not isinstance(next_cursor, str) or not next_cursor.strip()
        ):
            raise RuntimeError("The QCA artifact event pagination cursor is invalid")
        if not has_more:
            return ArtifactListing(list(artifacts.values()), next_cursor or cursor or "")
        if not events or not next_cursor or next_cursor in seen_cursors:
            raise RuntimeError(
                "The QCA artifact event cursor did not advance, so no complete listing is possible"
            )
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    raise RuntimeError(
        "The artifact listing exceeded the per-call page limit; no partial listing is returned"
    )


def max_file_size_bytes(raw: object) -> int:
    """下载上限由工作流配置。默认 15 MiB。最大 100 MiB。"""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return DEFAULT_MAX_FILE_SIZE_MB * _MIB
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise ValueError("invalid tool parameter: max_file_size_mb") from None
    if isinstance(raw, bool) or not 1 <= value <= MAX_FILE_SIZE_MB:
        raise ValueError("invalid tool parameter: max_file_size_mb")
    return int(value * _MIB)


def _optional_size(raw: object) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0:
        return raw
    return None


def _safe_filename(raw: object, fallback: str) -> str:
    name = raw if isinstance(raw, str) else fallback
    name = name.replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(char for char in name if not unicodedata.category(char).startswith("C"))
    name = name.strip(" .")
    return name[:200] or fallback


def _safe_mime_type(raw: object) -> str:
    if isinstance(raw, str):
        mime_type = raw.split(";", 1)[0].strip().lower()
        if re.fullmatch(r"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+", mime_type):
            return mime_type
    return "application/octet-stream"


def _download_target(raw_url: object) -> tuple[httpx2.URL, str, str]:
    """只接受公网 HTTPS 地址。并固定连接到已验证 IP。防止 DNS 重绑定。"""
    if not isinstance(raw_url, str) or any(ord(char) < 33 for char in raw_url):
        raise RuntimeError("The download URL returned by QCA is invalid")
    try:
        url = httpx2.URL(raw_url)
        if (
            url.scheme != "https"
            or not url.host
            or url.userinfo
            or url.fragment
            or url.port not in (None, 443)
        ):
            raise ValueError
        addresses = socket.getaddrinfo(url.host, 443, type=socket.SOCK_STREAM)
        ips = [ipaddress.ip_address(address[4][0]) for address in addresses]
        if not ips or any(not ip.is_global for ip in ips):
            raise ValueError
        # 保留原始 Host 与 TLS SNI。仅把实际连接地址替换为固定公网 IP。
        return url.copy_with(host=str(ips[0])), url.netloc.decode("ascii"), url.host
    except (httpx2.InvalidURL, OSError, ValueError):
        raise RuntimeError("The QCA download URL is not a reachable public HTTPS address") from None


def download_artifact(
    client: QoderClient,
    file_id: str,
    *,
    identity_id: str | None = None,
    max_bytes: int = DEFAULT_MAX_FILE_SIZE_MB * _MIB,
    transport: httpx2.BaseTransport | None = None,
) -> DownloadedArtifact:
    """按 file_id 下载一个可下载文件。不向下载域名转发 PAT。"""
    if not 0 < max_bytes <= MAX_FILE_SIZE_MB * _MIB:
        raise ValueError("invalid tool parameter: max_file_size_mb")
    metadata = client.get_file(file_id, identity_id=identity_id)
    if not isinstance(metadata, dict) or metadata.get("id") != file_id:
        raise RuntimeError("The QCA file metadata response is invalid")
    if metadata.get("downloadable") is not True:
        raise RuntimeError("This QCA file is not downloadable")
    expected_size = _optional_size(metadata.get("size_bytes"))
    if expected_size is not None and expected_size > max_bytes:
        raise RuntimeError("The file exceeds the configured download limit")
    link = client.get_file_content_link(file_id, identity_id=identity_id)
    if not isinstance(link, dict):
        raise RuntimeError("The QCA file download link response is invalid")
    url, host, sni_hostname = _download_target(link.get("url"))
    deadline = time.monotonic() + _OPERATION_TIMEOUT_SECONDS
    content = bytearray()
    try:
        # 独立客户端无 PAT、无代理继承。禁止重定向。TLS 仍校验原始域名。
        with httpx2.Client(
            timeout=_DOWNLOAD_TIMEOUT, follow_redirects=False, trust_env=False, transport=transport
        ) as http:
            with http.stream(
                "GET",
                url,
                headers={"Host": host, "Accept-Encoding": "identity"},
                extensions={"sni_hostname": sni_hostname},
            ) as response:
                if response.status_code != 200:
                    raise RuntimeError(
                        f"Artifact download failed [{response.status_code}]."
                        " Retry to obtain a fresh download URL"
                    )
                length = response.headers.get("Content-Length")
                if length is not None:
                    try:
                        size = int(length)
                    except ValueError:
                        raise RuntimeError(
                            "The file download response has an invalid length"
                        ) from None
                    if size < 0:
                        raise RuntimeError("The file download response has an invalid length")
                    if size > max_bytes:
                        raise RuntimeError("The file exceeds the configured download limit")
                for chunk in response.iter_bytes(chunk_size=64 * 1024):
                    if time.monotonic() >= deadline:
                        raise RuntimeError("The artifact download timed out. Retry.")
                    if len(content) + len(chunk) > max_bytes:
                        raise RuntimeError("The file exceeds the configured download limit")
                    content.extend(chunk)
    except httpx2.HTTPError:
        # HTTPError 可能携带完整签名 URL。不能把原始异常返回 Dify。
        raise RuntimeError("A network error interrupted the artifact download. Retry.") from None
    if expected_size is not None and len(content) != expected_size:
        raise RuntimeError("The artifact download was incomplete. Retry.")
    return DownloadedArtifact(
        content=bytes(content),
        filename=_safe_filename(metadata.get("filename"), file_id),
        mime_type=_safe_mime_type(metadata.get("mime_type")),
    )
