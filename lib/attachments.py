"""读取 Dify 输入文件并上传、挂载到 QCA 会话。不发送任务。"""

from __future__ import annotations

import re
import time
import unicodedata
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

import httpx2
from dify_plugin.file.file import File

from lib.qoder_client import QoderApiError

if TYPE_CHECKING:
    from lib.qoder_client import QoderClient

MAX_FILE_BYTES = 500 * 1024 * 1024
_TIMEOUT = httpx2.Timeout(connect=10.0, read=60.0, write=30.0, pool=10.0)

# Supported user.message content block media types (see QCA event content block docs).
_IMAGE_MIME_TYPES = frozenset({"image/png", "image/jpeg", "image/webp", "image/gif"})
_AUDIO_MIME_TYPES = frozenset(
    {
        "audio/wav",
        "audio/mpeg",
        "audio/mp4",
        "audio/m4a",
        "audio/aac",
        "audio/flac",
        "audio/ogg",
        "audio/opus",
        "audio/amr",
        "audio/webm",
        "audio/x-ms-wma",
    }
)


@dataclass(frozen=True)
class Attachment:
    filename: str
    mime_type: str
    content: bytes = field(repr=False)


def _filename(raw: str | None, index: int) -> str:
    name = (raw or "").replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(char for char in name if not unicodedata.category(char).startswith("C"))
    name = name.strip(" .")
    # QCA 文件名按 UTF-8 字节计数。留出服务端规范化的余量。
    return name.encode()[:200].decode("utf-8", errors="ignore") or f"attachment-{index}.txt"


def load_attachments(
    raw: object,
    namespace: str,
    *,
    transport: httpx2.BaseTransport | None = None,
) -> list[Attachment]:
    """先校验整批输入。再限量读取。仅接受 SDK File。不自行解析任意 URL 字典。"""
    if namespace not in ("forward", "cloud"):
        raise ValueError("invalid session namespace")
    if raw is None or raw == "":
        return []
    if not isinstance(raw, list) or any(not isinstance(item, File) for item in raw):
        raise ValueError("attachments must be a Dify file list such as sys.files")
    for item in raw:
        if item.size is not None and (item.size < 0 or item.size > MAX_FILE_BYTES):
            raise ValueError("Each attachment must stay within the 500 MiB limit")
    attachments = []
    with httpx2.Client(
        timeout=_TIMEOUT,
        follow_redirects=False,
        trust_env=False,
        transport=transport,
    ) as http:
        for index, item in enumerate(raw, 1):
            content = _read_file(http, item, MAX_FILE_BYTES)
            mime_type = (item.mime_type or "").split(";", 1)[0].strip().lower()
            if not re.fullmatch(r"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+", mime_type):
                mime_type = "application/octet-stream"
            attachments.append(Attachment(_filename(item.filename, index), mime_type, content))
    return attachments


def _read_file(http: httpx2.Client, item: File, limit: int) -> bytes:
    """Dify 内网文件地址也合法。独立客户端不携带 PAT。错误不回显签名 URL。"""
    deadline = time.monotonic() + 120
    content = bytearray()
    try:
        url = httpx2.URL(item.url)
        if (
            url.scheme not in ("http", "https")
            or not url.host
            or url.userinfo
            or url.fragment
            or any(ord(char) < 33 for char in item.url)
        ):
            raise ValueError("The Dify attachment URL is invalid. Check the FILES_URL setting")
        with http.stream("GET", url, headers={"Accept-Encoding": "identity"}) as response:
            if response.status_code != 200:
                raise RuntimeError(f"Reading the Dify attachment failed [{response.status_code}]")
            length = response.headers.get("Content-Length")
            if length is not None:
                try:
                    size = int(length)
                except ValueError:
                    raise RuntimeError("The Dify attachment length is invalid") from None
                if size < 0 or size > limit:
                    raise ValueError("The attachment exceeds the 500 MiB QCA API limit")
            for chunk in response.iter_bytes(chunk_size=64 * 1024):
                if time.monotonic() >= deadline:
                    raise RuntimeError("Reading the Dify attachment timed out")
                if len(content) + len(chunk) > limit:
                    raise ValueError("The attachment exceeds the 500 MiB QCA API limit")
                content.extend(chunk)
    except (httpx2.HTTPError, httpx2.InvalidURL):
        raise RuntimeError(
            "A network error occurred reading the Dify attachment. Check the FILES_URL setting"
        ) from None
    if item.size is not None and len(content) != item.size:
        raise RuntimeError("The Dify attachment was read incompletely. Re-upload the file")
    return bytes(content)


def mount_attachments(
    client: QoderClient,
    session_id: str,
    attachments: list[Attachment],
    *,
    identity_id: str | None = None,
) -> list[dict]:
    """逐个上传并挂载。同名文件用 file_id 隔离。失败不伪装成成功或自动重发任务。"""
    mounted: list[dict] = []
    pending_file_id = None
    try:
        for item in attachments:
            uploaded = client.upload_file(
                item.filename,
                item.content,
                mime_type=item.mime_type,
                identity_id=identity_id,
            )
            file_id = uploaded.get("id") if isinstance(uploaded, dict) else None
            if not isinstance(file_id, str) or not re.fullmatch(r"file_[a-zA-Z0-9_-]+", file_id):
                raise RuntimeError("The QCA upload response has no valid file_id")
            pending_file_id = file_id
            path = f"/data/attachments/{file_id}/{item.filename}"
            resource = client.add_session_file(session_id, file_id, mount_path=path)
            actual_path = resource.get("mount_path") if isinstance(resource, dict) else None
            if (
                not isinstance(resource, dict)
                or resource.get("file_id") != file_id
                or not isinstance(actual_path, str)
                or not actual_path.startswith("/")
                or any(unicodedata.category(char).startswith("C") for char in actual_path)
            ):
                raise RuntimeError("The QCA mount response did not confirm the attachment")
            mounted.append(
                {
                    "file_id": file_id,
                    "filename": item.filename,
                    "mount_path": actual_path,
                    "size_bytes": len(item.content),
                    "mime_type": item.mime_type,
                }
            )
            pending_file_id = None
    except (QoderApiError, httpx2.HTTPError, RuntimeError, ValueError) as exc:
        if isinstance(exc, ValueError):
            reason = "Invalid QCA response format"
        else:
            reason = (
                str(exc)
                if isinstance(exc, (QoderApiError, RuntimeError))
                else "A QCA network error occurred"
            )
        pending = f"; unconfirmed mount file_id={pending_file_id}" if pending_file_id else ""
        raise RuntimeError(
            f"Attachment processing failed. session_id={session_id}."
            f" Confirmed mounts {len(mounted)}/{len(attachments)}{pending}."
            f" {reason}. No task was sent; check the session resources and resume this session"
        ) from None
    return mounted


def _is_inline_media(mime_type: str) -> bool:
    return mime_type in _IMAGE_MIME_TYPES or mime_type in _AUDIO_MIME_TYPES


def prepare_turn_attachments(
    client: QoderClient,
    session_id: str,
    attachments: list[Attachment],
    *,
    identity_id: str | None = None,
) -> list[dict]:
    """上传本轮附件: 图片/音频仅上传供消息内容块引用, 其他文件再挂载到会话。

    图片和音频通过 user.message 的 image/audio 内容块直接送给 Agent, 不依赖
    文件挂载; 其余文件仍需挂载到工作区并在文本消息中附带路径。失败时明确
    提示尚未发送任务, 避免任务在缺少附件的情况下启动。
    """
    prepared: list[dict] = []
    pending_file_id = None
    try:
        for item in attachments:
            uploaded = client.upload_file(
                item.filename,
                item.content,
                mime_type=item.mime_type,
                identity_id=identity_id,
            )
            file_id = uploaded.get("id") if isinstance(uploaded, dict) else None
            if not isinstance(file_id, str) or not re.fullmatch(
                r"file_[a-zA-Z0-9_-]+", file_id
            ):
                raise RuntimeError("The QCA upload response has no valid file_id")
            pending_file_id = file_id
            mount_path = None
            if not _is_inline_media(item.mime_type):
                path = f"/data/attachments/{file_id}/{item.filename}"
                resource = client.add_session_file(session_id, file_id, mount_path=path)
                actual_path = resource.get("mount_path") if isinstance(resource, dict) else None
                if (
                    not isinstance(resource, dict)
                    or resource.get("file_id") != file_id
                    or not isinstance(actual_path, str)
                    or not actual_path.startswith("/")
                    or any(
                        unicodedata.category(char).startswith("C")
                        for char in actual_path
                    )
                ):
                    raise RuntimeError("The QCA mount response did not confirm the attachment")
                mount_path = actual_path
            prepared.append(
                {
                    "file_id": file_id,
                    "filename": item.filename,
                    "mount_path": mount_path,
                    "size_bytes": len(item.content),
                    "mime_type": item.mime_type,
                }
            )
            pending_file_id = None
    except (QoderApiError, httpx2.HTTPError, RuntimeError, ValueError) as exc:
        if isinstance(exc, ValueError):
            reason = "Invalid QCA response format"
        else:
            reason = (
                str(exc)
                if isinstance(exc, (QoderApiError, RuntimeError))
                else "A QCA network error occurred"
            )
        pending = f"; unconfirmed file_id={pending_file_id}" if pending_file_id else ""
        raise RuntimeError(
            f"Attachment processing failed. session_id={session_id}."
            f" Processed {len(prepared)}/{len(attachments)}{pending}."
            f" {reason}. No task was sent; check the file or session state and retry"
        ) from None
    return prepared


def build_user_content(prompt_text: str, mounted: list[dict]) -> list[dict]:
    """构造 user.message 的 content block 数组。

    文本提问始终保留; 支持的图片/音频以 ``source.file.file_id`` 内容块加入;
    其他已挂载文件把路径追加到文本块, 让 Agent 知道读取哪个工作区文件。
    """
    blocks: list[dict] = []
    paths: list[str] = []
    for item in mounted:
        file_id = item.get("file_id")
        if not isinstance(file_id, str) or not re.fullmatch(r"file_[a-zA-Z0-9_-]+", file_id):
            raise ValueError("The attachment metadata has no valid file_id")
        mime_type = item.get("mime_type")
        if mime_type in _IMAGE_MIME_TYPES:
            blocks.append({"type": "image", "source": {"type": "file", "file_id": file_id}})
        elif mime_type in _AUDIO_MIME_TYPES:
            blocks.append({"type": "audio", "source": {"type": "file", "file_id": file_id}})
        else:
            path = item.get("mount_path")
            if not isinstance(path, str) or not path:
                raise ValueError("A non-image, non-audio attachment has no mount path")
            paths.append(path)
    text = prompt_text
    if paths:
        text = (
            f"{prompt_text}\n\n"
            "Attached files mounted in the session workspace:\n"
            + "\n".join(f"- {path}" for path in paths)
        )
    return [{"type": "text", "text": text}, *blocks]
