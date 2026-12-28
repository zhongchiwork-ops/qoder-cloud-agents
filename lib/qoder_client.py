"""Trimmed synchronous client for the Qoder Cloud Agents API.

面向 Dify 插件所需的身份、模板、会话和文件接口。
请求与响应均使用字典。每个方法对应一个接口。

Sessions live in two sibling namespaces that expose the same endpoints and
the same event model: ``forward/sessions`` for Forward mode and
``cloud/sessions`` for Managed mode. ``session_namespace`` picks the one an
instance addresses, so every session method below is shared. Identities and
templates exist in Forward only and stay hardcoded.

Retry policy: HTTP 429/503/5xx and transport failures are retried with
exponential backoff of 1s, 2s, 4s — up to 3 retries. A 409
idempotency_key_in_progress means a replayed write raced its own still-running
first attempt, so it is retried on a slower 5s, 10s, 20s backoff. Reads retry
freely; unsafe writes carry an ``Idempotency-Key`` header that stays constant
across retries so replaying them is safe.

Error values never carry upstream response bodies (they may echo request
fields); only the status code and the upstream error type/code are exposed.
"""

import json
import time
import uuid
from collections.abc import Callable
from typing import Any, Self

import httpx2

__all__ = [
    "DEFAULT_BASE_URL",
    "DEFAULT_SSE_MAX_EVENT_SIZE_BYTES",
    "FORWARD_SESSION_NAMESPACE",
    "MANAGED_SESSION_NAMESPACE",
    "MAX_SSE_EVENT_SIZE_BYTES",
    "EventStream",
    "QoderApiError",
    "QoderClient",
]

DEFAULT_BASE_URL = "https://api.qoder.com/api/v1"

# 默认 8 MiB。最大允许配置 64 MiB。避免无限制缓冲超大事件。
DEFAULT_SSE_MAX_EVENT_SIZE_BYTES = 8 * 1024 * 1024
MAX_SSE_EVENT_SIZE_BYTES = 64 * 1024 * 1024

# The two session namespaces under the base URL. Forward addresses sessions
# bound to a template; Managed addresses sessions bound to an agent. Values
# are the literal URL segments.
FORWARD_SESSION_NAMESPACE = "forward"
MANAGED_SESSION_NAMESPACE = "cloud"
_SESSION_NAMESPACES = frozenset({FORWARD_SESSION_NAMESPACE, MANAGED_SESSION_NAMESPACE})

# Backoff delays between retries: retry 1 after 1s, retry 2 after 2s, retry 3 after 4s.
_BACKOFF_DELAYS = (1.0, 2.0, 4.0)

# A 409 idempotency_key_in_progress means the first attempt of this same write
# is still executing upstream (the retry raced it after a timeout or 5xx).
# It can stay in flight for tens of seconds, so this case waits longer than
# the standard backoff. Same length as _BACKOFF_DELAYS: one delay per retry.
_IDEMPOTENCY_BACKOFF_DELAYS = (5.0, 10.0, 20.0)

# Heartbeats on SSE streams arrive roughly every 15 seconds, so the stream
# read timeout must sit well above that interval.
_STREAM_TIMEOUT = httpx2.Timeout(connect=10.0, read=120.0, write=30.0, pool=10.0)
_DEFAULT_TIMEOUT = httpx2.Timeout(connect=10.0, read=60.0, write=30.0, pool=10.0)


class QoderApiError(RuntimeError):
    """Non-2xx response; carries the status code and upstream error type/code only."""

    def __init__(
        self,
        status_code: int,
        error_type: str | None = None,
        error_code: str | None = None,
    ):
        parts = [f"qoder api error [{status_code}]"]
        if error_type is not None:
            parts.append(error_type)
        if error_code is not None:
            parts.append(error_code)
        super().__init__(": ".join(parts))
        self.status_code = status_code
        self.error_type = error_type
        self.error_code = error_code


def _parse_api_error(status_code: int, body: str) -> QoderApiError:
    """Extract type/code from the upstream error body without echoing the body."""
    error_type: str | None = None
    error_code: str | None = None
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, ValueError):
        payload = None
    if isinstance(payload, dict):
        source = payload.get("error")
        if not isinstance(source, dict):
            source = payload
        raw_type = source.get("type")
        raw_code = source.get("code")
        if isinstance(raw_type, str):
            error_type = raw_type
        if isinstance(raw_code, str):
            error_code = raw_code
    return QoderApiError(status_code, error_type, error_code)


def _non_empty_params(params: dict[str, Any] | None) -> dict[str, Any] | None:
    """httpx2 skips None params, so an absent/empty mapping stays None."""
    if params is None or len(params) == 0:
        return None
    return params


def _retryable_status(status_code: int) -> bool:
    return status_code == 429 or status_code == 503 or status_code >= 500


def _retry_after_seconds(result: object) -> float | None:
    """Seconds from a numeric Retry-After header on the result, if any."""
    if not isinstance(result, httpx2.Response):
        return None
    raw = result.headers.get("Retry-After")
    if raw is None:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _validate_sse_event_size(value: int) -> int:
    if type(value) is not int or not 1 <= value <= MAX_SSE_EVENT_SIZE_BYTES:
        raise ValueError("sse_max_event_size_bytes must be an integer from 1 to 67108864")
    return value


class EventStream:
    """Owned SSE response; context-managed, iterates ServerSentEvent values."""

    def __init__(
        self,
        response: httpx2.Response,
        *,
        max_event_size: int = DEFAULT_SSE_MAX_EVENT_SIZE_BYTES,
    ):
        self._events = httpx2.EventSource(
            response, max_event_size=_validate_sse_event_size(max_event_size)
        )
        self._response = response

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self._response.close()

    def __iter__(self):
        return iter(self._events)


class QoderClient:
    """Synchronous PAT-authenticated client over httpx2 (context-managed).

    ``session_namespace`` selects which sibling session namespace the session
    methods address; identity and template methods are Forward-only either
    way.
    """

    def __init__(
        self,
        pat: str,
        *,
        base_url: str = DEFAULT_BASE_URL,
        session_namespace: str = FORWARD_SESSION_NAMESPACE,
        timeout: httpx2.Timeout = _DEFAULT_TIMEOUT,
        sse_max_event_size_bytes: int = DEFAULT_SSE_MAX_EVENT_SIZE_BYTES,
        transport: httpx2.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        if session_namespace not in _SESSION_NAMESPACES:
            raise ValueError(f"unknown session namespace: {session_namespace}")
        self._pat = pat
        self._base_url = base_url.removesuffix("/") + "/"
        self._session_ns = session_namespace
        self._timeout = timeout
        self._sse_max_event_size_bytes = _validate_sse_event_size(sse_max_event_size_bytes)
        self._transport = transport
        self._sleep = sleep

    def __enter__(self) -> Self:
        kwargs: dict[str, Any] = {
            "base_url": self._base_url,
            "headers": {"Authorization": f"Bearer {self._pat}"},
            "timeout": self._timeout,
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        self._http = httpx2.Client(**kwargs)
        return self

    def __exit__(self, *exc: object) -> None:
        self._http.close()

    @property
    def session_namespace(self) -> str:
        """Which session namespace this instance addresses.

        Callers assembling a create body need it to check the body they built
        matches the namespace it is about to be posted to.
        """
        return self._session_ns

    # ------------------------------------------------------------- plumbing

    @staticmethod
    def _params(**query: Any) -> dict[str, Any]:
        return {k: v for k, v in query.items() if v is not None}

    def _execute[RespT](
        self,
        action: Callable[[], RespT],
        *,
        retry_delays: Callable[[RespT], tuple[float, ...] | None],
        finalize_error: Callable[[RespT], None],
    ) -> RespT:
        """Run an HTTP action with the documented retry/backoff policy.

        ``retry_delays`` returns the backoff schedule for a retryable error
        result, or None when the result is final (success or terminal error).
        Schedules carry one delay per retry, matching ``_BACKOFF_DELAYS``.
        """
        attempts = len(_BACKOFF_DELAYS) + 1
        for attempt in range(attempts):
            try:
                result = action()
            except httpx2.TransportError:
                if attempt == attempts - 1:
                    raise
                self._sleep(_BACKOFF_DELAYS[attempt])
                continue
            delays = retry_delays(result)
            if delays is None:
                return result
            if attempt == attempts - 1:
                finalize_error(result)
            retry_delay = delays[attempt]
            # Honor Retry-After when the server asks for a longer wait.
            retry_after = _retry_after_seconds(result)
            if retry_after is not None and retry_after > retry_delay:
                retry_delay = retry_after
            self._sleep(retry_delay)
        raise AssertionError("unreachable retry loop exit")

    def _send_response(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        content: bytes | None = None,
    ) -> httpx2.Response:
        def action() -> httpx2.Response:
            return self._http.request(
                method, path, json=json_body, params=params, headers=headers, content=content
            )

        def finalize(resp: httpx2.Response) -> None:
            raise _parse_api_error(resp.status_code, resp.text)

        def retryable(resp: httpx2.Response) -> tuple[float, ...] | None:
            if _retryable_status(resp.status_code):
                return _BACKOFF_DELAYS
            if resp.status_code == 409:
                error = _parse_api_error(resp.status_code, resp.text)
                if error.error_code == "idempotency_key_in_progress":
                    # Only reachable on a replayed write: the key is fresh
                    # per _post, so the conflict is with our own first
                    # attempt, still running upstream. Replaying the same
                    # key once it finishes returns the original result.
                    return _IDEMPOTENCY_BACKOFF_DELAYS
            return None

        resp = self._execute(
            action,
            retry_delays=retryable,
            finalize_error=finalize,
        )
        if resp.status_code >= 400:
            raise _parse_api_error(resp.status_code, resp.text)
        return resp

    def _send(
        self,
        method: str,
        path: str,
        *,
        json_body: Any = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        content: bytes | None = None,
    ) -> dict:
        return self._send_response(
            method,
            path,
            json_body=json_body,
            params=params,
            headers=headers,
            content=content,
        ).json()

    def get_json(
        self, path: str, params: dict[str, Any] | None = None
    ) -> tuple[int, dict]:
        """Documented GET endpoint: (HTTP status code, parsed JSON body)."""
        resp = self._send_response("GET", path, params=_non_empty_params(params))
        return resp.status_code, resp.json()

    def post_json(
        self,
        path: str,
        body: dict | None = None,
        params: dict[str, Any] | None = None,
    ) -> tuple[int, dict]:
        """Documented POST endpoint: (HTTP status code, parsed JSON body)."""
        # Unsafe write: idempotency key stays constant across retries.
        headers = {"Idempotency-Key": uuid.uuid4().hex}
        resp = self._send_response(
            "POST",
            path,
            json_body=body if body is not None else {},
            params=_non_empty_params(params),
            headers=headers,
        )
        return resp.status_code, resp.json()

    def _get(self, path: str, params: dict[str, Any] | None = None) -> dict:
        return self._send("GET", path, params=_non_empty_params(params))

    def _post(
        self,
        path: str,
        body: dict | None = None,
        params: dict[str, Any] | None = None,
    ) -> dict:
        # Unsafe write: idempotency key stays constant across retries.
        headers = {"Idempotency-Key": uuid.uuid4().hex}
        return self._send(
            "POST", path, json_body=body if body is not None else {}, params=params, headers=headers
        )

    def _stream(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        last_event_id: str | None = None,
        *,
        extra_headers: dict[str, str] | None = None,
        timeout: httpx2.Timeout | None = None,
    ) -> httpx2.Response:
        """SSE endpoints: caller owns the response (iterate the EventStream)."""
        headers = {"Accept": "text/event-stream"}
        if last_event_id is not None:
            headers["Last-Event-ID"] = last_event_id
        if extra_headers is not None:
            headers.update(extra_headers)

        def action() -> httpx2.Response:
            req = self._http.build_request(
                "GET",
                path,
                params=_non_empty_params(params),
                headers=headers,
                extensions={"timeout": (timeout or _STREAM_TIMEOUT).as_dict()},
            )
            return self._http.send(req, stream=True)

        def retryable(resp: httpx2.Response) -> tuple[float, ...] | None:
            if resp.status_code >= 400 and _retryable_status(resp.status_code):
                # The streamed response is discarded before the retry: close
                # it so the pooled connection is released instead of leaking.
                resp.close()
                return _BACKOFF_DELAYS
            return None

        def finalize(resp: httpx2.Response) -> None:
            body = resp.read().decode(errors="replace")
            resp.close()
            raise _parse_api_error(resp.status_code, body)

        resp = self._execute(action, retry_delays=retryable, finalize_error=finalize)
        if resp.status_code >= 400:
            body = resp.read().decode(errors="replace")
            resp.close()
            raise _parse_api_error(resp.status_code, body)
        return resp

    # ------------------------------------------------------------ identities

    def list_identities(self, **query: Any) -> dict:
        return self._get("forward/identities", self._params(**query))

    def create_identity(self, body: dict) -> dict:
        return self._post("forward/identities", body)

    # ------------------------------------------------------------- templates

    def list_templates(self, **query: Any) -> dict:
        return self._get("forward/templates", self._params(**query))

    def get_template(self, template_id: str) -> dict:
        return self._get(f"forward/templates/{template_id}")

    # ---------------------------------------------------------------- files

    def _file_params(self, identity_id: str | None) -> dict[str, Any]:
        if identity_id is not None and self._session_ns != FORWARD_SESSION_NAMESPACE:
            raise ValueError("identity_id only applies to the Forward file endpoints")
        return self._params(identity_id=identity_id)

    def _file_path(self, file_id: str) -> str:
        # 文件 ID 必须是单一路径段。禁止借此请求其他 API。
        if not file_id or any(
            not (char.isascii() and (char.isalnum() or char in "_-")) for char in file_id
        ):
            raise ValueError("invalid tool parameter: file_id")
        return f"{self._session_ns}/files/{file_id}"

    def get_file(self, file_id: str, *, identity_id: str | None = None) -> dict:
        """获取文件元数据。Forward PAT 可指定文件所属身份。"""
        return self._get(self._file_path(file_id), self._file_params(identity_id))

    def get_file_content_link(self, file_id: str, *, identity_id: str | None = None) -> dict:
        """获取临时下载地址的 JSON。不在带 PAT 的客户端上下载二进制。"""
        return self._get(f"{self._file_path(file_id)}/content", self._file_params(identity_id))

    def upload_file(
        self,
        filename: str,
        content: bytes,
        *,
        mime_type: str = "application/octet-stream",
        identity_id: str | None = None,
    ) -> dict:
        """上传输入附件。固定 multipart 字节及幂等键。重试不改变 boundary。"""
        params = self._file_params(identity_id)
        request = self._http.build_request(
            "POST",
            f"{self._session_ns}/files",
            data={"name": filename},
            files={"file": (filename, content, mime_type)},
        )
        body = request.read()
        return self._send(
            "POST",
            f"{self._session_ns}/files",
            content=body,
            params=params,
            headers={
                "Content-Type": request.headers["Content-Type"],
                "Idempotency-Key": uuid.uuid4().hex,
            },
        )

    def upload_file_raw(
        self,
        filename: str,
        content: bytes,
        *,
        mime_type: str = "application/octet-stream",
        identity_id: str | None = None,
        name: str | None = None,
        metadata: dict | None = None,
        purpose: str | None = None,
    ) -> tuple[int, dict]:
        """Upload with documented optional form fields; returns (status, File object)."""
        params = self._file_params(identity_id)
        data: dict[str, str] = {}
        if name is not None:
            data["name"] = name
        if metadata is not None:
            data["metadata"] = json.dumps(metadata, ensure_ascii=False)
        if purpose is not None:
            data["purpose"] = purpose
        request = self._http.build_request(
            "POST",
            f"{self._session_ns}/files",
            data=data or None,
            files={"file": (filename, content, mime_type)},
        )
        body = request.read()
        resp = self._send_response(
            "POST",
            f"{self._session_ns}/files",
            content=body,
            params=params,
            headers={
                "Content-Type": request.headers["Content-Type"],
                "Idempotency-Key": uuid.uuid4().hex,
            },
        )
        return resp.status_code, resp.json()

    def add_session_file(self, session_id: str, file_id: str, *, mount_path: str) -> dict:
        """为新建或续接会话挂载一个文件。不发送任务或修改 Agent 配置。"""
        self._file_path(file_id)
        if not session_id or any(
            not (char.isascii() and (char.isalnum() or char in "_-")) for char in session_id
        ):
            raise ValueError("invalid tool parameter: session_id")
        return self._post(
            f"{self._sessions}/{session_id}/resources",
            {"type": "file", "file_id": file_id, "mount_path": mount_path},
        )

    # -------------------------------------------------------------- sessions
    # The create body differs per namespace and is assembled by the caller:
    # Forward takes identity_id + template_id, Managed takes agent +
    # environment_id. Both take title, metadata, config, resources. Do NOT
    # set incremental_streaming_enabled — it switches the session to legacy
    # streaming and disables event_deltas[]. Every other endpoint below is
    # identical across the two namespaces.

    @property
    def _sessions(self) -> str:
        """Collection path of the session namespace this instance addresses."""
        return f"{self._session_ns}/sessions"

    def create_session(self, body: dict) -> dict:
        return self._post(self._sessions, body)

    def list_sessions(
        self,
        *,
        identity_ids: str | None = None,
        template_id: str | None = None,
        source_type: str | None = None,
        order: str | None = None,
        limit: int | None = None,
        after_id: str | None = None,
    ) -> dict:
        # No tool node calls this yet; kept because a session-scanning node
        # is the obvious next step and the filters below are the documented
        # ones to build it on.
        #
        # Forward-only: the filters below are the documented ones for
        # GET /forward/sessions, which the Managed listing does not share, so
        # this stays pinned to the forward namespace. Neither listing supports
        # status or metadata filtering, so callers scan pages client-side.
        return self._get(
            "forward/sessions",
            self._params(
                identity_ids=identity_ids,
                template_id=template_id,
                source_type=source_type,
                order=order,
                limit=limit,
                after_id=after_id,
            ),
        )

    def get_session(self, session_id: str) -> dict:
        return self._get(f"{self._sessions}/{session_id}")

    def send_session_events(self, session_id: str, events: list[dict]) -> dict:
        return self._post(f"{self._sessions}/{session_id}/events", {"events": events})

    def list_events(
        self,
        session_id: str,
        *,
        event_type: str | None = None,
        order: str | None = None,
        limit: int | None = None,
        after_id: str | None = None,
    ) -> dict:
        params = self._params(order=order, limit=limit, after_id=after_id)
        if event_type is not None:
            params["type"] = event_type
        return self._get(f"{self._sessions}/{session_id}/events", params)

    def stream_session_events(
        self,
        session_id: str,
        *,
        event_deltas: list[str] | None = None,
        last_event_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
        timeout: httpx2.Timeout | None = None,
        **query: Any,
    ) -> EventStream:
        response = self.open_session_event_stream(
            session_id,
            event_deltas=event_deltas,
            last_event_id=last_event_id,
            extra_headers=extra_headers,
            timeout=timeout,
            **query,
        )
        return EventStream(response, max_event_size=self._sse_max_event_size_bytes)

    def open_session_event_stream(
        self,
        session_id: str,
        *,
        event_deltas: list[str] | None = None,
        last_event_id: str | None = None,
        extra_headers: dict[str, str] | None = None,
        timeout: httpx2.Timeout | None = None,
        **query: Any,
    ) -> httpx2.Response:
        """Raw SSE response for API-mirror nodes that read frames themselves."""
        params = self._params(**query)
        if event_deltas is not None:
            params["event_deltas[]"] = event_deltas
        return self._stream(
            f"{self._sessions}/{session_id}/events/stream",
            params,
            last_event_id=last_event_id,
            extra_headers=extra_headers,
            timeout=timeout,
        )

    def cancel_session(self, session_id: str) -> dict:
        return self._post(f"{self._sessions}/{session_id}/cancel")

    def archive_session(self, session_id: str) -> dict:
        return self._post(f"{self._sessions}/{session_id}/archive")
