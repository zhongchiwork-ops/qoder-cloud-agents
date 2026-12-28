"""Typed Dify credential set for the QCA bridge.

Pydantic is the single validation boundary: each entry point parses the raw
Dify credential dict once into a model, and everything downstream only
handles typed fields.
"""

from pydantic import BaseModel, Field, ValidationError, field_validator

from lib.qoder_client import (
    DEFAULT_BASE_URL,
    DEFAULT_SSE_MAX_EVENT_SIZE_BYTES,
    FORWARD_SESSION_NAMESPACE,
    MAX_SSE_EVENT_SIZE_BYTES,
    QoderClient,
)

__all__ = [
    "ClientCredentials",
    "QcaCredentials",
    "build_client",
    "parse_qca_credentials",
]


class ClientCredentials(BaseModel):
    """Credentials needed to reach the QCA API: PAT plus optional base URL."""

    qoder_pat: str
    base_url: str = DEFAULT_BASE_URL
    sse_max_event_size_mb: int = Field(
        default=DEFAULT_SSE_MAX_EVENT_SIZE_BYTES // (1024 * 1024),
        ge=1,
        le=MAX_SSE_EVENT_SIZE_BYTES // (1024 * 1024),
    )

    @field_validator("sse_max_event_size_mb", mode="before")
    @classmethod
    def _sse_limit(cls, value: object) -> int:
        # 兼容旧授权及 Dify 可选文本字段的空值。禁止小数、布尔值和无限制配置。
        if value is None or (isinstance(value, str) and not value.strip()):
            return DEFAULT_SSE_MAX_EVENT_SIZE_BYTES // (1024 * 1024)
        if type(value) is int:
            return value
        if isinstance(value, str) and value.strip().isascii() and value.strip().isdecimal():
            return int(value.strip())
        raise ValueError("sse_max_event_size_mb must be an integer from 1 to 64")

    @field_validator("base_url")
    @classmethod
    def _https_only(cls, value: str) -> str:
        if not value.lower().startswith("https://"):
            raise ValueError("base_url must start with https://")
        return value


class QcaCredentials(ClientCredentials):
    """Provider credential set of one qca tool provider instance.

    What a node points at lives on the node instead — template and identity
    in Forward mode, agent and environment in Managed — so one provider
    backs nodes in both modes at once.
    """

    auto_approve_tool_confirmations: bool = True
    session_title: str | None = None


def build_client(
    credentials: ClientCredentials,
    *,
    session_namespace: str = FORWARD_SESSION_NAMESPACE,
) -> QoderClient:
    """Client for the QCA API over validated credentials.

    ``session_namespace`` comes from the tool node's mode, not from the
    credentials: one provider backs both Forward and Managed nodes.
    """
    return QoderClient(
        credentials.qoder_pat,
        base_url=credentials.base_url,
        session_namespace=session_namespace,
        sse_max_event_size_bytes=credentials.sse_max_event_size_mb * 1024 * 1024,
    )


def parse_qca_credentials(raw: dict) -> QcaCredentials:
    """Typed credential set; malformed fields stay clean Dify errors."""
    try:
        return QcaCredentials.model_validate(dict(raw))
    except ValidationError as exc:
        fields = ", ".join(str(error["loc"][0]) for error in exc.errors())
        raise ValueError(f"invalid tool credentials: {fields}") from exc
