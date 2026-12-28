"""Tests for provider.qca_tool: credential validation stays local."""

import pytest
from dify_plugin.errors.tool import ToolProviderCredentialValidationError

from lib import credentials
from provider import qca_tool

_CREDENTIALS = {
    "qoder_pat": "pat_test",
    "base_url": "https://api.qoder.com/api/v1",
    "auto_approve_tool_confirmations": True,
}


def test_validate_credentials_makes_no_network_call():
    # A probe would have to reach the base_url, and this one has nothing
    # listening. Validation is a local model parse, so it passes and the PAT
    # is proven on the first node run, where the mode picks the namespace.
    credentials = dict(_CREDENTIALS, base_url="https://127.0.0.1:1/api/v1")

    qca_tool.QcaToolProvider()._validate_credentials(credentials)


def test_validate_credentials_missing_fields():
    with pytest.raises(ToolProviderCredentialValidationError, match="qoder_pat"):
        qca_tool.QcaToolProvider()._validate_credentials(
            {"base_url": "https://api.qoder.com/api/v1"}
        )


@pytest.mark.parametrize("model", [credentials.ClientCredentials, credentials.QcaCredentials])
def test_old_credentials_use_default_sse_limit(model):
    assert model.model_validate(_CREDENTIALS).sse_max_event_size_mb == 8


@pytest.mark.parametrize(
    ("value", "expected"),
    [(None, 8), ("", 8), ("  ", 8), (1, 1), ("1", 1), (8, 8), (" 16 ", 16), (64, 64), ("64", 64)],
)
def test_sse_limit_accepts_bounded_integers_and_empty_values(value, expected):
    raw = dict(_CREDENTIALS, sse_max_event_size_mb=value)
    qca_tool.QcaToolProvider()._validate_credentials(raw)
    assert credentials.parse_qca_credentials(raw).sse_max_event_size_mb == expected


@pytest.mark.parametrize(
    "value", [0, -1, 65, "0", "65", "-1", 1.0, 1.5, "1.5", True, False, "unlimited", "None", {}]
)
def test_sse_limit_rejects_invalid_values_without_leaking_credentials(value):
    raw = dict(_CREDENTIALS, sse_max_event_size_mb=value)
    with pytest.raises(ToolProviderCredentialValidationError, match="sse_max_event_size_mb") as exc:
        qca_tool.QcaToolProvider()._validate_credentials(raw)
    assert "pat_test" not in str(exc.value)
    with pytest.raises(ValueError, match="sse_max_event_size_mb"):
        credentials.parse_qca_credentials(raw)


@pytest.mark.parametrize("namespace", ["forward", "cloud"])
def test_build_client_passes_sse_limit_in_bytes(monkeypatch, namespace):
    seen = {}
    sentinel = object()

    def client_factory(pat, **kwargs):
        seen.update(kwargs)
        return sentinel

    monkeypatch.setattr(credentials, "QoderClient", client_factory)
    parsed = credentials.parse_qca_credentials(dict(_CREDENTIALS, sse_max_event_size_mb="16"))
    assert credentials.build_client(parsed, session_namespace=namespace) is sentinel
    assert seen["session_namespace"] == namespace
    assert seen["sse_max_event_size_bytes"] == 16 * 1024 * 1024



def test_validate_credentials_rejects_a_plain_http_base_url():
    with pytest.raises(ToolProviderCredentialValidationError, match="base_url"):
        qca_tool.QcaToolProvider()._validate_credentials(
            dict(_CREDENTIALS, base_url="http://api.qoder.com/api/v1")
        )
