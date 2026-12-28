"""Tests for bridge error classification and credential validation."""

import pytest
from pydantic import ValidationError

from lib import session_bridge
from lib.credentials import ClientCredentials, QcaCredentials, build_client
from lib.qoder_client import DEFAULT_BASE_URL, QoderApiError


def test_auth_error_classification():
    error = session_bridge.bridge_error_from_api(QoderApiError(401, "authentication_error", None))
    assert isinstance(error, session_bridge.BridgeAuthenticationError)
    assert error.status_code == 401


def test_forbidden_maps_to_auth():
    error = session_bridge.bridge_error_from_api(QoderApiError(403, "permission_error", None))
    assert isinstance(error, session_bridge.BridgeAuthenticationError)


def test_not_found_classification():
    error = session_bridge.bridge_error_from_api(
        QoderApiError(404, "not_found_error", "template_not_found")
    )
    assert isinstance(error, session_bridge.BridgeNotFoundError)
    assert error.error_code == "template_not_found"


def test_turn_already_running_is_clean_typed_error():
    error = session_bridge.bridge_error_from_api(
        QoderApiError(409, "conflict_error", "turn_already_running")
    )
    assert isinstance(error, session_bridge.TurnAlreadyRunningError)
    assert isinstance(error, session_bridge.BridgeConflictError)


def test_other_conflicts_stay_generic():
    error = session_bridge.bridge_error_from_api(
        QoderApiError(409, "conflict_error", "session_archived")
    )
    assert type(error) is session_bridge.BridgeConflictError


def test_rate_limit_and_server_errors():
    rate = session_bridge.bridge_error_from_api(QoderApiError(429, "rate_limit", None))
    server = session_bridge.bridge_error_from_api(QoderApiError(502, "bad_gateway", None))
    assert isinstance(rate, session_bridge.BridgeRateLimitError)
    assert isinstance(server, session_bridge.BridgeServerError)


def test_error_messages_carry_no_bodies():
    error = session_bridge.bridge_error_from_api(
        QoderApiError(400, "invalid_request_error", "invalid_event")
    )
    assert str(error) == "qoder api error [400]: invalid_request_error invalid_event"


def test_credentials_parse_switch_strings():
    base = {
        "qoder_pat": "pat",
        "identity_external_id": "ext",
        "template_id": "tmpl",
    }
    off = QcaCredentials.model_validate({**base, "auto_approve_tool_confirmations": "false"})
    assert off.auto_approve_tool_confirmations is False
    on = QcaCredentials.model_validate({**base, "auto_approve_tool_confirmations": "on"})
    assert on.auto_approve_tool_confirmations is True
    assert QcaCredentials.model_validate(base).auto_approve_tool_confirmations is True


def test_credentials_parse_rejects_garbage_flag():
    with pytest.raises(ValidationError):
        QcaCredentials.model_validate(
            {
                "qoder_pat": "pat",
                "identity_external_id": "ext",
                "template_id": "tmpl",
                "auto_approve_tool_confirmations": "garbage",
            }
        )


def test_credentials_require_pat():
    with pytest.raises(ValidationError):
        ClientCredentials.model_validate({})


def test_build_client_defaults_base_url():
    client = build_client(ClientCredentials(qoder_pat="pat"))
    assert client._base_url == DEFAULT_BASE_URL + "/"


def test_build_client_honors_custom_base_url():
    creds = ClientCredentials(qoder_pat="pat", base_url="https://example.test/v1")
    client = build_client(creds)
    assert client._base_url == "https://example.test/v1/"


def test_credentials_reject_non_https_base_url():
    with pytest.raises(ValidationError):
        ClientCredentials(qoder_pat="pat", base_url="http://example.test/v1")
