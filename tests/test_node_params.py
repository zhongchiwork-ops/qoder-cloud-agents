"""Tests for lib.node_params: the reads every tool shares."""

import pytest

from lib import node_params


def test_required_parameter_rejects_blank_and_missing():
    assert node_params.required_parameter({"template_id": "tmpl_1"}, "template_id") == (
        "tmpl_1"
    )
    # These fields take pasted ids, so clipboard whitespace around one is
    # dropped rather than sent on to 404 upstream.
    assert node_params.required_parameter({"template_id": " tmpl_1 "}, "template_id") == (
        "tmpl_1"
    )
    # Dify cannot tell an unset field from a blank one, so both must fail
    # with the parameter name in the message.
    with pytest.raises(ValueError, match="template_id"):
        node_params.required_parameter({"template_id": "   "}, "template_id")
    with pytest.raises(ValueError, match="template_id"):
        node_params.required_parameter({}, "template_id")


def test_optional_parameter_treats_blank_as_unset():
    assert node_params.optional_parameter({"tunnel_id": "tnl_1"}, "tunnel_id") == "tnl_1"
    assert node_params.optional_parameter({"tunnel_id": " tnl_1 "}, "tunnel_id") == "tnl_1"
    assert node_params.optional_parameter({"tunnel_id": ""}, "tunnel_id") is None
    assert node_params.optional_parameter({}, "tunnel_id") is None


def test_optional_id_list_splits_and_cleans_one_field():
    # Dify has no list type, so several ids share one string field.
    assert node_params.optional_id_list({"vault_ids": "v_1,v_2"}, "vault_ids") == (
        "v_1",
        "v_2",
    )
    # Spacing around the separators is the operator's, not part of an id,
    # and a half-edited field ends in one.
    assert node_params.optional_id_list(
        {"vault_ids": " v_1 , v_2 ,"}, "vault_ids"
    ) == ("v_1", "v_2")
    # Pasting a column of ids is the obvious way to fill the field.
    assert node_params.optional_id_list({"vault_ids": "v_1\nv_2"}, "vault_ids") == (
        "v_1",
        "v_2",
    )
    # Order survives and duplicates collapse, so the value reads back the
    # way it was typed.
    assert node_params.optional_id_list({"vault_ids": "v_2,v_1,v_2"}, "vault_ids") == (
        "v_2",
        "v_1",
    )
    # Blank and missing both mean no vault, never a list with an empty id.
    assert node_params.optional_id_list({"vault_ids": "  "}, "vault_ids") == ()
    assert node_params.optional_id_list({"vault_ids": ","}, "vault_ids") == ()
    assert node_params.optional_id_list({}, "vault_ids") == ()
    assert node_params.optional_id_list({"vault_ids": None}, "vault_ids") == ()


def test_optional_kv_map_parses_key_value_lines():
    field = "environment_variables"
    # One variable per line, split into name and value at the first '='.
    assert node_params.optional_kv_map(
        {field: "A=1\nB=2"}, field
    ) == (("A", "1"), ("B", "2"))
    # Whitespace around name and value is the operator's formatting, and a
    # half-edited field ends in a blank line.
    assert node_params.optional_kv_map(
        {field: " A = 1 \n B = 2 \n"}, field
    ) == (("A", "1"), ("B", "2"))
    # A value may itself contain '=' (a token, a base64 tail); only the
    # first one splits.
    assert node_params.optional_kv_map(
        {field: "TOKEN=ab=cd=="}, field
    ) == (("TOKEN", "ab=cd=="),)
    # A key given twice keeps its first position but takes the last value.
    assert node_params.optional_kv_map(
        {field: "A=1\nB=2\nA=3"}, field
    ) == (("A", "3"), ("B", "2"))
    # A line that is not an assignment, and a blank key, are rejected: a
    # silently dropped variable surfaces much later as a failure inside the
    # agent sandbox, far from the typo that caused it.
    with pytest.raises(ValueError, match="noeq"):
        node_params.optional_kv_map({field: "noeq\nA=1"}, field)
    with pytest.raises(ValueError, match="orphan"):
        node_params.optional_kv_map({field: "=orphan\nA=1"}, field)
    # Blank and missing both mean no variables.
    assert node_params.optional_kv_map({field: "  "}, field) == ()
    assert node_params.optional_kv_map({}, field) == ()
    assert node_params.optional_kv_map({field: None}, field) == ()


def test_session_namespace_maps_the_mode_select():
    # The mode name on the canvas and the URL segment differ on purpose.
    assert node_params.session_namespace({"mode": "forward"}) == "forward"
    assert node_params.session_namespace({"mode": "managed"}) == "cloud"
    # The read strips, so whitespace from a hand-edited DSL resolves instead
    # of failing as an unknown mode.
    assert node_params.session_namespace({"mode": " managed "}) == "cloud"


def test_session_namespace_defaults_to_forward():
    # Nodes saved before the select existed carry no value for it, and
    # Forward is what they have been running: they must keep working.
    assert node_params.session_namespace({}) == "forward"
    assert node_params.session_namespace({"mode": ""}) == "forward"


def test_session_namespace_rejects_unknown_mode():
    # "cloud" is the namespace, not a mode: accepting it here would let the
    # internal name leak into saved canvases as if it were an option.
    with pytest.raises(ValueError, match="cloud"):
        node_params.session_namespace({"mode": "cloud"})
