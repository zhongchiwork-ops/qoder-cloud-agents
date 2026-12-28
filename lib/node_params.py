"""Node parameter reads shared by the tool entry points.

Dify hands parameters in as a loose mapping where an unset field and a
blank one are indistinguishable, so every tool needs the same two reads: a
required non-blank string, and an optional one where blank counts as unset.
The tools that work on an already-created session also need the mode
select, since a session id alone does not say which namespace addresses it.
"""

from collections.abc import Mapping
from typing import Any

from lib.qoder_client import FORWARD_SESSION_NAMESPACE, MANAGED_SESSION_NAMESPACE

__all__ = [
    "optional_id_list",
    "optional_kv_map",
    "optional_parameter",
    "required_parameter",
    "session_namespace",
]

# The mode as picked on the node, mapped to the namespace addressing it.
# The two names differ on purpose: "managed" is what the mode is called and
# belongs on the canvas, "cloud" is the URL segment and stays internal.
_MODE_NAMESPACES = {
    "forward": FORWARD_SESSION_NAMESPACE,
    "managed": MANAGED_SESSION_NAMESPACE,
}

# Nodes saved before the mode select existed carry no value for it, and
# Forward is the mode they have been running all along.
_DEFAULT_MODE = "forward"


def required_parameter(tool_parameters: Mapping[str, Any], name: str) -> str:
    """Non-blank string node parameter, else a clean Dify-side error.

    Returned stripped: these fields take pasted ids, and whitespace around
    one is the operator's clipboard, not part of the id.
    """
    raw = tool_parameters.get(name)
    if not isinstance(raw, str) or len(raw.strip()) == 0:
        raise ValueError(f"missing tool parameter: {name}")
    return raw.strip()


def optional_parameter(tool_parameters: Mapping[str, Any], name: str) -> str | None:
    """Optional string node parameter; blank counts as unset, value comes back stripped."""
    raw = tool_parameters.get(name)
    if not isinstance(raw, str) or len(raw.strip()) == 0:
        return None
    return raw.strip()


def optional_id_list(tool_parameters: Mapping[str, Any], name: str) -> tuple[str, ...]:
    """Comma-separated ids from one node field; blank counts as empty.

    Dify has no list parameter type, so a multi-valued field arrives as a
    single string. Newlines are treated as separators too because a pasted
    column of ids is the obvious way to fill the field, and the empty parts
    a trailing separator leaves behind are dropped rather than sent on as
    empty ids. Order is kept and duplicates collapse, so the value reads
    back the way it was typed.
    """
    raw = tool_parameters.get(name)
    if not isinstance(raw, str):
        return ()
    ordered: dict[str, None] = {}
    for part in raw.replace("\n", ",").split(","):
        item = part.strip()
        if len(item) > 0:
            ordered[item] = None
    return tuple(ordered)


def optional_kv_map(
    tool_parameters: Mapping[str, Any], name: str
) -> tuple[tuple[str, str], ...]:
    """``KEY=value`` lines from one node field; blank counts as empty.

    Dify has no map parameter type, so several environment variables share
    one string field, one per line. The key is split off at the first ``=``
    so a value may itself contain ``=``; whitespace around either side is
    the operator's formatting, not part of the name or the value, and is
    dropped. A blank line is formatting too, including the trailing one a
    textarea leaves behind. Any other line that is not a ``KEY=value``
    assignment raises: a silently dropped variable surfaces much later as a
    failure inside the agent sandbox, far from the typo that caused it. A
    key given twice keeps its first position but takes the last value, the
    way a later shell assignment would win. Returned as ordered pairs, not a
    dict, so the target stays hashable and compares by value.
    """
    raw = tool_parameters.get(name)
    if not isinstance(raw, str):
        return ()
    ordered: dict[str, str] = {}
    for line in raw.split("\n"):
        if len(line.strip()) == 0:
            continue
        if "=" not in line:
            raise ValueError(
                f"malformed tool parameter: {name} line {line.strip()!r} carries no '='"
            )
        key, value = line.split("=", 1)
        key = key.strip()
        if len(key) == 0:
            raise ValueError(
                f"malformed tool parameter: {name} line {line.strip()!r} carries no key"
            )
        ordered[key] = value.strip()
    return tuple(ordered.items())


def session_namespace(tool_parameters: Mapping[str, Any]) -> str:
    """Session namespace the node's ``mode`` select points at.

    The two modes issue session ids of the same shape, so the mode cannot be
    recovered from the id later: an unknown value fails here rather than
    404-ing against the wrong namespace on every call.
    """
    mode = optional_parameter(tool_parameters, "mode") or _DEFAULT_MODE
    namespace = _MODE_NAMESPACES.get(mode)
    if namespace is None:
        raise ValueError(f"invalid tool parameter: mode={mode}")
    return namespace
