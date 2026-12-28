"""Wait for or inspect a background Managed task without owning its turn."""

import time
from collections.abc import Generator, Mapping
from typing import Any

from dify_plugin import Tool
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import node_params, session_bridge
from lib.credentials import build_client, parse_qca_credentials

_FINISHED_VARIABLE = "finished"
_ANSWER_VARIABLE = "answer"
_STATUS_VARIABLE = "status"
_SESSION_ID_VARIABLE = "session_id"
_DEFAULT_POLL_INTERVAL_SECONDS = 15.0


def _non_negative_seconds(
    tool_parameters: Mapping[str, Any], name: str, default: float
) -> float:
    raw = tool_parameters.get(name)
    if raw is None or (isinstance(raw, str) and len(raw.strip()) == 0):
        return default
    try:
        value = float(raw)
    except (TypeError, ValueError):
        raise ValueError(f"invalid tool parameter: {name}") from None
    if value < 0:
        raise ValueError(f"invalid tool parameter: {name}")
    return value


class FetchManagedTaskResultWithWaitTool(Tool):
    def _invoke(self, tool_parameters: dict[str, Any]) -> Generator[ToolInvokeMessage]:
        session_id = node_params.required_parameter(tool_parameters, "session_id")
        wait_timeout = _non_negative_seconds(tool_parameters, "wait_timeout", 0.0)
        poll_interval = _non_negative_seconds(
            tool_parameters,
            "poll_interval",
            _DEFAULT_POLL_INTERVAL_SECONDS,
        )
        if wait_timeout > 0 and poll_interval == 0:
            raise ValueError("invalid tool parameter: poll_interval")

        creds = parse_qca_credentials(self.runtime.credentials)
        namespace = session_bridge.ManagedTarget.session_namespace
        deadline = time.monotonic() + wait_timeout
        with build_client(creds, session_namespace=namespace) as client:
            while True:
                result = session_bridge.fetch_task_result(client, session_id)
                if result.finished or wait_timeout == 0:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(poll_interval, remaining))

        yield self.create_variable_message(_FINISHED_VARIABLE, result.finished)
        yield self.create_variable_message(_ANSWER_VARIABLE, result.answer or "")
        yield self.create_variable_message(_STATUS_VARIABLE, result.status)
        yield self.create_variable_message(_SESSION_ID_VARIABLE, session_id)
        if result.answer is not None:
            yield self.create_text_message(result.answer)
