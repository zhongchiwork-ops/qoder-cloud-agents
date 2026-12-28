"""Start one Forward turn and return its session handle immediately."""

from collections.abc import Generator
from typing import Any

from dify_plugin import Tool
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import attachments, node_params, session_bridge
from lib.credentials import build_client, parse_qca_credentials

_SESSION_ID_VARIABLE = "session_id"


class StartForwardTaskTool(Tool):
    def _invoke(self, tool_parameters: dict[str, Any]) -> Generator[ToolInvokeMessage]:
        query = node_params.required_parameter(tool_parameters, "query")
        session_id = node_params.required_parameter(tool_parameters, "session_id")
        creds = parse_qca_credentials(self.runtime.credentials)
        namespace = session_bridge.ForwardTarget.session_namespace
        input_files = attachments.load_attachments(
            tool_parameters.get("attachments"), namespace
        )
        identity_id = node_params.optional_parameter(tool_parameters, "identity_id")
        with build_client(creds, session_namespace=namespace) as client:
            mounted = (
                attachments.prepare_turn_attachments(
                    client, session_id, input_files, identity_id=identity_id
                )
                if input_files
                else []
            )
            content_blocks = attachments.build_user_content(query, mounted)
            session_bridge.start_turn(
                client,
                session_id=session_id,
                prompt_text=query,
                content_blocks=content_blocks,
            )
        yield self.create_variable_message(_SESSION_ID_VARIABLE, session_id)
        yield self.create_log_message(
            label="started forward task",
            data={"session_id": session_id, "attachment_count": len(mounted)},
        )
