"""列出已交付产物供用户选择。不下载文件或保存 Dify 会话变量。"""

from collections.abc import Generator
from typing import Any

from dify_plugin import Tool
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import artifacts, node_params
from lib.credentials import build_client, parse_qca_credentials


class ListSessionArtifactsTool(Tool):
    def _invoke(self, tool_parameters: dict[str, Any]) -> Generator[ToolInvokeMessage]:
        session_id = node_params.required_parameter(tool_parameters, "session_id")
        namespace = node_params.session_namespace(tool_parameters)
        after_id = node_params.optional_parameter(tool_parameters, "after_id")
        creds = parse_qca_credentials(self.runtime.credentials)
        with build_client(creds, session_namespace=namespace) as client:
            result = artifacts.list_session_artifacts(client, session_id, after_id=after_id)
        mode = "forward" if namespace == "forward" else "managed"
        yield self.create_variable_message("session_id", session_id)
        yield self.create_variable_message("mode", mode)
        yield self.create_variable_message("artifacts", result.artifacts)
        yield self.create_variable_message("artifact_count", len(result.artifacts))
        yield self.create_variable_message("next_cursor", result.next_cursor)
        yield self.create_json_message(
            {"session_id": session_id, "mode": mode, "artifacts": result.artifacts}
        )
        if not result.artifacts:
            yield self.create_text_message("No artifacts have been delivered in the queried range.")
            return
        lines = ["Delivered artifacts. Choose the file to download."]
        for artifact in result.artifacts:
            size = artifact["size_bytes"]
            size_text = f"{size} bytes" if size >= 0 else "size unknown"
            lines.append(
                f"{artifact['index']}. {artifact['filename']} - {size_text}"
                f"\n   file_id: {artifact['file_id']}"
            )
        yield self.create_text_message("\n".join(lines))
