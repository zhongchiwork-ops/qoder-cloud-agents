"""只下载用户选中的一个产物并输出 Dify files 附件。"""

from collections.abc import Generator
from typing import Any

from dify_plugin import Tool
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import artifacts, node_params
from lib.credentials import build_client, parse_qca_credentials


class DownloadArtifactTool(Tool):
    def _invoke(self, tool_parameters: dict[str, Any]) -> Generator[ToolInvokeMessage]:
        file_id = node_params.required_parameter(tool_parameters, "file_id")
        namespace = node_params.session_namespace(tool_parameters)
        identity_id = node_params.optional_parameter(tool_parameters, "identity_id")
        if namespace != "forward" and identity_id is not None:
            raise ValueError("identity_id only applies to Forward mode")
        max_bytes = artifacts.max_file_size_bytes(tool_parameters.get("max_file_size_mb"))
        creds = parse_qca_credentials(self.runtime.credentials)
        with build_client(creds, session_namespace=namespace) as client:
            result = artifacts.download_artifact(
                client, file_id, identity_id=identity_id, max_bytes=max_bytes
            )
        yield self.create_variable_message("file_id", file_id)
        mode = "forward" if namespace == "forward" else "managed"
        yield self.create_variable_message("mode", mode)
        yield self.create_variable_message("filename", result.filename)
        yield self.create_variable_message("mime_type", result.mime_type)
        yield self.create_variable_message("size_bytes", len(result.content))
        yield self.create_blob_message(
            result.content, meta={"filename": result.filename, "mime_type": result.mime_type}
        )
        yield self.create_text_message(f"Downloaded file {result.filename}")
