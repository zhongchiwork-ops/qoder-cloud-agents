"""Chatflow tool: pick the QCA managed session for the next turn.

The Managed counterpart of create_forward_chat_session, and the only place
the two modes differ: a managed session runs on an agent and carries its
own BYOC wiring, so the environment is bound per session instead of being
fixed on a template, and there is no Identity to resolve. Everything past
creation is shared, so the outputs match the forward node's exactly and
the same task starter and result reader consume them, with their mode
select set to Managed. Bind ``resume_session_id`` and ``resume_cursor``
to the two conversation variables the Variable Assigner writes this
tool's ``session_id`` and ``seed_event_id`` outputs into.
"""

from collections.abc import Generator
from typing import Any

from dify_plugin import Tool
from dify_plugin.entities.tool import ToolInvokeMessage

from lib import attachments, node_params, session_bridge
from lib.credentials import build_client, parse_qca_credentials

# Output variable wired into the task starter's ``session_id`` parameter.
_SESSION_ID_VARIABLE = "session_id"

# Output variable the next turn reads back as ``resume_cursor``.
_SEED_EVENT_ID_VARIABLE = "seed_event_id"


class CreateManagedChatSessionTool(Tool):
    def _invoke(self, tool_parameters: dict[str, Any]) -> Generator[ToolInvokeMessage]:
        agent_id = node_params.required_parameter(tool_parameters, "agent_id")
        # Required because Managed has no predefined default environment:
        # a session with no environment has nowhere to run.
        environment_id = node_params.required_parameter(
            tool_parameters, "environment_id"
        )
        tunnel_id = node_params.optional_parameter(tool_parameters, "tunnel_id")
        # Without a Vault the agent's MCP servers answer 401 on tool
        # discovery, which fails the session before the first turn.
        vault_ids = node_params.optional_id_list(tool_parameters, "vault_ids")
        # Injected into the agent's sandbox shell, the only route for a
        # Managed skill to read a token from the environment — Forward would
        # pin these on its template, Managed has nowhere else to put them.
        environment_variables = node_params.optional_kv_map(
            tool_parameters, "environment_variables"
        )
        # Legacy caches written before the two-variable wiring carry
        # "<session_id> <cursor>" in the session id variable alone; the
        # split keeps them working.
        resume_session_id, legacy_cursor = session_bridge.parse_resume_cache(
            tool_parameters.get("resume_session_id")
        )
        resume_cursor = (
            node_params.optional_parameter(tool_parameters, "resume_cursor")
            or legacy_cursor
        )
        target = session_bridge.ManagedTarget(
            agent_id=agent_id,
            environment_id=environment_id,
            tunnel_id=tunnel_id,
            vault_ids=vault_ids,
            environment_variables=environment_variables,
        )
        creds = parse_qca_credentials(self.runtime.credentials)
        input_files = attachments.load_attachments(
            tool_parameters.get("attachments"), target.session_namespace,
        )
        with build_client(
            creds, session_namespace=target.session_namespace
        ) as client:
            prepared = session_bridge.prepare_session(
                client,
                target=target,
                session_title=creds.session_title,
                session_key=self.session.conversation_id,
                resume_session_id=resume_session_id,
                resume_cursor=resume_cursor,
            )
            mounted = attachments.mount_attachments(client, prepared.session_id, input_files)
        # The session id is the point of the split: it is out before the
        # turn runs so callers can wire it onward and tail the QCA stream
        # while the turn streams.
        yield self.create_variable_message(_SESSION_ID_VARIABLE, prepared.session_id)
        yield self.create_variable_message(
            _SEED_EVENT_ID_VARIABLE, prepared.seed_event_id or ""
        )
        yield self.create_variable_message("attachments", mounted)
        yield self.create_variable_message("attachment_count", len(mounted))
        yield self.create_variable_message(
            "attachment_paths", "\n".join(item["mount_path"] for item in mounted)
        )
        yield self.create_log_message(
            label="prepared session",
            data={"session_id": prepared.session_id, "origin": prepared.origin},
        )
