"""Chatflow tool: pick the QCA forward session for the next turn.

Runs before the task so the session id is known while the turn starts:
reuses the conversation-bound cached session when it can,
otherwise creates a fresh one and returns its id immediately. Both
outputs are emitted on every run, blank seed on fresh sessions, so
downstream assigners always find the variables they reference:
``session_id`` carries the chosen session to the task starter;
``seed_event_id`` carries the event cursor seeding the next turn. Bind
``resume_session_id`` and ``resume_cursor`` to the two conversation
variables the Variable Assigner writes this tool's ``session_id`` and
``seed_event_id`` outputs into.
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


class CreateForwardChatSessionTool(Tool):
    def _invoke(self, tool_parameters: dict[str, Any]) -> Generator[ToolInvokeMessage]:
        template_id = node_params.required_parameter(tool_parameters, "template_id")
        identity_external_id = node_params.required_parameter(
            tool_parameters, "identity_external_id"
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
        creds = parse_qca_credentials(self.runtime.credentials)
        # Explicit, like every other tool. It comes off the target class
        # rather than an instance because the identity has to be resolved
        # before the target can be built, and off the class rather than the
        # build_client default so it cannot drift from what prepare_session
        # checks the client against.
        namespace = session_bridge.ForwardTarget.session_namespace
        input_files = attachments.load_attachments(tool_parameters.get("attachments"), namespace)
        with build_client(creds, session_namespace=namespace) as client:
            identity_id = session_bridge.resolve_identity(client, identity_external_id)
            prepared = session_bridge.prepare_session(
                client,
                target=session_bridge.ForwardTarget(
                    identity_id=identity_id,
                    template_id=template_id,
                ),
                session_title=creds.session_title,
                session_key=self.session.conversation_id,
                resume_session_id=resume_session_id,
                resume_cursor=resume_cursor,
            )
            mounted = attachments.mount_attachments(
                client, prepared.session_id, input_files, identity_id=identity_id,
            )
        # The session id is the point of the split: it is out before the
        # turn runs so callers can wire it onward and tail the QCA stream
        # while the turn streams.
        yield self.create_variable_message(_SESSION_ID_VARIABLE, prepared.session_id)
        yield self.create_variable_message(
            _SEED_EVENT_ID_VARIABLE, prepared.seed_event_id or ""
        )
        yield self.create_variable_message("identity_id", identity_id)
        yield self.create_variable_message("attachments", mounted)
        yield self.create_variable_message("attachment_count", len(mounted))
        yield self.create_variable_message(
            "attachment_paths", "\n".join(item["mount_path"] for item in mounted)
        )
        yield self.create_log_message(
            label="prepared session",
            data={"session_id": prepared.session_id, "origin": prepared.origin},
        )
