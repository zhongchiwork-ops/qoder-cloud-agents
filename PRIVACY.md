# Privacy

This plugin transfers task inputs and files between Dify, the configured
Qoder Cloud Agents (QCA) API and the file endpoints described below.
The data paths are implemented in [tools/](tools/),
[lib/qoder_client.py](lib/qoder_client.py),
[lib/session_bridge.py](lib/session_bridge.py),
[lib/attachments.py](lib/attachments.py) and
[lib/artifacts.py](lib/artifacts.py).

## Data processed

- Provider credentials, including the Qoder personal access token (PAT),
  API base URL and tool-confirmation preferences.
- The `query` supplied to a task tool. The plugin does not
  automatically assemble Dify's full conversation history or system prompt;
  any such content included by the workflow in `query` is transmitted.
- Resource IDs and task configuration, including templates, identities,
  agents, environments, tunnels, vault IDs and environment variables.
- Input file contents, filenames and MIME types, plus the file URLs Dify
  supplies for reading attachments.
- Agent replies, session events, file metadata and downloaded artifact
  contents returned to Dify.
- Session bookkeeping, including an optional title and metadata with
  `created_by: dify-plugin:qca` and, when supplied by Dify, the conversation
  ID as `dify_session_key`. Resuming a session preserves its existing metadata.

## Transfers and authentication

API requests carry the PAT in the Authorization header to the configured
`base_url`. A custom endpoint receives that credential and the associated
request data, so the operator must trust the endpoint.

For input attachments, the plugin reads the URL on each supplied Dify File
object through a separate HTTP client. That client does not send the Qoder
PAT. The plugin then uploads the content through the QCA API and mounts the
uploaded file on the chosen session.

For artifact downloads, the plugin requests metadata and a temporary
content link from QCA. A separate client downloads the file from that link
without forwarding the PAT. The downloaded bytes are returned as a Dify
attachment. File transfers can therefore contact endpoints other than the
configured QCA API host.

The QCA agent's models, MCP services and execution environment may also
process task data. Their data handling is outside this plugin's control.

## Confirmations, outputs and retention

The `auto_approve_tool_confirmations` credential defaults to `true`.
The plugin allows requested confirmations when enabled and sends a denial
when disabled. It does not provide an interactive human confirmation step.

The plugin returns agent text, task status and artifact metadata to Dify.
Execution logs can include session IDs, progress and
confirmation decisions. Outputs and events may contain sensitive task data.
API error handling omits upstream response bodies, but this is not a
redaction guarantee for all agent content or Dify logs.

Dify and QCA may retain inputs, outputs, files and session records according
to their own deployment settings and service policies. This plugin does not
set those retention policies. Its asynchronous result readers leave
unfinished tasks running when their wait expires.
