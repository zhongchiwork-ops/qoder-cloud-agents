# Qoder Cloud Agents for Dify

This Dify tool plugin connects workflows and chatflows to Qoder Cloud Agents
(QCA). It supports Forward and Managed sessions, asynchronous tasks,
input attachments and generated artifacts.
The provider is declared in [qca.yaml](qca.yaml); each tool's parameters and
outputs are defined in [tools/](tools/).

[manifest.yaml](manifest.yaml) declares the plugin identity as
`zhongchiwork-ops/qoder-cloud-agents`. Workflows must select this plugin to
use its tools.

Source: <https://github.com/zhongchiwork-ops/qoder-cloud-agents>

This repository contains the source code and tests for the eight tools that
the package ships. Build installation packages with the official Dify Plugin
CLI, as described in [Packaging](#packaging).

## Tools

The provider registers the following 8 tools. Use the names in their
declarations when configuring Dify workflow nodes.

| Tool | Mode | Use |
| --- | --- | --- |
| `create_forward_chat_session` | Forward | Create or resume a session; optionally upload and mount attachments |
| `start_forward_task` | Forward | Start a task on an existing session and return its ID; optionally attach files to the turn |
| `fetch_forward_task_result` | Forward | Check once or wait for a task result |
| `create_managed_chat_session` | Managed | Create or resume a session; optionally upload and mount attachments |
| `start_managed_task_on_session` | Managed | Start a task on an existing session and return its ID; optionally attach files to the turn |
| `fetch_managed_task_result_with_wait` | Managed | Check once or wait for a task result |
| `list_session_artifacts` | Forward or Managed | List delivered files without downloading them |
| `download_artifact` | Forward or Managed | Download one selected file as a Dify attachment |

Forward sessions use a template under a Forward identity. Configure
`template_id` and `identity_external_id` on the session node.
Managed sessions use an agent and an environment. Configure `agent_id` and
`environment_id`, with optional `tunnel_id`, `vault_ids` and
`environment_variables` for the execution environment.

The shared tools have a `mode` select that defaults to Forward. Set it to
match the resource being accessed. Session and file IDs do not determine
the mode. The namespace mapping is implemented in
[lib/node_params.py](lib/node_params.py) and
[lib/qoder_client.py](lib/qoder_client.py).

## Asynchronous workflows

Use a session node, a task starter, and a result reader for each mode:

```text
Forward:
create_forward_chat_session -> start_forward_task -> fetch_forward_task_result

Managed:
create_managed_chat_session -> start_managed_task_on_session -> fetch_managed_task_result_with_wait
```

Bind the session node's `session_id` output to the starter and result reader.
Bind the current task text to the starter's `query` parameter.
To reuse a session, pass its ID as `resume_session_id` to the session node.

Distinguish a new task from a result query in the workflow:

- A follow-up task on an existing session still calls the task starter with
  the new `query`.
- A request to check an existing task calls the result reader directly,
  without posting another message.

Both result readers default to `wait_timeout: 0`, which performs one check.
For a bounded wait, set a positive `wait_timeout` and `poll_interval`.
Their outputs include `finished`, `status`, `answer` and `session_id`.
If the task is unfinished when the wait expires, it remains running on QCA.
The wait is a polling deadline; API calls and retries can extend the actual
node execution time. Configure waits within your Dify deployment's execution
limits. See the two result-reader implementations in [tools/](tools/).

Session creation checks a supplied session ID before reuse. A missing or
archived session causes a new session to be created; a busy session raises
an error instead of silently substituting another one. The workflow must
retain the returned ID because it may differ from the supplied ID.
These rules are implemented in [lib/session_bridge.py](lib/session_bridge.py).

## Attachments and artifacts

Bind a Dify file list, such as `sys.files`, to `attachments` on a sending
node (`start_forward_task` or `start_managed_task_on_session`) to attach
files to that turn.
The plugin uploads each file automatically: images and audio are sent as
`image`/`audio` content blocks in the user message, while other files are
mounted in the session and their paths are appended to the turn text. No
Code node is needed to merge paths into `query`. Forward uploads can bind
the session node's `identity_id` output to the sender's optional
`identity_id` parameter.

The session nodes (`create_forward_chat_session` and
`create_managed_chat_session`) also accept `attachments` to upload and
mount files before the turn. They return `attachments`,
`attachment_count` and `attachment_paths`. To avoid uploading the same
files twice, pass them either to the session node or to the sending node,
not both. When using the session node, append `attachment_paths` to the
subsequent task's `query` so the agent knows which files to read.
Uploading attachments alone does not start a task.

The limits and validation are implemented in
[lib/attachments.py](lib/attachments.py):

| Mode | Files per invocation | Limit per file | Accepted content |
| --- | --- | --- | --- |
| Forward | No plugin-side limit | 500 MiB | Dify files, subject to the QCA API's supported types |
| Managed | No plugin-side limit | 500 MiB | Dify files, subject to the QCA API's supported types |

Files can be added to new or resumed sessions. Managed mounting support
also depends on the execution environment.

Workflow apps have no `sys.files`. Bind `attachments` to a file-list start
variable instead, and send an empty list when the turn carries no files:
omitting the field or sending a null value makes the tool reject the request
rather than treat it as "no attachments".

For generated files, call `list_session_artifacts` with `session_id` and
the matching `mode`. Pass the selected entry's `file_id` to
`download_artifact`; a filename or list index is not a file ID.
The download tool returns one attachment through Dify's built-in `files`
output. Its size limit and optional Forward `identity_id` are defined in
[tools/download_artifact.yaml](tools/download_artifact.yaml).

Forward file metadata is scoped to the identity that owns the file. A
`download_artifact` call with a blank `identity_id` searches the administrator
scope and reports `404 not_found` for an artifact owned by an end-user
identity, even though the same `file_id` still appears in the listing. Take the
value from the session node's `identity_id` output, or from
`GET /forward/sessions/{session_id}`. Managed files carry no identity, so keep
the field blank there.

## Example workflows

[examples/](examples/) holds two importable chatflows. Both are `advanced-chat`
apps built from the same graph; only the resource fields and the tool names
differ.

| File | Mode | Session, task, and result tools |
| --- | --- | --- |
| `example-qca-forward-chat.yml` | Forward | `create_forward_chat_session`, `start_forward_task`, `fetch_forward_task_result` |
| `example-qca-managed-chat.yml` | Managed | `create_managed_chat_session`, `start_managed_task_on_session`, `fetch_managed_task_result_with_wait` |

Each turn takes one of four branches:

1. Both start inputs empty: create a session, send the message, wait up to
   600 seconds, then list the delivered artifacts.
2. `session_id` only: reuse that session and ask a follow-up, so the earlier
   context stays available.
3. `file_id` as well: list the session's artifacts, check the ID against the
   listing in a Code node, and download only on a match. In Forward mode also
   paste the `identity_id` the first reply printed, otherwise the download
   cannot see the file.
4. An unknown `file_id`: answer with the listing and skip `download_artifact`
   entirely.

The Forward start node declares `session_id`, `file_id`, and `identity_id`; the
Managed one declares only the first two, because Managed has no identities and
the tool rejects `identity_id` outside Forward. The question and any
files arrive implicitly through `sys.query` and `sys.files`, so the chat box
and the attachment picker drive the turn. Only the session node binds
`attachments`; the task starter leaves it unset so each file is uploaded once.
Every branch ends in an Answer node that renders the reply text, the returned
`session_id`, the artifact count, and the mounted attachment paths, because a
text reply is the only output channel an Answer node has. The first Forward
reply also prints the resolved `identity_id`, since the download branch runs on
a later turn where the session node never executes. The download branch further
renders the tool node's `files`, so the fetched artifact arrives as a chat
attachment instead of being only described in the text.

To run one:

1. Install this plugin and fill in the provider credentials.
2. Import the DSL file.
3. Replace the placeholders on the session node: `YOUR_TEMPLATE_ID` and
   `YOUR_IDENTITY_EXTERNAL_ID` for Forward, `YOUR_AGENT_ID` and
   `YOUR_ENVIRONMENT_ID` for Managed.
4. Open the features panel and enable file upload for the types you intend to
   send. Dify can drop this setting on import. While file upload is off, files
   sent with the request never reach the workflow: the session node still
   reports success, and `attachment_count` stays `0`.
5. Publish the app, then ask a question in the chat box.

If the import reports the plugin identifier as unavailable, the build you
installed carries a different checksum than the one recorded in the DSL. Open
each tool node and reselect the tool; the parameter bindings stay intact.

## Provider credentials

Configure these fields on the provider, as declared in [qca.yaml](qca.yaml).
Validation is implemented in [lib/credentials.py](lib/credentials.py).

| Field | Required | Default | Use |
| --- | --- | --- | --- |
| `qoder_pat` | Yes | None | Authenticate requests to the QCA API |
| `base_url` | No | `https://api.qoder.com/api/v1` | Select the API endpoint; the configured value must begin with HTTPS |
| `sse_max_event_size_mb` | No | `8` | Limit each SSE event to 1-64 MiB; blank uses the default |
| `auto_approve_tool_confirmations` | No | `true` | Allow requested tool confirmations; `false` sends a denial rather than asking a human |
| `session_title` | No | None | Set the title for newly created sessions |

Saving credentials performs local validation, without probing QCA.
The first tool request validates access against the service. A shared PAT
does not by itself establish ownership between a Dify user and a session.
The application must enforce any required user-to-resource access checks.

## Development

Use Python 3.12 or later and uv. From this repository's root:

```bash
uv sync --default-index https://pypi.org/simple
uv run --no-sync pytest -q tests
uv run --no-sync ruff check .
```

This is a standalone project with `package = false` in
[pyproject.toml](pyproject.toml). It does not require a parent uv workspace.
The repository keeps [uv.lock](uv.lock) so development and packaging share
resolved dependencies from PyPI. Local environments and caches are excluded
by [.gitignore](.gitignore). Package exclusions are defined separately in
[.difyignore](.difyignore), so tests remain available in the source repository.

The tests use mock clients and transports. They do not establish that a
particular QCA account, environment or Dify deployment is configured correctly.

## Packaging

Use the official [Dify Plugin CLI](https://docs.dify.ai/en/develop-plugin/getting-started/cli).
Run this command from the directory containing the repository:

```bash
dify plugin package ./qoder-cloud-agents
```

The CLI reads the project's `pyproject.toml` and `uv.lock` and exports
runtime dependencies as `requirements.txt` in the package. It does not
require a custom packaging script or a Git tag. Keep `uv.lock` when cloning
or distributing the source: the CLI needs it to generate `requirements.txt`
when no requirements file exists. The package includes the lock and all 8
declared tools.

[.difyignore](.difyignore) excludes Git history, tests, caches, local settings
and `.env` files from the package. It does not remove them from the source
repository. Check package contents before sharing the generated `.difypkg`.
Package generation and local dependency checks do not establish successful
installation or QCA access in a target Dify deployment.

## Privacy

[PRIVACY.md](PRIVACY.md) describes the data processed by the plugin and the
attachment upload and artifact download paths.

## License

Copyright 2026 Alibaba Group.

Distributed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for
the full license text, and [NOTICE](NOTICE) for the third-party components this
plugin bundles together with each component's license.
