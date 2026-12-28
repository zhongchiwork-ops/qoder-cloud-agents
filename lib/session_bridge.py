"""SDK-free bridge between Dify chat turns and QCA sessions.

All session handling for the Dify plugin lives here. Every public function
is a plain function or generator over typed values; nothing imports the
dify_plugin SDK, so the module is unit-testable in isolation.

A session runs either in Forward mode, on a template under a shared
identity, or in Managed mode, on an agent carrying its own BYOC wiring.
``ForwardTarget`` and ``ManagedTarget`` capture that difference and it ends
at session creation: reuse, streaming, cancellation and archival are
identical, so everything below ``_create_session`` is mode-agnostic.

Session handling is split so the session id is known before the turn
runs: ``prepare_session`` picks the session for the next turn — reuses
the cached one when it can, otherwise creates a fresh one — and returns
its id with the stream seed; ``run_turn`` runs one turn on exactly the
given session. QCA sessions own the conversation state. The caller
caches the resume value itself — a Dify conversation variable — and
passes it back as ``resume_session_id``: prepare reuses that session
directly, seeds the event cursor from the cached last event id, and the
turn posts only the newest user message and leaves the session idle
afterwards for the next turn. A turn ends on
``session.status_terminated`` or on ``session.status_idle`` whose
stop_reason is not ``requires_action``; a requires_action idle is a
mid-turn pause while tool actions are pending and the session resumes
the same turn afterwards. A cached session that is missing or archived
falls back to a fresh keyed session; a busy one fails loudly with
``SessionBusyError``, naming the status read back, so the caller retries
once the running turn frees it.
Failed turns always cancel and archive their session. A run cancelled by
the caller cancels the turn too, but a persistent session survives it so
the conversation can resume. The id to cache rides on
``TurnOutcome.cache_session_id``.

``ProgressNote`` events narrate the lifecycle phases so a stalled
invocation can be diagnosed from the Dify node log alone.
"""

import json
import logging
import time
from collections.abc import Callable, Generator, Iterable, Mapping
from typing import ClassVar

import httpx2
from attrs import define, frozen

from lib.qoder_client import (
    FORWARD_SESSION_NAMESPACE,
    MANAGED_SESSION_NAMESPACE,
    QoderApiError,
    QoderClient,
)

logger = logging.getLogger(__name__)

__all__ = [
    "AssistantDelta",
    "BridgeApiError",
    "BridgeAuthenticationError",
    "BridgeConflictError",
    "BridgeConnectionError",
    "BridgeError",
    "BridgeNotFoundError",
    "BridgeRateLimitError",
    "BridgeSSEError",
    "BridgeServerError",
    "EventBatch",
    "ForwardTarget",
    "ManagedTarget",
    "PreparedSession",
    "SessionBusyError",
    "SessionNotFoundError",
    "SessionTarget",
    "TaskResult",
    "ToolConfirmation",
    "TurnAlreadyRunningError",
    "TurnEvent",
    "TurnOutcome",
    "UpstreamEvent",
    "bridge_error_from_api",
    "fetch_task_result",
    "finish_reason_for",
    "parse_resume_cache",
    "prepare_session",
    "resolve_identity",
    "run_turn",
    "start_turn",
]

_DENY_MESSAGE = (
    "Tool confirmation denied: this bridge runs the turn non-interactively "
    "and cannot ask a human to confirm tool calls."
)

# 公开插件仅标记创建来源。不携带内部业务归因标签。
_SESSION_METADATA = {"created_by": "dify-plugin:qca"}

_SESSION_KEY_FIELD = "dify_session_key"

# Session status values that mean another turn owns the session: running,
# plus rescheduling — a recoverable model error the server is retrying,
# where the current turn has not ended yet. The legacy busy value stays
# for surfaces that still report it. Anything unrecognized falls through
# to reuse and the send-time 409 guards handle it.
_BUSY_STATUSES = frozenset({"busy", "running", "rescheduling"})

# The server cuts every event stream after about ten minutes even while
# heartbeats flow, so a long turn spans many connections. A connection that
# advanced the event cursor, or stayed up this long without timing out,
# made progress: its drop reconnects straight away and resets the budget.
_HEALTHY_STREAM_SECONDS = 60.0

# Delays before each reconnect after a drop without progress: retry 1 after
# 1s, retry 2 after 2s, retry 3 after 4s; the next such drop fails the turn.
_STALLED_RECONNECT_DELAYS = (1.0, 2.0, 4.0)


class BridgeError(RuntimeError):
    """Base error for the session bridge."""


class BridgeConnectionError(BridgeError):
    """Network failure or unrecoverable stream disconnect."""


class BridgeSSEError(BridgeError):
    """SSE 事件大小超限或协议解析失败。不进行无效重连。"""


class BridgeApiError(BridgeError):
    """Upstream API failure; carries status code and upstream type/code only."""

    def __init__(self, status_code: int, error_type: str | None, error_code: str | None):
        super().__init__(f"qoder api error [{status_code}]: {error_type} {error_code}".strip())
        self.status_code = status_code
        self.error_type = error_type
        self.error_code = error_code


class BridgeAuthenticationError(BridgeApiError):
    """401/403 from the upstream API."""


class BridgeNotFoundError(BridgeApiError):
    """404 from the upstream API."""


class SessionNotFoundError(BridgeNotFoundError):
    """404 on a session-scoped call, naming the namespace that was searched.

    Both modes issue session ids of the same shape, so a mode set wrong on
    the node reads exactly like a deleted session: the id is valid, the
    namespace holding it is not. Upstream status, type and code stay on the
    exception as they came back.
    """

    def __init__(self, exc: QoderApiError, session_id: str, namespace: str):
        # Skips BridgeApiError.__init__ so the message carries the actionable
        # part; the upstream fields are copied over unchanged.
        BridgeError.__init__(
            self,
            f"session {session_id} not found in {namespace} sessions; check "
            "that this node's Session mode matches the session node feeding it",
        )
        self.status_code = exc.status_code
        self.error_type = exc.error_type
        self.error_code = exc.error_code
        self.session_id = session_id
        self.session_namespace = namespace


class BridgeConflictError(BridgeApiError):
    """409 from the upstream API."""


class TurnAlreadyRunningError(BridgeConflictError):
    """409 turn_already_running: the session is busy with another turn."""


class SessionBusyError(TurnAlreadyRunningError):
    """The session record read back busy, so the bridge refused the turn.

    Detected locally from the session status before any event was sent. No
    upstream call failed, so the message names the status seen instead of
    posing as an API error. It means a concurrent turn on one conversation,
    or a stale cache pointing at a session another turn still owns; both are
    the caller's to fix, and substituting a fresh session would hand back
    one the caller cannot tail.
    """

    def __init__(self, status: str | None):
        # Skips BridgeApiError.__init__ on purpose: its message asserts an
        # upstream error, and there was none.
        BridgeError.__init__(
            self,
            f"session is busy with status {status!r}, so another turn owns it "
            "and this turn was refused before sending",
        )
        self.status_code = 409
        self.error_type = "session_busy"
        self.error_code = status


class BridgeRateLimitError(BridgeApiError):
    """429 that survived the client retry policy."""


class BridgeServerError(BridgeApiError):
    """5xx that survived the client retry policy."""


def _session_error(exc: QoderApiError, client: QoderClient, session_id: str) -> BridgeApiError:
    """Translate an API error from a call scoped to one session.

    A 404 here has two causes that look identical from the id alone: the
    session is gone, or the node's mode points at the namespace that does
    not hold it. Naming the namespace searched leaves the node
    configuration as the first thing to check.
    """
    if exc.status_code == 404:
        return SessionNotFoundError(exc, session_id, client.session_namespace)
    return bridge_error_from_api(exc)


def bridge_error_from_api(exc: QoderApiError) -> BridgeApiError:
    """Translate a raw API error into a typed bridge error (status + type only)."""
    args = (exc.status_code, exc.error_type, exc.error_code)
    if exc.status_code in (401, 403):
        return BridgeAuthenticationError(*args)
    if exc.status_code == 404:
        return BridgeNotFoundError(*args)
    if exc.status_code == 409:
        if exc.error_code == "turn_already_running":
            return TurnAlreadyRunningError(*args)
        return BridgeConflictError(*args)
    if exc.status_code == 429:
        return BridgeRateLimitError(*args)
    if exc.status_code >= 500:
        return BridgeServerError(*args)
    return BridgeApiError(*args)


@frozen
class AssistantDelta:
    """Incremental assistant text fragment from an event_delta frame."""

    text: str


@frozen
class UpstreamEvent:
    """One SSE frame from the QCA stream, bridged verbatim."""

    event: str
    id: str | None
    data: str


@frozen
class ToolConfirmation:
    """A tool confirmation request resolved inline by the bridge."""

    tool_use_id: str | None
    tool_name: str | None
    decision: str  # "allow" | "deny"


@frozen
class ProgressNote:
    """Lifecycle narration for the Dify node log; carries no chat text."""

    label: str
    data: dict[str, object]


@frozen
class TurnOutcome:
    """Terminal state of one turn."""

    session_id: str
    status: str  # "idle" | "terminated"
    message: str | None  # authoritative buffered agent.message text
    message_event_id: str | None
    credits: float
    cache_session_id: str | None = None  # id the caller should cache next
    # Opaque value to store for the next turn: the cached session id plus
    # the id of the last stream frame consumed on it, since event ids are
    # not monotonic with stream position and only a positionally-last seed
    # keeps the previous turn's trailing status_idle out of the replay.
    cache_raw: str | None = None


type TurnEvent = (
    AssistantDelta | UpstreamEvent | ToolConfirmation | ProgressNote | TurnOutcome
)


def finish_reason_for(outcome: TurnOutcome) -> str:
    """OpenAI-style finish reason: stop when idle, length for truncated turns."""
    return "stop" if outcome.status == "idle" else "length"


@frozen
class PreparedSession:
    """The session chosen for the next turn, ready to run and to tail."""

    session_id: str
    origin: str  # "reused" | "created" | "gone_fallback"
    seed_event_id: str | None = None  # Last-Event-ID seed for the turn stream


@frozen
class EventBatch:
    """One page of session events after a cursor, oldest first."""

    records: list[Mapping[str, object]]
    next_cursor: str | None  # last event id in the page, for the next poll
    finished: bool  # a terminal status frame is in the page


@frozen
class TaskResult:
    """Where a fire-and-forget turn stands, and its answer once it is done."""

    finished: bool
    status: str  # "pending" | "running" | "requires_action" | "idle" | "terminated"
    answer: str | None = None  # the agent's last message, read only when finished


def parse_resume_cache(raw: object) -> tuple[str | None, str | None]:
    """Split a combined cache value into session id and event cursor.

    The combined form is "<session_id> <last consumed event id>": legacy
    caches written before the two-variable wiring carry both parts in
    one string, and the turn outcome still rides on it internally. Blank
    input yields nothing.
    """
    if not isinstance(raw, str) or len(raw.strip()) == 0:
        return None, None
    parts = raw.split()
    if len(parts) > 1:
        return parts[0], parts[1]
    return parts[0], None


def resolve_identity(
    client: QoderClient,
    external_id: str,
    *,
    display_name: str | None = None,
) -> str:
    """Find the shared Forward Identity by external_id, creating it if missing."""
    try:
        found = _find_identity(client, external_id)
        if found is not None:
            return found
        body: dict = {"external_id": external_id}
        if display_name is not None:
            body["name"] = display_name
        created = client.create_identity(body)
        return str(created["id"])
    except QoderApiError as exc:
        if exc.status_code == 409:
            # Concurrent create race: the identity exists now.
            found = _find_identity(client, external_id)
            if found is not None:
                return found
        raise bridge_error_from_api(exc) from exc


def _find_identity(client: QoderClient, external_id: str) -> str | None:
    listing = client.list_identities(external_id=external_id, limit=100)
    for identity in listing.get("data", []):
        if identity.get("external_id") == external_id:
            return str(identity["id"])
    return None


@define
class _TurnState:
    """Mutable bookkeeping shared across stream (re)connections of one turn."""

    last_event_id: str | None = None
    credits: float = 0.0
    buffered_text: str | None = None
    message_event_id: str | None = None
    finished: bool = False


@frozen
class ForwardTarget:
    """Forward mode: the session runs on a template, under a shared identity.

    The template pins the runtime, the repositories and the BYOC wiring, so
    none of that travels per session — passing it here would be rejected.
    """

    identity_id: str
    template_id: str

    session_namespace: ClassVar[str] = FORWARD_SESSION_NAMESPACE

    def create_body(self) -> dict:
        return {"identity_id": self.identity_id, "template_id": self.template_id}


@frozen
class ManagedTarget:
    """Managed mode: the session runs on an agent and carries its own BYOC.

    The environment is bound per session rather than fixed on a template,
    which is the whole difference from Forward: the same agent can run in
    different environments from one session to the next. There is no
    predefined default environment, so ``environment_id`` is required.

    ``tunnel_id`` routes the session's traffic through an MCP tunnel, which
    is how a Managed session reaches MCP servers inside the corporate
    network. An agent wired to internal MCP servers needs one on every
    session; with no tunnel those servers stay unreachable and their tool
    calls fail. The public create body does not document the field and a
    created session reads back without it, so a tunnel cannot be confirmed
    from the session record — it shows up in whether the internal MCP tools
    resolve.

    ``vault_ids`` is what makes the agent's MCP servers usable. An agent
    declares its MCP endpoints by url and carries no credentials for them;
    the bearer token comes from a Vault credential matching the same url,
    and a Vault only reaches the session through this field. Omit it and
    tool discovery fails the whole session with an MCP 401, since the
    request goes out with no ``Authorization`` header at all. Vaults for
    Managed live under their own namespace, so a Vault id read off a
    Forward template does not address the same resource here.

    ``environment_variables`` is the only way a Managed agent gets plain
    environment variables into its sandbox: unlike Forward, there is no
    template to pin them on. They are injected into the shell every tool
    call runs in, so a skill that reads e.g. an auth token from the
    environment works without the turn exporting it by hand. This holds on
    the self-hosted BYOC environment despite the public doc marking the
    field unsupported there — verified end to end on Alibaba BYOC.
    """

    agent_id: str
    environment_id: str
    # Load-bearing for any agent whose MCP servers sit inside the corporate
    # network; the class docstring covers the read-back caveat.
    tunnel_id: str | None = None
    vault_ids: tuple[str, ...] = ()
    # Ordered (name, value) pairs rather than a dict so the frozen target
    # stays hashable and compares by value; create_body rebuilds the map.
    environment_variables: tuple[tuple[str, str], ...] = ()

    session_namespace: ClassVar[str] = MANAGED_SESSION_NAMESPACE

    def create_body(self) -> dict:
        body: dict = {
            "agent": {"id": self.agent_id, "type": "agent"},
            "environment_id": self.environment_id,
        }
        if self.tunnel_id is not None:
            body["tunnel_id"] = self.tunnel_id
        if len(self.vault_ids) > 0:
            body["vault_ids"] = list(self.vault_ids)
        if len(self.environment_variables) > 0:
            body["environment_variables"] = dict(self.environment_variables)
        return body


# Which session a turn runs on, and therefore which namespace addresses it.
# Everything past session creation — reuse checks, streaming, cancellation —
# is identical across the two, so only the create body differs.
SessionTarget = ForwardTarget | ManagedTarget


def prepare_session(
    client: QoderClient,
    *,
    target: SessionTarget,
    session_title: str | None = None,
    session_key: str | None = None,
    resume_session_id: str | None = None,
    resume_cursor: str | None = None,
) -> PreparedSession:
    """Pick the session for the next turn before it runs.

    The cached session is reused when it is live; a missing or archived
    one falls back to a fresh session keyed by ``session_key`` in its
    metadata; a busy one raises ``TurnAlreadyRunningError`` — the caller
    retries once the running turn frees it. Without a resume id a fresh
    session is created, keyed by ``session_key`` when present.
    """
    if client.session_namespace != target.session_namespace:
        # A mismatch means the caller built the client and the target from
        # different modes; every call would then hit the wrong namespace and
        # fail far from the cause.
        raise ValueError(
            f"client addresses {client.session_namespace!r} sessions "
            f"but target needs {target.session_namespace!r}"
        )
    try:
        if resume_session_id is not None:
            try:
                session = client.get_session(resume_session_id)
            except QoderApiError as exc:
                if exc.status_code == 404:
                    return _create_session(
                        client,
                        target=target,
                        session_title=session_title,
                        session_key=session_key,
                        origin="gone_fallback",
                    )
                raise
            status = session.get("status")
            status = str(status) if status is not None else None
            # Archived sessions still read back but reject new events, so
            # they have to be replaced rather than reused. The documented
            # marker is a non-null archived_at timestamp; the status field
            # itself never becomes "archived", which is why that check
            # alone never fired. It stays as a fallback in case a surface
            # reports archival through status instead.
            if status == "archived" or session.get("archived_at") is not None:
                return _create_session(
                    client,
                    target=target,
                    session_title=session_title,
                    session_key=session_key,
                    origin="gone_fallback",
                )
            if status in _BUSY_STATUSES:
                # Fails loudly and names the status: a fabricated upstream
                # 409 here would read in the node log like a server answer
                # that never came.
                raise SessionBusyError(status)
            seed_event_id = resume_cursor
            if seed_event_id is None:
                seed_event_id = _latest_event_id(client, resume_session_id)
            return PreparedSession(
                session_id=resume_session_id,
                origin="reused",
                seed_event_id=seed_event_id,
            )
        return _create_session(
            client,
            target=target,
            session_title=session_title,
            session_key=session_key,
            origin="created",
        )
    except QoderApiError as exc:
        raise bridge_error_from_api(exc) from exc


def _create_session(
    client: QoderClient,
    *,
    target: SessionTarget,
    session_title: str | None,
    session_key: str | None,
    origin: str,
) -> PreparedSession:
    """Create a fresh session, carrying the session key if any."""
    metadata: dict = dict(_SESSION_METADATA)
    if session_key is not None:
        metadata[_SESSION_KEY_FIELD] = session_key
    body: dict = target.create_body()
    body["metadata"] = metadata
    if session_title is not None:
        body["title"] = session_title
    session = client.create_session(body)
    return PreparedSession(session_id=str(session["id"]), origin=origin)


def _latest_event_id(client: QoderClient, session_id: str) -> str | None:
    """Id of the newest event so far, as Last-Event-ID seed for the stream."""
    page = client.list_events(session_id, order="desc", limit=1)
    events = page.get("data", [])
    if len(events) == 0:
        return None
    raw_id = events[0].get("id")
    return str(raw_id) if raw_id is not None else None


def fetch_events(
    client: QoderClient,
    session_id: str,
    after_id: str | None = None,
    limit: int = 100,
) -> EventBatch:
    """One page of session events after the cursor, oldest first.

    Backs the polling tool that relays the QCA event stream through the
    workflow's own node events: a loop node calls this each iteration
    with the previous ``next_cursor`` until ``finished``. The page stops
    at the first terminal status frame, so records of a later turn never
    leak into this one's batch.
    """
    try:
        page = client.list_events(
            session_id, order="asc", limit=limit, after_id=after_id
        )
    except QoderApiError as exc:
        raise _session_error(exc, client, session_id) from exc
    records: list[Mapping[str, object]] = []
    next_cursor = after_id
    finished = False
    for record in page.get("data", []):
        records.append(record)
        raw_id = record.get("id")
        if raw_id is not None:
            next_cursor = str(raw_id)
        event_type = record.get("type")
        if event_type == "session.status_terminated" or (
            event_type == "session.status_idle"
            and not _idle_requires_action(record)
        ):
            finished = True
            break
    return EventBatch(records=records, next_cursor=next_cursor, finished=finished)


# How many of the newest events to pull in one page when reading a turn
# back. The terminal status frame and the final ``agent.message`` are among
# the last frames a turn emits, so one page settles both doneness and the
# answer, and the cost stays flat no matter how much the agent did before.
_RESULT_SCAN_LIMIT = 100


def _recent_events(client: QoderClient, session_id: str) -> list[Mapping[str, object]]:
    """The session's newest events first, in a single page."""
    try:
        page = client.list_events(session_id, order="desc", limit=_RESULT_SCAN_LIMIT)
    except QoderApiError as exc:
        raise _session_error(exc, client, session_id) from exc
    return list(page.get("data", []))


def fetch_task_result(client: QoderClient, session_id: str) -> TaskResult:
    """Whether a fire-and-forget turn has finished, plus its answer if so.

    The reading half of ``start_turn``. Where ``fetch_events`` walks the
    whole stream a page at a time for a loop node to relay, this answers
    the two questions a later chat turn actually asks — is it done, and
    what did it say — so the cost stays flat no matter how much the agent
    did in between. One page of the newest events settles both: the newest
    ``session.status_*`` frame is the session's current state until another
    turn starts, and the turn's final ``agent.message`` sits a few frames
    behind it in the same page. That frame is not necessarily the newest
    event — the server appends a bare ``session.updated`` a couple of
    minutes after a turn ends — so frames that carry no session state are
    skipped rather than read as a turn still running. A ``user.*`` frame
    newer than any status frame means another turn was sent before the
    server marked it running, so the older terminal no longer answers it.
    An idle frame pausing for tool actions is not a terminal, and is
    reported as still running.
    """
    events = _recent_events(client, session_id)
    if len(events) == 0:
        # The session exists but has yet to emit anything, so the turn has
        # not started rather than not finished.
        return TaskResult(finished=False, status="pending")
    for index, event in enumerate(events):
        event_type = event.get("type")
        if not isinstance(event_type, str):
            continue
        if event_type.startswith("user."):
            break
        if not event_type.startswith("session.status_"):
            continue
        if event_type == "session.status_terminated":
            return TaskResult(
                finished=True, status="terminated", answer=_answer_in(events[index:])
            )
        if event_type == "session.status_idle":
            if _idle_requires_action(event):
                return TaskResult(finished=False, status="requires_action")
            return TaskResult(finished=True, status="idle", answer=_answer_in(events[index:]))
        break
    return TaskResult(finished=False, status="running")


def _answer_in(events: Iterable[Mapping[str, object]]) -> str | None:
    """The newest agent message carrying text, scanning newest-first.

    Scans the page rather than trusting a server-side ``type`` filter the
    listing endpoint may quietly ignore: were the filter dropped, the newest
    event is the terminal status frame, which holds no text and would read
    back as an empty answer even though the turn did reply.
    """
    for event in events:
        if event.get("type") == "agent.message":
            text = _message_text(event)
            if text is not None:
                return text
    return None


def run_turn(
    client: QoderClient,
    *,
    session_id: str,
    prompt_text: str,
    content_blocks: list[dict] | None = None,
    auto_approve_tool_confirmations: bool = True,
    seed_event_id: str | None = None,
) -> Generator[TurnEvent]:
    """Run one chat turn on an already chosen session.

    The session exists before the turn starts — ``prepare_session`` picks
    or creates it — so its id is available to external consumers while
    the turn streams. Keep-alive is self-describing: a session carrying
    the ``dify_session_key`` metadata stays idle for the next turn and
    seeds the cache; an untracked one archives on success and caches
    nothing. ``seed_event_id`` seeds the stream cursor so events
    predating the new user message are never replayed. ``content_blocks``
    may carry a multimodal user.message content array built from text and
    uploaded image/audio attachments; omitted means a single text block.
    """
    try:
        session = client.get_session(session_id)
    except QoderApiError as exc:
        raise _session_error(exc, client, session_id) from exc
    metadata = session.get("metadata")
    keyed = isinstance(metadata, Mapping) and metadata.get(_SESSION_KEY_FIELD) is not None
    cache_session_id: str | None = session_id if keyed else None
    cache_raw: str | None = None
    try:
        yield from _stream_turn(
            client,
            session_id,
            prompt_text,
            auto_approve_tool_confirmations,
            keep_alive_on_success=keyed,
            initial_last_event_id=seed_event_id,
            cache_session_id=cache_session_id,
            cache_raw=cache_raw,
            content_blocks=content_blocks,
        )
    except QoderApiError as exc:
        if exc.status_code == 409 and exc.error_code != "session_archived":
            # A 409 on the send means another turn owns the session:
            # documented as turn_already_running, but the live API also
            # answers a 409 invalid_request_error while a session is
            # mid-turn; both mean busy.
            raise TurnAlreadyRunningError(
                exc.status_code, exc.error_type, exc.error_code
            ) from exc
        raise bridge_error_from_api(exc) from exc


def _user_message_content(
    prompt_text: str, content_blocks: list[dict] | None
) -> list[dict]:
    if content_blocks is None:
        return [{"type": "text", "text": prompt_text}]
    if not content_blocks:
        raise ValueError("user.message content blocks must not be empty")
    return content_blocks


def start_turn(
    client: QoderClient,
    *,
    session_id: str,
    prompt_text: str,
    content_blocks: list[dict] | None = None,
) -> None:
    """Post one user message to kick off a turn, then return without streaming.

    The fire-and-forget half of ``run_turn``: the agent runs the turn
    server-side whether or not anyone consumes the event stream, so
    posting the user message is all it takes to start it. Nothing is torn
    down here — the session is left running and unarchived, so the caller
    keeps ``session_id`` (with the ``prepare_session`` seed cursor) and
    tails the result later with ``fetch_events``. A 409 means another turn
    already owns the session; a 404 names the namespace searched, since a
    mode set wrong reads exactly like a deleted session.
    """
    try:
        client.send_session_events(
            session_id,
            [
                {
                    "type": "user.message",
                    "content": _user_message_content(prompt_text, content_blocks),
                }
            ],
        )
    except QoderApiError as exc:
        if exc.status_code == 409 and exc.error_code != "session_archived":
            raise TurnAlreadyRunningError(
                exc.status_code, exc.error_type, exc.error_code
            ) from exc
        raise _session_error(exc, client, session_id) from exc


def _stream_turn(
    client: QoderClient,
    session_id: str,
    message_text: str,
    auto_approve_tool_confirmations: bool,
    *,
    keep_alive_on_success: bool,
    initial_last_event_id: str | None = None,
    cache_session_id: str | None = None,
    cache_raw: str | None = None,
    content_blocks: list[dict] | None = None,
) -> Generator[TurnEvent, None, bool]:
    """Post one user message, stream until a terminal status, then tear down.

    The session is always chosen outside this turn, so a send rejected
    as busy or as archived/missing leaves it alone: it belongs to the
    turn still running on it, or no longer exists. The 409 busy
    rejection is documented as turn_already_running, but the live API
    also answers a 409 invalid_request_error while a session is
    mid-turn. ``initial_last_event_id`` seeds the stream cursor on
    resumed sessions so events predating the new user message are never
    replayed.
    """
    turn_failed = True
    cancelled = False
    busy_rejected = False
    gone_rejected = False
    try:
        try:
            client.send_session_events(
                session_id,
                [
                    {
                        "type": "user.message",
                        "content": _user_message_content(message_text, content_blocks),
                    }
                ],
            )
        except QoderApiError as exc:
            if exc.status_code == 404 or (
                exc.status_code == 409 and exc.error_code == "session_archived"
            ):
                # The session vanished or got archived between lookup and
                # send: there is nothing to cancel or archive on it.
                gone_rejected = True
            elif exc.status_code == 409:
                # Busy: the session belongs to the turn still running on it.
                busy_rejected = True
            raise
        yield ProgressNote("user message posted", {"session_id": session_id})
        state = _TurnState(last_event_id=initial_last_event_id)
        stalled = 0
        while True:
            opened_at = time.monotonic()
            cursor = state.last_event_id
            dropped: httpx2.TransportError | None = None
            try:
                with client.stream_session_events(
                    session_id,
                    event_deltas=["agent.message"],
                    last_event_id=state.last_event_id,
                ) as stream:
                    yield from _consume_stream(
                        client,
                        stream,
                        session_id,
                        state,
                        auto_approve_tool_confirmations,
                        cache_session_id,
                        cache_raw,
                    )
            except httpx2.SSEError as exc:
                # SSEError 继承 TransportError。解析错误不会因网络重连而恢复。
                if state.finished:
                    break
                raise BridgeSSEError(
                    f"Failed to parse the SSE events of session {session_id}. {exc}"
                    " Raise sse_max_event_size_mb in the plugin credentials when the size"
                    " limit was exceeded, or reduce the upstream tool output."
                ) from exc
            except httpx2.TransportError as exc:
                if state.finished:
                    break
                dropped = exc
            if state.finished:
                break
            # A drop, or the server closing the stream without a terminal
            # frame. Heartbeats never reach the consumer, so a read timeout
            # means even they stopped: that connection made no progress
            # however long it lived.
            progressed = state.last_event_id != cursor or (
                not isinstance(dropped, httpx2.ReadTimeout)
                and time.monotonic() - opened_at >= _HEALTHY_STREAM_SECONDS
            )
            if progressed:
                stalled = 0
                continue
            if stalled == len(_STALLED_RECONNECT_DELAYS):
                raise BridgeConnectionError(
                    f"event stream for session {session_id} dropped "
                    f"{stalled + 1} times in a row without progress"
                ) from dropped
            time.sleep(_STALLED_RECONNECT_DELAYS[stalled])
            stalled += 1
        turn_failed = False
    except GeneratorExit:
        # The caller cancelled the run: teardown stops the turn, but a
        # persistent session stays idle for the next turn.
        cancelled = True
        raise
    finally:
        _teardown_session(
            client,
            session_id,
            turn_failed,
            keep_alive_on_success=keep_alive_on_success,
            busy_rejected=busy_rejected,
            gone_rejected=gone_rejected,
            cancelled=cancelled,
        )
    return True


def _teardown_call(action: Callable[[str], dict], session_id: str, verb: str) -> None:
    """One teardown call, logging whatever it fails with.

    Teardown runs from a ``finally`` while the caller's generator is
    closing, so it cannot yield a ``ProgressNote`` into the node log. A
    failure here leaves a session running or unarchived and is invisible
    every other way, so it goes to the plugin log with the session id and
    the traceback.
    """
    try:
        action(session_id)
    except Exception:
        logger.warning(
            "qca session teardown could not %s session %s",
            verb,
            session_id,
            exc_info=True,
        )


def _teardown_session(
    client: QoderClient,
    session_id: str,
    turn_failed: bool,
    *,
    keep_alive_on_success: bool,
    busy_rejected: bool,
    gone_rejected: bool,
    cancelled: bool,
) -> None:
    if busy_rejected or gone_rejected:
        # The session belongs to another turn or no longer exists:
        # leave it alone.
        return
    if turn_failed or cancelled:
        _teardown_call(client.cancel_session, session_id, "cancel")
    # A persistent session survives cancellation so the conversation can
    # resume; only failed turns and throwaway sessions are archived.
    keep = keep_alive_on_success and (cancelled or not turn_failed)
    if not keep:
        _teardown_call(client.archive_session, session_id, "archive")


def _consume_stream(
    client: QoderClient,
    events: Iterable[httpx2.ServerSentEvent],
    session_id: str,
    state: _TurnState,
    auto_approve_tool_confirmations: bool,
    cache_session_id: str | None,
    cache_raw: str | None,
) -> Generator[TurnEvent]:
    for event in events:
        # Per the SSE spec the id field is sticky: an event without an
        # ``id:`` line repeats the last one, and an empty id clears it.
        if event.id:
            state.last_event_id = event.id
        # Every upstream frame rides along verbatim; heartbeat comments
        # carry neither an event name nor data and are not events.
        if event.event or event.data:
            yield UpstreamEvent(
                event=event.event, id=event.id or None, data=event.data
            )
        if event.event == "event_start":
            continue
        if len(event.data) == 0:
            continue
        payload = json.loads(event.data)
        if event.event == "event_delta":
            text = _delta_text(payload)
            if text is not None:
                yield AssistantDelta(text=text)
            continue
        raw_event_type = payload.get("type")
        event_type = str(raw_event_type) if raw_event_type is not None else event.event
        if event_type == "agent.message":
            state.buffered_text = _message_text(payload)
            raw_id = payload.get("id")
            state.message_event_id = str(raw_id) if raw_id is not None else None
        elif event_type in ("agent.tool_use", "agent.mcp_tool_use") and payload.get(
            "evaluated_permission"
        ) == "ask":
            yield from _confirm_tool(client, session_id, payload, auto_approve_tool_confirmations)
        elif event_type == "agent.custom_tool_use":
            # The turn would block forever waiting for user.custom_tool_result;
            # fail fast instead of hanging on heartbeats.
            raise BridgeError(
                f"session {session_id} requested a client-side custom tool, "
                "which this bridge cannot execute"
            )
        elif event_type == "span.model_request_end":
            usage = payload.get("model_usage")
            if isinstance(usage, Mapping):
                raw_credits = usage.get("credits")
                if isinstance(raw_credits, int | float):
                    state.credits += float(raw_credits)
        elif event_type == "session.error":
            error = payload.get("error")
            if not isinstance(error, Mapping):
                error = {}
            details = " ".join(
                f"{field}={error[field]}"
                for field in ("type", "qoder_error_code", "message")
                if isinstance(error.get(field), str | int | float)
                and str(error[field]).strip()
            )
            suffix = f": {details}" if details else ""
            retry_status = error.get("retry_status")
            if isinstance(retry_status, Mapping) and retry_status.get("type") == "retrying":
                # 服务端仍在重试
                # 继续消费事件以避免失败清理取消这一轮
                logger.warning(
                    "qca session %s reported a recoverable error; "
                    "waiting for upstream retry%s",
                    session_id,
                    suffix,
                )
                continue
            raise BridgeError(f"session {session_id} reported an error{suffix}")
        elif event_type == "session.status_idle" and _idle_requires_action(payload):
            # Mid-turn pause, not a terminal: the session waits on pending
            # tool actions the confirmation handler already answered, or
            # that the runtime resolves on its own, and resumes the same
            # turn afterwards.
            continue
        elif event_type in ("session.status_idle", "session.status_terminated"):
            state.finished = True
            if cache_raw is None:
                # Always carry a resume value: unkeyed turns emit the
                # ephemeral session's id and the session node treats it
                # as gone on the next turn, so downstream assigners
                # always find the variables they reference.
                cache_id = cache_session_id or session_id
                cache_raw = (
                    f"{cache_id} {state.last_event_id}"
                    if state.last_event_id is not None
                    else cache_id
                )
            yield TurnOutcome(
                session_id=session_id,
                status="terminated" if event_type == "session.status_terminated" else "idle",
                message=state.buffered_text,
                message_event_id=state.message_event_id,
                credits=state.credits,
                cache_session_id=cache_session_id,
                cache_raw=cache_raw,
            )
            return


def _idle_requires_action(payload: Mapping[str, object]) -> bool:
    """True when an idle frame is a mid-turn pause, not a turn terminal."""
    reason = payload.get("stop_reason")
    return isinstance(reason, Mapping) and reason.get("type") == "requires_action"


def _confirm_tool(
    client: QoderClient,
    session_id: str,
    payload: Mapping[str, object],
    auto_approve_tool_confirmations: bool,
) -> Generator[ToolConfirmation]:
    raw_tool_use_id = payload.get("id")
    tool_use_id = str(raw_tool_use_id) if raw_tool_use_id is not None else None
    raw_tool_name = payload.get("name")
    tool_name = str(raw_tool_name) if raw_tool_name is not None else None
    decision = "allow" if auto_approve_tool_confirmations else "deny"
    confirmation: dict = {
        "type": "user.tool_confirmation",
        "result": decision,
    }
    if tool_use_id is not None:
        confirmation["tool_use_id"] = tool_use_id
    if decision == "deny":
        confirmation["deny_message"] = _DENY_MESSAGE
    client.send_session_events(session_id, [confirmation])
    yield ToolConfirmation(tool_use_id=tool_use_id, tool_name=tool_name, decision=decision)


def _delta_text(payload: Mapping[str, object]) -> str | None:
    """Text of an event_delta frame, or None for non-text deltas."""
    delta = payload.get("delta")
    if not isinstance(delta, Mapping) or delta.get("type") != "content_delta":
        return None
    content = delta.get("content")
    if not isinstance(content, Mapping) or content.get("type") != "text":
        return None
    text = content.get("text")
    return str(text) if isinstance(text, str) else None


def _message_text(payload: Mapping[str, object]) -> str | None:
    """Concatenated text blocks of a buffered agent.message event, or
    None when the event carries no text."""
    content = payload.get("content")
    if not isinstance(content, list):
        return None
    parts: list[str] = []
    for block in content:
        if isinstance(block, Mapping) and block.get("type") == "text":
            text = block.get("text")
            if isinstance(text, str) and len(text) > 0:
                parts.append(text)
    if len(parts) == 0:
        return None
    return "".join(parts)
