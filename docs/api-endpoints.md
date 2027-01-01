# HTTP / WebSocket API

The browser (and any client) drives everything through a small REST surface plus one multiplexed
WebSocket. Highlights: `POST /api/login`, `POST /api/logout`, `GET /api/status`,
`GET /api/ws-ticket`, `GET /api/ws`, `GET/POST /api/projects`, `GET /api/harnesses`,
`GET/DELETE /api/projects/{id}`, `GET/POST /api/projects/{id}/threads`, `POST /api/projects/{id}/threads/start`, `DELETE
/api/projects/{id}/threads/{thread_id}`, `POST
/api/projects/{id}/threads/{parent_thread_id}/subagent-links/{item_id}/open`, `PATCH
/api/projects/{id}/threads/{thread_id}/title`,
`POST /api/projects/{id}/threads/{thread_id}/archive`,
`GET /api/projects/{id}/threads/{thread_id}/history`,
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/diffs/{diff_id}`,
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/command-output`,
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/command-output-links`,
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/tool-output`,
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}`,
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items`,
`GET /api/projects/{id}/threads/{thread_id}/deletion-impact`,
`GET /api/projects/{id}/models`,
`GET /api/tokens`, `GET /api/projects/{id}/tokens`,
`POST /api/projects/{id}/threads/{thread_id}/workspace-size/refresh`,
`POST /api/projects/{id}/workspace-size/refresh`,
`GET /api/projects/{id}/threads/{thread_id}/highlight|raw|image`, `POST
/api/projects/{id}/threads/{thread_id}/linkify`, `POST
/api/projects/{id}/threads/{thread_id}/render`,
`GET /api/projects/{id}/git/status`, `GET /api/projects/{id}/git/diff`, `GET /api/browse`, `GET
/api/browse/roots`, `POST /api/browse/mkdir`, `GET /api/projects/{id}/harnesses/{name}/mcp`, `POST
/api/projects/{id}/harnesses/{name}/mcp/reload`, and `POST
/api/projects/{id}/harnesses/{name}/mcp/oauth-login`. Wire types are defined once in
`giskard-proto`. See
[§13.6](../specs/giskard-specification.md) for the message protocol.

`GET /api/browse/roots` answers `{roots}`: the `browse.roots` that exist, as canonical paths, each
once, in the order configured. It has the same shape for none, one or several. `GET
/api/browse?path=…` lists one folder inside them; it is a `403` outside them and a `400` without a
`path`. Where browsing starts, and whether there is a folder above to go to, is left to the client.

The MCP routes address one harness instance of the project: `{name}` is a `[harnesses.<name>]`
declaration, and an undeclared name is a `404`. The browser addresses the open thread's harness and
hides the MCP menu on a draft, which has no instance yet. There are no project-wide
`/api/projects/{id}/mcp` paths.

`GET /api/projects/{id}/harnesses/{name}/mcp` takes an optional `thread=<thread_id>` query
parameter, which the browser sets to the open thread's id. It is a hint, not a scope: a harness
with one process per thread (Claude Code) reports that thread's process (for a sub-agent thread,
the process that carries it), and Codex, with one process per project, ignores it. A thread that
is not open (closed since the page rendered, or never opened) is answered for the instance (the
Claude Code adapter's thread-less probe), a thread of another project is a `404`, a thread on
another declaration is a `400` naming its harness, and a malformed id is a `400`. Without the
parameter the instance answers for itself. The reload and OAuth-login routes take no thread.

Its response is `{servers, capabilities}`; each server is `{name, auth_status, connection?,
server_info?, tools, resources?, resource_templates?}`. `connection` is `{state, error?}`, with
`state` one of `not_started`, `starting`, `connected`, `authentication_required`, `failed`,
`cancelled`, `disabled` or `unknown` (a state the adapter did not recognise, its raw name in
`error`); `error` is the harness's reason for a `failed` state. `connection` is absent when the
harness does not report it. `resources` and `resource_templates` are absent (or `null`) when the
harness cannot report them, which is the case for Claude Code, whose stdio host exposes no
resource listing; an empty array means the harness reported none. Codex reports both, and
`connection` from its `runtimeStatus`.

`GET /api/status` returns process-wide health: `ui_version`, the content identity of the server's
embedded JavaScript, and `disk_usage`, the disk usage monitor's latest projection. The browser compares
`ui_version` with the identity embedded in its loaded page before opening or reopening a WebSocket
and before a draft creates a thread. A mismatch means the tab predates a server upgrade, so it stops
reconnecting and polling and asks the user to reload before version-sensitive messages can reach
stale JavaScript. `disk_usage { enabled, check_interval_seconds, checked_at, paths }` lists one
entry per configured path in configuration order, the data directory first, each with `path`,
optional `available_bytes` and `total_bytes`, `min_available_bytes`, `low`, and optional
`error`. Paths sharing a filesystem remain separate entries. `checked_at` is `null` before the first
check. A failed or timed-out sample sets the entry's `error` and keeps its previous measurement and
`low` state instead of implying recovery; a check taking more than 10 seconds reports that way while
other paths continue, and at most one check per path is outstanding. The route reads the monitor's
projection and never samples the filesystem itself. The browser polls it every
`check_interval_seconds` (capped at about 24 days, the browser timer limit) from login onward,
without a thread or a WebSocket, whether or not monitoring is enabled, and shows an app-wide banner
while any entry is low or unreadable. A failed poll keeps the last banner and the cadence. Disk
usage is never sent over the WebSocket.

`GET /api/projects/{id}/threads` also reports how much disk each workspace uses, from the workspace
size monitor's in-memory table, the way it reports `deletion`:
- each thread that holds a worktree record, archived ones included, has a `worktree_size`. Threads
  working in the project's checkout, and sub-agents working in their owner's worktree, have none;
- the response has a `checkout_size` for the project's own workspace (`workspace_root`, else `dir`),
  measured over its whole repository: from the nearest directory at or above it holding `.git`,
  without crossing a filesystem, or the directory itself outside any repository. The data directory
  is left out;
- both are absent on a server that does not run the monitor, such as `giskard-server-replay`. Other
  routes returning a thread summary (rename, archive) never carry `worktree_size`.

Each size is `{ path, bytes, measured_at, attempted_at, partial, unreadable_dirs, error,
large_dirs }`:
- `path`, the directory last walked, `null` until a walk of it ends;
- `bytes`, allocated bytes as `du` counts them, `null` until the first successful walk, so an entry
  with no `bytes` is not measured yet;
- `measured_at`, when the successful walk that produced `bytes` ended;
- `attempted_at`, when the walk behind the entry's latest change ended, successful or not;
- `partial` and `unreadable_dirs`, set when directories could not be read;
- `error`, set when the last attempt failed, which keeps the previous measurement;
- `large_dirs`, up to 10 `{ path, bytes }` relative to `path`, largest first.

An entry changes only when one of those values does: a later walk finding the same size leaves it,
both times included, as it was. When an entry changes the server sends `ThreadCatalogChanged`, at
most once every 5 seconds, so browsers with a WebSocket refetch their lists. Listing never walks
anything. Walks run in the background at the lowest CPU priority, resting as long as they work:
every workspace once at startup, busy ones every 5 to 15 minutes depending on how long their walks
take, others after activity. Sizes live in memory only.

`POST /api/projects/{id}/threads/{thread_id}/workspace-size/refresh` re-measures the workspace the
thread works in (its own worktree, its owner's for a sub-agent, otherwise the project's checkout),
and `POST /api/projects/{id}/workspace-size/refresh` the project's checkout, ahead of every other
background walk. Neither takes a body; both answer `202` with no body.
- A walk answering a request always changes the entry, at least its `attempted_at`, so the
  refetch it causes shows the request done.
- A request for a workspace already queued is a no-op that still answers `202`; one for a
  workspace being walked walks it again afterwards.
- `404` for an unknown project or thread, an orphan thread, a thread under another project's id,
  or a workspace the monitor has not catalogued yet (a project or worktree created since its last
  30-second tick).
  The server never walks a path a client supplies.
- `503` when the monitor is not running: on a server that does not start it, and during shutdown.

`GET /api/ws-ticket` returns only the short-lived `ticket`.

`GET /api/ws` takes that ticket as `?ticket=`. A request with an `Origin` header, which every browser
sends on an upgrade, is a `401` without a valid one even when it carries the session cookie; a client
that sends no `Origin` may use the cookie alone.

`GET /api/ws` sends a WebSocket protocol ping every `[websocket] keepalive_seconds` (25 by default;
`0` sends none), which browsers answer with a pong on their own. An idle thread otherwise leaves the socket silent, and the proxies, tunnels and NATs
on the way (Cloudflare after about 100 seconds) drop silent connections, which the browser reports
as close code 1006. The JSON `ping`/`pong` messages are separate: the browser's own liveness check
when a tab comes back to the foreground or the network returns.

`POST /api/projects` takes a name, a directory, an optional `workspace_root`, and an optional
`harness`: the name of a `[harnesses.<name>]` declaration in `config.toml`. Omitted, the project is
stamped with the declaration marked `default` (the first declared one when none is marked; `codex`
when no `[harnesses]` table exists). A name the config does not declare is a `400` whose message
lists the declared names, and nothing is created. The chosen name is stored in `project.json` as
`harness` and is the project's default declaration: what a new thread runs on unless its draft
picks a model of another declaration; `GET /api/projects/{id}` returns it.
`GET /api/harnesses` lists the declarations in declaration order as `{"harnesses": [{"name", "kind",
"default"}]}`, where `kind` is `codex` or `claude-code`, with exactly one entry marked `default`;
the new-project modal shows its harness select only when more than one is listed. A project whose
stored name is no longer declared opens its threads on that name read-only with a warning whose
`detail` names the missing declaration and `[harnesses]`, and `POST
/api/projects/{id}/threads/start` on it without a `harness` is a `400` with the same message.

`POST /api/projects` has no `default_model`. A project record
stores no model at all. The model a new thread starts on is derived from the project's catalog when
the draft opens (the harness's default when it marks one, else the first entry), so it tracks the
current provider and harness configuration rather than caching a choice that can go stale.
`GET /api/projects/{id}/models` is the only model-listing endpoint: the declared
`[[providers.<id>.models]]` entries, plus each listing-enabled provider's `/v1/models` discovery and the
harness's own catalog, with unknown provider ids and per-provider discovery failures reported in
`warnings`. There is no project-less equivalent. Both discovery and the harness catalog need a
provider's endpoint, which only a harness knows, and there is no harness until a project is open —
so a project-less list could only ever repeat `config.toml` back, which is why neither
`GET /api/models` nor `POST /api/models/refresh` exists. The thread picker's reload button re-runs
this endpoint for the active project.

Each project runs one harness instance per declaration it uses, and each instance has its own
catalog. Without a query the endpoint composes every declared harness in declaration order,
creating each instance if needed — what a draft offers. `?harness=<name>` composes that declaration
alone, which is what an existing thread's picker requests, so opening a thread on one declaration
never starts the others; an undeclared `<name>` is a `404`. The response is one flat `models` list
in which every entry carries `harness`, the declaration whose instance offers it, beside the
descriptor fields. `warnings` entries carry `harness` too, and a harness-level warning's `source`
is `harness:<name>`. `harnesses` indexes the composed declarations in declaration order as
`{"name", "kind", "default", "capabilities"}`: `default` marks the catalog's default declaration,
and `capabilities` holds that instance's capability flags (spec §4.2), present only when it
answered. An instance that cannot start is not a failure of the response: its group is listed
without `capabilities` and `warnings` carries its `harness:<name>` entry. `project_harness` names
the project's default declaration, which the draft preselects. There is no top-level
`capabilities`. The browser gates its mode, permission, model, effort, and compaction controls on
the flags of the active harness — the draft's selected group, or the open thread's own (spec
§13.5) — and groups the picker by harness only when more than one is declared.

`POST /api/projects/{id}/threads/start` takes an optional `harness`, the declaration the thread is
created on; omitted, the project's `harness` applies. The browser sends it only when the picker
offered a choice. A named declaration the config does not declare is a `400` whose message lists
the declared names, and no thread is created. The thread's `harness` is fixed from then on, like its
provider: its native id exists in exactly one harness home. The start and open responses and every
thread summary carry the thread's `harness`. A thread stamped with a declaration that is no longer
declared opens read-only naming it, while its siblings on declared harnesses open normally: a
missing declaration degrades that thread, not the project.

`POST /api/projects/{id}/threads/start` takes `git_strategy`, which decides where the thread's
working tree comes from: `shared` (the project's own checkout — the default, and what an omitted
field means) or `worktree` (a linked Git worktree of its own, §7.1). It is an enum rather than a
flag so the set can grow, and an unrecognized value is rejected rather than treated as the default:
a client that asked for isolation and was silently given the shared checkout would have no way to
tell.

`POST /api/projects/{id}/threads/start` creates the durable thread from the first user message or
attachment set, persists a deterministic title generated from the prompt or first attachment name,
and returns the title with the new thread and turn identifiers and `input_id`, the id the server
minted for the first prompt (that prompt's echoed `UserMessage` carries it). Both this response and
the existing
thread open response include `turn_steering`, sampled from the attached harness; a degraded
read-only open reports `false`. The request accepts optional
transient attachment payloads; Giskard validates them and does not persist raw attachment bytes.
Image MIME types must match PNG, JPEG, GIF, or WebP file signatures. Raw bytes are also redacted
before turns enter the parsed in-memory history cache. The Codex adapter transfers non-image files
into a randomized per-turn directory under the harness host's temporary directory. It removes the
directory after turn completion, upload/start failure, stream loss, channel closure, or shutdown;
it never writes uploads into the project workspace.

`POST /api/projects/{id}/threads` requires `thread_id` and opens that existing persisted local
thread. A thread whose turns are still in the flat layout of an earlier version is listed by `GET`
but refused here with `409 Conflict`, before any harness starts; the body says to stop the server,
run `giskard-admin migrate-storage`, and start it again. Any other route that reads or writes such
a thread's turns answers the same `409`, and the WebSocket reports it as a `thread_needs_migration`
error. Linked transcript items use the dedicated parent/item endpoint above; the server resolves
native routing, ownership, provenance, prompt, and lifecycle evidence from its authoritative item
rather than accepting those fields from the browser. The parent thread must already be open with a
live event owner; otherwise the linked-item open request returns `409 Conflict`. Thread summaries
include the effective
`workspace_root` the thread uses for file reads, Git status and diffs — the project's workspace for
shared threads, the inherited worktree
workspace for isolated threads and their sub-agents. Thread summaries and browser-facing sub-agent
payloads omit native harness thread IDs. Every summary carries the thread's durable metadata
`revision`. The WebSocket's typed `ThreadState` carries the same revision with title, mode, selected
model, effective context window, permission preset, and thread token aggregates; it never exposes
the persisted native harness id or internal per-model/worktree caches. A committed catalog change,
or a change in a workspace size the list shows, sends `ThreadCatalogChanged`, which coalesces into serialized refetches of the known project thread
catalogs. Metadata and catalog invalidations use a coalescing replacement lane, so a full socket
queue neither blocks the committing task nor permanently drops the latest value. Replacements go
directly from that lane to the socket writer and do not consume ordered event capacity. Mode,
model, and permission messages require a `request_id`; the initiating browser receives a correlated
`ThreadMetadataResult` after commit, including for no-op changes, or an `Error` carrying that id.
`TokenUpdate` no longer exists; thread totals use the revisioned metadata snapshot.

An internal `orphan` native thread is omitted from thread lists and returns not-found from detail,
history, and browser mutation routes until authoritative relationship evidence classifies the same
ID as a read-only sub-agent. It cannot be opened or imported as a primary. Model or mode fields may
be the reserved string `"unknown"` when the provider supplied no authoritative value; clients must
display that state and must not submit it as a model or mode selection.

Agent-produced diffs are advertised as bounded descriptors in live events and history. `GET
/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/diffs/{diff_id}` returns the exact captured
unified or structured content on demand. It reads active runtime state or the immutable completed
turn payload; it never recomputes the current workspace diff. A superseded active identity returns
JSON `409 diff_superseded` with the current descriptor, while an unknown turn or identity returns
404. A descriptor in history can carry `available: false`: the saved turn names the diff but no
longer holds its content, the endpoint returns 404 for it, and the browser shows "Diff unavailable"
instead of offering to open it. This endpoint is distinct from `/api/projects/{id}/git/diff`, which
intentionally answers a current-worktree question.

Completed command events and history carry a bounded 8 KiB tail preview and output statistics,
not the completed output body. `GET
/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/command-output` lazily returns
all durably retained output as `text/plain; charset=utf-8`. The
`X-Giskard-Output-Truncated`, `X-Giskard-Output-Original-Bytes`, and
`X-Giskard-Output-Original-Lines` headers describe the provider output before durable truncation.
For a stored item that marks its output truncated without recording those sizes, which Giskard
never writes, they carry the sizes of the retained output instead: a floor, not the original.
Its strong `ETag` identifies the exact retained bytes. `GET` on the sibling `command-output-links`
path accepts that value in the required `If-Output-Match` header and returns only link spans,
without uploading or echoing the output. A missing precondition returns 428 and a stale version
returns 412; the browser keeps the raw output as plain text in either degraded case.
The lookup uses active runtime state first and immutable history second; unknown, wrong-kind,
unavailable, and still-running items all return 404. The browser requests it only when the command
overlay opens and releases the fetched body when that overlay closes.

Completed tool events, reconnect snapshots, `WireTurn`, and history retain all non-output fields
but replace a present terminal JSON output with `WireToolOutput { serialized_bytes, version }`.
`GET
/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/tool-output` lazily returns
the complete output value itself as compact JSON with exactly `application/json`. Its strong
`ETag` equals the descriptor version, and `serialized_bytes` equals the response-body length.
Explicit JSON `null` is a present four-byte body; missing output has no descriptor.

The lookup resolves completed active runtime output first, then targets the selected immutable turn
and item. Runtime authority remains available across the persistence race and while
`PersistenceBlocked`; active, persisted, and legacy reads return byte-identical JSON. Project,
thread, turn, and item containment is enforced before lookup. Unknown or cross-container items,
non-tool items, absent or unavailable output, and still-running tools all return the same 404.
The browser fetches only while the matching tool overlay is open and accepts the body only when its
`ETag` still matches the selected descriptor.

A command or tool that settles after its turn was persisted is amended into that turn: one record
for the settled item is appended to the turn's payload file, and nothing is written to the history
index. Both routes then serve the late output — from the runtime while it is still held, and from
the payload once the amendment is durable and the runtime copy has been dropped, under the version
the amended output hashes to. An amendment that cannot be written keeps
the runtime copy, so a connected client and these routes still serve the output until the process
restarts.

`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}` returns an item as
state-tagged JSON. A `started` response carries the same browser-safe `WireItemStart` as the live
event. A `completed` response carries the item with command or tool output descriptors only, never
the output or diff body. Lookup checks the active runtime first, then the immutable turn payload,
then runtime again across the persistence race. Missing threads, turns, items, cross-container
identities, mismatched live turn ids, and items that have not started all return 404.

`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items?before=<ItemId>&limit=N` pages a
turn's items and returns `{ turn_id, items, has_more }`, oldest-first: the `limit` items before
`before`, or ending at the newest item when `before` is absent. `limit` defaults to `[history]
turn_items` (100) and is clamped to 1–100. It is how the browser loads the items a live turn's
reconnect snapshot left out (that snapshot's `omitted { count, before }` names the first cursor).
Lookup mirrors the item endpoint: the live runtime, then the turn's payload, then runtime again
across the persistence race. A live page holds only settled items (never one still open or still
running, and never the turn's prompt echo, all of which the snapshot always carries), each with
command or tool output descriptors only; a persisted page holds the payload's items in display
order. In both, a completed reasoning note carries the 1 KiB head preview that history uses, and
the item endpoint above returns its full text. A missing thread or turn is a 404, and so is a
`before` naming no item of the turn — unlike the history route, which treats an unknown cursor as
the newest page — since a cursor only ever comes from this turn's snapshot or an earlier page.

Process-local thread state is published separately: `ThreadRuntimeOverview { revision, threads }`
is a global replacement snapshot (including an empty `threads` list) listing each thread that has a
turn, an outstanding request, or a shell command still running (`command_running`, which can
outlive the turn),
`ThreadDeletionProgress { project_id, thread_id, state, deleted, total, error? }` is the latest
count of a background thread deletion, sent to every client and coalesced per root thread so a
slow socket sees only the newest value (a `done` message is the last one; the catalog invalidation
that follows removes the row), `RequestState` carries a
per-request revision and the authoritative pending/responding/resolved status for each approval or
server request, and
`RunningTasks { thread_id, revision, tasks, server_time_ms }` owns only the Tasks menu and its
controls. Tasks carry identity and lifecycle metadata but no command or tool output;
`server_time_ms` is the server's clock when the message was sent, from which the browser measures
elapsed times against tasks' `started_at_ms` whatever its device's clock says. Task-card navigation and the command
`Open` action resolve the matching transcript row, paging the existing authenticated history API
when an `after_turn` command's owning turn is not loaded. Output remains owned by ordered events,
history, and `LiveTurnSnapshot`. Approval decisions and
server-request responses both include `thread_id` so the runtime registry can validate and claim
the request atomically instead of consulting a global request-to-thread routing map.
See [Sub-agent threads](subagents.md) for the full contract.

The WebSocket distinguishes starting work from steering it. `SendInput { thread_id, request_id,
text, attachments? }` starts a new turn and remains rejected with `thread_turn_active` if one
already owns the thread. `SteerInput { thread_id, request_id, turn_id, text }` appends text to
that exact acknowledged
active user turn; Giskard never creates a new turn or queues a follow-up for it, though Claude Code
runs a steer that missed its turn's last tool boundary as the next turn (spec CS2). Steering
rejects stale or unacknowledged IDs, manual compaction, persistence-blocked and read-only threads,
and unsupported harnesses. Success appears through the ordinary `UserMessage` item carrying the
steer's input id, in the steered turn or that next one. A direct steering
error is sent only to the initiating client and does not clear the real active turn. Attachments
are disabled while a turn is active because steering is text-only.

The server mints an input id (a random v4 UUID, as a lowercase string) for every prompt and steer; a
client never sends one. Both frames require a `request_id`, the browser's token for that send (a
frame without one is `invalid_ws_message`). The server answers the sending connection, and only it,
with `InputAssigned { thread_id, request_id, input_id }` once the checks that need no harness have
passed and before the harness is called. Replies and transcript events share the connection's
ordered lane, so the reply precedes every event for that input. It names the input; acceptance is
still the turn's `turn_started` and the echo. A failure, before or after the reply, is an `Error`
carrying the frame's `request_id`. The token is copied back, never checked: a reused token gets a
fresh id each time. The echoed `UserMessage` item carries `input_id`, and `turn_started` carries the
prompt's `input_id` for every turn Giskard started, live and at the head of a `LiveTurnSnapshot`.
Ids are also stored in the turn payload, but nothing reads them back except a reconnect's
`HistoryDelta`.

Every live `Event` frame carries `sequence`, the process-local number the runtime gave the event
when it applied it (absent for an event no live snapshot holds: an amendment or late completion for
a persisted turn, or an event that names no turn; those are always applied). A subscribe bootstrap
sends its `HistoryDelta`, then its `LiveTurnSnapshot` if a turn is running, then `BootstrapComplete
{ thread_id, through, steers }`, then its running tasks and request states. The history and snapshot
hold every event of the thread numbered through `through`: a client applies the live events it
received during the bootstrap only above it, and drops later ones at or below it (spec RS1–RS3).

Steers the harness has not yet reported on are the server's to list, and every steer's outcome is a
row of its turn (spec SP1–SP4, SO1–SO4). Once a `SteerInput` passes its checks, the server records
it and sends `SteerPending { thread_id, sequence, steer }` to every subscriber of the thread, after
the sender's `InputAssigned`; `steer` is `{ input_id, turn_id, text, request_id }`, the `request_id`
being the sending frame's token. The adapter then reports the steer as one `user_message` item
carrying its `input_id`: the echo, or a failed row with `failure: { reason, detail? }`, `reason` one
of `refused`, `interrupted`, `not_taken_in`, `withdrawn`, `lost`. The steer stops being pending when
that row is applied, and nothing else settles it. The sender's `Error` says whether the steer was
recorded: `turn_steer_failed` only for a recorded steer the harness answered with an error, whose
failed row settles it; any other code is a steer refused before it was recorded, which has no row. A
bootstrap's `BootstrapComplete` lists the steers still pending in `steers`, read with its live
snapshot.

`GET /api/projects/{id}/threads/{thread_id}/history` returns completed turns oldest-first as
`{ thread_id, turns, has_more }`. `before=<TurnId>` selects the page immediately before that turn;
without it the endpoint returns the newest page. `limit` is optional and is clamped to 1–100 turns;
the configured `[history] initial` default applies to the newest page and `page` to older pages.
History pagination is authenticated HTTP, not a WebSocket message, and a thread outside the named
project returns 404. Completed reasoning text is delivered as a line-bounded 1 KiB prefix while
keeping its first non-blank line whole; the item endpoint serves the full note.

A `HistoryDelta` does not report a late item completion: the amendment writes no index record, so a
delta still carries only the turns strictly after the client's cursor. A client that was shown a
running task on an already-persisted turn — `RunningTasks` marks those with `after_turn` — notices
that the task is absent from the running-task snapshot it is sent on reconnect, and reads the
settled item from
`GET /api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}`, which serves it from
the amended payload once the runtime copy is gone.

A turn carries `skipped_records` when part of its payload file could not be read. Payload reads are
best-effort — an unparseable record is logged, counted and skipped, and the turn is still
delivered from what remains — so the count is how a client learns the turn may be incomplete. It
is omitted when zero, which is every healthy turn, and it appears on `WireTurn` wherever one does:
the history page, the bootstrap, and resync deltas.

If you open a thread whose agent can no longer be started — most often because its
**provider was removed from config** (e.g. you swapped one proxy provider id for another) — the
thread still opens **read-only**: its history loads, a persistent banner above the composer names
the missing provider, and the composer is disabled. To rescue such a thread, pick a model from a
configured provider in the model picker (it
is unlocked for read-only threads): Giskard re-resumes the native thread under the new provider,
verifies the agent actually applied the switch before persisting it, and the thread becomes live
again with its history intact. The same verified switch works for any thread that hasn't been
opened since the server started; threads with a live agent session stay bound to their provider
(create a new thread to change providers there).

Agent-owned sub-agent threads are independently and permanently read-only. Their composer, compact,
model/mode/permission controls, rename, archive, direct delete, and workspace writes such as
`SavePlan` are disabled or rejected with `thread_read_only` before harness I/O. This restriction is
not recoverable through
a provider switch. Matched approval/server-request responses, interrupting active work, command
termination, transcript/history reads, and navigation remain supported.

`DELETE /api/projects/{id}/threads/{thread_id}` runs the preflight in the request and the
deletion itself in the background. The preflight refuses with `409` when any thread in the subtree
has an active turn or running command, when another deletion is still running in the project, or
when the thread — or any linked child it cascades to — has a Git worktree holding work that exists
nowhere else: uncommitted changes, or commits on its branch that no other ref reaches. The message
names what would be destroyed. `?force=true` deletes anyway, which is what the browser sends once
its confirmation card has shown the same facts. Once the preflight passes the response is
`202 Accepted` with `{ thread_id, total }`, `total` counting the root and every descendant the
cascade will delete, leaf-first. A thread with more than a thousand sub-agents takes a while, and
nothing about the request has to wait for it: the cascade is owned by the server process, holds
the project's lifecycle lock until it stops, and reports over the WebSocket (below).

While it runs, every thread in the subtree is fenced: open, subscribe (`thread_deleting`), rename,
archive, a second delete, and project deletion all answer `409`. The cascade stops at the first
thread it cannot delete and keeps that thread, so a failed deletion leaves the root and every
ancestor of an undeleted thread in place — the same request retried deletes what is left. Each
step is bounded (Git and Codex calls by their own timeouts, the harness stop and the file removal
by a 30-second one), so a hung disk fails the deletion rather than holding the project. A harness
stop that times out leaves the thread intact for the retry. A file removal that times out is past
the point of no return — the directory is already renamed out of enumeration — so it keeps running
on its own, that thread counts as deleted, and the cascade stops there with a message saying the
removal is still finishing.

`GET /api/projects/{id}/threads/{thread_id}/deletion` returns the cascade's record —
`{ project_id, thread_id, state, deleted, total, error? }` with `state` one of `running`, `failed`,
`cancelled` — and `404` once it finished (the thread is gone) or when none was started. The same
record rides on the thread list as each root's optional `deletion` field, so a tab that missed the
messages shows the same bar. `POST /api/projects/{id}/threads/{thread_id}/deletion/cancel` asks a
running cascade to stop after the thread it is on (`204`; the record then reads `cancelled`). On a
record that already stopped it answers `409` rather than discarding the reason it stopped: that is
`DELETE /api/projects/{id}/threads/{thread_id}/deletion`, which dismisses a failed or cancelled
record so the row returns to normal (`409` while the cascade still runs). A failed or cancelled
record otherwise stays until the next delete of the same root replaces it or the project is
deleted. A server shutting down stops a cascade between threads and records it as `cancelled`.

Deleting a thread takes its worktree and the branch it started on; branches the agent created
during the thread are left alone, since they live in the shared repository and are the user's now.
A worktree that will not come down fails the cascade at that thread with the same message the
refusal used to carry, and `?force=true` on the retry accepts whatever is left behind. Deleting a
*project* sweeps its worktrees unconditionally — that confirmation is project-scoped and one
thread's unfinished work must not strand the rest half-deleted.

The requested deletion root must be a primary thread. Requesting deletion of an individual
sub-agent returns `409 thread_read_only`; deleting a primary recursively removes its linked child
threads after the existing subtree preflight succeeds.

`GET /api/projects/{id}/threads/{thread_id}/deletion-impact` reports, per worktree in that
subtree, the branch, the uncommitted-change count, the count of commits reachable from no other
ref, and a `summary` sentence when either is non-zero. It exists so a confirmation can state the
cost before the user decides rather than after they try. When Git cannot answer for a worktree, the
endpoint returns `503` rather than reporting zeroes: "the cost could not be determined" and "nothing
would be lost" lead to opposite confirmation copy, so a client must not read the first as the
second. The matching `DELETE` refuses for the same reason.

Six endpoints resolve a path against a thread's workspace, and all six name that thread in the
path — there is no thread-less form. The thread is part of the request rather than an optional
scope, because a caller that could omit it would be answered from a workspace it never named. That
workspace is the thread's own Git worktree when it was started with one, its parent's when it is a
sub-agent, and the project's otherwise (§7.1) — so with isolation the answer genuinely differs
between threads of one project, and the same path names a different file in each. An unknown
thread, or one belonging to another project, is a `404` rather than a silent answer.

The workspace is where a relative path resolves; the files in reach are those inside it or inside one
of `browse.roots` (`/` when unset, nothing when empty). Paths are canonicalized first, so `..` and
symlinks do not escape, and only regular files count: a directory, FIFO or device is refused unopened. The three that
read answer one `403` for a path that is missing, out of reach or not a regular file. `raw` and
`image` stream the file, whatever its size.

They use the workspace for two different things, which is worth keeping straight:

- **`highlight`, `raw` and `image` read the file.** The workspace decides which bytes come back, so
  the wrong one is answered successfully with the wrong content.
- **`linkify`, `command-output-links`, and `render` only test that a path exists.** None opens a file: `linkify` and `command-output-links` return
  spans for the candidates the read endpoints would open, with a path relative to the workspace
  inside it and absolute elsewhere, and `render` is
  workspace-independent apart from running that same pass to decide which text becomes a
  `.path-link` button. The wrong workspace there costs a link, not content — a path rendered
  clickable that then fails to load, or a real file left as plain text.

That second group is why they belong on the same scope as the first. The existence check is a
prediction about what the read endpoints will serve; resolve them against different workspaces and
the UI renders links that break when clicked. A workspace path that cannot be canonicalized simply
yields no links for relative paths, so `render` still returns correct Markdown.

`GET /api/projects/{id}/git/status` returns best-effort, read-only Git metadata for a workspace,
parsed from `git status --porcelain=v2 -z`: the current branch (reported
even on an unborn one), `detached` with the short commit in `head`, ahead/behind counts when Git
reports an upstream, staged/unstaged/untracked and conflicted counts, the changed file list, and the
commits the current branch holds that its base does not.

Which workspace it reads is decided by the optional `?thread_id=...`: with it, the named thread's
workspace — its own Git worktree when the thread was started with one, or its parent's when the
thread is a sub-agent, which is where the harness ran it (§7.1) — and without it, the project's
effective workspace root, which is what a draft reads before any thread exists.
A
`thread_id` that does not resolve *within this project* is a 404 rather than a fall back to the
project's workspace: answering from a different tree under the name of the one that was asked for is
the confusion isolation exists to prevent, and it would also let one project's endpoints read
through another's workspace.

The response names the workspace it read: `worktree_thread_id` is the thread that owns the worktree,
which for a sub-agent is its parent, and is absent for the project's checkout. The server sends
`GitWorkspaceChanged` with the same `project_id` and `worktree_thread_id` to every connected browser
when a file change, a shell command or a turn finishes in any thread working there; a browser showing
that workspace refetches this endpoint, at most about once every 1.2 seconds. The status itself is
neither pushed nor cached: every request runs Git. Changes made outside Giskard announce nothing.

An untracked directory is reported as a single entry with a trailing slash rather than one entry
per file beneath it, matching what `git status` reports to a person.

Each file carries `staged_added`/`staged_deleted` and `unstaged_added`/`unstaged_deleted` line
counts from `git diff --numstat`, kept apart so a file that is both staged and modified reports each
side accurately, with `added_total`/`deleted_total` summing them on the response. The counts are
omitted for the side with no changes, for untracked and binary files, and for conflicted files —
git diffs an unmerged path against each merge stage, so no single count describes it. The numstat
calls are skipped entirely for a clean tree, and a numstat failure is non-fatal — the status is
returned without line counts. Non-Git workspaces return
`is_repository: false` with no `error`: git's own "not a git repository" is logged rather than
reported, so `error` means only that the status could not be determined (git could not be run, or
timed out).

The branch's own commits come with `base` (the ref they are counted against), `commit_count` (the
true total), `commits` (the most recent 25, newest first) and `commits_truncated` when the cap was
reached. Each entry carries `sha`, `title`, `is_merge`, `files_changed`, `added` and `deleted`; a
merge reports zeroes, because `git log` prints no diff for one and there is no single parent to
print it against. All four fields are omitted when the branch holds nothing above its base, so a
workspace on its own base branch — and one that is not a repository — answers exactly the fields it
answered before commits were listed. The read is *not* skipped for a clean tree: a branch whose work
is committed is precisely the case this describes.

`base` is resolved as a ref, freshly, on every status read — never stored. A thread worktree's
recorded `base_commit` is deliberately not used: a rebase onto a newer base leaves that commit
behind, and because it stays an ancestor of the rewritten HEAD the range does not fail, it silently
grows (a branch of two commits rebased onto a base that gained three reports five). Resolution reads
which candidate refs exist, and what `refs/remotes/origin/HEAD` points at, in a single
`git for-each-ref` — the endpoint is re-read whenever a turn touches a file, and probing candidates
one at a time cost a subprocess each with the full git timeout behind every miss. Names are then
tried in order: the remote's own default first, then `main`, `master`, `develop`, `trunk`. For each
name the remote-tracking and local forms are considered together, the checked-out branch is skipped
— a branch is never its own base — and a candidate with no merge base against `HEAD` is dropped, so
an unrelated or shallow-truncated ref cannot win by "containing" none of it. The one that forks
closest to `HEAD` wins *within* a name, which settles a branch rebased onto `origin/main` while
local `main` lags; ranking across names is deliberately not done, or a long-diverged `develop` would
beat `main` on a repository that has both. The first name that yields a candidate wins, including at
a distance of zero — the branch holds nothing that ref lacks. No candidate, or no commits above it,
means the fields are absent.

`GET /api/projects/{id}/git/commit?sha=...` lists the files one commit touched, taking the same
`?thread_id=...` scope: `path`, `old_path` for a rename, `status` in the same vocabulary the status
file list uses, `added`/`deleted`, and `binary`. The counts are omitted both for a binary file and
when the numstat read failed, so `binary` is stated rather than inferred from their absence: without
it a failed read would mark every file in the commit as binary, and binary files are the ones with
no diff to open. Read on demand, when a commit's row
is opened, rather than shipped with the status — which is polled, and where 25 commits' file lists
would be far more than the collapsed rows show. Status letters and line counts come from separate
`git show --name-status` and `git show --numstat` invocations, run together and merged by path,
because the two options cannot be combined in one call. `sha` must be a hex object name of 4 to 40
characters; anything else is a 400, including revisions git would otherwise resolve (`HEAD`,
`@{-1}`, a branch name).

`GET /api/projects/{id}/git/diff` takes the same `?thread_id=...` scope, on the same terms, so a
diff describes the tree the status row that opened it described. It returns the combined staged and
unstaged diff for the whole working tree; with `?path=...` it returns that diff for one
workspace-relative path, and the response echoes the path back. `?side=staged` or `?side=unstaged`
narrows it to the index or the
worktree, so a path that is both staged and modified again can be diffed one side at a time; any
other value is rejected. The path is lexical workspace-relative only: absolute paths and `..`
escapes are rejected, so deleted files can still be diffed without allowing access outside the
workspace.

Two parameters read history instead of the working tree, and neither has sides to combine.
`?commit=<sha>` returns that commit's diff (`git show`), or with `?path=...` that one file's diff
within it — the whole-commit form keeps git's commit header, where the author and message are part
of what is being reviewed, and the single-file form suppresses it so the diff is shaped like every
other file diff. The sha is validated as above. `?range=branch` returns everything the branch added
on top of its base, as `git diff <base>...HEAD` — three dots, so what the base has gained since the
branch left it is not folded in. The range is a keyword rather than a revision on purpose: the base
is resolved on the server, and a client that could name one endpoint could name any.
