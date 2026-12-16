# Codex harness adapter

`giskard-harness-codex` maps the Codex app-server JSON-RPC protocol onto the
harness-neutral types and lifecycle events defined by `giskard-harness` and
`giskard-core`.

The [Giskard specification](../../specs/giskard-specification.md) defines the
owned identifier semantics and invariants. This document describes how the
Codex adapter satisfies them, including the scope and lifetime of Codex-native
identifiers.

## Runtime ownership

`CodexHarness` is the cloneable public API handle. Each harness instance runs one app-server
process, which has exactly one non-cloneable `CodexInstance`, owned by exactly one Tokio task, that
owns its transport, mapper, active turns, pending steering requests, context restores, workspace
configuration, command/control receivers, and worker lifecycle. It serves every native thread on
that process and is unrelated to the Primary/sub-agent hierarchy. Helper futures borrow its protocol
state through `&mut self`; no independent worker mutates that state. An instance is one
`CodexHarness`; the server creates one per project today and treats the process count behind it as
this adapter's concern.

The transport may own internal reader and writer tasks for stdio and request correlation; they
never access mapper, route, turn, or context-restore state.

## Launch options

`CodexHarness::launch(workspace_root, CodexLaunchOptions, bootstrap)` spawns one instance's
app-server from a `[harnesses.<name>]` declaration of kind `codex`. The server's factory builds the
options from the declaration; `start_with_bootstrap` is `launch` with the defaults. One function,
`app_server_builder`, maps them onto the `codex-codes` `AppServerBuilder`:

| Option | Declaration key | SDK call | Default |
|---|---|---|---|
| `command` | `command` | `AppServerBuilder::command` | `codex` on `PATH` |
| `env` | `[harnesses.<name>.env]` | `AppServerBuilder::envs` | nothing added |
| `profile` | `profile` | `AppServerBuilder::config_override("profile", …)` (`-c profile=<name>`) | Codex's own |
| `args` | `args` | `AppServerBuilder::extra_args` | none |

The resulting command line is `<command> [-c profile=<name>] app-server --listen stdio:// [args…]`.
The SDK places `-c` overrides before the subcommand and extra arguments after `--listen stdio://`,
and applies `envs` on top of the inherited environment, so precedence runs: the command, then the
environment (a variable such as `CODEX_HOME` decides which configuration Codex reads), then the
profile override and arguments on top of that configuration.

The overlay does **not** decide which binary runs. The SDK resolves a non-absolute `command`
(including the default `codex`) with `which` against Giskard's own `PATH` before the child exists,
and the overlay is applied only to the child. A `PATH` in `[harnesses.<name>.env]` therefore
changes what the spawned Codex's own subprocesses find, but not which Codex is spawned: omitting
`command` still launches the `codex` on Giskard's `PATH`, with no error. A binary that is not on
Giskard's `PATH` needs an absolute `command`.

`profile` is the only Codex-specific
declaration key; `CodexDeclarationOptions` rejects any other with `deny_unknown_fields`, and a
blank profile, so a typo is a boot error rather than a silently ignored key.

The spawn is logged once, at `info` with `action = "start_codex_client"`: the project id and
declaration name the caller put in `CodexLaunchOptions`, the command, the profile, the count of
extra arguments, and the overlay's variable names. Values are never logged. The instance
keeps its overlay and sets it on every `HarnessProvider` that `list_providers` reports, so Giskard's
own `/models` discovery resolves env-backed keys, env-backed headers, and auth commands the way this
instance's app-server does.

`model/list` describes the instance's startup provider only (see *Model catalog*). A profile that
sets `model_provider` therefore changes what that catalog contains and which provider it is
attributed to.

## Manual compaction

`compact_thread` sends `thread/compact/start` and returns once Codex acknowledges it. Codex
then runs the compaction as an ordinary turn (`turn/started`, a `contextCompaction` item,
`turn/completed`), which the instance forwards like any other turn. The adapter keeps no
per-compaction state.

## Transport

`CodexTransport` remains the mockable request/read abstraction. Production uses `StdioTransport`:
one always-running task reads stdout, correlates responses by monotonically allocated request ID,
and appends notifications and requests to a retained inbox. Responses never enter that inbox. The
inbox is capped at 65,536 frames; a gap is fatal because a dropped lifecycle event or server
request cannot be recovered safely. One bounded-queue writer owns stdin, writes one newline-free
JSON object plus its delimiter, flushes it, and acknowledges response frames only after success.
Shutdown closes delivery, fails pending waiters, kills the child, and stops the transport tasks.

`SenderMap` remains shared only
because synchronous `AgentHarness::subscribe` must read it; it holds one retained event log per
route, and `CodexInstance` is its sole runtime lifecycle mutator. It also owns route establishment:
durable bootstrap, explicit open/resume, and provider-owned child claims all use the same primitive.
That operation claims identity before publishing the event log, and an idempotent claim preserves
the existing log and all of its retained events. Deleting a thread closes its log so attached
readers drain retained events and then terminate.
When a bootstrapped native resume fails because its rollout disappeared, the instance atomically
replaces that exact native/Giskard binding with the fresh session identity, advances its route
epoch, and preserves the retained delivery log.

## Identifier model

Giskard-owned identifiers are durable application identities. Codex-native
identifiers are opaque protocol correlation values and process handles. Do not
substitute one category for the other.

| Identifier | Owner | Scope and lifetime | Persisted by Giskard | Purpose |
| --- | --- | --- | --- | --- |
| `ThreadId` | Giskard | Durable Giskard thread | Yes | Routes and stores a Giskard thread |
| Codex `threadId` | Codex | Codex thread store | Yes, as `harness_thread_id` | Opens or resumes the native thread and routes notifications |
| `TurnId` | Giskard | Durable Giskard turn | Yes | Identifies a turn in events and history |
| Codex `turnId` | Codex | Native Codex turn | Indirectly, through the mapped `TurnId` | Correlates native turn events |
| `ItemId` | Giskard | One logical transcript item | Yes | Correlates item start, deltas, completion, and UI state |
| `InputId` | Giskard server | One submitted prompt or steer | Yes, in the turn payload (incidentally) | Sent as `turn/start` / `turn/steer` `clientUserMessageId`; read back from the `UserMessage` item's `clientId` so the browser knows which send an echo answers |
| Codex item `id` / tool `call_id` | Codex | One item lifecycle in its originating turn | Yes, as `harness_item_id` | Correlates native item events |
| Unified-exec `processId` | Codex | Loaded Codex thread session | Stored in command metadata, but live only in Codex memory | Controls an agent command process |
| `write_stdin.session_id` | Codex tool schema | Same lifetime as unified-exec `processId` | No additional value | Model-facing name for the unified-exec process ID |
| `command/exec.processId` | App-server client | Originating app-server connection | No | Controls a standalone `command/exec` process |
| JSON-RPC request ID | Codex and adapter | Pending request on the connection | No | Routes approval and server-request responses |
| `ApprovalId` / `ServerRequestId` | Giskard | Pending browser action | No | Routes a browser response back to the JSON-RPC request |
| Host OS PID | Operating system | Host process lifetime | No | Diagnostic only; not a supported Codex control handle |

## Mapping keys

The adapter currently maintains these identity mappings:

```text
Codex threadId
    -> Giskard ThreadId

(Giskard ThreadId, Codex turnId)
    -> Giskard TurnId

(Giskard ThreadId, Giskard TurnId, Codex itemId)
    -> Giskard ItemId

(Giskard ThreadId, Codex processId)
    -> originating Codex turnId while the command is known running
```

Retained Codex identities use adapter-local newtypes and named composite keys. String identities
convert back to strings only at harness-neutral, wire, persistence, and logging boundaries; route
epochs similarly return to their plain numeric representation at the existing harness boundary.
This keeps the opaque domains distinct without changing their protocol representation.

### Where the thread mapping comes from

`Codex threadId -> Giskard ThreadId` is populated three ways, and the order
matters because Codex can talk about a thread before Giskard opens it.

**Bootstrapped during harness construction.** `HarnessFactory::create` receives a
complete `HarnessBootstrap` containing every `(harness_thread_id, ThreadId)` pair
the project has already persisted. The registry rejects an incomplete scan,
empty IDs, and duplicate mappings. The Codex adapter installs every route and
event log before launching its worker and ordinary event dispatch;
initialization traffic already buffered by the current client cannot be mapped
first. This is construction input, not a command sent to an already-running harness.

It exists because Codex announces a sub-agent's thread as soon as it loads one,
which for a child persisted in an earlier run happens before the parent's tool
call names it. Without the pair already in hand the adapter meets a native id it
has never seen and has to invent a `ThreadId` for a thread that already has one —
two identities for one thread, and every registry above keyed by whichever came
first. Pre-registration removes the second identity rather than reconciling it.

**On claim or open.** `claim_native_thread` binds a provider-owned child without issuing
`thread/resume`, starting work, or fabricating model metadata. If traffic already bound that
native id, the claim adopts the adapter-minted `ThreadId`; otherwise it binds the proposed id.
`open_thread` binds the native id it explicitly started or resumed to the authoritative
`OpenThreadOptions::thread` supplied by Giskard. Durable bootstrap and open claims remain exact,
and conflicting durable identities prevent harness publication.

**Minted from traffic, never rekeyed.** On first sight of an unknown, non-empty native thread id,
the adapter binds it to a fresh final `ThreadId`, creates its retained event log, and announces the
binding on the harness discoveries stream before appending the event that revealed it. The server
can therefore persist and own the thread from its first frame. A later live claim for that native
id adopts the minted identity instead of replacing it.

Every first binding receives a monotonically allocated route epoch for that
adapter lifetime. Repeating the same native/local pair is idempotent. A live claim adopts an
existing route for its native id, but proposing a Giskard id already bound to another native id is
a protocol error; exact durable claims reject either-side conflicts. No path rekeys state.
These registries belong to one `CodexInstance` and are rebuilt from durable
bootstrap when its Codex app-server process is respawned. Durable Giskard IDs
and completed transcript items remain in Giskard persistence; native
live-process state does not. Deleting a thread removes and closes its delivery log but preserves its native
identity claim for the lifetime of that Codex process; an identical later claim recreates the
log, while a conflicting identity remains an error.

The turn key includes the Giskard thread because Codex does not expose a
protocol contract making turn IDs globally unique across threads. The item key
also includes the Giskard thread and turn because Codex does not expose a
protocol contract making item IDs unique across all turns and threads. These
scopes prevent copied or reused native IDs from aliasing Giskard entities.

An empty native item ID is not entered into the registry. The adapter mints a
new `ItemId` for that event because it has no native correlation key.

## Item lifecycle

Codex documents the item lifecycle as:

```text
item/started -> zero or more item-specific deltas -> item/completed
```

For one logical item, the adapter must emit the same Giskard `ItemId` for every
stage. `item/completed` is the authoritative final state and updates the item
started under the same identity.

Example:

```text
Codex item/started(thread_a, turn_1, call_7)
    -> Giskard ItemStarted(thread_A, turn_1, item_X)

Codex outputDelta(thread_a, turn_1, call_7)
    -> Giskard ItemDelta(thread_A, turn_1, item_X)

Codex item/completed(thread_a, turn_1, call_7)
    -> Giskard ItemCompleted(thread_A, turn_1, item_X)
```

Reusing `call_7` in another turn or thread produces another Giskard `ItemId`.

Some Codex notifications carry an item ID without producing a visible Giskard
item. The mapper may seed the scoped item registry from those notifications so
that later deltas and completion still resolve to the same `ItemId`.

A `userMessage` item's `clientId` is the `clientUserMessageId` Giskard sent with the `turn/start`
or `turn/steer` that submitted it, and becomes the Giskard `UserMessage` payload's `input_id`
(spec IN4). Codex echoes it on `item/started` and `item/completed`; only the completion carries a
payload, so only it is read. A missing `clientId` (a synthetic prompt, another client's turn
without one) maps to no id, and one that is not a canonical v4 UUID (a non-UUID scheme of another
client's) is left out with a `debug` line naming the item. Another client's v4 id, such as the
Codex TUI sends, parses like Giskard's; that is harmless, since no browser entry names it.

A `functionCallOutput` item is mapped to a Giskard `ToolCall`. Codex emits it for a tool result the
client supplied on `turn/start`, so the item carries the tool name, its optional namespace, and the
output, but never the arguments — the recorded input is `null` rather than an invented object. A
text body is kept as a JSON string so the transcript shows the tool's own text instead of a wrapper.
It never started here, so it has no `duration_ms`.

## Sub-agent links

Codex collaboration items are mapped into harness-neutral `SubagentLink` values before they leave
the adapter. Both native spawning protocols are supported:

- legacy `multi_agent_v1` is exposed by the app server as a `collabAgentToolCall` whose tool is
  `spawnAgent`; its start event has no receiver, so the adapter links the child on completion and
  preserves the supplied prompt as `initial_prompt`. `agentsStates` is keyed by native thread id;
  the adapter reads only the linked receiver's state. Single-child `sendInput`, `wait`,
  `resumeAgent`, and `closeAgent` calls also carry lifecycle links, while a multi-child `wait`
  remains unlinked rather than attributing aggregate state to one child; and
- current collaboration v2 is exposed as a completed `subAgentActivity`; the adapter preserves its
  related thread id, agent path, and action. The referenced thread is normally a child when the
  event has `kind = started`, but reverse activity in a child's transcript can reference its
  parent; the server resolves that direction from persisted ownership. Its activity title uses the
  final non-empty path component as the task name and does not expose the native child id; the
  complete path and id remain in link metadata. This event does not contain the delegated prompt,
  so the server uses its explicit `Sub-agent turn` fallback rather than misidentifying an inherited
  parent turn as the task.

The server materializes the child from either representation and installs one long-lived native event
owner for it. Parent lifecycle evidence establishes or refreshes the relationship only; it does not
start a second monitor, synthesize a fallback turn, or stop the owner after a timeout. The browser
addresses links by Giskard parent-thread and item IDs; the server resolves native routing metadata
from its authoritative item, and native thread IDs are redacted from browser-facing sub-agent
payloads. Linked children use identity-only claims. Materializing or reattaching one does not call
`thread/resume`: the child is provider-owned, and observing it must not nudge native work. The
adapter records parentage attested by sub-agent link events and returns that evidence with the
claim, preserving mismatched-parent and reverse-link validation without a read RPC. Primary
threads retain their separate fresh-session recovery when a stored native rollout is genuinely
gone. Sub-agent threads are always read-only;
matched provider-request responses, active-work interrupt, and command termination remain supported.
See
[Sub-agent threads](../../docs/subagents.md) for the complete lifecycle and ownership contract. When
opening or resuming a primary Codex thread, the adapter also maps
`thread.agent_nickname` to
`ThreadHandle.agent_name`; Giskard uses that harness-neutral name to title imported sub-agent
threads and their Sub-agents card entries. It maps `thread.parent_thread_id` to
`ThreadHandle.parent_harness_thread_id` as a validation signal: the server accepts a proposed
Giskard parent only when it agrees with this native parent when Codex supplies one. Reverse
child-to-parent activity therefore remains transcript navigation and cannot reparent the real
parent thread. Resume requests set `excludeTurns: true` because Giskard reads transcript history
from its own store and consumes only Codex's thread metadata and live subscription from the
response; this also avoids Codex's deprecated full-history hydration path for paginated threads.

Codex thread deletion is idempotent only for the exact JSON-RPC `-32600` response `no rollout found
for thread id <requested-id>`. That response proves the requested native rollout is already absent,
so the adapter returns success and lets Giskard remove stale local metadata. A different native ID,
JSON-RPC code, timeout, authentication failure, or any other transport error remains an error.

## Command item ID versus process ID

A Codex command execution item can contain both:

```text
id        = logical item ID / tool call_id
processId = underlying process control ID
```

These identifiers are not interchangeable:

- The item ID updates the transcript item in its originating turn.
- The process ID sends input to or terminates the underlying process.
- A host OS PID is not accepted by the Codex process-control APIs.

Giskard retains both the Giskard `ItemId` and the Codex `processId` in running
command state. Selecting a task uses the item identity; stopping it uses the
process identity.

## Commands that outlive a turn

Each loaded Codex thread owns a unified-exec process manager shared across its
turns. Codex registers a live process in that manager before the initial command
wait yields, allowing the process to survive turn interruption or completion.

When the command remains live, Codex reports a model-facing session ID:

```text
Process running with session ID 12345
```

That value is the unified-exec `processId`. A later turn can interact with it
through `write_stdin`:

```json
{
  "session_id": 12345,
  "chars": ""
}
```

The later `write_stdin` invocation has its own tool call ID. It does not replace
the original command item identity. Output and final completion for the process
remain associated with the original command call ID and originating turn.

```text
Turn A: command item call_7 starts process 12345
Turn A: turn completes or is interrupted while process 12345 remains live
Turn B: write_stdin(session_id = 12345)
Later: item/completed(call_7, processId = 12345) updates the Turn A item
```

The adapter keeps draining Codex messages while it knows any command is running
so that this late completion can clear the running-task state.

## Background terminal discovery

`thread/backgroundTerminals/list` returns live unified-exec entries for a loaded
Codex thread. Each entry contains both:

```text
itemId    = original command item ID / call_id
processId = numeric unified-exec process ID
```

The process ID is the control handle. The item ID only links the process back to
its transcript item.

The list operation is the authoritative live inventory. A process ID retained
in old transcript history does not prove that a controllable process still
exists. Giskard currently relies on streamed command lifecycle events and does
not reconcile its running-command registry from this list operation.

## Process termination

Giskard sends `TerminateCommand { thread_id, process_id }` to the adapter. The
adapter must never implement command stop by interrupting the entire turn.

### Unified-exec commands

Use:

```text
thread/backgroundTerminals/terminate(threadId, processId)
```

The `processId` is numeric. Despite the API name, Codex registers the process
before the initial command wait completes, so this operation can terminate:

- a command still executing in the current active turn;
- a command that has yielded a session ID;
- a command that outlived its originating turn.

The operation terminates only the command process. It does not interrupt the
turn.

### Standalone app-server commands

Commands started directly with `command/exec` belong to a separate process
store and use a client-supplied process ID:

```text
command/exec/terminate(processId)
```

This operation cannot terminate an agent unified-exec command. Conversely,
`thread/backgroundTerminals/terminate` cannot terminate a standalone
`command/exec` process.

The current adapter uses a numeric process ID as the unified-exec discriminator.
For numeric IDs, it tries background-terminal termination first. If Codex
returns `terminated: false` or an error, the adapter currently tries
`command/exec/terminate`; nonnumeric IDs go directly to `command/exec/terminate`.
The fallback crosses two independent Codex process stores and therefore cannot
terminate the same unified-exec process. Tracking the process backend explicitly
or reconciling against `thread/backgroundTerminals/list` would remove this
heuristic.

## User attachments

Giskard receives browser attachments as transient `UserAttachment` values on
`UserInput::Text`. The adapter maps them before `turn/start`:

- image attachments are sent as Codex `UserInput::Image` values with an inline
  `UserInputImageReference` containing a `data:<mime>;base64,<bytes>` URL;
- other files, including PDFs, are uploaded to the Codex app-server host with
  `fs/createDirectory` and `fs/writeFile`, then the harness-host path is appended
  to the text prompt.

Each turn uses a randomized upload directory under the harness host temp
directory, not the project workspace. The adapter removes it through
`fs/remove` when the turn ends and also cleans up partial uploads, a failed
`turn/start`, stream loss, command/control channel closure, and shutdown.
Cleanup failures are logged but do not replace the turn result. Giskard omits
raw attachment bytes from persisted history and the parsed in-memory history
cache.

Appending the upload paths builds a new `UserInput`, so the input id sent as
`clientUserMessageId` is read from the input Giskard submitted, not from the
rewritten one; the prompt's echo carries it either way.

## Turn steering

The adapter advertises `turn_steering` and sends text-only steering input through `turn/steer`. The
caller supplies the expected Giskard `TurnId`; the adapter requires it to equal the acknowledged
active turn, resolves that turn's Codex-native ID, sends the native ID as `expectedTurnId`, and
requires the response to echo it exactly. The steer's input id is sent as `clientUserMessageId`, so
its `userMessage` echo carries it back as `clientId`. Steering does not apply turn overrides or
upload attachments and does not create another turn.

Codex answers `turn/steer` once the steer is queued, which says nothing about whether it will reach
the model, so the answer settles nothing (spec SO2). The worker holds each steer until its outcome
and emits its outcome row before answering `steer_turn` (SO1): the steer's echo settles it `Ok`; a
completion of the steered turn without the echo emits a failed `UserMessage` row, reason
`interrupted` when Codex reports the turn interrupted and `not_taken_in` otherwise (a hook block, a
fatal error), before that completion is broadcast, and answers `Err`; an error response from Codex
(a JSON-RPC error), or a refusal before any request (no active turn, a stale turn, no native
mapping), emits a `refused` row with the error and answers it; and Codex going away (stream end,
stream failure, shutdown) emits a `lost` row for each steer still waiting. An unclear answer (the
connection failed before Codex answered, or the answer names another turn or does not decode)
settles nothing, since Codex may have queued the steer: it waits for its echo or its turn's end. If
the worker is gone before it answered, the facade emits the `lost` row itself. `turn/steer` has no
timeout. The queue token is marked finished when the answer arrives or the steer settles, whichever
is first, and a waiting steer never blocks interrupt or other worker controls.

Harness shutdown is completion-based: every caller waits until the single worker has cleaned active
turn uploads and closed the Codex transport. Transport shutdown is bounded; on timeout the adapter
drops the transport and then reports the worker complete. Concurrent and repeated shutdown calls
share that same completion and do not start another teardown. Initiation uses a dedicated
idempotent signal rather than the bounded command queues, so cancelling the initiating caller does
not cancel worker teardown.

## Permission presets

Giskard sends Codex `turn/start` overrides for every turn, together with the prompt's
`clientUserMessageId` when the input has an id. Plan/Build mode maps
only to Codex collaboration mode (`plan` or `default`); it does not select the
sandbox. The thread permission preset selects Codex's built-in permission
profile and permission preset:

| Giskard preset | Codex `permissions` | Codex `approvalPolicy` |
| --- | --- | --- |
| `ask_first` | `:read-only` | `on-request` |
| `auto_approve` | `:workspace` | `on-request` |
| `full_access` | `:danger-full-access` | `never` |

`turn/start` must not include `sandboxPolicy` when it includes `permissions`;
Codex treats those fields as mutually exclusive.

After initialization, the adapter calls `config/read` with the project's
effective working directory and caches the configured extra
`sandbox_workspace_write.writable_roots` for that app-server process. Auto
Approve turns send `runtimeWorkspaceRoots` alongside `permissions:
":workspace"` because Codex binds the symbolic `:workspace_roots` entries in
that profile to the runtime roots supplied by the client. The runtime roots are
rebuilt per turn from the thread's opened workspace root plus those configured
extras, so an isolated worktree thread remains writable in its worktree rather
than in the project's checkout, while configured Cargo, sccache, Docker, and
similar external roots remain writable. A failed or unsupported config read is
logged as a warning and only omits configured extra roots; the thread workspace
root is still sent for Auto Approve. Ask First remains read-only, and Full
Access does not need additional roots.

## MCP status (`mcpServerStatus/list`)

`list_mcp_servers` pages through `mcpServerStatus/list` on the worker queue and maps each entry with
`map_mcp_server_status`: name, auth status, server info, tools, resources and resource templates
carry through, and `runtimeStatus` becomes the neutral `connection` (`notStarted`, `starting`,
`connected`, `authenticationRequired`, `failed`, `cancelled`, `disabled` onto the
`McpConnectionState` of the same name; an absent `runtimeStatus` leaves `connection` absent).
Codex lists resources, so `resources` and `resource_templates` are always reported (`Some`, empty
when the server has none). The thread hint is ignored: one app-server serves the whole project.

## Model catalog (`model/list`)

The adapter advertises the `model_listing` capability and implements
`list_models` against the app-server `model/list` RPC. Like the MCP-status
listing, the request runs as a control command on the worker queue
(`handle_list_models`), paginating with the response cursor until exhausted.

Each returned model is mapped to a Giskard `ModelDescriptor` (`map_model`):

- **Display name** — Codex's friendly `display_name` is carried through, so the
  picker can show it instead of the raw slug.
- **Reasoning efforts** — the model's `supported_reasoning_efforts` are preserved
  verbatim (Codex `ReasoningEffort` is a bare string). Codex exposes the default
  separately from the selectable alternatives. If the alternatives list is empty
  and `default_reasoning_effort` is not `none`, the adapter inserts that default as
  the sole Giskard effort, matching the Codex TUI. An empty alternatives list with
  a `none` default maps to no reasoning-effort support.
- **Hidden models** are filtered out (only picker-visible entries are returned).
- **Attributed provider** — the `model/list` catalog is provider-agnostic (a
  bare model slug, no provider), but Giskard routes by `(provider, model)`, so an
  unattributed descriptor could only ever enrich an entry some other source
  produced — leaving a stock Codex, whose built-in providers have no `base_url`
  to discover against, with an empty picker. The adapter therefore issues a
  second `config/read` (with the project `cwd`, since config is layered per
  directory) and attributes every entry to the provider Codex routes to.
  - An **absent or empty** `model_provider` means the `openai` built-in, which is
    Codex's own default.
  - A **failed** `config/read` fails the whole listing rather than guessing:
    defaulting there would attribute every model to `openai` for a user routing
    elsewhere, inventing picker entries that cannot work, and nothing downstream
    can tell a guessed attribution from a real one.
- **Conservative context window** — `model/list` omits the context window, so
  descriptors use the conservative default; the catalog is a source of names and
  reasoning-effort levels only, not gauge sizing.
- **Default model** — Codex's `is_default` is carried through, so the server can
  seed a new draft's starting model from the catalog rather than storing one per
  project.

The server overlays this metadata onto the configured/discovered model list by
model id (see `giskard-server` §8.3): config names win, and reasoning efforts
fill in for models the config did not explicitly declare.

## Provider table (`config/read`)

The adapter advertises the `provider_listing` capability and implements
`list_providers` from the same `config/read` RPC used for writable roots, run as
a control command on the worker queue (`handle_list_providers`). Codex owns
provider configuration, so Giskard reads it back instead of asking the user to
restate it in `config.toml`.

`config/read` returns the whole effective config. The adapter uses
`codex-codes::ConfigReadParams`, `ConfigReadResponse`, and the typed `Config`
fields directly. That generated `Config` preserves every key it does not model
in its flattened `additional` map; `[model_providers]` is one such key, so only
that table is deserialized locally into the provider subset Giskard needs. If a
new Codex value makes an unrelated modeled field too new for the generated
`Config`, the adapter logs the typed decode failure and falls back to a narrow
projection of these required fields. A malformed provider entry is logged and
skipped without hiding valid providers; a malformed table fails provider listing.

- **Per-directory, but the table is not** — the request carries the project's
  workspace root, as every other `config/read` here does. It does not change the
  provider table: `model_provider` and `model_providers` are both on Codex's
  `PROJECT_LOCAL_CONFIG_DENYLIST`, so a project-local `.codex/config.toml` has
  them stripped (with a startup warning) before the layers are merged, trusted
  directory or not. Providers therefore always come from the user-level,
  packaged-default, or enterprise-managed layers.

  That is what makes running `auth.command` safe to do here: a checked-in config
  in a cloned repository cannot introduce a provider, so it cannot introduce a
  command for Giskard to run.
- **Built-ins are added** — `[model_providers]` holds only user-declared entries,
  so `CODEX_BUILT_IN_PROVIDER_IDS` (`openai`, `amazon-bedrock`,
  `amazon-bedrock-runtime`, `ollama`, `lmstudio`) is merged in. Without them a
  project pinned to `openai` would look like an unknown provider.
- **Key location, never the key** — a provider's `env_key` becomes
  `ProviderAuth::Env`, and `[model_providers.<id>.auth]` becomes
  `ProviderAuth::Command`, carrying the command, args, cwd and timeout so
  Giskard can run it when it needs a discovery token.
  `experimental_bearer_token` is not reported: an inline secret stays in Codex's
  config rather than being copied into another process.
- **Discovery headers follow Codex** — `http_headers` carries literal name/value
  pairs and `env_http_headers` carries header-name/environment-variable pairs.
  Literal values are sensitive and necessarily enter Giskard's memory so its own
  `/models` request can send them; debug output and warnings redact them, and they
  are never persisted or exposed through the browser. At request time a non-empty
  environment value overrides a literal header with the same name
  case-insensitively. An unset or blank environment variable leaves the literal
  fallback intact. Invalid names or values are skipped individually and warned
  without printing values. Case-insensitive duplicates within either source are
  all skipped, avoiding a choice based on map iteration order while preserving
  the environment-over-literal rule across sources. Bearer authentication is applied after these headers,
  so `env_key` or command auth wins an `Authorization` collision.
- **`auth` wins over `env_key`** — Codex's own `ModelProviderInfo::validate`
  rejects a provider declaring both, so at most one is ever present. Preferring
  `auth` keeps a config Codex would refuse to load from authenticating discovery
  differently than it would authenticate a turn.
- **`refresh_interval_ms` is not read** — Giskard reruns the command whenever it
  needs a token instead of caching one, so there is no cached token for an
  interval to age out. `timeout_ms` *is* read, defaulting to Codex's own 5 s.
- **Empty is absence** — Codex defaults an omitted `name` to `""`; the adapter
  normalizes empty strings to `None`.

## Client identity (`initialize`)

`clientInfo.name` is `codex_giskard_rs`. Codex does more with it than log it: the app-server makes
it the process-wide **originator**, which becomes the `originator` header and the first token of
the `User-Agent` on every request Codex sends upstream, and appends `({name}; {version})` to that
user agent. The result reads `codex_giskard_rs/<codex version> (<os>; <arch>) <terminal>
(codex_giskard_rs; <giskard version>)`: the first version is Codex's, the last is Giskard's.

The name says "Codex" so the traffic is identifiable as the Codex harness at the network level, and
it is deliberately none of the names Codex reserves for its own clients (`codex_cli_rs`,
`codex-tui`, `codex_vscode`, or a `"Codex "` prefix). Being outside that set has one functional
effect, checked on Codex `main` at 5b0b253: `is_first_party_originator` gates only the prompt that
offers to install the MCP servers a mentioned skill declares, which is skipped for this client.
Codex's metrics bucket an unlisted originator as `other`. Codex stores the originator with each
thread and a resume keeps the stored one, so threads created under an earlier name keep reporting
it. `clientInfo.title` (`Giskard`) is accepted and discarded by Codex.

## Version: the minimum, and `/models` discovery

`initialize` answers with a `user_agent` like `codex_cli_rs/0.58.0 (Linux …) …`. The adapter keeps
the version out of it and reports it as `client_version()`.

The adapter needs Codex **0.136.0** or later (`MIN_CODEX_VERSION`), the first release that echoes
`clientUserMessageId` as the `UserMessage` item's `clientId` (codex #24653). Without that echo the
browser cannot confirm which of its sends an item answers, so an older Codex, or one whose user
agent yields no version, is refused at the handshake with a `Spawn` error naming both versions.
The check reads the version with its pre-release suffix dropped, so `0.136.0-alpha.N` passes; a
pre-release that old is not a supported install.

This is the only place the running Codex states its own version over the protocol. It is not used
verbatim: the user agent carries the full `CARGO_PKG_VERSION`, while Codex's own
`client_version_to_whole` reduces the same version to `MAJOR.MINOR.PATCH` (its doc gives
`"1.2.3-alpha.4" -> "1.2.3"`). The suffix is dropped here so Giskard sends exactly what Codex
sends. Giskard sends it on discovery so a provider serving Codex's richer catalog
(`{"models": [...]}`, with `context_window` and `supported_reasoning_levels`) answers Giskard the
way it would answer Codex. Codex asks for that catalog whenever the provider uses command auth or
Codex's own backend; the metadata never reaches Giskard through `model/list`, which carries no
context window at all — hence fetching it directly.


The same version doubles as a protocol-drift signal. `codex-codes` publishes the Codex release its
own suite was last run against as `version::tested_cli_version()`, and the adapter warns once per
spawned app-server when the running Codex is strictly newer than that. The bindings' own
`check_codex_version` is not used: it shells out to `codex --version` on `PATH`, ignoring the
configured `codex_path`, and reports through the `log` crate, which Giskard does not bridge into
`tracing`. Drift is not fatal — protocol additions the bindings do not model arrive as unknown
notifications and requests — but it is the first thing to check when Codex behavior looks
truncated.

The adapter is pinned to `codex-codes` 0.169.19, tested against Codex CLI 0.173.0. Giskard uses the
explicit inline image-reference shape for attachments. A generated image's detail names its inline
result or its stored file reference, plus any local input images it read, and a sub-agent activity
names the model and reasoning effort Codex resolved for it. Since 0.164.3 a `ThreadItem` wraps its
type-tagged body in `payload` (`ThreadItemPayload`) beside optional `startedAtMs`/`completedAtMs`;
the adapter matches on the payload and keeps taking its times from the `item/started` and
`item/completed` notifications, which carry them as integers that default to 0 when absent. A start
time is required on every command and tool start (the browser shows elapsed time from it), so a
`startedAtMs` of 0 takes the adapter's clock. A command, MCP or dynamic tool call keeps Codex's
`durationMs`; a command or tool call that ended without one (a collab-agent call never has one)
gets `completedAtMs` minus the start the adapter reported, unless `completedAtMs` is 0 or the
difference is negative. The adapter keeps the start from `item/started` until the item ends (a
command's first completion while it still runs keeps it), dropping it with the item's turn when no
completion came, unless it is a command still running. Error classifications the release added
(`modelNotFound`, `policyCapacityUnavailable`, the scoped spend-limit codes, `inferenceHookDenied`,
`bioPolicy`) reach the error message by their wire tag, as every other classification does.
`initialize` leaves `requiredHumanApproval` unset, so Codex never sends `humanCommand` approvals,
whose decision set is narrower than the one Giskard offers.

Giskard does not yet expose the release's thread-attachment, plugin-selection, MCP App UI, MCP
capability, MCP environment scope, model access-program, or plugin-onboarding metadata, nor its
message phases, answer moderation, turn lineage, `feedback/save` bundle, or completion
`contentTokenCount`. `model/list` is still sent without `modelProvider`, and the structured
`ModelProviderError` a failed `thread/resume` can carry in JSON-RPC `error.data` is dropped by the
transport, which reports the error's code and message only.
The crate's cancellation-safe `AsyncClient` framing does not replace Giskard's transport, whose
retained inbox, frame limit, continuous reader, request correlation, and shutdown behavior are
part of the adapter's ownership contract. Effective `[model_providers]` also remains a narrow local
projection: `config/read`'s typed `Config` still leaves that table in `additional`, and the newer
`modelProvider/list` summary omits what Giskard's own discovery needs (command auth, discovery
headers).

## Resume model verification

`thread/resume` treats `model`/`modelProvider` as *overrides*: Codex's
`merge_persisted_resume_metadata` returns early once either is present, so the
thread's own persisted model stops being applied. Supplying one therefore moves
an existing conversation onto a different model rather than expressing a
preference.

`OpenThreadOptions::initial_model` is authoritative for every Primary open. When the adapter issues
a native open:

- **Reopening** a thread Giskard already tracks passes its persisted model — that override is also
  the mechanism for switching a thread's provider.
- **Starting** a fresh thread uses the required model directly. Missing-rollout recovery starts its
  replacement with that same model and Giskard identity.

`thread/resume` also reports `reasoningEffort`, and a reported effort wins over a
requested one. `thread/start` reports none, so there the request is the only source. When Codex
reports an empty model or provider, the adapter logs and returns no effective model rather than
guessing.

## Frontend instructions

`thread/start` and `thread/resume` both carry `developerInstructions` set to
`giskard_harness::GISKARD_FRONTEND_INSTRUCTIONS`, a hardcoded note (shared with the Claude Code
adapter) telling the agent that its output is read in Giskard's web UI rather than a terminal. It is
a developer message added to Codex's own prompt; `baseInstructions`, which would replace that
prompt, is never sent. A resumed session's configuration comes from that call's params (over
the user's config), so the instructions are sent there too, or a thread reopened after a restart
would run without them. This is unrelated to
the `collaborationMode.settings.developer_instructions: null` a `turn/start` carries, which selects
the collaboration mode's built-in template.

## Runtime context window

Codex includes the effective context capacity in
`thread/tokenUsage/updated.tokenUsage.modelContextWindow`. This is the window Codex
actually applies after reserving any model-specific headroom, so it is authoritative
for the thread gauge even when it differs from a provider's raw advertised maximum.

During an active turn, the adapter emits `AgentEvent::TurnUsageUpdated` whenever the
reported usage or valid context window changes and suppresses consecutive unchanged
pairs. The event carries a model only when Giskard supplied and Codex acknowledged it
for that exact `turn/start`. Unknown-model turns still report live usage and windows
without warning, but never write the per-model cache. The server persists accepted
values per `(provider, model)` only when the event carries that acknowledged model.

Existing threads initialize the gauge from Giskard's latest persisted runtime value
for the selected model. If none has been observed, they use provider/config metadata
or the conservative fallback. Codex may replay historical token usage after
`thread/resume`; that replay is not a new turn and is never folded into Giskard's
token ledger. After a successful resume that reports an authoritative model, the
adapter offers the first valid matching window through the bounded thread-update
channel with that model. The runtime registry accepts it only when no newer turn,
compaction, or deletion lifecycle superseded the open. This observation has no
time-based deadline.

An invalid or out-of-range `modelContextWindow` suppresses only the window on the live
usage event. It never suppresses the turn's token usage, which is also attached on
`turn/completed`. The transport reader remains active regardless of turn or restore state, so an
arbitrarily late update can still be observed.

## Restart and unload behavior

The stdio transport is newline-delimited. If app-server stdout contains a
syntactically non-JSON line that does not begin like a JSON-RPC object, the
adapter logs the parse diagnostic, payload byte length, and an escaped preview
of up to 4 KiB. It then discards that single consumed line and continues
reading at the next frame boundary. This keeps obvious stdout contamination
from terminating every active turn and closing the project's worker while
retaining evidence for upstream diagnosis. Malformed object-like JSON,
parseable JSON with an invalid JSON-RPC envelope, and typed payload errors
remain fatal because discarding them could lose a real lifecycle event.

Unified-exec process entries are in memory and belong to the loaded Codex thread
session. Their process IDs:

- remain valid across later turns in that loaded session;
- are not persisted as resumable process handles;
- may be reused after process removal or restart;
- become stale when the Codex thread session or app-server exits.

Codex normally terminates stored unified-exec processes during thread/session
shutdown. If a host process survives an abnormal Codex exit, a new Codex process
cannot rediscover or terminate it through the background-terminal APIs.

Standalone `command/exec` processes are scoped to the app-server connection and
are terminated when their originating connection closes.

## Request and approval correlation

Codex server requests use their JSON-RPC request ID for protocol responses. The
adapter creates a Giskard `ApprovalId` or `ServerRequestId` for browser routing
and retains the original request ID in an in-memory pending-request registry.

The browser-facing ID is not a thread, turn, item, or process ID. For ordinary
browser responses, the adapter prepares the native response without mutation
and removes the exact pending correlation only after the transport reports a
successful write. A reported write failure therefore retains correlation for a
browser retry. After an accepted interrupt, failed best-effort approval
cancellation explicitly abandons that correlation because the stopped turn may
no longer be answered. Exact native request-ID checks prevent stale completion
from removing a replacement entry with the same browser-facing ID.

The writer never exposes partial or interleaved frames: it owns stdin and completes each write and
flush before starting the next. If a request times out, diagnostics distinguish whether its frame
was queued or written. Caller-visible timeout behavior and retry policy are unchanged. Adapter
correlation remains available for retry only after a reported response-write failure.

Current Codex file-change approval requests identify the associated item but do
not carry its changed paths. With current Codex app-server ordering, the adapter
retains the structured changes from the preceding `item/started` file-change
item and refreshes them from any subsequent `item/fileChange/patchUpdated`
notification. It then exposes those paths as approval metadata. If no item
changes were supplied, Giskard logs the degraded request and the browser states
that Codex did not provide the file list. An optional grant root remains
separately labeled permission-scope metadata and is never presented as a changed
target.

MCP elicitation approvals accept Codex's standard `form`, slash-form
`openai/form`, camel-form `openaiForm`, and URL modes. All four retain `_meta`
for thread/turn routing and approval promotion; the two OpenAI form spellings
share the same browser-facing generic server-request and MCP approval behavior.

## Code and tests

- [`src/mapping.rs`](src/mapping.rs) owns native-to-Giskard identity translation and command
  lifecycle tracking.
- [`src/instance.rs`](src/instance.rs) defines the single-task app-server runtime that owns protocol
  state and reduction for all native threads on that process.
- [`src/queue.rs`](src/queue.rs) owns the worker-queue watchdog.
- [`src/rpc.rs`](src/rpc.rs) owns JSON-RPC request and response helpers and the stream error.
- [`src/uploads.rs`](src/uploads.rs) owns attachment upload preparation and cleanup.
- [`src/lib.rs`](src/lib.rs) owns the public harness handle, timeouts, and process termination calls.
- Mapper tests assert same-lifecycle stability, cross-turn and cross-thread
  separation, and independent running commands when Codex reuses an item ID, and that a
  `userMessage`'s `clientId` becomes its input id (present, absent, not a v4 UUID).
- Worker tests assert that `turn/start` (including the upload-rewritten path) and `turn/steer`
  carry the input id as `clientUserMessageId`, and that the handshake refuses a Codex older than
  the minimum or one without a readable version.
- Worker tests assert background-terminal and `command/exec` termination routing
  and verify that process termination never falls back to turn interruption.
