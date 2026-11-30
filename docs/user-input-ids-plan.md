# User input ids

Plan for giving every piece of user input Giskard submits (a turn's prompt, a steer) a random
unique id, minted by the server and carried end to end: server → harness adapter → agent CLI →
the echoed `UserMessage` item → back to the browser, which learns the id from a direct reply to
its send. Codex and Claude Code both already accept such an id and echo it; Giskard drops it and
reconciles by text.

**Status:** implemented, one commit per step (spec 1.110). Two places differ from the text below,
and the code and spec are what holds: on a reconnect delta a settled pending row is removed and
the persisted turn draws the input, rather than the row being confirmed in place (simpler, and it
keeps the row in its turn's order); and `StartThreadResponse.input_id` landed with step 5.

It is written for an implementing agent. Every file, symbol and behaviour below was verified
against `main` at `db033c3`, re-checked at `bb5e99f`, after the live turn file (spec 1.107,
LF1–LF8; 1.109) and lenient payload reading (spec 1.108, BR1–BR3) landed, and reviewed again at
`387166b`, which corrected §3.2, §4.1–§4.5 and the steps; also against the
Codex source at `065e18b040` (2026-11-28), `codex-cli` **0.172.0** (installed), `codex-codes`
**0.163.4** (pinned) and `claude-codes` **2.1.333** (pinned). Line numbers are for orientation;
the symbol beside each is the thing to find.

Read `AGENTS.md` first. Its rules that bind this plan: `cargo fmt --all` and
`cargo clippy --all-targets -- -D warnings` must pass; no `unwrap`/`expect`/`panic!` on runtime
paths; a changed failure mode gets focused tests and logs that explain what happened; both adapter
READMEs, `README.md`, `docs/api-endpoints.md` and the spec are kept in sync in the same change;
frontend changes that alter how the UI looks regenerate the README screenshots; Markdown prose is
wrapped at 100 columns (table rows may run longer).

## 1. Why

Today nothing correlates a message the user sent with what comes back for it:

- `ClientMessage::SendInput` and `SteerInput` carry no id (`giskard-proto/src/lib.rs:60-71`), nor
  does `StartThreadRequest` (`lib.rs:734`). Success has no reply: `send_input` calls
  `registry.start_turn` and discards the turn id it returns (`giskard-server/src/ws.rs` ~629);
  `steer_input` answers only a failure, from a spawned task. The event stream is the only
  acknowledgement.
- The browser matches its optimistic row to the echoed `user_message` item **by text**
  (`static/app.js` `addItem`, the `user_message` branch at ~8896): first the pending prompt
  (`p.text === state.pendingUserText`, or *any* `user_message` when the row has attachments,
  `preservesUserInputDisplay`), then the pending steer (same turn and same text). The comment there
  documents the identical-text race the ordering exists for.
- The text it compares is not the text the agent echoes in every case: the Codex adapter rewrites
  a prompt with file attachments, appending the uploaded host paths
  (`giskard-harness-codex/src/uploads.rs:91`), which is why attachment rows match anything.
- The prompt matcher has no turn or history gate. `addItem` also renders persisted turns
  (`renderPersistedTurn` ~5147, `renderHistoryPage` ~4884, `renderHistoryDelta`), so an older turn
  with the same text, loaded while a send is pending, can consume the pending row. (Found by
  reading; step 6 reproduces it in a test before fixing it.)
- Errors are matched by `action` only: an `error` with `action: "steer_input"` fails whichever
  steer is pending (`app.js` ~4083, `failPendingSteer`), `"send_input"` whichever prompt is.
- Only one steer may be pending per tab (TS3; `steerInput` ~11332), because turn + text is
  unambiguous only when there is one.
- The Claude adapter already mints a v4 uuid per stdin `user` line and tracks its
  `command_lifecycle` by it (`giskard-harness-claude/src/harness.rs:2269` for prompts,
  `session.rs:1646` for steers), but the id never leaves the adapter.

With an id, every one of those becomes an exact lookup. The Claude turn-steering plan's step 4
(§8) needs exactly this: a steer that runs as the *next* turn is confirmed there, which by text is
a guess and by id is not.

## 2. What the agents already do

### Codex (since 0.136.0, codex #24653)

- `turn/start` and `turn/steer` take an optional `clientUserMessageId` (`TurnStartParams`,
  `TurnSteerParams`, `app-server-protocol/src/protocol/v2/turn.rs:188`, `:333`); so does the
  experimental `thread/queue/add`. Any string; Codex does not validate it.
- It is echoed as `clientId` on `ThreadItem::UserMessage` (`v2/item.rs:327`) in `item/started`
  and `item/completed`, persisted in the rollout (`UserMessageEvent.client_id`) and rebuilt by
  `thread/read` / resume (`thread_history.rs:649`). Giskard reads none of those history paths
  (the adapter resumes with `exclude_turns: true`; history is Giskard's own), so only the live
  echo matters here.
- Codex's own TUI sends a fresh `uuid::Uuid::new_v4()` with every composer prompt
  (`tui/src/chatwidget/input_submission.rs:487`).
- The bindings have the fields: `TurnStartParams` / `TurnSteerParams.client_user_message_id:
  Option<String>`, `ThreadItem::UserMessage.client_id: Option<String>`.
- There is no lifecycle: the id is a tag on the echo. `turn/steer`'s response (the turn id) stays
  the acceptance answer.
- A Codex older than 0.136 accepts the request and never echoes the id. Giskard has no Codex
  version floor today; the adapter already reads the version out of the `initialize` user agent
  (`giskard-harness-codex/src/lib.rs:752`, `codex_version_from_user_agent`).

### Claude Code

- Every stdin `user` line carries a client `uuid`; the CLI reports it in `command_lifecycle`,
  `system/init.user_message_uuids`, `result.user_message_uuids` and elsewhere
  (`tests/fixtures/lifecycle-prompt.out.jsonl`).
- The adapter never parses the value (`claude-codes` types it `String`); the CLI has only ever
  been given v4 uuids. Ids from this plan are v4 uuids, so no new probe is needed.
- The adapter does not read Claude's transcript; after a resume an id survives only in what
  Giskard persisted. That is enough.
- One `claude` process serves one primary thread, and its sub-agents run inside it. Sub-agent
  threads (Codex's and Claude Code's) are read-only: `ensure_thread_writable`
  (`giskard-server/src/registry.rs:655`) refuses `send_input` and `steer_input` on them before any
  harness I/O. So every input id a Claude session ever receives comes from its one primary
  thread.
- The adapter **requires uniqueness**. Keyed by the uuid: `ClaudeMapper.session.commands`
  (`mapper.rs:399`), `TurnState.command_uuid` (585), `Supervisor.steer_replies` (`session.rs:938`),
  `steers_unreported` (948), `Waiter::Withdraw`, `cancel_async_message`, and the
  `user_message_uuids.contains(..)` matches (`reconcile_steers_at_result`, `mapper.rs:4356`;
  `result_uuid_mismatch`, ~2006). A prompt's entry outlives its turn, since its `completed` frame
  follows the turn's `result`. A reused id would overwrite a live entry, drop a waiting
  `steer_turn` caller's reply, and make withdrawal ambiguous; whether the CLI itself minds a uuid
  reused within a session was never probed. Server-minted ids (§3.3) cannot repeat.

## 3. Design

### 3.0 What the id is for

An input id correlates something sent with what comes back for it, **while both are live**: the
browser's pending row with its echo, a Claude command uuid with the CLI's lifecycle frames for it.
Every reader of an id in this plan is live state (pending rows are dropped on reload and on an
authoritative reset; the adapter's maps are per process).

Ids are written to disk (§3.2) because they ride on types that are persisted anyway, in the
payload format the live turn file and the turn files share; leaving them out would take a
persisted projection of both types for no gain. The stored copy has one reader: a reconnect delta
is read from disk (`load_turns_after`), so the browser reconciles a turn it missed the end of by
the same id rule as a live one (§4.5). **Nothing may come to depend on a persisted input id**
(search, rewind, fork, deduplication against history) without a decision of its own, which would
also have to answer what the id means for the turns written before it existed.

Turns and items already have ids, and neither can do this job. The `TurnId` is assigned by the
adapter after the agent has accepted the input (`start_turn` returns it), and the turn's events
can reach the browser before that. A turn takes one prompt and any number of steers, and a Claude
steer that misses the running turn becomes the next one, so the id has to belong to the input,
not to a turn. An `ItemId` is minted later still, when the echo arrives.

### 3.1 The type

`giskard_core::ids::InputId(uuid::Uuid)`, beside `TurnId`/`ItemId`:

- `InputId::new()` mints a v4. Only the server calls it for user input (§3.3).
- Serialized as the canonical lowercase hyphenated string, so the browser can compare ids as
  strings. `FromStr` accepts only that form and only version 4: parse with `Uuid::try_parse`, then
  require `uuid.get_version_num() == 4` and `uuid.hyphenated().to_string() == input`. It is used on
  what an agent echoes (§4.1), where anything else is not an id Giskard minted.
- `uuid` (features `v4`) is added to `[workspace.dependencies]`; today only
  `giskard-harness-claude` declares it, directly (`Cargo.toml:22`). `giskard-core` and
  `giskard-harness-claude` take it from there with `workspace = true`.

Not used: the `ItemId` of the echoed item stays a fresh ULID (B2). An input id names what the user
sent, not the item that records it; the two are different things with different lifetimes.

### 3.2 Where the id lives

| Place | Field | Why |
| --- | --- | --- |
| `UserInput::Text` (`giskard-core/src/user_input.rs:23`) | `input_id: Option<InputId>` | Persisted with the turn (`Turn.user_input`, the payload's `user_input` record); reaches every adapter through `start_turn`. The hand-written `Serialize` (`PersistedUserInput`) must write it. An accessor `UserInput::input_id()` keeps readers out of the enum; the eight `UserInput::Text { .. }` patterns and constructors gain the field (`text_with_attachments` sets `None`; add a `with_input_id` builder). The wire `TurnStarted.user_input` and `LiveTurnSnapshot.user_input` are filled for external turns only (`live_turn_user_input`, `registry.rs:162`, which rebuilds with `UserInput::text` and so drops the id); they are **not** how a Giskard-started prompt's id reaches the browser. |
| `ItemPayload::UserMessage` (`giskard-core/src/item.rs:176`) | `input_id: Option<InputId>` | The echo. Persisted in the payload's `item` records; projected to the wire (`giskard-proto/src/wire.rs:199`, `:654`). |
| `AgentHarness::steer_turn` (`giskard-harness/src/lib.rs:755`) | new parameter `input_id: InputId` | Steering is text-only (TS3), so it takes no `UserInput`. |
| `ClientMessage::SendInput`, `SteerInput` | `request_id: String` | The browser's token for this send, as `SwitchMode`/`SelectModel`/`SetPermissionPreset` already carry. Correlates the reply and errors; never reaches a harness or the disk. |
| new `ServerMessage::InputAssigned` | `thread_id`, `request_id`, `input_id` | The id the server minted for that send (§3.3). |
| `ErrorInfo.request_id` (`giskard-proto/src/lib.rs:337`) | existing | Now also set for `send_input` / `steer_input` errors; its doc comment widens from metadata actions to direct actions. |
| `StartThreadResponse` | `input_id: InputId` | The id minted for the first prompt. An HTTP request needs no token: the response is its reply. |
| wire `TurnStarted` (`wire.rs:42`) | `input_id: Option<InputId>` | The id of the prompt that started the turn, for **every** turn kind, both live and as the first entry of a `LiveTurnSnapshot`'s `accumulated`. `user_input` itself stays filled for external turns only. Lets the browser bind its pending row to the turn by id rather than restamping every `data-turn="pending"` row. |
| `Outbound::Transcript` (`giskard-server/src/hub.rs`) | `input_id: Option<InputId>` | Server-internal. Today the hub fills `TurnStarted.user_input` from this variant's `user_input`, which the forwarder sets from `live_turn_user_input` (external turns only), so the hub has no other way to learn a Giskard-started prompt's id. The forwarder sets it from `self.turn.context.user_input.input_id()` wherever it builds the variant (`event_forwarder.rs` ~1458, ~1706, ~2024); the hub copies it onto `TurnStarted` beside `user_input` (~304). |
| live buffer `LiveTurn` (`giskard-server/src/thread_runtime/live.rs:39`) | `input_id: Option<InputId>` | Server-internal. The buffer keeps the core `AgentEvent::TurnStarted { thread, turn }` (~556), which has no id, and projects it with `from_agent_event` in `snapshot` (~756). `ensure_live_turn` / `replace_live_turn` (`thread_runtime.rs:653`, `:667`) and the `*_with_user_input` methods they call take the id beside `user_input` (the forwarder passes it at `event_forwarder.rs` ~2452, ~2466), and `snapshot` sets it on the projected `TurnStarted`. Without this a reconnect during a turn would see no id until the echo. |

`Option` on the persisted and echoed fields, because history before this change, turns Giskard
did not start (sub-agent children, a Codex TUI on the same thread) and Codex's synthetic prompts
have no id. All new optional fields are `#[serde(default, skip_serializing_if =
"Option::is_none")]`. No persisted format version changes: the fields are additive, and none of
the types involved uses `deny_unknown_fields` (only `ProjectConfig`, `ThreadFile` and
`ThreadWorktree` in `giskard-persist/src/store.rs` do, and they gain nothing).

The two persisted fields read through a `deserialize_with` helper that turns a value it cannot
parse into `None` and logs a warning, so one bad id never makes its whole `user_input` or `item`
record unreadable, the kind of refusal spec 1.108 removed (BR1, BR2). Giskard always writes
canonical ids; this only fixes how a read treats what it finds, and it adds no repair and no test
beyond one read of such a record.

On disk the ids land in a turn's **payload only**: the prompt's id on its `user_input` record,
and every prompt's and steer's id on its `user_message` item record. While the turn runs, the
payload is the live turn file, `threads/<thread_id>/live.jsonl` (`store/live_turn.rs`): its
prologue, written and fsynced at birth, holds the prompt and so the prompt's id, and each
completed item is appended as it completes, a steer's echo with it. The commit renames the file
to `turns/<turn_id>.jsonl` (`append_turn_unlocked`, `store.rs:1339`). Both are written through
the same serializers, `payload_user_input_line` and `payload_item_line_indexed`
(`giskard-persist/src/history.rs`), so no live-file code changes. The history index,
`history.jsonl`, gains nothing; its `TurnRecord` stays as it is. (A thread still on the old flat
layout writes whole turns into its history line, so there the ids are inline.)

### 3.3 Who mints it, and the reply

**The server mints every input id**, for `send_input`, `steer_input`, `POST …/threads/start`,
and any turn it starts itself. Clients never send one.

For a WebSocket send, the server answers the sending connection with
`InputAssigned { thread_id, request_id, input_id }`:

- **When.** After the checks that need no harness (thread found and writable, input not empty,
  attachments valid; for a steer, what `ws.rs` checks before spawning its task), and **before** the
  harness is called: before `registry.start_turn` for a send, before spawning the steer task.
- **Why before, not after the harness answers.** The turn's events can reach the browser before
  `start_turn` returns: the event owner polls the harness call and its event stream together and
  attaches the turn at its first event, so `turn_started` and the echoed `user_message` may already
  be on their way. A steer's echo can likewise precede its call's return. An id sent only after
  the harness answered could arrive after an echo that carries it.
- **Ordering guarantee.** Direct replies and transcript events share the connection's ordered
  channel (`giskard-server/src/delivery.rs`, `ClientDelivery.ordered`; only latest-wins state
  uses the replacement lane), so the reply precedes every event for that input.
- **Meaning.** "Your input is called this", not "the agent accepted it". Acceptance stays what it
  is today: `turn_started` and the echo for a send; the echo for a steer (spec: the `UserMessage`
  is the acceptance evidence). A failure is an `error` with the send's `request_id`, before or
  after the reply.
- **Only to the sender.** Other tabs never see the reply; they see the echo, carrying the id.

For `POST …/threads/start`, `StartThreadResponse.input_id` is the reply.

**Adapters** never mint an id for user input. `start_turn` with `input_id: None` (tests,
adapter-internal callers) keeps today's behaviour: the Claude adapter mints its own command uuid,
the Codex adapter sends no `clientUserMessageId`. `/compact` and other adapter-internal stdin
lines keep minting their own uuids; they are not user input and produce no `UserMessage`.

The browser's token comes from `nextMetadataRequestId` (`app.js` ~4559, renamed
`nextRequestId`): it only has to be unique among the sends of one connection.

### 3.4 Uniqueness

Server-minted ids are unique by construction (122 random bits each), so nothing a client sends can
make an agent see a repeated id: no per-thread set of used ids, no check against history, no
`duplicate_input_id` error. Uniqueness matters per Claude session, which is a thread's whole life
(§2), and the server's minting covers that whole life without remembering anything.

The request token is not checked. Each frame gets its own freshly minted id whatever its token;
the server only copies the token back, as it does for metadata actions today (`ws.rs` ~397–407).
A client that reuses a token receives two replies (and perhaps an error) under one token, and only
its own pending rows suffer. Our browser mints a fresh token per send.

### 3.5 The harness contract

Added to the `AgentHarness` docs (`giskard-harness/src/lib.rs`) and spec §4:

> A `UserMessage` item that records input Giskard submitted (`start_turn` with an `input_id`, or
> `steer_turn`) carries that input's id, on whichever turn received it. Items for input Giskard
> did not submit carry none.

Codex satisfies it by echo; Claude Code by the mapper, which already knows which command a
`UserMessage` it emits stands for; `giskard-server-replay` by construction.
`giskard-harness-replay` submits nothing to an agent: it replays recorded items as recorded.

## 4. Per component

### 4.1 Codex adapter (`giskard-harness-codex`)

- `build_turn_start_params` (`src/lib.rs:1746-1801`) builds JSON: add
  `map.insert("clientUserMessageId", id)` when the input has one. Its unit tests (~6180-6330) call
  it directly. **The upload rewrite drops fields today**: `handle_start_turn` (`lib.rs:1697`)
  passes only `&prepared.input` to `build_turn_start_params`, and on the attachment path
  `uploads.rs:92` builds a new input with `UserInput::text_with_attachments`. So
  `build_turn_start_params` takes the id as its own `Option<&InputId>` argument, read by
  `handle_start_turn` from the original `input`, not from `prepared.input`. (`uploads.rs:16`
  destructures `UserInput::Text` and gains `..`.) A `start_turn` test with a file attachment
  asserts the id survives.
- `start_steer_request` (`src/lib.rs:2217`) uses the typed `TurnSteerParams`: set
  `client_user_message_id`. The id travels `AgentHarness::steer_turn` (`lib.rs:1206`) →
  `ControlCommand::SteerTurn` (`lib.rs:257`) → the control handler (`instance.rs:685-746`) →
  `start_steer_request`; `PendingSteer` (`lib.rs:200`), which has no input field today, gains an
  `input_id` for logs.
- `map_thread_item_complete`, `UserMessage` arm (`src/mapping.rs:2775`): parse `client_id` with
  `InputId::from_str`. A missing one is `None`; one that does not parse (another client's id
  scheme) is `None` plus a `debug!` naming the item, since it is not ours. `item/started` maps to
  `ItemKind::UserMessage` with no payload and needs nothing.
- **Version floor.** `MIN_CODEX_VERSION = "0.136.0"`, checked where the handshake reads the version
  (`lib.rs:752`). An older or unversioned Codex is refused with a `Spawn` error that names both
  versions. This mirrors the Claude adapter's `MIN_CLAUDE_CODE_VERSION`. An unreadable user agent
  is refused too: without an echo the browser cannot confirm what it sent. (Today an unreadable
  version only warns; that warning stays for `/models` discovery.) `codex_version_from_user_agent`
  (`lib.rs:819`) strips pre-release and build suffixes, so a `0.136.0-alpha.N` passes the floor
  even if it predates the echo. Accepted: pre-releases of a version that old are not a supported
  install, and the cost is pending rows, not a wrong match.
- Tests: no existing test builds a `UserMessage` notification. Add mapping tests for `clientId`
  present, absent and foreign; extend
  `codex_worker_steers_the_exact_active_turn_on_the_control_lane` (~3743) and the image/file
  `start_turn` tests (`start_turn_maps_image_attachment_to_codex_data_url` ~3407,
  `start_turn_uploads_and_removes_file_attachment` ~3449) to assert `clientUserMessageId`; the
  `build_turn_start_params` unit tests (~6191-6316) gain the new argument; a handshake test for the
  floor beside `codex_version_is_read_out_of_the_user_agent` (~6057).
  About 40 `steer_turn`/`start_turn` call sites in `src/lib.rs` tests change mechanically.
- README: *Identifier model* (96) gains the input id ↔ `clientUserMessageId`/`clientId` row;
  *Item lifecycle* (193), *User attachments* (397, the id survives the upload rewrite), *Turn
  steering* (416), *Permission presets* (435, the `turn/start` field list) and *Code and tests*
  (757).

### 4.2 Claude Code adapter (`giskard-harness-claude`)

- Prompt: `ClaudeHarness::start_turn` (`src/harness.rs:2262`) uses `input.input_id` as
  `UserLine.command_uuid` (minting one only when absent). The uuid is already chosen before
  `enqueue_respawning` today (`harness.rs:2269`); its `make` closure runs at most once, and only
  once a live child exists (`enqueue` returns `NoChild` before calling it, ~316), so no write can
  carry the id twice. `UserLine` (`session.rs:78`) gains `input_id: Option<InputId>`, set only
  when the input carried one, so `ChildCommand::StartTurn` needs no new field.
- Steer: `ClaudeHarness::steer_turn` (`harness.rs:2201`) passes the id into
  `ChildCommand::Steer` (built at ~2215), which gains `input_id` (`session.rs:130`);
  `Supervisor::steer` (~1625) uses it instead of minting at 1646.
- Echo, prompt: **not** from the command entry. `acknowledge_prompt` (`mapper.rs:4444`) reads
  `TurnState.command_uuid` (~4478) and never looks at `session.commands`, and `note_command`
  inserts no entry at all when `lifecycle_supported == Some(false)` (~3811). So `TurnState` gains
  `input_id: Option<InputId>`, set in `note_command` beside `command_uuid` (~3809, before the
  lifecycle gate); `note_command` takes it as a new argument, which the supervisor passes from
  `line.input_id` (`session.rs:2241`) and `/compact` (~2696) passes as `None`. It is carried, not
  parsed from the uuid, so an adapter-minted uuid for an id-less `start_turn` never surfaces as an
  input id (§3.5). `acknowledge_prompt` passes it to
  `user_message` (`mapper.rs:4530`), which sets `ItemPayload::UserMessage.input_id`.
- Echo, steer: `take_in_steer(command_uuid, ..)` (`mapper.rs:4191`, called from
  `on_steer_lifecycle` ~4121/~4129 and `reconcile_steers_at_result` ~4381) already receives the
  uuid, and `note_steer` always inserts its entry (~3961). Steers always carry a Giskard id after
  step 1, so the entry's `SteerState` stores the `InputId` given to `note_steer` (a new argument,
  passed at `session.rs:1658`), and `take_in_steer` reads it beside `steer.text` and passes it to
  `user_message`. A steer taken in by the *next* turn (opened by `ensure_turn` as external,
  ~1956, so its `TurnState.input_id` is `None`) carries its own id on its item, which is what
  makes §8 exact.
- The other `user_message` callers are sub-agent routes and pass `None`:
  `deliver_background_prompt` (~1576, `task_prompt:{task_id}`), `deliver_resumed_prompt` (~2713,
  `task_prompt:{run_id}`) and the foreground delegated-prompt path (~3756,
  `user:{frame_uuid}:{index}`). Nothing else on the primary route emits a `UserMessage` (other user
  frames become `activity` items, ~3770; replayed and `/compact` frames are dropped, ~3725).
- `harness_item_id`s (`user:{turn}:sent`, `user:{turn}:steer:{uuid}`) are unchanged.
- Tests: `without_command_uuid` (`harness.rs:2633`) asserts a v4 uuid and
  `a_steer_taken_in_resolves_and_lands_in_its_turn` (~8812) only that it parses (~8846); add
  assertions that each **equals** the supplied id. A mapper test with
  `lifecycle_supported == Some(false)` asserts the prompt's echo still carries its id. The test
  `UserInput::Text { .. }` constructor at ~2576 gains the field. Mapper fixture drivers
  (`drive_stamped` ~9506, `drive_steers` ~9818) replay recorded v4 uuids; they now parse each into
  an `InputId` for `note_command` / `note_steer` and assert that the emitted `UserMessage` carries
  it. The scripted child (`session.rs` ~3583) and `tests/fake-claude.sh`
  echo whatever uuid they are given and need no change.
- README: *Identifier model* (111): the command uuid row (122) becomes "the input id Giskard
  supplies for a prompt or steer; minted by the adapter for `/compact`", which also fixes its
  omission of steers. *Mapping keys*: the prompt's `UserMessage` row (137) says it carries the
  input id, the sub-agent prompt rows (140-141) that they carry none. *Process control* →
  *Command lifecycle* (404): its first sentence ("a fresh command uuid … a turn's prompt,
  `/compact`") gets the same fix as row 122, and the steer text (~436) names the input id.
  `tests/fixtures/README.md:29`.

### 4.3 Replay harnesses

- `giskard-harness-replay` changes signature only. Its `start_turn` (`src/lib.rs:303`) ignores
  its input and replays fixture events, and it has no `steer_turn` (`turn_steering: false`,
  ~152; the trait default answers `Unsupported`), so it emits no `UserMessage` of its own to tag.
  Fixtures recorded before this change carry no id, which is the id-less path.
- `giskard-server-replay` (`crates/giskard-server/src/bin/giskard-server-replay.rs`): the scripted
  steer (`steer_turn` ~1042; its echo is an `ItemCompleted` only, ~1062-1071) and the long turn
  (~880-901, whose echo text is the trigger constant) take the id from the `input` / argument and
  echo it. The default scenario emits **no** `UserMessage` today, so a pending
  prompt row there is never confirmed by an item; add the echo to every scripted turn, as both real
  adapters do. That changes what e2e tests see (the pending row is confirmed in place, never
  duplicated), so run the whole suite, and keep `SCRIPTED_REPLY` / `helpers.ts` in sync if
  anything they mirror moves.

### 4.4 Server (`giskard-server`)

- `ws.rs` `SendInput` (510): after its checks and the metadata read-modify-write, mint the id,
  build `UserInput` with it, send `InputAssigned` on `tx`, then call `registry.start_turn` (~629).
- `ws.rs` `SteerInput` (640): after its checks, mint the id, send `InputAssigned`, then spawn the
  task; `Registry::steer_turn` (`registry.rs:1243`) gains `input_id` and passes it to the harness.
  `steer_ws_error` (214) sets the steer's `request_id`.
- The `request_id` that the receive loop copies onto a failed metadata action's error
  (`metadata_request_id`, `ws.rs` ~397) is copied for `SendInput` and `SteerInput` too.
- `routes.rs` thread start (~1107): mint, build `UserInput` with it, return it in
  `StartThreadResponse`.
- `TurnContext.user_input` already carries the id into the event owner. It reaches the wire by
  the two server-internal fields of §3.2: `Outbound::Transcript.input_id`, which the hub copies
  onto `TurnStarted.input_id` (`hub.rs` ~304, beside `user_input`), and the live buffer's
  `LiveTurn.input_id`, which `snapshot` sets on the `TurnStarted` it projects. Both are filled for
  every turn kind; `live_turn_user_input` stays as it is.
- Tests (`tests/turn_steering.rs` and beside the existing send tests): `InputAssigned` reaches the
  sending connection before its `turn_started` and echo, and no other connection; a check that
  fails before the harness yields an `error` with the `request_id` and no `InputAssigned`; a
  harness failure after it yields an `error` with the `request_id`; two sends with the same
  `request_id` get two different ids; the id round-trips to the persisted turn's `user_input`, the
  live wire `TurnStarted.input_id`, the `TurnStarted` at the head of a `LiveTurnSnapshot` taken
  before the echo arrives, and the persisted `user_message` for both a prompt and a steer;
  `POST /threads/start` returns it.
- `docs/api-endpoints.md`: the `threads/start` response field, the `request_id` on the two WS
  frames, and `input_assigned`.

### 4.5 Browser (`static/app.js`)

State: replace `pendingUserEl`/`pendingUserText` and `pendingSteer` with one
`state.pendingInputs: Map<requestId, { kind: "prompt" | "steer", element, turnId, inputId }>`,
`inputId` null until assigned. Lookups by input id scan it (it holds one prompt and at most one
steer). The single-steer limit (TS3) stays a UI rule, enforced by counting `kind === "steer"`
entries; lifting it is §7. Small helpers (`pendingPrompt()`, `pendingSteerEntry()`,
`pendingByInputId(id)`, `failPendingInput(entry)`) replace the direct field reads, so every reader
below is a lookup. `state.threadActiveTurn` (new) keeps the last `ThreadState.active_turn` for the
open thread: today `thread_state` only passes it to `renderThreadState` (~4064) and nothing stores
it; the server sends `ThreadState` before `HistoryDelta` (`ws.rs` ~1410, ~1444), so it is current
when the delta is read.

Every reader of the old fields, so none is missed:

| Reader | Today | Becomes |
| --- | --- | --- |
| `updateComposerControls` (~3813, ~3823) | `!!state.pendingSteer` disables Send and sets its title | a pending steer entry exists |
| `failPendingUserMessage` (~3985) | clears `pendingUserEl`/`pendingUserText` | `failPendingInput` on the prompt entry |
| ws `error` (~4081) | `action`-based | see the `error` bullet below |
| agent-event `error` (~5475) | fails the pending prompt and steer | unchanged in effect: no `request_id`, it is the running turn's failure, so it fails the prompt entry and the steer entries whose `turnId` is that turn (or still unset) |
| `renderHistoryDelta` (~4929-4939) | `completedPendingTurn` | see below |
| `reconcileInFlightTurn` (~4971) | clears the fields | clears the map |
| `addItem` visibility (~8846) | `preservesUserInputDisplay(state.pendingUserEl)` | the same on the prompt entry's element |
| `addItem` `user_message` (~8896) | text matchers | see below |
| `clearThreadView` (~2764) / `openDraftThread` (~3301) / `openThread` (~3419) | clear the fields | clear the map |
| `startDraftThread` (~11444, catch ~11487) | sets / fails the fields | see below |

- `sendInput` (~11271) and `steerInput` (~11322): take a token from `nextRequestId()`, send it as
  `request_id`, register the entry.
- `startDraftThread` (~11398): the optimistic row is registered under a token from
  `nextRequestId()` that is never sent (HTTP needs none), so the catch block (~11487) fails it by
  that key. On success `openThread` clears the map and wipes the row as today, and the first
  turn's prompt is drawn by whatever arrives for it (the live snapshot, the echo or history),
  exactly as now: no entry is pending for it, so nothing is matched. `StartThreadResponse.input_id`
  is not read by the browser in this plan; it is there so the HTTP reply says what the WebSocket
  reply says, and §8 or a later change can register it. (A prompt's `user_input` on the wire is
  filled for external turns only, §3.2, so it cannot be what redraws this row.)
- `input_assigned`: set the entry's `inputId` and `data-input-id` on its row.
- `turn_started` (~5367): if `ev.input_id` names a pending prompt, stamp **that** row with the
  turn id; the "restamp every `data-turn="pending"` row" path remains only for a turn without an
  id.
- `addItem`, `user_message` branch (~8896): if `p.input_id` names a pending entry, confirm that row
  in place (render the body unless it preserves its display, register it, delete the entry,
  `updateComposerControls()`). Otherwise fall through to the provisional-row match (by turn, for
  external turns whose prompt was drawn from `user_input`) and then a new bubble.
  The two text matchers are deleted, together with the ordering comment. History can no longer
  consume a pending row: a pending id is fresh and appears in no older turn.
- `renderTurnItemsPage` `isPromptEcho` (~5304) compares against the provisional row's
  `dataset.copyText`, drawn by `renderLiveTurnUserInput` (~5643), which stores no id. That
  function stamps `data-input-id` from `user_input.input_id` when there is one; `isPromptEcho` then
  compares ids when both sides have one, and text only for id-less turns. (`user_input` is filled
  for external turns, which have no id today, so in practice this stays the text path; the stamp
  keeps it right if that changes.)
- `error` frames (~4081): `finishMetadataAction(msg.request_id)` already runs first; then, if
  `msg.request_id` names a pending input, fail exactly that entry. Without one
  (`invalid_ws_message`), keep today's `action`-based behaviour. Metadata actions and inputs draw
  tokens from the same generator, so a token names at most one of them. The lookup runs **before**
  the `thread_read_only` branch, which `break`s (~4093): today that branch returns before the
  `send_input` failure (~4095), so a send refused as read-only leaves its row pending forever.
  Fixed here, with a `ui.rs` assertion on the order.
- `turn_completed` (~5423): fail pending **steer** entries whose `turnId` is the completed turn.
  Today `failPendingSteer()` (~5425) fails whatever steer is pending with no turn check; with one
  steer per tab that is the same effect. (§8 changes it for Claude.)
- Reset paths (`resetTranscriptForAuthoritativeSnapshot` ~4725, `reconcileInFlightTurn` ~4971,
  `clearThreadView` ~2764, `openDraftThread` ~3301, `openThread` ~3419) clear the map where they
  clear the fields today.
- `renderHistoryDelta`'s `completedPendingTurn` heuristic (~4915) becomes an id rule, the one
  reader of a persisted id (§3.0), for entries whose id was assigned: a delta turn whose
  `user_input.input_id` names a pending prompt confirms that row in place, and a `user_message` in
  a delta turn whose `input_id` names a pending steer confirms that one. Confirming in place is
  new: today `completedPendingTurn` (~4929) calls `reconcileInFlightTurn`, which removes the
  `data-turn="pending"` rows (~4972), and the persisted turn redraws the prompt. So the delta
  render must not draw a second row for a prompt or steer it confirmed: it stamps the confirmed
  row with the turn id and `data-item-id` and skips that item. A pending prompt that no delta turn
  names, on a thread whose snapshot says no turn is active (`state.threadActiveTurn`), never
  became a turn and is failed; today's heuristic removes it whenever the delta holds any turn, so
  a send lost in the disconnect silently disappears. While a turn is active the entry stays
  pending for its `turn_started` or live snapshot, both of which carry the id (the snapshot by the
  `LiveTurn.input_id` of §3.2). A
  pending steer whose turn is in the delta without naming it is failed, as on `turn_completed`.
  An entry still waiting for its `input_assigned` when the socket dropped keeps today's heuristic
  (§6).
- `crates/giskard-server/tests/ui.rs` source assertions that quote the old code change:
  `browser_marks_turn_active_when_send_is_accepted` (~2128),
  `browser_steers_only_an_acknowledged_supported_active_turn` (~2156),
  `browser_reconciles_pending_steering_without_clearing_the_active_turn` (~2202),
  `browser_resubscribe_replaces_transient_transcript_state` (~2062), and
  `browser_reconciles_identical_delayed_initial_echo_before_steering_echo` (~2241), which is
  replaced by an assertion that reconciliation reads `input_id`. Also, not named by a test of this
  topic but quoting the fields: `index_page_is_served_and_public` (~614-615, the reset clears;
  ~1512, keep the `pendingBody` name), `browser_tracks_rendered_items_by_scoped_dom_identity`
  (~2732, ~2758), `browser_incremental_resync_reconciles_in_flight_turn` (~2807; ~2827-2837 and
  ~2865 quote `completedPendingTurn` and its clears, the test most changed by the delta rule), and
  `browser_stamps_transcript_rows_with_their_turn_id` (~2667, survives if the id-less fallback
  keeps its `data-turn="pending"` selector). The exact `send(...)` strings at ~2137 and ~2187 gain
  `request_id`.
- e2e (`tests/e2e/run.sh`; specs in `tests/e2e/tests/`): `turn-steering.spec.ts` starts its
  prompt from a draft, over HTTP, so it never exercises `input_assigned` for a prompt. Add a case
  that opens an existing thread, sends with `send_input` and steers with the same text (one prompt
  row, one steer row, both confirmed); the steer may use `SCRIPTED_STEERING_TRIGGER` itself, since
  the replay server checks the trigger only at turn start (~639). Also extend the draft case the
  same way, which covers the "nothing pending for the first turn" path. Add a case where an older
  turn with the same text as a pending send is in view, and the pending row is confirmed by the
  new turn, not the old one; keep `live-snapshot.spec.ts` and `live-turn-paging.spec.ts` green
  (prompt row counted once across reload).
- No visible change, so no screenshot regeneration, unless a step's diff turns out to have one.

## 5. Steps

Each step is one commit with its tests, and leaves the workspace building and green.

### Step 0: types and persistence

`InputId` (§3.1) with parse/format tests (canonical v4 accepted; uppercase, simple, braced, URN
and v7 rejected). The fields of §3.2 on `UserInput`, `ItemPayload::UserMessage`, the wire
projections and wire `TurnStarted`, and `ServerMessage::InputAssigned`, all
unset or unsent by every producer; the `UserInput::Text` patterns and constructors gain the field
(`..` or `input_id: None`). `request_id` on `SendInput`/`SteerInput` lands as
`Option<String>` with `#[serde(default)]`, so the browser keeps working until step 6 sends it.
Round-trip tests: a live turn file born with an id on its prompt and extended with a
`user_message` item carrying one reads back with both, before and after its commit renames it into
`turns/`; a payload written before this change reads back with `None`; one whose id does not parse
reads back with `None` and the rest of its record.

### Step 1: the harness contract

`steer_turn` gains `input_id`; the contract of §3.5 in the trait docs. Every implementation and
caller changes signature only (Codex, Claude, `giskard-server-replay`, the server's fakes;
`giskard-harness-replay` uses the trait default and only that default changes); the server passes
a freshly minted id for now.

### Step 2: Codex adapter

§4.1, including the version floor and its README.

### Step 3: Claude Code adapter

§4.2, including its README.

### Step 4: replay harnesses

§4.3. Run the e2e suite here; any change it shows is the default scenario now echoing prompts.

### Step 5: server

§4.4: minting, `InputAssigned` (sent only when the frame carries a `request_id`, which the browser
does not do yet), `request_id` on errors, `TurnStarted.input_id` live (`Outbound::Transcript`) and
in the live snapshot (`LiveTurn`), `StartThreadResponse.input_id` (added here rather than in step 0:
it is required, so it lands with the minting that fills it), `docs/api-endpoints.md`.

### Step 6: browser

First, the reproduction: an e2e case (or `ui.rs`-level test if e2e cannot stage it) for an older
same-text turn consuming the pending row. Then §4.5, and `request_id` becomes required on
`SendInput`/`SteerInput`, like the metadata actions' (a frame without one is
`invalid_ws_message`; a tab from before this change is already stopped by the UI version check).
Then the e2e suite.

### Step 7: spec and docs

`specs/giskard-specification.md` amendment **1.110**, *user input ids*, with rules **IN1–IN5**
(`IN` is unused; `UI` is taken):

- IN1: the id (§3.1), what it is for and that persisting it is incidental (§3.0), and where it
  lives (§3.2).
- IN2: the server mints every input id; a WebSocket send carries a `request_id` and is answered
  with `InputAssigned` before the harness is called, ahead of every event for that input (§3.3).
- IN3: ids are unique by construction; request tokens are copied back, never checked (§3.4).
- IN4: the harness contract (§3.5); the Codex floor 0.136.0.
- IN5: the browser reconciles optimistic rows by id and direct errors by `request_id`; text
  matching survives only for id-less turns.

Amend the rules that name text matching: line ~4423 ("A successful provider `UserMessage` item is
the ordered acceptance evidence") becomes "… the `UserMessage` item carrying the steer's input
id"; TS1 (~663) and TS3 (~667); the §13 client message list (~4400) gains `request_id` on
`SendInput` and `SteerInput`, and the server message list gains `InputAssigned`; the §4.5 type
sketches gain `InputId`. `README.md` only if a documented behaviour changed (the Codex minimum
version belongs in its requirements).

## 6. Risks

- **A harness that stops echoing.** If a future Codex drops `clientId`, prompts and steers stay
  pending until reset. The floor guards the past; the mapping tests guard the field name in the
  bindings; the `debug!` on a foreign id makes a format change visible.
- **A socket that drops between a send and its reply.** The browser never learns that input's id,
  so on reconnect it cannot match it by id and keeps today's heuristic for that one entry. The
  window is one round trip.
- **Claude Code and duplicate uuids** were never probed. Server-minted ids never repeat, so the
  behaviour does not matter.
- **The default replay scenario gaining a prompt echo** can move e2e assertions that counted on
  its absence. Step 4 isolates that change.
- **Persisted size.** 36 bytes per user turn and user message. Negligible.

## 7. Not in this plan

- **Idempotent resend.** A tab that lost its socket mid-send could resend the same `request_id`
  and have the server answer with the input it already admitted instead of starting another or
  refusing. It needs a per-thread record of recent request tokens and the ids they were given. A
  separate change.
- **Several pending steers per tab.** The browser side is ready once entries are keyed; what
  remains is the TS3 rule, the composer controls, and the replay harness accepting more than one
  steer (`giskard-server-replay` `steer_turn` ~1042 removes its steering slot after the first).
- **Codex `thread/queue/*`.** Its `QueuedSubmission` requires a `clientUserMessageId`; if Giskard
  ever uses the queue, the id is already there.
- **Using the input id as an item id.** See §3.1.

## 8. Order with the Claude turn-steering plan

`specs/claude-code-harness-plan/turn-steering-plan.md` has landed through step 3 (`db033c3`).
Its step 4 keeps a Claude steer pending across `turn_completed` and confirms it by "the first
`user_message` of the next turn with the same text". Land this plan first, through step 6, and
amend that step to confirm by input id: `turn_completed` leaves a Claude steer entry pending
(marked "will run next"), and the next turn's `user_message` whose `input_id` names it confirms
it. Its other failure rules (an `error` for that steer's `request_id`, or the next turn's
`turn_completed` without a match) stay. Update that plan's step 4 and §5 table in this plan's
step 7.
