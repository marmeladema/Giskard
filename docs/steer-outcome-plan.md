# Steer outcome

Plan for making the outcome of every steer a fact the harness adapter reports and the server
records, instead of something the browser infers. Today a steer that is taken in is recorded (its
`UserMessage` echo is an item of its turn), but a steer that fails is only an event: a
`steer_failed` frame to the tabs connected at that moment, or nothing at all, the browser then
guessing from `turn_completed`. A reload shows no failed steer; a reconnect has to guess. After this
plan every steer ends as exactly one row of its turn, `delivered` or `failed`, written by the
adapter that knows which, and every view (live, reconnect, reload, history) shows the same thing.
The server decides no outcome: it lists a steer as pending until its row arrives, and nothing else.

**Status:** implemented in one commit (spec 1.113, SO1–SO4), on PR #348 (spec 1.111, RS1–RS3; 1.112,
SP1–SP4), which gave the server a list of pending steers, numbered live frames and the steer dock.
Where the code differs from the text below, the code and spec hold: the replay harness gained a
scripted refusal (`SCRIPTED_REFUSED_STEER`) and a scripted dropped steer (`SCRIPTED_DROPPED_STEER`)
for the real-reconnect and reload e2e cases; the direct error's code says whether the steer was
recorded (`turn_steer_failed` only then); an unclear `turn/steer` answer waits like a queued one;
the Codex facade writes the `lost` row when its worker is gone; a late row that settles a steer this
tab shows joins its turn's rows, and the reason is drawn beside the row's body, which the server's
Markdown replaces.

It is written for an implementing agent. Every file, symbol and behaviour below was verified
against branch `giskard/steer-outcome` at `8546848`, and against the Codex source at `9a8b299471`
(`/home/adema/Sources/codex/codex-rs`). Line numbers are for orientation; the symbol beside each is
the thing to find.

Read `AGENTS.md` first. Its rules that bind this plan: `cargo fmt --all` and
`cargo clippy --all-targets -- -D warnings` must pass; no `unwrap`/`expect`/`panic!` on runtime
paths; a changed failure mode gets focused tests and logs that explain what happened; both adapter
READMEs, `docs/api-endpoints.md` and the spec are kept in sync in the same change; the payload
format rules (unknown fields and kinds are skipped, not fatal); frontend changes that alter how the
UI looks regenerate the README screenshots; Markdown prose is wrapped at 100 columns.

## 1. Why

A steer has three states, and each must have one place the server says it:

| State | Today | After this plan |
| --- | --- | --- |
| Pending | the runtime's pending list (SP1), `steer_pending`, the dock | unchanged |
| Taken in | the `UserMessage` echo, an item of its turn | unchanged |
| Failed | `steer_failed` to connected tabs only; the turn-end sweep and a late acceptance tell nobody; the browser fails pending steers at `turn_completed` and at a turn-level `error` | a `UserMessage` row with a `failed` status, an item of its turn, written by the adapter |

Consequences today: a live tab shows a failed steer, a reload shows nothing, and a reconnect
cannot tell a steer that failed while it was away from one whose echo sits in a part of the turn
the bounded snapshot left out (the second review of PR #348, finding 2). The browser's
`turn_completed` inference also makes the outcome harness-specific: it is right for Codex, whose
steer is echoed before its turn completes or never, and wrong for Claude Code, whose steer can run
as the next turn.

## 2. What the agents do

### Codex (verified in source, `9a8b299471`)

- `turn/steer` answers as soon as the input is queued on the active turn, before hooks or the
  model see it (`core/src/session/turn_input.rs:3-6`). The answer means "queued", nothing more.
- A queued steer is echoed in the same turn, always before that turn's `turn/completed`: the turn
  loop samples again while input is pending (`core/src/session/turn.rs:731`, `:741`), and the final
  check and task removal are atomic with steer admission (`core/src/tasks/mod.rs:803-850`); a steer
  that slips in is echoed in `on_task_finished` before `TurnComplete`. The echo never lands in
  another turn.
- No echo, ever, in two cases: the turn is interrupted while the steer is queued (dropped
  silently, `tasks/mod.rs:1300-1331`; the client sees `turn/completed` with status `interrupted`),
  or a UserPromptSubmit hook blocks it (`core/src/hook_runtime.rs:733-777`; the client sees only
  `hook/started` / `hook/completed`, and the turn may end there).
- The echo carries `clientId`, the `clientUserMessageId` Giskard sent (spec IN4). No event names
  a dropped or blocked steer.
- The `turn/steer` response and the notifications reach the adapter by different paths: responses
  go to request waiters (`giskard-harness-codex/src/transport.rs`, `deliver_response`),
  notifications to the inbox (`next_message`). Either can be seen first.

### Claude Code

The adapter already settles a steer from the CLI's `command_lifecycle` and holds `steer_turn`'s
reply until then (`giskard-harness-claude/src/session.rs:1635` `steer`, `:1728`
`on_steer_settled`; `mapper.rs:174` `SteerOutcome`, `:4341` `settle_steer`). Outcomes:
`TakenIn` and `NextTurn` (echo emitted, `Ok`), `Withdrawn(Stop | Backstop)`, `Dropped { state }`
and `Unknown` (`Err`, `mapper.rs:190` `into_result`). `Unknown` means the child exited before the
CLI reported the steer: it may have reached the model.

## 3. Design

### 3.1 The row

A failed steer is a `UserMessage` item with a status. `ItemPayload::UserMessage`
(`giskard-core/src/item.rs:176`) gains one optional field:

```rust
UserMessage {
    text: String,
    input_id: Option<InputId>,
    /// Absent: delivered (the agent's echo). Present: the steer never reached the agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<SteerFailure>,
}

pub struct SteerFailure {
    pub reason: SteerFailureReason,
    /// The harness's own words, when it gave any (an error message).
    pub detail: Option<String>,
}

#[serde(rename_all = "snake_case")]
pub enum SteerFailureReason {
    /// The harness refused the steer (a `turn/steer` error, a Claude Code refusal).
    Refused,
    /// The turn was stopped before it took the steer in.
    Interrupted,
    /// The turn ended without taking it in (a Codex hook block; a Claude Code `Dropped`).
    NotTakenIn,
    /// The adapter withdrew it (Claude Code backstop).
    Withdrawn,
    /// The harness went away before the steer's fate was known; it may have reached the agent.
    Lost,
}
```

Why a field and not a new item kind: a steer is one row whatever became of it, and the row is the
user's message. On disk it is an ordinary `item` line of the turn's payload
(`giskard-persist/src/history.rs:107` `PayloadLine::Item`); a failure found after the turn was
saved is an amendment line, as a late command completion is (`store.rs:1528`
`amend_turn_item`). Payloads written before this read as delivered (`serde(default)`); a build that
predates the field ignores it and shows the row as an ordinary message (no `deny_unknown_fields`
on `ItemPayload`), which is the safe direction. No format version changes.

`WireItemPayload::UserMessage` (`giskard-proto/src/wire.rs:205`, conversion at `:663`) carries the
same field.

### 3.2 The harness contract

`AgentHarness::steer_turn` (`giskard-harness/src/lib.rs:762`) gains its contract in its doc:

- Every `steer_turn` call ends with exactly one outcome row carrying the call's `input_id`,
  emitted before the call is answered: the echo (delivered), or a failed `UserMessage` with its
  reason. A delivered row sits in the turn that took the steer in (for a Claude Code steer run as
  the next turn, that turn); a failed row sits in the steered turn.
- This holds whatever happens to the agent: a refusal before anything is sent, a turn that ends
  without the steer, the agent's process dying before it reported the steer (`lost`). The adapter
  is Giskard's code and outlives its child: it writes the row before it closes the thread's event
  stream.
- A row for a turn that already ended is emitted all the same; it reaches the forwarder as a late
  event for a persisted turn (§3.3).
- `Ok` means the row was the echo; `Err` means it was a failed row, and its message is the row's
  `detail`. The reply carries nothing the row does not: the server only uses it to answer the
  sending tab (IN2).

### 3.3 Server

The server records and relays; it decides no outcome.

- **Pending list (SP1).** A steer is recorded when it passes its checks, before the harness is
  called, and leaves the list when a `UserMessage` carrying its input id is applied, delivered or
  failed, in whatever turn and whenever it arrives (already so: `thread_runtime.rs`
  `apply_event_locked` removes on an `ItemCompleted` user message with an input id). Nothing else
  removes it.
- **Rules that go.** PR #348 added three rules that stood in for an adapter that answered before
  it knew the outcome; each decides an outcome, and each goes:
  - the turn-end sweep of accepted steers (`settle_completed_turn`);
  - the release sweep (`release_turn`);
  - the removal of a steer accepted after its turn ended (`settle_steer_reply`), with the
    `accepted` flag in `thread_runtime/steers.rs`.
  The last one is also wrong under the contract: a Claude Code steer run as the next turn is
  answered `Ok` after its echo is emitted, but the echo reaches the runtime through the forwarder
  and the reply reaches the registry directly, so the reply can arrive while the steered turn has
  ended and the echo is not yet applied.
- **The reply.** `Registry::steer_turn` (`registry.rs`) uses the reply only to send the sending
  connection its `Error` (IN2). It no longer publishes `Outbound::SteerFailed`; `steer_failed`
  (`ServerMessage::SteerFailed`, `Outbound::SteerFailed`) is removed, the failed row standing in
  its place.
- **Late rows.** The forwarder's late path (`event_forwarder.rs:1573` `apply_late`) handles command
  and tool completions and sub-agent outcomes. It learns a third case: a `UserMessage` with a
  `failure` for a persisted turn is amended into that turn (`amend_turn_item`), applied to the
  runtime (so the pending list drops it) and published unnumbered, like a late completion (RS1).

### 3.4 Browser

- `turn_completed` and the turn-level `error` event no longer fail pending steers
  (`static/app.js` `case "turn_completed"` at ~5789, `failPendingSteers(ev.turn)` at ~5793 and
  ~5849).
- The sender's direct `Error` for a steer (IN2) fails its row only when the steer was never
  recorded, so no row will come: code `turn_not_steerable` (the server's own checks, and a harness
  without the capability; `ws.rs` `steer_ws_error`). A `turn_steer_failed` error is the harness's
  answer, after the adapter emitted the failed row: it shows the notice and leaves the row to that
  outcome row, which would otherwise find no pending entry and draw the steer a second time.
- A `user_message` with a `failure` is drawn as a failed row with its reason (§3.5). When it names
  a pending steer this tab shows, it settles that row as the echo does (`confirmPendingInput`,
  ~4060): out of the dock (`undockSteerRow`), marked failed, the reason shown.
- `steer_failed` handling goes (`handleSteerFailed` ~4186, its dispatch case, `failedSteerIds`).
- Reconnect (`settleSteersAfterBootstrap` ~4209) infers nothing: each set-aside steer is listed
  (back to the dock), or its row was drawn (delivered or failed: its own row goes), or neither, and
  its row goes. Its outcome row, wherever it is, is drawn when that part of the thread is: a
  bounded snapshot's omitted part when paged in, an older turn when history is paged.
- Readers of `user_message` that mean "what the user asked" skip failed rows: the persisted turn's
  prompt fallback (`renderPersistedTurn` ~5502, `hasUserItem` ~5509), the provisional prompt echo
  (`isPromptEcho` ~5659), `provisionalUserBodyForTurn`, `isSyntheticSubagentPrompt`. Server side:
  the live buffer's prompt slot (`thread_runtime/live.rs:214` `prompt_slot`, `:353`
  `is_user_message`) skips failed rows. The Claude adapter's own readers of its `UserMessage`
  items (`harness.rs` `prompt_items` ~2865 and the next-turn matching) only ever see items it
  emitted, and must not count its failed rows as prompts.

### 3.5 Reasons as shown

| Reason | Shown | Emitted by |
| --- | --- | --- |
| `refused` | "Not delivered: the agent refused it." + detail | Codex `turn/steer` error; Claude refusal |
| `interrupted` | "Not delivered: the turn was stopped first." | Codex turn completed `interrupted` without the echo; Claude `Withdrawn(Stop)` |
| `not_taken_in` | "Not delivered: the turn ended without taking it in." | Codex turn completed otherwise without the echo (a hook block); Claude `Dropped` |
| `withdrawn` | "Not delivered: withdrawn, the agent never reported it." | Claude `Withdrawn(Backstop)` |
| `lost` | "Unknown: the agent stopped before reporting it; it may have reached it." | either adapter, when its agent's process ends before the steer is reported |

## 4. Per component

### 4.1 Codex adapter (`giskard-harness-codex`)

- `PendingSteer` (`lib.rs:200`) gains the steer's text and three facts, each set once: the
  `turn/steer` reply (`Ok` / `Err`), echo seen, turn ended (and how). The response future no longer
  decides alone. `start_steer_request` (`lib.rs:2274`) drops `CODEX_JSON_RPC_TIMEOUT` for this one
  request (keep it for all others, `lib.rs:68`).
- `handle_server_message` (`instance.rs:434`) watches, for each pending steer of the thread:
  - an `ItemCompleted` `UserMessage` whose `input_id` is the steer's: echo seen;
  - the steered turn's completion (`completed_current_active_turn`, `instance.rs:455`, and the
    synthesized fatal completion, `emit_fatal_turn_completion`, `lib.rs:2042`): turn ended, with
    whether it was interrupted.
- Settlement, in `finish_pending_steer` (`instance.rs:548`):
  - echo seen → reply `Ok`;
  - reply `Err` before the echo → emit a `refused` row (detail: the error), reply the `Err`;
  - turn ended without the echo → emit an `interrupted` or `not_taken_in` row **before** the
    adapter broadcasts that turn's `TurnCompleted` (so it is an item of the turn, not a late one),
    reply `Err`;
  - a reply `Ok` after the settlement is logged; one that contradicts it (`Ok` after a turn ended
    without the echo) is a `warn`.
  The queue token (`WorkerQueueToken`) is marked finished when the reply arrives or the steer
  settles, whichever comes first.
- When the app-server goes away, the adapter still reports: `emit_incomplete_active_turns`
  (`lib.rs:2024`, stream end or failure) emits a `lost` row for each pending steer of each turn
  before the synthesized completion, and `fail_pending_steers` (`instance.rs:589`, shutdown) emits
  `lost` rows for any left before it answers their calls and the streams close.
- Tests (`lib.rs` tests; the fake transport records requests):
  - echo before the reply, echo after the reply: `Ok`, no failed row;
  - turn completed `interrupted` without the echo: `interrupted` row before `TurnCompleted`, `Err`;
  - turn completed otherwise without the echo: `not_taken_in` row, `Err`;
  - `turn/steer` error: `refused` row with the message, `Err`;
  - a reply that never comes: the turn's end settles it; interrupt is still not blocked. These
    replace `codex_worker_recovers_after_hung_steer_request` (`lib.rs:3930`) and
    `codex_worker_interrupts_before_a_hung_steer_times_out` (`:3963`).
- README *Turn steering* (`README.md:429`): the settlement rules and the removed timeout. The
  comment at `giskard-server/src/ws.rs` ~725 that leans on the timeout goes.

### 4.2 Claude Code adapter (`giskard-harness-claude`)

- The mapper emits the failed row where it settles a steer with an `Err` outcome (`settle_steer`,
  `mapper.rs:4341`): `Withdrawn(Stop)` → `interrupted`, `Withdrawn(Backstop)` → `withdrawn`,
  `Dropped { state }` → `not_taken_in` (detail: the state), `Unknown` → `lost`. The row goes
  into the steered turn: as an item of it while it runs, else as a late item (§3.3).
- A refusal before anything is written (`session.rs` `steer`, the `steer_refusal` branch) emits a
  `refused` row.
- The child's exit settles its unsettled steers `Unknown` (the mapper's `child_exited`), so each
  gets its `lost` row before the thread's stream ends.
- Tests drive the in-process scripted child (`steer-*` fixtures and synthetic tests): each `Err`
  outcome emits its row, before the reply, in the steered turn; a withdrawal after its turn ended
  emits a late row; `prompt_items` and the next-turn matching ignore failed rows.
- README *Steering*: the outcome rows.

### 4.3 Replay and fake harnesses

- `giskard-server-replay` (`src/bin/giskard-server-replay.rs:1003` `steer_turn`): its accepted
  steer already echoes; a scripted refusal, if any, emits a `refused` row before its `Err`.
- The fake steering script in `tests/turn_steering.rs` follows the contract: a refusal emits a
  `refused` row; `accept_steers_silently` (from PR #348) becomes "accept, then emit the row when
  the turn ends", as Codex does, with the reason the test chooses.

### 4.4 Server (`giskard-server`)

- `thread_runtime/steers.rs`: drop the `accepted` flag, `accept` and `sweep_accepted`; the list
  only records and removes. `thread_runtime.rs`: drop the sweeps in `settle_completed_turn` and
  `release_turn`, and `settle_steer_reply`.
- `registry.rs` `steer_turn`: the reply only answers the sender; no publication.
- `hub.rs`: remove `Outbound::SteerFailed`; `giskard-proto`: remove `ServerMessage::SteerFailed`.
- `event_forwarder.rs` `apply_late`: failed `UserMessage` rows for persisted turns (§3.3).
- `thread_runtime/live.rs`: `prompt_slot` skips failed rows.
- Tests (`tests/turn_steering.rs`): a refused steer's failed row reaches every tab and the saved
  turn, and leaves the list; a row the adapter emits when the turn ends lands in the turn before
  `turn_completed`; a failed row for a saved turn amends it and reaches a reconnect; a steer stays
  listed, across its turn's end, until its row arrives, whatever the reply said and when. A reload
  after each shows the same row (read the saved turn).

### 4.5 Browser (`static/app.js`)

As §3.4. E2E (`tests/e2e/tests/input-ids.spec.ts`): a failed row confirms a pending steer as failed
with its reason, out of the dock; a failed row with no pending steer (another tab, a reload) draws
as failed; `turn_completed` leaves a pending steer pending; a reconnect whose history holds the
steered turn with a failed row shows it once, failed; a reconnect with the steer listed keeps it in
the dock. The reconnect cases drive a real reconnect (`connectWs({ reconnect: true })`, as the case
"a real reconnect replaces the old socket's hold and floor" does), not `beginSubscribeBootstrap`
directly (second review of PR #348, finding 6). Static `tests/ui.rs` assertions for the removed
inference and `steer_failed` handling. Failed rows are a visible change: regenerate the README
screenshots if they show one (they do not today).

## 5. Steps

Each step is one commit with its tests; the PR lands them together, since the browser stops
inferring only once both adapters report.

### Step 0: the type

`SteerFailure`, `SteerFailureReason`, the `failure` field in core and wire, payload round trip
(a failed row written and read back; an old row reads as delivered; an amendment line carries the
field). Every construction site of `UserMessage` sets `failure: None`.

### Step 1: the harness contract

The `steer_turn` doc (§3.2), and the server's late path (§3.3, §4.4), so the adapters' rows have
somewhere to land. The server's outcome rules and `steer_failed` stay until step 4, while the
adapters do not report yet.

### Step 2: Codex adapter

§4.1.

### Step 3: Claude Code adapter

§4.2.

### Step 4: replay harnesses, server cleanup, browser

§4.3; the removal of the server's outcome rules, `settle_steer_reply` and `steer_failed` (§4.4);
§4.5.

### Step 5: spec and docs

- `specs/giskard-specification.md`, a new version: TS2 (the contract of §3.2), IN4 (a failed row
  carries the steer's input id), IN5 and SP1–SP4 rewritten for outcome rows (no `steer_failed`,
  no `turn_completed` inference, the reconnect rule of §3.4), and the reasons.
- `specs/claude-code-harness-plan/turn-steering-plan.md` step 4: superseded by this plan (the
  browser keeps a steer that runs as the next turn pending because nothing fails it any more).
- `docs/api-endpoints.md`: the `failure` field, `SteerFailed` removed.
- Both adapter READMEs.

## 6. Risks

- A pending steer lives only in the server's memory. If the server process crashes, the adapter
  dies with it, the steer never gets a row, and recovery commits its turn from the live file
  (LO1) with no trace of the steer. Accepted for now: writing pending steers into the live turn
  file, for recovery to add `lost` rows, can come later if needed.

- `lost` is not "failed": a Claude Code child that dies after the CLI took a steer in but before
  it reported it shows the steer as possibly delivered. The row says so; nothing better is known.
- A Codex steer blocked by a hook settles only when its turn ends (agreed: no hook events are
  read). A long turn keeps it in the dock until then.
- No server rule backs the contract up. If an adapter itself dies (its worker task panics or stops
  before writing its rows), its pending steers stay listed, and in the dock, until the thread's
  runtime state is retired. That is a fault-only path, and no defence is built for it.
- A turn the forwarder lets go of without completing it (detached, runtime retired) is committed
  later from its live file by recovery (LO1); a row the adapter emits for it afterwards is a late
  event for a persisted turn, handled as in §3.3.
- An older build reading a new failed row shows it as an ordinary message. Accepted: downgrades are
  not supported in normal use, and nothing is lost.

## 7. Not in this plan

- Live "steer pending" visibility is already in PR #348 (SP2); unchanged.
- Hook events from Codex are not read to settle a blocked steer earlier.
- Steering for sub-agent threads, and steering with attachments, stay unsupported (TS3).
- An integration test of a turn committing during a bootstrap's history read (second review of PR
  #348, finding 6) needs a test hook into the server, which waits on separate work on test hooks.
