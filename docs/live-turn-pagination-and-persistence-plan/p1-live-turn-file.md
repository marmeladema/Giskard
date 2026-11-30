# P1 — The live turn file

Implementation plan for milestone P1 of
[`live-turn-pagination-and-persistence-plan.md`](../live-turn-pagination-and-persistence-plan.md).
First written against `main` at `1787a2c` (L1 and L2 merged, spec 1.101). Revised against `db033c3`
(spec 1.106) after a pre-implementation review. Every file and line reference below was checked
against that tree; re-check one before trusting it. Where this document refines the overall plan, it
wins, and the overall plan's P1 section has been updated to match. The refinements are: one file per
thread instead of a `live/` directory, the commit folded into the store's existing append path, the
writer registry, and recovery at turn start with the crashed turn readable until then.

P1 is a **durable-format change** and the only milestone of the plan that is. It gets its own
review, as `docs/thread-state-and-bootstrap-reconciliation-plan.md` asked of amendments: a new file
on disk, a new record kind, three new header fields, and a recovery path that writes history.

## What lands

1. While a turn is live, its payload accumulates in `threads/<thread_id>/live.jsonl`, in the
   **payload format**. The header and prompt are written first, in one write and one fsync, when the
   forwarder attaches to the turn. After that, one `item` record is appended per completion and one `usage` record per
   usage update. From the first event on, a crash can no longer lose the prompt or any completed
   item.
2. Committing the turn **finishes the file instead of writing it**: the status and diff records are
   appended, the file is fsynced and renamed to `turns/<turn_id>.jsonl`, and the index record is
   appended as today. Payload first, index last, unchanged.
3. **A crashed turn is readable at once and committed when its thread is opened.** A `live.jsonl`
   that no running writer owns is a turn its writer stopped inside. (The first design committed it
   at the thread's next turn start; spec 1.109 moved it, see D7.)
   - **Until the thread is opened:** every history read shows it as an `Interrupted` turn holding
     the items it recorded. Nothing is written.
   - **When the thread is opened:** the turn is committed, crediting the last usage it recorded to
     the model the turn ran on. Its completion time comes from its items, never from the clock.
   - **If that commit fails:** it is tried again at each turn start, and a turn Giskard starts is
     refused while it keeps failing.
4. Writing the live file is best effort, and a file that holds a turn is never deleted. A failed
   append leaves the file as it is, and the commit appends what is missing. A commit that cannot
   finish the file fails and leaves it for recovery. The whole-file write remains only for a turn
   with no live file of its own. *Recovering* a crashed file is required, because a new live file
   cannot be born over it.
5. `giskard-admin validate` lists an unrecovered live file as information without failing. The
   change ships with spec 1.107, `README.md` and `AGENTS.md` updates, and tests at every layer.
6. One rule covers the fields the file now duplicates. Once a turn has an index record, that record
   is the sole authority for `model`, `mode`, `usage`, `started_at` and `completed_at`. What the
   live file carries of them is a recovery input, read only when there is no index record (D10).

## Why one file and not a directory

The overall plan sketched `live/<turn_id>.jsonl`. One file per thread is simpler and loses nothing:

- **A thread has at most one live turn.** The turn gate admits one owner per thread
  (`thread_runtime/gate.rs`), and the forwarder is the single event owner of its thread. There is
  nothing for a second live file to hold.
- **The file names its own turn.** The first record of every payload is `{"kind":"turn_header",
  "format":1,"turn_id":"…"}` (`history.rs:122-127`, `PayloadLine::TurnHeader`;
  `PayloadTurnHeader` at `:149-153`). Recovery reads the turn id from the file, not from its name,
  and commit knows it from the forwarder.
- **Cheaper checks.** Reads and recovery `stat` one fixed path instead of listing a directory.
  - `sweep-orphan-payloads` reads `turns/` only (`store.rs:2238`), and `history_validation_errors`
    walks index records, so neither sees the file.
  - Thread enumeration matches `<ulid>/` and `<ulid>.json` under `threads/`, so a file inside the
    thread directory is never mistaken for a thread.
  - Deletion renames the whole thread directory to `.deleting` (`store.rs:2087`), taking the live
    file with it.
- **The invariant is visible on disk.** `turns/` holds committed payloads and nothing else.
  `live.jsonl` either exists, meaning a turn was in flight the last time this directory was written
  to, or it does not.
- **The fixed path forces recovery first.** A crashed file and a new turn's file cannot coexist, so
  the new turn may not start until the crashed one is committed or set aside (D7).

It stays JSONL in the payload format, not a rewritten `live.json`, for three reasons. A whole-file
rewrite per item is quadratic in the turn. It would need a second format. And it would forfeit the
one property the milestone exists to deliver: finishing a turn is a rename.

## Facts the plan rests on

- **The payload format.** `payload_file_bytes_with_diffs` (`history.rs:318-344`) first projects the
  turn through `turn_with_inline_diffs` (`:360`). It then writes `turn_header`, `user_input` and
  `status`, one `item` per item with its display `index`, and one `diff` per diff with its index.
  Every line goes through `line_of` (`:301`). `payload_item_line` (`:351`) writes an `item` record
  without an index, for amendments. `TURN_PAYLOAD_FORMAT` is 1 (`layout.rs:23`).
- **Items reach the forwarder without their diff bodies.** `capture_event_diffs`
  (`thread_runtime.rs:407`) runs before the forwarder notes an event (`event_forwarder.rs:1872`).
  So a `FileChange` item's changes carry a `captured_diff` descriptor and no `diff` text. The bodies
  live in the runtime (`captured_diff_records`, `thread_runtime.rs:419`; one by id, `:515`), and
  only `turn_with_inline_diffs` puts them back, at commit. An item record written straight from the
  forwarder's item would hold descriptors that resolve to nothing on disk.
- **The parser folds by rule.** In `parse_turn_payload` (`history.rs:570`):
  - `turn_header`, `user_input` and `status` are last-wins singletons, with a warning on repetition.
  - `item` folds by `ItemId`, and an indexless record keeps the slot its first record established.
  - `diff` folds by path. An unknown `kind` is skipped with a warning.
  - A record that does not parse is counted in `skipped_records`.
  - A format newer than the build fails the turn, and so does a missing `user_input`.

  `PayloadTurnHeader` (`:149`) has no `deny_unknown_fields`, and its `turn_id` is
  `#[allow(dead_code)]`. `TurnPayload.status` is optional (`:191`): a payload without a status
  record reads, and `TurnRecord::into_turn` falls back to the index's capped copy.
- **The commit.** `append_turn_unlocked` is at `store.rs:1300-1390`.
  - On the directory layout, if `turns/<turn_id>.jsonl` already exists, the payload write is skipped
    with a `warn` and only the index record is appended (`:1321-1340`, the retry case).
  - Otherwise the payload is written whole with `atomic_write` (`:1342`). The header line is written
    when the index is new, the record is appended with one `write_all` on an append handle, and the
    parsed cache is updated.
  - `append_turn_with_diffs_and_update_aggregates` (`:1525-1566`) takes the thread lock, calls it,
    then folds usage into `thread.json` with `ThreadRecency::RecordActivity`.

  `ThreadRecency::RestoreActivity(DateTime)` exists for repair (`:145`). `atomic_write`
  (`atomic.rs:15-44`) writes a temp file, calls `sync_all`, then renames; it creates the parent
  directory.
- **The amendment.** `amend_turn_item` (`store.rs:1430-1508`) opens the payload for append without
  `create`. It adds a newline if the last byte is not one, writes the record in one `write_all`
  with no fsync, and invalidates the parsed cache. That is the append discipline the live file
  reuses.
- **Paths and locks.** `ThreadPaths` (`layout.rs:53`) gives `dir()`, `history()`, `turns_dir()` and
  `turn_payload(turn)`. `thread_paths` resolves the layout (`store.rs:677`), and
  `current_thread_paths` assumes the directory layout (`:686`). `thread_lock` (`:1113`) interns a
  per-thread `Mutex`. It is not reentrant, which is why `ensure_migrated` (`:699`) runs before the
  lock at the top of every public entry point. `PersistStore` (`:536-572`) carries its keyed state
  with `ENTITY-AUTHORITY-EXCEPTION` comments.
- **How reads reach the index and the payloads.** Two internal sources feed every history read.
  - `load_turn_records_unlocked` (`store.rs:1611`) parses the index. It feeds `load_turn_records`,
    `load_history`, `load_turns_after`, `load_turn_items` (and through it `load_turn_item`,
    `load_command_output` and `load_tool_output`), `load_captured_diff`, `recompute_aggregates`
    (`:2010`) and `sweep_orphan_payloads` (`:2252`).
  - The history cache behind `load_all_turns_unlocked` (`:1879`) assembles whole turns.
  - Payloads are opened by `assemble_turn_record` (`:487`), `load_turn_items` (`:1733`) and
    `load_captured_diff` (`:1686`), always as `paths.turn_payload(id)`.
  - The forwarder seeds `seen_turn_ids` from public `load_all_turns` when it starts
    (`event_forwarder.rs:935`). `classify` (`:848-870`) sends an event for a seen turn to the late
    path instead of letting it attach.
- **Read-only admin commands run beside the server.** `list-threads` and `dump-thread` call
  `warn_if_locked` and proceed (`giskard_admin.rs:68`, `:101`, `:353`). They read through
  `load_thread` only. `validate` uses the non-migrating `load_thread_unlocked` and
  `history_validation_errors` (`store.rs:2366`). Destructive commands take the data-directory lock
  and fail while a server holds it (`:337`). A process's writer registry is its own, so a second
  process cannot tell an in-flight file from a crashed one. A read that *wrote* on seeing an
  unowned file would therefore be a write racing the server.
- **What the forwarder knows and when.**
  - **Admission.** `admit_intent` (`event_forwarder.rs:1023`) handles a Giskard-started turn or a
    compaction. It runs the busy check (`:1045`) and `reserve_turn` (`:1054`), and only then sends
    the prompt to the harness. Any failure before that send calls `reject(intent, error)`, which
    answers the browser and leaves the harness untouched.
  - **Attach.** `attach_to_turn` (`:1918`) runs on the turn's first event, after the harness has
    the prompt. It takes the admitted context. For an external turn (sub-agent, orphan, discovered)
    it builds one and calls `reserve_turn` itself (`:1948`), failing with
    `ForwarderExitReason::RuntimeAuthorityReplaced`. It sets `self.turn.context` (a
    `TurnContext { user_input, model, mode, kind }`, `registry.rs:99`), the lease and `owned_turn`
    (`:1964-1966`). Neither `user_input` nor `mode` changes after attach.
  - **Start time.** `self.turn.started_at` is reset to `Utc::now()` when the *previous* turn ends
    (`reset`, `:716-729`) and re-stamped when `TurnStarted` is noted (`:2089`). At attach it is
    therefore the end time of the last turn, possibly days old.
  - **Usage.** `record_turn_usage` (`:2025-2079`) keeps `live_usage`.
  - **Items.** `note_owned_event` upserts each completion into `CurrentTurnItems` (`:2112`, the
    only item write). Its `items` vector is display order and its index map gives an item's
    position (`:313-360`).
  - **Turn diffs.** These fold by path into `self.turn.diffs` (`:2123`). Only Codex emits
    `DiffUpdated`. Each one is Codex's `turn/diff/updated`: the turn's whole aggregated unified diff
    since the turn started, across every file. Giskard maps it to one `FileDiff` with an empty
    `path`, the diff text in `new_text`, `old_text: None` and parsed hunks
    (`giskard-harness-codex/src/mapping.rs:655-674`). A turn therefore has at most one turn diff,
    each update replaces the last, and the last is complete.
  - **Event order in `apply_owned`** (`:1844-1914`): attach, `prepare_output`,
    `capture_event_diffs`, `record_turn_usage`, `note_owned_event`, runtime, publish.
  - **Commit.** `complete_forwarded_turn` (`:2348-2483`) builds the `Turn` and calls `persist_turn`
    (`:522`). That calls `ThreadMetadataService::append_turn_with_diffs` (`thread_metadata.rs:91`),
    and then the ledger actor (`event_forwarder.rs:624-634`). The store cannot reach the ledger.
  - **Clean stop.** On a stream end with a turn in flight, `handle_stream_error` (`:1288-1387`)
    synthesizes an `Interrupted` completion through the same path. A clean stop already persists
    the turn, so P1's target is the unclean one.
  - **Exit without a commit.** A requested detach (`Detached`) and a retired runtime
    (`RuntimeAuthorityReplaced`) end the forwarder without one. The owner is cleared, so a later
    forwarder can start on the same thread in the same process. `PersistenceBlocked` retains the
    failure and blocks the thread. `ForwarderExitReason` documents every ending. A panic while
    preparing an item no longer ends the forwarder: it costs that item.
- **The model can change mid-turn, in two ways.** A turn's `TurnContext.model` is `Unknown` when the
  harness did not acknowledge a model at start.
  - **Giskard-started turns.** `record_turn_usage` adopts the model a `TurnUsageUpdated` names when
    the context has none and the event also carries a window (`:2043-2077`). A known context model
    that disagrees with the event is an `error`, with no adoption.
  - **External turns (since spec 1.102).** `adopt_external_turn_model` (`:1983-2022`) replaces the
    context's model, *known or not*, with the one the harness reports, for `ExternalSubagent` and
    `ExternalOrphan` turns. Whether a model is adopted therefore depends on `TurnContextKind`, which
    no file records.
  - **What commit persists.** `complete_forwarded_turn` persists `ctx.model`, so the index record
    carries the resolved model. The `usage` it persists is the `TurnCompleted` event's, not the last
    `TurnUsageUpdated`'s.
- **Where each field of a committed turn comes from.** `TurnRecord::into_turn` (`history.rs:266`)
  takes `model`, `mode`, `usage`, `started_at` and `completed_at` from the index record, and
  `user_input`, `items`, `diffs` and `status` from the payload. The payload has no say in the first
  five today. `recompute_aggregates` (`store.rs:2002`) rebuilds a thread's token ledger from index
  records alone. `history_validation_errors` (`:2410`) already parses every payload the index
  references, so a per-turn comparison costs it nothing new.
- **Admin and lock.** `giskard-admin` is a `match` on the command name
  (`giskard-persist/src/bin/giskard_admin.rs`). `validate` (`:292`) exits 1 on any entry of
  `validate_all`. The usage text is at `:441`, and the header comment is at `:1-18`.
- **Tests and harness.**
  - Store tests live in `mod layout_tests` (`store.rs:4002`) with `make_store`, `item`,
    `turn_with_items`, `running_command_item`, `settled_command_item` and `write_format1_thread`.
  - `TestServer::builder(...).data_dir(path).seed(...)` (`giskard-testenv/src/server.rs:202-220`)
    starts a server on a prepared directory, which is how a crash is simulated: write the files a
    crash would leave, then start.
  - A persistence failure is injected by putting a directory where a file must be
    (`tests/late_item_completion.rs:649`). Log lines are asserted with `#[traced_test]` and
    `logs_assert`.
- **Documents to keep true.**
  - **Spec:** §5.2 layout (`specs/giskard-specification.md:2752`), the §5.4 "Turn history" bullet
    (`:2921`), "Format identification" (`:2960`), "Deletion" (`:2974`), and §5.5 (`:2995`). The
    newest amendment note is at `:14` (1.106).
  - **`AGENTS.md`:** `:125-132` ("Two files are appended to… Nothing else appends") and `:146` ("A
    turn commits payload first, index last").
  - **`README.md`:** the layout block around `:592` and the admin table around `:666`.

## Decisions

- **D1. Location and format.** The file is `threads/<thread_id>/live.jsonl`, in payload format 1,
  with the same record kinds as a committed payload plus one. Flat-layout threads
  (`ThreadLayout::Flat`) get no live file: the writer reports `Unsupported` and logs at `debug`, as
  LA4 does for amendments.

- **D2. Birth.** When the forwarder attaches to a turn (`attach_to_turn`, after `owned_turn` is
  set), the store:
  1. registers the thread's entry in `live_turns` (D4), under that registry's mutex;
  2. creates `live.jsonl` directly, **only if it does not already exist** (`create_new`), so a file
     still at the path is never overwritten;
  3. writes the prologue, the `turn_header` and the `user_input` record, in one `write_all`, and
     `sync_all`s it once, so from then on a crash can no longer lose the prompt;
  4. keeps the handle open for the appends.

  There is no temp file and no rename at birth. Readers never mistake a file being born for a
  crashed one, because the entry exists before the file does (D7, Races). A server that dies during
  steps 2–3 leaves a file whose prologue is incomplete: readers ignore it, and the thread's next
  recovery deletes it (D7). Nothing of that turn was saved yet, so nothing is lost beyond what is
  lost today.

  The header gains three optional fields, written only here and read only by recovery, the read
  view and `validate`:

  ```jsonc
  {"kind":"turn_header","format":1,"turn_id":"01K…",
   "model":{"provider":"openai","model":"gpt-5.5"},   // TurnModel, as the index record stores it
   "mode":"build",                                     // TurnMode
   "started_at":"2026-10-19T09:14:02Z"}
  ```

  They are what the index record needs and the payload does not otherwise carry. `started_at` is
  `Utc::now()` taken in `attach_to_turn`, and is also stored into `self.turn.started_at`. The value
  that field holds at attach is the previous turn's end (Facts), which would make a recovered turn
  with no items appear to have started and ended days early. An attach that never sees
  `TurnStarted` now commits a sensible time too; `TurnStarted` still re-stamps.

  `PayloadLine::TurnHeader` gets the fields as `Option`s with `skip_serializing_if`, so the
  whole-file writer's output is byte-identical to today. `PayloadTurnHeader` gets them with
  `#[serde(default)]`. After the rename they sit in the committed file, redundant with the index
  and ignored by every reader. Format stays 1: a 1.106 build reads such a file unchanged.

- **D3. Extension.** Each `ItemCompleted` appends one `item` record, and each `TurnUsageUpdated`
  appends one `usage` record.
  - **Item records.** `index` is the item's position in `CurrentTurnItems` after the upsert, so a
    repeat completion carries the same index and folds into its slot.
  - **Diff bodies.** The record is written from the item **with its diff bodies inlined**: the same
    projection `turn_with_inline_diffs` applies at commit, split out as
    `item_with_inline_diffs(&Item, &[CapturedDiffRecord])`. The forwarder passes the captured
    records of that item's descriptors and looks them up only when it has descriptors. A descriptor
    whose content is missing fails the append (D6). Without this the committed file would hold
    descriptors that resolve to nothing (Facts), and the fold-equality property would fail for
    every turn that touched a file.
  - **Usage records.** The `usage` kind is shaped like this:

    ```jsonc
    {"kind":"usage","usage":{"input":1200,"output":80,"total":1280},
     "model":{"provider":"openai","model":"gpt-5.5"}}   // the turn's resolved model, when known
    ```

    It is a new **singleton, last-wins** record kind. Unlike `status`, repetition is its normal
    case, so it folds without the repeated-singleton warning. It is appended at the **end** of
    `record_turn_usage`, after both adoption paths have run. Its `model` is
    `self.turn.context.model.as_known()`: the model the forwarder has resolved for the turn, not
    the one the event named (`skip_serializing_if` when unknown).

    Recording the event's model and letting recovery re-apply the adoption rule does not work. The
    rule depends on the turn's context kind, which the file does not record. It also credits a
    sub-agent turn to its stale header guess, while a Giskard-started turn with a mismatching event
    must keep its own model. The resolved model is what the commit would have persisted.
  - **Interim by nature.** A committed turn's `usage` is the `TurnCompleted` event's, so once the
    index record exists nothing reads these records (D10). The whole-file writer never emits them,
    and a 1.106 build skips them with the standard unknown-kind warning.
  - **Not written.** Deltas are never written: §7.3 makes them transient, and `ItemCompleted`
    carries the canonical form. The turn diff is written at commit, as today. Every update repeats
    the whole turn's diff so far (Facts), so appending each one would grow the file with edits
    times diff size, all but the last copy discarded on read.
  - **Append discipline.** Every append is the amendment's: one `write_all` on an append handle,
    newline guard, no fsync.

- **D4. The writer lives in the store.** `PersistStore` gains:

  ```rust
  // ENTITY-AUTHORITY-EXCEPTION: the open live-turn file of each thread, one at most, keyed by
  // thread because the turn gate admits one live turn per thread; registered at birth, removed
  // at commit, discard, recovery, or thread/project deletion. An entry is what tells a reader
  // the thread's live file belongs to a running turn, not a crashed one.
  live_turns: Mutex<HashMap<ThreadId, LiveTurnFile>>,

  struct LiveTurnFile { turn_id: TurnId, file: Option<Arc<std::fs::File>> }
  ```

  The forwarder calls these through `ThreadMetadataService`:
  - `recover_live_turn(project, thread) -> Result<Option<RecoveredTurn>, PersistError>` (D7)
  - `abandon_live_turn(project, thread, turn_id)`: the forwarder is stopping without committing
    the turn, and lets go of its file (D7)
  - `begin_live_turn(project, thread, turn_id, &UserInput, &TurnModel, TurnMode, started_at) ->
    LiveTurnOutcome`
  - `append_live_item(project, thread, turn_id, index, &Item, &[CapturedDiffRecord])`
  - `append_live_usage(project, thread, turn_id, TokenUsage, Option<ModelRef>)`

  Each takes the thread lock. An append for a `turn_id` other than the registered one is a protocol
  error, logged at `warn` and ignored.

  **"A turn owns the live file" means the thread has an entry.** Readers ask the registry, and
  they ask it and open the file as one step under the registry's mutex (D7, Races), so the answer
  holds for the file they read. **Only a writer holding the handle may delete a file**: that is the
  writer that created it. A failed birth never held one, so it can never remove a file it did not
  create. An entry without a handle writes nothing more: its birth or an append failed, or its
  commit took the handle to finish the file. An append shares the handle with its blocking write
  and never takes it out of the entry, so the entry cannot lose it between two appends. Keeping the
  handle open also saves an open per item.

  There is no once-per-process recovery set and no recovery gate in any read path. Recovery has
  exactly one trigger (D7).

- **D5. Commit is the store's business.** `append_turn_unlocked` learns a third case, before the two
  it has. If `live_turns` holds this thread's entry for `turn.id`, holding its handle, the store:
  1. appends what the file still lacks: any item the entry did not record as written (D6), at its
     display index, then a `usage` record with the turn's final usage and model, the `status`
     record and the `diff` records, all with bodies inline exactly as the whole-file writer puts
     them. The `usage` record is what recovery credits if this commit fails past this point;
  2. `sync_all`s the handle and closes it;
  3. creates `turns/` if needed and links `live.jsonl` to `turns/<turn_id>.jsonl`, so the file has
     both names;
  4. appends the index record, through the existing branch;
  5. only then removes the live name, and the entry under the registry's mutex.

  Payload first, index last, with the cache update untouched. The entry outlives the move and the
  index append, so a reader never sees an unowned file for a turn that is committing. The
  forwarder's commit path does not change: `persist_turn` → `append_turn_with_diffs` → store.

  **A file that holds a turn is never deleted, and never replaced by a whole write.** It is the one
  copy already on disk, and a whole write would nearly always fail for the reason the finish did.
  - If the file cannot be finished or renamed, it stays in place with its entry (without its handle,
    so readers still treat it as owned) and the commit fails. The thread is blocked as for any failed
    commit; after a restart the file is a crashed turn, shown and recovered (D7).
  - If the index record cannot be appended, the committed name is removed again and the file
    keeps its live name, for the same outcome. Unreferenced in `turns/` nothing would show it.
    Recovery's own commit goes through the same code.
  - A turn recovered this way reads as `Interrupted` although it completed: a live file's `status`
    record is ignored (D7).

  The comment on the "payload exists" branch (`store.rs:1321-1333`) must name the rename as its
  second producer. That branch's `warn` ("turn payload already exists; keeping the durable one")
  must stay specific to the retry case. A commit that has just renamed its own file passes a flag
  that skips it; otherwise every normal commit would log a warning.

  A whole-file write remains the path for a turn with no live file of its own: flat layout, a
  failed birth, a turn whose forwarder never attached. A commit that finds another turn's entry
  registered leaves it and its file alone and writes whole.

  The move never replaces what is already at `turns/<turn_id>.jsonl`. It is a hard link to the new
  name, which fails if the name is taken, then the index record, then an unlink of the old name: all
  it asks of the filesystem is hard links, where `renameat2` with `NOREPLACE` is refused by NFS, 9p
  and older ZFS. A crash between the steps leaves both names on one file, and the next attempt, the
  commit's or recovery's, finishes the move: a target that already is the same file is that link,
  already made. If that path holds this turn's readable payload, the live file is set aside as
  `live.jsonl.superseded-<ts>` and the commit takes its existing "payload exists" branch, warning
  included: the durable payload is kept, as on a retry. If it holds anything else, the commit fails
  and the live file stays, as for any failed rename.

- **D6. Failure while writing never costs the file.**
  - **Failed birth.** Leaves an entry without a handle registered and logs once at `warn` with
    `project_id`, `thread_id`, `turn_id`, `action = "begin_live_turn"` and the error. If it had
    already created the file, it deletes it (best effort): a file with no complete prologue holds
    no turn. Every later append for the turn is a silent no-op, and the commit writes whole.
  - **Failed append.** The file keeps everything it holds and later appends carry on. The entry
    clears the item's slot in its record of what the file holds, so the commit writes the item
    again (D5): a repeat completion that never landed must not leave its stale first record as
    the item's last word. A write that may have left part of a record marks the file torn, and
    the next write starts on a new line, as an amendment does. Logged at `warn` (`action =
    "append_live_item"` / `"append_live_usage"`), then at `debug` while the failures continue.
  - **Nothing deletes.** Apart from the husk of a failed birth, the writer never removes a live
    file. What recovery removes is listed in D7: a birth that never finished, and a leftover
    whose turn is already committed. Neither holds a turn that is not saved elsewhere.

  Birth and appends happen after the harness has the prompt, so they stay best effort. A commit
  whose live file cannot be finished fails where the whole-file write of 1.106 might, rarely, have
  succeeded (a disk filling up, where deleting first freed room): the turn is kept on disk instead
  of being bet on that write.

- **D7. Recovery.** A `live.jsonl` whose thread has no entry in the registry (D4), and whose
  prologue is complete, is a crashed turn. It is readable at once and committed when the thread is
  next opened. A complete prologue is two complete lines: birth writes the `turn_header` and
  the `user_input` record in one write before anything else, so a file with fewer is a birth that
  never finished (D2). It is judged by shape, never by whether those two records parse: a file
  past its prologue is a turn, however damaged its first lines are. The shape is this format's:
  a header declaring a newer format is left alone whatever the file's length (step 3).

  **Best effort.** The file is read like any payload: a record that cannot be read costs that
  record and is counted. The two records a committed payload cannot do without are handled so
  that the turn's items still show:
  - **No readable prompt.** The turn shows a placeholder prompt (`UNREADABLE_PROMPT`, text no user
    would be taken to have typed, so the turn cannot read as one submitted blank). Recovery writes
    that placeholder into the file before committing it, since the committed reader fails a
    payload without a prompt.
  - **No readable header.** Nothing names the turn, and every route, cursor and index record keys
    on its id, so this is the one damage that cannot be shown around. The view skips the file and
    recovery sets it aside (step 3).

  **Read view (no writes).** `turn_from_live_file(payload, path)` is one pure function
  shared with the commit below, so committing changes nothing a client has already seen. It builds
  the turn with:
  - `status: Interrupted`, message `"Giskard stopped before this turn completed; <n> items
    recovered"`;
  - `turn_id`, `mode` and `started_at` from the header. A header without a readable mode reads as
    `TurnMode::Unknown`. One without `started_at`, which birth always writes, takes the file's
    birth time (its modification time where the filesystem records none): the file is created at
    attach, when the header's time is stamped. A copied or restored file is born after its turn,
    so the stand-in is never later than the earliest item. The store fills it in, with one stat
    of the path and only for such a header, so `turn_from_live_file` itself stays pure;
  - `usage` from the last `usage` record, else zero;
  - `model` as the **effective model**: the last `usage` record's model, else the header's, else
    `Unknown`;
  - `completed_at` as the latest `created_at` among the items, never earlier than `started_at`, and
    `skipped_records` from the parse. The harness adapters stamp `created_at` when they build the
    completed item, so this is close to the last completion the file recorded, and it never reads
    the clock.

  Readers use it as follows:
  - `load_turn_records_unlocked` appends that turn's record after the index's, deduplicated by turn
    id. `recompute_aggregates` and `sweep_orphan_payloads` switch to a new index-only variant, so
    tokens are never counted twice and the sweep sees only the index.
  - Public `load_all_turns` appends the turn; `load_all_turns_unlocked` and its cache stay
    index-only. This also puts the id in a starting forwarder's `seen_turn_ids`, so a replayed event
    for the crashed turn takes the late path instead of attaching it as a new turn. A claim that
    was still registered when the forwarder started hid its turn from that read, so recovery also
    inserts the recovered id into the calling forwarder's `seen_turn_ids`.
  - One helper resolves a turn's payload path: `turns/<id>.jsonl` first, else `live.jsonl` when its
    header names that turn, including when the committed path is occupied by something
    unreadable. A live payload's `status` record is ignored, so a process that died between the
    commit's status write and its rename still reads as `Interrupted`. `assemble_turn_record`, `load_turn_items`, `load_captured_diff` and
    `amend_turn_item` use it, so the item, output, diff and live-page routes serve the crashed turn.
    A late completion amends the file in place.

  No read path writes, takes the thread lock, or quarantines. The only lock a read takes is the
  registry's mutex, for the lookup and the `open` (Races). A read-only admin command therefore
  cannot disturb a turn a running server owns. A file with an incomplete prologue, one with no
  readable header, and one that fails to parse (a newer format) are skipped by the view, logged at
  `debug`, and left for recovery. The browser receives an ordinary `Interrupted`
  `WireTurn`, so neither the wire nor `app.js` changes.

  **One kind of leftover file.** A forwarder that stops without committing its turn (detached,
  or its runtime retired) calls `abandon_live_turn` on its way out: the claim goes and the file
  stays. With no writer it is exactly what a process crash leaves, so there is nothing to tell
  apart: it reads as interrupted at once and the next recovery commits it. A forwarder whose
  commit failed keeps its claim, since that turn is still shown from memory. If the harness keeps
  working on a turn after its forwarder stopped, a later forwarder does not pick the turn up
  again: it knows the turn as saved, so those events are late ones for a persisted turn.

  **Commit (when the thread is opened).** `recover_live_turn` runs under the thread lock. It is
  called only by the thread's one forwarder, when it starts and while it owns no turn:
  1. A claim still registered is one whose forwarder died without letting go. It is released,
     logged at `warn`, and its file is recovered like any other.
  2. No file: done. If the index already names its turn and its committed payload is readable, the
     file is a leftover: delete it, log at `warn`, done. If the payload is missing, the live file is
     the only copy and is moved into its place. If it is unreadable, the live file stays and the
     recovery fails. Only the index makes a turn committed: something at `turns/<turn_id>.jsonl` that
     the index does not name makes the rename in step 4 fail, and the recovery with it, instead of
     costing the crashed turn its only copy.
  3. A file whose prologue is incomplete is a birth that never finished (D2): delete it, log at
     `warn`, done. A file past its prologue with no readable header is renamed to
     `live.jsonl.corrupt-<ts>`, as an unreadable committed payload is, and logged at `error`: its
     bytes are kept, its turn is not recovered, and the new turn proceeds. A file that declares a
     newer format is left alone and logged, as a newer committed payload is. Any other failure to
     read it does the same. Both are recovery failures, so turns on the thread are refused until
     a build that reads it runs, or the file is dealt with.
  4. Otherwise it builds `turn_from_live_file`, appends the newline guard and the `status` record,
     fsyncs, links it into `turns/`, appends the index record, and only then removes the live
     name (D5). The `status` record is skipped
     when the file's last one already is it: an attempt that failed on the rename or the index
     append left it there, and retries must not pile up copies. This goes through the
     `_unlocked(recency)` half of `append_turn_with_diffs_and_update_aggregates` with
     `ThreadRecency::RestoreActivity(completed_at)`, the repair rule of §5.4: a thread that died days
     ago does not jump to the top of the list. If the index append fails, the committed name is
     removed again and the file keeps its live name, so the next attempt sees it.
  5. It logs at `warn` with `project_id`, `thread_id`, `turn_id`, `items`, `skipped_records` and
     `action = "recover_live_turn"`. It returns a `RecoveredTurn { model, usage, completed_at,
     mutation }`.

  `ThreadMetadataService` publishes the mutation. The forwarder records the usage with the ledger
  actor (`record` / `record_unattributed`, dated by `completed_at`). Project and global totals then
  include the crashed turn, which today they lose.

  **Where it is called, and what failure means.** Recovery runs when the thread's forwarder
  starts, at the top of its loop, before any event or prompt. Opening a thread is what starts its
  forwarder, so a crashed turn is committed as soon as anything opens its thread, including a
  read-only sub-agent thread that will never start a turn of its own. This replaces the first
  design, which ran it at the next turn start, in `admit_intent` and in `attach_to_turn`.

  A failure is remembered (`crashed_turn_unrecovered`) and tried again at each turn start, where
  it stops the turn as before:
  - **Giskard-started turns and compaction:** in `admit_intent`, after the busy check and before
    `reserve_turn`. Failure calls `reject(intent, HarnessError::…)` with a new variant mapped to the
    existing `turn_persistence_blocked` code and naming the path. The harness never sees the prompt,
    the crashed turn stays visible, and the next send retries.
  - **External turns** (sub-agent, orphan, discovered): in `attach_to_turn`'s external branch,
    before `reserve_turn`. These turns are already running and cannot
    be refused, so failure logs at `error`, publishes `turn_persistence_blocked`, and returns
    `Err(ForwarderExitReason::PersistenceBlocked)`. That is the existing path that blocks the thread.

  Recovery runs at no other time. While a thread's one forwarder runs, it commits or keeps every
  turn it writes, so no file can be left behind under it.

  Birth then always finds the path free. A file still there is a bug: birth's `create_new` fails,
  it logs at `error`, leaves the file alone, keeps its entry without a handle, and the turn commits
  whole. That entry hides the file from readers until the turn ends. Since every commit follows
  an attach and every attach follows the forwarder's start, the recovered record lands in the
  index before any newer turn's. A thread that is never opened again keeps its file, which is a
  normal resting state: it reads correctly, and only the thread's token total and `updated_at` wait.

  **Races.** A reader looks up the thread's entry and, if there is none, opens `live.jsonl`, both
  **under the registry's mutex**. It then releases the mutex and reads through that handle. The
  lookup and the `open` are therefore one step with respect to birth and commit, which change the
  entry under the same mutex:
  - **Birth** registers its entry before it creates the file. A reader either sees the entry and
    skips, or opens no file. A file the reader did open cannot be replaced by a birth, because
    birth's `create_new` refuses an existing path.
  - **Commit** removes the file's live name before it removes the entry. A reader either sees the
    entry and skips, or finds the file already gone.

  The mutex is held only for a lookup and an `open`, never while a file is read or written. Results
  are deduplicated by turn id against the index.

  **A recovered turn is never in neither place.** Recovery runs as a thread is opened, which is
  when its history is first read, so the two race by design. Recovery therefore removes the live
  name only after the index record is appended: a read sees the turn from the file, from both
  (and deduplicates), or from the index, and never from neither.

- **D8. Operator surface.** A new `PersistStore::live_turn_files()` lists every `live.jsonl` with its
  turn id and item count, using the same non-migrating reads `validate_all` uses. `validate` prints
  each as `<thread dir>/live.jsonl: unrecovered in-flight turn <turn_id> (<n> items)` on stdout,
  after its own report. It does not count toward the exit status, so a running server's in-flight
  turn does not fail `validate`.

  P1 adds no admin command for recovery: a crashed turn reads correctly and is committed when its
  thread is opened. If one is ever needed, it is separate follow-up work.

- **D9. Spec and conventions.** The spec moves to 1.107, with changelog labels LF1–LF8; LT1–LT8 are
  taken.
  - §5.2 gains the `live.jsonl` line.
  - §5.4 gains a "Live turn file" bullet (birth, extension, commit as rename, failure policy, read
    view, recovery at turn start and its refusal, recency). Its "Format identification" bullet
    notes the header's optional fields and the `usage` kind, and its "Turn history" bullet states
    D10's authority rule in one sentence.
  - §5.5 gains the `validate` line.
  - `AGENTS.md:125-132` becomes "Three files are appended to", naming the live file and stating
    that a torn tail costs one record, as for an amendment. `:146` gains "and a live turn's file is
    finished and renamed into place before its index record".

- **D10. The index record is the authority for what it duplicates.** D2 puts `model`, `mode` and
  `started_at` in the header, and D3 puts `usage` with a model in `usage` records. The index record
  also carries these fields once the turn commits.
  - **The authority rule.** For a turn the index references, the index record is the **sole**
    authority for `model`, `mode`, `usage`, `started_at` and `completed_at`, exactly as `into_turn`
    already behaves (Facts).
  - **Recovery inputs.** The header fields and the `usage` records are read only by
    `turn_from_live_file`, which builds the turn a crash prevented for the read view and recovery,
    and by `validate`. `TurnPayload.header` and `TurnPayload.usage` exist for those readers.
    `into_turn`, `load_turns`, `recompute_aggregates` and every wire read of an indexed turn stay
    index-only, and this milestone does not touch them.
  - **Validation.** For each referenced payload, `validate` compares the payload's **effective
    model** (D7) with the record's, and the header's mode with the record's. It reports a
    difference as damage, in the same list as a parse failure. `Unknown` on either side is never a
    disagreement.

    The effective model is used rather than the header's because the header holds the model at
    attach, and an external turn legitimately replaces it (Facts); the last `usage` record holds
    the resolved one. A turn with no `usage` record whose model was adopted anyway is impossible,
    since adoption happens only inside `record_turn_usage`, which writes one.

    `validate` does not compare the `usage` records' tokens with the record's (interim by design),
    or the two `started_at` clocks (the header's is the attach time, the record's the `TurnStarted`
    time).

## Changes

### A. `crates/giskard-persist/src/layout.rs` (+4)

`ThreadPaths::live_turn(&self) -> PathBuf` = `dir().join("live.jsonl")`.

### B. `crates/giskard-persist/src/history.rs` (+120, tests +150)

- `PayloadLine::TurnHeader { format, turn_id, model: Option<&TurnModel>, mode: Option<TurnMode>,
  started_at: Option<DateTime<Utc>> }` with `skip_serializing_if`. `PayloadTurnHeader` gains the
  three as `#[serde(default)]` `Option`s and loses `#[allow(dead_code)]` on `turn_id`.
- `PayloadLine::Usage { usage: &TokenUsage, model: Option<&ModelRef> }` with `skip_serializing_if`,
  and `PayloadUsage { usage: TokenUsage, #[serde(default)] model: Option<ModelRef> }`, parsed as a
  last-wins singleton **without** the repeated-singleton warning `status` gets (D3).
- `TurnPayload` gains `pub header: Option<PayloadHeader { turn_id, model, mode, started_at }>` and
  `pub usage: Option<PayloadUsage>`, both documented as recovery inputs that `into_turn` must never
  read (D10). `header` is `Some` whenever the file has a readable `turn_header`, since recovery needs
  its `turn_id`; its three optional fields, and `usage`, are `None` for every file written today.
- New writer helpers:
  - `pub fn live_turn_prologue(turn_id, &UserInput, &TurnModel, TurnMode, started_at) ->
    Result<Vec<u8>>`
  - `pub fn payload_item_line_indexed(index, &Item)`
  - `pub fn payload_usage_line(TokenUsage, Option<&ModelRef>)`
  - `pub fn payload_status_line(&TurnStatus)`
  - `pub fn payload_diff_lines(&Turn, &[CapturedDiffRecord])`

  `payload_file_bytes_with_diffs` is rewritten over these, so one writer produces both files.
- `item_with_inline_diffs(&Item, &[CapturedDiffRecord]) -> Result<Item>` is split out of
  `turn_with_inline_diffs`, which now maps it over the items.
- `turn_from_live_file(TurnPayload, &Path) -> Result<Turn>` (`Corrupt` without a header, which
  cannot name its turn; `Invalid` without the header's `started_at`) and
  `effective_model(&TurnPayload)` (D7, D10).
- Tests:
  - The whole-file writer's bytes are unchanged for a turn (compared against a literal).
  - A file built as prologue + items + usage + status + diffs parses to the same `TurnPayload` as
    `payload_file_bytes_with_diffs` for the same turn, apart from `header` and `usage`, which only
    the live file fills. This includes a repeat completion and a `FileChange` with a captured diff
    whose body is inline in both.
  - `usage` records fold last-wins with no warning, with and without a `model`.
  - A header with the three fields round-trips, and a header without them yields `None`s.
  - `into_turn` of a record over a payload whose header and `usage` record name a different model,
    mode and usage than the record yields the record's (D10).
  - `turn_from_live_file` takes the model from the last `usage` record over the header, takes
    `completed_at` as the latest item `created_at` and never from the clock, and rejects a header
    without `started_at`.

### C. `crates/giskard-persist/src/store.rs` (+320, tests +380)

- The `live_turns` field of D4 with its `ENTITY-AUTHORITY-EXCEPTION` comment.
- `begin_live_turn`, `append_live_item` and `append_live_usage` per D4/D6, all under the thread
  lock with `ensure_migrated` first.
- `recover_live_turn` per D7, returning `RecoveredTurn`.
- The read view per D7:
  - an index-only `load_index_records_unlocked`, used by `recompute_aggregates` and
    `sweep_orphan_payloads`;
  - `load_turn_records_unlocked` appending the unowned live turn;
  - public `load_all_turns` appending it;
  - the payload-path helper, used by `assemble_turn_record`, `load_turn_items`,
    `load_captured_diff` and `amend_turn_item`.
- `append_turn_unlocked`: the D5 branch, and the updated comment.
- `append_turn_with_diffs_and_update_aggregates_unlocked(…, recency)`. The public method passes
  `RecordActivity`.
- `live_turn_files()` (D8) and the D10 comparison in `history_validation_errors`.
- `delete_thread` and `delete_project` drop the affected `live_turns` entries; the directory
  renames take the files. Tests reuse ids, so a later thread with the same id must start clean.
- Tests, all in `layout_tests` with the existing helpers:
  - **Birth and extension.** Birth registers the entry, writes the header and prompt, and the file
    parses. Birth over an existing file fails without touching it. Appends extend the file, a
    repeat completion folds into its slot, and usage is last-wins.
  - **Commit through the live file.** The commit appends status and diffs, renames, and appends the
    index record. The resulting `turns/<id>.jsonl` parses equal to what
    `payload_file_bytes_with_diffs` would have written for the same turn, `header` and `usage`
    aside. After the commit no `live.jsonl` remains, `live_turns` has no entry, and
    `#[traced_test]` finds no "payload already exists" warning.
  - **Failures while writing.**
    - A commit of a turn with no live file writes whole, byte-identical to today.
    - A failed append keeps the file, and the commit appends the missing item, at its display
      index, and still finishes by rename; `#[traced_test]` asserts the `warn`. A failed repeat
      completion is written again at commit.
    - A commit that cannot rename its file fails and keeps it; one whose index append fails moves
      the payload back. In both a restarted store shows the turn and recovers it.
    - A commit that finds another turn's entry leaves it and its file alone and writes whole.
    - An entry without its handle appends nothing and never deletes a file.
  - **Read view.**
    - An unowned file shows up in `load_history`, `load_turns_after`, `load_all_turns`,
      `load_turn_items` and `load_captured_diff` as the `Interrupted` turn, and the file is untouched.
    - A file whose thread has an entry shows up in none of them. That includes a file born just
      after a reader started (birth holds the mutex between the lookup and the `open`) and one
      between the commit's handle close and its rename.
    - A file with an incomplete prologue (a header only, or nothing) shows up in none of them, and
      is untouched.
    - `recompute_aggregates` does not count the turn.
    - The sweep does not see the file.
    - An amendment to the crashed turn lands in the file.
  - **Recovery.**
    - A file with k items commits an `Interrupted` turn with k items, equal to the read view. Its
      usage in `thread.json` is credited to the effective model, or unattributed when none is named.
    - `completed_at` is the latest item `created_at`, and `updated_at` does not advance past it.
    - A torn tail costs one record and `skipped_records` is 1.
    - A file whose turn the index already names is deleted. One whose `turns/<turn_id>.jsonl`
      path is occupied but not indexed fails the recovery and stays in place.
    - A file with no readable header is set aside with its bytes, one with no readable prompt is
      shown and committed under the placeholder, and a header without `started_at` starts at the
      file's birth.
    - A file with an incomplete prologue is deleted, and the new turn proceeds. One with format 2 is
      left in place and the recovery fails.
    - A turn its forwarder let go of reads as interrupted at once and is recovered; a claim still
      registered is released and its file recovered.
    - An index failure after the link removes the committed name and keeps the live one.
    - A failing recovery (a directory where `turns/<id>.jsonl` must go) returns an error and leaves
      the file readable.
  - **Odds and ends.** A flat-layout thread returns `Unsupported`. `live_turn_files` names an
    unrecovered file, and `validate_all` does not.
  - **Validation (D10).** A payload whose effective model differs from its record's known model is
    reported. A sub-agent turn whose header guess was replaced by its `usage` record's model is
    not, and neither is `unknown` against a known model.

### D. `crates/giskard-core/src/error.rs`, `giskard-proto` wire mapping, `ws.rs`/`routes.rs` (+20)

A `HarnessError` variant for a refused turn whose crashed predecessor could not be recovered,
carrying the thread and a message naming the path. It maps to the existing
`turn_persistence_blocked` code and, wherever `ThreadBusy` is mapped (`wire.rs:477`, `ws.rs:153`,
`routes.rs:4597`), to the same response class as a blocked thread.

### E. `crates/giskard-server/src/thread_metadata.rs` (+50)

`recover_live_turn` publishes the returned mutation. `begin_live_turn`, `append_live_item` and
`append_live_usage` are plain pass-throughs: a live append changes no aggregate the catalog shows.

### F. `crates/giskard-server/src/registry/event_forwarder.rs` (+110, tests +220)

- `admit_intent`, after the busy check and before `reserve_turn`: `recover_live_turn(…, None)`.
  On `Ok(Some(recovered))`, credit the ledger and insert the recovered id into `seen_turn_ids`. On
  `Err`, `reject` with D's variant and log at `warn`.
- `attach_to_turn`:
  - In the external branch, before `reserve_turn`: `recover_live_turn(…, Some(turn))`. On success,
    credit the ledger and insert the id into `seen_turn_ids`. On `Err`, publish
    `turn_persistence_blocked` and return `Err(ForwarderExitReason::PersistenceBlocked)`.
  - After `owned_turn` is set: `let started_at = Utc::now(); self.turn.started_at = started_at;`,
    then `begin_live_turn(turn, &context.user_input, &context.model, context.mode, started_at)`.
    The outcome is logged at `debug` (`Begun`, `Unsupported`, `Failed`).
- `note_owned_event`'s `ItemCompleted` branch (`:2112`): after the upsert, look up the item's
  position in `self.turn.items`, collect the captured records for its diff descriptors, if any,
  through the runtime, and call `append_live_item`.
- `record_turn_usage`: at the end, after both adoption paths, `append_live_usage(turn, *usage,
  self.turn.context.model.as_known().cloned())`.
- Nothing in `complete_forwarded_turn` or `persist_turn` changes (D5).
- Tests with the fake harness:
  - **Basic lifecycle.** After a start and two completions, `live.jsonl` exists with four records.
    After completion it is gone and `turns/<id>.jsonl` parses with both items. A repeat completion
    appends an indexed record.
  - **Content.** A file change's appended record carries its diff body.
  - **Other turn shapes.** An `Interrupted` stream end commits through the rename, a compaction turn
    behaves the same, and a flat-layout thread writes no live file.
  - **Model resolution.**
    - A turn started with `TurnModel::Unknown` whose usage update names a model and window leaves a
      `usage` record carrying it. The committed record names the same model while the header says
      `unknown`.
    - A sub-agent turn admitted with a guessed model and reported on another leaves the reported one
      in its `usage` record.
    - A Giskard-started turn whose event names a different model keeps its own.
  - **Start time.** The header's `started_at` is the attach time, not the previous turn's end.
  - **Recovery at admission.**
    - A send with a crashed file commits it before the new turn's record and credits the ledger.
    - A send whose recovery fails is rejected before the fake harness sees `start_turn`, and the
      next send after the obstruction is cleared succeeds.
    - The same failure on an external turn exits with `PersistenceBlocked`.
  - **A forwarder that stops mid-turn.** One that exits with `RuntimeAuthorityReplaced`, or is
    detached, lets go of its file: the turn reads as interrupted, the next forwarder commits it as
    it starts, and later events for it are late ones.

### G. `crates/giskard-persist/src/bin/giskard_admin.rs` (+20)

`validate` prints `live_turn_files()` (D8) and keeps its exit status. Update the header comment and
the usage text. An admin integration test (`tests/giskard_admin.rs`) checks three things against a
hand-written `live.jsonl`: `validate` names it and exits 0, and `list-threads` and `dump-thread`
leave it in place.

### H. Integration, `crates/giskard-server/tests/live_turn_recovery.rs` (new, about 280 lines)

Prepare a data directory with a thread whose `live.jsonl` holds what a crash would leave: a
prologue, three items (one a running command, one a file change with its body inline), two usage
records and a torn final line. Start a `TestServer` on it and open the thread.

1. **Before a new turn.** The history route returns one `Interrupted` turn with three items and
   `skipped_records: 1`, and the item, output, diff and live-page routes serve it. `live.jsonl` is
   still there, and `thread.json`'s tokens are unchanged.
2. **After a send.** Start a turn with the fake harness. The recovered record precedes the new one
   in `history.jsonl`, and `turns/<id>.jsonl` exists. The thread's tokens include the recovered
   usage, `updated_at` equals the latest item `created_at` until the new turn commits, and the
   ledger was credited.

Three more tests:
- **Leftover file.** A live file whose turn is already committed is deleted with a `warn` on the
  next send.
- **Failed recovery.** A directory placed at `turns/<id>.jsonl` makes the send fail with
  `turn_persistence_blocked` without reaching the harness, and the turn stays readable. Once the
  directory is removed, the next send succeeds.
- **Mid-turn file.** A turn run to completion is checked through the store: `live.jsonl` existed
  mid-turn and is absent afterwards.

### I. Documentation

- `specs/giskard-specification.md`: version 1.107, an amendment note, and **Changelog (1.106 →
  1.107), live turn file**:
  - LF1: the file and its birth.
  - LF2: extension, the `usage` record and its resolved model, and inline diff bodies.
  - LF3: commit as rename, with the payload-first rule unchanged.
  - LF4: failure policy while writing.
  - LF5: the read view of a crashed turn.
  - LF6: recovery at turn start, the refusal, recency and the ledger.
  - LF7: the header fields, format identification, and `validate`.
  - LF8: the authority rule of D10.

  Plus the §5.2, §5.4 and §5.5 edits of D9.
- `AGENTS.md:125-132` and `:146` per D9.
- `README.md`: the layout block gains `live.jsonl  # the in-flight turn's payload, finished and
  renamed into turns/ when the turn ends`. The storage paragraph gains two sentences on what
  survives a crash and when it is committed.
- The overall plan's P1 section: a status line when the PR exists.
- `docs/api-endpoints.md`, `config.example.toml` and the adapter READMEs: nothing changes.

### Not touched

- `history.jsonl`, its format, `HISTORY_FORMAT`, `TURN_PAYLOAD_FORMAT`.
- Wire message shapes, `app.js`, any route's shape: a crashed turn is an ordinary `Interrupted`
  turn. D only adds an error variant behind an existing code.
- `thread_runtime/live.rs`: the in-memory buffer is unchanged; the live file is written from the
  forwarder's item vector, not from the buffer.
- `sweep_orphan_payloads` (beyond switching to the index-only records) and migration.

## Exit checks

- `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test` are green.
  `tests/e2e/run.sh` is green: there are no e2e changes, but the replay server now writes live
  files.
- On a directory with a hand-written `live.jsonl`, `giskard-admin validate` names it and exits 0,
  and `list-threads` and `dump-thread` leave it in place.
- Kill `giskard-server-replay` with `SIGKILL` during the long-turn scenario, restart it on the same
  data directory, and open the thread. The turn shows as interrupted, with its prompt and every
  reply that had completed; the open note is absent and file diffs expand. After a new prompt the
  same is true, the file is gone, and the thread did not jump in the list ahead of its recovered
  turn's time.
- `git diff` shows no change to `HISTORY_FORMAT` or `TURN_PAYLOAD_FORMAT`.
- A turn committed through the rename parses equal to one written whole (test B), apart from the
  recovery-only `header` and `usage` fields, so no reader needs to know which path produced a file.

## Signs the step has gone wrong

- `turns/<id>.jsonl` exists for a turn and `live.jsonl` also exists with the same id: the rename ran
  but the entry was not dropped, or a birth reused a thread with a stale entry.
- A recovered thread moves to the top of the thread list: `RecordActivity` was used instead of
  `RestoreActivity`.
- A commit after a failed append produces a turn with fewer items than the forwarder had, or with
  a stale version of an item: the failed append did not clear its slot, so the commit did not write
  the item again.
- A live file that holds a turn is deleted, or a payload is written whole while the turn's live
  file exists: the file is the one durable copy, to be completed and renamed or left for recovery.
- A committed file change shows no diff, or `validate` reports a missing diff body: the live item
  was appended without `item_with_inline_diffs`.
- The `item_count` in the index record disagrees with the payload for a turn that was never
  amended: the index record was built from something other than `turn.items`.
- A per-item fsync appears, or a `tokio::fs::File` is kept across awaits without a lock: the append
  discipline is the amendment's, one `write_all`, no fsync, under the thread lock.
- Any change to the index format or a payload format bump: out of scope, both formats are unchanged
  by design.
- A read path writes, takes the thread lock, or renames a file. Or a read-only admin command
  changes a live file. The read view must stay pure, and recovery has one trigger.
- A crashed turn is visible before a new turn and changes when one starts (other items, another
  status message, another `completed_at`). The read view and recovery stopped sharing
  `turn_from_live_file`, or something read the clock.
- A prompt reaches the harness while the thread's crashed file could not be recovered: recovery ran
  at attach instead of admission.
- A crashed turn's tokens appear twice in `thread.json` after `recompute_aggregates`: the repair
  read the view instead of the index.
- `into_turn`, `load_turns`, `recompute_aggregates` or a wire read of an indexed turn consults
  `TurnPayload.header` or `TurnPayload.usage`: the authority rule (D10) was broken. Two copies of a
  field now have two readers, and the next disagreement is a bug nobody can localize.
- A recovered sub-agent turn credits the ledger to the model its thread guessed rather than the one
  it ran on: the `usage` record carried the event's model, or recovery preferred the header.

## Follow-ups (not this milestone)

- A crash between the rename and the index append still leaves an unreferenced payload, as today.
  A later milestone could adopt such a payload into the index, but only under one rule: the index
  is append-only and never rewritten, so an orphan can only be appended at the end, and that is
  right only if it is the thread's newest turn.

  Nothing guarantees that. Orphans accrue one per crash (the sweep's refusal threshold exists for
  that), and an index append that failed without a crash becomes interior once the process restarts
  and new turns commit. Adoption would therefore run beside live recovery at turn start, before any
  new turn can be born. It would adopt only a payload whose header `started_at` (D2) is later than
  the last index record's. A payload without the header fields, which is every payload written
  before P1, stays unadoptable and sweepable.

  A `live.jsonl` has no such problem: it is the newest turn by construction, since every earlier
  turn committed before it started and recovery runs before any newer one exists.
- A throttled `diff` record (at most one every N seconds), so a crash keeps the Codex turn diff
  too. Each file-change item's own diff is already kept (D3).
- L4: with items on disk during the turn, the runtime can stop holding completed items beyond the
  tail and `CurrentTurnItems` can go.
- **Stale running items in persisted turns (pre-existing, not P1's).**
  - **What happens.** A command or tool item persisted with a running status keeps it forever once
    the process that ran it is gone. `renderPersistedTurn` draws it as running (`app.js:9145-9158`),
    and `load_command_output` / `load_tool_output` return nothing for a running item
    (`store.rs:1763`, `:1803`).
  - **Why nothing corrects it.** The browser re-checks such an item only while the server's
    running-task snapshot lists it as `after_turn` (`app.js:7367-7376`, `reconcileLateItem`), and
    after a restart no running task exists.
  - **Where it shows today.** Any turn persisted with a running item, cleanly or not, that outlives
    a restart.
  - **What P1 changes.** P1 does not change this, but it makes the case more common: a turn
    recovered from `live.jsonl` keeps every item exactly as recorded, including the commands in
    flight at the crash.
  - **Shape of a fix.** A fix belongs to the general path and needs a rule for when "running" in a
    persisted turn can no longer be true. Settling only recovered turns would leave the existing
    path with the same bug and add a special case.

## Size

About 420 lines in `history.rs` and 700 in `store.rs` including tests, 50 in `thread_metadata.rs`,
330 in the forwarder including tests, 20 for the error variant, 20 in the admin binary plus its
test, 280 in a new integration test, 4 in `layout.rs`, and 110 in the spec and docs. One PR. The
store commits (A–C) can be reviewed before the forwarder and admin commits (D–G).
