# Removing the flat (format 1) thread layout

## Goal

The server stops reading and writing the format 1 layout (`threads/<id>.json` beside
`threads/<id>.jsonl`, one whole `Turn` per line). A thread still in that layout is refused with a
message telling the operator to migrate it with `giskard-admin migrate-storage`. The migration code
stays, but moves out of `giskard-persist` into a new `giskard-admin` crate. The server does not link
it, and `giskard-persist` keeps no knowledge of the format 1 turn format.

## Where we are today

- Every public thread method in `PersistStore` calls `ensure_migrated` first, which migrates a flat
  thread in place, under the thread lock, the first time it is touched.
- A migration that fails (an unparseable format 1 history) is remembered in `unmigratable`, and the
  thread then keeps working **on the flat layout**. That fallback is why `ThreadLayout::Flat` has
  branches all through the store: `append_turn_unlocked`, `amend_turn_item`
  (`AmendOutcome::Unsupported`), `load_captured_diff`, `load_turn_items`, `load_index_records`,
  `load_all_turns_uncached`, `history_validation_report`, `ensure_history_header_unlocked`, and
  four places in `store/live_turn.rs` (no live file on a flat thread).
- The server reacts to `AmendOutcome::Unsupported` in four places in
  `registry/event_forwarder.rs`.
- `giskard-admin migrate-storage` calls `migrate_thread_layout`, which calls `migrate::migrate_thread`
  directly. It does not go through `ensure_migrated`.

## Design

Two concerns, kept apart:

- **The thread record** (`ThreadFile`). It has the same format in both layouts; migration copies it
  byte for byte. Only its *location* differs: `threads/<id>.json` or `threads/<id>/thread.json`.
  Finding it in either place is path resolution, not format support, and it stays.
- **The turns.** Format 1 keeps whole `Turn`s inline in `<id>.jsonl`. That format is what this
  change removes: the server neither reads nor writes it.

### Thread record operations work on either layout

`load_thread`, `save_thread`, `update_thread*`, `create_thread`, `delete_thread`, and
`list_threads` (store) keep resolving the record's location. A flat thread therefore lists in the
sidebar, and can be renamed, archived or deleted, all without migrating. None of them migrate any
more. `ThreadPaths` keeps the layout for `metadata()` only; that is where the two layouts still
differ.

### Turn operations refuse a flat thread

`ensure_migrated` is replaced by `require_current_turns(project, thread) -> Result<(), PersistError>`.
Every turn operation calls it: append, amend, `load_all_turns`, `load_history`, `load_turns_after`,
`load_turn_records`, `load_turn_item(s)`, `load_captured_diff`, `load_command_output`,
`load_tool_output`, `recompute_aggregates`, and the live turn file. The check is the same `stat` of
`<id>.json` / `<id>.jsonl` that `ensure_migrated` starts with. If either exists, it returns a new
`PersistError::NeedsMigration { thread }` (in `giskard-core`'s `error.rs`), whose `Display` names the fix:

> thread `<id>` stores its turns in the old flat format. Stop giskard-server, run
> `giskard-admin migrate-storage`, then start it again.

The message has to say "stop the server": `migrate-storage` takes the data-directory lock and refuses
to run while the server holds it.

The check is "the thread is flat", not just "`<id>.jsonl` exists". A flat thread with no turns yet
has only `<id>.json`. Letting its first turn through would create `threads/<id>/`, and the record
lookup prefers the directory, so the thread would lose its record. Refusing every turn operation on
any flat thread rules that out.

The same check also refuses the crash state where the directory exists *and* the originals are still
beside it (a migration interrupted between its commit rename and the move to `legacy/`). Only an
interrupted admin run leaves that state, and running `migrate-storage` again finishes it.

### In the server

- `POST /api/projects/{id}/threads` (`open_thread`): right after `load_thread`, before anything
  starts a harness, call `require_current_turns` and return its error.
- `impl From<PersistError> for ApiError` (`routes.rs:5521`) maps `NeedsMigration` to
  `ApiError::Conflict(message)` (409) instead of `Internal`. The WS error path gets the same
  mapping, so any other turn read (subscribe, history pages, item/diff/output loads) returns the
  same message.

### Migration moves to a `giskard-admin` crate

Migration is in `giskard-persist` only because the store migrated threads on open, which meant
running under the store's per-thread lock and clearing its history cache afterwards. Once the server
stops migrating, the only caller is `giskard-admin`, which runs under the data-directory lock and so
needs neither.

`giskard-admin` is currently a bin inside `giskard-persist` (`src/bin/giskard_admin.rs`), so it
becomes its own crate, `crates/giskard-admin`, depending on `giskard-persist` and `giskard-core`:

- `src/main.rs`: today's `giskard_admin.rs`, unchanged apart from the migration calls.
- `src/migrate.rs`: today's `giskard-persist/src/migrate.rs`, plus `parse_turn_history` (the format
  1 turn reader, from `store.rs`), `MigrationOutcome`, and free functions replacing the four store
  methods: `planned_migration`, `migrate_thread_layout`, `has_legacy_data`, `prune_legacy_data`.
  They take the data directory or a threads directory and do no in-process locking; the
  data-directory lock the command already takes is what excludes other writers.
- It writes the current format through what `giskard-persist` already exports publicly:
  `atomic::atomic_write`, `history::{HistoryHeader, TurnRecord, payload_file_bytes,
  parse_history_index, parse_turn_payload}`, `layout::ThreadPaths`. No new persist API.
- `tests/giskard_admin.rs` moves from `giskard-persist/tests/`, and the migration unit tests move
  from `store.rs` with `write_format1_thread`.

What `giskard-persist` still knows about format 1 is file *names*: the record at `<id>.json` (record
operations), `<id>.json`/`<id>.jsonl` existing (the refusal check), `<id>.migrating/` (excluded from
enumeration, removed by `delete_thread`), and `<id>/legacy/` (removed with its thread). It reads no
format 1 turns.

### Startup warning

After taking the data-directory lock, `giskard-server` walks the project index once and logs one
`warn!` naming how many threads need migrating and the command to run. It does not refuse to start.

### What gets deleted

- `ThreadLayout`'s use outside metadata location: the layout `match` in `ThreadPaths::history()`
  (always the directory index now), and every `paths.layout() == ThreadLayout::Flat` branch in
  `store.rs` and `store/live_turn.rs`. `flat_metadata()`/`flat_history()` stay; migration, deletion
  and record lookup name those files.
- `unmigratable`, `migrate_thread_unlocked`, `clear_unmigratable`.
- `AmendOutcome::Unsupported`, and its four `event_forwarder.rs` arms. If `AmendOutcome` is left
  with one variant, the method returns `Result<(), _>`.
- `history::captured_diff_contents`, used only by the flat `load_captured_diff` branch.
- `turn_with_inline_diffs` stays (the payload writer uses it); its doc comment loses the flat-layout
  sentence.
- From `giskard-persist`, moved to `giskard-admin`: `migrate.rs`, `parse_turn_history`,
  `MigrationOutcome`, `PersistStore::{planned_migration, migrate_thread_layout, has_legacy_data,
  prune_legacy_data}`, the `[[bin]]` entry, and the bin's `rpassword` (and any other bin-only)
  dependencies.

### Kept as is

- The migration logic itself and the `migrate-storage` / `prune-legacy` commands, unchanged in
  behaviour (in their new crate).
- `delete_thread` still removes the flat originals and the staging directory.
- `list_threads` (store) still enumerates `<ulid>.json`, so flat threads are listed and `migrate-storage`
  finds them.

### `giskard-admin`

- `migrate-storage`, `prune-legacy`, `delete-thread`, `delete-project`: unchanged.
- `list-threads`: lists a flat thread like any other, marked `needs migration`.
- `dump-thread` on a flat thread: prints its record, then the `NeedsMigration` error for its turns.
- `validate`: a flat thread is reported as a note ("needs `migrate-storage`"), not an error, and its
  history is not parsed.

## Tests

- **Store:** on a flat thread, every turn operation (`load_all_turns`, `load_history`,
  `append_turn`, `amend_turn_item`, `load_turn_items`, `recompute_aggregates`…) returns
  `NeedsMigration`, and the turn files are byte-identical afterwards (nothing migrated). Record
  operations work: `load_thread` returns the record, `update_thread` renames it in place at
  `<id>.json`, `delete_thread` removes it. A flat thread with only `<id>.json` (no turns) refuses
  `append_turn` and creates no `threads/<id>/`. After `migrate_thread_layout`, the turn operations
  succeed (seeded by moving the files into place, since persist no longer migrates).
- **Migration, moved to `giskard-admin`:** `a_flat_thread_with_a_command_without_its_sizes_reads_and_migrates` loses its
  "reads on format 1" half and keeps the migration half through `migrate_thread_layout`.
  `an_unmigratable_history_leaves_the_thread_on_format_1_rather_than_losing_turns` becomes: the
  migration fails and the thread is still refused. `load_turn_items_reads_a_flat_layout_turn` goes.
  The migration tests (`a_format1_thread_migrates_turn_for_turn…`, interrupted/staged/planned) stay
  but call `migrate_thread_layout` explicitly instead of relying on "any read migrates".
- **Server:** `late_item_completion.rs` G6 (flat amendment) is deleted. A new test seeds a flat
  thread by writing `<id>.json` and a one-line `<id>.jsonl` by hand (a `giskard-testenv` helper),
  checks it appears in `GET /threads`, and checks that `POST /threads` returns 409 with the
  migration message.
- **Admin:** `giskard-admin/tests/giskard_admin.rs` "Flat thread": `list-threads` shows the marker,
  `migrate-storage` still migrates it, and the thread then opens normally.
- **E2E:** check what the browser shows for a failed `open_thread`. If it already shows the response
  body, there is nothing to change. If not, show it, and add a Playwright case seeded through the
  replay binary.

## Docs to update in the same change

- `specs/giskard-specification.md`: §5 migration bullet (3367) says "migrated per thread, on open … users do not
  run a migration before starting the binary". Rewrite it: the server refuses, `giskard-admin` migrates.
  Remove the flat-layout cases at 201, 627–674 and LA4 (827). §5.5 `migrate-storage` entry.
- `README.md` "Upgrading" (638): replace automatic migration with: stop the server, run
  `giskard-admin migrate-storage`, start it again.
- `docs/api-endpoints.md`: line 222 (flat-layout amendment) goes. The `open_thread` entry gains the
  409.
- `giskard_admin.rs` usage text and module doc: `migrate-storage` is now required before the server
  opens such threads.
- `layout.rs` module doc ("two layouts coexist…").
- The new crate everywhere crates or commands are listed: `README.md` install/run commands
  (`--path crates/giskard-persist --bin giskard-admin` → `--path crates/giskard-admin`,
  `-p giskard-persist --bin giskard-admin` → `-p giskard-admin`, lines 93, 129, 654) and crate
  table (708), `AGENTS.md` crate list, spec crate table (2320) and §5.5 (which says
  `giskard-persist` exposes the maintenance API).

## Order of work

1. `PersistError::NeedsMigration` and `require_current_turns` on every turn operation; record
   operations drop `ensure_migrated` and keep resolving the record's location. Store tests for both.
2. Delete the turn-side flat branches, `unmigratable`, `AmendOutcome::Unsupported` and the server
   arms that handled it. Rework the affected store tests.
3. Server: the `ApiError` / WS mapping, the startup warning, the integration test.
4. Move `giskard-admin` and the migration into `crates/giskard-admin`, then add the
   `list-threads` marker and the `validate` note.
5. Spec, README, api-endpoints, admin usage.
