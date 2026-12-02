# AGENTS.md — Giskard

## Project
Giskard: a local-first, single-user web UI for agentic coding CLIs (Codex CLI first).
Built in Rust (Axum backend + a hand-authored vanilla HTML/CSS/JS UI embedded in the
`giskard-server` binary). No npm/Node/JS toolchain. The vanilla static UI is the supported frontend
for the foreseeable future; an earlier Dioxus/WASM plan was dropped.

## Specification
`specs/giskard-specification.md` is the authoritative spec. Read it before making changes.

## Documentation
`README.md` is the practical setup/usage guide and MUST be kept in sync with the code. Update it in
the same change whenever you touch the `giskard-admin` commands, HTTP/WS endpoints, the
run/quick-start steps, the storage layout, or the crate list. Config keys, their defaults and their
rules are documented in `config.example.toml`, not in the README, which links to it: update the
example in the same change whenever you add, remove or change a key or a default, and do not
reintroduce a list of settings in the README. The spec stays the authoritative design source; the README must never contradict it or
the code.

When modifying `giskard-harness-codex`, read
`crates/giskard-harness-codex/README.md` first and keep it synchronized with changes to native
identifier mappings, lifecycle behavior, protocol routing, process control, and restart semantics.

When modifying `giskard-harness-claude`, read `crates/giskard-harness-claude/README.md` first and
keep it synchronized the same way.

The HTTP/WS endpoint inventory and behavior notes live in `docs/api-endpoints.md`, linked from the
README. Update that file in the same change whenever you add, remove, or change an HTTP or WebSocket
route in `crates/giskard-server/src/routes.rs` (path, method, request/response shape, or documented
behavior) so it never drifts from the code.

Per-thread Git worktrees are documented in `docs/git-worktrees.md`, linked from the README and
referenced from spec §7.1. Keep it synchronized with `crates/giskard-server/src/worktree.rs` —
especially the branch/path naming, the boundary between what a worktree isolates and what it shares
with the project's repository, and what archive, delete and project delete do to a worktree and its
branch. The documentation is the mitigation for this feature's
sharpest edge (work that exists only inside a worktree), so a behavior change that is not reflected
there is not finished.

## Build & Test

Tests that open a network listener must not use a fixed port. Bind to port `0`, obtain the assigned
port from the still-open listener with `local_addr()`, and pass that listener directly to the
server. Do not probe and rebind a free port. Fixed ports are permitted only for fixture/config
values that do not open sockets or for explicitly isolated infrastructure such as container-local
test services.
Integration tests build their server through `giskard-testenv`'s `TestServer`, which binds port 0
for them.

`giskard-server`'s integration tests are a single binary, `tests/integration.rs`, and each file in
`tests/` is one of its modules: a binary per file relinked the whole server for each, which made
test builds disk-bound. A new test file needs a `mod` line there, and a guard test fails without
it. Select a file's tests by module path, e.g.
`cargo test -p giskard-server --test integration e2e_smoke::`. All of them share one process.

```bash
# Build all crates
cargo build

# Run all tests
cargo test

# Lint
cargo fmt --all
cargo clippy --all-targets -- -D warnings

# Browser end-to-end tests (Playwright, in Docker — no host Node/npm needed)
tests/e2e/run.sh
```

For local E2E and screenshot runs, prefer refreshing and supplying a compatible host replay binary
when supported; this avoids compiling Rust in the Docker build:

```bash
cargo build -p giskard-server-replay
GISKARD_E2E_PREBUILT_BIN=target/debug/giskard-server-replay tests/e2e/run.sh
```

The script builds the binary in Docker when that path is absent. See `tests/e2e/README.md` for the
host-binary compatibility requirements and screenshot equivalent.

Playwright tests in `tests/e2e/` drive the real UI against `giskard-server-replay` (its own
crate, `crates/giskard-server-replay`): a deterministic, Codex-free server with a scripted in-process harness. When you
change the login/project/thread/settings UI or that binary's seeded state, keep those tests and the
`SCRIPTED_REPLY` constant (mirrored in `tests/e2e/tests/helpers.ts`) in sync. See
`tests/e2e/README.md`.

The README's UI screenshots (`docs/screenshots/ide-{desktop,mobile}.png`) are generated from the
same server. Whenever you change the frontend in a way that affects how it looks — anything under
`crates/giskard-server/static/` (`index.html`, `app.css`, `app.js`), the appearance themes, or the
layout — regenerate them with `tests/e2e/screenshots.sh` and commit the updated PNGs in the same
change, so the README never shows a stale UI. (No regeneration needed for changes with no visible
effect, e.g. backend-only or copy-only edits.)

## Architecture
Cargo workspace with 9 crates under `crates/`:
- `giskard-core` — pure domain types (no I/O)
- `giskard-git-parser` — parsers for `git` command output (pure, no I/O)
- `giskard-harness` — `AgentHarness` trait + capabilities
- `giskard-harness-codex` — Codex CLI adapter
- `giskard-harness-claude` — Claude Code CLI adapter (one `claude` process per thread)
- `giskard-harness-replay` — deterministic replay harness for tests
- `giskard-persist` — flat-file storage
- `giskard-admin` — the `giskard-admin` CLI, and the migration from the old flat thread layout
- `giskard-proto` — shared client↔server wire types
- `giskard-server` — Axum backend + the embedded vanilla static web UI (`static/`)
- `giskard-server-replay` — deterministic, Codex-free server for the browser e2e tests

## Conventions
- Edition 2024, MSRV 1.89 (`std::fs::File::try_lock`). CI runs `@stable` with no
  `rust-toolchain.toml`, so it will not catch a newer API sneaking past this line — raising it is
  always a deliberate act.
- All Codex-specific types confined to `giskard-harness-codex`, and all Claude Code-specific types
  to `giskard-harness-claude`.
- The Claude Code adapter's thread-less **probe child** (what answers an instance-scoped question
  such as `list_models` or `list_mcp_servers` when no thread's process is asked) must never become a
  Claude Code session: it is launched with the protocol flags only (no `--session-id`, `--resume`,
  `--model`, `--permission-mode`), it is written only control requests through `control_line`, never
  a `user` line, and its stdin is closed after the last answer. Before a new control request is sent
  on a probe, verify against the real CLI that the request leaves no `projects/<cwd>/` transcript,
  no session file and no entry in `.claude.json` (only cache files), and record the result in the
  adapter README.
- One `CodexInstance` is the single-task state authority for each Codex app-server process. Its
  transport, mapper, active turns, and pending context restores must remain task-owned. Do not share
  them through `Arc<Mutex<_>>`, `Arc<RwLock<_>>`, or independent state-mutating workers; helper
  futures may borrow this state only through `&mut self`.
  The transport may own internal reader and writer tasks solely for stdio, frame delivery, and
  request correlation; those tasks must never access or mutate mapper, route, turn, or
  context-restore state.
- Every production Codex thread route must be established through the `CodexInstance` route
  methods; do not claim or replace mapper identity and publish its event log as separate
  operations. Traffic discovery must go through the same route methods. Resume-fallback
  replacement must require the exact prior native/Giskard binding.
- Atomic writes (temp file + fsync + rename) for every *whole-file* write. Three files are
  appended to instead, with one `write_all` and no fsync: `history.jsonl`, which has always been
  append-only because a turn record is bounded; a turn payload *amendment* — a terminal item
  settling after its turn committed, appended rather than rewriting a file whose size is the
  agent's to decide; and the in-flight turn's `live.jsonl`, one record per completion or usage
  update, renamed into `turns/` at commit (spec LF1–LF3). Each reader pays for that, but not the
  same way: the index forgives exactly one torn *final* line and still fails the thread on a bad
  interior one, while a payload or live file skips and counts any record it cannot parse wherever
  it sits, so damage costs only the records it touched (spec LA5). Nothing else appends.
- The store's per-thread locks are in-process `Mutex`es and order nothing between binaries. Anything
  that rewrites or deletes store files from outside `giskard-server` must hold the advisory
  data-directory lock (`giskard_persist::DataDirLock`, `<data_dir>/.giskard.lock`) and fail rather
  than proceed alongside a running server. Read-only paths and `--dry-run` take no lock and warn
  instead. Never reintroduce a wall-clock heuristic as a stand-in for exclusion.
- Thread storage is split by how a field grows. `threads/<id>/history.jsonl` is a **bounded** index
  — a header line, then one record per turn carrying only strictly bounded or human-scaled fields
  (ids, model, status kind, usage, timestamps, a capped prompt preview, a capped status message,
  attachment descriptors). Anything **agent-driven** (prompt text, provider error text, items,
  diffs, command output) belongs in that turn's payload file,
  `threads/<id>/turns/<turn_id>.jsonl`, which is written atomically at commit and only ever
  extended afterwards, one appended record per amendment. Never add an agent-driven field
  to a turn record: the index staying small no matter what the agent did is the property the split
  exists to create. A turn commits payload first, index last, and a live turn's file is finished
  and renamed into place before its index record. Neither a live file's writer nor its commit ever
  deletes a file that holds a turn, or replaces it by a whole write: it is completed and moved, or
  left in place for recovery. Recovery alone removes a live file, in the cases the spec lists
  (LF6), none of which holds a turn that is not saved elsewhere. A forwarder that stops without
  committing its turn lets go of the file, so a live file with no writer is one case however its
  writer stopped.
- Every on-disk format states its own version in the file it governs (the `history.jsonl` header for
  the layout, each payload header for that turn). Unknown `kind` values are skipped with a warning;
  a newer payload format fails that turn only; a newer history format fails the thread.
- IDs are ULIDs.
- Comments are welcome when they explain intent, invariants, protocol contracts, or non-obvious
  failure handling. Avoid comments that only restate the code.
- `RegistryShared` is the designated process-local entity authority root.
  `RegistryShared::projects` and `RegistryShared::threads` are the only strong process-local owner
  maps for project and thread identity.
- One `ProjectEventDriver` per harness owns every event forwarder for that project. Attach and
  detach are driver messages; no code outside the driver installs or clears a coordinator or
  spawns an event forwarder. Project deletion and registry shutdown quiesce the driver before the
  owner set is taken or the harness is shut down.
- Turn admission is a `TurnIntent` to the thread's event forwarder. No code outside the forwarder
  reserves a primary thread's turn lease or calls `start_turn` / `compact_thread` on a harness.
- Native identity admission (a discovery, a sub-agent link, or an explicit link open) is a driver
  input processed one at a time per project. No code outside the driver creates or classifies a
  thread file for a native id, and admission never takes `lock_project_lifecycle`. A quiesced
  driver refuses attachment and retries deferred admissions only on driver events; nothing polls.
- Entity-local state belongs on its authority or an authority-owned component. Do not add a peer
  owning map keyed directly or indirectly by project or thread identity.
- Keyed state is grouped by lifetime: a new map joins the struct whose cleanup site matches when it is
  removed, or gets its own field, comment, and cleanup site. Both `CodexMapper` and
  `ThreadRuntimeEntry` list their lifetime classes in a doc comment.
- Each root authority owner map must have an adjacent `ENTITY-AUTHORITY-OWNER` comment naming the
  entity whose process-local identity it owns. Every long-lived struct field that is a permanent
  keyed exception must have an adjacent `ENTITY-AUTHORITY-EXCEPTION` comment. Function-body locals
  do not carry these annotations.
- Convenience, reduced plumbing, speculative performance, and compatibility are not valid reasons
  for a keyed authority exception.
- Do not use `unwrap`, `expect`, `panic!`, `todo!`, or `unreachable!` in runtime paths unless the
  condition is proven infallible in local context. Prefer returning typed errors, logging, or
  surfacing a structured browser error. Test-only assertions may use panics normally.
- Errors and failures must be visible at the right boundary:
  - browser-action failures should produce a user-visible message over HTTP or WebSocket;
  - server/operator failures should be logged with enough context to diagnose the action, thread,
    project, and underlying error when available;
  - degraded-but-usable flows should surface warnings rather than fail silently.
- Error paths need tests too. When adding or changing a failure mode, add focused coverage for the
  structured error, warning, log-adjacent behavior, or persisted recovery path as appropriate.
- Tests never install a scoped tracing subscriber (`tracing::subscriber::set_default` /
  `with_default`): tracing-core caches each callsite's interest process-wide, so a scoped
  subscriber can silently lose lines, failing positive assertions and passing negative ones.
  Nor do they install a global one (`set_global_default`): `#[traced_test]` installs the only one,
  and a second makes whichever runs later fail. Log assertions use `#[traced_test]` from `tracing-test` (after `#[tokio::test]`) with
  `logs_contain` and `logs_assert`; a `logs_assert` check returns `Err`, never panics, since it runs
  under the global log buffer's lock. Every spawned task that logs is instrumented with
  `.in_current_span()` (`tracing::Instrument`), so its lines carry the span of the code that
  spawned it, which is how `#[traced_test]` attributes them to a test.
- New async, WebSocket, harness, persistence, approval, command/tool, or cross-thread lifecycle
  paths need useful observability at their boundaries. Prefer structured logs with stable fields
  such as `project_id`, `thread_id`, `turn_id`, `action`, `method`, `command_id`, `tool_call_id`,
  and the underlying error source when available.
- Do not silently drop, coalesce, synthesize, or recover from protocol events without logging enough
  context to diagnose why. Expected user/client failures should generally be `debug` or `warn`;
  server invariants, data corruption, lost events, foreign-thread events, and unexpected harness
  failures should be `warn` or `error`.
- When adding a recovery path, timeout, idempotent close, deduplication rule, fallback completion,
  or lifecycle cleanup, add focused tests for the failure path and make sure logs or browser-visible
  errors explain what happened.
- Web UI layout must never widen the page past a phone screen. In `app.css`, a flexible grid track
  states its minimum: `minmax(0,1fr)` (or another deliberate floor such as `minmax(360px,1fr)`),
  never a bare `1fr`, which cannot shrink below its widest item's min-content width. A flex or grid
  item that holds `white-space:nowrap` / ellipsized text gets `min-width:0`. A static test in
  `crates/giskard-server/tests/ui.rs` rejects bare `fr` tracks, and
  `tests/e2e/tests/mobile-overflow.spec.ts` checks that no transcript row runs past the right edge
  at phone width in every appearance. When you add a row kind or a new direct child of `.msg`, add
  it to that spec.
