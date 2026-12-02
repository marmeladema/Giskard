# Giskard

[![CI](https://github.com/marmeladema/Giskard/actions/workflows/ci.yml/badge.svg)](https://github.com/marmeladema/Giskard/actions/workflows/ci.yml)

**Giskard is a self-hosted web UI for agentic coding CLIs.** It runs on your own machine — no cloud,
no account — managing projects and durable conversation threads, streaming the agent's work to your
browser in real time, and visualizing file diffs, referenced source, and token usage.

It ships as a **single self-contained Rust binary**: the whole UI is compiled in, with no npm/Node
and no separate assets to build or serve. Drop it on a machine, point it at a data directory, and run.

> The authoritative design document is [`specs/giskard-specification.md`](specs/giskard-specification.md).
> This README is the practical setup/usage guide and must be kept in sync with the code (see
> [AGENTS.md](AGENTS.md)).

---

## Screenshots

The browser UI in its default **Professional (IDE)** theme: a sidebar of projects and durable
threads on the left, the agent's live-streaming transcript in the center, and a composer with
per-turn mode/model controls and context-usage tracking. The layout collapses to a single column
with a slide-in drawer on mobile.

**Desktop**

<img src="docs/screenshots/ide-desktop.png" alt="Giskard IDE theme on desktop — projects sidebar, streaming transcript, and composer" width="820" />

**Mobile**

<img src="docs/screenshots/ide-mobile.png" alt="Giskard IDE theme on mobile — single column with the thread transcript and composer" width="300" />

These are generated from the real UI (no host Node/npm needed) with `tests/e2e/screenshots.sh` — see
[§Development](#development).

---

## Supported harnesses

The agent harness is a replaceable component behind a neutral `AgentHarness` trait:

- **[Codex CLI](https://github.com/openai/codex) — supported, and the default.** Giskard drives
  Codex over its `app-server` JSON-RPC protocol. A working, authenticated Codex CLI must be installed
  on the machine for a Codex declaration (see [Prerequisites](#prerequisites)); without it you can
  create projects, but turns fail. Giskard manages a harness *instance* per project and declaration; whether that is one
  process or one per thread is the adapter's concern. Several Codex declarations (different
  binaries, profiles, or `CODEX_HOME`s) can run side by side, chosen per thread from the model
  picker; see [Configuration](#configuration).
- **[Claude Code](https://docs.anthropic.com/en/docs/claude-code) — supported.** Giskard drives the
  `claude` CLI over `claude -p` stream-json, one `claude` process per open thread. Declare it as a
  `[harnesses.<name>]` of kind `claude-code` (see [Configuration](#configuration)); its catalog
  appears under its own group in the model picker, beside any Codex declaration, and is chosen per
  thread. A working, logged-in Claude Code CLI must be installed (see
  [Prerequisites](#prerequisites)). Delegations appear as linked sub-agent threads, read-only and
  never resumable (see [Sub-agent threads](docs/subagents.md)). A thread's process idle for
  `idle_shutdown_secs` is stopped and resumed on the thread's next message, without the thread
  noticing. Structured diffs are not there yet; see the
  [adapter README](crates/giskard-harness-claude/README.md) for what the adapter does today.

---

## Prerequisites

- **Rust** — edition 2024, MSRV **1.89+** (`rustup` recommended).
- **Codex CLI** **0.136.0** or later, already installed and authenticated on the machine (an older
  Codex, or one whose version Giskard cannot read, is refused when it starts). Giskard does **not**
  manage Codex's credentials — it inherits `~/.codex` (ChatGPT login or an API key / custom
  provider) when it spawns the app-server. If Codex isn't configured, turns will fail with an
  "unauthenticated" message. See [§12.2 of the spec](specs/giskard-specification.md).
- **Claude Code** (only for a `claude-code` declaration), installed and logged in: run `claude` once
  and log in interactively, or export a `claude setup-token` token as `CLAUDE_CODE_OAUTH_TOKEN`.
  Never put `ANTHROPIC_API_KEY` in Giskard's environment unless API billing is what you want: it
  moves a subscriber to API billing, and Giskard can only warn about it (through the CLI's
  `apiKeySource` notice), not unset an inherited variable. `full_access` needs the server to run as
  an ordinary user: the CLI refuses `bypassPermissions` as root, and Giskard then refuses
  `full_access` turns quoting the CLI's sentence. Each open thread costs one `claude` process of
  roughly 440–530 MB RSS, and one idle for `idle_shutdown_secs` (default 10 minutes) is stopped
  and resumed on the next message.

Giskard runs one harness instance per project and harness declaration, which for Codex is one
`codex app-server` process, and for Claude Code one `claude` process per open thread; each project
is bound to a filesystem directory that becomes the agent's sandbox/workspace.

---

## Installation

The repository root is a virtual Cargo workspace, so `cargo install --path .` is not valid. Install
the two binaries from their package manifests instead:

```bash
cargo install --locked --path crates/giskard-server
cargo install --locked --path crates/giskard-admin
```

Cargo installs binaries into `~/.cargo/bin` by default; make sure that directory is on `PATH`.
`giskard-server` serves the browser app, while `giskard-admin` manages passwords and stored data.

If you prefer not to install, run the same binaries from the checkout with `cargo run` as shown in
the quick start below.

---

## Quick start

With the installed binaries:

```bash
# 1. Choose a data directory (holds config, projects, threads, token ledgers).
#    Defaults to ~/.local/share/giskard; override with GISKARD_DATA_DIR.
export GISKARD_DATA_DIR="$HOME/.local/share/giskard"
mkdir -p "$GISKARD_DATA_DIR"

# 2. Set the app password (prints an Argon2 hash to paste into config.toml).
giskard-admin set-password

# 3. Create the config from the annotated example and edit it (paste the hash;
#    keep secure_cookies = false for plain-HTTP localhost).
cp config.example.toml "$GISKARD_DATA_DIR/config.toml"
$EDITOR "$GISKARD_DATA_DIR/config.toml"

# 4. Run the server.
giskard-server
```

From the checkout without installing, use the package binaries explicitly:

```bash
cargo run -p giskard-admin -- set-password
cargo run --release -p giskard-server
```

Then open **http://127.0.0.1:8787**, log in, and:

1. **+** next to *Projects* → name it and give an **absolute directory path** that exists on the
   server machine (the agent's workspace).
2. **+** on the project → draft a new thread. No harness thread is created until the first message
   is sent, so choose the **Plan/Build** mode, **permission preset**, and **model** first if needed.
   A draft on a Git project also picks its **Git checkout** from the dropdown on the **Git status
   row** above the composer: shared with the project, or a **Git worktree** of its own, so its file
   changes never touch the project's checkout. Choosing a worktree while the project has uncommitted
   work prints how much of it stays behind. The choice is
   available only on the draft — the workspace is fixed once the thread exists. Isolation changes where the thread works, not what it
   is allowed to do: its permission preset still applies unchanged. See
   [Per-thread Git worktrees](docs/git-worktrees.md) for what does and does not come across, branch
   naming, and what deleting an isolated thread destroys. A repository can list ignored local files,
   such as `.env`, in a `.worktreeinclude` to have them copied in.
3. Type in the composer (Enter to send). The composer grows as you type, up to about 30% of the
   screen, and scrolls beyond that — long prompts stay readable while you write them. Use the
   attachment button, drop files onto the composer, or paste files and screenshots into the
   focused composer
   to include images, PDFs, or other files with the message. A message accepts up to eight files
   and 25 MiB total. The first send creates the harness thread with the selected
   provider/model and starts the turn. While an ordinary turn is running, type text to reveal
   **Send** beside **Stop** and append that message to the same turn (on a Claude Code thread it
   lands at the next tool call, or, if the turn finishes first, runs as the next turn); an empty
   composer keeps the single Stop control. Active-turn steering is text-only, so attachments become available again
   after the turn completes. Existing threads show the **Tasks** menu for running
   commands/tools, **Sub-agents** monitor, **MCP** status menu, and **Context** usage button;
   scrolling the transcript to the top lazy-loads older history, and the earlier items of a long turn. Completed command rows carry only
   a bounded preview; opening one fetches its retained output and resolves path links by command
   identity, without uploading that potentially large output from the browser. A command that
   finishes after its turn has ended is recorded with that turn, so it still reads as finished
   after a reload. Reasoning notes are collapsible: a note stays open while it is the newest row —
   so the live turn's thinking is readable — and folds to a one-line summary as soon as the next
   row arrives. The summary line reopens it, and a note you opened yourself stays open. Long
   completed notes initially arrive as a line-bounded first kilobyte; opening one fetches the rest,
   and copying always yields the whole note. When the project's workspace is a
   Git repository, a one-line **Git status** sits just above the composer — branch, ahead/behind,
   changed-file count and total diffstat — and expands in place into the changed files, each
   opening its diff. It refreshes as the agent changes the tree, so it stays current during a turn.
   For a thread isolated in a worktree, the row reports that worktree rather than the project's
   checkout.
4. Linked child threads appear in the **Sub-agents** monitor and can be opened from their activity
   rows; their header **Parent** button returns to the owning thread. See
   [Sub-agent threads](docs/subagents.md) for spawning protocols, read-only event ownership,
   prompts, approvals, and deletion behavior. Deleting a thread deletes its sub-agents with it, in
   the background: the row stays in the sidebar with a progress bar until they are all gone, and
   can be cancelled or, if it stops early, retried.

The header context value is a context-window indicator, not a billing total. It updates during a
turn from Codex's latest reported input tokens, which are the best available proxy for "how full is
the active conversation?" Clicking **Context** opens a card with both the current context footprint
and cumulative input/output/total tokens. Those cumulative totals can legitimately exceed the
model's context window over a long thread.

> **Common gotcha:** with `secure_cookies = true` over plain HTTP, the browser drops the session
> cookie — login appears to succeed but nothing loads. Use `false` for local HTTP; set `true` only
> behind HTTPS/TLS (e.g. an Nginx terminator).

---

## Logging

`giskard-server` always logs to the server process output using Rust's standard `RUST_LOG` filter
syntax. When `RUST_LOG` is unset, the server defaults to:

```bash
giskard=info,tower_http=info
```

For normal debugging, start the server with Giskard logs at `debug`:

```bash
RUST_LOG=giskard=debug,tower_http=info giskard-server
```

From a checkout:

```bash
RUST_LOG=giskard=debug,tower_http=info \
  cargo run --release -p giskard-server
```

For verbose turn-lifecycle, Codex harness, and HTTP request diagnostics, use `trace` selectively:

```bash
RUST_LOG=giskard=trace,giskard_harness_codex=trace,giskard_harness_claude=trace,tower_http=debug \
  giskard-server
```

If the output is too noisy, scope logging to the area being diagnosed. For example, this focuses on
thread turn ownership and Codex harness events while keeping the rest of Giskard at `info`:

```bash
RUST_LOG=giskard_server::registry=trace,giskard_harness_codex=trace,giskard_harness_claude=trace,\
giskard=info,tower_http=info giskard-server
```

Use `debug` first for most issues. `trace` can be very verbose, but it is useful when diagnosing
stuck turns, harness protocol failures, WebSocket forwarding, or command/tool lifecycle bugs.

An optional daily file sink can retain the same filtered events alongside the console. A dedicated
writer thread consumes a bounded queue; if that queue fills, the thread emitting a log waits rather
than dropping the record. Broad `trace` filters can therefore delay request and event processing
when file storage is slow; prefer the narrow, component-scoped filters shown above:

```toml
[logging.file]
enabled = true
path = "logs/giskard-server.log"
```

A relative `path` is resolved from `GISKARD_DATA_DIR`; an absolute path is used as written. Normal
filesystem path semantics apply, so relative paths containing `..` may resolve outside the data
directory. The file name is a rolling prefix, so the example produces
`logs/giskard-server.log.YYYY-MM-DD` with UTC day boundaries. Giskard does not prune old daily log
files; use an external retention mechanism if they should expire. File output has no ANSI escapes.
Missing or invalid config and file-sink setup failures are printed directly to stderr because no
configured sink exists yet. After config and the sink load, all startup and runtime tracing goes to
both outputs. Logs can contain commands, filesystem paths, and provider errors, so protect the
destination appropriately.

SIGINT and SIGTERM trigger bounded graceful shutdown: HTTP traffic drains first, then every active
project harness closes its Codex transport, registry background tasks finish their final
persistence, and queued token-ledger updates flush before the file logger does. A second signal
cancels that sequence and forces termination after a short, bounded file-log flush. The
deterministic replay server follows the same shutdown sequence.

For browser-side issues, open Settings → **Browser diagnostics** in the Giskard UI. The panel keeps
a bounded local buffer of recent WebSocket status changes, notification lifecycle events, approval
routing decisions, and visibility/focus state. Use **Copy** from that panel when reporting a
browser-only problem; **Test notification** verifies the browser/OS notification path without
waiting for an approval request.

---

## Configuration

Config lives at `${GISKARD_DATA_DIR:-~/.local/share/giskard}/config.toml`. A fully annotated,
copy-pasteable template is in [`config.example.toml`](config.example.toml). Every section is
optional and falls back to the defaults below, but the `config.toml` file itself must exist:
`giskard-server` refuses to start when it is missing, unreadable, or invalid so a mis-pointed
service does not silently run with an empty provider list.

| Section | Key | Default | Purpose |
|---------|-----|---------|---------|
| `[server]` | `bind` | `127.0.0.1:8787` | HTTP/WS listen address. |
| | `secure_cookies` | `true` | `Secure` flag on the session cookie. **Set `false` for plain-HTTP local dev.** |
| `[logging.file]` | `enabled` | `false` | Write the console-filtered events to daily rolling files as well. |
| | `path` | `logs/giskard-server.log` | Absolute rolling filename prefix, or one relative to `GISKARD_DATA_DIR`. |
| `[disk_usage]` | `enabled` | `true` | Monitor available capacity on the data-directory filesystem. |
| | `check_interval_seconds` | `60` | Sampling interval in seconds; must be positive and fit a monotonic deadline. |
| | `min_available_gib` | `10` | Warn below this available capacity, in GiB (1,073,741,824 bytes); must be positive and fit in `u64` bytes. |
| `[disk_usage.paths."<path>"]` | `min_available_gib` | inherited | Extra absolute paths to monitor independently, keyed by path, each with an optional threshold; an empty table inherits the global one. |
| `[auth]` | `password_hash` | — | Argon2 hash of the shared password (or env `GISKARD_PASSWORD_HASH`). Generate with `giskard-admin set-password`. |
| | `session_days` | `30` | Session lifetime, sliding: requests in the second half of the window re-issue the cookie for a full window. |
| `[browse]` | `roots` | `[]` (whole FS) | Confine the filesystem picker **and project creation** to these absolute subtrees (see [Security](#security)). |
| `[plan]` | `default_dir` / `filename_template` | `docs` / `plan-{slug}-{ts}.md` | Where "Save plan to project" writes. |
| `[tokens]` | `cost_estimation` | `false` | Show an estimated € cost from `[tokens.rates."provider/model"]`. |
| `[viz]` | `max_highlight_size` | `10485760` (10 MiB) | Files larger than this aren't syntax-highlighted. |
| `[history]` | `initial` / `page` | `5` / `5` | Turns fetched on open (topped up client-side to ~2 screens) / per scroll-up page. |
| | `turn_items` | `100` | Newest items of a running turn sent when a browser (re)connects; older settled items load on scroll-up or from the "Load earlier items" row, this many per page. Items still running or waiting on you are always sent. |
| `[retention]` | `max_command_output_bytes` | `134217728` (128 MiB) | Maximum durable completed-command output. Must be at least `32768` (32 KiB); larger output retains a UTF-8-safe head and tail. |
| `[harnesses.<name>]` | `kind` | — | **Optional.** A named harness declaration; the whole table defaults to one harness named `codex` of kind `codex`. `kind` is the adapter: `codex` or `claude-code`. Required, except on a declaration named after its kind (`[harnesses.codex]`, `[harnesses.claude-code]`), where it defaults to that name. |
| | `default` | first declared | At most one declaration may be `true`; new projects use it when no harness is chosen, and a project's declaration is what a new thread preselects. |
| | `command` | `codex` or `claude` on `PATH`, by kind | Program to spawn. A bare name is resolved on Giskard's own `PATH`, not a `PATH` set in `env`, so use an absolute path for a binary that is not on Giskard's `PATH`; otherwise the one on Giskard's `PATH` runs instead, silently. |
| | `args` | `[]` | Extra arguments, appended after `app-server --listen stdio://` (Codex) or after the stream-json protocol flags (Claude Code). |
| | `env` | `{}` | `[harnesses.<name>.env]`: variables applied over Giskard's environment for the instance's processes and for discovery on its behalf. Values are templates rendered per project (see [Harness environment templates](#harness-environment-templates)). Values are never logged. |
| | `profile` | Codex's own | **Codex only.** Passed as `-c profile=<name>`. Any other Codex key is a startup error. |
| | `idle_shutdown_secs` | `600` | **Claude Code only.** Seconds a thread's `claude` process may sit idle (no turn, no pending approval or question, no running sub-agent or background command) before it is stopped; the thread stays open and its next message resumes the session. `0` keeps every process until its thread is archived, deleted or the server stops. Any other kind-specific key is a startup error. |
| `[providers.<id>]` | `model_listing`, `[[providers.<id>.models]]` | — | **Optional.** Models are found without it: every provider Codex has a `base_url` for is discovered from `GET {base_url}/models` with the key Codex holds for it, and the provider Codex routes to also contributes its `model/list` catalog. A built-in Codex has no endpoint for and does not route to — `ollama` or `lmstudio` when you use neither — has nothing to contribute and is not offered; declare models for it if you want it in the picker. Declare a provider only to turn discovery off (`model_listing = false`), to add models by hand for an endpoint with no `/models` route, to override metadata, or to pin picker order — declared providers come first in the order written, the rest by id. Keyed by routing id, the same way Codex keys `[model_providers.<id>]`; the id must name a provider Codex knows (see below). |

Disk usage monitoring is enabled for existing configurations without any edits. It checks at
startup and every 60 seconds by default, measuring the capacity available to an ordinary user
(`df`'s *Avail*) rather than scanning directory sizes. The result is served by `GET /api/status`
(with the UI version), which the browser polls on the same interval from login onward, so the
warning shows with no thread open. To cover another drive, add an entry:

```toml
[disk_usage.paths."/mnt/builds"]
min_available_gib = 30
```

Each configured path is checked independently, even when paths share a filesystem. The global
threshold applies to the data directory; a `paths` entry uses its own threshold or inherits the
global value when omitted (`[disk_usage.paths."/mnt/scratch"]` with nothing under it). A path
declared twice, or an unknown key under `[disk_usage]` or a path table, is a startup error. Thresholds are read at startup. Low space produces a persistent app-wide
banner and server log; recovery clears it, on the next poll, after available capacity reaches the
threshold plus 1 GiB.
Failed checks remain visible and do not clear an existing warning. A check taking more than 10
seconds is reported as unavailable, with any previous reading marked stale, while other paths
continue updating. Only one check per path can be outstanding; a blocked check never causes
replacement workers to accumulate or delay server shutdown. Missing paths are reported as
unavailable rather than falling back to their parent filesystem. Monitoring does not start a
harness, discover project or harness paths, block work, or delete files. Configure other drives
explicitly; filesystem capacity does not fully represent per-user/directory quotas or independently
limited subvolumes. Set `[disk_usage].enabled = false` to disable it.

Harness declarations are read once at startup and validated before the server listens: a blank name
(`[harnesses.""]`), an unknown `kind`, two `default = true` entries, a blank `command` or `profile`,
an invalid `env` variable name or template, or an unrecognised Codex key refuses startup with a
message naming the `[harnesses.<name>]` key. A declaration's name is durable — each project stores
the name it was created on as its default, and each thread stores the name it runs on — so the
new-project dialog offers a choice only when more than one is declared, and renaming or removing a
declaration leaves the threads on it read-only (with the missing name and `[harnesses]` in the
warning) until it is declared again, while threads on other declarations keep working. Declaring the
table switches off the synthesized `codex`; projects and threads created before you declared it are
stamped `codex`, so keep a declaration named `codex` for them. A declaration named after its kind
(`codex` or `claude-code`) may omit `kind`, so changing only the built-in Codex's environment takes
nothing more than its `env` table:

```toml
[harnesses.codex.env]
CODEX_HOME = "{project_dir}/.codex"
```

Any other declaration without a `kind` refuses startup. Leaving out `kind` does not bring back the
synthesized `codex`: `[harnesses.claude-code]` alone is a Claude Code only setup, with no Codex
harness.

### Harness environment templates

`[harnesses.<name>.env]` values are templates. Each project gets its own instance of a declaration,
and the templates are rendered once for it when it starts (on the first thread opened after a
server start), so every thread of one project sees the same values:

| Placeholder | Value |
|---|---|
| `{project_id}` | The project's id |
| `{project_name}` | The project's display name |
| `{project_dir}` | The project's directory |
| `{harness_name}` | The declaration's name |
| `{data_dir}` | Giskard's data directory (`GISKARD_DATA_DIR`) |
| `{env:NAME}` | `NAME` as the harness will see it: a variable defined above it in the same table, else Giskard's own environment |

```toml
[harnesses.claude.env]
TOOLS = "{project_dir}/.tools"
PATH = "{env:TOOLS}/bin:{env:PATH}"
PROJECT_CACHE = "{data_dir}/cache/{project_id}"
```

Variables are rendered top to bottom, as a shell would run `export` lines: `{env:NAME}` is
`NAME` as it stands at that line. `PATH` above reads `TOOLS` from the line before. A variable's
own name, or one defined further down, still has Giskard's value at that point. That is how
`PATH` extends Giskard's `PATH`, and how a value can be saved before it is replaced:

```toml
ORIG_HOME = "{env:HOME}"     # Giskard's HOME
HOME = "/sandbox/home"
CONFIG = "{env:HOME}/.config" # /sandbox/home/.config
```

A skipped variable (see below) does not count as defined: a later `{env:NAME}` reads it as if its
line were not there.

`{{` and `}}` are literal braces; any other brace pair that is not a placeholder refuses startup.
Templates are parsed as `config.toml` loads, so the error is a config error that points at the
`[harnesses.<name>.env]` table and names the variable and, when it looks like a placeholder, the
placeholder, but not the value. A variable whose template names an unset `{env:NAME}`, or one whose
value is not valid UTF-8, is skipped: the declaration does not set it (it is never set to an empty
string). The server logs a warning naming the variable and placeholder, and creating, opening or
resuming a thread on that instance shows the same warning as a toast, with no turn needed, e.g.
"Environment variable HOME from [harnesses.claude.env] in config.toml is skipped: {env:MISSING} has
no value."

Where the variables reach depends on the kind:

- **Claude Code** sets them on each thread's `claude` process; the commands it runs (the Bash tool,
  hooks) inherit them.
- **Codex** sets them on the project's single app-server process. The commands the agent runs
  inherit them through Codex's `shell_environment_policy`: `inherit = "core"` or `"none"`, an
  `exclude` pattern, or an `include_only` list that does not name a variable drops it from the
  command's environment, so keep the ones commands need out of those filters in Codex's own
  config.toml. Codex starts a stdio MCP server with a small fixed set of variables plus those its
  `[mcp_servers.<id>]` entry names in `env_vars` or `env`; name a variable there for an MCP server
  to see it.

**Claude Code.** A `claude-code` declaration takes the neutral keys above and
`idle_shutdown_secs`:

```toml
[harnesses.codex]
default = true

[harnesses.claude]
kind = "claude-code"
idle_shutdown_secs = 600
[harnesses.claude.env]
CLAUDE_CONFIG_DIR = "/home/you/.claude"
```

The adapter passes some flags on its own: `--setting-sources user`, so only the user's
`~/.claude/settings.json` applies and a checkout's `.claude/` settings do not;
`--permission-prompt-tool stdio`, so approvals reach the browser; and `--disallowedTools
EnterPlanMode ExitPlanMode`, since Giskard chooses Plan or Build per turn. Two declarations with
different `CLAUDE_CONFIG_DIR` values in `env` are two independent installs (login, settings and
transcripts). The catalog is the CLI's own model list; a model shows a conservative context window
until its first turn reports the real one.

Provider config governs the **picker** and optional `/v1/models` discovery only — Codex itself
reads `~/.codex/config.toml` for real provider/auth, so any model you select must be one Codex can
actually reach.

Because Codex already owns that file, Giskard does not ask you to restate any of it. A provider's
display name, `base_url`, request headers, and where its key comes from are read back from Codex,
so a
`[providers.<id>]` table declares only whether to run discovery and which models to offer — the id
is the table key, quoted if it is not a bare TOML key (`[providers."openrouter.ai"]`, since the
unquoted form would read as a provider `openrouter` with a sub-table). Keys Giskard does not
recognise are rejected rather than ignored. The id must match a provider Codex knows: a built-in
(`openai`, `amazon-bedrock`, `amazon-bedrock-runtime`, `ollama`, `lmstudio`) or one of your own
`[model_providers.<id>]` tables.
Giskard checks this when it composes a project's model list and shows a warning naming any id the
harness has never heard of; its models are left out of that harness's picker group, since they
cannot be routed until you add the provider there. The Claude Code adapter reports one provider,
`anthropic`, and needs no `[providers.anthropic]` entry: its models come from the CLI's catalog
(declare one only for `[[models]]` overrides or `model_listing = false`).

Discovery authenticates the way Codex does. A provider with `env_key` has its key read from that
environment variable; one with `[model_providers.<id>.auth]` has its command run and the stdout
sent as the bearer token, recomputed each time rather than cached. Variables, including those
named by `env_http_headers` and those an auth command inherits, resolve through the project
harness's `[harnesses.<name>.env]` first and Giskard's own environment second, so discovery sees
what that instance's Codex sees. A key set inline as
`experimental_bearer_token` is deliberately not read — discovery against such a provider needs
`env_key` or `auth` instead.

Discovery also inherits Codex's `http_headers` and `env_http_headers`. Literal `http_headers`
values are sensitive and necessarily exist in Giskard's memory while it prepares the request, but
are never logged, persisted, or sent to the browser. Each `env_http_headers` entry names an
environment variable whose non-empty value overrides a literal header with the same name
case-insensitively; an unset or blank variable leaves the literal fallback intact. Invalid header
names or values are skipped with a warning that names the provider and header, never the value.
Case-insensitive duplicate names within either header table are all skipped rather than choosing
one nondeterministically; this does not prevent an environment header overriding a literal one.
Bearer authentication is applied last, so `env_key` or `auth` wins if custom headers also set
`Authorization`.

Discovery reads both shapes the endpoint may answer with — the OpenAI-compatible
`{"data": [...]}` and the richer catalog (`{"models": [...]}`) a provider serves to a caller that
identifies itself — and combines them per model, the catalog winning field by field. Asking for the
catalog does not guarantee one, and a provider may return both at once. A provider serving the
richer shape needs **no** `[[providers.<id>.models]]` entries at all: it supplies the context
windows, display names, and reasoning levels you would otherwise have to declare, including the
context window Codex cannot report over its own protocol.

To ask for it, Giskard identifies itself the way Codex does, sending `client_version` with the
version Codex would send — the `MAJOR.MINOR.PATCH` of the running app-server, read from its
handshake and reduced the way Codex reduces it (`1.2.3-alpha.4` → `1.2.3`). A Codex whose version
cannot be read is refused at startup (see [Prerequisites](#prerequisites)), so the version is
always known.

Giskard has no model-name defaults table. Model metadata comes from three sources, in this order:

1. an explicit `[[providers.<id>.models]]` entry in `config.toml`, which always wins;
2. the **provider's** `/models` response, for a model that entry did not describe;
3. **Codex's own catalog** (`model/list`), which fills what is still missing — display names and
   effort levels only; it has no context window to give.

The last two are different things and are not interchangeable. Codex's catalog is keyed by model id
and carries no provider, so it can only ever say what *some* model of that name supports — it fills
gaps rather than overriding what a specific provider advertised about its own model, and it has no
context window to offer at all. Anything still unknown falls back to a conservative 128k window with
the effort selector hidden.

Discovery and Codex's catalog both need a running project harness, so they apply to a project's
picker. Creating a project therefore does not ask you to pick a model: there is no harness yet, so
any list offered would be missing exactly the models discovery would have found. A project stores
no default model either — the model a new thread starts on is read from the project's current
picker list each time (Codex's default model when it marks one, otherwise the first entry), so it
follows your provider and Codex configuration instead of remembering a choice that quietly stops
matching it.

With more than one `[harnesses.<name>]` declared, a new thread's picker lists the models of every
declaration, grouped by harness; picking a model picks its harness, and the thread is created on
that declaration's instance. A thread's harness is fixed at creation like its provider, so an
existing thread's picker, MCP menu, and compaction control address only its own instance, and
opening it never starts another declaration's harness process. With a single declaration the picker is
not grouped.

Models with `supports_reasoning_effort = true` expose a thread-header **Effort** selector next to
the model picker. Choose `Default` to omit the effort parameter, or select one of the exact effort
levels advertised for that model — by the provider's own catalog where it lists them, otherwise by
Codex's. Effort values are model-defined strings; familiar models
commonly offer `minimal`, `low`, `medium`, `high`, or `xhigh`, while other values are passed through
unchanged. Reloading the picker refreshes provider discovery and harness metadata; non-fatal
failures are shown as warnings while the usable portion of the model list remains available.

When a harness reports the effective context window used for a turn, that runtime value replaces
the initial descriptor value and is retained per `(provider, model)` across reloads and model
switches. Codex supplies this through
`thread/tokenUsage/updated.tokenUsage.modelContextWindow`; its value may be lower than a model's
raw advertised maximum because Codex reserves context headroom.

---

## Security

Read this section before exposing an instance beyond `localhost`. Full details in
[§12 of the spec](specs/giskard-specification.md).

**Threat model in one sentence:** an authenticated client can drive a coding agent (i.e. execute
code) and read/write files inside project workspaces with the server user's privileges — so the
shared password is guarding host access, not just a dashboard. Prefer keeping Giskard on a
private network (VPN/WireGuard/Tailscale). If you do expose it publicly, always front it with a
TLS-terminating reverse proxy, keep `bind` on `127.0.0.1`, set `secure_cookies = true`, and use a
long random password.

What the server enforces itself:

- **Password storage & verification.** The password is only ever stored as an Argon2id hash
  (config or `GISKARD_PASSWORD_HASH`); verification is constant-time.
- **Login throttling.** After a handful of consecutive failures, `/api/login` locks out with
  exponentially increasing windows (up to 15 minutes) and answers `429` + `Retry-After`. The
  check runs *before* the (memory-hard) Argon2 verification, so a password-guessing flood can't
  be used to burn CPU/RAM either. Failed attempts are logged as `login failed: invalid password`
  with the client's `X-Forwarded-For` — a stable line you can point fail2ban at when running
  behind a trusted proxy. The counter is in-memory; restarting the server clears it.
- **Sessions.** The session cookie is an HMAC-signed, stateless token (`HttpOnly`,
  `SameSite=Strict`, `Secure` when `secure_cookies = true`) with a sliding `session_days`
  lifetime. Because it's stateless, **logout only clears the browser cookie** — to actually
  invalidate outstanding sessions (lost laptop, leaked token), run `giskard-admin
  revoke-sessions` and restart the server. Changing the password does *not* invalidate existing
  sessions; rotating the key does.
- **WebSocket tickets.** `GET /api/ws-ticket` mints a 60-second token for the WS upgrade.
  Tickets are cryptographically domain-separated from session cookies: a ticket that leaks via a
  URL (e.g. proxy access logs record `/api/ws?ticket=...`) cannot be replayed as a session
  cookie, and vice versa.
- **Response hardening.** Every response carries a strict `Content-Security-Policy`
  (`script-src 'self'` — the UI has no inline script, so even an HTML-injection bug cannot
  escalate to script execution), `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY` /
  `frame-ancestors 'none'`, `Referrer-Policy: no-referrer`, and same-origin COOP/CORP.
- **Workspace confinement.** File reads (`highlight`/`raw`/`image`), plan writes, and the browse picker
  are confined to each project's workspace root with symlink-resolving canonicalization. File reads
  also name the thread they are read for, and one that does not resolve within the project is
  refused rather than answered from elsewhere. When
  `[browse] roots` is set, it also constrains **project creation** — without it, an
  authenticated client can create a project rooted anywhere the server user can read. Set
  `roots` to your development directories on any exposed instance.
- **CSRF.** `SameSite=Strict` cookies plus a same-origin-only API surface (no CORS layer) block
  cross-site request forgery and cross-site WebSocket hijacking in current browsers.

Upgrade note: the session-token format changed when ticket/cookie domain separation was
introduced — everyone is logged out once after upgrading across that change.

---

## Storage layout

Flat files under the data directory (human-readable; inspect with `cat`/`jq`):

```
$GISKARD_DATA_DIR/
├── config.toml                  # this config
├── .giskard.lock                # advisory lock: one Giskard process per data directory
├── session.key                  # 32-byte local key for signed browser sessions
├── logs/                        # optional daily server logs when file logging is enabled
├── projects.json                # project index (id, name, dir, created_at, order)
├── projects/<project_id>/
│   ├── project.json             # workspace root, harness declaration name
│   ├── threads/<thread_id>/
│   │   ├── thread.json           # thread metadata, harness declaration, permission preset, token cache
│   │   ├── history.jsonl         # turn index — a header line, then one bounded record per turn
│   │   ├── live.jsonl            # the in-flight turn's payload, renamed into turns/ when it ends
│   │   ├── turns/<turn_id>.jsonl # that turn's prompt, items and diffs — written atomically
│   │   └── legacy/               # pre-migration originals, retained until you prune them
│   ├── worktrees/<thread_id>/    # Git worktree for a thread started isolated (docs/git-worktrees.md)
│   └── tokens.json               # per-project token ledger (total, by_day, by_model, unattributed)
└── tokens-global.json            # cross-project token ledger
```

Thread **history** is split by how the two halves grow. `history.jsonl` is the index: one record per
turn, holding only bounded fields (ids, model, status, usage, timestamps, a capped prompt preview,
attachment descriptors) — so it stays small no matter what the agent did, and it is appended to.
`turns/<turn_id>.jsonl` holds the unbounded half — the full prompt, the full status message, the
items, and the full captured diffs — and is written at commit with an atomic
temp-file+fsync+rename, so the file a commit produces is complete or absent rather than torn.
Afterwards it is only ever extended: a command or tool that finishes after its turn ended appends
one record for the settled item to that turn's payload, and nothing to the index. Reading a payload
is correspondingly best-effort — a record that cannot be read is skipped and counted rather than
failing the whole turn, and the transcript says so under that turn. A turn commits payload first, index last: a crash between them leaves a file no
record references, which every read path simply cannot see.

While a turn runs, its prompt, completed items and latest usage accumulate in `live.jsonl`, and
finishing the turn renames that file into `turns/`. So once the harness has started the turn, a
process crash, OOM or `kill -9` no longer loses it: the thread shows it as interrupted, with every
item that had completed, and opening the thread commits it to history. (A crash before
the turn's first event still loses it, and a host crash or power loss can lose its most recent
items, since appends are not fsynced.) A turn that completes but cannot be saved stays in
`live.jsonl` as well, and is recovered the same way after a restart. If a crashed turn ever
cannot be committed, a turn you send is refused rather than started, and a turn the harness starts
on its own blocks the thread instead; `giskard-admin validate` lists the file either way. `thread.json` is small metadata + token
aggregates that can be rebuilt from the index alone.

Native threads whose relationship has not arrived yet are retained as hidden, read-only `orphan`
records with one final Giskard ID; they are not sidebar threads and cannot be adopted as primaries.
Once authoritative parent evidence arrives, the same record becomes a read-only sub-agent. If the
harness has not reported a model or mode, metadata and turn rows store the reserved `"unknown"`
sentinel rather than inventing a default; usage still contributes to totals through the token
ledger's `unattributed` bucket.

Each file states its own format: `history.jsonl`'s header line carries the layout version (written
once, when the thread is created) and each payload file carries its own, so one unreadable turn fails alone
while the index and every other turn stay readable.

**Upgrading.** Threads written by an earlier version — a flat `threads/<thread_id>.json` beside a
`threads/<thread_id>.jsonl` — have to be migrated to the directory above before the server will open
them. They are still listed, and can be renamed, archived or deleted, but opening one is refused
with a message saying what to run, and the server logs how many there are when it starts. Stop the
server, run `giskard-admin migrate-storage`, then start it again. Migration stages the rebuild,
verifies it before committing, and never deletes: the originals are moved to `legacy/`.
`giskard-admin prune-legacy` removes the retained originals once you trust the new layout.

---

## Admin CLI (`giskard-admin`)

```bash
giskard-admin <command>
```

From the checkout without installing, use
`cargo run -p giskard-admin -- <command>`.

**Stop the server before running a command that changes the store.** `giskard-admin` is a separate
binary, so the store's in-process locks order nothing between it and a running `giskard-server`.
Every mutating command therefore takes an advisory lock on the data directory
(`$GISKARD_DATA_DIR/.giskard.lock`) and refuses if the server — or another `giskard-admin` run —
holds it. `--dry-run` and the read-only commands take no lock and work either way; they warn that
what they print may already be stale. The same lock stops a second `giskard-server` from starting
against a data directory already in use.

The lock is **advisory and local**: it constrains Giskard's own binaries, not `rm -rf`, a backup
tool, or an editor, and it is not reliable over NFS. The kernel releases it when the holding process
dies, so a crash leaves nothing to clean up and the file is never deleted.

| Command | Description |
|---------|-------------|
| `set-password` | Prompt for a password and print its Argon2 hash. |
| `revoke-sessions` | Rotate the session signing key (`session.key`), invalidating **all** logged-in sessions. Restart `giskard-server` afterwards. |
| `list-projects` | List projects in the data dir. |
| `list-threads <project_id>` | List a project's threads, marking any that still need `migrate-storage`. |
| `dump-thread <project_id> <thread_id>` | Pretty-print a thread's metadata JSON. |
| `delete-thread <project_id> <thread_id>` | Delete a thread (metadata + history). |
| `delete-project <project_id>` | Delete a project and its threads. |
| `validate` | Parse every stored file and report corruption (history is checked line-by-line, an unreadable turn payload is reported per turn, and damage inside a readable one by its line or item). Torn lines left by a crash, live turn files, and threads that still need `migrate-storage` are listed without failing. |
| `migrate-storage [--dry-run]` | Migrate every thread still in the flat layout of an earlier version to the current one. The server refuses to open such a thread until this has run. Non-destructive — the originals are retained under `legacy/`. |
| `prune-legacy [--dry-run]` | Delete the retained pre-migration originals. **This destroys transcript history** — run it only once the new layout is trusted. |
| `sweep-orphan-payloads [--dry-run]` | Delete turn payload files that no history record references. Such files are invisible to every read path, so this only reclaims space. Skips (and exits non-zero for) any thread whose index is missing, references no turns, or would have more than a handful swept at once — a large sweep set is evidence of a truncated index beside recoverable payloads, not of orphaned commits. `--dry-run` reports those refusals too, and lists the files each one is about. |

---

## HTTP / WebSocket API

The browser (and any client) drives everything through a small REST surface plus one
multiplexed WebSocket; the full endpoint inventory and behavior notes live in
[`docs/api-endpoints.md`](docs/api-endpoints.md). Wire types are defined once in
`giskard-proto`; see [§13.6](specs/giskard-specification.md) for the message protocol. The embedded
browser UI is version-paired with the server rather than backward-compatible with other wire
versions. Persisted thread detail uses a typed, revisioned snapshot; catalog changes invalidate and
refetch the authoritative HTTP thread list.

---

## Architecture

Cargo workspace under `crates/`:

| Crate | Responsibility |
|-------|----------------|
| `giskard-core` | Harness-neutral domain types (no I/O). |
| `giskard-git-parser` | Parsers for `git` porcelain v2 and numstat output (no I/O). |
| `giskard-harness` | The `AgentHarness` trait + capabilities. |
| `giskard-harness-codex` | Codex CLI adapter (spawns/speaks to `codex app-server`). |
| `giskard-harness-claude` | Claude Code CLI adapter (one `claude` process per thread, spoken to over stream-json). |
| `giskard-harness-replay` | Deterministic replay harness for tests. |
| `giskard-persist` | Flat-file storage. |
| `giskard-admin` | The `giskard-admin` maintenance CLI, and the migration of threads from the flat layout of earlier versions. |
| `giskard-proto` | Shared client↔server wire types (path-mirrored `Wire*` types). |
| `giskard-server` | Axum backend: auth, WS hub, services, syntax highlighting, and the web UI. |
| `giskard-server-replay` | Deterministic, Codex-free server with a scripted harness, for the browser end-to-end tests. Never installed. |

**Frontend note:** the UI is a single self-contained page (hand-authored HTML/CSS/vanilla JS, no
npm/Node) served by `giskard-server` at `/`, with its stylesheet and script as separate same-origin
assets (`/app.css`, `/app.js`) so the Content-Security-Policy can forbid inline script. The favicon
is served as a same-origin SVG at `/favicon.svg`. This vanilla static UI is the supported frontend
for the foreseeable future — an earlier plan for a Dioxus/WASM client was dropped, and the crate that
would have held it (`giskard-ui`) has been removed.

---

## Development

```bash
cargo build --workspace
cargo test --workspace
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
```

Tests never call a real LLM: integration/e2e tests drive the application through the
`ReplayHarness`. See [AGENTS.md](AGENTS.md) for contributor conventions (error surfacing, panic
policy, failure-path test expectations) and the spec for the full design.

[GitHub Actions CI](.github/workflows/ci.yml) runs the same three gates on every push to `main` and
every pull request: `rustfmt` (`cargo fmt --all --check`), `clippy` (`cargo clippy --workspace
--all-targets --locked -- -D warnings`), and the full locked workspace suite (`cargo build
--workspace --locked` + `cargo test --workspace --locked`).

### Browser (Playwright) end-to-end tests

[`tests/e2e/`](tests/e2e/) holds Playwright tests that drive the real web UI in a headless browser —
login, projects/threads, live message streaming, and settings. The browser runs inside Docker, so no
Node/npm or browsers are needed on your host; the replay server is built on the host with cargo and
mounted into the container:

```bash
tests/e2e/run.sh                      # build the server and the image, run the whole suite
tests/e2e/run.sh tests/login.spec.ts  # a single spec; extra args pass through to `playwright test`

# Use another build of the replay server instead of the release build run.sh makes:
GISKARD_E2E_PREBUILT_BIN=target/debug/giskard-server-replay tests/e2e/run.sh
```

Before any test, the script checks that the binary runs in the Playwright image, whose Ubuntu release
may ship an older glibc than your host.

The tests run against `giskard-server-replay` (its own crate, `crates/giskard-server-replay`): a deterministic,
Codex-free build that serves the same UI/API, boots with a known password and a pre-seeded project,
and streams a fixed agent reply per turn via an in-process scripted harness. See
[`tests/e2e/README.md`](tests/e2e/README.md) for details and the without-Docker workflow. The
[E2E workflow](.github/workflows/e2e.yml) runs the same command in CI.

The README screenshots are produced by the same infrastructure — regenerate them after a UI change
with:

```bash
tests/e2e/screenshots.sh   # writes docs/screenshots/ide-{desktop,mobile}.png
```

A separate [security-audit workflow](.github/workflows/audit.yml) runs
[`cargo-deny`](https://embarkstudios.github.io/cargo-deny/) (advisories, bans, licenses, sources,
configured in [`deny.toml`](deny.toml)) on dependency-manifest changes, on pull requests, and on a
weekly schedule so newly disclosed advisories are caught even without a code change. Run it locally
with `cargo deny check`.

---

## License

MIT — see [LICENSE](LICENSE).
