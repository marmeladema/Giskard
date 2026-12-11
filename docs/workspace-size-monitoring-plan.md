# Workspace size monitoring — plan

Status: in progress; M1 to M4 are implemented. Date: 2026-12-11. Revised after two independent
reviews against the code, and redesigned to serve sizes through the thread list (see §11).

Show how much disk space each thread's workspace uses, so a full disk can be traced to the worktree
or checkout that filled it. Worktrees live under Giskard's data directory
(`<data_dir>/projects/<project_id>/worktrees/<thread_id>/`), out of sight. Today nothing reports
their size: `docs/git-worktrees.md` ("v1 limits") says "No disk cap … nothing watches the total".

This plan is report-only. It measures and displays; it never deletes, caps, or blocks anything.

## 1. Requirements agreed with the user

These came out of the design discussion and are fixed. A change to any of them goes back to the
user.

| # | Requirement |
|---|---|
| R1 | **Report and display only.** No cleanup actions (no "delete `target/`", no "remove worktree"). A *re-measure* request is not a cleanup action and is part of the design (§4.5). |
| R2 | **Shown in two places:** a size badge in the **thread list** (left column), and a badge in the **open thread's header** (`#thrHeader`). With 80+ threads, the open thread is often scrolled out of the list. |
| R3 | **Three colour categories with fixed cutoffs built into the code, no configuration:** green below 5 GiB, yellow from 5 GiB to below 10 GiB, red at 10 GiB and above. |
| R4 | **No persistence.** Measurements live in server memory only. After a restart every workspace shows "not measured yet" until the background pass reaches it. |
| R5 | **Archived threads are measured too**, in the same startup pass as every other thread. Their badges show when the project's Archived section is expanded. |
| R6 | **Threads working in the project's main checkout are covered** by measuring the checkout itself. Worktree threads often write into the main checkout too (a shared build directory, say), so the checkout counts as active while *any* thread of the project is busy. |
| R7 | **Sub-agents are not measured separately.** A sub-agent works in its owner's worktree (`docs/git-worktrees.md`, "The unit of isolation is the thread and everything under it"), so its size is the owner's. |
| R8 | **Sizes stay fresh during long turns.** Turns last minutes to hours, and single build commands can run over 30 minutes. Measuring only at turn end or tool-call end is not enough, so busy workspaces are re-measured on a timer. |
| R9 | **Must scale to the target VM:** 80+ threads, about 10 of them active at once, large repositories with hundreds of thousands to about a million files each, around 150 GB used. In total that can be tens of millions of files, far more file metadata than the VM's RAM can keep cached. |
| R10 | **No new configuration keys** in v1 (follows from R3). |

## 2. Why it is designed this way

### 2.1 Cost model

Measuring a directory's disk usage takes one `lstat` per entry. The cost scales with the number of
files, not their size.

Measured on the development host (ext4 on LVM; 42 worktrees, 59 GiB, about 131 000 entries):

- a full `du -sx` took 1.5 s with the cache partly warm, and 0.34 s fully warm (about 400 000
  entries/s);
- 57.7 of the 59 GiB were the `target/` directories of 27 worktrees.

That second figure is why a per-directory breakdown matters more than the total.

On the target VM (R9) a full walk can cover 10–30 million entries. The kernel caches roughly 1 KiB
of metadata per file it has looked at, so a full sweep needs tens of GiB of cache, more than the VM
has. Every full sweep would read cold from disk, and would push out cached data the agents' builds
depend on. Hence:

- **No periodic full sweeps.** Each workspace is walked once after startup. After that, a workspace
  is walked again only when it is busy (on a timer, R8), when activity has been recorded in it
  since its last walk, or when the user asks.
- **A busy workspace is cheap to re-walk.** The agent has just built in it, so its metadata is
  mostly still cached. Expect seconds per million files, not minutes.

### 2.2 Alternatives rejected

| Alternative | Why not |
|---|---|
| Measure only at turn end or tool-call end | Rejected by R8. |
| Re-measure early when free space changes sharply | All worktrees share the data directory's filesystem. One change would make every busy workspace due at once, multiplying walking cost, and the 30 s tick plus the walk could not deliver "within a minute" anyway. A plain timer satisfies R8. |
| `inotify` / `fanotify` incremental accounting | `inotify` needs a watch per directory, which hits `max_user_watches` on trees this size. Filesystem-wide `fanotify` needs `CAP_SYS_ADMIN`. Byte counts kept from events drift. |
| ext4/XFS project quotas (constant-time usage per directory) | Need a filesystem feature, a mount option, and root to tag and read. Kept as the fallback if validation (M5) shows walking is too costly. |
| Spawn `nice ionice -c3 du -x -B1` per workspace | Gives the idle I/O class without `unsafe`, and kill cancels it instantly. But it is GNU-specific, unpaced, and still needs a second pass for the large-directory breakdown (`du` reports every directory, so parsing its output would cost as much as the walk). |
| Persist measurements | Rejected by R4. The only gain is skipping the cold pass after a restart. |
| A route of its own, `GET /api/workspace-sizes`, polled by the browser every 60 s (a first M2/M3 built this, §11) | It lists projects and worktree owners a second time, beside `GET /api/projects` and `GET /api/projects/{id}/threads`. The browser then has to match the two by path strings, and keep a second refresh path, a poll, beside the one the thread list already has. A size is a property of a thread's worktree or of a project's checkout, so it belongs on those records. |
| Sizes in `GET /api/status`, beside free space | That response is process-wide data (versions, free space per filesystem). Sizes are per thread and per project. Putting them there has the same duplication as a route of its own. |
| A WebSocket message carrying the sizes | A new message type, with its own per-client delivery and browser handler, to carry data the thread list can carry. It would also reach only the clients the invalidation below reaches, so it has no coverage advantage. |

### 2.3 How sizes reach the browser

Sizes travel with the records they describe:

- `GET /api/projects/{id}/threads` gains a `worktree_size` on each thread that owns a worktree, and a
  `checkout_size` for the project's checkout (§6). `list_threads` merges them from the monitor's
  in-memory table, as it already merges `deletion` from `ThreadDeletionService`.
- When a measurement changes what that response would show, the monitor sends the existing
  `thread_catalog_changed` invalidation (§4.8), and the browser refetches its thread lists as it
  does for any other catalog change.
- Walks that find nothing new send nothing.

## 3. What is measured

A **measured root** is a directory walked as one unit, keyed by the directory the thread list
shows.

| Kind | Key (`workspace_root`) | Directory walked (`path`) | Owner |
|---|---|---|---|
| Worktree | `ThreadWorktree::workspace_root()` | `ThreadWorktree::path`: the whole checkout Git created, the repository root even when the project is a subdirectory of its repository (`docs/git-worktrees.md`, "Where worktrees and branches live"). | The thread whose `ThreadFile::git_workspace` holds the record. |
| Project checkout | `ProjectConfig::workspace_root`, else `ProjectConfig::dir`. This is the existing `project_workspace_root()` (`routes.rs`), moved where the monitor can share it. | The **repository top level** containing that directory, so it matches what a worktree contains. Found at walk time by looking upwards for the nearest `.git` entry (directory or file). A directory outside any repository is walked as itself. | The project. |

### 3.1 Matching threads to roots

The server already resolves each thread's workspace in `effective_thread_workspace_root`
(`thread_graph.rs`):

1. the thread's own worktree;
2. otherwise the nearest ancestor's (`inherited_git_workspace`);
3. otherwise the project checkout.

`GET /api/projects/{id}/threads` returns that result as `ThreadSummary::workspace_root`.

The monitor needs the same resolution over a whole project. It gets one **pure function over a
loaded graph**, `resolve_git_workspace(graph, thread) -> Option<(&ThreadFile, &ThreadGitWorkspace)>`
(the owner and its record), in `thread_graph.rs`, with the same cycle and dangling-parent handling
as `inherited_git_workspace`. `inherited_git_workspace` keeps its store-reading form. A unit test
asserts that both give the same answer on the same graph.

Sizes are then attached by identity, not by matching strings in the browser:

- **Worktree:** `list_threads` gives a thread a `worktree_size` when the thread itself holds a
  worktree record (`ThreadFile::git_workspace`). Only primary threads do: the record is written
  once, when a primary thread is created with isolation (`start_thread_with_message`, `routes.rs`), and a
  sub-agent "never gets one of its own" (`docs/git-worktrees.md`). The monitor's table is looked
  up by project id and owner thread id.
- **Checkout:** the response's `checkout_size`, looked up by project id.
- **No key check.** A worktree record and a project's config are written only at creation, so the
  directory behind a (project, owner) or a project never changes while both exist. The lookup does
  not compare keys.
- **Which size a thread works in** is needed only by the header badge (§7), and the browser
  derives it from data it already has. A thread with a `worktree_size` works in that worktree. A
  thread without one works in the worktree of the listed owner whose `workspace_root` equals its
  own (a sub-agent: owner and sub-agent come from the same server resolution, so the strings are
  identical). Otherwise it works in the checkout.

### 3.2 Rules and edge cases

- **Orphan threads** (`ThreadKind::Orphan`) are skipped, as `list_threads` skips them.
- **Several projects mapping to one key** share one root, listed under each project.
- **Two projects in one monorepo** (different subdirectories) have different keys, so the same
  repository top level is walked once for each. This is documented, not deduplicated.
- **Nested checkouts** (project B inside project A's repository) are counted in both. Documented.
- **The data directory is excluded from checkout walks.** If a checkout's top level contains
  Giskard's data directory (a project at `~`, say), the walk skips that directory by
  `(st_dev, st_ino)`. Otherwise every worktree would be counted twice.
- **Not measured:**
  - thread records under `threads/<id>/` (about 1 KB of `thread.json` per thread plus turn files;
    tens of MB per project on the dev host);
  - shared caches outside both the checkout and the data directory (`~/.cargo/build`,
    `sccache`, …). Free space on such a drive can already be watched with
    `[disk_usage.paths."<path>"]`;
  - leftover worktree directories that no thread record owns any more (after a "delete anyway",
    say). They are a separate feature (D2 in §10).

### 3.3 Walk semantics

- **Disk usage, not file length:** the sum of `st_blocks × 512` over every entry, directories
  included. This matches `du` and counts sparse files by their allocation.
- **Symlinks:** the root itself is followed if it is a symlink. Every symlink below the root is
  counted as a link and never followed.
- **Relative to directory descriptors.** Each directory is opened relative to its parent's
  descriptor with `O_NOFOLLOW`, checked with `fstat` against the entry it was listed as, and its
  entries are `lstat`ed relative to it (`rustix`: `openat`, `Dir`, `statat` with
  `AT_SYMLINK_NOFOLLOW`). A directory swapped for a symlink mid-walk is therefore never followed,
  and long paths cost nothing.
- **One filesystem.** The walk does not descend into a directory whose `st_dev` differs from the
  root's (mount points, bind mounts).
- **Hard links are counted once per walk.** Non-directory entries with `st_nlink > 1` go into a
  `HashSet<(dev, ino)>`. Cargo trees are full of them (on the dev host, 20 641 of 29 696 files in
  one `target/`), so the set's peak memory is about 50 bytes per multiply-linked file: about 50 MB
  for a million-file tree, freed when the walk ends.
  - The first visit gets the bytes, so the visit order is fixed: a directory's files before its
    subdirectories, and subdirectories in byte order of their names. That makes the large-directory
    breakdown (§3.4) reproducible.
  - A file hard-linked from two roots (a pnpm store, say) counts in each root. Reflinked extents on
    copy-on-write filesystems likewise. Documented.
- **Vanishing entries are normal**, because builds delete files during a walk. `ENOENT` below the
  root is skipped silently.
- **Unreadable directories** (`EACCES` and other errors below the root) are skipped and counted. The
  result is marked `partial` with an `unreadable_dirs` count, so it is never presented as complete
  when it is not.
- **Root failures** (missing, not a directory, unreadable) give an error result, and the previous
  successful measurement is kept. That is the free-space monitor's `apply_reading` rule: "could not
  measure" must never look like "empty".
- **Iterative**, with an explicit stack, so deep `node_modules` trees cannot overflow the call
  stack. Memory is proportional to depth plus pending sibling directories, plus the hard-link set.

### 3.4 Large directories

Each measurement carries up to **10 large directories**, computed in the same post-order pass with
no extra I/O:

> A directory below the root is listed when at least **512 MiB** of its size is not already
> accounted for by listed subdirectories. Once listed, its full size counts as accounted for in its
> parent.

Worked example: the dev host's largest worktree, measured during the review.

| Directory | Size | Listed? |
|---|---|---|
| `target/debug/deps` | 10.65 GiB | yes |
| `target/debug/incremental` | 7.31 GiB | yes |
| `target/debug` | 18.99 GiB | yes: 1.03 GiB (0.81 GiB of direct files, 0.21 GiB of `build/`) is not accounted for by its listed subdirectories |
| `target/` | — | no: `target/debug` accounts for all of it |

Paths are relative to the walked directory. Entries are sorted by size, ties by path, and the 10
largest are kept. The popover indents them by depth.

## 4. Scheduling

One monitor task owns the schedule and all measurements.

### 4.1 Constants (in code, not configuration — R10)

| Constant | Value | Purpose |
|---|---|---|
| `TICK` | 30 s | Rebuild the catalog, read which threads are busy, start walks. Also runs once immediately at start. |
| `BUSY_INTERVAL` | clamp(50 × *d*, 5 min, 15 min) | Re-measure interval for a busy root. |
| `DIRTY_GAP` | clamp(20 × *d*, 60 s, 5 min) | Earliest re-measure, after the last walk, of a root with new recorded activity. |
| *d* | min of the root's last two walk durations | Busy time only, excluding pacing sleeps. Ignores the first, cold walk once a second one exists, so one slow cold walk cannot stretch intervals for long. |
| `WALK_DUTY` | 50 % | In-walk pacing: after each ~100 ms slice of work (`PACING_SLICE`) the walker sleeps as long as the slice took. It is consulted before each directory and every 1 024 entries within one. Each lane keeps **one** `DutyPacer` across its walks, so a run of small roots is paced too; a pacer per walk would never fill a slice. Only time spent walking fills it: the walker thread suspends it when a walk ends, or the first walk after an idle lane would rest as long as the lane was idle. |
| `LARGE_DIR_MIN` | 512 MiB | §3.4. |
| `LARGE_DIR_LIMIT` | 10 | §3.4. |
| `PUBLISH_GAP` | 5 s | Minimum gap between two `thread_catalog_changed` invalidations sent by the monitor (§4.8). |
| UI cutoffs | 5 GiB / 10 GiB | R3. These live in `app.js`; the server sends bytes only. |

### 4.2 Each tick

1. **Rebuild the catalog.** A function-body local, rebuilt from scratch on every tick.
   - Read the project index and each project's config, then list each project's threads and load
     each `thread.json`.
   - Loading is **tolerant**, like the loop in `list_threads` (`routes.rs`), not
     `load_thread_graph`, which fails the whole project on the first bad file.
   - A thread or project that fails to load is skipped. It is logged at `warn` when it starts
     failing and at `info` when it recovers, not on every tick. Its root keeps its last
     measurement while the failure lasts: the catalog names the projects it could not read in
     full, and step 2 removes none of their roots (none at all when the project index itself is
     unreadable).
   - A JSON file that does not parse is quarantined by the store on its first read, as every
     other reader of the store does. From the next tick it no longer exists, and is dropped
     silently like a deleted one: a `thread.json` takes its thread and worktree root with it, a
     `project.json` its whole project, and the project index every project (the store then reads
     an empty index). Persistent failures (I/O errors, a metadata version newer than the build)
     keep failing and keep their roots. The monitor never writes a file, but this rename does move
     one; §12 F1 would make the catalog strictly read-only.
   - Thread files are about 1 KB (median 914 B, maximum 1.5 KB across the dev host's 119 threads),
     so even 1 000+ threads cost a few milliseconds per tick.
   - The catalog lists each root's key and kind, its projects, its owner thread with `archived` and
     `updated_at`, and, for every thread including sub-agents, the root it resolves to (§3.1).
2. **Drop removed roots.** A root missing from the catalog is removed from the size table, unless a
   load failure may be hiding it (step 1). A walk of it is cancelled, its lane is free at once even
   if the walker is stuck in a system call, and its late result is discarded. This is the only way
   a root leaves the table: a deleted thread's or project's root is gone within one tick. Until
   then it is harmless, since `list_threads` no longer lists the thread or project it would attach
   to.
3. **Busy threads.** A new helper, `HarnessRegistry::busy_thread_ids()`, returns the threads that
   have a runtime entry and either:
   - a `RuntimeTurnState::Active` turn, or
   - a running command, including one that has outlived its turn (`after_turn`,
     `thread_runtime/tasks.rs`).

   This is the same liveness test `reject_thread_mutation_if_live_ignoring_fence` (`routes.rs`)
   applies, minus the deletion fence. Threads that are only `PersistenceBlocked` are *not* busy:
   that state persists until detach or restart (`registry/event_forwarder.rs`) and would otherwise
   pin re-walks indefinitely.

   A busy thread makes its own root busy (for a sub-agent, its owner's worktree), and also its
   project's checkout (R6).
4. **Dirty roots.** A root is dirty when any thread resolving to it has `updated_at` later than the
   root's last walk start, or when it stopped being busy since that walk started.
   - A turn commit bumps `updated_at` (`ThreadRecency::RecordActivity`, `giskard-persist`
     `store.rs`), so this catches turns of any length, including ones that start and end between
     two ticks.
   - Other metadata changes bump it too: a rename, archiving, a mode switch, or a new thread in the
     project (for its checkout). Each costs one extra walk at most, after `DIRTY_GAP`.
   - A command that outlived its turn bumps nothing when it ends. Leaving the busy set is what
     gets the end of such a build measured.
   - For a checkout, every thread of the project counts (R6).
   - A dirty root becomes due at `last_walk_end + DIRTY_GAP`. After the walk it is clean again.
5. **Busy timer.** A busy root is due at `last_walk_end + BUSY_INTERVAL` (R8).
6. **Start walks** in two independent lanes, each running at most one walk (§4.3).

### 4.3 Two lanes

A single queue would let a cold startup walk of a huge checkout block every busy root for its whole
length. So there are two lanes, at most two walks at once:

- **Busy lane:** busy roots that are due, plus busy roots never measured, which are due
  immediately. Longest overdue first.
- **Background lane**, in this order:
  1. explicit re-measure requests (§4.5);
  2. dirty roots that are due;
  3. never-measured roots: checkouts first, then worktrees of unarchived threads by `updated_at`
     descending, then archived threads' worktrees (R5).

  Busy roots are left to the busy lane, except for explicit requests. Otherwise a busy checkout
  would also be re-walked every `DIRTY_GAP` whenever another thread of its project commits a turn,
  more often than `BUSY_INTERVAL` allows.

A root is walked in only one lane at a time. If the background lane is walking a root that becomes
busy, that walk simply finishes, and the root is due in the busy lane only after it.

### 4.4 The walker threads

- Each walk runs on a **dedicated OS thread** (`std::thread::Builder`, named `giskard-ws-size`),
  not `spawn_blocking`. This follows `disk_usage.rs`: a walk stuck on a hung mount must not pin a
  shared blocking worker.
  - Shutdown never joins it. The async side drops its receiver, and the thread exits at its next
    cancellation check or when its system call returns.
  - The monitor task's own loop makes no blocking filesystem calls. Catalog reads use the async
    store, and the walk, including the upward `.git` search, runs on the walker thread.
- **CPU priority:** on Linux, the walker thread sets its own nice value to 19 with
  `rustix::process::setpriority_process(None, 19)`. Linux keeps nice per thread, and `who = 0`
  addresses the calling thread, so the rest of the server is untouched.
  - This needs the `process` feature on the workspace `rustix` dependency.
  - A unit test checks, through `/proc/thread-self/stat` and `/proc/self/stat`, that only the
    walker thread's nice value changed.
  - With `kernel.sched_autogroup_enabled = 1`, nice only ranks threads within one session's
    autogroup. M5 checks whether the agents' builds share the server's autogroup.
  - Other platforms skip it.
- **No I/O priority class in v1.** `ioprio_set` has no safe wrapper in `rustix`, so it would add
  the first `unsafe` block to `giskard-server`. The idle class is also ignored by the `none` I/O
  scheduler, which NVMe and many virtio disks use by default. In-walk pacing (`WALK_DUTY`) works on
  every device. M5 checks the VM's scheduler.
- **Cancellation:** an `Arc<AtomicBool>` checked between directories, set on shutdown and when the
  root leaves the catalog.

### 4.5 Re-measure on request

Two routes queue a root at the head of the background lane (§6):

- `POST /api/projects/{project_id}/threads/{thread_id}/workspace-size/refresh` re-measures the
  workspace the thread works in: its own worktree, its owner's for a sub-agent, otherwise the
  project's checkout. The handler resolves this from the store with `inherited_git_workspace`, the
  same resolution `list_threads` uses, so the header's Re-measure button can post the open thread's
  id whatever kind of thread it is. That function returns only the record today; it gains a form
  that also returns the owner's id (`inherited_git_workspace_owner`), which the existing one wraps.
- `POST /api/projects/{project_id}/workspace-size/refresh` re-measures the project's checkout.

Rules:

- This covers changes made outside any turn: the user cleaning a worktree in a terminal, or an idle
  or archived worktree. It is the only way such a root is re-measured before the next restart.
- Requests name entities, never paths. The resolved root must be in the monitor's table; otherwise
  `404` (an unknown project or thread, an orphan, or a root the monitor has not catalogued yet,
  such as a worktree created within the last tick). The route never walks, and the server never
  walks a path the client supplies.
- A request for a root that is already queued is a no-op that still answers `202`.
- A request for a root being walked stays queued, and the root is walked again once the current
  walk ends. The current walk may already have counted what the user just deleted.
- A walk started for a request carries a `requested` mark into `finish`, whichever lane started
  it, and always publishes its result, even an unchanged one (§4.8). That is how the browser sees
  the request complete.

### 4.6 Expected cost

Steady state, worst case: 10 busy worktrees plus their busy checkouts (one per project), each with
a million files, warm.

- *d* ≈ 2.5 s, or 5 s paced. `BUSY_INTERVAL` is then its 5 min floor.
- Each lane walks at most one root at a time. The busy lane needs about 11 × 5 s per 5 min, under
  20 % of one core at nice 19.
- Dirty-root walks add at most one per root per `DIRTY_GAP`, and only after turns commit.
- Idle and archived roots cost nothing after their first measurement.

Startup: the background lane is paced at 50 %. At a cold rate of about 50 000 entries/s it fills 20
million entries in roughly 15 minutes. Meanwhile unmeasured badges show "…".

These are estimates. M5 replaces them with measurements from the VM.

### 4.7 Freshness

In a browser with a WebSocket open (a thread selected), a badge reflects growth in a busy workspace
after at most:

- `BUSY_INTERVAL` (5 min while walks are fast), plus
- the walk itself, plus
- `PUBLISH_GAP` and one thread-list refetch.

Completed turns are reflected within about `DIRTY_GAP` plus a tick. This meets R8: a 30-minute
build is seen growing several times while it runs.

A browser with no WebSocket (no thread selected, or a draft open) gets no invalidations, so its
badges update the next time it loads its thread lists. That is how the thread list itself behaves
today (§12 F2).

### 4.8 Publishing and invalidation

The monitor keeps the full state of each root to itself and publishes a **size table**: for each
project, its checkout's `WorkspaceSize` and one per worktree owner (§6). `list_threads` reads it.

- **What counts as a change.** A finished walk changes the table only when one of the fields the
  thread list shows differs from the published value: `path`, `bytes`, `partial`,
  `unreadable_dirs`, `large_dirs` (from a success), or `error` (set by a failure, cleared by a
  success). A first result always differs from "not measured yet". The timestamps alone are not a
  change.
- **The timestamps** only move when an entry is published, so the table and every browser holding
  it agree:
  - `measured_at`: when the successful walk that produced the shown size ended. A later success
    with exactly the same values does not move it.
  - `attempted_at`: when the walk behind the latest publish ended, success or failure.
- **A requested walk (§4.5) always publishes**, both timestamps included, even when nothing else
  changed. A requested walk that fails with the same error as before moves `attempted_at` only.
  The Re-measure button watches `attempted_at` (§7).
- **Busy and walking state are not published.** They change every few minutes on every busy root,
  and publishing them would send an invalidation for nothing but that. The header already shows
  whether a thread's turn is running.
- **Catalog changes mostly publish silently.** The table is rebuilt, but nothing is announced:
  - a new root enters the table as "not measured yet", which is what `list_threads` shows for a
    worktree owner missing from the table anyway;
  - a removed root belongs to a thread or project that is already gone from the list, and the
    deletion sent its own invalidation.
  - The exception is a project joining a root already measured: a project created on a directory
    another project's checkout covers. Its list showed "not measured yet" and now shows a size,
    so it is announced like a finished walk.
- **Invalidation.** After a change the monitor first replaces the table (a `watch` of an `Arc`),
  then calls `Hub::invalidate_thread_catalog` once, so a refetch the invalidation triggers sees the
  new values. The message names no project (the argument only labels a log line, so it gets one of
  the changed projects), and every connected client refetches every project list it knows
  (`refreshKnownThreadLists`), whichever project changed (§12 F3). One call per changed project
  would send several messages whenever the first had already left the client's queue.
- **Throttle.** Invalidations go out at most once per `PUBLISH_GAP`: the first change after a quiet
  gap goes out at once, later ones are collected and sent together when the gap ends. The table
  itself is always current, so a refetch for any other reason shows the latest values. This keeps
  the startup pass, where many small roots finish within seconds, from sending a refetch per root.
  - The throttle is a small synchronous struct, like the `Scheduler`: it is told about changes
    with the current time and says when it is next due. The monitor loop gets a
    `sleep_until(due)` arm, so a deferred invalidation goes out at the end of the gap, not at the
    next 30 s tick.
- **Expected rate.** In the steady state of §4.6 a busy root's size changes on nearly every walk, so
  there is about one invalidation per busy root per `BUSY_INTERVAL`: roughly one every 15 s for 20
  busy roots. Each makes every connected client refetch every project's list. Each refetch reads
  every `thread.json` of the project, plus a sub-agent's ancestors again for its resolution
  (nothing is cached), and returns tens of KB at 80 threads once owner rows carry `path` and
  `large_dirs`. M5 measures both. Idle roots send nothing.
- **Slow clients.** The browser discards a list response when another invalidation arrived during
  its fetch, and fetches again (`runProjectThreadRefresh`). That is existing behaviour; with an
  invalidation every 5 s during the startup pass, a client that takes longer than that per fetch
  applies no list until the pass ends.

## 5. Ownership and the entity-authority rule

`AGENTS.md` forbids peer owning maps keyed by project or thread identity without a justified
`ENTITY-AUTHORITY-EXCEPTION`. The monitor keeps three long-lived keyed structures.

The main one is the scheduler's map from root key to measurement state, annotated like
`OverviewState` in `thread_runtime.rs`:

```rust
// ENTITY-AUTHORITY-EXCEPTION:
// Role: Hold the last disk-usage measurement of each workspace directory (worktree or checkout).
// Source of truth: The filesystem; this is a derived, best-effort projection, never persisted.
// Structural reason: Archived and never-opened threads have no published ThreadAuthority, yet
//   must be measured (R5), and a project's checkout belongs to no single thread. A walk outlives
//   any request and must be cancellable when its root goes away. Thread lists read the result
//   the way they read ThreadDeletionService's records.
// Synchronization: Owned by the single monitor task; readers get the published size table
//   through a `watch`.
// Invalidation/removal: Each catalog update drops roots no longer in the store, unless a load
//   failure may be hiding them.
```

The second is the published size table (§4.8), keyed by project id and owner thread id. It is a
read-only projection of the first, replaced whole by the same task whenever it changes, and carries
a short exception comment pointing at the first.

The third is the catalog loader's set of files that failed to load on the previous tick, kept only
so that each failure is logged when it starts and when it ends (§4.2 step 1). It is replaced on
every load, and carries its own exception comment.

Everything else is a function-body local rebuilt every tick: the catalog, the thread → root
resolution, and the busy set. The queue of refresh requests is an `mpsc` channel drained into the
root states. No state goes on `ThreadAuthority`, `ProjectAuthority`, or the registry, and
`ThreadSummary` carries sizes only on the wire. Nothing is written to disk (R4), and thread
metadata revisions are untouched: a size change is not a thread change.

## 6. Wire format

Types go in `giskard-proto`. Every route is authenticated like every other `/api/*` route.

### `GET /api/projects/{id}/threads` (existing, extended)

```jsonc
{
  "threads": [
    {
      "id": "01M4…",
      "workspace_root": "/home/…/worktrees/01M4…",
      // … existing ThreadSummary fields …
      "worktree_size": { /* WorkspaceSize */ }   // only on threads that own a worktree
    }
  ],
  "checkout_size": { /* WorkspaceSize */ }       // the project's checkout
}
```

- `ThreadSummary::worktree_size: Option<WorkspaceSize>`, present on every listed thread that holds
  a worktree record (§3.1), archived ones included (R5). Absent on threads working in the checkout,
  and on sub-agents that work in their owner's worktree (R7).
- `ListThreadsResponse::checkout_size: Option<WorkspaceSize>`.
- Both are `skip_serializing_if = "Option::is_none"`, and both are absent on servers that never
  spawned the monitor (`giskard-server-replay`, a default `TestServer`). The browser hides every
  size badge then.
- When the monitor runs, both are always present where they apply. A root the monitor has not
  measured yet, or not catalogued yet, appears as an entry with `bytes: null`.
- Nothing here walks or samples: `list_threads` copies entries from the size table.
- **Only the thread list carries them.** Other routes that return a `ThreadSummary` (rename,
  archive, mode switch: `thread_summary` in `routes.rs`) leave `worktree_size` absent, and the
  browser must not read that absence as "no worktree" (§7).

`WorkspaceSize`:

| Field | Type | Meaning |
|---|---|---|
| `path` | string \| null | Directory last walked (for a checkout, the repository top level). `null` before the first walk. |
| `bytes` | u64 \| null | Disk usage. `null` until the first successful walk. |
| `measured_at` | timestamp \| null | When the successful walk that produced `bytes` ended (§4.8). `null` until the first success. |
| `attempted_at` | timestamp \| null | When the walk behind this entry's latest publish ended, success or failure (§4.8). `null` before the first walk. |
| `partial` | bool | The last successful walk skipped unreadable directories. |
| `unreadable_dirs` | u64 | How many it skipped. |
| `error` | string \| null | The last attempt failed. `bytes` and the large directories keep the previous success. |
| `large_dirs` | `[{ path, bytes }]` | §3.4. Each `path` is relative to the walked directory. |

No `workspace_root` (the record it is attached to already says which workspace it is), and no
busy or walking flag (§4.8).

### Re-measure routes

`POST /api/projects/{project_id}/threads/{thread_id}/workspace-size/refresh` and
`POST /api/projects/{project_id}/workspace-size/refresh`, §4.5. No body.

| Status | When |
|---|---|
| `202`, no body | Queued, or already queued or being walked. |
| `404` | Unknown project or thread, an orphan thread, a thread of another project, or a root the monitor does not hold yet (a worktree created within the last `TICK`). |
| `503` | The monitor is not running: never spawned, or stopped during shutdown. |

### WebSocket

No new message. The monitor sends the existing `thread_catalog_changed` (§4.8).

## 7. User interface

All of this is in `crates/giskard-server/static/` (`app.js`, `app.css`, `index.html`).

### Where the data comes from

- **Sizes live beside the thread projection, not in it**, as deletion records already do
  (`state.threadDeletions`):
  - `state.worktreeSizes`, keyed by thread id, and `state.checkoutSizes`, keyed by project id.
  - `runProjectThreadRefresh` fills both from each list response it applies (after its generation
    check), whatever `rememberProjectThreads` decides about each row. A project's entries are
    replaced as a whole, so an owner that left the list loses its size.
  - Badges and the header read these maps, never a summary field. Summaries go through the
    whitelisted, revisioned projection (`normalizedThreadProjection`, `reconcileThreadProjection`):
    a size there would be dropped, and a size change at an unchanged `revision` would be rejected
    as a conflicting snapshot. Rename and archive responses carry no size (§6), so the maps are
    not touched by them, and a badge survives a rename.
- There is no poll and no route of its own. Lists are refetched when they are today: at startup
  (`loadProjects()` loads every project's list), after the browser's own changes, and on
  `thread_catalog_changed`, which now also follows size changes (§4.8).
- **A refetch that changes nothing but sizes does not rebuild the list.** Today every applied
  response rebuilds the project's rows (`rememberProjectThreads` → `renderProjectThreads`, which
  clears the box), re-renders the Agents button and popover (`renderSubagentsButton`, which resets
  an open popover's contents), and discards the project's sub-agent link cache. Size changes can
  now come every few seconds, so this would close an open row menu or Agents popover and throw away
  an inline rename (`beginRenameThread` swaps the title for an `<input>`) far more often than today.
  - `rememberProjectThreads` skips all of that and returns early when all of these hold:
    - the reconciled list is deep-equal, in order, to the previous `state.projectThreads` entry;
    - the response changed none of the project's deletion records (`rememberProjectThreadDeletions`);
    - the open thread's title and mode did not change (that path repaints the thread view);
    - the project's box has been rendered since the last `loadProjects()`, which rebuilds every
      box empty while the cache still holds the lists (a per-project flag `loadProjects()` clears),
      and the set of the project's threads carrying a size is unchanged (a row gains or loses its
      badge only in a rebuild, so a change there clears the same flag).
  - Sizes are taken only from a list whose rows are all valid: reconciliation rejects the others
    whole, and the maps must not run ahead of the rows.
  - The caller then updates the badges in place (project row by project id, thread rows by a
    `data-tid` on the badge itself, since the `.thread[data-tid]` element is detached during a
    rename) and repaints the header badge.
  - `refreshKnownThreadLists` repaints activity indicators and the Agents button only when some
    project's list was rebuilt.
  - Any other difference rebuilds as today (§12 F4).
### Badge text and colour

| Shown | Meaning |
|---|---|
| `850M` | below 1 GiB |
| `12.4G` | 1 GiB and above |
| `…` | not measured yet |
| `?` | error with no previous measurement |

- Units are binary (GiB), written `M`/`G` to stay narrow.
- Colour comes from `bytes` (R3): green below 5 GiB, yellow from 5 GiB to below 10 GiB, red at
  10 GiB and above.
- A measurement with an `error` or marked `partial` keeps its colour and adds a marker.
- Colour is never the only signal: the text carries the number, and the tooltip names the category.
- Times are shown as clock times ("measured 14:32"), with the date when it is not today, not "3 min
  ago": nothing repaints a badge whose values have not changed, so a relative time would go stale.
  Idle and archived roots keep their startup measurement for the server's whole run.
- With an `error`, the tooltip also says when the last attempt failed (`attempted_at`) and that the
  size is from `measured_at`.

### Thread list

- **Thread rows:** the badge is an element of its own inside `.thread-row`, a sibling *after* the
  `.thread` title element, not inside it. `applyThreadTitleToElement` clears the title element with
  `el.innerHTML = ""` on every title update and rename.
  - `threadRow` paints it from `state.worktreeSizes`, so rebuilt rows keep it.
  - Only rows whose thread has an entry there get one, archived rows included (R5).
  - `deletingThreadRow` shows none.
  - The insertion goes after the `const menuBtn` line or leaves the source between
    `function threadRow(pid, t) {` and `const menuBtn` intact, because `tests/ui.rs` pins it.
- **Project row** (the `.proj > .name` builder in `loadProjects()`): the checkout's badge, between
  the name and the `+` button (R6). `loadProjects()` creates it empty; the project's thread list
  fills it. Threads working in the main checkout get no row badge, since their space is the project
  row's.
- **Sub-agents** have no list rows (`renderProjectThreads` filters `kind === "subagent"`), so R7
  needs nothing in the list.
- **Tooltip** on every list badge: the total, the measured time, the walked path, and the top
  large directories.

### Thread header

- A `Disk 12.4G` badge in `#thrHeader`, beside Tasks / Agents / MCP (R2).
- It shows the size of the workspace the open thread works in, found as §3.1 describes from the
  open thread's project list: its own entry in `state.worktreeSizes`; else the entry of the listed
  thread that has one and whose `workspace_root` equals the open thread's
  `meta.thread.workspace_root`; else the project's `state.checkoutSizes` entry. It does **not** use `currentThreadWorkspaceRoot()`, whose fallback to the
  project's `dir` is not the server's `workspace_root ?? dir`.
- It opens a popover in the `tasks-popover` style with:
  - the walked path, the total, and the measured time;
  - the large directories, indented by depth;
  - a **Re-measure** button posting the open thread's refresh route (§4.5):
    - disabled while the entry is "not measured yet", since a first walk is already pending;
    - after a `202` it reads "Re-measure requested" and stays disabled until the entry's
      `attempted_at` changes (a requested walk always publishes, §4.8) or the popover closes;
    - any other answer (`404` for a root not catalogued yet, `503`) shows a notice and re-enables
      it, as `AGENTS.md` requires for failed browser actions;
  - one context line: "This thread's worktree", "Worktree of ‹owner title›" for a sub-agent opened
    through the Agents popover, or "Main checkout, shared by this project's threads without a
    worktree of their own".
- The badge is hidden on a draft, and when the list carries no sizes (monitor not running: no
  `checkout_size` in the project's response).

### Layout rules (`AGENTS.md`)

- The title keeps `min-width:0` and ellipsizes; the badge is `flex:none` with `white-space:nowrap`.
- No bare `fr` tracks.
- The header on a phone must not widen the page.

## 8. Milestones

Each milestone is one reviewable change that:

- builds;
- passes `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`, and the relevant tests;
- updates its own documentation, as `AGENTS.md` requires.

The monitor is **spawned only from M3**, together with the thread-list fields that show its
results, so no intermediate state walks disks without a way to see what it found.

### M1 — Walker

**Work:**

- `crates/giskard-server/src/workspace_sizes/walk.rs`, reached through `pub mod workspace_sizes`
  in `lib.rs`. Public items of the library are not dead code, so `-D warnings` passes while only
  tests call them.
- The function:

  ```rust
  measure(
      root: &Path,
      exclude: Option<(u64, u64)>,
      pacer: &mut dyn Pacer,
      cancel: &AtomicBool,
  ) -> Result<Measurement, WalkError>
  ```

  It implements §3.3 and §3.4 and the upward `.git` search for checkouts.
- `Pacer` is a trait. The real one sleeps per `WALK_DUTY`; tests pass a no-op.
- `Measurement` carries `bytes`, `entries`, `unreadable_dirs`, `large_dirs`, and the busy-time
  `duration`.
- `std` plus the `fs` feature of the workspace `rustix` dependency; no new dependency.

**Tests (unit, `tempfile`):**

- bytes equal `du -sx --block-size=1` semantics on the files written, by summing `st_blocks × 512`;
- a symlink below the root adds only the link, and a symlinked root is followed;
- a hard-link pair counts once, and the visit order (files before subdirectories, names in byte
  order) decides which directory gets the bytes;
- the excluded `(dev, ino)` directory is skipped;
- a directory deleted mid-walk (through a test hook between directories) does not fail the walk;
- an unreadable directory gives `partial` with a count (skipped when running as root);
- a missing root is an error;
- cancellation stops the walk;
- the upward `.git` search, for both a `.git` directory and a `.git` file;
- §3.4's rule on a synthetic tree shaped like the worked example, with a test-sized threshold, plus
  the limit of 10 with tie-breaking by path.

**Outcome:** a tested measuring function. Nothing in the server calls it yet.

### M2 — Monitor and scheduling

**Work:**

- `crates/giskard-server/src/workspace_sizes.rs`:
  - `WorkspaceSizeMonitor`: a handle on the published size table (§4.8), and a `Default` that is
    not running, like `DiskUsageMonitor`. Its methods:
    - `worktree_size(project_id, owner_id) -> Option<WorkspaceSize>` and
      `checkout_size(project_id) -> Option<WorkspaceSize>`: `None` when the monitor is not
      running; otherwise the entry, or "not measured yet" when there is none (§3.1, §6);
    - `request_refresh(project_id, RootRef) -> Result<(), RefreshError>`, with
      `RootRef::{Checkout, Worktree(owner_id)}` and `RefreshError::{UnknownRoot, Stopped}`,
      checked against the table;
  - `spawn(store, registry, hub, shutdown)`; the data directory comes from
    `PersistStore::data_dir()`;
  - `spawn_with(…)`, which also takes the seams and the tick.
- The wire types in `giskard-proto` (§6) that the table holds: `WorkspaceSize` and
  `WorkspaceLargeDir`. `ThreadSummary` and `ListThreadsResponse` change only in M3.
- The catalog, ticks, lanes, walker threads, and refresh queue (§4), the size table, change
  detection and throttled invalidation (§4.8), and the exception comments (§5).
- `resolve_git_workspace` in `thread_graph.rs` (§3.1).
- `project_workspace_root` moved from `routes.rs` to a module both can use.
- `HarnessRegistry::busy_thread_ids()` (§4.2 step 3).
- Seams for tests:
  - a `Walker` trait (real or scripted);
  - a `BusySource` (wrapping `busy_thread_ids()`);
  - an `Invalidator` (wrapping `Hub::invalidate_thread_catalog`), so tests can record when
    invalidations were sent;
  - the throttle (§4.8) as a synchronous struct taking the current time, like the `Scheduler`;
  - the scheduling rules in a synchronous `Scheduler` with no I/O and no clock of its own: the
    monitor task passes it the current time with every catalog, finished walk and refresh
    request, and starts the walks it hands out. `finish` reports which projects' published
    entries changed. Tests drive it with chosen instants.

  This follows the `Probe` seam in `disk_usage.rs`. Time is passed in rather than read because
  walks run on real OS threads; `tokio`'s `test-util` can be enabled as a dev-dependency feature
  (`giskard-harness-claude` does), but paused time does not reach those threads.
- The `process` feature on the workspace `rustix` dependency, and per-thread nice (§4.4).
- Logs, every spawned task instrumented with `.in_current_span()`:

  | Level | `action` | Fields / when |
  |---|---|---|
  | `debug` | `workspace_size_walk_started` | `workspace_root`, `lane` (a checkout's walked path is only known on the walker thread) |
  | `debug` | `workspace_size_measured` | `project_id`, `thread_id` (worktrees), `path`, `bytes`, `entries`, `duration_ms`, `unreadable_dirs`, `lane`, `changed` |
  | `debug` | `workspace_size_published` | The projects invalidated, when the throttle sends. |
  | `warn` / `info` | `workspace_size_failed` / `workspace_size_recovered` | On transitions only, as `log_changes` in `disk_usage.rs` does. A root that left the catalog by the next tick (a worktree removed by thread deletion) is dropped without a `warn`. |
  | `warn` / `info` | `workspace_size_catalog_load_failed` / `…_recovered` | On transitions, per thread or project file. |
  | `info` | `workspace_size_startup_pass_complete` | Root count, total entries, duration. |

**Tests (unit, `#[tokio::test]`, with `#[traced_test]` where logs are asserted):**

- the catalog:
  - tolerates one corrupt `thread.json` and still lists the project's other roots;
  - logs the failure once;
- `resolve_git_workspace` agrees with `inherited_git_workspace`, including cycles and dangling
  parents;
- the startup order: checkouts, then unarchived worktrees by recency, then archived;
- a busy never-measured root goes to the busy lane immediately, even while the background lane is
  blocked on a scripted slow walk;
- busy re-measure happens at `BUSY_INTERVAL`, honours its clamp, and uses *d* as the minimum of the
  last two durations;
- a turn shorter than one tick (`updated_at` bumped, never seen busy) leads to one re-measure after
  `DIRTY_GAP`;
- a thread with only an after-turn running command is busy, and `PersistenceBlocked` alone is not;
- a busy sub-agent marks its owner's worktree and the checkout busy, and a busy main-checkout
  thread marks the checkout busy;
- a refresh request jumps the background queue, an unknown root is rejected, and a duplicate of a
  queued request is a no-op;
- a request for a root being walked (in either lane) is walked again after that walk, and the
  second walk publishes even when unchanged;
- a failure keeps the last walked path when it got nowhere, and records the path it tried
  otherwise;
- a request consumed by the busy lane still publishes an unchanged result;
- a root removed from the catalog is cancelled mid-walk and its result discarded, without a `warn`;
- a root error keeps the previous bytes, logs once, and logs recovery;
- publishing (§4.8):
  - a first measurement and a changed size each change the table and invalidate the root's
    projects (every project sharing a checkout);
  - a walk with identical values leaves the entry untouched, `measured_at` included, and sends
    nothing;
  - a requested walk with identical values publishes new `measured_at` and `attempted_at` and
    invalidates;
  - a requested walk failing with the same error as before publishes a new `attempted_at` only,
    keeping `bytes` and `measured_at`;
  - a repeated identical error sends nothing; a new error text, and recovery, each send one;
  - a catalog update that adds or removes roots rebuilds the table and sends nothing (the monitor,
    while its first walk is still blocked);
  - a project joining an already-measured checkout is announced, one joining an unmeasured one
    is not;
  - the table is replaced before the invalidation is sent;
  - the throttle: the first change goes out at once, and a burst within `PUBLISH_GAP` goes out
    once, when the gap ends, independent of `TICK` (the monitor's timer arm, with a long test
    tick);
- the size table lookups: `None` when not running, "not measured yet" for an unknown owner;
- shutdown returns promptly while a scripted walk blocks (as
  `blocked_path_does_not_block_other_checks_or_shutdown` does), and the walk finds itself
  cancelled;
- only the walker thread's nice value changes (Linux);
- `Default` is not running: lookups give `None`, and refresh gives `Stopped`.

**Outcome:** a complete, tested monitor, not yet spawned.

### M3 — Spawn, thread-list fields, refresh routes, server documentation

**Work:**

- `giskard-proto`: `ThreadSummary::worktree_size` and `ListThreadsResponse::checkout_size` (§6).
- `list_threads` fills them from `state.workspace_sizes`: `worktree_size` for each listed thread
  holding a worktree record, looked up by project id and thread id, and `checkout_size` by
  project id (§3.1).
- The two refresh routes in `routes.rs` (§4.5, §6): load the project and thread, `404` for an
  orphan or a thread of another project, resolve the root with the owner-returning
  `inherited_git_workspace_owner` added to `thread_graph.rs` (the existing
  `inherited_git_workspace` becomes a wrapper over it), then `request_refresh`.
- `AppState` gains a `workspace_sizes: WorkspaceSizeMonitor` field.
- `giskard-server.rs` spawns it next to `DiskUsageMonitor::spawn`, with `state.hub`, and joins its
  task on shutdown the same way.
- `giskard-server-replay` does not spawn it.
- `giskard-testenv`: a `TestServerBuilder` option that spawns the monitor with the real walker and
  busy source, the app's hub, and a short tick, before `build_app`. That needs a public
  `spawn_with_tick` beside `spawn`, since `spawn_with` and its seams are private to the module.

**Docs, in the same change:**

- `docs/api-endpoints.md`: both refresh routes in the highlights list, and the two new fields on
  the thread list response.
- `README.md`: a "Workspace sizes" paragraph in **Storage layout**, covering what is measured,
  when, that it is in-memory only and has no settings, and that it never deletes.
- `docs/git-worktrees.md`:
  - replace the "No disk cap … nothing watches the total" bullet in "v1 limits" with: sizes are
    measured and reported (link to the README paragraph); there is still no cap;
  - add one sentence in "Lifecycle" that an archived thread's worktree keeps its space and still
    shows it.
- `specs/giskard-specification.md`, following its format:
  - bump **Version** to 1.116;
  - add a newest-first amendment at the top, "Workspace size monitoring (1.116)";
  - add a **Changelog (1.115 → 1.116)** block with numbered rules (SZ1…; WS is taken), covering
    R1–R10, the measured roots, scheduling, the thread-list fields, the refresh routes, the
    invalidation rule (only on a change, throttled), the entity-authority exception, no
    persistence, and that `[disk_usage].enabled` governs only the free-space monitor;
  - the UI is described in M4's amendment.
- `config.example.toml`: no change (R10).

**Tests (integration):** `crates/giskard-server/tests/workspace_sizes.rs`, with its `mod` line in
`tests/integration.rs` (the guard test requires it).

- unauthenticated requests get `401` on both refresh routes;
- the default `TestServer` lists threads with neither field, and both refresh routes answer `503`;
- with the monitor spawned, a project with a main-checkout thread, a worktree thread, a sub-agent of
  it, and an archived worktree thread:
  - the thread list eventually shows a measured `worktree_size` (non-zero `bytes`, `path` the
    worktree) on the worktree thread and the archived one, none on the main-checkout thread or the
    sub-agent, and a measured `checkout_size`;
  - a WebSocket client connected after setup has settled (thread creation sends its own
    `thread_catalog_changed`) receives one after a refresh request completes;
  - files added to the archived worktree and a thread refresh request for it show up as larger
    `bytes` and a later `measured_at`;
- refresh routes: `202` for the worktree thread, the sub-agent (its owner's root), the main-checkout
  thread, and the project; `404` for an unknown project, an unknown thread, a thread under another
  project's id, an orphan thread, and a worktree thread created after the monitor's last tick
  (a long test tick); `503` during shutdown;
- the thread route resolves: refreshing a sub-agent re-measures its owner's worktree and not the
  checkout, and refreshing a main-checkout thread the checkout and not the worktree (by
  `attempted_at`);
- not covered by integration tests: that rename and archive responses carry no `worktree_size`.
  The fake harness supports neither operation; `thread_summary` always leaves the field out.

**Outcome:** the server measures every workspace by the agreed rules, and the thread list carries
each worktree's and each checkout's size, kept current by the existing invalidation.

### M4 — User interface

**Work:** §7.

**Tests:**

- Playwright `tests/e2e/tests/workspace-sizes.spec.ts`. It patches the real
  `GET /api/projects/{id}/threads` response (fetch it, then add sizes) rather than replacing it, so
  membership and revisions still reconcile; mocks the refresh routes; and calls
  `refreshKnownThreadLists()` directly to stand in for an invalidation (the classic script's
  top-level functions are reachable, as `disk-usage.spec.ts` calls `refreshAppStatus`):
  - colour at 4.99, 5, 9.99 and 10 GiB;
  - "…" and "?" states, and the error and partial markers;
  - a badge on a worktree thread's row, and none on a main-checkout thread's row;
  - the checkout badge on the project row;
  - an archived thread's badge after expanding Archived;
  - the header badge for a worktree thread, for a sub-agent opened through the Agents popover
    (owner's size and context line), and for a main-checkout thread (the checkout);
  - the popover lists large directories; Re-measure posts the open thread's route, stays disabled
    until a refetch brings a new `attempted_at`, is disabled while "not measured yet", and on a
    `404` or `503` shows a notice and re-enables;
  - hidden on a draft, and everywhere when the list carries no sizes;
  - a size-only refetch keeps an open row menu, an open Agents popover and an in-progress rename,
    and updates the badges, including the renaming row's; a refetch with another change still
    rebuilds; a badge survives a rename (the replay server's scripted harness gains the no-op
    `set_thread_name` it lacked, so a rename can be committed there);
  - a size change at an unchanged `revision` logs no "Conflicting thread snapshots" error;
  - adding a project while lists are cached (`loadProjects()` rebuilds the sidebar) leaves every
    existing project with its rows and its checkout badge;
  - the header badge added to the phone-width overflow check.
- `crates/giskard-server/tests/ui.rs` static checks still pass.
- Regenerate `docs/screenshots/ide-{desktop,mobile}.png` with `tests/e2e/screenshots.sh` if the
  seeded replay UI changes visibly. The replay server does not spawn the monitor, so the badges
  are hidden and no change is expected; regenerate anyway if CSS shifts layout.

**Docs:**

- Spec amendment 1.117, describing the UI (§7), with its changelog block and version bump.
- README: the "Workspace sizes" paragraph names where the badges appear.

**Outcome:** the user sees each worktree's and each checkout's size, coloured, in the thread list.
The open thread's size is in its header, with details and Re-measure one click away.

### M5 — Validation on the target VM

Not code. Run on the VM described in R9, with the M1–M4 build:

1. Record the environment:
   - `cat /sys/block/*/queue/scheduler`;
   - `free -g`, `df -i <data_dir>`, and the filesystem type;
   - `sysctl kernel.sched_autogroup_enabled`, and whether agent processes share the server's
     session (`ps -o sid,pid,cmd`).
2. From the startup pass's `info` log: entries, wall time, and order. Watch `vmstat 5` I/O wait
   while agents build.
3. In steady state with about 10 busy threads:
   - CPU per walker thread (`pidstat -t -p <pid> 5`, thread `giskard-ws-size`);
   - per-root `duration_ms` and lane from the `debug` logs;
   - invalidations per minute (`workspace_size_published`), and the size and server time of one
     `GET /api/projects/{id}/threads` per project.
4. Accuracy: for three roots, compare the badge with `du -sx --block-size=1` taken at the same
   time.
5. Responsiveness: start a large build in a worktree thread, and time how long its badge takes to
   reflect the growth. Target: within `BUSY_INTERVAL` + 2 min.

**Outcome:** measured numbers that confirm or adjust the §4.1 constants, `PUBLISH_GAP` included,
as a small follow-up change. If walking proves too costly even when paced, revisit project quotas
(§2.2) as a separate design.

## 9. Risks

| Risk | Mitigation |
|---|---|
| The cold startup pass competes with agents' I/O on a throttled disk. | 50 % pacing, nice 19, busy roots in their own lane. Measured in M5. |
| A project registered on a huge directory (`~`, `/`) makes a huge checkout walk. | Paced like any other root; the data directory is excluded; documented. |
| Walking evicts useful cache (tens of millions of inodes once per start). | Inherent to measuring without quotas. Happens once per start only. |
| With about 10 busy threads, the main checkout is re-walked every `BUSY_INTERVAL` all day (R6). | It is usually warm, so cheap. Measured in M5. |
| Hard links or reflinks shared across roots are counted in each. | Documented. Matches what `du` reports per directory. |
| A walk stuck on a hung mount. | Dedicated thread, never joined at shutdown. Hung mounts are a fault-only path, and no further defence is built for them. |
| Idle or archived worktrees changed outside Giskard keep their old size until a restart or a Re-measure. | The measured time is shown, and Re-measure is one click (§4.5). |
| Size invalidations make every connected browser refetch every project's thread list, about every 15 s with 20 busy roots (§4.8). | `PUBLISH_GAP`, no publish for unchanged values, and size-only refetches update badges in place (§7). Each `list_threads` reads every `thread.json` of the project, plus a sub-agent's ancestors again, and returns tens of KB at 80 threads. Measured in M5; if it shows, raise `PUBLISH_GAP` or publish only changes visible at the badge's precision. |

## 10. Decisions taken after the review

- **D1 — no off switch.** The monitor always runs; the user does not need one. It does not follow
  `[disk_usage].enabled`, which keeps governing the free-space monitor only (SZ rule in M3's spec
  amendment).
- **D2 — leftover worktree directories are out of scope.** Directories under `worktrees/` that no
  thread record owns any more are not measured or listed. Finding and listing them deserves a
  feature of its own.
- **D3 — a permanently red main checkout is fine.** R3's fixed cutoffs apply to checkouts unchanged.

## 11. Review record

### First review

An independent review (Fable, high effort, 2026-12-11) checked this plan against the code. Changes
made in response:

- dirty roots from `updated_at` replace turn-end detection by diffing ticks, which missed turns
  shorter than a tick;
- intervals are clamped and based on the minimum of the last two walk durations, so one cold walk
  cannot stretch them for half an hour;
- the free-space trigger was dropped: it would make every busy root due at once, and could not
  meet its own latency;
- two lanes, so a cold background walk cannot block busy roots;
- busy includes commands that outlive their turn, and excludes `PersistenceBlocked`;
- tolerant catalog loading, plus a pure, shared resolver;
- checkouts are walked at the repository top level;
- the facts about sub-agent rows and title-element clearing are corrected;
- a `TestServer` hook for the M3 tests;
- the monitor is spawned only in M3;
- spec amendment and changelog format;
- a complete entity-authority accounting;
- the hard-link visit order and memory figure;
- the re-measure button, from the agreed design, restored.

### Redesign: sizes in the thread list

A first implementation of M2 and M3 served sizes from a route of their own,
`GET /api/workspace-sizes`, with every project and worktree owner listed again, matched to the
thread list by `workspace_root` strings in the browser, polled every 60 s, and refreshed through
`POST /api/workspace-sizes/refresh` with a `{project_id, workspace_root}` body. Looking at it
running, it duplicated the project and thread listing and its refresh path. It was withdrawn before
merge in favour of this design:

- sizes ride on the thread list (§2.3, §6), merged like `deletion`;
- the existing `thread_catalog_changed` replaces the poll, sent only when a published value
  changes, and throttled (§4.8);
- refresh routes are addressed by project and thread, and resolved on the server (§4.5);
- busy and walking flags are no longer sent;
- size-only refetches update badges in place (§7).

M1 is unchanged. Of M2, the catalog, scheduler, walker threads and busy source carry over; the wire
snapshot became the size table with change detection, the throttle and the invalidator. The
withdrawn commits are rewritten rather than followed by fixes: this plan replaces the plan commit,
M2 is reworked in place, and M3 is rebuilt, so no commit ever carries the separate route, its wire
types, or its documentation and spec text.

A second review (Fable, high effort) of this redesign led to: sizes kept beside the browser's
revisioned thread projection instead of in it; a precise rule for skipping rebuilds that cannot
leave the sidebar empty or reset the Agents popover; requests during a walk queued again instead
of dropped; `attempted_at` beside `measured_at`; the owner-returning resolver for the refresh
routes; no key check for states only a hand edit can reach; the throttle's timer; one invalidation
per flush; and failure handling for Re-measure.

## 12. Potential follow-ups

Not planned for any milestone. Recorded so they can be decided later.

- **F1 — a strictly read-only catalog.** The catalog reads through `load_project_index`,
  `load_project` and `load_thread`, which go through `read_json_or_quarantine` (`giskard-persist`
  `atomic.rs`). A file that does not parse is renamed to `<name>.corrupt-<timestamp>` on that first
  read (§4.2 step 1). The monitor writes nothing, but this rename is a side effect of reading.
  - What the monitor changes is the timing, not the behaviour. Today a corrupt file is moved
    aside when a reader first touches it, such as `GET /api/projects/{id}/threads` when a project
    is opened. Once the monitor runs, every project and thread file is read every `TICK`, archived
    and never-opened ones included. A corrupt file anywhere is therefore moved aside within one
    tick of server start.
  - It also exercises an existing race far more often. If a file is already corrupt and a valid
    replacement is written atomically between the failed parse and the rename, the valid file is
    the one moved aside. Writes are atomic, so a file only becomes corrupt through a hand edit or a
    disk fault.
  - **The change:** add store reads that do not quarantine, using the existing `read_json`, with
    the same path resolution and metadata-version check as the quarantining ones. Use them for all
    three catalog reads. A corrupt file then becomes a persistent load failure: logged once, with
    its roots keeping their last measurement (§4.2 step 1), and left exactly where it is. Readers
    that quarantine today keep doing so.
  - **Test:** a corrupt `thread.json`, `project.json` and project index are each still at their
    path, with unchanged bytes, after several catalog loads.
- **F2 — invalidations reach only browsers with a WebSocket.** The browser opens a WebSocket only
  while a thread is selected (`connectWs` returns early without `state.threadId`, and a draft tears
  it down). A tab showing no thread, or a draft, gets no `thread_catalog_changed`, so neither new
  threads made elsewhere nor size changes reach it until it loads its lists again. Pre-existing for
  the thread list; sizes inherit it. The project list (`loadProjects()`) is never refreshed from
  outside at all. A fix would keep a socket open for catalog messages whatever is selected.
- **F3 — invalidations name no project.** `thread_catalog_changed` carries no project id, and the
  browser refetches every project it knows on each one. Naming the project would let it refetch
  one list. Pre-existing; size changes make it more frequent.
- **F4 — a list refresh destroys in-progress row edits.** Any applied thread-list response that is
  not size-only still rebuilds the project's rows, closing an open row menu and dropping an inline
  rename. Pre-existing; M4 only keeps size-only refetches from doing it.
- **F5 — a checkout that is also a worktree.** A project created on a thread's worktree directory
  gives both the same root key, and the catalog keeps whichever role it meets first
  (`catalog::build` inserts with `or_insert_with`). The measurement is shared, but the table
  exports it under that role only. The other one is listed as not measured yet (`…`) for the
  server's whole run, and its re-measure route answers `404`. Raised in the PR review. Rare, and the
  setup is odd, so it is documented rather than fixed.
  - **The change:** keep the checkout's projects and the worktree's owners on the catalog root
    separately from the role that decides how it is walked. Export the shared measurement under
    both in `Scheduler::table`, and accept a refresh through either in `RootState::is`.
  - **Test:** in both insertion orders, both the project's `checkout_size` and the owner's
    `worktree_size` carry the measurement, and both refresh routes answer `202`.
