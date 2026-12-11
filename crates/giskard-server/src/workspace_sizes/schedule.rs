//! When each root is walked, and in which lane (plan §4.1–§4.3, §4.5), and what is published of
//! it (§4.8). Synchronous and free of I/O: the monitor task feeds it catalogs, busy threads,
//! finished walks and refresh requests, with the current time, and starts the walks it hands out.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use giskard_core::ids::{ProjectId, ThreadId};
use giskard_proto::{WorkspaceLargeDir, WorkspaceSize};
use tracing::{debug, info, warn};

use super::RootRef;
use super::catalog::{Catalog, CatalogRoot, RootKind};
use super::walk::Measurement;

const BUSY_INTERVAL_FACTOR: u32 = 50;
const BUSY_INTERVAL_MIN: Duration = Duration::from_secs(5 * 60);
const BUSY_INTERVAL_MAX: Duration = Duration::from_secs(15 * 60);
const DIRTY_GAP_FACTOR: u32 = 20;
const DIRTY_GAP_MIN: Duration = Duration::from_secs(60);
const DIRTY_GAP_MAX: Duration = Duration::from_secs(5 * 60);

/// Each lane runs at most one walk, so a cold walk of a huge checkout never holds up busy roots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    Busy,
    Background,
}

impl Lane {
    pub(crate) fn index(self) -> usize {
        match self {
            Lane::Busy => 0,
            Lane::Background => 1,
        }
    }
}

/// A walk the scheduler has started; the monitor runs it and reports back with
/// [`Scheduler::finish`].
#[derive(Debug)]
pub(crate) struct WalkRequest {
    pub(crate) lane: Lane,
    pub(crate) walk_id: u64,
    pub(crate) key: String,
    pub(crate) kind: RootKind,
    pub(crate) cancel: Arc<AtomicBool>,
}

#[derive(Debug)]
pub(crate) enum WalkOutcome {
    Measured {
        path: PathBuf,
        measurement: Measurement,
    },
    /// `path` is the directory it tried to walk, when it got that far.
    Failed {
        path: Option<PathBuf>,
        error: String,
    },
    Cancelled,
}

struct Running {
    walk_id: u64,
    key: String,
    cancel: Arc<AtomicBool>,
    /// Started for a re-measure request, so its result is published even when unchanged (§4.8).
    requested: bool,
}

struct RootState {
    root: CatalogRoot,
    busy: bool,
    walking: Option<Lane>,
    /// Queue position of a pending re-measure request.
    refresh: Option<u64>,
    /// What the thread list shows. Every value but the two times is always the latest: a walk that
    /// changes any of them is published. Its `error` is the latest attempt's.
    shown: WorkspaceSize,
    /// The error changed and is logged on the next catalog update, unless the root is gone by
    /// then: a worktree removed by thread deletion fails its walk without anything being wrong.
    error_unlogged: bool,
    error_logged: bool,
    /// Working time of the last two successful walks, newest first.
    durations: [Option<Duration>; 2],
    last_walk_started: Option<DateTime<Utc>>,
    last_walk_ended: Option<Instant>,
    /// It stopped being busy since its last walk started. A command that outlived its turn bumps
    /// no `updated_at` when it ends, so without this the end of a long build would not be
    /// measured until the next activity.
    settled: bool,
}

impl RootState {
    fn new(root: CatalogRoot) -> Self {
        Self {
            root,
            busy: false,
            walking: None,
            refresh: None,
            shown: WorkspaceSize::default(),
            error_unlogged: false,
            error_logged: false,
            durations: [None; 2],
            last_walk_started: None,
            last_walk_ended: None,
            settled: false,
        }
    }

    /// *d* in plan §4.1: the shorter of the last two walks, so one slow cold walk stops counting
    /// once a warm one follows.
    fn reference_duration(&self) -> Option<Duration> {
        self.durations.iter().flatten().min().copied()
    }

    fn busy_due(&self) -> Option<Instant> {
        self.last_walk_ended.map(|ended| {
            ended
                + scaled(
                    self.reference_duration(),
                    BUSY_INTERVAL_FACTOR,
                    BUSY_INTERVAL_MIN,
                    BUSY_INTERVAL_MAX,
                )
        })
    }

    /// When a root with activity newer than its last walk, or that stopped being busy since, is
    /// due, if it is either.
    fn dirty_due(&self) -> Option<Instant> {
        let started = self.last_walk_started?;
        if !self.settled
            && self
                .root
                .latest_activity
                .is_none_or(|activity| activity <= started)
        {
            return None;
        }
        Some(
            self.last_walk_ended?
                + scaled(
                    self.reference_duration(),
                    DIRTY_GAP_FACTOR,
                    DIRTY_GAP_MIN,
                    DIRTY_GAP_MAX,
                ),
        )
    }

    fn owner(&self) -> Option<ThreadId> {
        match &self.root.kind {
            RootKind::Worktree { owner, .. } => Some(*owner),
            RootKind::Checkout { .. } => None,
        }
    }

    /// The first project it is listed under, for logs; a shared checkout has several.
    fn project_id(&self) -> Option<ProjectId> {
        self.root.projects.first().copied()
    }

    fn is(&self, project_id: ProjectId, root: RootRef) -> bool {
        let kind_matches = match (&self.root.kind, root) {
            (RootKind::Checkout { .. }, RootRef::Checkout) => true,
            (RootKind::Worktree { owner, .. }, RootRef::Worktree(wanted)) => *owner == wanted,
            _ => false,
        };
        kind_matches && self.root.projects.contains(&project_id)
    }

    /// Publishes `next` when a value the thread list shows differs from what it shows now, or
    /// when the walk was requested. A walk that only confirms the shown values changes nothing,
    /// times included, so the table and every browser holding it agree (§4.8).
    fn publish(&mut self, next: WorkspaceSize, requested: bool) -> bool {
        let same_values = WorkspaceSize {
            measured_at: self.shown.measured_at,
            attempted_at: self.shown.attempted_at,
            ..next.clone()
        } == self.shown;
        if same_values && !requested {
            return false;
        }
        self.shown = next;
        true
    }
}

fn scaled(reference: Option<Duration>, factor: u32, min: Duration, max: Duration) -> Duration {
    reference.map_or(min, |reference| {
        reference.saturating_mul(factor).clamp(min, max)
    })
}

struct StartupPass {
    started: Instant,
    entries: u64,
}

/// What the thread list shows of every root (plan §4.8, §6), replaced whole on every change.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct SizeTable {
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: A read-only copy of `Scheduler::roots` (see there), keyed the way `list_threads` asks.
    // Source of truth: `Scheduler::roots`, itself derived from the filesystem; never persisted.
    // Structural reason: Request handlers cannot reach the monitor task's state; this is what it
    //   publishes for them.
    // Synchronization: Built by the monitor task and replaced whole through a `watch`.
    // Invalidation/removal: Rebuilt from `Scheduler::roots` whenever a root is added, removed or
    //   changes what it shows.
    projects: HashMap<ProjectId, ProjectSizes>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct ProjectSizes {
    checkout: Option<WorkspaceSize>,
    // ENTITY-AUTHORITY-EXCEPTION: part of `SizeTable` (see `SizeTable::projects`), keyed by the
    // thread holding each worktree record.
    worktrees: HashMap<ThreadId, WorkspaceSize>,
}

impl SizeTable {
    pub(crate) fn get(&self, project_id: ProjectId, root: RootRef) -> Option<&WorkspaceSize> {
        let project = self.projects.get(&project_id)?;
        match root {
            RootRef::Checkout => project.checkout.as_ref(),
            RootRef::Worktree(owner) => project.worktrees.get(&owner),
        }
    }
}

/// What a catalog update changed in the table.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct CatalogUpdate {
    /// A root was added or removed, or the projects listing one changed: the table must be
    /// rebuilt. A new root shows "not measured yet", as the list does for a root it lacks, and a
    /// removed one belongs to a thread or project no longer listed, so neither is announced.
    pub(crate) roots_changed: bool,
    /// Projects that now list an already-measured root, such as a project created on a directory
    /// another project's checkout covers. Their lists show a size they did not, so they are
    /// announced like a finished walk's.
    pub(crate) joined: Vec<ProjectId>,
}

pub(crate) struct Scheduler {
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Hold the last disk-usage measurement of each workspace directory (worktree or checkout).
    // Source of truth: The filesystem; this is a derived, best-effort projection, never persisted.
    // Structural reason: Archived and never-opened threads have no published ThreadAuthority, yet
    //   must be measured (R5), and a project's checkout belongs to no single thread. A walk
    //   outlives any request and must be cancellable when its root goes away. Thread lists read
    //   the result the way they read ThreadDeletionService's records.
    // Synchronization: Owned by the single monitor task; readers get the published `SizeTable`
    //   through a `watch`.
    // Invalidation/removal: Each catalog update drops roots no longer in the store, unless a load
    //   failure may be hiding them.
    roots: HashMap<String, RootState>,
    lanes: [Option<Running>; 2],
    next_walk_id: u64,
    next_refresh: u64,
    /// Until every root has been walked once after start.
    startup: Option<StartupPass>,
    updated: bool,
}

impl Scheduler {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            roots: HashMap::new(),
            lanes: [None, None],
            next_walk_id: 0,
            next_refresh: 0,
            startup: Some(StartupPass {
                started: now,
                entries: 0,
            }),
            updated: false,
        }
    }

    /// Takes in a freshly loaded catalog and the threads busy right now (plan §4.2 steps 1–5),
    /// and says how the table changed (§4.8).
    pub(crate) fn update(
        &mut self,
        catalog: Catalog,
        busy: &HashSet<ThreadId>,
        now: Instant,
    ) -> CatalogUpdate {
        let mut busy_roots = HashSet::new();
        for thread in busy {
            if let Some(place) = catalog.threads.get(thread) {
                busy_roots.insert(place.root.as_str());
                busy_roots.insert(place.checkout.as_str());
            }
        }
        let before = self.roots.len();
        let lanes = &mut self.lanes;
        self.roots.retain(|key, state| {
            if catalog.roots.contains_key(key) || catalog.may_hide(&state.root) {
                return true;
            }
            // The only way a root leaves (§4.2 step 2): a walk in progress is abandoned, and its
            // lane is free at once, even if the walk is stuck in a system call.
            if let Some(lane) = state.walking
                && let Some(running) = lanes[lane.index()].take()
            {
                running.cancel.store(true, Ordering::Relaxed);
            }
            debug!(action = "workspace_size_root_removed",
                project_id = state.project_id().map(tracing::field::display),
                thread_id = state.owner().map(tracing::field::display), workspace_root = %key,
                "workspace no longer in the store; its size is dropped");
            false
        });
        let mut update = CatalogUpdate {
            roots_changed: self.roots.len() != before,
            joined: Vec::new(),
        };
        for (key, root) in &catalog.roots {
            let state = self.roots.entry(key.clone()).or_insert_with(|| {
                update.roots_changed = true;
                RootState::new(root.clone())
            });
            // The projects sharing a checkout decide where the table lists it. One joining a
            // checkout already measured shows a size where its list showed none.
            if state.root.projects != root.projects {
                update.roots_changed = true;
                if state.shown != WorkspaceSize::default() {
                    update.joined.extend(
                        root.projects
                            .iter()
                            .filter(|project| !state.root.projects.contains(project)),
                    );
                }
            }
            state.root = root.clone();
        }
        // A root kept only because a load failure may hide it has no known busy thread.
        for (key, state) in &mut self.roots {
            let busy = busy_roots.contains(key.as_str());
            if state.busy && !busy {
                state.settled = true;
            }
            state.busy = busy;
        }
        for (key, state) in &mut self.roots {
            if !state.error_unlogged {
                continue;
            }
            state.error_unlogged = false;
            state.error_logged = true;
            if let Some(error) = &state.shown.error {
                warn!(action = "workspace_size_failed",
                    project_id = state.project_id().map(tracing::field::display), thread_id = state.owner().map(tracing::field::display), workspace_root = %key,
                    path = state.shown.path.as_deref(), %error, "could not measure a workspace; its last size is kept");
            }
        }
        // A first catalog without the project index lists nothing: the startup pass has not
        // started.
        self.updated |= !catalog.index_failed;
        self.check_startup(now);
        update
    }

    /// Queues a re-measure at the head of the background lane (§4.5). False for an unknown root.
    /// A root already queued stays as it is; one being walked is walked again after that walk,
    /// which may have counted what the user has just deleted.
    pub(crate) fn request_refresh(&mut self, project_id: ProjectId, root: RootRef) -> bool {
        let Some(state) = self
            .roots
            .values_mut()
            .find(|state| state.is(project_id, root))
        else {
            return false;
        };
        if state.refresh.is_none() {
            state.refresh = Some(self.next_refresh);
            self.next_refresh += 1;
        }
        true
    }

    /// Starts what is due in each idle lane.
    pub(crate) fn next_walks(&mut self, now: Instant, wall: DateTime<Utc>) -> Vec<WalkRequest> {
        let mut started = Vec::new();
        if self.lanes[Lane::Busy.index()].is_none()
            && let Some(key) = self.pick_busy(now)
        {
            started.extend(self.start(Lane::Busy, key, wall));
        }
        if self.lanes[Lane::Background.index()].is_none()
            && let Some(key) = self.pick_background(now)
        {
            started.extend(self.start(Lane::Background, key, wall));
        }
        started
    }

    /// Busy roots due by `BUSY_INTERVAL`, never-measured ones first, then the longest overdue.
    fn pick_busy(&self, now: Instant) -> Option<String> {
        self.roots
            .iter()
            .filter(|(_, state)| state.busy && state.walking.is_none())
            .filter_map(|(key, state)| match state.busy_due() {
                None => Some(((0, None), key)),
                Some(due) if due <= now => Some(((1, Some(due)), key)),
                Some(_) => None,
            })
            .min()
            .map(|(_, key)| key.clone())
    }

    /// Refresh requests, then dirty roots that are due, then never-measured roots (§4.3).
    fn pick_background(&self, now: Instant) -> Option<String> {
        let idle = || {
            self.roots
                .iter()
                .filter(|(_, state)| state.walking.is_none())
        };
        if let Some((_, key)) = idle()
            .filter_map(|(key, state)| Some((state.refresh?, key)))
            .min()
        {
            return Some(key.clone());
        }
        if let Some((_, key)) = idle()
            .filter(|(_, state)| !state.busy)
            .filter_map(|(key, state)| Some((state.dirty_due().filter(|due| *due <= now)?, key)))
            .min()
        {
            return Some(key.clone());
        }
        idle()
            .filter(|(_, state)| !state.busy && state.last_walk_ended.is_none())
            .min_by_key(|(key, state)| {
                let rank = match state.root.kind {
                    RootKind::Checkout { .. } => 0,
                    RootKind::Worktree {
                        archived: false, ..
                    } => 1,
                    RootKind::Worktree { archived: true, .. } => 2,
                };
                (rank, std::cmp::Reverse(state.root.latest_activity), *key)
            })
            .map(|(key, _)| key.clone())
    }

    fn start(&mut self, lane: Lane, key: String, wall: DateTime<Utc>) -> Option<WalkRequest> {
        let state = self.roots.get_mut(&key)?;
        state.walking = Some(lane);
        // Whichever lane picks it up, the walk answers a pending request.
        let requested = state.refresh.take().is_some();
        state.settled = false;
        state.last_walk_started = Some(wall);
        let kind = state.root.kind.clone();
        let walk_id = self.next_walk_id;
        self.next_walk_id += 1;
        let cancel = Arc::new(AtomicBool::new(false));
        self.lanes[lane.index()] = Some(Running {
            walk_id,
            key: key.clone(),
            cancel: cancel.clone(),
            requested,
        });
        Some(WalkRequest {
            lane,
            walk_id,
            key,
            kind,
            cancel,
        })
    }

    /// Records a finished walk, and returns the projects whose shown values it changed (empty when
    /// nothing changed). A walk whose lane was freed under it (its root was removed) is discarded.
    pub(crate) fn finish(
        &mut self,
        lane: Lane,
        walk_id: u64,
        outcome: WalkOutcome,
        now: Instant,
        wall: DateTime<Utc>,
    ) -> Vec<ProjectId> {
        let slot = &mut self.lanes[lane.index()];
        if slot
            .as_ref()
            .is_none_or(|running| running.walk_id != walk_id)
        {
            debug!(
                action = "workspace_size_walk_discarded",
                ?lane,
                walk_id,
                "discarded the late result of a walk whose workspace was removed"
            );
            return Vec::new();
        }
        let Some(running) = slot.take() else {
            return Vec::new();
        };
        let Some(state) = self.roots.get_mut(&running.key) else {
            return Vec::new();
        };
        state.walking = None;
        let changed = match outcome {
            WalkOutcome::Measured { path, measurement } => {
                // A failure waits for the next catalog to be logged, so a root deleted in between
                // goes unreported. This walk proves the root is still there: report the failure
                // now, or a retry succeeding before that tick would leave no record of it.
                if state.error_unlogged
                    && let Some(error) = &state.shown.error
                {
                    warn!(action = "workspace_size_failed",
                        project_id = state.project_id().map(tracing::field::display),
                        thread_id = state.owner().map(tracing::field::display),
                        workspace_root = %running.key, path = state.shown.path.as_deref(), %error,
                        "could not measure a workspace; its last size is kept");
                    state.error_logged = true;
                }
                if state.shown.error.is_some() && state.error_logged {
                    info!(action = "workspace_size_recovered",
                        project_id = state.project_id().map(tracing::field::display),
                        thread_id = state.owner().map(tracing::field::display),
                        workspace_root = %running.key, path = %path.display(),
                        "measuring a workspace works again");
                }
                state.error_unlogged = false;
                state.error_logged = false;
                state.durations = [Some(measurement.duration), state.durations[0]];
                // The startup pass counts each root's first walk, not busy or requested re-walks
                // that happen while it lasts.
                if state.last_walk_ended.is_none()
                    && let Some(startup) = &mut self.startup
                {
                    startup.entries += measurement.entries;
                }
                state.last_walk_ended = Some(now);
                let changed = state.publish(
                    WorkspaceSize {
                        path: Some(path.display().to_string()),
                        bytes: Some(measurement.bytes),
                        measured_at: Some(wall),
                        attempted_at: Some(wall),
                        partial: measurement.unreadable_dirs > 0,
                        unreadable_dirs: measurement.unreadable_dirs,
                        error: None,
                        large_dirs: measurement
                            .large_dirs
                            .into_iter()
                            .map(|dir| WorkspaceLargeDir {
                                path: dir.path.display().to_string(),
                                bytes: dir.bytes,
                            })
                            .collect(),
                    },
                    running.requested,
                );
                debug!(action = "workspace_size_measured",
                    project_id = state.project_id().map(tracing::field::display),
                    thread_id = state.owner().map(tracing::field::display),
                    path = state.shown.path.as_deref(), bytes = measurement.bytes, entries = measurement.entries,
                    duration_ms = u64::try_from(measurement.duration.as_millis()).unwrap_or(u64::MAX),
                    unreadable_dirs = measurement.unreadable_dirs, lane = ?lane, changed, "measured a workspace");
                changed
            }
            WalkOutcome::Failed { path, error } => {
                if state.shown.error.as_ref() != Some(&error) {
                    state.error_unlogged = true;
                }
                state.last_walk_ended = Some(now);
                let next = WorkspaceSize {
                    path: path
                        .map(|path| path.display().to_string())
                        .or_else(|| state.shown.path.clone()),
                    attempted_at: Some(wall),
                    error: Some(error),
                    ..state.shown.clone()
                };
                state.publish(next, running.requested)
            }
            // Not reached in practice: removing a root frees its lane first, and shutdown cancels
            // walks after the monitor stops reading results.
            WalkOutcome::Cancelled => false,
        };
        let projects = if changed {
            state.root.projects.clone()
        } else {
            Vec::new()
        };
        self.check_startup(now);
        projects
    }

    /// Raises every running walk's cancellation flag, for shutdown.
    pub(crate) fn cancel_all(&self) {
        for running in self.lanes.iter().flatten() {
            running.cancel.store(true, Ordering::Relaxed);
        }
    }

    fn check_startup(&mut self, now: Instant) {
        if !self.updated
            || self
                .roots
                .values()
                .any(|state| state.last_walk_ended.is_none())
        {
            return;
        }
        if let Some(startup) = self.startup.take() {
            info!(
                action = "workspace_size_startup_pass_complete",
                roots = self.roots.len(),
                entries = startup.entries,
                duration_ms =
                    u64::try_from(now.saturating_duration_since(startup.started).as_millis())
                        .unwrap_or(u64::MAX),
                "measured every workspace once"
            );
        }
    }

    /// The published table (plan §4.8): each project's checkout, and its worktrees by owner. A
    /// checkout shared by several projects is listed under each.
    pub(crate) fn table(&self) -> SizeTable {
        let mut table = SizeTable::default();
        for state in self.roots.values() {
            for project_id in &state.root.projects {
                let project = table.projects.entry(*project_id).or_default();
                match &state.root.kind {
                    RootKind::Checkout { .. } => project.checkout = Some(state.shown.clone()),
                    RootKind::Worktree { owner, .. } => {
                        project.worktrees.insert(*owner, state.shown.clone());
                    }
                }
            }
        }
        table
    }
}

#[cfg(test)]
mod tests {
    use super::super::catalog::tests::{sub_agent, thread, with_worktree};
    use super::super::catalog::{LoadedProject, build};
    use super::*;
    use giskard_core::ids::ProjectId;
    use giskard_persist::store::ThreadFile;
    use tracing_test::traced_test;

    fn measured(bytes: u64, duration: Duration) -> WalkOutcome {
        WalkOutcome::Measured {
            path: "/walked".into(),
            measurement: Measurement {
                bytes,
                entries: 10,
                unreadable_dirs: 0,
                large_dirs: Vec::new(),
                duration,
            },
        }
    }

    fn catalog(project: ProjectId, threads: Vec<ThreadFile>) -> Catalog {
        build(vec![LoadedProject {
            id: project,
            workspace_root: "/repo".into(),
            threads,
        }])
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// Starts exactly one walk now and finishes it at once with `outcome`; returns its root.
    fn walk(scheduler: &mut Scheduler, now: Instant, lane: Lane, outcome: WalkOutcome) -> String {
        let walks = scheduler.next_walks(now, Utc::now());
        assert_eq!(walks.len(), 1, "expected one walk, got {walks:?}");
        assert_eq!(walks[0].lane, lane);
        scheduler.finish(lane, walks[0].walk_id, outcome, now, Utc::now());
        walks[0].key.clone()
    }

    /// What the thread list shows of the root `key`.
    fn shown<'a>(scheduler: &'a Scheduler, key: &str) -> &'a WorkspaceSize {
        &scheduler.roots[key].shown
    }

    fn busy(scheduler: &Scheduler, key: &str) -> bool {
        scheduler.roots[key].busy
    }

    fn walking(scheduler: &Scheduler, key: &str) -> bool {
        scheduler.roots[key].walking.is_some()
    }

    #[test]
    fn startup_walks_checkouts_then_recent_worktrees_then_archived_ones() {
        let project = ProjectId::new();
        let base = Utc::now();
        let [old, recent, archived] = std::array::from_fn(|_| ThreadId::new());
        let mut old_file = with_worktree(thread(old, project), "/wt/old");
        old_file.updated_at = base - chrono::Duration::hours(2);
        let mut recent_file = with_worktree(thread(recent, project), "/wt/recent");
        recent_file.updated_at = base - chrono::Duration::hours(1);
        let mut archived_file = with_worktree(thread(archived, project), "/wt/archived");
        archived_file.updated_at = base;
        archived_file.archived = true;
        let t0 = Instant::now();
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(
            catalog(project, vec![old_file, recent_file, archived_file]),
            &HashSet::new(),
            t0,
        );
        let order: Vec<_> = (0..4)
            .map(|_| walk(&mut scheduler, t0, Lane::Background, measured(1, secs(1))))
            .collect();
        assert_eq!(order, ["/repo", "/wt/recent", "/wt/old", "/wt/archived"]);
        assert!(scheduler.next_walks(t0 + secs(3600), base).is_empty());
    }

    #[test]
    fn a_busy_root_is_walked_at_once_beside_a_long_background_walk() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let threads = vec![with_worktree(thread(worker, project), "/wt/worker")];
        let t0 = Instant::now();
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(catalog(project, threads.clone()), &HashSet::new(), t0);
        let cold = scheduler.next_walks(t0, Utc::now());
        assert_eq!(cold.len(), 1);
        assert_eq!(
            (cold[0].lane, cold[0].key.as_str()),
            (Lane::Background, "/repo")
        );

        scheduler.update(
            catalog(project, threads),
            &HashSet::from([worker]),
            t0 + secs(30),
        );
        let walks = scheduler.next_walks(t0 + secs(30), Utc::now());
        assert_eq!(walks.len(), 1);
        assert_eq!(
            (walks[0].lane, walks[0].key.as_str()),
            (Lane::Busy, "/wt/worker")
        );
        assert!(walking(&scheduler, "/repo") && busy(&scheduler, "/repo"));
        assert!(walking(&scheduler, "/wt/worker"));
    }

    #[test]
    fn busy_roots_are_rewalked_by_an_interval_scaled_from_the_shorter_of_two_walks() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let threads = vec![thread(worker, project)];
        let busy = HashSet::from([worker]);
        let mut now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        scheduler.update(catalog(project, threads.clone()), &busy, now);
        // (duration of the walk, interval before the next one)
        for (duration, interval) in [
            (secs(1), secs(300)),  // 50 s, raised to the 5 min floor
            (secs(10), secs(300)), // min(10 s, 1 s)
            (secs(12), secs(500)), // min(12 s, 10 s) × 50
            (secs(60), secs(600)), // min(60 s, 12 s) × 50
            (secs(30), secs(900)), // min(30 s, 60 s) × 50, capped at 15 min
        ] {
            scheduler.update(catalog(project, threads.clone()), &busy, now);
            walk(&mut scheduler, now, Lane::Busy, measured(1, duration));
            assert!(
                scheduler
                    .next_walks(now + interval - secs(1), Utc::now())
                    .is_empty()
            );
            now += interval;
        }
        walk(&mut scheduler, now, Lane::Busy, measured(1, secs(1)));
    }

    #[test]
    fn a_turn_between_two_ticks_leads_to_one_rewalk_after_the_dirty_gap() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let mut file = thread(worker, project);
        let t0 = Instant::now();
        let w0 = file.updated_at + chrono::Duration::seconds(1);
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(catalog(project, vec![file.clone()]), &HashSet::new(), t0);
        let walks = scheduler.next_walks(t0, w0);
        scheduler.finish(
            Lane::Background,
            walks[0].walk_id,
            measured(1, secs(2)),
            t0,
            w0,
        );

        // Never seen busy; only the committed turn's `updated_at` shows it ran.
        file.updated_at = w0 + chrono::Duration::seconds(20);
        scheduler.update(
            catalog(project, vec![file.clone()]),
            &HashSet::new(),
            t0 + secs(30),
        );
        assert!(scheduler.next_walks(t0 + secs(59), w0).is_empty());
        let walks = scheduler.next_walks(t0 + secs(60), w0 + chrono::Duration::seconds(60));
        assert_eq!(
            (walks[0].lane, walks[0].key.as_str()),
            (Lane::Background, "/repo")
        );
        scheduler.finish(
            Lane::Background,
            walks[0].walk_id,
            measured(1, secs(2)),
            t0 + secs(61),
            w0,
        );
        scheduler.update(catalog(project, vec![file]), &HashSet::new(), t0 + secs(90));
        assert!(scheduler.next_walks(t0 + secs(3600), w0).is_empty());
    }

    /// A busy root's activity is the busy timer's business; the dirty gap is shorter and would
    /// re-walk it more often than `BUSY_INTERVAL` allows.
    #[test]
    fn a_busy_root_is_left_to_the_busy_lane() {
        let project = ProjectId::new();
        let [worker, other] = std::array::from_fn(|_| ThreadId::new());
        let mut other_file = thread(other, project);
        let t0 = Instant::now();
        let w0 = Utc::now() + chrono::Duration::seconds(1);
        let busy = HashSet::from([worker]);
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(
            catalog(project, vec![thread(worker, project), other_file.clone()]),
            &busy,
            t0,
        );
        let walks = scheduler.next_walks(t0, w0);
        assert_eq!(walks.len(), 1);
        assert_eq!(walks[0].lane, Lane::Busy);
        scheduler.finish(Lane::Busy, walks[0].walk_id, measured(1, secs(1)), t0, w0);

        // Two busy roots never measured: both wait for the busy lane.
        let mut cold = Scheduler::new(t0);
        let owner = ThreadId::new();
        cold.update(
            catalog(
                project,
                vec![with_worktree(thread(owner, project), "/wt/owner")],
            ),
            &HashSet::from([owner]),
            t0,
        );
        let walks = cold.next_walks(t0, w0);
        assert_eq!(
            walks.len(),
            1,
            "the background lane leaves busy roots alone"
        );
        assert_eq!(walks[0].lane, Lane::Busy);

        // Another thread of the project commits a turn: the busy checkout is dirty too.
        other_file.updated_at = w0 + chrono::Duration::seconds(5);
        scheduler.update(
            catalog(project, vec![thread(worker, project), other_file]),
            &busy,
            t0 + secs(30),
        );
        assert!(scheduler.next_walks(t0 + secs(299), w0).is_empty());
        let walks = scheduler.next_walks(t0 + secs(300), w0);
        assert_eq!(walks[0].lane, Lane::Busy);
    }

    #[test]
    fn a_busy_thread_marks_where_it_works_and_its_checkout() {
        let project = ProjectId::new();
        let [owner, helper, main, idle] = std::array::from_fn(|_| ThreadId::new());
        let threads = vec![
            with_worktree(thread(owner, project), "/wt/owner"),
            sub_agent(thread(helper, project), owner),
            thread(main, project),
            with_worktree(thread(idle, project), "/wt/idle"),
        ];
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        let busy_roots = |scheduler: &Scheduler| {
            let mut busy: Vec<_> = ["/repo", "/wt/owner", "/wt/idle"]
                .into_iter()
                .filter(|key| busy(scheduler, key))
                .collect();
            busy.sort();
            busy
        };
        scheduler.update(
            catalog(project, threads.clone()),
            &HashSet::from([helper]),
            now,
        );
        assert_eq!(busy_roots(&scheduler), ["/repo", "/wt/owner"]);
        scheduler.update(
            catalog(project, threads.clone()),
            &HashSet::from([main]),
            now,
        );
        assert_eq!(busy_roots(&scheduler), ["/repo"]);
        scheduler.update(catalog(project, threads), &HashSet::new(), now);
        assert!(busy_roots(&scheduler).is_empty());
    }

    #[test]
    fn a_refresh_request_jumps_the_background_queue_once() {
        let project = ProjectId::new();
        let [first, second] = std::array::from_fn(|_| ThreadId::new());
        let threads = vec![
            with_worktree(thread(first, project), "/wt/first"),
            with_worktree(thread(second, project), "/wt/second"),
        ];
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        scheduler.update(catalog(project, threads), &HashSet::new(), now);
        assert_eq!(
            walk(&mut scheduler, now, Lane::Background, measured(1, secs(1))),
            "/repo"
        );

        assert!(!scheduler.request_refresh(project, RootRef::Worktree(ThreadId::new())));
        assert!(!scheduler.request_refresh(ProjectId::new(), RootRef::Checkout));
        assert!(!scheduler.request_refresh(ProjectId::new(), RootRef::Worktree(first)));
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        // Ahead of both never-measured worktrees, and only once despite the duplicate.
        assert_eq!(
            walk(&mut scheduler, now, Lane::Background, measured(1, secs(1))),
            "/repo"
        );
        let next = walk(&mut scheduler, now, Lane::Background, measured(1, secs(1)));
        let (walked, other) = match next.as_str() {
            "/wt/first" => (first, "/wt/second"),
            _ => (second, "/wt/first"),
        };
        // A measured worktree, requested, goes ahead of the one never measured.
        assert!(scheduler.request_refresh(project, RootRef::Worktree(walked)));
        assert_eq!(
            walk(&mut scheduler, now, Lane::Background, measured(1, secs(1))),
            next
        );
        assert_eq!(
            walk(&mut scheduler, now, Lane::Background, measured(1, secs(1))),
            other
        );
        assert!(scheduler.next_walks(now, Utc::now()).is_empty());
    }

    /// The walk in progress may already have counted what the user has just deleted.
    #[test]
    fn a_request_for_a_root_being_walked_walks_it_again_afterwards() {
        let project = ProjectId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now);
        let walks = scheduler.next_walks(now, Utc::now());
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        assert!(
            scheduler.next_walks(now, Utc::now()).is_empty(),
            "one walk of a root at a time"
        );
        scheduler.finish(
            Lane::Background,
            walks[0].walk_id,
            measured(7, secs(1)),
            now,
            Utc::now(),
        );
        let later = Utc::now() + chrono::Duration::seconds(1);
        let walks = scheduler.next_walks(now, later);
        assert_eq!(walks.len(), 1);
        let changed = scheduler.finish(
            Lane::Background,
            walks[0].walk_id,
            measured(7, secs(1)),
            now,
            later,
        );
        assert_eq!(
            changed,
            [project],
            "a requested walk publishes, unchanged or not"
        );
        assert_eq!(shown(&scheduler, "/repo").measured_at, Some(later));
        assert!(scheduler.next_walks(now, Utc::now()).is_empty());
    }

    /// Whichever lane picks a requested root up, the walk answers the request.
    #[test]
    fn a_request_answered_by_the_busy_lane_still_publishes() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let threads = vec![thread(worker, project)];
        let busy = HashSet::from([worker]);
        let t0 = Instant::now();
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(catalog(project, threads), &busy, t0);
        walk(&mut scheduler, t0, Lane::Busy, measured(3, secs(1)));
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        // Due on the busy timer too; the busy lane picks first, so it answers the request.
        let later = t0 + secs(300);
        let walks = scheduler.next_walks(later, Utc::now());
        assert_eq!(walks.len(), 1);
        let changed = scheduler.finish(
            walks[0].lane,
            walks[0].walk_id,
            measured(3, secs(1)),
            later,
            Utc::now(),
        );
        assert_eq!(changed, [project]);
        assert!(scheduler.next_walks(later, Utc::now()).is_empty());
    }

    #[test]
    #[traced_test]
    fn a_removed_root_is_cancelled_and_dropped_without_a_warning() {
        let project = ProjectId::new();
        let [gone, failed] = std::array::from_fn(|_| ThreadId::new());
        let mut failed_file = with_worktree(thread(failed, project), "/wt/failed");
        failed_file.updated_at += chrono::Duration::seconds(1);
        let threads = vec![
            with_worktree(thread(gone, project), "/wt/gone"),
            failed_file,
        ];
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        scheduler.update(catalog(project, threads), &HashSet::new(), now);
        walk(&mut scheduler, now, Lane::Background, measured(1, secs(1)));
        // One worktree's walk fails because it is being deleted; the other is mid-walk.
        let failing = walk(
            &mut scheduler,
            now,
            Lane::Background,
            WalkOutcome::Failed {
                path: None,
                error: "No such file or directory".into(),
            },
        );
        let running = scheduler.next_walks(now, Utc::now()).remove(0);
        assert_eq!(failing, "/wt/failed");
        assert_eq!(running.key, "/wt/gone");

        let newcomer = ThreadId::new();
        let remaining = vec![with_worktree(thread(newcomer, project), "/wt/new")];
        scheduler.update(catalog(project, remaining), &HashSet::new(), now);
        assert!(running.cancel.load(Ordering::Relaxed));
        let table = scheduler.table();
        assert!(table.get(project, RootRef::Worktree(gone)).is_none());
        assert!(table.get(project, RootRef::Worktree(failed)).is_none());
        assert!(table.get(project, RootRef::Worktree(newcomer)).is_some());
        // The lane is free at once, before the abandoned walk returns.
        let next = scheduler.next_walks(now, Utc::now());
        assert_eq!(next.len(), 1);
        assert_eq!(
            (next[0].lane, next[0].key.as_str()),
            (Lane::Background, "/wt/new")
        );
        // Its late result is discarded and leaves the new walk alone.
        scheduler.finish(
            Lane::Background,
            running.walk_id,
            measured(9, secs(1)),
            now,
            Utc::now(),
        );
        assert!(
            scheduler
                .table()
                .get(project, RootRef::Worktree(gone))
                .is_none()
        );
        assert!(walking(&scheduler, "/wt/new"));
        assert!(!logs_contain("workspace_size_failed"));
    }

    #[test]
    fn the_longest_overdue_busy_root_goes_first() {
        let project = ProjectId::new();
        let [first, second] = std::array::from_fn(|_| ThreadId::new());
        let threads = vec![
            with_worktree(thread(first, project), "/wt/a"),
            with_worktree(thread(second, project), "/wt/b"),
        ];
        let busy = HashSet::from([first, second]);
        let t0 = Instant::now();
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(catalog(project, threads), &busy, t0);
        // Never measured, so in key order; the slow checkout walk makes it due last.
        for (offset, key, duration) in [(0, "/repo", 12), (10, "/wt/a", 1), (20, "/wt/b", 1)] {
            let at = t0 + secs(offset);
            assert_eq!(
                walk(&mut scheduler, at, Lane::Busy, measured(1, secs(duration))),
                key
            );
        }
        // Due at t0 + 600 s, 310 s and 320 s: overdue order, not key order.
        let late = t0 + secs(3600);
        let order: Vec<_> = (0..3)
            .map(|_| walk(&mut scheduler, late, Lane::Busy, measured(1, secs(12))))
            .collect();
        assert_eq!(order, ["/wt/a", "/wt/b", "/repo"]);
    }

    #[test]
    fn the_dirty_gap_scales_with_the_walk_and_is_capped() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let mut file = thread(worker, project);
        // (duration of the walk, dirty gap after it)
        for (duration, gap) in [
            (secs(1), secs(60)),
            (secs(6), secs(120)),
            (secs(60), secs(300)),
        ] {
            let t0 = Instant::now();
            let w0 = file.updated_at + chrono::Duration::seconds(1);
            let mut scheduler = Scheduler::new(t0);
            scheduler.update(catalog(project, vec![file.clone()]), &HashSet::new(), t0);
            let walks = scheduler.next_walks(t0, w0);
            scheduler.finish(
                Lane::Background,
                walks[0].walk_id,
                measured(1, duration),
                t0,
                w0,
            );
            file.updated_at = w0 + chrono::Duration::seconds(5);
            scheduler.update(catalog(project, vec![file.clone()]), &HashSet::new(), t0);
            assert!(
                scheduler.next_walks(t0 + gap - secs(1), w0).is_empty(),
                "{gap:?}"
            );
            assert_eq!(scheduler.next_walks(t0 + gap, w0).len(), 1, "{gap:?}");
        }
    }

    /// A command that outlived its turn ends without bumping `updated_at`; the build it ran must
    /// still be measured once it is done.
    #[test]
    fn a_root_that_stops_being_busy_gets_one_more_walk() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let threads = vec![thread(worker, project)];
        let t0 = Instant::now();
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(
            catalog(project, threads.clone()),
            &HashSet::from([worker]),
            t0,
        );
        walk(&mut scheduler, t0, Lane::Busy, measured(1, secs(1)));
        scheduler.update(
            catalog(project, threads.clone()),
            &HashSet::new(),
            t0 + secs(30),
        );
        assert!(scheduler.next_walks(t0 + secs(59), Utc::now()).is_empty());
        walk(
            &mut scheduler,
            t0 + secs(60),
            Lane::Background,
            measured(2, secs(1)),
        );
        scheduler.update(catalog(project, threads), &HashSet::new(), t0 + secs(90));
        assert!(scheduler.next_walks(t0 + secs(3600), Utc::now()).is_empty());
    }

    #[test]
    fn the_table_lists_checkouts_and_worktrees_by_entity_and_maps_every_field() {
        let [one, two] = std::array::from_fn(|_| ProjectId::new());
        let owner = ThreadId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        // Two projects on one directory share its checkout.
        let loaded = vec![
            LoadedProject {
                id: one,
                workspace_root: "/repo".into(),
                threads: vec![with_worktree(thread(owner, one), "/wt/owner")],
            },
            LoadedProject {
                id: two,
                workspace_root: "/repo".into(),
                threads: Vec::new(),
            },
        ];
        assert!(
            scheduler
                .update(build(loaded), &HashSet::new(), now)
                .roots_changed
        );
        let table = scheduler.table();
        for project in [one, two] {
            assert_eq!(
                table.get(project, RootRef::Checkout),
                Some(&WorkspaceSize::default()),
                "listed before its first walk"
            );
        }
        assert!(table.get(one, RootRef::Worktree(owner)).is_some());
        assert!(table.get(two, RootRef::Worktree(owner)).is_none());

        let walks = scheduler.next_walks(now, Utc::now());
        assert_eq!(walks[0].key, "/repo");
        let wall = Utc::now();
        let changed = scheduler.finish(
            Lane::Background,
            walks[0].walk_id,
            WalkOutcome::Measured {
                path: "/top".into(),
                measurement: Measurement {
                    bytes: 42,
                    entries: 3,
                    unreadable_dirs: 2,
                    large_dirs: vec![super::super::walk::LargeDir {
                        path: "target/debug".into(),
                        bytes: 40,
                    }],
                    duration: secs(1),
                },
            },
            now,
            wall,
        );
        let mut sharing = [one, two];
        sharing.sort_by_key(|project| project.0);
        assert_eq!(changed, sharing, "every project sharing the checkout");
        let expected = WorkspaceSize {
            path: Some("/top".into()),
            bytes: Some(42),
            measured_at: Some(wall),
            attempted_at: Some(wall),
            partial: true,
            unreadable_dirs: 2,
            error: None,
            large_dirs: vec![WorkspaceLargeDir {
                path: "target/debug".into(),
                bytes: 40,
            }],
        };
        let table = scheduler.table();
        assert_eq!(table.get(one, RootRef::Checkout), Some(&expected));
        assert_eq!(table.get(two, RootRef::Checkout), Some(&expected));
    }

    #[test]
    fn only_a_change_in_what_the_list_shows_is_published() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let t0 = Instant::now();
        let w0 = Utc::now();
        let at = |seconds: u64| {
            (
                t0 + secs(seconds),
                w0 + chrono::Duration::seconds(seconds as i64),
            )
        };
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(
            catalog(project, vec![thread(worker, project)]),
            &HashSet::from([worker]),
            t0,
        );
        let failure = |error: &str| WalkOutcome::Failed {
            path: None,
            error: error.into(),
        };
        // Busy-timer walks, at least five minutes apart, none of them requested.
        let rewalk = |scheduler: &mut Scheduler, seconds, outcome| {
            let (now, wall) = at(seconds);
            let walks = scheduler.next_walks(now, wall);
            assert_eq!(walks.len(), 1);
            assert_eq!(walks[0].lane, Lane::Busy);
            scheduler.finish(walks[0].lane, walks[0].walk_id, outcome, now, wall)
        };

        assert_eq!(rewalk(&mut scheduler, 0, measured(10, secs(1))), [project]);
        let first = shown(&scheduler, "/repo").clone();
        assert_eq!(first.measured_at, Some(at(0).1));
        assert_eq!(first.attempted_at, Some(at(0).1));

        // Same values: nothing changes, times included.
        assert!(rewalk(&mut scheduler, 300, measured(10, secs(1))).is_empty());
        assert_eq!(*shown(&scheduler, "/repo"), first);

        assert_eq!(
            rewalk(&mut scheduler, 600, measured(11, secs(1))),
            [project]
        );
        assert_eq!(shown(&scheduler, "/repo").measured_at, Some(at(600).1));

        // A failure keeps the size and its time; the same error again is not a change.
        assert_eq!(rewalk(&mut scheduler, 900, failure("denied")), [project]);
        assert!(rewalk(&mut scheduler, 1200, failure("denied")).is_empty());
        let failed = shown(&scheduler, "/repo").clone();
        assert_eq!(
            failed.path.as_deref(),
            Some("/walked"),
            "a failure that got nowhere keeps the walked path"
        );
        assert_eq!(failed.bytes, Some(11));
        assert_eq!(failed.measured_at, Some(at(600).1));
        assert_eq!(failed.attempted_at, Some(at(900).1));
        assert_eq!(failed.error.as_deref(), Some("denied"));

        // Requested, the same failure publishes its attempt and nothing else.
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        let (now, wall) = at(1210);
        let walks = scheduler.next_walks(now, wall);
        assert_eq!(walks[0].lane, Lane::Background);
        assert_eq!(
            scheduler.finish(
                walks[0].lane,
                walks[0].walk_id,
                failure("denied"),
                now,
                wall
            ),
            [project]
        );
        assert_eq!(
            *shown(&scheduler, "/repo"),
            WorkspaceSize {
                attempted_at: Some(wall),
                ..failed
            }
        );

        // A new error text is a change, and so is recovery.
        assert_eq!(rewalk(&mut scheduler, 1510, failure("gone")), [project]);
        assert_eq!(
            rewalk(&mut scheduler, 1810, measured(11, secs(1))),
            [project]
        );
        assert_eq!(shown(&scheduler, "/repo").error, None);
    }

    #[test]
    fn a_catalog_update_reports_added_and_removed_roots_only() {
        let project = ProjectId::new();
        let owner = ThreadId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        let with_owner = || {
            catalog(
                project,
                vec![with_worktree(thread(owner, project), "/wt/owner")],
            )
        };
        let roots_changed = CatalogUpdate {
            roots_changed: true,
            joined: Vec::new(),
        };
        assert_eq!(
            scheduler.update(with_owner(), &HashSet::new(), now),
            roots_changed
        );
        assert_eq!(
            scheduler.update(with_owner(), &HashSet::from([owner]), now),
            CatalogUpdate::default()
        );
        assert_eq!(
            scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now),
            roots_changed
        );
    }

    /// A project created on a directory another project's checkout already measured shows that
    /// size at once, so its list must be told.
    #[test]
    fn a_project_joining_a_measured_checkout_is_announced() {
        let [first, second] = std::array::from_fn(|_| ProjectId::new());
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        let on_repo = |id| LoadedProject {
            id,
            workspace_root: "/repo".into(),
            threads: Vec::new(),
        };
        scheduler.update(build(vec![on_repo(first)]), &HashSet::new(), now);
        walk(&mut scheduler, now, Lane::Background, measured(5, secs(1)));

        let both = || build(vec![on_repo(first), on_repo(second)]);
        assert_eq!(
            scheduler.update(both(), &HashSet::new(), now),
            CatalogUpdate {
                roots_changed: true,
                joined: vec![second],
            }
        );
        assert_eq!(
            scheduler
                .table()
                .get(second, RootRef::Checkout)
                .and_then(|size| size.bytes),
            Some(5)
        );
        assert_eq!(
            scheduler.update(both(), &HashSet::new(), now),
            CatalogUpdate::default()
        );
        assert!(
            scheduler.next_walks(now, Utc::now()).is_empty(),
            "no walk needed"
        );

        // Joining a checkout not measured yet announces nothing: both show "not measured yet".
        let third = ProjectId::new();
        let mut cold = Scheduler::new(now);
        cold.update(build(vec![on_repo(first)]), &HashSet::new(), now);
        assert!(
            cold.update(
                build(vec![on_repo(first), on_repo(third)]),
                &HashSet::new(),
                now
            )
            .joined
            .is_empty()
        );
    }

    /// A request while the busy lane walks the root is answered by a walk after that one.
    #[test]
    fn a_request_during_a_busy_walk_walks_the_root_again() {
        let project = ProjectId::new();
        let worker = ThreadId::new();
        let t0 = Instant::now();
        let mut scheduler = Scheduler::new(t0);
        scheduler.update(
            catalog(project, vec![thread(worker, project)]),
            &HashSet::from([worker]),
            t0,
        );
        let walks = scheduler.next_walks(t0, Utc::now());
        assert_eq!(walks[0].lane, Lane::Busy);
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        scheduler.finish(
            Lane::Busy,
            walks[0].walk_id,
            measured(4, secs(1)),
            t0,
            Utc::now(),
        );
        let walks = scheduler.next_walks(t0, Utc::now());
        assert_eq!(walks.len(), 1);
        assert_eq!(
            walks[0].lane,
            Lane::Background,
            "requests jump the busy timer"
        );
        let changed = scheduler.finish(
            walks[0].lane,
            walks[0].walk_id,
            measured(4, secs(1)),
            t0,
            Utc::now(),
        );
        assert_eq!(changed, [project]);
    }

    #[test]
    #[traced_test]
    fn a_failure_keeps_the_last_size_and_is_logged_once_until_it_recovers() {
        let project = ProjectId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        let failure = || WalkOutcome::Failed {
            path: Some("/repo".into()),
            error: "Permission denied".into(),
        };
        scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now);
        walk(
            &mut scheduler,
            now,
            Lane::Background,
            measured(100, secs(1)),
        );
        let measured_at = shown(&scheduler, "/repo").measured_at;
        for _ in 0..3 {
            assert!(scheduler.request_refresh(project, RootRef::Checkout));
            walk(&mut scheduler, now, Lane::Background, failure());
            scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now);
            let checkout = shown(&scheduler, "/repo");
            assert_eq!(checkout.bytes, Some(100));
            assert_eq!(checkout.measured_at, measured_at);
            assert_eq!(checkout.error.as_deref(), Some("Permission denied"));
            assert_eq!(checkout.path.as_deref(), Some("/repo"), "the path it tried");
        }
        logs_assert(|lines| {
            match lines
                .iter()
                .filter(|line| line.contains("workspace_size_failed"))
                .count()
            {
                1 => Ok(()),
                count => Err(format!("{count} failure lines")),
            }
        });
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        walk(&mut scheduler, now, Lane::Background, measured(50, secs(1)));
        assert_eq!(shown(&scheduler, "/repo").bytes, Some(50));
        assert_eq!(shown(&scheduler, "/repo").error, None);
        assert!(logs_contain("workspace_size_recovered"));
    }

    /// A failure is logged at the next catalog, so a deleted root goes unreported; a retry that
    /// succeeds before then proves the root is there and must still leave both records.
    #[test]
    #[traced_test]
    fn a_failure_retried_before_the_next_catalog_is_still_logged() {
        let project = ProjectId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now);
        walk(
            &mut scheduler,
            now,
            Lane::Background,
            measured(100, secs(1)),
        );
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        walk(
            &mut scheduler,
            now,
            Lane::Background,
            WalkOutcome::Failed {
                path: Some("/repo".into()),
                error: "Permission denied".into(),
            },
        );
        assert!(!logs_contain("workspace_size_failed"));
        assert!(scheduler.request_refresh(project, RootRef::Checkout));
        walk(&mut scheduler, now, Lane::Background, measured(50, secs(1)));
        assert!(logs_contain("workspace_size_failed"));
        assert!(logs_contain("Permission denied"));
        assert!(logs_contain("workspace_size_recovered"));
        // Logged once: the next catalog has nothing left to report.
        scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now);
        logs_assert(|lines| {
            match lines
                .iter()
                .filter(|line| line.contains("workspace_size_failed"))
                .count()
            {
                1 => Ok(()),
                count => Err(format!("{count} failure lines")),
            }
        });
    }

    #[test]
    fn roots_hidden_by_a_load_failure_are_kept() {
        let project = ProjectId::new();
        let owner = ThreadId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        scheduler.update(
            catalog(
                project,
                vec![with_worktree(thread(owner, project), "/wt/owner")],
            ),
            &HashSet::from([owner]),
            now,
        );
        assert!(busy(&scheduler, "/wt/owner"));
        let mut hidden = catalog(project, Vec::new());
        hidden.incomplete_projects.insert(project);
        scheduler.update(hidden, &HashSet::from([owner]), now);
        assert!(
            scheduler
                .table()
                .get(project, RootRef::Worktree(owner))
                .is_some()
        );
        // Nothing known about it can keep it busy.
        assert!(!busy(&scheduler, "/wt/owner"));

        let unreadable_index = Catalog {
            index_failed: true,
            ..Catalog::default()
        };
        scheduler.update(unreadable_index, &HashSet::new(), now);
        assert!(
            scheduler
                .table()
                .get(project, RootRef::Worktree(owner))
                .is_some()
        );

        scheduler.update(catalog(project, Vec::new()), &HashSet::new(), now);
        assert!(
            scheduler
                .table()
                .get(project, RootRef::Worktree(owner))
                .is_none()
        );
    }

    #[test]
    #[traced_test]
    fn the_startup_pass_is_reported_once_every_root_was_walked() {
        let project = ProjectId::new();
        let owner = ThreadId::new();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(now);
        // A first catalog without the project index lists nothing yet; that is not a startup pass.
        let unreadable_index = Catalog {
            index_failed: true,
            ..Catalog::default()
        };
        scheduler.update(unreadable_index, &HashSet::new(), now);
        assert!(!logs_contain("workspace_size_startup_pass_complete"));
        scheduler.update(
            catalog(
                project,
                vec![with_worktree(thread(owner, project), "/wt/owner")],
            ),
            &HashSet::new(),
            now,
        );
        walk(&mut scheduler, now, Lane::Background, measured(1, secs(1)));
        assert!(!logs_contain("workspace_size_startup_pass_complete"));
        walk(&mut scheduler, now, Lane::Background, measured(1, secs(1)));
        assert!(logs_contain("workspace_size_startup_pass_complete"));
        assert!(logs_contain("entries=20"));
    }
}
