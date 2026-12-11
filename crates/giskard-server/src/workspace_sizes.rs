//! Disk usage of each thread's workspace: every worktree, and every project's main checkout.
//!
//! Report-only: nothing here deletes, caps or blocks anything. The design, its requirements and
//! its milestones are in `docs/workspace-size-monitoring-plan.md`.
//!
//! One monitor task owns the schedule and every measurement, and publishes a table of what the
//! thread list shows into a `watch` channel. When a shown value changes it sends the existing
//! thread-catalog invalidation, throttled, so browsers refetch their lists; nothing is persisted.
//! Walks run on dedicated low-priority OS threads, at most one per lane.

mod catalog;
mod schedule;
mod throttle;
mod walk;

use std::collections::HashSet;
use std::os::unix::fs::MetadataExt;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::future::BoxFuture;
use giskard_core::ids::{ProjectId, ThreadId};
use giskard_persist::store::PersistStore;
use giskard_proto::WorkspaceSize;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{Instrument, debug, info, warn};

use self::catalog::{CatalogLoader, RootKind};
use self::schedule::{Lane, Scheduler, SizeTable, WalkOutcome, WalkRequest};
use self::throttle::Throttle;
use self::walk::{DutyPacer, PACING_SLICE, Pacer, WalkError};
use crate::AppShutdown;
use crate::hub::Hub;
use crate::registry::HarnessRegistry;

/// How often the catalog is rebuilt, busy threads are read, and due walks are started.
const TICK: Duration = Duration::from_secs(30);
/// Minimum gap between two thread-catalog invalidations sent by the monitor.
const PUBLISH_GAP: Duration = Duration::from_secs(5);
/// Name of every walker thread.
const WALKER_THREAD: &str = "giskard-ws-size";

/// One measured workspace of a project, named by entity rather than by path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RootRef {
    /// The project's main checkout.
    Checkout,
    /// The worktree recorded on this thread.
    Worktree(ThreadId),
}

/// Read-only projection handle. Only the monitor task publishes the table.
#[derive(Clone, Default)]
pub struct WorkspaceSizeMonitor {
    /// `None` for a monitor that was never spawned.
    sizes: Option<watch::Receiver<Arc<SizeTable>>>,
    refresh: Option<mpsc::UnboundedSender<(ProjectId, RootRef)>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshError {
    /// The monitor holds no such root. The server never walks a path a client supplies.
    UnknownRoot,
    /// The monitor is not running: never spawned, or stopped at shutdown.
    Stopped,
}

impl WorkspaceSizeMonitor {
    /// The size of the worktree recorded on `owner`. `None` when the monitor was never spawned;
    /// an entry with no `bytes` when it has not measured that worktree yet.
    pub fn worktree_size(&self, project_id: ProjectId, owner: ThreadId) -> Option<WorkspaceSize> {
        self.size(project_id, RootRef::Worktree(owner))
    }

    /// The size of the project's main checkout, as [`Self::worktree_size`].
    pub fn checkout_size(&self, project_id: ProjectId) -> Option<WorkspaceSize> {
        self.size(project_id, RootRef::Checkout)
    }

    fn size(&self, project_id: ProjectId, root: RootRef) -> Option<WorkspaceSize> {
        let sizes = self.sizes.as_ref()?;
        Some(
            sizes
                .borrow()
                .get(project_id, root)
                .cloned()
                .unwrap_or_default(),
        )
    }

    /// Queues a re-measure of `root` of `project_id` ahead of all other background work. A root
    /// already queued stays as it is.
    pub fn request_refresh(
        &self,
        project_id: ProjectId,
        root: RootRef,
    ) -> Result<(), RefreshError> {
        let (Some(sizes), Some(refresh)) = (&self.sizes, &self.refresh) else {
            return Err(RefreshError::Stopped);
        };
        // After shutdown the table is frozen; say so rather than judge the root against it.
        if refresh.is_closed() {
            return Err(RefreshError::Stopped);
        }
        if sizes.borrow().get(project_id, root).is_none() {
            return Err(RefreshError::UnknownRoot);
        }
        refresh
            .send((project_id, root))
            .map_err(|_| RefreshError::Stopped)
    }

    /// Start once, after the server binds. The returned task ends promptly on shutdown; walks in
    /// progress are cancelled and never joined, so a walk stuck on a hung mount cannot delay it.
    pub fn spawn(
        store: Arc<PersistStore>,
        registry: Arc<HarnessRegistry>,
        hub: Arc<Hub>,
        shutdown: AppShutdown,
    ) -> (Self, JoinHandle<()>) {
        Self::spawn_with_tick(store, registry, hub, shutdown, TICK)
    }

    /// [`WorkspaceSizeMonitor::spawn`] with another tick, for test servers that cannot wait 30 s
    /// for a new thread's worktree to be catalogued. `tick` must not be zero.
    pub fn spawn_with_tick(
        store: Arc<PersistStore>,
        registry: Arc<HarnessRegistry>,
        hub: Arc<Hub>,
        shutdown: AppShutdown,
        tick: Duration,
    ) -> (Self, JoinHandle<()>) {
        let busy: BusySource = Arc::new(move || {
            let registry = registry.clone();
            Box::pin(async move { registry.busy_thread_ids().await })
        });
        let invalidate: Invalidator = Arc::new(move |project_id| {
            let hub = hub.clone();
            Box::pin(async move { hub.invalidate_thread_catalog(project_id).await })
        });
        spawn_with(
            store,
            busy,
            invalidate,
            Arc::new(FsWalker),
            Pace {
                tick,
                publish_gap: PUBLISH_GAP,
            },
            shutdown,
        )
    }
}

/// The threads busy right now (`HarnessRegistry::busy_thread_ids` in production).
type BusySource = Arc<dyn Fn() -> BoxFuture<'static, HashSet<ThreadId>> + Send + Sync>;

/// Tells every browser to refetch its thread lists (`Hub::invalidate_thread_catalog` in
/// production). The project only labels the log line; the message names none.
type Invalidator = Arc<dyn Fn(ProjectId) -> BoxFuture<'static, ()> + Send + Sync>;

/// The monitor's two clocks: how often it ticks, and how often it may invalidate.
#[derive(Debug, Clone, Copy)]
struct Pace {
    tick: Duration,
    publish_gap: Duration,
}

/// Measures one root. The seam that lets tests script walks.
trait Walker: Send + Sync + 'static {
    /// One pacer per lane, kept across that lane's walks.
    fn pacer(&self) -> Box<dyn Pacer + Send>;
    fn walk(
        &self,
        kind: &RootKind,
        exclude: Option<(u64, u64)>,
        pacer: &mut dyn Pacer,
        cancel: &AtomicBool,
    ) -> WalkOutcome;
}

struct FsWalker;

impl Walker for FsWalker {
    fn pacer(&self) -> Box<dyn Pacer + Send> {
        Box::new(DutyPacer::new(PACING_SLICE))
    }

    fn walk(
        &self,
        kind: &RootKind,
        exclude: Option<(u64, u64)>,
        pacer: &mut dyn Pacer,
        cancel: &AtomicBool,
    ) -> WalkOutcome {
        let path = match kind {
            RootKind::Worktree { path, .. } => path.clone(),
            RootKind::Checkout { dir } => match walk::repository_top_level(dir) {
                Ok(top_level) => top_level,
                Err(error) => {
                    return WalkOutcome::Failed {
                        path: None,
                        error: format!("could not measure {}: {error}", dir.display()),
                    };
                }
            },
        };
        match walk::measure(&path, exclude, pacer, cancel) {
            Ok(measurement) => WalkOutcome::Measured { path, measurement },
            Err(WalkError::Cancelled) => WalkOutcome::Cancelled,
            Err(error) => WalkOutcome::Failed {
                path: Some(path),
                error: error.to_string(),
            },
        }
    }
}

/// A walker thread's report, with the lane's pacer handed back.
struct WalkDone {
    lane: Lane,
    walk_id: u64,
    pacer: Box<dyn Pacer + Send>,
    outcome: WalkOutcome,
}

fn spawn_with(
    store: Arc<PersistStore>,
    busy: BusySource,
    invalidate: Invalidator,
    walker: Arc<dyn Walker>,
    pace: Pace,
    shutdown: AppShutdown,
) -> (WorkspaceSizeMonitor, JoinHandle<()>) {
    let scheduler = Scheduler::new(Instant::now());
    let (table, sizes) = watch::channel(Arc::new(scheduler.table()));
    let (refresh, requests) = mpsc::unbounded_channel();
    let task = tokio::spawn(
        run(Monitor {
            scheduler,
            store,
            busy,
            invalidate,
            walker,
            pace,
            shutdown,
            requests,
            table,
        })
        .in_current_span(),
    );
    (
        WorkspaceSizeMonitor {
            sizes: Some(sizes),
            refresh: Some(refresh),
        },
        task,
    )
}

struct Monitor {
    scheduler: Scheduler,
    store: Arc<PersistStore>,
    busy: BusySource,
    invalidate: Invalidator,
    walker: Arc<dyn Walker>,
    pace: Pace,
    shutdown: AppShutdown,
    requests: mpsc::UnboundedReceiver<(ProjectId, RootRef)>,
    table: watch::Sender<Arc<SizeTable>>,
}

async fn run(mut monitor: Monitor) {
    // Worktrees live in the data directory, so a checkout containing it (a project at `~`) must
    // not count them again.
    let exclude = match tokio::fs::metadata(monitor.store.data_dir()).await {
        Ok(metadata) => Some((metadata.dev(), metadata.ino())),
        Err(error) => {
            warn!(action = "workspace_size_data_dir_unreadable", path = %monitor.store.data_dir().display(), %error,
                "cannot identify the data directory; a checkout containing it will count its worktrees twice");
            None
        }
    };
    let (done_sender, mut done) = mpsc::unbounded_channel::<WalkDone>();
    let mut pacers: [Option<Box<dyn Pacer + Send>>; 2] = [None, None];
    let mut loader = CatalogLoader::default();
    let mut throttle = Throttle::new(monitor.pace.publish_gap);
    let mut ticks = tokio::time::interval(monitor.pace.tick);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut requests_open = true;
    loop {
        // Values the thread list shows changed (projects to announce), or only the set of roots.
        let mut changed = Vec::new();
        let mut roots_changed = false;
        let publish_due = throttle.due();
        tokio::select! {
            biased;
            () = monitor.shutdown.wait() => break,
            Some(report) = done.recv() => {
                let slot = &mut pacers[report.lane.index()];
                if slot.is_none() {
                    *slot = Some(report.pacer);
                }
                changed = monitor.scheduler.finish(report.lane, report.walk_id, report.outcome, Instant::now(), Utc::now());
            }
            request = monitor.requests.recv(), if requests_open => match request {
                Some((project_id, root)) => {
                    if !monitor.scheduler.request_refresh(project_id, root) {
                        debug!(action = "workspace_size_refresh_ignored", %project_id, ?root,
                            "re-measure requested for a workspace that has since left the store");
                    }
                }
                None => requests_open = false,
            },
            () = sleep_until(publish_due) => {}
            _ = ticks.tick() => {
                let catalog = loader.load(&monitor.store).await;
                let busy = (monitor.busy)().await;
                let update = monitor.scheduler.update(catalog, &busy, Instant::now());
                roots_changed = update.roots_changed;
                changed = update.joined;
            }
        }
        for request in monitor.scheduler.next_walks(Instant::now(), Utc::now()) {
            let pacer = pacers[request.lane.index()]
                .take()
                .unwrap_or_else(|| monitor.walker.pacer());
            if let Err(error) = start_walk(
                &request,
                monitor.walker.clone(),
                exclude,
                pacer,
                done_sender.clone(),
            ) {
                changed.extend(monitor.scheduler.finish(
                    request.lane,
                    request.walk_id,
                    WalkOutcome::Failed {
                        path: None,
                        error: format!("could not start a measurement thread: {error}"),
                    },
                    Instant::now(),
                    Utc::now(),
                ));
            }
        }
        // The table first, so a refetch the invalidation triggers sees the new values.
        if roots_changed || !changed.is_empty() {
            monitor
                .table
                .send_replace(Arc::new(monitor.scheduler.table()));
        }
        throttle.note(&changed, Instant::now());
        if let Some(projects) = throttle.take(Instant::now())
            && let Some(first) = projects.first()
        {
            debug!(action = "workspace_size_published", projects = ?projects,
                "workspace sizes changed; asking browsers to refetch their thread lists");
            (monitor.invalidate)(*first).await;
        }
    }
    monitor.scheduler.cancel_all();
    info!(
        action = "workspace_size_monitor_stopped",
        "workspace size monitor stopped"
    );
}

/// Waits until `due`, or forever when nothing is due.
async fn sleep_until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due.into()).await,
        None => std::future::pending().await,
    }
}

/// Runs one walk on its own OS thread rather than `spawn_blocking`: a walk can last minutes, and
/// one stuck on a hung mount would otherwise pin a shared blocking worker for good. The thread is
/// never joined; it ends at its next cancellation check or when its system call returns.
fn start_walk(
    request: &WalkRequest,
    walker: Arc<dyn Walker>,
    exclude: Option<(u64, u64)>,
    mut pacer: Box<dyn Pacer + Send>,
    done: mpsc::UnboundedSender<WalkDone>,
) -> std::io::Result<()> {
    debug!(action = "workspace_size_walk_started", workspace_root = %request.key, lane = ?request.lane,
        "measuring a workspace");
    let span = tracing::Span::current();
    let (lane, walk_id) = (request.lane, request.walk_id);
    let kind = request.kind.clone();
    let cancel = request.cancel.clone();
    std::thread::Builder::new()
        .name(WALKER_THREAD.into())
        .spawn(move || {
            span.in_scope(|| {
                lower_priority();
                pacer.resume();
                let outcome = walker.walk(&kind, exclude, pacer.as_mut(), &cancel);
                pacer.suspend();
                // The monitor has stopped when this fails; the result is not needed then.
                let _ = done.send(WalkDone {
                    lane,
                    walk_id,
                    pacer,
                    outcome,
                });
            });
        })
        .map(drop)
}

/// Nice 19 for the calling thread only: Linux keeps nice per thread, and `who = 0` addresses the
/// caller, so the rest of the server keeps its priority.
fn lower_priority() {
    #[cfg(target_os = "linux")]
    if let Err(error) = rustix::process::setpriority_process(None, 19) {
        debug!(action = "workspace_size_priority_failed", %error,
            "could not lower the workspace size walker's priority");
    }
}

#[cfg(test)]
mod tests {
    use super::catalog::tests::{thread, with_worktree};
    use super::walk::Measurement;
    use super::*;
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering;

    /// Answers every walk with the root's path length as its size, after an optional gate opens.
    #[derive(Default)]
    struct Scripted {
        walked: Mutex<Vec<PathBuf>>,
        gate: Option<Arc<(Mutex<bool>, std::sync::Condvar)>>,
        nice: Mutex<Option<i64>>,
        /// What the walker threads did to their lane's pacer, in order.
        pacing: Arc<Mutex<Vec<&'static str>>>,
        /// Whether each walk found itself cancelled once its gate opened.
        cancelled: Mutex<Vec<bool>>,
    }

    /// Records how walks bracket their use of the lane's pacer.
    struct Recording(Arc<Mutex<Vec<&'static str>>>);

    impl Pacer for Recording {
        fn checkpoint(&mut self) -> Duration {
            self.0.lock().unwrap().push("checkpoint");
            Duration::ZERO
        }

        fn resume(&mut self) {
            self.0.lock().unwrap().push("resume");
        }

        fn suspend(&mut self) {
            self.0.lock().unwrap().push("suspend");
        }
    }

    impl Walker for Scripted {
        fn pacer(&self) -> Box<dyn Pacer + Send> {
            self.pacing.lock().unwrap().push("new");
            Box::new(Recording(self.pacing.clone()))
        }

        fn walk(
            &self,
            kind: &RootKind,
            _: Option<(u64, u64)>,
            pacer: &mut dyn Pacer,
            cancel: &AtomicBool,
        ) -> WalkOutcome {
            #[cfg(target_os = "linux")]
            {
                *self.nice.lock().unwrap() = Some(nice("thread-self"));
            }
            pacer.checkpoint();
            if let Some(gate) = &self.gate {
                let (open, wake) = &**gate;
                let mut open = open.lock().unwrap();
                while !*open {
                    open = wake.wait(open).unwrap();
                }
            }
            let cancelled = cancel.load(Ordering::Relaxed);
            self.cancelled.lock().unwrap().push(cancelled);
            if cancelled {
                return WalkOutcome::Cancelled;
            }
            let path = match kind {
                RootKind::Checkout { dir } => dir.clone(),
                RootKind::Worktree { path, .. } => path.clone(),
            };
            self.walked.lock().unwrap().push(path.clone());
            WalkOutcome::Measured {
                measurement: Measurement {
                    bytes: path.as_os_str().len() as u64,
                    entries: 1,
                    unreadable_dirs: 0,
                    large_dirs: Vec::new(),
                    duration: Duration::from_millis(1),
                },
                path,
            }
        }
    }

    /// Field 19 of `/proc/<who>/stat`: the nice value.
    #[cfg(target_os = "linux")]
    fn nice(who: &str) -> i64 {
        let stat = std::fs::read_to_string(format!("/proc/{who}/stat")).unwrap();
        let after_name = &stat[stat.rfind(')').unwrap() + 2..];
        after_name.split(' ').nth(16).unwrap().parse().unwrap()
    }

    fn no_busy() -> BusySource {
        Arc::new(|| Box::pin(async { HashSet::new() }))
    }

    /// Every invalidation sent, with when, and whether the checkout's size was already visible
    /// through the monitor at that moment.
    #[derive(Default)]
    struct Invalidations {
        sent: Mutex<Vec<(Instant, ProjectId, bool)>>,
        monitor: std::sync::OnceLock<WorkspaceSizeMonitor>,
    }

    impl Invalidations {
        fn invalidator(self: &Arc<Self>) -> Invalidator {
            let this = self.clone();
            Arc::new(move |project_id| {
                let visible = this
                    .monitor
                    .get()
                    .and_then(|monitor| monitor.checkout_size(project_id))
                    .is_some_and(|size| size.bytes.is_some());
                this.sent
                    .lock()
                    .unwrap()
                    .push((Instant::now(), project_id, visible));
                Box::pin(async {})
            })
        }

        fn count(&self) -> usize {
            self.sent.lock().unwrap().len()
        }
    }

    /// Spawns a monitor with a scripted walker and an hour-long tick, so only the first tick runs.
    fn spawn_scripted(
        store: Arc<PersistStore>,
        walker: Arc<Scripted>,
        publish_gap: Duration,
        shutdown: &AppShutdown,
    ) -> (WorkspaceSizeMonitor, JoinHandle<()>, Arc<Invalidations>) {
        let invalidations = Arc::new(Invalidations::default());
        let (monitor, task) = spawn_with(
            store,
            no_busy(),
            invalidations.invalidator(),
            walker,
            Pace {
                tick: Duration::from_secs(3600),
                publish_gap,
            },
            shutdown.clone(),
        );
        let _ = invalidations.monitor.set(monitor.clone());
        (monitor, task, invalidations)
    }

    async fn store_with_project() -> (tempfile::TempDir, Arc<PersistStore>, ProjectId, ThreadId) {
        let dir = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(dir.path().join("data")));
        let project = ProjectId::new();
        store
            .create_project(project, "sizes", "/repo", "codex")
            .await
            .unwrap();
        let owner = ThreadId::new();
        store
            .save_thread(project, &with_worktree(thread(owner, project), "/wt/owner"))
            .await
            .unwrap();
        (dir, store, project, owner)
    }

    async fn eventually(done: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the condition holds within 10 s");
    }

    #[test]
    fn a_monitor_never_spawned_shows_no_sizes_and_refuses_refreshes() {
        let monitor = WorkspaceSizeMonitor::default();
        let project = ProjectId::new();
        assert_eq!(monitor.checkout_size(project), None);
        assert_eq!(monitor.worktree_size(project, ThreadId::new()), None);
        assert_eq!(
            monitor.request_refresh(project, RootRef::Checkout),
            Err(RefreshError::Stopped)
        );
    }

    #[tokio::test]
    async fn walks_every_root_publishes_it_and_remeasures_on_request() {
        let (_dir, store, project, owner) = store_with_project().await;
        let walker = Arc::new(Scripted::default());
        let shutdown = AppShutdown::default();
        let (monitor, task, invalidations) =
            spawn_scripted(store, walker.clone(), Duration::from_millis(50), &shutdown);
        let measured = |monitor: &WorkspaceSizeMonitor| {
            monitor
                .checkout_size(project)
                .is_some_and(|size| size.bytes.is_some())
                && monitor
                    .worktree_size(project, owner)
                    .is_some_and(|size| size.bytes.is_some())
        };
        eventually(|| measured(&monitor)).await;
        let checkout = monitor.checkout_size(project).unwrap();
        assert_eq!(checkout.bytes, Some(5));
        let worktree = monitor.worktree_size(project, owner).unwrap();
        assert_eq!(worktree.bytes, Some(9));
        assert_eq!(worktree.path.as_deref(), Some("/wt/owner"));
        assert_eq!(walker.walked.lock().unwrap().len(), 2);
        // An owner the monitor does not know yet is not measured yet, not absent.
        assert_eq!(
            monitor.worktree_size(project, ThreadId::new()),
            Some(WorkspaceSize::default())
        );
        // Both changes are announced, the table first.
        eventually(|| invalidations.count() >= 1).await;
        let (_, announced, visible) = invalidations.sent.lock().unwrap()[0];
        assert_eq!(announced, project);
        assert!(visible, "the table is replaced before the invalidation");

        assert_eq!(
            monitor.request_refresh(project, RootRef::Worktree(ThreadId::new())),
            Err(RefreshError::UnknownRoot)
        );
        assert_eq!(
            monitor.request_refresh(ProjectId::new(), RootRef::Checkout),
            Err(RefreshError::UnknownRoot)
        );
        eventually(|| invalidations.count() == 2).await;
        assert_eq!(
            monitor.request_refresh(project, RootRef::Worktree(owner)),
            Ok(())
        );
        // The same size again, but requested: published with a new attempt time.
        eventually(|| invalidations.count() == 3).await;
        assert_eq!(walker.walked.lock().unwrap()[2], PathBuf::from("/wt/owner"));
        let remeasured = monitor.worktree_size(project, owner).unwrap();
        assert_eq!(remeasured.bytes, Some(9));
        assert!(remeasured.attempted_at > worktree.attempted_at);
        // One background pacer, handed from walk to walk and idle in between.
        let walk = ["resume", "checkpoint", "suspend"];
        assert_eq!(
            *walker.pacing.lock().unwrap(),
            [&["new"][..], &walk, &walk, &walk].concat()
        );

        shutdown.trigger();
        task.await.unwrap();
        assert_eq!(
            monitor.request_refresh(project, RootRef::Checkout),
            Err(RefreshError::Stopped)
        );
    }

    /// A burst of changes goes out once the gap ends, not at the next tick an hour later.
    #[tokio::test]
    async fn invalidations_are_throttled_on_their_own_timer() {
        let (_dir, store, project, _) = store_with_project().await;
        for n in 0..4 {
            store
                .save_thread(
                    project,
                    &with_worktree(thread(ThreadId::new(), project), &format!("/wt/more{n}")),
                )
                .await
                .unwrap();
        }
        let walker = Arc::new(Scripted::default());
        let shutdown = AppShutdown::default();
        let gap = Duration::from_secs(2);
        let (_monitor, task, invalidations) = spawn_scripted(store, walker.clone(), gap, &shutdown);
        eventually(|| walker.walked.lock().unwrap().len() == 6).await;
        eventually(|| invalidations.count() == 2).await;
        let sent = invalidations.sent.lock().unwrap().clone();
        // Taken inside the invalidator, a little after the throttle's own clock.
        assert!(
            sent[1].0 - sent[0].0 >= gap - Duration::from_millis(5),
            "{sent:?}"
        );
        tokio::time::sleep(gap + Duration::from_millis(500)).await;
        assert_eq!(invalidations.count(), 2, "six changes, two invalidations");
        shutdown.trigger();
        task.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_is_prompt_while_a_walk_blocks() {
        let (_dir, store, project, owner) = store_with_project().await;
        let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let walker = Arc::new(Scripted {
            gate: Some(gate.clone()),
            ..Scripted::default()
        });
        let shutdown = AppShutdown::default();
        let (monitor, task, invalidations) =
            spawn_scripted(store, walker.clone(), PUBLISH_GAP, &shutdown);
        eventually(|| !walker.pacing.lock().unwrap().is_empty()).await;
        // The first tick's roots are in the table before any walk ends, and adding them announced
        // nothing.
        assert_eq!(
            monitor.request_refresh(project, RootRef::Worktree(owner)),
            Ok(())
        );
        assert_eq!(invalidations.count(), 0);
        shutdown.trigger();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the monitor stops without waiting for the walk")
            .unwrap();
        // Release the walker thread: it finds itself cancelled and stops.
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        eventually(|| !walker.cancelled.lock().unwrap().is_empty()).await;
        assert_eq!(*walker.cancelled.lock().unwrap(), [true]);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn only_the_walker_thread_runs_at_low_priority() {
        let before = (nice("thread-self"), nice("self"));
        let (_dir, store, project, _) = store_with_project().await;
        let walker = Arc::new(Scripted::default());
        let shutdown = AppShutdown::default();
        let (monitor, task, _) = spawn_scripted(store, walker.clone(), PUBLISH_GAP, &shutdown);
        eventually(|| {
            monitor
                .checkout_size(project)
                .is_some_and(|size| size.bytes.is_some())
        })
        .await;
        assert_eq!(*walker.nice.lock().unwrap(), Some(19));
        assert_eq!((nice("thread-self"), nice("self")), before);
        shutdown.trigger();
        task.await.unwrap();
    }

    #[test]
    fn the_filesystem_walker_measures_a_checkout_from_its_repository_top_level() {
        let dir = tempfile::TempDir::new().unwrap();
        let repo = std::fs::canonicalize(dir.path()).unwrap().join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        std::fs::create_dir_all(repo.join("packages/app")).unwrap();
        std::fs::write(repo.join("packages/app/data"), vec![7u8; 64 * 1024]).unwrap();
        let cancel = AtomicBool::new(false);
        let walk = |kind: RootKind| FsWalker.walk(&kind, None, &mut walk::NoPacing, &cancel);

        let WalkOutcome::Measured { path, measurement } = walk(RootKind::Checkout {
            dir: repo.join("packages/app"),
        }) else {
            panic!("the checkout is measured");
        };
        assert_eq!(path, repo);
        assert!(measurement.bytes >= 64 * 1024);

        let WalkOutcome::Measured { path, .. } = walk(RootKind::Worktree {
            owner: ThreadId::new(),
            archived: false,
            path: repo.join("packages"),
        }) else {
            panic!("the worktree is measured");
        };
        assert_eq!(
            path,
            repo.join("packages"),
            "a worktree is walked as recorded"
        );

        let missing = repo.join("missing");
        let WalkOutcome::Failed { path, error } = walk(RootKind::Worktree {
            owner: ThreadId::new(),
            archived: false,
            path: missing.clone(),
        }) else {
            panic!("a missing worktree fails");
        };
        assert_eq!(path, Some(missing));
        assert!(error.contains("could not measure"), "{error}");
        let WalkOutcome::Failed { path, .. } = walk(RootKind::Checkout {
            dir: repo.join("gone"),
        }) else {
            panic!("a missing checkout fails");
        };
        assert_eq!(path, None);

        cancel.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(matches!(
            walk(RootKind::Checkout { dir: repo }),
            WalkOutcome::Cancelled
        ));
    }
}
