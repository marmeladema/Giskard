use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use futures::future::join_all;
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, mpsc, oneshot, watch};
use tokio::time::timeout;
use tracing::{Instrument, debug, error, info, warn};

use giskard_core::approval::ApprovalDecision;
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{
    ApprovalId, InputId, ItemId, ProjectId, ServerRequestId, ThreadId, TurnId,
};
use giskard_core::item::{
    Item, ItemDelta, ItemPayload, command_status_is_running, normalized_command_status,
};
use giskard_core::model::{ModelDescriptor, ModelRef};
use giskard_core::server_request::ServerRequestResponse;
use giskard_core::text::trimmed_non_empty;
use giskard_core::thread::ThreadKind;
use giskard_core::turn::{
    Mode, Turn, TurnMode, TurnModel, TurnOverrides, TurnStatus, TurnStatusKind,
};
use giskard_core::user_input::UserInput;
use giskard_harness::{
    AgentHarness, EventStreamError, HarnessBootstrap, HarnessNotice, KnownThreadBinding,
    OpenThreadOptions, ThreadHandle, ThreadUpdate, thread_update_channel,
};
use giskard_persist::store::{ProjectConfig, ThreadFile, ThreadMutation, TurnCommitOutcome};
use giskard_persist::{HarnessCatalog, PersistStore};
use giskard_proto::{PendingSteer, RunningTask, ThreadRuntimeOverview, WireCommandOutput};

use crate::hub::{Hub, Outbound};
use crate::ledger::LedgerHandle;
use crate::log_fields::{display_opt, rfc3339, rfc3339_opt};
use crate::services::Services;
use crate::thread_graph::{
    ExistingLinkDisposition, classify_existing_link, effective_thread_workspace_root,
    load_thread_graph, parent_chain_is_valid, should_refresh_subagent_title,
};
use crate::thread_metadata::ThreadMetadataService;
use crate::thread_runtime::{
    AppliedRuntimeEvent, PreparedItemOutput, RequestResolution, RequestTransition,
    ResolvedThreadRuntime, RestorePermit, RuntimeRequestId, ThreadRuntimeSupport, ThreadTurnLease,
    TurnReservation,
};

mod admission;
mod driver;
mod event_forwarder;
mod project;
mod thread;

use driver::{AttachOutcome, DriverHandle, Link, spawn_project_event_driver};
pub use driver::{
    DeferReason, DriverEvent, DriverEventSink, LogDriverEventSink, OwnerExitDisposition,
    RefusedSubject,
};
pub use event_forwarder::ForwarderExitReason;
use event_forwarder::forwarder_exit_reason_label;
use project::{
    HarnessTransitions, LifecycleLock, NamedHarness, ProjectAuthority, WeakLifecycleLock,
};
pub(crate) use thread::ThreadAuthority;
use thread::{
    ClassificationPhase, ExternalTurnDefaults, OwnerLock, ThreadBinding, ThreadCoordinator,
    TurnIntent, WeakOwnerLock, external_turn_input_label,
};

/// What a [`HarnessFactory`] built: the instance, and the warnings to show the user about how it
/// was built.
pub struct CreatedHarness {
    pub harness: Arc<dyn AgentHarness>,
    /// One sentence each, never a secret (today: skipped `[harnesses.<name>.env]` variables).
    /// The registry keeps them with the instance and adds them to the open warning
    /// (`ThreadHandle::warning`) of every thread opened on it, which the browser shows as a toast.
    pub warnings: Vec<String>,
}

impl From<Arc<dyn AgentHarness>> for CreatedHarness {
    fn from(harness: Arc<dyn AgentHarness>) -> Self {
        Self {
            harness,
            warnings: Vec::new(),
        }
    }
}

impl<H: AgentHarness + 'static> From<Arc<H>> for CreatedHarness {
    fn from(harness: Arc<H>) -> Self {
        Self::from(harness as Arc<dyn AgentHarness>)
    }
}

#[async_trait]
pub trait HarnessFactory: Send + Sync {
    /// Construct the project's instance of the `harness` declaration with its complete durable
    /// identity table installed before it can dispatch ordinary events. The bootstrap is
    /// construction input, not a command sent to an already-running harness; returning success
    /// means every binding was validated and installed.
    async fn create(
        &self,
        config: &ProjectConfig,
        harness: &str,
        bootstrap: HarnessBootstrap,
    ) -> Result<CreatedHarness, HarnessError>;

    /// The declarations this factory can construct. The default is the synthesized single `codex`,
    /// which is what every test factory constructs.
    fn catalog(&self) -> HarnessCatalog {
        HarnessCatalog::synthesized()
    }
}

/// Context describing the turn being started, used to persist a `Turn` on completion (§7.1).
#[derive(Clone)]
struct TurnContext {
    user_input: UserInput,
    model: TurnModel,
    mode: TurnMode,
    kind: TurnContextKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TurnContextKind {
    User,
    ManualCompaction,
    ExternalSubagent,
    ExternalOrphan,
}

fn turn_context_kind_label(kind: TurnContextKind) -> &'static str {
    match kind {
        TurnContextKind::User => "user",
        TurnContextKind::ManualCompaction => "manual_compaction",
        TurnContextKind::ExternalSubagent => "external_subagent",
        TurnContextKind::ExternalOrphan => "external_orphan",
    }
}

fn turn_reservation(
    project_id: ProjectId,
    handle: &ThreadHandle,
    ctx: &TurnContext,
) -> TurnReservation {
    TurnReservation {
        project_id,
        harness_thread_id: handle.harness_thread_id.clone(),
        mode: ctx.mode,
        model: ctx.model.clone(),
        context_kind: turn_context_kind_label(ctx.kind),
    }
}

fn live_turn_user_input(ctx: &TurnContext) -> Option<UserInput> {
    if !matches!(
        ctx.kind,
        TurnContextKind::ExternalSubagent | TurnContextKind::ExternalOrphan
    ) {
        return None;
    }
    ctx.user_input
        .as_text()
        .and_then(trimmed_non_empty)
        .map(UserInput::text)
}

const HARNESS_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(15);
const BACKGROUND_TASK_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
const LEDGER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Default)]
struct RegistryTaskTracker {
    closed: AtomicBool,
    count: AtomicUsize,
    completion: Notify,
}

pub(crate) struct RegistryTaskPermit {
    tracker: Arc<RegistryTaskTracker>,
}

impl Drop for RegistryTaskPermit {
    fn drop(&mut self) {
        if self.tracker.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.tracker.completion.notify_waiters();
        }
    }
}

impl RegistryTaskTracker {
    fn register(self: &Arc<Self>) -> Option<RegistryTaskPermit> {
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        self.count.fetch_add(1, Ordering::AcqRel);
        if self.closed.load(Ordering::Acquire) {
            if self.count.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.completion.notify_waiters();
            }
            return None;
        }
        Some(RegistryTaskPermit {
            tracker: self.clone(),
        })
    }

    async fn close_and_wait(&self, wait: Duration) -> Result<(), HarnessError> {
        self.closed.store(true, Ordering::Release);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            // Create the waiter before checking count so a concurrent final drop cannot be missed.
            let completion = self.completion.notified();
            if self.count.load(Ordering::Acquire) == 0 {
                return Ok(());
            }
            if tokio::time::timeout_at(deadline, completion).await.is_err() {
                return Err(HarnessError::Timeout(format!(
                    "registry background tasks did not drain within {} ms",
                    wait.as_millis()
                )));
            }
        }
    }
}

/// A loaded-thread identity sampled from one coordinator state.
///
/// Presence means the authority had a coordinator when sampled, not that the coordinator remains
/// installed or that its event owner is live. The cloned values retain neither the authority nor
/// the coordinator. A missing native model is distinct from a missing loaded binding.
#[derive(Clone)]
pub struct LoadedThreadBinding {
    project_id: ProjectId,
    /// The `[harnesses.<name>]` declaration whose instance holds this native thread.
    harness: String,
    handle: ThreadHandle,
    turn_steering: bool,
    /// The model the harness reports this native thread is on. `None` when neither the caller nor
    /// the harness named one — callers already treat an unknown native model the same as an
    /// unbound thread.
    native_model: Option<ModelRef>,
}

impl LoadedThreadBinding {
    pub fn project_id(&self) -> ProjectId {
        self.project_id
    }

    pub fn handle(&self) -> &ThreadHandle {
        &self.handle
    }

    pub fn harness(&self) -> &str {
        &self.harness
    }

    pub(crate) fn turn_steering(&self) -> bool {
        self.turn_steering
    }

    pub fn native_model(&self) -> Option<&ModelRef> {
        self.native_model.as_ref()
    }
}

/// Why `steer_turn` failed. The variant says whether the steer was recorded (spec SO3): a steer
/// refused before it was recorded has no outcome row and never will; one the harness answered with
/// an error was recorded, and its row says what became of it.
#[derive(Debug)]
pub(crate) enum SteerTurnError {
    /// The expected turn is not the thread's steerable turn. Not recorded.
    NotSteerable {
        thread_id: ThreadId,
        expected_turn: TurnId,
        active_turn: Option<TurnId>,
    },
    /// Refused before it was recorded for any other reason: the thread is not loaded or not
    /// writable, its harness is gone or cannot steer.
    NotRecorded(HarnessError),
    /// Recorded, and the harness answered with an error; its failed row settles it.
    Harness(HarnessError),
}

impl fmt::Display for SteerTurnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotSteerable {
                thread_id,
                expected_turn,
                active_turn: Some(active_turn),
            } => write!(
                formatter,
                "turn {expected_turn} is not steerable for thread {thread_id}; the acknowledged active user turn is {active_turn}"
            ),
            Self::NotSteerable {
                thread_id,
                expected_turn,
                active_turn: None,
            } => write!(
                formatter,
                "turn {expected_turn} is not steerable for thread {thread_id}; there is no acknowledged active user turn"
            ),
            Self::NotRecorded(error) | Self::Harness(error) => error.fmt(formatter),
        }
    }
}

struct ResolvedLoadedThread {
    authority: Arc<ThreadAuthority>,
    binding: LoadedThreadBinding,
}

#[derive(Debug, PartialEq, Eq)]
struct ThreadProjectMismatch {
    thread_id: ThreadId,
    existing_project_id: ProjectId,
    requested_project_id: ProjectId,
}

impl fmt::Display for ThreadProjectMismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "thread {} is already associated with project {}, not {}",
            self.thread_id, self.existing_project_id, self.requested_project_id
        )
    }
}

impl std::error::Error for ThreadProjectMismatch {}

#[derive(Clone)]
pub struct HarnessRegistry {
    shared: Arc<RegistryShared>,
    factory: Arc<dyn HarnessFactory>,
}

#[derive(Default)]
struct ProjectIndex {
    // ENTITY-AUTHORITY-OWNER: sole process-local membership for ProjectAuthority.
    projects: HashMap<ProjectId, Arc<ProjectAuthority>>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Intern lifecycle locks before durable project existence is verified.
    // Source of truth: Published authorities own the adopted mutex; unpublished entries are weak.
    // Structural reason: Callers must lock an ID before a verified authority can be published.
    // Synchronization: The ProjectIndex mutex protects weak lookup and authority publication.
    // Invalidation/removal: Publication removes the weak entry; dead unpublished entries are pruned.
    unpublished_locks: HashMap<ProjectId, WeakLifecycleLock>,
}

#[derive(Default)]
struct ThreadIndex {
    // ENTITY-AUTHORITY-OWNER: sole process-local membership for ThreadAuthority.
    threads: HashMap<ThreadId, Arc<ThreadAuthority>>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Intern event-owner locks before a verified thread authority is published.
    // Source of truth: Published authorities own adopted mutexes; unpublished entries are weak.
    // Structural reason: Owner serialization begins before verified thread association is known.
    // Synchronization: The ThreadIndex mutex protects weak lookup and authority publication.
    // Invalidation/removal: Publication removes the weak entry; dead unpublished entries are pruned.
    unpublished_locks: HashMap<ThreadId, WeakOwnerLock>,
}

struct RegistryShared {
    projects: Arc<Mutex<ProjectIndex>>,
    harness_transitions: Arc<HarnessTransitions>,
    threads: Arc<Mutex<ThreadIndex>>,
    background_tasks: Arc<RegistryTaskTracker>,
    driver_events: Arc<dyn DriverEventSink>,
    services: Arc<Services>,
}

impl RegistryShared {
    async fn active_harness(
        &self,
        project_id: ProjectId,
        harness: &str,
    ) -> Option<Arc<dyn AgentHarness>> {
        let authority = self.project_authority(project_id).await?;
        let mut transitions = self.harness_transitions.lock().await;
        transitions.project(&authority, harness).await.active()
    }

    /// The creation warnings of the project's instance of `harness`; none when it is not active.
    async fn harness_warnings(&self, project_id: ProjectId, harness: &str) -> Arc<[String]> {
        let Some(authority) = self.project_authority(project_id).await else {
            return Arc::from([]);
        };
        let mut transitions = self.harness_transitions.lock().await;
        transitions.project(&authority, harness).await.warnings()
    }

    async fn event_driver(&self, project_id: ProjectId, harness: &str) -> Option<DriverHandle> {
        let authority = self.project_authority(project_id).await?;
        let mut transitions = self.harness_transitions.lock().await;
        transitions.project(&authority, harness).await.driver()
    }

    async fn project_authority(&self, project_id: ProjectId) -> Option<Arc<ProjectAuthority>> {
        self.projects
            .lock()
            .await
            .projects
            .get(&project_id)
            .cloned()
    }

    async fn intern_project_authority(&self, project_id: ProjectId) -> Arc<ProjectAuthority> {
        let mut index = self.projects.lock().await;
        if let Some(authority) = index.projects.get(&project_id) {
            return authority.clone();
        }
        index
            .unpublished_locks
            .retain(|_, lock| lock.strong_count() > 0);
        let lifecycle = index
            .unpublished_locks
            .remove(&project_id)
            .and_then(|lock| lock.upgrade())
            .unwrap_or_else(LifecycleLock::new);
        let authority = Arc::new(ProjectAuthority::new(project_id, lifecycle));
        index.projects.insert(project_id, authority.clone());
        authority
    }

    async fn thread_authority(&self, thread_id: ThreadId) -> Option<Arc<ThreadAuthority>> {
        self.threads.lock().await.threads.get(&thread_id).cloned()
    }

    async fn thread_authorities(&self) -> Vec<Arc<ThreadAuthority>> {
        self.threads
            .lock()
            .await
            .threads
            .values()
            .cloned()
            .collect()
    }

    async fn intern_thread_authority(
        &self,
        thread_id: ThreadId,
        project_id: ProjectId,
    ) -> Result<Arc<ThreadAuthority>, ThreadProjectMismatch> {
        let mut index = self.threads.lock().await;
        if let Some(authority) = index.threads.get(&thread_id) {
            if authority.project_id() != project_id {
                return Err(ThreadProjectMismatch {
                    thread_id,
                    existing_project_id: authority.project_id(),
                    requested_project_id: project_id,
                });
            }
            return Ok(authority.clone());
        }
        index
            .unpublished_locks
            .retain(|_, lock| lock.strong_count() > 0);
        let owner = index
            .unpublished_locks
            .remove(&thread_id)
            .and_then(|lock| lock.upgrade())
            .unwrap_or_else(OwnerLock::new);
        let authority = Arc::new(ThreadAuthority::new(thread_id, project_id, owner));
        index.threads.insert(thread_id, authority.clone());
        Ok(authority)
    }

    /// Register a newly loaded/admitted thread. Established children inherit the parent's cached
    /// root; only a cold ancestor chain needs metadata reads. Unknown roots remain retryable.
    async fn register_thread_family(&self, file: &ThreadFile) -> Result<(), HarnessError> {
        let mut pending = Vec::new();
        let mut seen = HashSet::new();
        let mut current = file.clone();
        let root = loop {
            if !seen.insert(current.id)
                || current.project_id != file.project_id
                || current.harness != file.harness
            {
                warn!(project_id = %file.project_id, thread_id = %file.id,
                    "cannot establish agent family from invalid ownership chain");
                break None;
            }
            if let Some(authority) = self.thread_authority(current.id).await
                && let Some(family) = authority.family().await
                && family.root_thread_id.is_some()
            {
                if family.harness != current.harness {
                    return Err(HarnessError::Protocol(format!(
                        "thread {} has conflicting native family identity",
                        current.id
                    )));
                }
                break family.root_thread_id;
            }
            let kind = current.kind;
            let parent = current.parent_thread_id;
            let id = current.id;
            pending.push(current);
            match (kind, parent) {
                (ThreadKind::Primary, None) => break Some(id),
                (ThreadKind::Subagent, Some(parent)) => {
                    let Some(parent_file) = self
                        .services
                        .store
                        .load_thread(file.project_id, parent)
                        .await
                        .map_err(|error| HarnessError::Protocol(error.to_string()))?
                    else {
                        warn!(project_id = %file.project_id, thread_id = %file.id, %parent,
                            "cannot establish agent family from missing parent");
                        break None;
                    };
                    current = parent_file;
                }
                (ThreadKind::Orphan, None) => break None,
                _ => {
                    warn!(project_id = %file.project_id, thread_id = %file.id,
                        "cannot establish agent family from invalid ownership metadata");
                    break None;
                }
            }
        };
        for thread in pending.into_iter().rev() {
            let authority = self
                .intern_thread_authority(thread.id, thread.project_id)
                .await
                .map_err(|error| HarnessError::Protocol(error.to_string()))?;
            authority
                .register_family(thread::ThreadFamily {
                    harness: thread.harness,
                    native_thread_id: thread.harness_thread_id,
                    root_thread_id: root,
                })
                .await?;
        }
        Ok(())
    }

    /// Startup/cold navigation already needs a metadata inventory for native-id lookup. Derive
    /// family membership there, never in a warm navigation check.
    async fn register_family_graph(
        &self,
        graph: &HashMap<ThreadId, ThreadFile>,
    ) -> Result<(), HarnessError> {
        for file in graph.values() {
            let authority = self
                .intern_thread_authority(file.id, file.project_id)
                .await
                .map_err(|error| HarnessError::Protocol(error.to_string()))?;
            authority
                .register_family(thread::ThreadFamily {
                    harness: file.harness.clone(),
                    native_thread_id: file.harness_thread_id.clone(),
                    root_thread_id: crate::thread_graph::agent_family_root(graph, file.id),
                })
                .await?;
        }
        Ok(())
    }

    async fn cached_family_target(
        &self,
        project: ProjectId,
        source: ThreadId,
        native: &str,
    ) -> Option<Option<ThreadId>> {
        let source_authority = self.thread_authority(source).await?;
        if source_authority.project_id() != project {
            return Some(None);
        }
        let source_family = source_authority.family().await?;
        let authorities = self
            .threads
            .lock()
            .await
            .threads
            .values()
            .filter(|authority| authority.project_id() == project)
            .cloned()
            .collect::<Vec<_>>();
        for target in authorities {
            let Some(family) = target.family().await else {
                continue;
            };
            if family.harness == source_family.harness && family.native_thread_id == native {
                return Some(
                    (target.thread_id() != source
                        && source_family.root_thread_id.is_some()
                        && source_family.root_thread_id == family.root_thread_id)
                        .then_some(target.thread_id()),
                );
            }
        }
        None
    }

    async fn coordinator(&self, thread_id: ThreadId) -> Option<ThreadBinding> {
        let authority = self.thread_authority(thread_id).await?;
        authority.coordinator().await
    }

    async fn resolve_loaded_thread(&self, thread_id: ThreadId) -> Option<ResolvedLoadedThread> {
        let authority = self.thread_authority(thread_id).await?;
        let coordinator = authority.coordinator().await?;
        let binding = coordinator.binding().await;
        drop(coordinator);
        Some(ResolvedLoadedThread { authority, binding })
    }

    async fn coordinator_snapshot(&self) -> Vec<(ThreadId, ThreadBinding)> {
        let authorities = self
            .threads
            .lock()
            .await
            .threads
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut coordinators = Vec::new();
        for authority in authorities {
            if let Some(coordinator) = authority.coordinator().await {
                coordinators.push((authority.thread_id(), coordinator));
            }
        }
        coordinators
    }

    #[cfg(test)]
    fn new(hub: Arc<Hub>, store: Arc<PersistStore>, ledger: LedgerHandle) -> Self {
        Self::new_with_max_command_output_bytes(
            hub,
            giskard_persist::config::RetentionConfig::DEFAULT_MAX_COMMAND_OUTPUT_BYTES,
            store,
            ledger,
            Arc::new(LogDriverEventSink),
        )
    }

    #[cfg(test)]
    fn new_with_driver_events(
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: LedgerHandle,
        driver_events: Arc<dyn DriverEventSink>,
    ) -> Self {
        Self::new_with_max_command_output_bytes(
            hub,
            giskard_persist::config::RetentionConfig::DEFAULT_MAX_COMMAND_OUTPUT_BYTES,
            store,
            ledger,
            driver_events,
        )
    }

    fn new_with_max_command_output_bytes(
        hub: Arc<Hub>,
        max_command_output_bytes: usize,
        store: Arc<PersistStore>,
        ledger: LedgerHandle,
        driver_events: Arc<dyn DriverEventSink>,
    ) -> Self {
        Self {
            projects: Arc::new(Mutex::new(ProjectIndex::default())),
            harness_transitions: Arc::new(HarnessTransitions::new()),
            threads: Arc::new(Mutex::new(ThreadIndex::default())),
            background_tasks: Arc::new(RegistryTaskTracker::default()),
            driver_events,
            services: Arc::new(Services::new(hub, store, ledger, max_command_output_bytes)),
        }
    }
}

#[cfg(test)]
async fn prepare_thread_updates(
    shared: &RegistryShared,
    project_id: ProjectId,
    thread_id: ThreadId,
) -> (
    giskard_harness::ThreadUpdateSink,
    giskard_harness::ThreadUpdateStream,
    RestorePermit,
) {
    let (sink, stream) = thread_update_channel();
    let authority = shared
        .intern_thread_authority(thread_id, project_id)
        .await
        .expect("test thread authority must be valid");
    let permit = shared.services.runtime.restoration_permit(&authority);
    (sink, stream, permit)
}

fn spawn_thread_update_forwarder(
    shared: Arc<RegistryShared>,
    project_id: ProjectId,
    thread_id: ThreadId,
    mut updates: giskard_harness::ThreadUpdateStream,
    permit: RestorePermit,
) -> Option<tokio::task::JoinHandle<()>> {
    let Some(task_permit) = shared.background_tasks.register() else {
        warn!(
            %project_id,
            %thread_id,
            action = "restore_context_window",
            reason = "registry_shutting_down",
            "not starting thread update forwarder"
        );
        return None;
    };
    Some(tokio::spawn(async move {
        let _task_permit = task_permit;
        let Some(update) = updates.recv().await else {
            return;
        };
        let ThreadUpdate::ContextWindowRestored {
            model,
            context_window,
        } = update;
        let stored_model = model.clone();
        let runtime = shared.services.runtime.clone();
        let result = shared
            .services
            .thread_metadata
            .mutate(project_id, thread_id, move |thread| {
                if runtime.restoration_is_current(&permit) {
                    thread.record_model_context_window(&stored_model, context_window);
                }
            })
            .await;
        match result {
            Ok(ThreadMutation::Changed { after, .. }) => info!(%project_id, %thread_id,
                metadata_revision = after.revision, provider = %model.provider, model = %model.model,
                context_window, "recorded the context window reported at open"),
            Ok(ThreadMutation::Unchanged { .. }) => debug!(%project_id, %thread_id,
                "context window reported at open was stale or already current"),
            Ok(ThreadMutation::Missing) => warn!(%project_id, %thread_id,
                "thread disappeared before the context window reported at open was recorded"),
            Err(error) => error!(%project_id, %thread_id, %error,
                "failed to persist the context window reported at open"),
        }
    }.in_current_span()))
}

impl HarnessRegistry {
    /// The harness declarations projects can be created on (`[harnesses.<name>]`).
    pub fn harness_catalog(&self) -> HarnessCatalog {
        self.factory.catalog()
    }

    /// Resolves a bound runtime view without interning a thread authority.
    pub async fn thread_runtime(&self, thread_id: ThreadId) -> Option<ResolvedThreadRuntime> {
        let authority = self.shared.thread_authority(thread_id).await?;
        Some(ResolvedThreadRuntime::new(
            self.shared.services.runtime.clone(),
            authority,
        ))
    }

    pub async fn loaded_thread_binding(&self, thread_id: ThreadId) -> Option<LoadedThreadBinding> {
        self.shared
            .resolve_loaded_thread(thread_id)
            .await
            .map(|resolved| resolved.binding)
    }

    /// Resolves or interns a project-verified authority and returns its bound runtime view.
    pub(crate) async fn verified_thread_runtime(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
    ) -> Result<ResolvedThreadRuntime, HarnessError> {
        let authority = self
            .shared
            .intern_thread_authority(thread_id, project_id)
            .await
            .map_err(|error| HarnessError::Protocol(error.to_string()))?;
        Ok(ResolvedThreadRuntime::new(
            self.shared.services.runtime.clone(),
            authority,
        ))
    }

    /// Returns the current cross-thread runtime overview projection.
    pub(crate) fn runtime_overview(&self) -> ThreadRuntimeOverview {
        self.shared.services.runtime.current_overview()
    }

    pub(crate) async fn ensure_thread_writable(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
    ) -> Result<(), HarnessError> {
        let thread = self
            .shared
            .services
            .store
            .load_thread(project_id, thread_id)
            .await
            .map_err(|error| HarnessError::Protocol(error.to_string()))?
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        match thread.kind {
            ThreadKind::Primary => Ok(()),
            ThreadKind::Subagent | ThreadKind::Orphan => {
                Err(HarnessError::ThreadReadOnly { thread: thread_id })
            }
        }
    }

    #[cfg(test)]
    pub fn new(
        factory: Arc<dyn HarnessFactory>,
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: LedgerHandle,
    ) -> Self {
        Self {
            shared: Arc::new(RegistryShared::new(hub, store, ledger)),
            factory,
        }
    }

    #[cfg(test)]
    fn new_with_driver_events(
        factory: Arc<dyn HarnessFactory>,
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: LedgerHandle,
        driver_events: Arc<dyn DriverEventSink>,
    ) -> Self {
        Self {
            shared: Arc::new(RegistryShared::new_with_driver_events(
                hub,
                store,
                ledger,
                driver_events,
            )),
            factory,
        }
    }

    /// Constructs the registry-owned runtime support with the configured output limit.
    pub(crate) fn new_with_max_command_output_bytes(
        factory: Arc<dyn HarnessFactory>,
        hub: Arc<Hub>,
        max_command_output_bytes: usize,
        store: Arc<PersistStore>,
        ledger: LedgerHandle,
        driver_events: Arc<dyn DriverEventSink>,
    ) -> Self {
        Self {
            shared: Arc::new(RegistryShared::new_with_max_command_output_bytes(
                hub,
                max_command_output_bytes,
                store,
                ledger,
                driver_events,
            )),
            factory,
        }
    }

    pub(crate) fn thread_metadata_service(&self) -> Arc<ThreadMetadataService> {
        self.shared.services.thread_metadata.clone()
    }

    pub(crate) async fn project_model_catalog(
        &self,
        project: &ProjectConfig,
        harness: &str,
    ) -> Option<Vec<ModelDescriptor>> {
        self.shared
            .intern_project_authority(project.id)
            .await
            .model_catalog(harness)
            .await
    }

    pub(crate) async fn replace_project_model_catalog(
        &self,
        project: &ProjectConfig,
        harness: &str,
        models: Vec<ModelDescriptor>,
    ) {
        self.shared
            .intern_project_authority(project.id)
            .await
            .replace_model_catalog(harness, models)
            .await;
    }

    pub(crate) async fn remove_project_model_catalog(&self, project_id: ProjectId) {
        if let Some(authority) = self.shared.project_authority(project_id).await {
            authority.clear_model_catalog().await;
        }
    }

    /// Serialize persisted thread-graph mutations within one project. Child imports may originate
    /// from either an HTTP request or an asynchronously observed harness event, while subtree and
    /// project deletion mutate the same graph. One project-scoped lock makes each find/open/save
    /// or load/preflight/delete sequence atomic with respect to the others.
    async fn lock_project_lifecycle(&self, project_id: ProjectId) -> OwnedMutexGuard<()> {
        lock_project_lifecycle(&self.shared.projects, project_id).await
    }

    pub(crate) async fn lock_project_lifecycle_with_timeout(
        &self,
        project_id: ProjectId,
        wait: Duration,
    ) -> Result<OwnedMutexGuard<()>, HarnessError> {
        timeout(wait, self.lock_project_lifecycle(project_id))
            .await
            .map_err(|_| {
                HarnessError::Timeout(format!(
                    "timed out waiting for project {project_id} lifecycle lock"
                ))
            })
    }

    async fn get_or_create_harness(
        &self,
        project: ProjectId,
        config: &ProjectConfig,
        harness: &str,
    ) -> Result<Arc<dyn AgentHarness>, HarnessError> {
        let authority = self.shared.intern_project_authority(project).await;
        // Fast path. This lock is a single global one guarding every project's harness and is
        // taken on ordinary per-event work, so the usual answer — "already running" — must not
        // wait behind anything slower than a map lookup.
        {
            let mut transitions = self.shared.harness_transitions.lock().await;
            let slot = transitions.project(&authority, harness).await;
            if let Some(harness) = slot.active_or_creatable()? {
                return Ok(harness);
            }
        }

        // Nothing is running for this project yet, so read the bindings the new harness will need.
        //
        // The thread graph belongs to the project, not to any harness, so it is read with the
        // lock released: it is a directory scan plus a file per thread, and every other project's
        // work would queue behind it. A racing caller may create the harness while this runs, in
        // which case the re-check below returns theirs and this read is discarded — the cost of a
        // wasted scan on a path that runs once per project, against holding a global lock across
        // I/O on every path that does not.
        let bootstrap = self.known_thread_bindings(project, harness).await?;

        let mut transitions = self.shared.harness_transitions.lock().await;
        let mut slot = transitions.project(&authority, harness).await;
        if let Some(harness) = slot.active_or_creatable()? {
            return Ok(harness);
        }
        let binding_count = bootstrap.known_threads.len();
        let CreatedHarness {
            harness: h,
            warnings,
        } = self.factory.create(config, harness, bootstrap).await?;
        debug!(project_id = %project, harness, bindings = binding_count,
            "created harness with durable thread bindings installed");

        let Some(driver_permit) = self.shared.background_tasks.register() else {
            let _ = h.shutdown().await;
            return Err(HarnessError::Protocol(
                "server is shutting down; refusing to start a project event driver".into(),
            ));
        };
        let driver = spawn_project_event_driver(
            project,
            harness.to_string(),
            self.shared.clone(),
            &h,
            h.discoveries(),
            driver_permit,
        );
        slot.publish_active(h.clone(), driver, warnings);
        Ok(h)
    }

    /// Every `(native id, ThreadId)` pair this project has already persisted on one declaration.
    ///
    /// Read from the same thread files the thread graph is built from; nothing else is loaded, and
    /// turn files are never touched. Only the threads stamped with `harness` belong to its
    /// instance, and uniqueness is checked over that set alone: two instances may legitimately
    /// hold the same native id string, since each home numbers its own threads. A
    /// failed/incomplete scan or a non-bijective identity table is fatal: publishing a harness
    /// without every durable binding would reintroduce the startup window this bootstrap exists
    /// to close.
    async fn known_thread_bindings(
        &self,
        project: ProjectId,
        harness: &str,
    ) -> Result<HarnessBootstrap, HarnessError> {
        let graph = load_thread_graph(&self.shared.services.store, project)
            .await
            .map_err(|error| {
                HarnessError::Protocol(format!(
                    "could not load durable thread bindings for project {project}: {error}"
                ))
            })?;
        let mut native_ids = HashSet::new();
        let mut thread_ids = HashSet::new();
        let mut known_threads = Vec::with_capacity(graph.len());
        for thread in graph.values().filter(|thread| thread.harness == harness) {
            if thread.harness_thread_id.is_empty() {
                return Err(HarnessError::Protocol(format!(
                    "thread {} has an empty native thread id",
                    thread.id
                )));
            }
            if !native_ids.insert(HarnessThreadId::new(thread.harness_thread_id.clone())) {
                return Err(HarnessError::Protocol(format!(
                    "native thread id {} is bound more than once",
                    thread.harness_thread_id
                )));
            }
            if !thread_ids.insert(thread.id) {
                return Err(HarnessError::Protocol(format!(
                    "thread id {} is bound more than once",
                    thread.id
                )));
            }
            known_threads.push(KnownThreadBinding {
                harness_thread_id: thread.harness_thread_id.clone(),
                thread_id: thread.id,
            });
        }
        self.shared.register_family_graph(&graph).await?;
        Ok(HarnessBootstrap { known_threads })
    }

    /// Attach a persisted provider-owned child without resuming or nudging native work.
    pub async fn attach_subagent_thread(
        &self,
        config: &ProjectConfig,
        thread: &ThreadFile,
    ) -> Result<LoadedThreadBinding, HarnessError> {
        if thread.kind != ThreadKind::Subagent {
            return Err(HarnessError::Protocol(format!(
                "thread {} is not a sub-agent",
                thread.id
            )));
        }
        let harness = self
            .get_or_create_harness(config.id, config, &thread.harness)
            .await?;
        let mut binding = ensure_subagent_thread_open(
            config,
            thread,
            &self.shared,
            &harness,
            ClassificationPhase::from(thread.kind),
        )
        .await?;
        // Same toast as a primary open: the sub-agent runs on the same instance.
        let warnings = self
            .shared
            .harness_warnings(config.id, &thread.harness)
            .await;
        binding.handle.warning = with_harness_warnings(binding.handle.warning.take(), &warnings);
        Ok(binding)
    }

    pub async fn open_thread(
        &self,
        config: &ProjectConfig,
        harness_name: &str,
        workspace_root: &str,
        thread: ThreadId,
        resume: Option<String>,
        initial_model: ModelRef,
    ) -> Result<LoadedThreadBinding, HarnessError> {
        debug!(
            project_id = %config.id,
            thread_id = %thread,
            harness = harness_name,
            resume = display_opt(resume.as_deref()),
            "opening harness thread"
        );
        // Serialize the cold check and native open for an already-known thread. Locking only when
        // publishing the owner is too late: two callers could both open the native thread and the
        // losing open may invalidate the stream already owned by the winner.
        let _owner_guard = lock_thread_owner(&self.shared.threads, thread).await;
        if let Some(existing) = self.shared.coordinator(thread).await {
            existing
                .reusable_handle(
                    config.id,
                    thread,
                    resume.as_deref(),
                    ClassificationPhase::Primary,
                )
                .await?;
            return Ok(existing.binding().await);
        }
        let harness = self
            .get_or_create_harness(config.id, config, harness_name)
            .await?;
        let (updates, update_stream) = thread_update_channel();
        let authority = self
            .shared
            .intern_thread_authority(thread, config.id)
            .await
            .map_err(|error| HarnessError::Protocol(error.to_string()))?;
        let restore_permit = self.shared.services.runtime.restoration_permit(&authority);

        let mut handle = harness
            .open_thread(OpenThreadOptions {
                project: config.id,
                thread,
                workspace_root: workspace_root.into(),
                resume,
                initial_model: initial_model.clone(),
                updates,
            })
            .await?;
        if handle.thread != thread {
            return Err(HarnessError::Protocol(format!(
                "harness opened thread {} instead of requested thread {thread}",
                handle.thread
            )));
        }
        let warnings = self.shared.harness_warnings(config.id, harness_name).await;
        handle.warning = with_harness_warnings(handle.warning.take(), &warnings);

        // Bind the model the harness reports as effective when it says so — Codex can ignore
        // resume overrides for a loaded thread, and the binding must reflect reality, not the
        // request (spec: model-provider-switching analysis).
        let native_model = handle
            .resumed_model
            .clone()
            .unwrap_or_else(|| initial_model.clone());
        let binding = LoadedThreadBinding {
            project_id: config.id,
            harness: harness_name.to_string(),
            handle: handle.clone(),
            turn_steering: harness.capabilities().turn_steering,
            native_model: Some(native_model),
        };
        let owner_installed = install_event_owner(
            &self.shared,
            &harness,
            binding.clone(),
            ClassificationPhase::Primary,
        )
        .await?;
        if owner_installed {
            drop(spawn_thread_update_forwarder(
                self.shared.clone(),
                config.id,
                handle.thread,
                update_stream,
                restore_permit,
            ));
        }
        debug!(
            project_id = %config.id,
            thread_id = %handle.thread,
            harness_thread_id = %handle.harness_thread_id,
            provider = %initial_model.provider,
            model = %initial_model.model,
            warning = handle.warning.as_ref().map(|w| w.code.as_str()).unwrap_or(""),
            "harness thread opened"
        );

        Ok(binding)
    }

    pub async fn start_turn(
        &self,
        thread_id: ThreadId,
        input: UserInput,
        overrides: TurnOverrides,
        effective_model: ModelRef,
    ) -> Result<TurnId, HarnessError> {
        let coordinator = self
            .shared
            .coordinator(thread_id)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let intents = coordinator.intent_sender().await?;
        let ctx = TurnContext {
            user_input: input.clone(),
            model: TurnModel::Known(effective_model),
            mode: TurnMode::Known(overrides.mode),
            kind: TurnContextKind::User,
        };
        let (reply, response) = oneshot::channel();
        intents
            .send(TurnIntent::StartTurn {
                input,
                overrides,
                context: ctx,
                reply,
            })
            .await
            .map_err(|_| {
                HarnessError::Protocol(format!("thread {thread_id} has no live event owner"))
            })?;
        response.await.map_err(|_| {
            HarnessError::Protocol(format!(
                "thread {thread_id} event owner exited before answering"
            ))
        })?
    }

    /// Route an approval decision to the harness that raised it (§9.2).
    pub async fn respond_approval(
        &self,
        thread_id: ThreadId,
        request_id: ApprovalId,
        decision: ApprovalDecision,
    ) -> Result<ThreadId, HarnessError> {
        let resolved = self
            .shared
            .resolve_loaded_thread(thread_id)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let project_id = resolved.binding.project_id;

        let harness = self
            .shared
            .active_harness(project_id, &resolved.binding.harness)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;

        let (claim, transition) = self.shared.services.runtime.claim_request(
            &resolved.authority,
            RuntimeRequestId::Approval(request_id.clone()),
        )?;
        self.publish_request_transition(thread_id, transition).await;

        if let Err(error) = harness
            .respond_approval(request_id.clone(), decision.clone())
            .await
        {
            if let Some(transition) = claim.rollback() {
                self.publish_request_transition(thread_id, transition).await;
            }
            return Err(error);
        }
        let transition = match claim.commit(RequestResolution::Approval(decision.clone())) {
            Ok(transition) => transition,
            Err(failure) => {
                if let Some(transition) = failure.rollback {
                    self.publish_request_transition(thread_id, transition).await;
                }
                return Err(failure.error);
            }
        };
        // Record the resolution against the in-flight turn *before* publishing it, so a browser
        // that reloads the instant it sees the resolved state replays this approval as answered
        // rather than re-prompting (spec §13.6).
        self.shared.services.runtime.resolve_live_approval(
            &resolved.authority,
            request_id.clone(),
            decision,
        );
        debug!(
            %thread_id,
            request_id = %request_id.0,
            "recorded approval resolution in live buffer for reconnect"
        );
        self.publish_request_transition(thread_id, transition).await;
        Ok(thread_id)
    }

    /// Route a non-approval server-request response to the harness that raised it, returning the
    /// thread it belonged to so the caller can record the answer against that thread's live turn.
    pub async fn respond_server_request(
        &self,
        thread_id: ThreadId,
        request_id: ServerRequestId,
        response: ServerRequestResponse,
    ) -> Result<ThreadId, HarnessError> {
        let resolved = self
            .shared
            .resolve_loaded_thread(thread_id)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let project_id = resolved.binding.project_id;

        let harness = self
            .shared
            .active_harness(project_id, &resolved.binding.harness)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;

        let (claim, transition) = self.shared.services.runtime.claim_request(
            &resolved.authority,
            RuntimeRequestId::Server(request_id.clone()),
        )?;
        self.publish_request_transition(thread_id, transition).await;

        if let Err(error) = harness
            .respond_server_request(request_id.clone(), response.clone())
            .await
        {
            if let Some(transition) = claim.rollback() {
                self.publish_request_transition(thread_id, transition).await;
            }
            return Err(error);
        }
        let transition = match claim.commit(RequestResolution::Server(response)) {
            Ok(transition) => transition,
            Err(failure) => {
                if let Some(transition) = failure.rollback {
                    self.publish_request_transition(thread_id, transition).await;
                }
                return Err(failure.error);
            }
        };
        // Record the answer against the in-flight turn before publishing it. The harness emits its
        // own resolved event, but on its own schedule and not guaranteed at all; until then the
        // request still reads as outstanding in the replayed events, so a reload in that window
        // would re-prompt and re-answering routes a stale id to the harness (spec §13.6).
        self.shared
            .services
            .runtime
            .resolve_live_server_request(&resolved.authority, request_id.clone());
        debug!(
            %thread_id,
            request_id = %request_id.0,
            "recorded server request resolution in live buffer for reconnect"
        );
        self.publish_request_transition(thread_id, transition).await;
        Ok(thread_id)
    }

    async fn publish_request_state(&self, thread_id: ThreadId, request_id: &RuntimeRequestId) {
        let Some(authority) = self.shared.thread_authority(thread_id).await else {
            return;
        };
        let Some(request) = self
            .shared
            .services
            .runtime
            .request_state(&authority, request_id)
        else {
            return;
        };
        self.shared
            .services
            .hub
            .publish(
                request.thread_id,
                Outbound::RuntimeEffects(AppliedRuntimeEvent::for_request(request)),
            )
            .await;
        self.shared.services.publish_runtime_overview().await;
    }

    async fn publish_request_transition(&self, thread_id: ThreadId, transition: RequestTransition) {
        self.shared
            .services
            .hub
            .publish(thread_id, Outbound::RuntimeEffects(transition.into()))
            .await;
    }

    pub(crate) async fn republish_server_request_state(
        &self,
        thread_id: ThreadId,
        request_id: ServerRequestId,
    ) {
        self.publish_request_state(thread_id, &RuntimeRequestId::Server(request_id))
            .await;
    }

    pub(crate) async fn republish_approval_request_state(
        &self,
        thread_id: ThreadId,
        request_id: ApprovalId,
    ) {
        self.publish_request_state(thread_id, &RuntimeRequestId::Approval(request_id))
            .await;
    }

    /// Append text to an exact acknowledged user turn without reserving another turn lease.
    ///
    /// Once its checks pass, the steer is recorded and shown pending in every tab before the
    /// harness is called (spec SP1–SP2); it leaves when the adapter's outcome row for it is
    /// applied (SO1–SO3). The error says whether it was recorded (`SteerTurnError`).
    pub(crate) async fn steer_turn(
        &self,
        thread_id: ThreadId,
        expected_turn: TurnId,
        input_id: InputId,
        request_id: String,
        text: String,
    ) -> Result<(), SteerTurnError> {
        let resolved = self.shared.resolve_loaded_thread(thread_id).await.ok_or(
            SteerTurnError::NotRecorded(HarnessError::ThreadNotFound(thread_id)),
        )?;
        let project_id = resolved.binding.project_id;
        self.ensure_thread_writable(project_id, thread_id)
            .await
            .map_err(SteerTurnError::NotRecorded)?;

        let runtime =
            ResolvedThreadRuntime::new(self.shared.services.runtime.clone(), resolved.authority);
        let active_turn = runtime.steerable_turn_id();
        if active_turn != Some(expected_turn) {
            return Err(SteerTurnError::NotSteerable {
                thread_id,
                expected_turn,
                active_turn,
            });
        }

        let harness = self
            .shared
            .active_harness(project_id, &resolved.binding.harness)
            .await
            .ok_or(SteerTurnError::NotRecorded(HarnessError::ThreadNotFound(
                thread_id,
            )))?;
        if !harness.capabilities().turn_steering {
            return Err(SteerTurnError::NotRecorded(HarnessError::Unsupported(
                "active-turn steering is not supported by this harness".into(),
            )));
        }

        let handle = resolved.binding.handle;
        let steer = PendingSteer {
            input_id,
            turn_id: expected_turn,
            text: text.clone(),
            request_id,
        };
        let sequence = runtime.record_steer(steer.clone());
        self.shared
            .services
            .hub
            .publish(thread_id, Outbound::SteerPending { sequence, steer })
            .await;
        let started = Instant::now();
        info!(
            %project_id,
            %thread_id,
            turn_id = %expected_turn,
            %input_id,
            harness_thread_id = %handle.harness_thread_id,
            action = "steer_turn",
            "sending steering input to harness"
        );
        let result = harness
            .steer_turn(&handle, expected_turn, input_id, text)
            .await;
        // The reply answers the sending tab only (spec IN2, SO3): the steer's outcome is its row,
        // which the adapter emitted before answering and which takes it off the pending list.
        match &result {
            Ok(()) => info!(
                %project_id,
                %thread_id,
                turn_id = %expected_turn,
                %input_id,
                harness_thread_id = %handle.harness_thread_id,
                elapsed_ms = started.elapsed().as_millis(),
                action = "steer_turn",
                "harness accepted steering input"
            ),
            Err(error) => warn!(
                %project_id,
                %thread_id,
                turn_id = %expected_turn,
                %input_id,
                harness_thread_id = %handle.harness_thread_id,
                elapsed_ms = started.elapsed().as_millis(),
                action = "steer_turn",
                %error,
                "harness rejected steering input"
            ),
        }
        result.map_err(SteerTurnError::Harness)
    }

    pub async fn interrupt(&self, thread_id: ThreadId) -> Result<(), HarnessError> {
        let binding = self
            .loaded_thread_binding(thread_id)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let project_id = binding.project_id;
        let handle = binding.handle;
        let harness = self
            .shared
            .active_harness(project_id, &binding.harness)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let started = Instant::now();
        info!(
            %project_id,
            %thread_id,
            harness_thread_id = %handle.harness_thread_id,
            "sending interrupt request to harness"
        );
        let result = harness.interrupt(&handle).await;
        match &result {
            Ok(()) => info!(
                %project_id,
                %thread_id,
                harness_thread_id = %handle.harness_thread_id,
                elapsed_ms = started.elapsed().as_millis(),
                "harness interrupt request completed"
            ),
            Err(error) => warn!(
                %project_id,
                %thread_id,
                harness_thread_id = %handle.harness_thread_id,
                elapsed_ms = started.elapsed().as_millis(),
                %error,
                "harness interrupt request failed"
            ),
        }
        result
    }

    pub async fn compact_thread(
        &self,
        thread_id: ThreadId,
        effective_model: ModelRef,
        mode: Mode,
    ) -> Result<(), HarnessError> {
        let coordinator = self
            .shared
            .coordinator(thread_id)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let intents = coordinator.intent_sender().await?;
        let ctx = TurnContext {
            user_input: UserInput::text("/compact"),
            model: TurnModel::Known(effective_model),
            mode: TurnMode::Known(mode),
            kind: TurnContextKind::ManualCompaction,
        };
        let (reply, response) = oneshot::channel();
        intents
            .send(TurnIntent::Compact {
                context: ctx,
                reply,
            })
            .await
            .map_err(|_| {
                HarnessError::Protocol(format!("thread {thread_id} has no live event owner"))
            })?;
        response.await.map_err(|_| {
            HarnessError::Protocol(format!(
                "thread {thread_id} event owner exited before answering"
            ))
        })?
    }

    pub(crate) async fn open_subagent_link(
        &self,
        project_id: ProjectId,
        parent_thread_id: ThreadId,
        item_id: ItemId,
    ) -> Result<Option<ThreadId>, HarnessError> {
        let Some((spawned_by_turn_id, info)) =
            resolve_subagent_link_info(&self.shared, project_id, parent_thread_id, item_id).await?
        else {
            return Ok(None);
        };
        if let Some(family_target) = resolve_family_subagent_target(
            &self.shared,
            project_id,
            parent_thread_id,
            &info.native_thread_id,
        )
        .await?
        {
            debug!(%project_id, source_thread_id = %parent_thread_id, target_thread_id = %family_target,
                "opening existing agent family thread");
            return Ok(Some(family_target));
        }

        // A child is admitted by the instance that ran its parent, which is named by the parent's
        // live owner. Without one there is no instance to ask, and the driver would refuse the
        // link for the same reason: the caller answers "no live parent" (409).
        let Some(parent) = self.shared.coordinator(parent_thread_id).await else {
            warn!(%project_id, %parent_thread_id, origin = "explicit_open",
                "refusing native identity link from a parent without a live owner");
            return Ok(None);
        };
        let harness = parent.binding().await.harness;
        let driver = self
            .shared
            .event_driver(project_id, &harness)
            .await
            .ok_or_else(|| HarnessError::Protocol("project event driver is gone".into()))?;
        let (reply, response) = oneshot::channel();
        driver
            .link(Link {
                parent_thread_id,
                spawned_by_turn_id,
                item_id,
                origin: "explicit_open",
                info,
                reply: Some(reply),
            })
            .await?;
        response
            .await
            .map_err(|_| HarnessError::Protocol("project event driver dropped link reply".into()))?
    }

    pub async fn terminate_command(
        &self,
        thread_id: ThreadId,
        process_id: String,
    ) -> Result<(), HarnessError> {
        let binding = self
            .loaded_thread_binding(thread_id)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let project_id = binding.project_id;
        let handle = binding.handle;
        let harness = self
            .shared
            .active_harness(project_id, &binding.harness)
            .await
            .ok_or(HarnessError::ThreadNotFound(thread_id))?;
        let started = Instant::now();
        info!(
            %project_id,
            %thread_id,
            harness_thread_id = %handle.harness_thread_id,
            process_id = %process_id,
            "sending terminate command request to harness"
        );
        let result = harness.terminate_command(&handle, &process_id).await;
        match &result {
            Ok(()) => info!(
                %project_id,
                %thread_id,
                harness_thread_id = %handle.harness_thread_id,
                process_id = %process_id,
                elapsed_ms = started.elapsed().as_millis(),
                "harness terminate command request completed"
            ),
            Err(error) => warn!(
                %project_id,
                %thread_id,
                harness_thread_id = %handle.harness_thread_id,
                process_id = %process_id,
                elapsed_ms = started.elapsed().as_millis(),
                %error,
                "harness terminate command request failed"
            ),
        }
        result
    }

    pub async fn set_thread_archived(
        &self,
        config: &ProjectConfig,
        thread_id: ThreadId,
        harness_name: &str,
        harness_thread_id: String,
        archived: bool,
    ) -> Result<(), HarnessError> {
        self.ensure_thread_writable(config.id, thread_id).await?;
        let harness = self
            .get_or_create_harness(config.id, config, harness_name)
            .await?;
        let handle = self
            .loaded_thread_binding(thread_id)
            .await
            .map(|binding| binding.handle)
            .unwrap_or_else(|| ThreadHandle::detached(thread_id, harness_thread_id));
        harness.set_thread_archived(&handle, archived).await
    }

    pub async fn set_thread_name(
        &self,
        config: &ProjectConfig,
        thread_id: ThreadId,
        harness_name: &str,
        harness_thread_id: String,
        name: String,
    ) -> Result<(), HarnessError> {
        self.ensure_thread_writable(config.id, thread_id).await?;
        let harness = self
            .get_or_create_harness(config.id, config, harness_name)
            .await?;
        let handle = self
            .loaded_thread_binding(thread_id)
            .await
            .map(|binding| binding.handle)
            .unwrap_or_else(|| ThreadHandle::detached(thread_id, harness_thread_id));
        harness.set_thread_name(&handle, &name).await
    }

    /// The project's instance of one harness declaration, created on first use. This is the one
    /// way code outside the registry reaches a harness; the trait is the API from here on.
    pub async fn harness(
        &self,
        config: &ProjectConfig,
        harness: &str,
    ) -> Result<Arc<dyn AgentHarness>, HarnessError> {
        self.get_or_create_harness(config.id, config, harness).await
    }

    pub async fn delete_thread(
        &self,
        config: &ProjectConfig,
        thread_id: ThreadId,
        harness: &str,
        harness_thread_id: String,
    ) -> Result<(), HarnessError> {
        self.delete_thread_quietly(config, thread_id, harness, harness_thread_id)
            .await?;
        self.shared.services.publish_runtime_overview().await;
        Ok(())
    }

    /// [`Self::delete_thread`] without the runtime overview broadcast. A cascade deleting a large
    /// subtree calls this per thread and [`Self::publish_runtime_overview`] once when it stops;
    /// one broadcast per deleted thread would have every connected tab repaint its badges
    /// hundreds of times for a single user action.
    pub async fn delete_thread_quietly(
        &self,
        config: &ProjectConfig,
        thread_id: ThreadId,
        harness: &str,
        harness_thread_id: String,
    ) -> Result<(), HarnessError> {
        let harness = self
            .get_or_create_harness(config.id, config, harness)
            .await?;
        let handle = self
            .loaded_thread_binding(thread_id)
            .await
            .map(|binding| binding.handle)
            .unwrap_or_else(|| ThreadHandle::detached(thread_id, harness_thread_id));
        harness.delete_thread(&handle).await?;
        self.retire_thread_quietly(thread_id).await;
        Ok(())
    }

    pub async fn publish_runtime_overview(&self) {
        self.shared.services.publish_runtime_overview().await;
    }

    /// A permit that makes [`Self::shutdown`] wait (bounded) for a background task the registry
    /// does not otherwise know about. `None` once shutdown has begun.
    pub(crate) fn register_background_task(&self) -> Option<RegistryTaskPermit> {
        self.shared.background_tasks.register()
    }

    /// Whether [`Self::shutdown`] has begun; long-running tasks stop at their next safe point.
    pub(crate) async fn is_shutting_down(&self) -> bool {
        self.shared
            .harness_transitions
            .lock()
            .await
            .is_shutting_down()
    }

    /// Threads that may be writing to their workspace right now (see
    /// `ThreadRuntimeSupport::is_busy`). Only a published authority can be busy, so threads never
    /// opened since startup are not visited.
    pub(crate) async fn busy_thread_ids(&self) -> HashSet<ThreadId> {
        let runtime = &self.shared.services.runtime;
        self.shared
            .thread_authorities()
            .await
            .into_iter()
            .filter(|authority| runtime.is_busy(authority))
            .map(|authority| authority.thread_id())
            .collect()
    }

    pub async fn thread_has_active_turn(&self, thread_id: ThreadId) -> bool {
        let Some(authority) = self.shared.thread_authority(thread_id).await else {
            return false;
        };
        self.shared.services.runtime.has_active_turn(&authority)
    }

    pub async fn forget_thread(&self, thread_id: ThreadId) {
        let Some(authority) = self.shared.thread_authority(thread_id).await else {
            return;
        };
        // A thread with no coordinator has no owner to detach.
        let Some(coordinator) = authority.coordinator().await else {
            return;
        };
        let harness = coordinator.binding().await.harness;
        if let Some(driver) = self
            .shared
            .event_driver(authority.project_id(), &harness)
            .await
        {
            driver.detach(thread_id).await;
        } else if coordinator.is_failed().await {
            authority.clear_coordinator_if(&coordinator).await;
        }
    }

    pub async fn retire_thread(&self, thread_id: ThreadId) {
        self.retire_thread_quietly(thread_id).await;
        self.shared.services.publish_runtime_overview().await;
    }

    /// Retire a whole subtree with one runtime overview broadcast at the end.
    pub async fn retire_threads(&self, thread_ids: &[ThreadId]) {
        for thread_id in thread_ids {
            self.retire_thread_quietly(*thread_id).await;
        }
        self.shared.services.publish_runtime_overview().await;
    }

    async fn retire_thread_quietly(&self, thread_id: ThreadId) {
        let authority = self.shared.thread_authority(thread_id).await;
        self.forget_thread(thread_id).await;
        if let Some(authority) = authority {
            self.shared.services.runtime.forget_threads(&[authority]);
        }
    }

    /// Stop every project harness after HTTP traffic has drained.
    ///
    /// The shutdown flag and drained map share one mutex with harness creation, so a concurrent
    /// factory call either finishes before this snapshot or is refused after it. Individual
    /// harness failures are isolated: every project receives a shutdown request before an
    /// aggregate error is returned.
    pub async fn shutdown(&self) -> Result<(), HarnessError> {
        let harnesses = {
            let mut transitions = self.shared.harness_transitions.lock().await;
            transitions.begin_shutdown();
            let authorities = self
                .shared
                .projects
                .lock()
                .await
                .projects
                .values()
                .cloned()
                .collect::<Vec<_>>();
            let mut harnesses = HashMap::new();
            for authority in authorities {
                let mut slots = transitions.project_all(&authority).await;
                for (name, harness_and_driver) in slots.take_all_for_shutdown() {
                    harnesses.insert((authority.project_id(), name), harness_and_driver);
                }
            }
            harnesses
        };
        if harnesses.is_empty() {
            debug!("harness registry shutdown found no active harnesses");
        } else {
            info!(
                harness_count = harnesses.len(),
                "shutting down project harnesses"
            );
        }
        for ((project_id, harness), (_, driver)) in &harnesses {
            if let Err(error) = driver.quiesce().await {
                debug!(
                    %project_id,
                    harness,
                    %error,
                    "project event driver was already gone during registry shutdown"
                );
            }
        }
        let results = join_all(harnesses.into_iter().map(
            |((project_id, harness_name), (harness, driver))| async move {
                let started = Instant::now();
                let result = match timeout(HARNESS_SHUTDOWN_TIMEOUT, harness.shutdown()).await {
                    Ok(result) => result,
                    Err(_) => Err(HarnessError::Timeout(format!(
                        "harness shutdown exceeded {} ms",
                        HARNESS_SHUTDOWN_TIMEOUT.as_millis()
                    ))),
                };
                match &result {
                    Ok(()) => info!(
                        %project_id,
                        harness = %harness_name,
                        elapsed_ms = started.elapsed().as_millis(),
                        "project harness shutdown completed"
                    ),
                    Err(error) => error!(
                        %project_id,
                        harness = %harness_name,
                        %error,
                        elapsed_ms = started.elapsed().as_millis(),
                        "project harness shutdown failed"
                    ),
                }
                (project_id, harness_name, result, driver)
            },
        ))
        .await;

        let mut failures = results
            .into_iter()
            .filter_map(|(project_id, harness, result, _driver)| {
                result.err().map(|error| (project_id, harness, error))
            })
            .map(|(project_id, harness, error)| format!("{project_id} ({harness}): {error}"))
            .collect::<Vec<_>>();
        if let Err(error) = self
            .shared
            .background_tasks
            .close_and_wait(BACKGROUND_TASK_SHUTDOWN_TIMEOUT)
            .await
        {
            error!(%error, "registry background tasks did not drain during server shutdown");
            failures.push(error.to_string());
        }
        if timeout(
            LEDGER_SHUTDOWN_TIMEOUT,
            self.shared.services.ledger.shutdown(),
        )
        .await
        .is_err()
        {
            let error = format!(
                "token ledger did not shut down within {} ms",
                LEDGER_SHUTDOWN_TIMEOUT.as_millis()
            );
            error!(
                action = "shutdown_token_ledger",
                timeout_ms = LEDGER_SHUTDOWN_TIMEOUT.as_millis(),
                "{error}"
            );
            failures.push(error);
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(HarnessError::Protocol(format!(
                "one or more registry components failed to shut down: {}",
                failures.join("; ")
            )))
        }
    }

    /// Stop every harness instance of a project and forget its loaded threads.
    ///
    /// Every declaration slot is marked deleting at once, then every driver is quiesced before
    /// any harness is shut down, so no instance admits a native thread into a project whose other
    /// instances are already gone. A failure before the first shutdown restores every instance; a
    /// failed shutdown restores that instance and the ones not yet reached, while the ones already
    /// stopped stay removed, since a stopped harness cannot serve again, and their threads are
    /// released so a reopen or a retried deletion starts clean.
    pub async fn delete_project(&self, project_id: ProjectId) -> Result<(), HarnessError> {
        let mut threads = Vec::new();
        let authority = self.shared.project_authority(project_id).await;
        let deleting = if let Some(authority) = authority.as_ref() {
            let mut transitions = self.shared.harness_transitions.lock().await;
            transitions
                .project_all(authority)
                .await
                .begin_delete_all()?
        } else {
            Vec::new()
        };

        for (index, (name, (_, driver))) in deleting.iter().enumerate() {
            if let Err(error) = driver.quiesce().await {
                warn!(%project_id, harness = %name, %error,
                    "project event driver could not be quiesced for project deletion");
                for (_, (_, quiesced)) in &deleting[..index] {
                    if let Err(resume_error) = quiesced.resume().await {
                        warn!(%project_id, %resume_error,
                            "project event driver could not resume after a failed deletion");
                    }
                }
                self.rollback_project_deletion(authority.as_deref(), &deleting)
                    .await;
                return Err(error);
            }
        }
        for (thread_id, coordinator) in self.shared.coordinator_snapshot().await {
            let binding = coordinator.binding().await;
            if binding.project_id == project_id {
                threads.push((thread_id, binding.harness));
            }
        }

        let mut retained_drivers = HashMap::new();
        for (index, (name, (harness, driver))) in deleting.iter().enumerate() {
            if let Err(error) = harness.shutdown().await {
                warn!(%project_id, harness = %name, %error,
                    "project harness shutdown failed during project deletion");
                // The instances already stopped stay removed, so their threads must not keep a
                // coordinator bound to a harness that is gone: release them now, so a reopen
                // attaches afresh and a retried deletion finds nothing stale.
                let stopped = threads
                    .iter()
                    .filter(|(_, harness)| retained_drivers.contains_key(harness))
                    .cloned()
                    .collect::<Vec<_>>();
                self.release_deleted_threads(&stopped, &retained_drivers)
                    .await;
                let remaining = &deleting[index..];
                for (_, (_, driver)) in remaining {
                    if let Err(resume_error) = driver.resume().await {
                        return Err(HarnessError::Protocol(format!(
                            "harness {name} shutdown failed: {error}; project event driver could not resume: {resume_error}"
                        )));
                    }
                }
                self.rollback_project_deletion(authority.as_deref(), remaining)
                    .await;
                return Err(error);
            }
            retained_drivers.insert(name.clone(), driver.clone());
            let mut transitions = self.shared.harness_transitions.lock().await;
            if let Some(authority) = authority.as_ref() {
                transitions
                    .project(authority, name)
                    .await
                    .finish_delete(harness);
            }
        }

        self.release_deleted_threads(&threads, &retained_drivers)
            .await;
        Ok(())
    }

    /// Forget the loaded threads of stopped instances: each is detached through its instance's
    /// retained (quiesced) driver, or forgotten directly when its instance had none, and its
    /// runtime state is dropped.
    async fn release_deleted_threads(
        &self,
        threads: &[(ThreadId, String)],
        stopped_drivers: &HashMap<String, DriverHandle>,
    ) {
        let mut thread_authorities = Vec::new();
        for (thread_id, harness) in threads {
            if let Some(thread_authority) = self.shared.thread_authority(*thread_id).await {
                thread_authorities.push(thread_authority);
            }
            if let Some(driver) = stopped_drivers.get(harness) {
                driver.detach(*thread_id).await;
            } else {
                self.forget_thread(*thread_id).await;
            }
        }
        self.shared
            .services
            .runtime
            .forget_threads(&thread_authorities);
        self.shared.services.publish_runtime_overview().await;
    }

    /// Restore the deleting slots of a failed project deletion to active use.
    async fn rollback_project_deletion(
        &self,
        authority: Option<&ProjectAuthority>,
        deleting: &[NamedHarness],
    ) {
        let Some(authority) = authority else {
            return;
        };
        let mut transitions = self.shared.harness_transitions.lock().await;
        for (name, (harness, _)) in deleting {
            transitions
                .project(authority, name)
                .await
                .rollback_delete_if_running(harness.clone());
        }
    }
}

async fn lock_project_lifecycle(
    projects: &Arc<Mutex<ProjectIndex>>,
    project_id: ProjectId,
) -> OwnedMutexGuard<()> {
    let lock = {
        let mut index = projects.lock().await;
        if let Some(authority) = index.projects.get(&project_id) {
            authority.lifecycle_lock()
        } else {
            index
                .unpublished_locks
                .retain(|_, lock| lock.strong_count() > 0);
            match index
                .unpublished_locks
                .get(&project_id)
                .and_then(WeakLifecycleLock::upgrade)
            {
                Some(lock) => lock,
                None => {
                    let lock = LifecycleLock::new();
                    index.unpublished_locks.insert(project_id, lock.downgrade());
                    lock
                }
            }
        }
    };
    lock.lock_owned().await
}

async fn lock_thread_owner(
    threads: &Arc<Mutex<ThreadIndex>>,
    thread_id: ThreadId,
) -> OwnedMutexGuard<()> {
    let lock = {
        let mut index = threads.lock().await;
        if let Some(authority) = index.threads.get(&thread_id) {
            authority.owner_lock()
        } else {
            index
                .unpublished_locks
                .retain(|_, lock| lock.strong_count() > 0);
            match index
                .unpublished_locks
                .get(&thread_id)
                .and_then(WeakOwnerLock::upgrade)
            {
                Some(lock) => lock,
                None => {
                    let lock = OwnerLock::new();
                    index.unpublished_locks.insert(thread_id, lock.downgrade());
                    lock
                }
            }
        }
    };
    lock.lock_owned().await
}

#[derive(Clone)]
pub(super) struct SubagentActivityInfo {
    pub(super) native_thread_id: String,
    pub(super) agent_name: Option<String>,
    pub(super) agent_path: Option<String>,
    pub(super) title: Option<String>,
}

fn subagent_activity_info(item: &Item) -> Option<SubagentActivityInfo> {
    match &item.payload {
        ItemPayload::Activity {
            title, subagent, ..
        } => subagent_link_info(subagent.as_ref(), Some(title.clone())),
        ItemPayload::ToolCall { subagent, .. } => subagent_link_info(subagent.as_ref(), None),
        _ => None,
    }
}

async fn resolve_subagent_link_info(
    shared: &RegistryShared,
    project_id: ProjectId,
    parent_thread_id: ThreadId,
    item_id: ItemId,
) -> Result<Option<(TurnId, SubagentActivityInfo)>, HarnessError> {
    let parent_exists = shared
        .services
        .store
        .load_thread(project_id, parent_thread_id)
        .await
        .map_err(|error| HarnessError::Protocol(error.to_string()))?
        .is_some();
    if !parent_exists {
        return Err(HarnessError::ThreadNotFound(parent_thread_id));
    }

    let live_events = match shared.thread_authority(parent_thread_id).await {
        Some(authority) => shared
            .services
            .runtime
            .live_item_events(&authority, item_id),
        None => Vec::new(),
    };
    for event in live_events.into_iter().rev() {
        match event {
            AgentEvent::ItemCompleted { turn, item, .. } => {
                if let Some(info) = subagent_activity_info(&item) {
                    return Ok(Some((turn, info)));
                }
            }
            AgentEvent::ItemStarted { turn, item, .. } => {
                if let Some(info) = subagent_start_info(&item) {
                    return Ok(Some((turn, info)));
                }
            }
            _ => {}
        }
    }

    let turns = shared
        .services
        .store
        .load_all_turns(project_id, parent_thread_id)
        .await
        .map_err(|error| HarnessError::Protocol(error.to_string()))?;
    for turn in turns.into_iter().rev() {
        if let Some(info) = turn
            .items
            .iter()
            .rev()
            .find(|item| item.id == item_id)
            .and_then(subagent_activity_info)
        {
            return Ok(Some((turn.id, info)));
        }
    }
    Ok(None)
}

async fn resolve_family_subagent_target(
    shared: &RegistryShared,
    project_id: ProjectId,
    source_thread_id: ThreadId,
    native_thread_id: &str,
) -> Result<Option<ThreadId>, HarnessError> {
    if let Some(target) = shared
        .cached_family_target(project_id, source_thread_id, native_thread_id)
        .await
    {
        // Authorities outlive ordinary detach and can also outlive deletion. Verify the target
        // still exists; this reads one record, never its ancestry or the project inventory.
        if let Some(target) = target {
            return Ok(shared
                .services
                .store
                .load_thread(project_id, target)
                .await
                .map_err(|error| HarnessError::Protocol(error.to_string()))?
                .map(|_| target));
        }
        return Ok(None);
    }
    // Cold navigation may precede harness creation. Populate existing authorities from metadata
    // without starting a harness; subsequent links use their registered roots and native ids.
    let graph = load_thread_graph(&shared.services.store, project_id)
        .await
        .map_err(|error| HarnessError::Protocol(error.to_string()))?;
    if !graph.contains_key(&source_thread_id) {
        return Err(HarnessError::ThreadNotFound(source_thread_id));
    }
    shared.register_family_graph(&graph).await?;
    Ok(shared
        .cached_family_target(project_id, source_thread_id, native_thread_id)
        .await
        .flatten())
}

fn subagent_start_info(item: &giskard_core::item::ItemStart) -> Option<SubagentActivityInfo> {
    let tool = item.tool.as_ref()?;
    subagent_link_info(tool.subagent.as_ref(), None)
}

fn subagent_link_info(
    subagent: Option<&giskard_core::item::SubagentLink>,
    title: Option<String>,
) -> Option<SubagentActivityInfo> {
    let subagent = subagent?;
    let native_thread_id = trimmed_non_empty(&subagent.harness_thread_id)?;
    let agent_path = subagent
        .path
        .as_deref()
        .and_then(trimmed_non_empty)
        .map(ToOwned::to_owned);
    Some(SubagentActivityInfo {
        native_thread_id: native_thread_id.to_owned(),
        agent_name: None,
        agent_path,
        title,
    })
}

pub(super) fn subagent_thread_title(info: &SubagentActivityInfo) -> String {
    let raw = info
        .agent_name
        .as_ref()
        .map(|name| format!("Sub-agent: {name}"))
        .or_else(|| {
            info.agent_path
                .as_deref()
                .and_then(subagent_path_leaf)
                .map(|path| format!("Sub-agent: {path}"))
        })
        .or_else(|| info.title.clone())
        .unwrap_or_else(|| "Sub-agent".to_string());
    normalize_subagent_title(raw)
}

fn subagent_path_leaf(path: &str) -> Option<&str> {
    path.rsplit('/')
        .map(str::trim)
        .find(|part| !part.is_empty())
}

fn normalize_subagent_title(raw: String) -> String {
    let title = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let title = if title.is_empty() {
        "Sub-agent".to_string()
    } else {
        title
    };
    title.chars().take(120).collect()
}

pub(super) fn subagent_info_with_agent_name(
    mut info: SubagentActivityInfo,
    agent_name: Option<String>,
) -> SubagentActivityInfo {
    if let Some(agent_name) = agent_name {
        info.agent_name = Some(agent_name);
    }
    info
}

async fn ensure_subagent_thread_open(
    project_config: &ProjectConfig,
    thread_file: &ThreadFile,
    shared: &Arc<RegistryShared>,
    harness: &Arc<dyn AgentHarness>,
    classification: ClassificationPhase,
) -> Result<LoadedThreadBinding, HarnessError> {
    // A sub-agent is provider-owned and read-only. Reattach its durable identity to this harness
    // lifetime without issuing thread/resume or otherwise nudging native work.
    let workspace_root =
        effective_thread_workspace_root(&shared.services.store, project_config, thread_file)
            .await
            .map_err(|error| HarnessError::Protocol(error.to_string()))?;
    if let Some(coordinator) = shared.coordinator(thread_file.id).await {
        coordinator
            .reusable_handle(
                project_config.id,
                thread_file.id,
                Some(&thread_file.harness_thread_id),
                classification,
            )
            .await?;
        return Ok(coordinator.binding().await);
    }
    let handle = harness
        .claim_native_thread(
            thread_file.id,
            thread_file.harness_thread_id.clone(),
            workspace_root.into(),
        )
        .await?;
    if handle.harness_thread_id != thread_file.harness_thread_id {
        return Err(HarnessError::Protocol(format!(
            "linked-thread claim returned native thread {} instead of {}",
            handle.harness_thread_id, thread_file.harness_thread_id
        )));
    }
    let native_model = handle
        .resumed_model
        .clone()
        .or_else(|| thread_file.current_model.as_known().cloned());
    let binding = LoadedThreadBinding {
        project_id: project_config.id,
        harness: thread_file.harness.clone(),
        handle,
        turn_steering: harness.capabilities().turn_steering,
        native_model,
    };
    install_event_owner(shared, harness, binding.clone(), classification).await?;
    Ok(binding)
}

async fn install_event_owner(
    shared: &Arc<RegistryShared>,
    _harness: &Arc<dyn AgentHarness>,
    binding: LoadedThreadBinding,
    classification: ClassificationPhase,
) -> Result<bool, HarnessError> {
    let thread_id = binding.handle.thread;
    let project_id = binding.project_id;
    let harness = binding.harness.clone();
    let driver = shared
        .event_driver(project_id, &harness)
        .await
        .ok_or_else(|| {
            HarnessError::Protocol(format!(
                "project {project_id} has no event driver for harness {harness}"
            ))
        })?;
    match driver.attach(binding, classification).await? {
        AttachOutcome::Installed => Ok(true),
        AttachOutcome::Reused(handle) => {
            drop(handle);
            debug!(%project_id, %thread_id, "reused existing long-lived native event owner");
            Ok(false)
        }
    }
}

/// Harness-neutral native thread identity used only for bootstrap uniqueness checks.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct HarnessThreadId(String);

impl HarnessThreadId {
    fn new(value: String) -> Self {
        Self(value)
    }
}

/// Fold the instance's [`CreatedHarness::warnings`] into the warning an open returns, so every
/// path that opens a thread (create, open, subscribe, model switch) shows them without a turn.
/// An open warning of the harness's own keeps its code and leads the message.
fn with_harness_warnings(
    warning: Option<HarnessNotice>,
    warnings: &[String],
) -> Option<HarnessNotice> {
    if warnings.is_empty() {
        return warning;
    }
    let launch = warnings.join(" ");
    Some(match warning {
        None => HarnessNotice {
            code: "harness_env_unset".into(),
            message: launch,
            detail: None,
        },
        Some(mut warning) => {
            warning.message = format!("{} {launch}", warning.message);
            warning
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Weak};

    use chrono::Utc;
    use giskard_core::approval::ApprovalDecision;
    use giskard_core::error::HarnessError;
    use giskard_core::event::AgentEvent;
    use giskard_core::ids::{ApprovalId, ItemId, ProjectId, ServerRequestId, ThreadId, TurnId};
    use giskard_core::item::{Item, ItemPayload};
    use giskard_core::model::{ModelDescriptor, ModelRef};
    use giskard_core::token::{TokenLedger, TokenUsage};
    use giskard_core::turn::{
        Mode, PermissionPreset, TurnMode, TurnModel, TurnStatus, TurnStatusKind,
    };
    use giskard_core::user_input::UserInput;
    use giskard_harness::{
        AgentEventStream, AgentHarness, DiscoveryStream, EventLog, HarnessBootstrap,
        HarnessCapabilities, HarnessNotice, OpenThreadOptions, ThreadDiscovered, ThreadHandle,
    };
    use giskard_persist::PersistStore;
    use giskard_persist::store::{ProjectConfig, ThreadFile};
    use tokio::sync::Notify;

    use super::{TurnContext, TurnContextKind, turn_reservation};
    use crate::hub::Hub;
    use crate::ledger;
    use crate::log_checks::a_line_with;
    use tracing_test::traced_test;

    struct UnusedHarnessFactory;

    struct DiscoveryHarness {
        discoveries: Arc<EventLog<ThreadDiscovered>>,
        routes: StdMutex<HashMap<String, ThreadHandle>>,
        logs: StdMutex<HashMap<ThreadId, Arc<EventLog>>>,
        claim_gate: StdMutex<Option<Arc<Notify>>>,
        open_gate: StdMutex<Option<Arc<Notify>>>,
        shutdown_gate: StdMutex<Option<Arc<Notify>>>,
        claim_started: AtomicUsize,
        open_started: AtomicUsize,
        claim_finished: AtomicUsize,
        shutdown_calls: AtomicUsize,
        shutdown_failures: AtomicUsize,
        shutdown_observed_finished_claim: AtomicBool,
    }

    impl DiscoveryHarness {
        fn new(bootstrap: HarnessBootstrap) -> Self {
            let mut routes = HashMap::new();
            let mut logs = HashMap::new();
            for binding in bootstrap.known_threads {
                let handle = ThreadHandle::opened(
                    binding.thread_id,
                    binding.harness_thread_id.clone(),
                    PathBuf::from("/tmp/test"),
                );
                routes.insert(binding.harness_thread_id, handle);
                logs.insert(binding.thread_id, Arc::new(EventLog::new()));
            }
            Self {
                discoveries: Arc::new(EventLog::new()),
                routes: StdMutex::new(routes),
                logs: StdMutex::new(logs),
                claim_gate: StdMutex::new(None),
                open_gate: StdMutex::new(None),
                shutdown_gate: StdMutex::new(None),
                claim_started: AtomicUsize::new(0),
                open_started: AtomicUsize::new(0),
                claim_finished: AtomicUsize::new(0),
                shutdown_calls: AtomicUsize::new(0),
                shutdown_failures: AtomicUsize::new(0),
                shutdown_observed_finished_claim: AtomicBool::new(false),
            }
        }

        fn gate_claims(&self) -> Arc<Notify> {
            let gate = Arc::new(Notify::new());
            *self.claim_gate.lock().unwrap() = Some(gate.clone());
            gate
        }

        fn gate_opens(&self) -> Arc<Notify> {
            let gate = Arc::new(Notify::new());
            *self.open_gate.lock().unwrap() = Some(gate.clone());
            gate
        }

        fn gate_shutdown(&self) -> Arc<Notify> {
            let gate = Arc::new(Notify::new());
            *self.shutdown_gate.lock().unwrap() = Some(gate.clone());
            gate
        }

        fn fail_next_shutdown(&self) {
            self.shutdown_failures.store(1, Ordering::SeqCst);
        }

        fn announce(&self, record: ThreadDiscovered) {
            self.routes
                .lock()
                .unwrap()
                .entry(record.harness_thread_id.clone())
                .or_insert_with(|| ThreadHandle {
                    parent_harness_thread_id: record.parent_harness_thread_id.clone(),
                    ..ThreadHandle::opened(
                        record.thread,
                        record.harness_thread_id.clone(),
                        PathBuf::from("/tmp/test"),
                    )
                });
            self.logs
                .lock()
                .unwrap()
                .entry(record.thread)
                .or_insert_with(|| Arc::new(EventLog::new()));
            assert!(self.discoveries.append(record));
        }

        fn append_event(&self, thread: ThreadId, event: AgentEvent) {
            let log = self.logs.lock().unwrap().get(&thread).cloned().unwrap();
            assert!(log.append(event));
        }
    }

    #[async_trait::async_trait]
    impl AgentHarness for DiscoveryHarness {
        fn capabilities(&self) -> HarnessCapabilities {
            HarnessCapabilities::default()
        }

        async fn list_models(&self) -> Result<Vec<ModelDescriptor>, HarnessError> {
            Ok(Vec::new())
        }

        async fn open_thread(&self, opts: OpenThreadOptions) -> Result<ThreadHandle, HarnessError> {
            self.open_started.fetch_add(1, Ordering::SeqCst);
            let gate = self.open_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            let native = opts
                .resume
                .unwrap_or_else(|| format!("native-{}", opts.thread));
            let handle = ThreadHandle::opened(opts.thread, native.clone(), opts.workspace_root);
            self.routes.lock().unwrap().insert(native, handle.clone());
            self.logs
                .lock()
                .unwrap()
                .entry(opts.thread)
                .or_insert_with(|| Arc::new(EventLog::new()));
            Ok(handle)
        }

        async fn claim_native_thread(
            &self,
            thread: ThreadId,
            harness_thread_id: String,
            workspace_root: PathBuf,
        ) -> Result<ThreadHandle, HarnessError> {
            self.claim_started.fetch_add(1, Ordering::SeqCst);
            let gate = self.claim_gate.lock().unwrap().clone();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            let mut routes = self.routes.lock().unwrap();
            if let Some(existing) = routes.get(&harness_thread_id) {
                self.claim_finished.fetch_add(1, Ordering::SeqCst);
                return Ok(existing.clone());
            }
            let handle = ThreadHandle::opened(thread, harness_thread_id.clone(), workspace_root);
            routes.insert(harness_thread_id, handle.clone());
            self.logs
                .lock()
                .unwrap()
                .entry(thread)
                .or_insert_with(|| Arc::new(EventLog::new()));
            self.claim_finished.fetch_add(1, Ordering::SeqCst);
            Ok(handle)
        }

        async fn start_turn(
            &self,
            _thread: &ThreadHandle,
            _input: UserInput,
            _overrides: giskard_core::turn::TurnOverrides,
        ) -> Result<TurnId, HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        fn subscribe(&self, thread: &ThreadHandle) -> AgentEventStream {
            let log = self
                .logs
                .lock()
                .unwrap()
                .get(&thread.thread)
                .cloned()
                .unwrap_or_else(|| Arc::new(EventLog::new()));
            AgentEventStream::new(log.reader())
        }

        fn discoveries(&self) -> DiscoveryStream {
            DiscoveryStream::new(self.discoveries.reader())
        }

        async fn respond_approval(
            &self,
            _req: ApprovalId,
            _decision: ApprovalDecision,
        ) -> Result<(), HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn respond_server_request(
            &self,
            _req: ServerRequestId,
            _response: giskard_core::server_request::ServerRequestResponse,
        ) -> Result<(), HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn interrupt(&self, _thread: &ThreadHandle) -> Result<(), HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn shutdown(&self) -> Result<(), HarnessError> {
            self.shutdown_calls.fetch_add(1, Ordering::SeqCst);
            let gate = self.shutdown_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.notified().await;
            }
            // Consume one injected failure if any are left. A `compare_exchange` loop rather than
            // `fetch_update`, which newer toolchains deprecate in favour of `try_update`, itself
            // newer than the MSRV.
            let mut remaining = self.shutdown_failures.load(Ordering::SeqCst);
            let inject_failure = loop {
                let Some(next) = remaining.checked_sub(1) else {
                    break false;
                };
                match self.shutdown_failures.compare_exchange(
                    remaining,
                    next,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break true,
                    Err(actual) => remaining = actual,
                }
            };
            if inject_failure {
                return Err(HarnessError::Protocol("injected shutdown failure".into()));
            }
            self.shutdown_observed_finished_claim.store(
                self.claim_finished.load(Ordering::SeqCst) != 0,
                Ordering::SeqCst,
            );
            self.discoveries.close();
            for log in self.logs.lock().unwrap().values() {
                log.close();
            }
            Ok(())
        }
    }

    struct DiscoveryFactory {
        harness: StdMutex<Option<Arc<DiscoveryHarness>>>,
        /// Every harness constructed, in construction order.
        created: StdMutex<Vec<Arc<DiscoveryHarness>>>,
        /// Reported as the next harness's creation warnings.
        warnings: StdMutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl super::HarnessFactory for DiscoveryFactory {
        async fn create(
            &self,
            _config: &ProjectConfig,
            _harness: &str,
            bootstrap: HarnessBootstrap,
        ) -> Result<super::CreatedHarness, HarnessError> {
            let harness = Arc::new(DiscoveryHarness::new(bootstrap));
            *self.harness.lock().unwrap() = Some(harness.clone());
            self.created.lock().unwrap().push(harness.clone());
            Ok(super::CreatedHarness {
                harness,
                warnings: self.warnings.lock().unwrap().clone(),
            })
        }
    }

    struct ShutdownHarness {
        calls: Arc<AtomicUsize>,
        fail: bool,
    }

    #[async_trait::async_trait]
    impl AgentHarness for ShutdownHarness {
        fn capabilities(&self) -> HarnessCapabilities {
            HarnessCapabilities::default()
        }

        async fn list_models(&self) -> Result<Vec<giskard_core::ModelDescriptor>, HarnessError> {
            Ok(Vec::new())
        }

        async fn open_thread(
            &self,
            _opts: OpenThreadOptions,
        ) -> Result<ThreadHandle, HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn start_turn(
            &self,
            _thread: &ThreadHandle,
            _input: UserInput,
            _overrides: giskard_core::turn::TurnOverrides,
        ) -> Result<TurnId, HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        fn subscribe(&self, _thread: &ThreadHandle) -> AgentEventStream {
            AgentEventStream::closed()
        }

        async fn respond_approval(
            &self,
            _req: ApprovalId,
            _decision: ApprovalDecision,
        ) -> Result<(), HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn respond_server_request(
            &self,
            _req: ServerRequestId,
            _response: giskard_core::server_request::ServerRequestResponse,
        ) -> Result<(), HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn interrupt(&self, _thread: &ThreadHandle) -> Result<(), HarnessError> {
            Err(HarnessError::Unsupported("unused".into()))
        }

        async fn shutdown(&self) -> Result<(), HarnessError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                Err(HarnessError::Protocol("injected shutdown failure".into()))
            } else {
                Ok(())
            }
        }
    }

    #[async_trait::async_trait]
    impl super::HarnessFactory for UnusedHarnessFactory {
        async fn create(
            &self,
            _config: &ProjectConfig,
            _harness: &str,
            _bootstrap: giskard_harness::HarnessBootstrap,
        ) -> Result<super::CreatedHarness, HarnessError> {
            Err(HarnessError::Protocol(
                "unused test harness factory was called".into(),
            ))
        }
    }

    /// A harness that records whether it was bound, and how many threads were opened on it
    /// before that happened.
    struct BindingOrderHarness {
        bound: Arc<AtomicUsize>,
        opened_before_bound: Arc<AtomicUsize>,
        authority_probe: StdMutex<Option<Weak<super::RegistryShared>>>,
        observed_runtime_before_return: AtomicBool,
    }

    #[async_trait::async_trait]
    impl AgentHarness for BindingOrderHarness {
        fn capabilities(&self) -> HarnessCapabilities {
            HarnessCapabilities::default()
        }

        async fn list_models(&self) -> Result<Vec<giskard_core::ModelDescriptor>, HarnessError> {
            Ok(Vec::new())
        }

        async fn open_thread(
            &self,
            opts: giskard_harness::OpenThreadOptions,
        ) -> Result<ThreadHandle, HarnessError> {
            if self.bound.load(Ordering::SeqCst) == 0 {
                self.opened_before_bound.fetch_add(1, Ordering::SeqCst);
            }
            let shared = self.authority_probe.lock().unwrap().clone();
            if let Some(shared) = shared.and_then(|weak| weak.upgrade())
                && let Some(authority) = shared.thread_authority(opts.thread).await
                && authority.runtime_entry().is_some()
                && authority.coordinator().await.is_none()
            {
                self.observed_runtime_before_return
                    .store(true, Ordering::SeqCst);
            }
            Err(HarnessError::Protocol("not needed by this test".into()))
        }

        async fn start_turn(
            &self,
            _thread: &ThreadHandle,
            _input: UserInput,
            _overrides: giskard_core::turn::TurnOverrides,
        ) -> Result<TurnId, HarnessError> {
            Err(HarnessError::Protocol("not needed by this test".into()))
        }

        fn subscribe(&self, _thread: &ThreadHandle) -> giskard_harness::AgentEventStream {
            giskard_harness::AgentEventStream::closed()
        }

        async fn respond_approval(
            &self,
            _req: ApprovalId,
            _decision: ApprovalDecision,
        ) -> Result<(), HarnessError> {
            Ok(())
        }

        async fn respond_server_request(
            &self,
            _req: ServerRequestId,
            _response: giskard_core::server_request::ServerRequestResponse,
        ) -> Result<(), HarnessError> {
            Ok(())
        }

        async fn interrupt(&self, _thread: &ThreadHandle) -> Result<(), HarnessError> {
            Ok(())
        }

        async fn shutdown(&self) -> Result<(), HarnessError> {
            Ok(())
        }
    }

    struct BindingOrderFactory {
        harness: Arc<BindingOrderHarness>,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl super::HarnessFactory for BindingOrderFactory {
        async fn create(
            &self,
            _config: &ProjectConfig,
            _harness: &str,
            bootstrap: giskard_harness::HarnessBootstrap,
        ) -> Result<super::CreatedHarness, HarnessError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // Held open so a second caller is certainly inside construction. The harness must not
            // become reachable until its complete bootstrap has been installed.
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            self.harness
                .bound
                .store(bootstrap.known_threads.len().max(1), Ordering::SeqCst);
            Ok(self.harness.clone().into())
        }
    }

    struct SerializedFactory {
        calls: Arc<AtomicUsize>,
        active: Arc<AtomicUsize>,
        max_active: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl super::HarnessFactory for SerializedFactory {
        async fn create(
            &self,
            _config: &ProjectConfig,
            _harness: &str,
            _bootstrap: giskard_harness::HarnessBootstrap,
        ) -> Result<super::CreatedHarness, HarnessError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_active.fetch_max(active, Ordering::SeqCst);
            tokio::task::yield_now().await;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(Arc::new(ShutdownHarness {
                calls: Arc::new(AtomicUsize::new(0)),
                fail: false,
            })
            .into())
        }
    }

    struct BlockingFactory {
        started: Arc<Notify>,
        release: Arc<Notify>,
        harness: Arc<ShutdownHarness>,
    }

    #[async_trait::async_trait]
    impl super::HarnessFactory for BlockingFactory {
        async fn create(
            &self,
            _config: &ProjectConfig,
            _harness: &str,
            _bootstrap: giskard_harness::HarnessBootstrap,
        ) -> Result<super::CreatedHarness, HarnessError> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(self.harness.clone().into())
        }
    }

    async fn create_test_project(store: &PersistStore, name: &str) -> (ProjectId, ProjectConfig) {
        let project_id = ProjectId::new();
        store
            .create_project(project_id, name, "/tmp/test", "codex")
            .await
            .unwrap();
        let config = store
            .load_project(project_id)
            .await
            .unwrap()
            .expect("the project was just created");
        (project_id, config)
    }

    pub(super) fn test_thread_file(
        project_id: ProjectId,
        id: ThreadId,
        native: &str,
        kind: giskard_core::ThreadKind,
    ) -> ThreadFile {
        let now = Utc::now();
        ThreadFile {
            revision: 0,
            version: giskard_persist::store::THREAD_METADATA_VERSION,
            id,
            project_id,
            title: "test thread".into(),
            harness_thread_id: native.into(),
            harness: "codex".into(),
            parent_thread_id: None,
            spawned_by_turn_id: None,
            kind,
            mode: TurnMode::Known(Mode::Build),
            current_model: TurnModel::Known(ModelRef {
                provider: "openai".into(),
                model: "test".into(),
                reasoning_effort: None,
            }),
            context_window: 128_000,
            model_context_windows: Default::default(),
            permission_preset: PermissionPreset::AskFirst,
            model_efforts: Default::default(),
            tokens: TokenLedger::default(),
            created_at: now,
            updated_at: now,
            archived: false,
            git_workspace: None,
        }
    }

    async fn discovery_registry(
        store: Arc<PersistStore>,
    ) -> (
        Arc<super::HarnessRegistry>,
        Arc<DiscoveryFactory>,
        Arc<super::driver::probe::ProbeSink>,
    ) {
        let factory = Arc::new(DiscoveryFactory {
            harness: StdMutex::new(None),
            created: StdMutex::new(Vec::new()),
            warnings: StdMutex::new(Vec::new()),
        });
        let sink = Arc::new(super::driver::probe::ProbeSink::default());
        let registry = Arc::new(super::HarnessRegistry::new_with_driver_events(
            factory.clone(),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
            sink.clone(),
        ));
        (registry, factory, sink)
    }

    async fn wait_for_thread(
        store: &PersistStore,
        project: ProjectId,
        thread: ThreadId,
    ) -> ThreadFile {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Some(file) = store.load_thread(project, thread).await.unwrap() {
                    return file;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("discovered thread was not persisted")
    }

    async fn wait_for_coordinator(
        registry: &super::HarnessRegistry,
        thread: ThreadId,
    ) -> Arc<super::ThreadCoordinator> {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Some(coordinator) = registry.shared.coordinator(thread).await {
                    return coordinator;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("discovered thread owner was not installed")
    }

    async fn wait_for_discovery_records(
        probe: &mut super::driver::probe::DriverProbe,
        native_thread_ids: &[&str],
    ) {
        for native_thread_id in native_thread_ids {
            probe
                .expect(|event| {
                    matches!(
                        event,
                        super::driver::DriverEvent::DiscoveryFinished {
                            native_thread_id: event_native_thread_id,
                            ..
                        } if event_native_thread_id == native_thread_id
                    )
                })
                .await;
        }
    }

    async fn attach_test_primary(
        registry: &super::HarnessRegistry,
        project: ProjectId,
        thread: ThreadId,
        native: &str,
    ) {
        attach_primary_on(registry, project, thread, native, "codex").await;
    }

    async fn attach_primary_on(
        registry: &super::HarnessRegistry,
        project: ProjectId,
        thread: ThreadId,
        native: &str,
        harness: &str,
    ) {
        let driver = registry
            .shared
            .event_driver(project, harness)
            .await
            .unwrap();
        driver
            .attach(
                super::LoadedThreadBinding {
                    project_id: project,
                    harness: harness.into(),
                    handle: ThreadHandle::opened(thread, native.into(), PathBuf::from("/tmp/test")),
                    turn_steering: false,
                    native_model: None,
                },
                super::ClassificationPhase::Primary,
            )
            .await
            .unwrap();
    }

    async fn start_gated_link(
        registry: &super::HarnessRegistry,
        project: ProjectId,
        parent: ThreadId,
    ) -> tokio::sync::oneshot::Receiver<Result<Option<ThreadId>, HarnessError>> {
        let driver = registry
            .shared
            .event_driver(project, "codex")
            .await
            .unwrap();
        let (reply, response) = tokio::sync::oneshot::channel();
        driver
            .link(super::Link {
                parent_thread_id: parent,
                spawned_by_turn_id: TurnId::new(),
                item_id: ItemId::new(),
                origin: "test",
                info: super::SubagentActivityInfo {
                    native_thread_id: "native-child".into(),
                    agent_name: None,
                    agent_path: None,
                    title: Some("child".into()),
                },
                reply: Some(reply),
            })
            .await
            .unwrap();
        response
    }

    async fn wait_for_claim(harness: &DiscoveryHarness) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while harness.claim_started.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native claim did not start");
    }

    async fn wait_for_open(harness: &DiscoveryHarness) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while harness.open_started.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native open did not start");
    }

    async fn wait_for_shutdown(harness: &DiscoveryHarness) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while harness.shutdown_calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("harness shutdown did not start");
    }

    fn test_model() -> ModelRef {
        ModelRef {
            provider: "openai".into(),
            model: "test".into(),
            reasoning_effort: None,
        }
    }

    #[tokio::test]
    async fn an_explicit_open_after_quiesce_is_refused_and_leaves_nothing_behind() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "delete-open-fence").await;
        let thread = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    thread,
                    "native-primary",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();
        let (registry, factory, _sink) = discovery_registry(store).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        let open_gate = harness.gate_opens();
        let shutdown_gate = harness.gate_shutdown();
        let opening = tokio::spawn({
            let registry = registry.clone();
            let config = config.clone();
            async move {
                registry
                    .open_thread(
                        &config,
                        "codex",
                        "/tmp/test",
                        thread,
                        Some("native-primary".into()),
                        test_model(),
                    )
                    .await
            }
        });
        wait_for_open(&harness).await;
        let deleting = tokio::spawn({
            let registry = registry.clone();
            async move { registry.delete_project(project).await }
        });
        wait_for_shutdown(&harness).await;
        assert!(!deleting.is_finished());
        open_gate.notify_one();
        assert!(matches!(
            opening.await.unwrap(),
            Err(HarnessError::Protocol(message)) if message.contains("project is being deleted")
        ));
        shutdown_gate.notify_one();
        deleting.await.unwrap().unwrap();
        assert!(registry.shared.coordinator(thread).await.is_none());
        assert!(!registry.thread_has_active_turn(thread).await);
        assert!(
            registry
                .runtime_overview()
                .threads
                .iter()
                .all(|summary| summary.thread_id != thread)
        );
    }

    #[tokio::test]
    async fn creation_warnings_become_the_open_warning_of_every_thread() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (_project, config) = create_test_project(&store, "creation-warnings").await;
        let (registry, factory, _sink) = discovery_registry(store).await;
        *factory.warnings.lock().unwrap() = vec!["FOO is unset.".into(), "BAR too.".into()];

        // The first open creates the instance; the second reuses it and still reports them.
        for _ in 0..2 {
            let binding = registry
                .open_thread(
                    &config,
                    "codex",
                    "/tmp/test",
                    ThreadId::new(),
                    None,
                    test_model(),
                )
                .await
                .unwrap();
            let warning = binding
                .handle
                .warning
                .expect("the creation warnings are the open warning");
            assert_eq!(warning.code, "harness_env_unset");
            assert_eq!(warning.message, "FOO is unset. BAR too.");
        }
        assert_eq!(factory.created.lock().unwrap().len(), 1);
    }

    #[test]
    fn creation_warnings_follow_the_harness_own_open_warning() {
        let own = || HarnessNotice {
            code: "codex_resume_failed".into(),
            message: "Context was lost.".into(),
            detail: Some("d".into()),
        };
        let merged = super::with_harness_warnings(Some(own()), &["FOO is unset.".into()])
            .expect("a warning");
        assert_eq!(merged.code, "codex_resume_failed");
        assert_eq!(merged.message, "Context was lost. FOO is unset.");
        assert_eq!(merged.detail.as_deref(), Some("d"));
        let untouched = super::with_harness_warnings(Some(own()), &[]).expect("a warning");
        assert_eq!(untouched.message, "Context was lost.");
        assert!(super::with_harness_warnings(None, &[]).is_none());
    }

    #[tokio::test]
    async fn an_explicit_open_after_a_failed_deletion_resumes_succeeds() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "failed-delete-open-fence").await;
        let thread = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    thread,
                    "native-primary",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();
        let (registry, factory, _sink) = discovery_registry(store).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        harness.fail_next_shutdown();
        let open_gate = harness.gate_opens();
        let shutdown_gate = harness.gate_shutdown();
        let opening = tokio::spawn({
            let registry = registry.clone();
            let config = config.clone();
            async move {
                registry
                    .open_thread(
                        &config,
                        "codex",
                        "/tmp/test",
                        thread,
                        Some("native-primary".into()),
                        test_model(),
                    )
                    .await
            }
        });
        wait_for_open(&harness).await;
        let deleting = tokio::spawn({
            let registry = registry.clone();
            async move { registry.delete_project(project).await }
        });
        wait_for_shutdown(&harness).await;
        open_gate.notify_one();
        assert!(matches!(
            opening.await.unwrap(),
            Err(HarnessError::Protocol(message)) if message.contains("project is being deleted")
        ));
        shutdown_gate.notify_one();
        assert!(deleting.await.unwrap().is_err());
        registry
            .open_thread(
                &config,
                "codex",
                "/tmp/test",
                thread,
                Some("native-primary".into()),
                test_model(),
            )
            .await
            .unwrap();
        assert!(registry.shared.coordinator(thread).await.is_some());
    }

    #[tokio::test]
    async fn delete_project_detaches_an_owner_admitted_during_quiesce() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "delete-admission-fence").await;
        let parent = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    parent,
                    "native-parent",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();
        let (registry, factory, _sink) = discovery_registry(store).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        attach_test_primary(&registry, project, parent, "native-parent").await;
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        let gate = harness.gate_claims();
        let child_response = start_gated_link(&registry, project, parent).await;
        wait_for_claim(&harness).await;

        let deleting = tokio::spawn({
            let registry = registry.clone();
            async move { registry.delete_project(project).await }
        });
        tokio::task::yield_now().await;
        assert!(!deleting.is_finished());
        gate.notify_one();

        let child = child_response.await.unwrap().unwrap().unwrap();
        deleting.await.unwrap().unwrap();
        assert!(registry.shared.coordinator(child).await.is_none());
        assert!(!registry.thread_has_active_turn(child).await);
    }

    /// Persist a primary thread file stamped with a harness declaration.
    async fn save_thread_on(
        store: &PersistStore,
        project: ProjectId,
        thread: ThreadId,
        native: &str,
        harness: &str,
    ) {
        let mut file = test_thread_file(project, thread, native, giskard_core::ThreadKind::Primary);
        file.harness = harness.into();
        store.save_thread(project, &file).await.unwrap();
    }

    fn bootstrapped_routes(harness: &DiscoveryHarness) -> HashMap<String, ThreadId> {
        harness
            .routes
            .lock()
            .unwrap()
            .iter()
            .map(|(native, handle)| (native.clone(), handle.thread))
            .collect()
    }

    #[tokio::test]
    async fn creation_warnings_also_reach_subagent_opens() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "subagent-warnings").await;
        let parent = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    parent,
                    "native-parent",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();
        let mut child = test_thread_file(
            project,
            ThreadId::new(),
            "native-child",
            giskard_core::ThreadKind::Subagent,
        );
        child.parent_thread_id = Some(parent);
        store.save_thread(project, &child).await.unwrap();
        let (registry, factory, _sink) = discovery_registry(store).await;
        *factory.warnings.lock().unwrap() = vec!["FOO is unset.".into()];

        let binding = registry
            .attach_subagent_thread(&config, &child)
            .await
            .unwrap();

        let warning = binding
            .handle
            .warning
            .expect("the creation warnings are the open warning");
        assert_eq!(warning.code, "harness_env_unset");
        assert_eq!(warning.message, "FOO is unset.");
    }

    #[tokio::test]
    async fn a_reverse_subagent_lookup_stays_within_the_source_harness() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, _) = create_test_project(&store, "reverse-lookup").await;
        let (registry, _, _) = discovery_registry(store.clone()).await;

        let other_parent = ThreadId::new();
        save_thread_on(&store, project, other_parent, "native-shared", "b").await;
        let source = ThreadId::new();
        let mut child = test_thread_file(
            project,
            source,
            "native-child",
            giskard_core::ThreadKind::Subagent,
        );
        child.harness = "a".into();
        child.parent_thread_id = Some(other_parent);
        store.save_thread(project, &child).await.unwrap();

        // Only a `b` thread carries the id: no target, even though it is the recorded parent.
        assert_eq!(
            super::resolve_family_subagent_target(
                &registry.shared,
                project,
                source,
                "native-shared"
            )
            .await
            .unwrap(),
            None
        );

        let parent = ThreadId::new();
        save_thread_on(&store, project, parent, "native-shared", "a").await;
        child.parent_thread_id = Some(parent);
        store.save_thread(project, &child).await.unwrap();
        assert_eq!(
            super::resolve_family_subagent_target(
                &registry.shared,
                project,
                source,
                "native-shared"
            )
            .await
            .unwrap(),
            Some(parent)
        );
    }

    #[tokio::test]
    async fn family_roots_are_rebuilt_on_load_and_warm_links_do_not_read_ancestors() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, _) = create_test_project(&store, "cached-family").await;
        let root = ThreadId::new();
        save_thread_on(&store, project, root, "root-native", "a").await;
        let source = ThreadId::new();
        let target = ThreadId::new();
        for (id, native) in [(source, "source-native"), (target, "target-native")] {
            let mut child =
                test_thread_file(project, id, native, giskard_core::ThreadKind::Subagent);
            child.harness = "a".into();
            child.parent_thread_id = Some(root);
            store.save_thread(project, &child).await.unwrap();
        }
        for _ in 0..2 {
            let (registry, _, _) = discovery_registry(store.clone()).await;
            assert_eq!(
                super::resolve_family_subagent_target(
                    &registry.shared,
                    project,
                    source,
                    "target-native"
                )
                .await
                .unwrap(),
                Some(target)
            );
            let authority = registry.shared.thread_authority(target).await.unwrap();
            assert_eq!(authority.family().await.unwrap().root_thread_id, Some(root));
        }
        let (registry, _, _) = discovery_registry(store.clone()).await;
        assert_eq!(
            super::resolve_family_subagent_target(
                &registry.shared,
                project,
                source,
                "target-native"
            )
            .await
            .unwrap(),
            Some(target)
        );
        let root_path = store
            .data_dir()
            .join("projects")
            .join(project.to_string())
            .join("threads")
            .join(root.to_string())
            .join("thread.json");
        // This is deliberate fixture corruption: any new metadata inventory/ancestry read fails.
        tokio::fs::write(root_path, b"not json").await.unwrap();
        assert_eq!(
            super::resolve_family_subagent_target(
                &registry.shared,
                project,
                source,
                "target-native"
            )
            .await
            .unwrap(),
            Some(target)
        );
        // Family identity is derived state; no extra metadata field is written.
        let target_path = store
            .data_dir()
            .join("projects")
            .join(project.to_string())
            .join("threads")
            .join(target.to_string())
            .join("thread.json");
        let raw: serde_json::Value =
            serde_json::from_slice(&tokio::fs::read(target_path).await.unwrap()).unwrap();
        assert!(raw.get("root_thread_id").is_none());
        store.delete_thread(project, target).await.unwrap();
        assert_eq!(
            super::resolve_family_subagent_target(
                &registry.shared,
                project,
                source,
                "target-native"
            )
            .await
            .unwrap(),
            None,
            "a cached native id must not reopen a deleted target"
        );
    }

    #[tokio::test]
    async fn two_declarations_get_two_instances_and_two_drivers() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "two-declarations").await;
        let stable_thread = ThreadId::new();
        let nightly_thread = ThreadId::new();
        save_thread_on(&store, project, stable_thread, "native-stable", "stable").await;
        save_thread_on(&store, project, nightly_thread, "native-nightly", "nightly").await;
        let (registry, factory, _sink) = discovery_registry(store).await;

        let stable = registry
            .get_or_create_harness(project, &config, "stable")
            .await
            .unwrap();
        let nightly = registry
            .get_or_create_harness(project, &config, "nightly")
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&stable, &nightly));
        let again = registry
            .get_or_create_harness(project, &config, "stable")
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&stable, &again), "an instance is reused");

        let created = factory.created.lock().unwrap().clone();
        assert_eq!(created.len(), 2);
        assert_eq!(
            bootstrapped_routes(&created[0]),
            HashMap::from([("native-stable".to_string(), stable_thread)]),
            "each instance is bootstrapped with only its own threads"
        );
        assert_eq!(
            bootstrapped_routes(&created[1]),
            HashMap::from([("native-nightly".to_string(), nightly_thread)])
        );
        let stable_driver = registry.shared.event_driver(project, "stable").await;
        let nightly_driver = registry.shared.event_driver(project, "nightly").await;
        assert!(stable_driver.is_some() && nightly_driver.is_some());
        assert!(
            registry
                .shared
                .event_driver(project, "codex")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_same_native_id_on_two_harnesses_is_not_a_conflict() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "same-native-id").await;
        let stable_thread = ThreadId::new();
        let nightly_thread = ThreadId::new();
        save_thread_on(&store, project, stable_thread, "native-same", "stable").await;
        save_thread_on(&store, project, nightly_thread, "native-same", "nightly").await;
        let (registry, factory, _sink) = discovery_registry(store).await;

        registry
            .get_or_create_harness(project, &config, "stable")
            .await
            .unwrap();
        registry
            .get_or_create_harness(project, &config, "nightly")
            .await
            .unwrap();

        let created = factory.created.lock().unwrap().clone();
        assert_eq!(
            bootstrapped_routes(&created[0]),
            HashMap::from([("native-same".to_string(), stable_thread)])
        );
        assert_eq!(
            bootstrapped_routes(&created[1]),
            HashMap::from([("native-same".to_string(), nightly_thread)])
        );
    }

    #[tokio::test]
    async fn delete_project_shuts_down_every_instance() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "delete-every-instance").await;
        let stable_thread = ThreadId::new();
        let nightly_thread = ThreadId::new();
        save_thread_on(&store, project, stable_thread, "native-stable", "stable").await;
        save_thread_on(&store, project, nightly_thread, "native-nightly", "nightly").await;
        let (registry, factory, _sink) = discovery_registry(store).await;
        for harness in ["stable", "nightly"] {
            registry
                .get_or_create_harness(project, &config, harness)
                .await
                .unwrap();
        }
        let driver = registry.shared.event_driver(project, "nightly").await;
        driver
            .unwrap()
            .attach(
                super::LoadedThreadBinding {
                    project_id: project,
                    harness: "nightly".into(),
                    handle: ThreadHandle::opened(
                        nightly_thread,
                        "native-nightly".into(),
                        PathBuf::from("/tmp/test"),
                    ),
                    turn_steering: false,
                    native_model: None,
                },
                super::ClassificationPhase::Primary,
            )
            .await
            .unwrap();
        assert!(registry.shared.coordinator(nightly_thread).await.is_some());

        registry.delete_project(project).await.unwrap();

        let created = factory.created.lock().unwrap().clone();
        assert_eq!(created.len(), 2);
        for harness in &created {
            assert_eq!(harness.shutdown_calls.load(Ordering::SeqCst), 1);
        }
        let authority = registry.shared.project_authority(project).await.unwrap();
        assert!(authority.harness_is_empty().await);
        assert!(registry.shared.coordinator(nightly_thread).await.is_none());
    }

    #[tokio::test]
    async fn a_failed_instance_shutdown_keeps_it_and_its_successors_active() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "delete-partial-failure").await;
        let stable_thread = ThreadId::new();
        let nightly_thread = ThreadId::new();
        save_thread_on(&store, project, stable_thread, "native-stable", "stable").await;
        save_thread_on(&store, project, nightly_thread, "native-nightly", "nightly").await;
        let (registry, factory, _sink) = discovery_registry(store).await;
        for harness in ["stable", "nightly"] {
            registry
                .get_or_create_harness(project, &config, harness)
                .await
                .unwrap();
        }
        attach_primary_on(&registry, project, stable_thread, "native-stable", "stable").await;
        attach_primary_on(
            &registry,
            project,
            nightly_thread,
            "native-nightly",
            "nightly",
        )
        .await;
        // Runtime state the deletion must drop for the stopped instance's thread and keep for the
        // restored one's. The coordinator alone cannot tell: a teardown exit clears it too, but
        // only once the stopped harness closes the thread's stream, and it leaves runtime behind.
        let stable_authority = registry
            .shared
            .thread_authority(stable_thread)
            .await
            .unwrap();
        let nightly_authority = registry
            .shared
            .thread_authority(nightly_thread)
            .await
            .unwrap();
        stable_authority.runtime_entry_or_create();
        nightly_authority.runtime_entry_or_create();
        let created = factory.created.lock().unwrap().clone();
        created[1].fail_next_shutdown();

        let error = registry.delete_project(project).await.unwrap_err();
        assert!(error.to_string().contains("injected"), "{error}");
        assert!(
            registry
                .shared
                .active_harness(project, "stable")
                .await
                .is_none(),
            "a stopped instance cannot serve again"
        );
        let restored = registry
            .shared
            .active_harness(project, "nightly")
            .await
            .expect("the instance whose shutdown failed is restored");
        let nightly: Arc<dyn AgentHarness> = created[1].clone();
        assert!(Arc::ptr_eq(&restored, &nightly));
        assert!(
            registry.shared.coordinator(stable_thread).await.is_none(),
            "a thread of a stopped instance must not stay bound to a harness that is gone"
        );
        assert!(
            registry.shared.coordinator(nightly_thread).await.is_some(),
            "a thread of a restored instance keeps its owner"
        );
        assert!(
            stable_authority.runtime_entry().is_none(),
            "a thread of a stopped instance is released with its runtime state"
        );
        assert!(nightly_authority.runtime_entry().is_some());

        // The retried deletion finds only the restored instance and completes.
        registry.delete_project(project).await.unwrap();
        assert_eq!(created[0].shutdown_calls.load(Ordering::SeqCst), 1);
        assert_eq!(created[1].shutdown_calls.load(Ordering::SeqCst), 2);
        assert!(registry.shared.coordinator(nightly_thread).await.is_none());
    }

    #[tokio::test]
    async fn an_explicit_link_from_a_parent_without_a_live_owner_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, _config) = create_test_project(&store, "link-without-owner").await;
        let parent = ThreadId::new();
        save_thread_on(&store, project, parent, "native-parent", "nightly").await;
        let item_id = ItemId::new();
        let now = Utc::now();
        store
            .append_turn(
                project,
                parent,
                &giskard_core::turn::Turn {
                    id: TurnId::new(),
                    user_input: UserInput::text("spawn a child"),
                    items: vec![Item {
                        id: item_id,
                        harness_item_id: "native-link".into(),
                        payload: ItemPayload::Activity {
                            title: "Sub-agent running".into(),
                            detail: None,
                            metadata: None,
                            subagent: Some(giskard_core::item::SubagentLink {
                                harness_thread_id: "native-child".into(),
                                path: None,
                                initial_prompt: None,
                                action: giskard_core::item::SubagentAction::Started,
                                status: None,
                                message: None,
                            }),
                        },
                        created_at: now,
                    }],
                    model: TurnModel::Known(test_model()),
                    mode: TurnMode::Known(Mode::Build),
                    status: TurnStatus {
                        kind: TurnStatusKind::Completed,
                        message: None,
                    },
                    usage: TokenUsage::default(),
                    diffs: Vec::new(),
                    started_at: now,
                    completed_at: Some(now),
                    skipped_records: 0,
                },
            )
            .await
            .unwrap();
        let (registry, factory, _sink) = discovery_registry(store).await;

        let opened = registry
            .open_subagent_link(project, parent, item_id)
            .await
            .unwrap();
        assert_eq!(
            opened, None,
            "the route answers 409 for a parent with no live owner"
        );
        assert!(
            factory.created.lock().unwrap().is_empty(),
            "no instance is started to admit a link nobody can own"
        );
    }

    #[tokio::test]
    async fn shutdown_drains_every_instance_of_a_project() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "shutdown-every-instance").await;
        let (registry, factory, _sink) = discovery_registry(store).await;
        for harness in ["stable", "nightly"] {
            registry
                .get_or_create_harness(project, &config, harness)
                .await
                .unwrap();
        }

        registry.shutdown().await.unwrap();

        let created = factory.created.lock().unwrap().clone();
        assert_eq!(created.len(), 2);
        for harness in &created {
            assert_eq!(harness.shutdown_calls.load(Ordering::SeqCst), 1);
        }
        let authority = registry.shared.project_authority(project).await.unwrap();
        assert!(authority.harness_is_empty().await);
    }

    #[tokio::test]
    async fn a_child_is_admitted_by_its_parents_instance() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "child-instance").await;
        let (registry, factory, _sink) = discovery_registry(store.clone()).await;
        registry
            .get_or_create_harness(project, &config, "nightly")
            .await
            .unwrap();
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        let thread = ThreadId::new();
        harness.announce(ThreadDiscovered {
            thread,
            harness_thread_id: "native-child".into(),
            parent_harness_thread_id: None,
        });

        let file = wait_for_thread(&store, project, thread).await;
        assert_eq!(file.harness, "nightly");
        let coordinator = wait_for_coordinator(&registry, thread).await;
        assert_eq!(coordinator.binding().await.harness, "nightly");
    }

    #[tokio::test]
    async fn registry_shutdown_quiesces_drivers_before_harness_shutdown() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "shutdown-admission-fence").await;
        let parent = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    parent,
                    "native-parent",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();
        let (registry, factory, _sink) = discovery_registry(store).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        attach_test_primary(&registry, project, parent, "native-parent").await;
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        let gate = harness.gate_claims();
        let child_response = start_gated_link(&registry, project, parent).await;
        wait_for_claim(&harness).await;

        let shutting_down = tokio::spawn({
            let registry = registry.clone();
            async move { registry.shutdown().await }
        });
        tokio::task::yield_now().await;
        assert_eq!(harness.shutdown_calls.load(Ordering::SeqCst), 0);
        assert!(!shutting_down.is_finished());
        gate.notify_one();

        let child = child_response.await.unwrap().unwrap().unwrap();
        shutting_down.await.unwrap().unwrap();
        assert_eq!(harness.shutdown_calls.load(Ordering::SeqCst), 1);
        assert!(
            harness
                .shutdown_observed_finished_claim
                .load(Ordering::SeqCst)
        );
        assert!(registry.shared.coordinator(child).await.is_none());
    }

    #[tokio::test]
    #[traced_test]
    async fn admission_never_binds_a_persisted_native_id_to_a_second_thread() {
        // A sub-agent materialized in one server lifetime, then, after a restart, linked again
        // by a harness that lost its bindings and answers the claim with a new thread (what the
        // Claude Code adapter did before it installed its bootstrap). The second thread is
        // refused: its file would make the next bootstrap reject the project's harness.
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "duplicate-native-id").await;
        let parent = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    parent,
                    "native-parent",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();

        // First lifetime: the link materializes the sub-agent thread.
        let (first, _, _) = discovery_registry(store.clone()).await;
        first
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        attach_test_primary(&first, project, parent, "native-parent").await;
        let persisted = start_gated_link(&first, project, parent)
            .await
            .await
            .unwrap()
            .unwrap()
            .expect("the first link materializes the sub-agent");
        first.shutdown().await.unwrap();

        // After the restart: a second registry over the same store, whose harness forgot the
        // binding the bootstrap gave it.
        let (second, factory, _) = discovery_registry(store.clone()).await;
        second
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        harness.routes.lock().unwrap().remove("native-child");
        attach_test_primary(&second, project, parent, "native-parent").await;
        let refused = start_gated_link(&second, project, parent)
            .await
            .await
            .unwrap()
            .unwrap();
        assert_eq!(refused, None);
        let graph = crate::thread_graph::load_thread_graph(&store, project)
            .await
            .unwrap();
        assert_eq!(
            graph
                .values()
                .filter(|thread| thread.harness_thread_id == "native-child")
                .map(|thread| thread.id)
                .collect::<Vec<_>>(),
            [persisted]
        );
        logs_assert(a_line_with(&[
            " WARN ",
            "refusing to materialize a second thread for a native id the project already binds",
            &format!("existing_thread_id={persisted}"),
        ]));
        second.shutdown().await.unwrap();

        // The next lifetime still constructs the project's harness.
        let (third, _, _) = discovery_registry(store.clone()).await;
        third
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        third.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn discovered_native_thread_becomes_a_hidden_orphan_with_an_owner() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "discovered-orphan").await;
        let (registry, factory, _sink) = discovery_registry(store.clone()).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        let thread = ThreadId::new();
        harness.announce(ThreadDiscovered {
            thread,
            harness_thread_id: "native-child".into(),
            parent_harness_thread_id: None,
        });

        let file = wait_for_thread(&store, project, thread).await;
        assert_eq!(file.kind, giskard_core::ThreadKind::Orphan);
        assert_eq!(file.current_model, TurnModel::Unknown);
        assert_eq!(file.mode, TurnMode::Unknown);
        assert_eq!(file.harness_thread_id, "native-child");
        assert_eq!(file.parent_thread_id, None);
        assert_eq!(file.spawned_by_turn_id, None);
        // PersistStore reserves revision zero for legacy files and promotes every new record.
        assert_eq!(file.revision, 1);
        assert_eq!(
            file.version,
            giskard_persist::store::THREAD_METADATA_VERSION
        );
        assert_eq!(file.context_window, 0);
        assert!(file.model_context_windows.is_empty());
        assert_eq!(file.permission_preset, PermissionPreset::AskFirst);
        assert!(file.model_efforts.is_empty());
        assert_eq!(file.tokens, TokenLedger::default());
        assert_eq!(file.created_at, file.updated_at);
        assert!(!file.archived);
        assert!(file.git_workspace.is_none());
        wait_for_coordinator(&registry, thread).await;

        let turn = TurnId::new();
        harness.append_event(thread, AgentEvent::TurnStarted { thread, turn });
        harness.append_event(
            thread,
            AgentEvent::ItemCompleted {
                thread,
                turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: "native-agent-message".into(),
                    payload: ItemPayload::AgentMessage {
                        text: "hello".into(),
                    },
                    created_at: Utc::now(),
                },
            },
        );
        harness.append_event(
            thread,
            AgentEvent::TurnCompleted {
                thread,
                turn,
                usage: TokenUsage::default(),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
            },
        );
        let turns = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let turns = store.load_all_turns(project, thread).await.unwrap();
                if turns.len() == 1 {
                    return turns;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("discovered thread turn was not persisted");
        assert_eq!(turns[0].id, turn);
        assert_eq!(
            turns[0].user_input,
            UserInput::text("Unclassified native turn")
        );
        registry.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[traced_test]
    async fn discovery_for_a_primary_is_ignored() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "primary-discovery").await;
        let primary = ThreadId::new();
        store
            .save_thread(
                project,
                &test_thread_file(
                    project,
                    primary,
                    "native-primary",
                    giskard_core::ThreadKind::Primary,
                ),
            )
            .await
            .unwrap();
        let (registry, factory, sink) = discovery_registry(store.clone()).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        let mut probe = sink.probe();
        let harness = factory.harness.lock().unwrap().clone().unwrap();
        harness.announce(ThreadDiscovered {
            thread: primary,
            harness_thread_id: "native-primary".into(),
            parent_harness_thread_id: None,
        });
        wait_for_discovery_records(&mut probe, &["native-primary"]).await;
        let unchanged = store.load_thread(project, primary).await.unwrap().unwrap();
        assert_eq!(unchanged.kind, giskard_core::ThreadKind::Primary);
        assert!(registry.shared.coordinator(primary).await.is_none());
        logs_assert(a_line_with(&[
            " WARN ",
            "ignoring traffic discovery for an already persisted primary thread",
        ]));
        registry.shutdown().await.unwrap();
    }

    #[tokio::test]
    #[traced_test]
    async fn discovery_consumer_retries_a_failed_record_after_success() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "discovery-recovery").await;
        let (registry, factory, sink) = discovery_registry(store.clone()).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        let mut probe = sink.probe();
        let harness = factory.harness.lock().unwrap().clone().unwrap();

        store.delete_project(project).await.unwrap();
        let dropped = ThreadId::new();
        harness.announce(ThreadDiscovered {
            thread: dropped,
            harness_thread_id: "native-dropped".into(),
            parent_harness_thread_id: None,
        });
        wait_for_discovery_records(&mut probe, &["native-dropped"]).await;
        assert!(store.load_thread(project, dropped).await.unwrap().is_none());
        logs_assert(a_line_with(&[
            " WARN ",
            "project disappeared before a discovered native thread could be admitted",
        ]));

        store
            .create_project(project, "discovery-recovery", "/tmp/test", "codex")
            .await
            .unwrap();
        let admitted = ThreadId::new();
        harness.announce(ThreadDiscovered {
            thread: admitted,
            harness_thread_id: "native-admitted".into(),
            parent_harness_thread_id: None,
        });
        wait_for_discovery_records(&mut probe, &["native-admitted", "native-dropped"]).await;
        let admitted_file = wait_for_thread(&store, project, admitted).await;
        assert_eq!(admitted_file.kind, giskard_core::ThreadKind::Orphan);
        wait_for_coordinator(&registry, admitted).await;
        let retried_file = wait_for_thread(&store, project, dropped).await;
        assert_eq!(retried_file.kind, giskard_core::ThreadKind::Orphan);
        wait_for_coordinator(&registry, dropped).await;
        registry.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn discovery_consumer_stops_on_registry_shutdown() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project, config) = create_test_project(&store, "discovery-shutdown").await;
        let (registry, _, _sink) = discovery_registry(store).await;
        registry
            .get_or_create_harness(project, &config, "codex")
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), registry.shutdown())
            .await
            .expect("registry shutdown timed out")
            .unwrap();
    }

    /// The bindings only prevent a second identity if they are in place before anything can open a
    /// thread. Publishing the harness first and binding afterwards would let a concurrent caller
    /// take it out of the map in between — so the harness must not be reachable until it is bound.
    #[tokio::test]
    async fn a_harness_is_not_reachable_until_its_bindings_are_registered() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let harness = Arc::new(BindingOrderHarness {
            bound: Arc::new(AtomicUsize::new(0)),
            opened_before_bound: Arc::new(AtomicUsize::new(0)),
            authority_probe: StdMutex::new(None),
            observed_runtime_before_return: AtomicBool::new(false),
        });
        let factory_calls = Arc::new(AtomicUsize::new(0));
        let registry = Arc::new(super::HarnessRegistry::new(
            Arc::new(BindingOrderFactory {
                harness: harness.clone(),
                calls: factory_calls.clone(),
            }),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
        ));
        let config = store
            .load_project(project_id)
            .await
            .unwrap()
            .expect("the project we just created");

        // One caller creates the harness; binding it takes 300ms.
        let creator = {
            let registry = registry.clone();
            let config = config.clone();
            tokio::spawn(async move {
                registry
                    .get_or_create_harness(project_id, &config, "codex")
                    .await
            })
        };

        // Others arrive while that binding is still in flight — the exact window in which a
        // harness published too early would be handed out unbound.
        let mut racers = Vec::new();
        for _ in 0..4 {
            let registry = registry.clone();
            let config = config.clone();
            racers.push(tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                if let Ok(h) = registry
                    .get_or_create_harness(project_id, &config, "codex")
                    .await
                {
                    let (updates, _) = giskard_harness::thread_update_channel();
                    let _ = h
                        .open_thread(giskard_harness::OpenThreadOptions {
                            project: project_id,
                            thread: ThreadId::new(),
                            workspace_root: "/tmp/test".into(),
                            resume: Some("native-child".into()),
                            initial_model: ModelRef {
                                provider: "openai".into(),
                                model: "gpt-test".into(),
                                reasoning_effort: None,
                            },
                            updates,
                        })
                        .await;
                }
            }));
        }
        creator.await.unwrap().expect("harness is created");
        for racer in racers {
            racer.await.unwrap();
        }

        assert!(harness.bound.load(Ordering::SeqCst) > 0, "bindings ran");
        assert_eq!(
            harness.opened_before_bound.load(Ordering::SeqCst),
            0,
            "no thread may be opened on a harness that has not been given its bindings"
        );
        assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn first_message_runtime_exists_before_native_open_returns() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (_project_id, config) = create_test_project(&store, "first-message").await;
        let harness = Arc::new(BindingOrderHarness {
            bound: Arc::new(AtomicUsize::new(1)),
            opened_before_bound: Arc::new(AtomicUsize::new(0)),
            authority_probe: StdMutex::new(None),
            observed_runtime_before_return: AtomicBool::new(false),
        });
        let registry = super::HarnessRegistry::new(
            Arc::new(BindingOrderFactory {
                harness: harness.clone(),
                calls: Arc::new(AtomicUsize::new(0)),
            }),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        *harness.authority_probe.lock().unwrap() = Some(Arc::downgrade(&registry.shared));
        let thread_id = ThreadId::new();

        let result = registry
            .open_thread(
                &config,
                "codex",
                "/tmp/test",
                thread_id,
                None,
                ModelRef {
                    provider: "openai".into(),
                    model: "gpt-test".into(),
                    reasoning_effort: None,
                },
            )
            .await;

        assert!(result.is_err());
        assert!(
            harness
                .observed_runtime_before_return
                .load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn runtime_entry_does_not_require_a_coordinator() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let shared =
            super::RegistryShared::new(Arc::new(Hub::new()), store.clone(), ledger::spawn(store));
        let authority = shared
            .intern_thread_authority(ThreadId::new(), ProjectId::new())
            .await
            .unwrap();

        let _permit = shared.services.runtime.restoration_permit(&authority);

        assert!(authority.runtime_entry().is_some());
        assert!(authority.coordinator().await.is_none());
    }

    #[tokio::test]
    async fn different_project_harness_creation_remains_globally_serialized() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (first_id, first) = create_test_project(&store, "first").await;
        let (second_id, second) = create_test_project(&store, "second").await;
        let calls = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let registry = Arc::new(super::HarnessRegistry::new(
            Arc::new(SerializedFactory {
                calls: calls.clone(),
                active: active.clone(),
                max_active: max_active.clone(),
            }),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        ));

        let first_call = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .get_or_create_harness(first_id, &first, "codex")
                    .await
            })
        };
        let second_call = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .get_or_create_harness(second_id, &second, "codex")
                    .await
            })
        };
        first_call.await.unwrap().unwrap();
        second_call.await.unwrap().unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(max_active.load(Ordering::SeqCst), 1);
        assert!(
            registry
                .shared
                .active_harness(first_id, "codex")
                .await
                .is_some()
        );
        assert!(
            registry
                .shared
                .active_harness(second_id, "codex")
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn harness_creation_cannot_publish_after_shutdown_fence() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let (project_id, config) = create_test_project(&store, "project").await;
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let harness = Arc::new(ShutdownHarness {
            calls: Arc::new(AtomicUsize::new(0)),
            fail: false,
        });
        let registry = Arc::new(super::HarnessRegistry::new(
            Arc::new(BlockingFactory {
                started: started.clone(),
                release: release.clone(),
                harness: harness.clone(),
            }),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        ));

        let creating = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .get_or_create_harness(project_id, &config, "codex")
                    .await
            })
        };
        started.notified().await;
        let shutting_down = {
            let registry = registry.clone();
            tokio::spawn(async move { registry.shutdown().await })
        };
        tokio::task::yield_now().await;
        release.notify_one();

        creating.await.unwrap().unwrap();
        shutting_down.await.unwrap().unwrap();
        let authority = registry.shared.project_authority(project_id).await.unwrap();
        assert!(authority.harness_is_empty().await);
        assert_eq!(harness.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn conflicting_durable_bindings_prevent_harness_publication() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        for thread_id in [ThreadId::new(), ThreadId::new()] {
            store
                .save_thread(
                    project_id,
                    &ThreadFile {
                        revision: 0,
                        version: giskard_persist::store::THREAD_METADATA_VERSION,
                        id: thread_id,
                        project_id,
                        title: "conflict".into(),
                        harness_thread_id: "duplicate-native-id".into(),
                        harness: "codex".into(),
                        parent_thread_id: None,
                        spawned_by_turn_id: None,
                        kind: giskard_core::ThreadKind::Primary,
                        mode: TurnMode::Known(Mode::Build),
                        current_model: TurnModel::Known(ModelRef {
                            provider: "openai".into(),
                            model: "test".into(),
                            reasoning_effort: None,
                        }),
                        context_window: 128_000,
                        model_context_windows: Default::default(),
                        permission_preset: PermissionPreset::AskFirst,
                        model_efforts: Default::default(),
                        tokens: TokenLedger::default(),
                        created_at: now,
                        updated_at: now,
                        archived: false,
                        git_workspace: None,
                    },
                )
                .await
                .unwrap();
        }
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
        );
        let config = store.load_project(project_id).await.unwrap().unwrap();

        let error = match registry
            .get_or_create_harness(project_id, &config, "codex")
            .await
        {
            Ok(_) => panic!("conflicting durable identities must prevent harness creation"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("bound more than once"));
        let authority = registry
            .shared
            .project_authority(project_id)
            .await
            .expect("verified project has an authority shell");
        assert!(
            authority.harness_is_empty().await,
            "a conflicting bootstrap must not publish any harness state"
        );
    }

    #[tokio::test]
    async fn registry_shutdown_attempts_every_harness_and_is_idempotent() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let hub = Arc::new(Hub::new());
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            hub,
            store.clone(),
            ledger::spawn(store),
        );
        let successful_calls = Arc::new(AtomicUsize::new(0));
        let failing_calls = Arc::new(AtomicUsize::new(0));
        let successful = registry
            .shared
            .intern_project_authority(ProjectId::new())
            .await;
        {
            let mut transitions = registry.shared.harness_transitions.lock().await;
            transitions
                .project(&successful, "codex")
                .await
                .publish_active(
                    Arc::new(ShutdownHarness {
                        calls: successful_calls.clone(),
                        fail: false,
                    }),
                    super::DriverHandle::disconnected(),
                    Vec::new(),
                );
        }
        let failing = registry
            .shared
            .intern_project_authority(ProjectId::new())
            .await;
        {
            let mut transitions = registry.shared.harness_transitions.lock().await;
            transitions.project(&failing, "codex").await.publish_active(
                Arc::new(ShutdownHarness {
                    calls: failing_calls.clone(),
                    fail: true,
                }),
                super::DriverHandle::disconnected(),
                Vec::new(),
            );
        }

        let error = registry.shutdown().await.unwrap_err();
        assert!(error.to_string().contains("injected shutdown failure"));
        assert_eq!(successful_calls.load(Ordering::SeqCst), 1);
        assert_eq!(failing_calls.load(Ordering::SeqCst), 1);

        registry.shutdown().await.unwrap();
        assert_eq!(successful_calls.load(Ordering::SeqCst), 1);
        assert_eq!(failing_calls.load(Ordering::SeqCst), 1);
        assert!(
            registry
                .shared
                .harness_transitions
                .lock()
                .await
                .is_shutting_down()
        );
    }

    #[tokio::test]
    async fn registry_task_shutdown_waits_and_refuses_late_registration() {
        let tracker = Arc::new(super::RegistryTaskTracker::default());
        let permit = tracker.register().unwrap();
        let waiting = tokio::spawn({
            let tracker = tracker.clone();
            async move {
                tracker
                    .close_and_wait(std::time::Duration::from_secs(1))
                    .await
            }
        });

        tokio::task::yield_now().await;
        assert!(tracker.register().is_none());
        assert!(!waiting.is_finished());
        drop(permit);
        waiting.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn deleting_harness_cannot_be_replaced() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let harness: Arc<dyn AgentHarness> = Arc::new(ShutdownHarness {
            calls: Arc::new(AtomicUsize::new(0)),
            fail: false,
        });
        let authority = registry.shared.intern_project_authority(project_id).await;
        {
            let mut transitions = registry.shared.harness_transitions.lock().await;
            transitions
                .project(&authority, "codex")
                .await
                .publish_active(harness, super::DriverHandle::disconnected(), Vec::new());
            transitions
                .project_all(&authority)
                .await
                .begin_delete_all()
                .unwrap();
        }
        let config: ProjectConfig = serde_json::from_value(serde_json::json!({
            "version": 1,
            "id": project_id,
            "name": "test",
            "dir": "/tmp",
            "harness": "replay",
            "created_at": "2026-08-26T00:00:00Z",
            "updated_at": "2026-08-26T00:00:00Z"
        }))
        .unwrap();
        let error = match registry
            .get_or_create_harness(project_id, &config, "codex")
            .await
        {
            Ok(_) => panic!("deleting harness must not be replaced"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("being deleted"));
    }

    #[tokio::test]
    async fn failed_project_deletion_restores_the_same_active_harness() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let harness: Arc<dyn AgentHarness> = Arc::new(ShutdownHarness {
            calls: Arc::new(AtomicUsize::new(0)),
            fail: true,
        });
        let authority = registry.shared.intern_project_authority(project_id).await;
        {
            let mut transitions = registry.shared.harness_transitions.lock().await;
            transitions
                .project(&authority, "codex")
                .await
                .publish_active(
                    harness.clone(),
                    super::DriverHandle::responsive_for_test(),
                    Vec::new(),
                );
        }

        let error = registry.delete_project(project_id).await.unwrap_err();
        assert!(error.to_string().contains("injected shutdown failure"));
        let mut transitions = registry.shared.harness_transitions.lock().await;
        let restored = transitions
            .project(&authority, "codex")
            .await
            .active()
            .expect("failed deletion restores an active harness");
        assert!(Arc::ptr_eq(&restored, &harness));
    }

    #[tokio::test]
    async fn failed_project_quiesce_restores_harness_without_shutting_it_down() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let harness: Arc<dyn AgentHarness> = Arc::new(ShutdownHarness {
            calls: calls.clone(),
            fail: false,
        });
        let authority = registry.shared.intern_project_authority(project_id).await;
        {
            let mut transitions = registry.shared.harness_transitions.lock().await;
            transitions
                .project(&authority, "codex")
                .await
                .publish_active(
                    harness.clone(),
                    super::DriverHandle::disconnected(),
                    Vec::new(),
                );
        }

        let error = registry.delete_project(project_id).await.unwrap_err();
        assert!(error.to_string().contains("project event driver is gone"));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let mut transitions = registry.shared.harness_transitions.lock().await;
        let restored = transitions
            .project(&authority, "codex")
            .await
            .active()
            .expect("failed quiesce restores the active harness");
        assert!(Arc::ptr_eq(&restored, &harness));
    }

    #[tokio::test]
    async fn authority_catalog_preserves_absence_replace_and_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
        );
        let (project_id, config) = create_test_project(&store, "project").await;
        assert!(
            registry
                .project_model_catalog(&config, "codex")
                .await
                .is_none()
        );

        let first = vec![ModelDescriptor::conservative("provider", "first")];
        registry
            .replace_project_model_catalog(&config, "codex", first.clone())
            .await;
        assert_eq!(
            registry.project_model_catalog(&config, "codex").await,
            Some(first)
        );

        let second = vec![ModelDescriptor::conservative("provider", "second")];
        registry
            .replace_project_model_catalog(&config, "codex", second.clone())
            .await;
        assert_eq!(
            registry.project_model_catalog(&config, "codex").await,
            Some(second)
        );

        registry.remove_project_model_catalog(project_id).await;
        assert!(
            registry
                .project_model_catalog(&config, "codex")
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn project_authority_adopts_the_contended_lifecycle_mutex() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let guard = registry.lock_project_lifecycle(project_id).await;
        let interned_lock = registry
            .shared
            .projects
            .lock()
            .await
            .unpublished_locks
            .get(&project_id)
            .and_then(super::WeakLifecycleLock::upgrade)
            .expect("held lifecycle lock remains interned");

        let authority = registry.shared.intern_project_authority(project_id).await;
        assert!(authority.lifecycle_lock().ptr_eq(&interned_lock));
        assert!(
            !registry
                .shared
                .projects
                .lock()
                .await
                .unpublished_locks
                .contains_key(&project_id)
        );
        drop(guard);
    }

    #[tokio::test]
    async fn arbitrary_project_lookup_and_lock_do_not_intern_authority() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();

        assert!(
            registry
                .shared
                .project_authority(project_id)
                .await
                .is_none()
        );
        let guard = registry.lock_project_lifecycle(project_id).await;
        assert!(
            registry
                .shared
                .project_authority(project_id)
                .await
                .is_none()
        );
        drop(guard);
        assert!(
            registry
                .shared
                .project_authority(project_id)
                .await
                .is_none()
        );
    }

    pub(super) fn test_coordinator(
        classification: super::ClassificationPhase,
    ) -> super::ThreadCoordinator {
        super::ThreadCoordinator::new(
            super::LoadedThreadBinding {
                project_id: ProjectId::new(),
                harness: "codex".into(),
                handle: ThreadHandle::detached(ThreadId::new(), "native-test".into()),
                turn_steering: false,
                native_model: None,
            },
            classification,
        )
    }

    async fn install_test_coordinator(
        shared: &super::RegistryShared,
        coordinator: Arc<super::ThreadCoordinator>,
    ) -> Arc<super::ThreadAuthority> {
        let binding = coordinator.binding().await;
        let authority = shared
            .intern_thread_authority(binding.handle.thread, binding.project_id)
            .await
            .unwrap();
        assert!(
            authority
                .install_coordinator_if_empty(coordinator)
                .await
                .is_ok()
        );
        authority
    }

    pub(super) fn test_turn_context() -> TurnContext {
        TurnContext {
            user_input: UserInput::text("test"),
            model: TurnModel::Known(ModelRef {
                provider: "openai".into(),
                model: "test".into(),
                reasoning_effort: None,
            }),
            mode: TurnMode::Known(Mode::Build),
            kind: TurnContextKind::User,
        }
    }

    #[tokio::test]
    async fn forgetting_and_reopening_reuses_the_same_thread_authority() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let first = Arc::new(test_coordinator(super::ClassificationPhase::Primary));
        let binding = first.binding().await;
        let thread_id = binding.handle.thread;
        let authority = install_test_coordinator(&registry.shared, first.clone()).await;

        let _ = first
            .owner_exited(super::ForwarderExitReason::StreamEndedWithoutTurn)
            .await;

        registry.forget_thread(thread_id).await;
        assert!(authority.coordinator().await.is_none());
        let retained = registry.shared.thread_authority(thread_id).await.unwrap();
        assert!(Arc::ptr_eq(&authority, &retained));

        let reopened = Arc::new(super::ThreadCoordinator::new(
            binding,
            super::ClassificationPhase::Primary,
        ));
        let reopened_authority = install_test_coordinator(&registry.shared, reopened).await;
        assert!(Arc::ptr_eq(&authority, &reopened_authority));
        assert!(authority.coordinator().await.is_some());
    }

    #[tokio::test]
    async fn thread_authority_rejects_a_second_project_association() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let shared =
            super::RegistryShared::new(Arc::new(Hub::new()), store.clone(), ledger::spawn(store));
        let thread_id = ThreadId::new();
        let first_project = ProjectId::new();
        let second_project = ProjectId::new();
        let authority = shared
            .intern_thread_authority(thread_id, first_project)
            .await
            .unwrap();

        let error = match shared
            .intern_thread_authority(thread_id, second_project)
            .await
        {
            Ok(_) => panic!("a stable thread authority cannot change projects"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            super::ThreadProjectMismatch {
                thread_id,
                existing_project_id: first_project,
                requested_project_id: second_project,
            }
        );
        assert!(Arc::ptr_eq(
            &authority,
            &shared.thread_authority(thread_id).await.unwrap()
        ));
    }

    #[tokio::test]
    async fn thread_authority_adopts_the_contended_owner_mutex() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let shared =
            super::RegistryShared::new(Arc::new(Hub::new()), store.clone(), ledger::spawn(store));
        let thread_id = ThreadId::new();
        let owner_guard = super::lock_thread_owner(&shared.threads, thread_id).await;
        let interned_owner = shared
            .threads
            .lock()
            .await
            .unpublished_locks
            .get(&thread_id)
            .and_then(super::WeakOwnerLock::upgrade)
            .expect("held owner mutex remains weakly interned");

        let authority = shared
            .intern_thread_authority(thread_id, ProjectId::new())
            .await
            .unwrap();
        assert!(authority.owner_lock().ptr_eq(&interned_owner));
        assert!(!authority.owner_lock().is_unlocked());
        assert!(
            !shared
                .threads
                .lock()
                .await
                .unpublished_locks
                .contains_key(&thread_id)
        );
        drop(owner_guard);
    }

    /// The workspace size monitor reads which threads are busy; only published authorities with a
    /// running turn (or command) are.
    #[tokio::test]
    async fn busy_thread_ids_lists_threads_with_a_running_turn() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let [working, idle] = std::array::from_fn(|_| ThreadId::new());
        let project_id = ProjectId::new();
        let mut authorities = Vec::new();
        for thread_id in [working, idle] {
            authorities.push(
                registry
                    .shared
                    .intern_thread_authority(thread_id, project_id)
                    .await
                    .unwrap(),
            );
        }
        assert!(registry.busy_thread_ids().await.is_empty());

        let mut lease = registry
            .shared
            .services
            .runtime
            .reserve_turn(
                &authorities[0],
                super::TurnReservation {
                    project_id,
                    harness_thread_id: "native".into(),
                    mode: TurnMode::Known(Mode::Build),
                    model: TurnModel::Unknown,
                    context_kind: "user",
                },
            )
            .unwrap();
        assert_eq!(
            registry.busy_thread_ids().await,
            std::collections::HashSet::from([working])
        );
        let _ = lease.release();
        assert!(registry.busy_thread_ids().await.is_empty());
    }

    #[tokio::test]
    async fn empty_thread_authority_is_absent_from_coordinator_lookups_and_scans() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let thread_id = ThreadId::new();
        registry
            .shared
            .intern_thread_authority(thread_id, ProjectId::new())
            .await
            .unwrap();

        assert!(registry.loaded_thread_binding(thread_id).await.is_none());
        assert!(
            registry
                .shared
                .coordinator_snapshot()
                .await
                .into_iter()
                .all(|(candidate, _)| candidate != thread_id)
        );
    }

    #[tokio::test]
    async fn runtime_facade_resolves_one_registry_owned_support() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();

        assert!(registry.thread_runtime(thread_id).await.is_none());
        assert!(registry.shared.thread_authority(thread_id).await.is_none());

        let first = registry
            .verified_thread_runtime(project_id, thread_id)
            .await
            .unwrap();
        let handle = ThreadHandle::detached(thread_id, "facade-native".into());
        let _lease = first.reserve_turn_for_test(turn_reservation(
            project_id,
            &handle,
            &test_turn_context(),
        ));

        let later = registry.thread_runtime(thread_id).await.unwrap();
        assert!(later.has_active_turn());
        assert!(
            registry
                .runtime_overview()
                .threads
                .iter()
                .any(|summary| summary.thread_id == thread_id)
        );
    }

    #[tokio::test]
    async fn loaded_thread_binding_is_coherent_across_coordinator_replacement() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let authority = registry
            .shared
            .intern_thread_authority(thread_id, project_id)
            .await
            .unwrap();
        let model_a = ModelRef {
            provider: "provider-a".into(),
            model: "model-a".into(),
            reasoning_effort: None,
        };
        let coordinator_a = Arc::new(super::ThreadCoordinator::new(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: ThreadHandle::detached(thread_id, "native-a".into()),
                turn_steering: true,
                native_model: Some(model_a.clone()),
            },
            super::ClassificationPhase::Primary,
        ));
        assert!(
            authority
                .install_coordinator_if_empty(coordinator_a.clone())
                .await
                .is_ok()
        );

        let snapshot_a = registry.loaded_thread_binding(thread_id).await.unwrap();
        let model_b = ModelRef {
            provider: "provider-b".into(),
            model: "model-b".into(),
            reasoning_effort: None,
        };
        let coordinator_b = Arc::new(super::ThreadCoordinator::new(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: ThreadHandle::detached(thread_id, "native-b".into()),
                turn_steering: false,
                native_model: Some(model_b.clone()),
            },
            super::ClassificationPhase::Primary,
        ));
        assert!(authority.clear_coordinator_if(&coordinator_a).await);
        assert!(
            authority
                .install_coordinator_if_empty(coordinator_b)
                .await
                .is_ok()
        );

        assert_eq!(snapshot_a.handle().harness_thread_id, "native-a");
        assert!(snapshot_a.turn_steering());
        assert_eq!(snapshot_a.native_model(), Some(&model_a));
        let snapshot_b = registry.loaded_thread_binding(thread_id).await.unwrap();
        assert_eq!(snapshot_b.handle().harness_thread_id, "native-b");
        assert!(!snapshot_b.turn_steering());
        assert_eq!(snapshot_b.native_model(), Some(&model_b));
    }

    #[tokio::test]
    async fn loaded_thread_binding_distinguishes_absent_unknown_and_known_model() {
        let tmp = tempfile::tempdir().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let registry = super::HarnessRegistry::new(
            Arc::new(UnusedHarnessFactory),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        );
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let authority = registry
            .shared
            .intern_thread_authority(thread_id, project_id)
            .await
            .unwrap();
        assert!(registry.loaded_thread_binding(thread_id).await.is_none());

        let unknown_coordinator = Arc::new(super::ThreadCoordinator::new(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: ThreadHandle::detached(thread_id, "native-unknown".into()),
                turn_steering: false,
                native_model: None,
            },
            super::ClassificationPhase::Primary,
        ));
        assert!(
            authority
                .install_coordinator_if_empty(unknown_coordinator.clone())
                .await
                .is_ok()
        );
        let unknown = registry.loaded_thread_binding(thread_id).await.unwrap();
        assert!(unknown.native_model().is_none());

        let model = ModelRef {
            provider: "provider".into(),
            model: "model".into(),
            reasoning_effort: None,
        };
        let known = Arc::new(super::ThreadCoordinator::new(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: ThreadHandle::detached(thread_id, "native-known".into()),
                turn_steering: false,
                native_model: Some(model.clone()),
            },
            super::ClassificationPhase::Primary,
        ));
        assert!(authority.clear_coordinator_if(&unknown_coordinator).await);
        assert!(authority.install_coordinator_if_empty(known).await.is_ok());
        let known = registry.loaded_thread_binding(thread_id).await.unwrap();
        assert_eq!(known.native_model(), Some(&model));
    }
}
