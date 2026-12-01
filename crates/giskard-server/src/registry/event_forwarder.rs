use super::*;

/// Read half of the duplicate-notice gate: whether this notice was already recorded.
fn is_duplicate_notice(
    seen_notices: &HashSet<(Option<TurnId>, String)>,
    event: &AgentEvent,
) -> bool {
    let AgentEvent::Notice { turn, message, .. } = event else {
        return false;
    };
    seen_notices.contains(&(*turn, message.clone()))
}

fn event_item_identity(event: &AgentEvent) -> Option<(TurnId, &str, ItemId)> {
    match event {
        AgentEvent::ItemStarted { turn, item, .. } if !item.harness_item_id.is_empty() => {
            Some((*turn, item.harness_item_id.as_str(), item.id))
        }
        AgentEvent::ItemCompleted { turn, item, .. } if !item.harness_item_id.is_empty() => {
            Some((*turn, item.harness_item_id.as_str(), item.id))
        }
        _ => None,
    }
}

/// Harness-neutral native item identity retained by one thread's event forwarder.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct HarnessItemId(String);

impl HarnessItemId {
    fn new(value: String) -> Self {
        Self(value)
    }
}

/// Scoped harness item identity; native item IDs need only be unique within a turn.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct HarnessItemKey {
    turn_id: TurnId,
    harness_item_id: HarnessItemId,
}

impl HarnessItemKey {
    fn new(turn_id: TurnId, harness_item_id: HarnessItemId) -> Self {
        Self {
            turn_id,
            harness_item_id,
        }
    }
}

/// Read half of the item-identity gate: the conflict tuple, or `None`. Never inserts.
fn item_identity_conflict(
    item_ids_by_harness: &HashMap<HarnessItemKey, ItemId>,
    event: &AgentEvent,
) -> Option<(TurnId, String, ItemId, ItemId)> {
    let (turn, harness_item_id, item_id) = event_item_identity(event)?;
    let identity_key = HarnessItemKey::new(turn, HarnessItemId::new(harness_item_id.to_owned()));
    match item_ids_by_harness.get(&identity_key) {
        Some(existing_item_id) if *existing_item_id != item_id => {
            Some((turn, harness_item_id.to_owned(), *existing_item_id, item_id))
        }
        _ => None,
    }
}

fn track_item_identity(
    item_ids_by_harness: &mut HashMap<HarnessItemKey, ItemId>,
    event: &AgentEvent,
) -> Option<(TurnId, String, ItemId, ItemId)> {
    if let Some(conflict) = item_identity_conflict(item_ids_by_harness, event) {
        return Some(conflict);
    }
    let (turn, harness_item_id, item_id) = event_item_identity(event)?;
    let identity_key = HarnessItemKey::new(turn, HarnessItemId::new(harness_item_id.to_owned()));
    item_ids_by_harness.insert(identity_key, item_id);
    None
}

fn event_item_delta_kind(event: &AgentEvent) -> Option<&'static str> {
    match event {
        AgentEvent::ItemDelta {
            delta: ItemDelta::Text { .. },
            ..
        } => Some("text"),
        AgentEvent::ItemDelta {
            delta: ItemDelta::CommandOutput { .. },
            ..
        } => Some("command_output"),
        _ => None,
    }
}

struct CompletedItemDiagnostics {
    turn_id: TurnId,
    item_id: ItemId,
    harness_item_id: String,
    payload_kind: &'static str,
}

fn completed_item_diagnostics(event: &AgentEvent) -> Option<CompletedItemDiagnostics> {
    let AgentEvent::ItemCompleted { turn, item, .. } = event else {
        return None;
    };
    Some(CompletedItemDiagnostics {
        turn_id: *turn,
        item_id: item.id,
        harness_item_id: item.harness_item_id.clone(),
        payload_kind: match item.payload {
            ItemPayload::CommandExecution { .. } => "command_execution",
            ItemPayload::ToolCall { .. } => "tool_call",
            _ => "other",
        },
    })
}

fn log_foreign_thread_event_drop(
    project_id: ProjectId,
    thread_id: ThreadId,
    event_thread_id: ThreadId,
    event: &AgentEvent,
) {
    error!(
        %project_id,
        %thread_id,
        %event_thread_id,
        event_kind = event.kind(),
        event_turn_id = display_opt(event.turn()),
        event_item_id = display_opt(event.item_id()),
        item_delta_kind = event_item_delta_kind(event),
        "dropping harness event for a different thread"
    );
}

fn log_cross_turn_event_drop(
    project_id: ProjectId,
    thread_id: ThreadId,
    owned_turn: TurnId,
    event_turn: TurnId,
    event: &AgentEvent,
    elapsed_ms: u128,
) {
    warn!(
        %project_id,
        %thread_id,
        %owned_turn,
        %event_turn,
        event_kind = event.kind(),
        event_item_id = display_opt(event.item_id()),
        item_delta_kind = event_item_delta_kind(event),
        elapsed_ms,
        "dropping harness event for a different turn on the same thread"
    );
}

fn log_ignored_seen_turn_running_task_start(project_id: ProjectId, event: &AgentEvent) {
    let AgentEvent::ItemStarted { thread, turn, item } = event else {
        return;
    };
    let Some(command) = &item.command else {
        return;
    };
    let status = command.status.as_deref().unwrap_or("in_progress");
    if !command_status_is_running(status) {
        return;
    }
    warn!(
        %project_id,
        thread_id = %thread,
        turn_id = %turn,
        item_id = %item.id,
        harness_item_id = %item.harness_item_id,
        process_id = display_opt(command.process_id.as_deref()),
        command = %command.command,
        status,
        "ignoring running command start for already-persisted turn"
    );
}

async fn terminating_command_before_terminal_completion(
    runtime: &ThreadRuntimeSupport,
    authority: &Arc<ThreadAuthority>,
    event: &AgentEvent,
) -> Option<RunningTask> {
    let AgentEvent::ItemCompleted { turn, item, .. } = event else {
        return None;
    };
    let ItemPayload::CommandExecution { status, .. } = &item.payload else {
        return None;
    };
    if status
        .as_deref()
        .map(command_status_is_running)
        .unwrap_or(false)
    {
        return None;
    }

    let command = runtime.task_by_item(authority, *turn, item.id)?;
    command.terminating.then_some(command)
}

fn log_command_completion_after_terminate(
    project_id: ProjectId,
    command: Option<&RunningTask>,
    event: &AgentEvent,
) {
    let Some(command) = command else {
        return;
    };
    let AgentEvent::ItemCompleted { thread, turn, item } = event else {
        return;
    };
    let ItemPayload::CommandExecution {
        status,
        exit_code,
        duration_ms,
        ..
    } = &item.payload
    else {
        return;
    };
    let Some(status) = status else {
        return;
    };
    if !command_completion_is_normal_success(status, *exit_code) {
        return;
    }

    warn!(
        %project_id,
        thread_id = %thread,
        turn_id = %turn,
        item_id = %item.id,
        harness_item_id = %item.harness_item_id,
        process_id = display_opt(command.process_id.as_deref()),
        command = %command.command,
        status = %status,
        exit_code = display_opt(exit_code.as_ref()),
        duration_ms = display_opt(duration_ms.as_ref()),
        "command completed normally after stop request; Codex did not terminate the process"
    );
}

fn is_terminal_command_completion(event: &AgentEvent) -> bool {
    let AgentEvent::ItemCompleted { item, .. } = event else {
        return false;
    };
    let ItemPayload::CommandExecution { status, .. } = &item.payload else {
        return false;
    };
    !status
        .as_deref()
        .map(command_status_is_running)
        .unwrap_or(false)
}

/// A steer's outcome row (spec SO1): a `UserMessage` carrying the input id of input Giskard sent,
/// delivered or failed.
fn is_steer_outcome_row(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::ItemCompleted { item, .. }
            if matches!(&item.payload, ItemPayload::UserMessage { input_id: Some(_), .. })
    )
}

/// A sub-agent's outcome row: a completed `Activity` that carries the sub-agent's link.
fn is_subagent_outcome(event: &AgentEvent) -> bool {
    matches!(
        event,
        AgentEvent::ItemCompleted { item, .. }
            if matches!(&item.payload, ItemPayload::Activity { subagent: Some(_), .. })
    )
}

fn completed_tool_has_terminal_output(item: &Item) -> bool {
    let ItemPayload::ToolCall { output, status, .. } = &item.payload else {
        return false;
    };
    output.is_some() && !status.as_deref().is_some_and(tool_status_is_running)
}

/// The durable command output of a late completion, for the hub to attach to the wire item.
fn late_command_output(item: &Item) -> Option<WireCommandOutput> {
    let ItemPayload::CommandExecution {
        output,
        output_truncated,
        output_original_bytes,
        output_original_lines,
        ..
    } = &item.payload
    else {
        return None;
    };
    let (original_bytes, original_lines) = giskard_core::resolve_command_output_counts(
        output,
        *output_truncated,
        *output_original_bytes,
        *output_original_lines,
    );
    Some(giskard_core::CommandOutputDescriptor::from_durable(
        output,
        *output_truncated,
        original_bytes,
        original_lines,
        false,
    ))
}

fn command_completion_is_normal_success(status: &str, exit_code: Option<i32>) -> bool {
    matches!(
        normalized_command_status(status).as_str(),
        "completed" | "succeeded" | "success"
    ) && exit_code == Some(0)
}

/// Owns the current turn's completed items and their authoritative `ItemId` index.
/// Keeping both in one type ensures draining a completed turn cannot leave indexes pointing into
/// the previous vector. Native item ids are validated separately and are never used to re-key an
/// item whose Giskard identity is already known.
#[derive(Default)]
struct CurrentTurnItems {
    items: Vec<Item>,
    indexes: HashMap<ItemId, usize>,
}

impl CurrentTurnItems {
    fn len(&self) -> usize {
        self.items.len()
    }

    fn rebuild_indexes(&mut self) {
        self.indexes.clear();
        for (idx, item) in self.items.iter().enumerate() {
            self.indexes.insert(item.id, idx);
        }
    }

    /// Returns true when an inconsistent stale index was detected and repaired.
    fn upsert(&mut self, item: &Item) -> bool {
        if let Some(&idx) = self.indexes.get(&item.id) {
            if let Some(existing) = self
                .items
                .get_mut(idx)
                .filter(|existing| existing.id == item.id)
            {
                *existing = item.clone();
                return false;
            }
            self.rebuild_indexes();
            if let Some(&repaired_idx) = self.indexes.get(&item.id) {
                self.items[repaired_idx] = item.clone();
                return true;
            }
            self.append_indexed(item);
            return true;
        }
        self.append_indexed(item);
        false
    }

    fn append_indexed(&mut self, item: &Item) {
        let idx = self.items.len();
        self.items.push(item.clone());
        self.indexes.insert(item.id, idx);
    }

    fn take(&mut self) -> Vec<Item> {
        self.indexes.clear();
        std::mem::take(&mut self.items)
    }

    /// An item's display position, which its live file record carries.
    fn index_of(&self, id: ItemId) -> Option<usize> {
        self.indexes.get(&id).copied()
    }
}

async fn persisted_turn_ids(
    store: &PersistStore,
    project_id: ProjectId,
    thread_id: ThreadId,
) -> HashSet<TurnId> {
    match store.load_all_turns(project_id, thread_id).await {
        Ok(turns) => turns.into_iter().map(|turn| turn.id).collect(),
        Err(error) => {
            warn!(
                %project_id,
                %thread_id,
                %error,
                "failed to load persisted turn ids; duplicate-turn detection starts empty"
            );
            HashSet::new()
        }
    }
}

/// Whether two model references name one model; the reasoning effort is not part of its identity.
fn same_model(a: &ModelRef, b: &ModelRef) -> bool {
    a.provider == b.provider && a.model == b.model
}

/// Persist the model an external turn's harness reported as the thread's `current_model`.
async fn persist_external_turn_model(
    thread_metadata: &ThreadMetadataService,
    project_id: ProjectId,
    thread_id: ThreadId,
    turn_id: TurnId,
    model: &ModelRef,
) {
    let stored = model.clone();
    let mutation = thread_metadata
        .mutate(project_id, thread_id, move |tf| {
            if !tf
                .current_model
                .as_known()
                .is_some_and(|known| same_model(known, &stored))
            {
                tf.current_model = TurnModel::Known(stored);
            }
        })
        .await;
    match mutation {
        Ok(ThreadMutation::Changed { after, .. }) => info!(
            %project_id,
            %thread_id,
            %turn_id,
            metadata_revision = after.revision,
            provider = %model.provider,
            model = %model.model,
            action = "external_model_adopted",
            "persisted an external turn's reported model as the thread's"
        ),
        Ok(ThreadMutation::Unchanged { current }) => debug!(
            %project_id,
            %thread_id,
            %turn_id,
            metadata_revision = current.revision,
            provider = %model.provider,
            model = %model.model,
            action = "external_model_adopted",
            "an external turn's reported model was already the thread's"
        ),
        Ok(ThreadMutation::Missing) => warn!(
            %project_id,
            %thread_id,
            %turn_id,
            provider = %model.provider,
            model = %model.model,
            action = "external_model_adopted",
            "thread file missing while persisting an external turn's reported model"
        ),
        Err(error) => error!(
            %project_id,
            %thread_id,
            %turn_id,
            provider = %model.provider,
            model = %model.model,
            %error,
            action = "external_model_adopted",
            "failed to persist an external turn's reported model"
        ),
    }
}

/// Persist an effective context window reported by the harness for a turn's model.
async fn persist_model_context_window(
    thread_metadata: &ThreadMetadataService,
    project_id: ProjectId,
    thread_id: ThreadId,
    turn_id: TurnId,
    model: &ModelRef,
    context_window: u32,
) {
    let provider = model.provider.clone();
    let model_id = model.model.clone();
    let stored_model = model.clone();
    match thread_metadata
        .mutate(project_id, thread_id, move |tf| {
            tf.record_model_context_window(&stored_model, context_window);
        })
        .await
    {
        Ok(ThreadMutation::Changed { after, .. }) => info!(
            %project_id,
            %thread_id,
            %turn_id,
            metadata_revision = after.revision,
            provider = %provider,
            model = %model_id,
            context_window,
            "persisted harness-reported model context window"
        ),
        Ok(ThreadMutation::Unchanged { current }) => debug!(
            %project_id,
            %thread_id,
            %turn_id,
            metadata_revision = current.revision,
            provider = %provider,
            model = %model_id,
            context_window,
            "harness-reported model context window was already current"
        ),
        Ok(ThreadMutation::Missing) => warn!(
            %project_id,
            %thread_id,
            %turn_id,
            provider = %provider,
            model = %model_id,
            context_window,
            "thread file missing while persisting model context window"
        ),
        Err(error) => error!(
            %project_id,
            %thread_id,
            %turn_id,
            provider = %provider,
            model = %model_id,
            context_window,
            %error,
            "failed to persist harness-reported model context window"
        ),
    }
}

/// Append a completed `Turn` to the thread file, fold its usage into the thread ledger, persist
/// atomically (§7.1), and hand the usage delta to the global + project ledger actor (§10.2).
/// Best-effort: logs on failure.
#[derive(Clone, Debug, Default)]
struct PersistTurnOutcome {
    history_appended: bool,
    metadata_updated: bool,
    history_error: Option<String>,
}

async fn persist_turn(
    thread_metadata: &ThreadMetadataService,
    ledger: &LedgerHandle,
    project_id: ProjectId,
    thread_id: ThreadId,
    turn: &Turn,
    captured_diffs: &[giskard_core::CapturedDiffRecord],
) -> PersistTurnOutcome {
    // Only completed/interrupted turns carry real usage; capture the bits we need before `turn`
    // moves into the closure.
    let should_record = matches!(
        turn.status.kind,
        TurnStatusKind::Completed | TurnStatusKind::Interrupted
    );
    let model = turn.model.clone();
    let usage = turn.usage;
    let turn_id = turn.id;
    let item_count = turn.items.len();
    let diff_count = turn.diffs.len();
    let status_kind = turn.status.kind;
    let started_at = turn.started_at;
    let completed_at = turn.completed_at;

    // H3 ordering: append the turn to the authoritative JSONL history FIRST, then update the
    // metadata aggregates. A crash between the two leaves the turn in history but not yet in the
    // aggregates cache — recoverable via `recompute_aggregates`.
    let commit = match thread_metadata
        .append_turn_with_diffs(project_id, thread_id, turn, captured_diffs)
        .await
    {
        Ok(commit) => commit,
        Err(e) => {
            warn!(
                %project_id,
                %thread_id,
                turn = %turn_id,
                status = ?status_kind,
                item_count,
                diff_count,
                %e,
                "failed to append turn to history; skipping metadata update"
            );
            return PersistTurnOutcome {
                history_error: Some(e.to_string()),
                ..PersistTurnOutcome::default()
            };
        }
    };
    info!(
        %project_id,
        %thread_id,
        turn = %turn_id,
        status = ?status_kind,
        item_count,
        diff_count,
        started_at = %rfc3339(&started_at),
        completed_at = rfc3339_opt(completed_at.as_ref()),
        "appended completed turn to history"
    );

    match commit {
        TurnCommitOutcome::MetadataMutation(
            ThreadMutation::Changed { .. } | ThreadMutation::Unchanged { .. },
        ) => {}
        TurnCommitOutcome::MetadataMutation(ThreadMutation::Missing) => {
            warn!(
                %project_id,
                %thread_id,
                turn = %turn_id,
                "thread file missing on turn completion after history append"
            );
            return PersistTurnOutcome {
                history_appended: true,
                metadata_updated: false,
                history_error: None,
            };
        }
        TurnCommitOutcome::MetadataFailed(e) => {
            warn!(
                %project_id,
                %thread_id,
                turn = %turn_id,
                %e,
                "failed to persist thread metadata on turn completion after history append"
            );
            return PersistTurnOutcome {
                history_appended: true,
                metadata_updated: false,
                history_error: None,
            };
        }
    }
    info!(
        %project_id,
        %thread_id,
        turn = %turn_id,
        status = ?status_kind,
        should_record_usage = should_record,
        "updated thread metadata for completed turn"
    );

    // Fold the same usage into the project + global ledgers via the single-writer actor (§10.2).
    if should_record {
        let date = Utc::now().format("%Y-%m-%d").to_string();
        match model.into_known() {
            Some(model) => {
                ledger
                    .record(project_id, date, model.provider, model.model, usage)
                    .await;
            }
            None => ledger.record_unattributed(project_id, date, usage).await,
        }
    }

    PersistTurnOutcome {
        history_appended: true,
        metadata_updated: true,
        history_error: None,
    }
}

fn external_turn_defaults(
    binding: &LoadedThreadBinding,
    persisted: Option<&ThreadFile>,
) -> ExternalTurnDefaults {
    ExternalTurnDefaults {
        model: persisted
            .map(|thread| thread.current_model.clone())
            .or_else(|| binding.native_model.clone().map(TurnModel::Known))
            .unwrap_or(TurnModel::Unknown),
        mode: persisted
            .map(|thread| thread.mode)
            .unwrap_or(TurnMode::Unknown),
    }
}

/// Every way a thread's event forwarder ends, and what each means for the turn it may have been
/// forwarding and for the thread afterwards.
///
/// | Reason | What happened | The turn in flight | The thread afterwards |
/// |---|---|---|---|
/// | `StreamEndedRecovered` | The harness's event stream ended mid-turn | Committed as interrupted | Unloaded; reopening starts a new forwarder |
/// | `StreamEndedWithoutTurn` | The stream ended with no turn in flight | None | Same |
/// | `Detached` | The owner was asked to detach: the thread or its project is being deleted or released | Not committed; its live file is let go of | Same |
/// | `RuntimeAuthorityReplaced` | The thread's runtime state was retired under the forwarder | Not committed; its live file is let go of | Same |
/// | `PersistenceBlocked` | The turn's commit failed, or a crashed turn could not be recovered before an external one | A failed commit keeps it in memory, and its live file stays claimed; an external turn refused for a crashed one was never attached | Blocked: the failed owner is retained until the thread is detached or the server restarts |
///
/// A live file that is let go of has no writer, exactly like one a process crash leaves, so a turn
/// a forwarder stopped inside and a turn the process died inside are one case: it reads as
/// interrupted, and it is committed when a forwarder next starts on the thread (spec LF5, LO1,
/// LO3). That holds for a turn with a live file; one without, on a flat-layout thread or after a
/// failed birth, leaves nothing behind.
///
/// What follows an exit is decided by `ThreadCoordinator::owner_exited` (`registry/thread.rs`) from
/// this reason and the owner's phase: a requested detach clears the owner and wakes its waiters,
/// `PersistenceBlocked` retains the failed owner, and every other reason clears it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForwarderExitReason {
    StreamEndedRecovered,
    StreamEndedWithoutTurn,
    /// Not a stream end: the stream may still be delivering a turn's events.
    Detached,
    PersistenceBlocked,
    RuntimeAuthorityReplaced,
}

enum ForwarderControl {
    Continue,
    Exit(ForwarderExitReason),
}

pub(super) fn forwarder_exit_reason_label(reason: ForwarderExitReason) -> &'static str {
    match reason {
        ForwarderExitReason::StreamEndedRecovered => "stream_ended_recovered",
        ForwarderExitReason::StreamEndedWithoutTurn => "stream_ended_without_turn",
        ForwarderExitReason::Detached => "detached",
        ForwarderExitReason::PersistenceBlocked => "persistence_blocked",
        ForwarderExitReason::RuntimeAuthorityReplaced => "runtime_authority_replaced",
    }
}

struct ForwardedTurnState {
    context: TurnContext,
    lease: Option<ThreadTurnLease>,
    observed_turn: Option<TurnId>,
    owned_turn: Option<TurnId>,
    started_at: chrono::DateTime<Utc>,
    items: CurrentTurnItems,
    diffs: Vec<giskard_core::FileDiff>,
    seen_notices: HashSet<(Option<TurnId>, String)>,
    item_ids_by_harness: HashMap<HarnessItemKey, ItemId>,
    live_usage: Option<giskard_core::token::TokenUsage>,
    // Reserved for the documented additive `Turn.context_window` persistence extension.
    live_context_window: Option<u32>,
    persisted_context_window: Option<u32>,
}

impl ForwardedTurnState {
    fn new(context: TurnContext) -> Self {
        Self {
            context,
            lease: None,
            observed_turn: None,
            owned_turn: None,
            started_at: Utc::now(),
            items: CurrentTurnItems::default(),
            diffs: Vec::new(),
            seen_notices: HashSet::new(),
            item_ids_by_harness: HashMap::new(),
            live_usage: None,
            live_context_window: None,
            persisted_context_window: None,
        }
    }

    fn reset(&mut self, idle_context: &TurnContext) {
        self.context = idle_context.clone();
        self.lease = None;
        self.observed_turn = None;
        self.owned_turn = None;
        self.started_at = Utc::now();
        self.items = CurrentTurnItems::default();
        self.diffs.clear();
        self.seen_notices.clear();
        self.item_ids_by_harness.clear();
        self.live_usage = None;
        self.live_context_window = None;
        self.persisted_context_window = None;
    }

    /// The two gate writes, in the order the gates read them: a notice's `(turn, message)` into
    /// `seen_notices`, then a first-seen native item id into `item_ids_by_harness`. Runs once for
    /// every non-foreign event, including the ones a later gate drops.
    fn remember(&mut self, event: &AgentEvent) {
        if let AgentEvent::Notice { turn, message, .. } = event {
            self.seen_notices.insert((*turn, message.clone()));
        }
        track_item_identity(&mut self.item_ids_by_harness, event);
    }
}

struct AdmittedIntent {
    context: TurnContext,
    lease: ThreadTurnLease,
}

enum IntentReply {
    Turn(oneshot::Sender<Result<TurnId, HarnessError>>),
    Unit(oneshot::Sender<Result<(), HarnessError>>),
}

struct InflightRequest {
    request: futures::future::BoxFuture<'static, Result<Option<TurnId>, HarnessError>>,
    reply: IntentReply,
    context: TurnContext,
    started: Instant,
}

/// Owns event reduction for one installed coordinator without owning its lifecycle.
pub(super) struct ThreadEventForwarder {
    services: Arc<Services>,
    authority: Arc<ThreadAuthority>,
    coordinator: Arc<ThreadCoordinator>,
    harness: Weak<dyn AgentHarness>,
    binding: LoadedThreadBinding,
    stream: giskard_harness::AgentEventStream,
    cancel: watch::Receiver<bool>,
    intents: mpsc::Receiver<TurnIntent>,
    driver: DriverHandle,
    intents_closed: bool,
    admitted: Option<AdmittedIntent>,
    inflight: Option<InflightRequest>,
    idle_context: TurnContext,
    turn: ForwardedTurnState,
    seen_turn_ids: HashSet<TurnId>,
    /// The thread may still hold a crashed live turn to commit: true until an attempt succeeds.
    /// The first attempt is made when the forwarder starts; while it keeps failing, the file is
    /// still in place, no turn may start over it, and each turn start tries again.
    crashed_turn_pending: bool,
    forwarder_started: Instant,
    stream_error: Option<String>,
}

/// Why an event never reaches an effect path.
#[derive(Debug, PartialEq)]
enum DropReason {
    ForeignThread {
        event_thread: ThreadId,
    },
    DuplicateNotice,
    ItemIdentityConflict {
        turn: TurnId,
        harness_item_id: String,
        existing: ItemId,
        conflicting: ItemId,
    },
    CrossTurn {
        owned: TurnId,
        event_turn: TurnId,
    },
    UsageForPersistedTurn {
        turn: TurnId,
    },
}

/// What one event is, decided before any effect runs.
#[derive(Debug, PartialEq)]
enum EventDisposition {
    Drop(DropReason),
    LateForPersistedTurn(TurnId),
    Turnless,
    Owned {
        /// `Some(turn)` when this event is the first for a turn nobody owns: the owned path
        /// attaches the forwarder to it before anything else.
        attaches: Option<TurnId>,
        /// The `TurnCompleted` triple, when the event completes the owned turn.
        completes: Option<(TurnId, giskard_core::token::TokenUsage, TurnStatus)>,
    },
}

/// Decide what an event is from the forwarder's bookkeeping alone. Reads `turn.owned_turn`,
/// `turn.seen_notices`, `turn.item_ids_by_harness`, `seen_turn_ids`, and the event; writes nothing.
fn classify(
    thread_id: ThreadId,
    turn: &ForwardedTurnState,
    seen_turn_ids: &HashSet<TurnId>,
    event: &AgentEvent,
) -> EventDisposition {
    let event_thread = event.thread_id();
    if event_thread != thread_id {
        return EventDisposition::Drop(DropReason::ForeignThread { event_thread });
    }

    if is_duplicate_notice(&turn.seen_notices, event) {
        return EventDisposition::Drop(DropReason::DuplicateNotice);
    }

    if let Some((conflict_turn, harness_item_id, existing, conflicting)) =
        item_identity_conflict(&turn.item_ids_by_harness, event)
    {
        return EventDisposition::Drop(DropReason::ItemIdentityConflict {
            turn: conflict_turn,
            harness_item_id,
            existing,
            conflicting,
        });
    }

    let event_turn = event.turn();
    // A command may outlive its persisted turn. Its terminal replacement must still reach the
    // late-event path while a newer turn is active; it updates runtime task state only and cannot
    // enter the newer turn's transcript. Events for any other non-owned, non-persisted turn remain
    // a protocol violation and are dropped before they mutate runtime or persistence.
    if let Some(owned) = turn.owned_turn
        && let Some(event_turn) = event_turn
        && event_turn != owned
        && !seen_turn_ids.contains(&event_turn)
    {
        return EventDisposition::Drop(DropReason::CrossTurn { owned, event_turn });
    }

    if let Some(persisted_turn) = event_turn
        && seen_turn_ids.contains(&persisted_turn)
    {
        if matches!(event, AgentEvent::TurnUsageUpdated { .. }) {
            return EventDisposition::Drop(DropReason::UsageForPersistedTurn {
                turn: persisted_turn,
            });
        }
        return EventDisposition::LateForPersistedTurn(persisted_turn);
    }

    if turn.owned_turn.is_none() && event_turn.is_none() {
        return EventDisposition::Turnless;
    }

    let completes = if let AgentEvent::TurnCompleted {
        turn: completed_turn,
        usage,
        status,
        ..
    } = event
    {
        Some((*completed_turn, *usage, status.clone()))
    } else {
        None
    };
    let attaches = if turn.owned_turn.is_none() {
        event_turn
    } else {
        None
    };
    EventDisposition::Owned {
        attaches,
        completes,
    }
}

/// One addressable-output preparation step: the event as the runtime normalized it, the
/// prepared output, and the permit that preparation was performed under.
struct PreparedEvent {
    event: AgentEvent,
    output: Option<PreparedItemOutput>,
    permit: Option<RestorePermit>,
}

impl ThreadEventForwarder {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn new(
        services: Arc<Services>,
        authority: Arc<ThreadAuthority>,
        coordinator: Arc<ThreadCoordinator>,
        harness: Weak<dyn AgentHarness>,
        stream: giskard_harness::AgentEventStream,
        cancel: watch::Receiver<bool>,
        intents: mpsc::Receiver<TurnIntent>,
        driver: DriverHandle,
    ) -> Self {
        let binding = coordinator.binding().await;
        let thread_id = binding.handle.thread;
        let project_id = binding.project_id;
        let persisted = services
            .store
            .load_thread(project_id, thread_id)
            .await
            .ok()
            .flatten();
        let idle_defaults = external_turn_defaults(&binding, persisted.as_ref());
        let idle_context = TurnContext {
            user_input: UserInput::text(""),
            model: idle_defaults.model,
            mode: idle_defaults.mode,
            kind: TurnContextKind::User,
        };
        let runtime = services.runtime.clone();
        // Establish the authority once. Per-event permits must only observe this entry, never recreate
        // it after retirement.
        drop(runtime.restoration_permit(&authority));
        let forwarder_started = Instant::now();
        let turn = ForwardedTurnState::new(idle_context.clone());
        debug!(
            %project_id,
            %thread_id,
            context_kind = turn_context_kind_label(turn.context.kind),
            mode = ?turn.context.mode,
            model = ?turn.context.model,
            turn_gate_held = turn.lease.as_ref().is_some_and(|lease| !lease.is_released()),
            "event forwarder started"
        );
        Self {
            services,
            authority,
            coordinator,
            harness,
            binding,
            stream,
            cancel,
            intents,
            driver,
            intents_closed: false,
            admitted: None,
            inflight: None,
            idle_context,
            turn,
            // Loaded when the forwarder runs, after the crashed turn is committed.
            seen_turn_ids: HashSet::new(),
            crashed_turn_pending: true,
            forwarder_started,
            stream_error: None,
        }
    }

    pub(super) fn thread_id(&self) -> ThreadId {
        self.binding.handle.thread
    }

    pub(super) async fn run(mut self) -> ForwarderExitReason {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        // Opening a thread is what starts its forwarder, so this is where a turn its writer
        // stopped inside is committed (spec LO1): before any event or prompt, and for a thread
        // that will never run another turn as well. A failure leaves the file in place and is
        // retried at each turn start, which refuses or blocks as long as it keeps failing.
        if let Err(error) = self.ensure_crashed_turn_recovered().await {
            // A read-only thread never reaches a turn start, so this is the one time anyone
            // watching it is told. A browser that subscribes later is not: the log has it.
            self.services
                .hub
                .publish(
                    thread_id,
                    Outbound::Error(giskard_proto::ErrorInfo {
                        code: "turn_persistence_blocked".into(),
                        severity: giskard_proto::ErrorSeverity::Error,
                        message: "This thread's interrupted turn could not be saved to history. \
                                  It is still shown, and new turns are refused until it can be \
                                  saved."
                            .into(),
                        detail: Some(error.to_string()),
                        thread_id: Some(thread_id),
                        action: Some("recover_live_turn".into()),
                        request_id: None,
                        process_id: None,
                    }),
                )
                .await;
        }
        // After the recovery, so the turn it committed is among them: an event replayed for it
        // then takes the late path instead of attaching it as a new turn. A turn that could not
        // be committed is among them too, read from its file.
        self.seen_turn_ids = persisted_turn_ids(&self.services.store, project_id, thread_id).await;
        debug!(
            %project_id,
            %thread_id,
            persisted_turn_count = self.seen_turn_ids.len(),
            crashed_turn_pending = self.crashed_turn_pending,
            "event forwarder loaded the thread's saved turns"
        );
        let exit_reason = loop {
            // One value per loop pass, consumed at once: not worth boxing the large event.
            #[allow(clippy::large_enum_variant)]
            enum Step {
                Cancelled(Result<(), tokio::sync::watch::error::RecvError>),
                Intent(Option<TurnIntent>),
                Answered(Result<Option<TurnId>, HarnessError>),
                Event(Result<AgentEvent, EventStreamError>),
            }
            // Retained events intentionally precede harness answers: a browser reply may wait for
            // the bounded event backlog, preserving native event order before admitting new work.
            let step = tokio::select! {
                biased;
                changed = self.cancel.changed() => {
                    Step::Cancelled(changed)
                }
                result = self.stream.recv() => Step::Event(result),
                outcome = async {
                    match self.inflight.as_mut() {
                        Some(request) => request.request.as_mut().await,
                        None => std::future::pending().await,
                    }
                }, if self.inflight.is_some() => Step::Answered(outcome),
                intent = self.intents.recv(), if !self.intents_closed => Step::Intent(intent),
            };
            match step {
                Step::Cancelled(changed) => {
                    if changed.is_err() || *self.cancel.borrow() {
                        break ForwarderExitReason::Detached;
                    }
                }
                Step::Intent(Some(intent)) => self.admit_intent(intent).await,
                Step::Intent(None) => self.intents_closed = true,
                Step::Answered(outcome) => self.handle_answer(outcome).await,
                Step::Event(Ok(event)) => match self.handle_event(event).await {
                    ForwarderControl::Continue => continue,
                    ForwarderControl::Exit(reason) => break reason,
                },
                Step::Event(Err(e)) => match self.handle_stream_error(e).await {
                    ForwarderControl::Continue => continue,
                    ForwarderControl::Exit(reason) => break reason,
                },
            }
        };
        self.finish(exit_reason).await
    }
}

impl ThreadEventForwarder {
    async fn admit_intent(&mut self, intent: TurnIntent) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let reject = |intent: TurnIntent, error| match intent {
            TurnIntent::StartTurn { reply, .. } => {
                let _ = reply.send(Err(error));
            }
            TurnIntent::Compact { reply, .. } => {
                let _ = reply.send(Err(error));
            }
        };
        if *self.cancel.borrow() {
            reject(
                intent,
                HarnessError::Protocol(format!("thread {thread_id} has no live event owner")),
            );
            return;
        }
        if self.coordinator.classification().await != ClassificationPhase::Primary {
            reject(intent, HarnessError::ThreadReadOnly { thread: thread_id });
            return;
        }
        if self.inflight.is_some() || self.admitted.is_some() || self.turn.owned_turn.is_some() {
            reject(intent, HarnessError::ThreadBusy { thread: thread_id });
            return;
        }
        // A crashed turn's live file has to be committed before a new one can be born, and before
        // the harness sees the prompt: past this point the turn can no longer be refused. It was
        // tried when this forwarder started; only a failure then is tried again here.
        if let Err(error) = self.ensure_crashed_turn_recovered().await {
            reject(
                intent,
                HarnessError::TurnRecoveryBlocked {
                    thread: thread_id,
                    detail: error.to_string(),
                },
            );
            return;
        }
        let context = match &intent {
            TurnIntent::StartTurn { context, .. } | TurnIntent::Compact { context, .. } => {
                context.clone()
            }
        };
        let lease = match self.services.runtime.reserve_turn(
            &self.authority,
            turn_reservation(project_id, &self.binding.handle, &context),
        ) {
            Ok(lease) => lease,
            Err(error) => {
                reject(intent, error);
                return;
            }
        };
        self.services.publish_runtime_overview().await;
        let Some(harness) = self.harness.upgrade() else {
            let mut lease = lease;
            if let Some(overview) = lease.release() {
                self.services.hub.publish_runtime_overview(overview).await;
            }
            reject(
                intent,
                HarnessError::Protocol("project harness is gone".into()),
            );
            return;
        };
        self.admitted = Some(AdmittedIntent {
            context: context.clone(),
            lease,
        });
        let handle = self.binding.handle.clone();
        let started = Instant::now();
        self.inflight = Some(match intent {
            TurnIntent::StartTurn {
                input,
                overrides,
                reply,
                ..
            } => {
                info!(%project_id, %thread_id, harness_thread_id = %handle.harness_thread_id,
                    mode = ?overrides.mode, model = ?context.model, "starting harness turn");
                InflightRequest {
                    request: Box::pin(async move {
                        harness
                            .start_turn(&handle, input, overrides)
                            .await
                            .map(Some)
                    }),
                    reply: IntentReply::Turn(reply),
                    context,
                    started,
                }
            }
            TurnIntent::Compact { reply, .. } => {
                info!(%project_id, %thread_id, harness_thread_id = %handle.harness_thread_id,
                    mode = ?context.mode, model = ?context.model, "starting context compaction");
                InflightRequest {
                    request: Box::pin(async move {
                        harness.compact_thread(&handle).await.map(|()| None)
                    }),
                    reply: IntentReply::Unit(reply),
                    context,
                    started,
                }
            }
        });
    }

    async fn handle_answer(&mut self, outcome: Result<Option<TurnId>, HarnessError>) {
        let Some(request) = self.inflight.take() else {
            return;
        };
        match outcome {
            Ok(turn_id) => {
                match &request.reply {
                    IntentReply::Turn(_) => info!(
                        project_id = %self.binding.project_id,
                        thread_id = %self.thread_id(),
                        harness_thread_id = %self.binding.handle.harness_thread_id,
                        turn_id = display_opt(turn_id),
                        mode = ?request.context.mode,
                        model = ?request.context.model,
                        ack_elapsed_ms = request.started.elapsed().as_millis(),
                        "harness accepted turn start request"
                    ),
                    IntentReply::Unit(_) => info!(
                        project_id = %self.binding.project_id,
                        thread_id = %self.thread_id(),
                        harness_thread_id = %self.binding.handle.harness_thread_id,
                        mode = ?request.context.mode,
                        model = ?request.context.model,
                        ack_elapsed_ms = request.started.elapsed().as_millis(),
                        "harness accepted context compaction request"
                    ),
                }
                if let Some(admitted) = self.admitted.as_mut()
                    && let Some(id) = turn_id
                    && let Some(overview) = admitted.lease.acknowledge_turn(id)
                {
                    self.services.hub.publish_runtime_overview(overview).await;
                }
                if let (Some(owned), Some(id)) = (self.turn.owned_turn, turn_id)
                    && owned != id
                {
                    warn!(thread_id = %self.thread_id(), %owned, harness_turn = %id,
                    elapsed_ms = request.started.elapsed().as_millis(),
                    "harness named a different turn than the one already attached");
                }
                match request.reply {
                    IntentReply::Turn(reply) => {
                        let result = turn_id.ok_or_else(|| {
                            HarnessError::Protocol("turn start returned no turn id".into())
                        });
                        let _ = reply.send(result);
                    }
                    IntentReply::Unit(reply) => {
                        let _ = reply.send(Ok(()));
                    }
                }
            }
            Err(error) => {
                match &request.reply {
                    IntentReply::Turn(_) => warn!(
                        project_id = %self.binding.project_id,
                        thread_id = %self.thread_id(),
                        harness_thread_id = %self.binding.handle.harness_thread_id,
                        mode = ?request.context.mode,
                        model = ?request.context.model,
                        %error,
                        ack_elapsed_ms = request.started.elapsed().as_millis(),
                        "harness rejected turn start request"
                    ),
                    IntentReply::Unit(_) => warn!(
                        project_id = %self.binding.project_id,
                        thread_id = %self.thread_id(),
                        harness_thread_id = %self.binding.handle.harness_thread_id,
                        mode = ?request.context.mode,
                        model = ?request.context.model,
                        %error,
                        ack_elapsed_ms = request.started.elapsed().as_millis(),
                        "harness rejected context compaction request"
                    ),
                }
                if let Some(mut admitted) = self.admitted.take()
                    && let Some(overview) = admitted.lease.release()
                {
                    self.services.hub.publish_runtime_overview(overview).await;
                }
                match request.reply {
                    IntentReply::Turn(reply) => {
                        let _ = reply.send(Err(error));
                    }
                    IntentReply::Unit(reply) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
        }
    }

    async fn finish(&mut self, exit_reason: ForwarderExitReason) -> ForwarderExitReason {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        // A turn still owned here was not committed and never will be by this forwarder, so it
        // lets go of the turn's live file. With no writer the file is what a crash leaves: the
        // turn reads as interrupted and the thread's next recovery commits it. A failed commit
        // is the exception: that turn stays shown from memory, and its file stays claimed so
        // it is not shown a second time.
        if exit_reason != ForwarderExitReason::PersistenceBlocked
            && let Some(turn) = self.turn.owned_turn
        {
            self.services
                .thread_metadata
                .abandon_live_turn(project_id, thread_id, turn)
                .await;
        }
        // Closing first makes the cancellation fence cover every sender clone: intents already
        // queued are rejected below, while blocked and future sends fail at the sender boundary.
        self.intents.close();
        while let Ok(intent) = self.intents.try_recv() {
            let error =
                HarnessError::Protocol(format!("thread {thread_id} has no live event owner"));
            match intent {
                TurnIntent::StartTurn { reply, .. } => {
                    let _ = reply.send(Err(error));
                }
                TurnIntent::Compact { reply, .. } => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        if let Some(mut admitted) = self.admitted.take()
            && let Some(overview) = admitted.lease.release()
        {
            self.services.hub.publish_runtime_overview(overview).await;
        }
        if let Some(request) = self.inflight.take() {
            let error =
                HarnessError::Protocol("event owner exited before the harness answered".into());
            match request.reply {
                IntentReply::Turn(reply) => {
                    let _ = reply.send(Err(error));
                }
                IntentReply::Unit(reply) => {
                    let _ = reply.send(Err(error));
                }
            }
        }
        let turn_gate_held = self
            .turn
            .lease
            .as_ref()
            .is_some_and(|lease| !lease.is_released());
        if turn_gate_held {
            warn!(
                %project_id,
                %thread_id,
                context_kind = turn_context_kind_label(self.turn.context.kind),
                mode = ?self.turn.context.mode,
                model = ?self.turn.context.model,
                owned_turn = display_opt(self.turn.owned_turn),
                turn_id = display_opt(self.turn.observed_turn),
                exit_reason = forwarder_exit_reason_label(exit_reason),
                stream_error = display_opt(self.stream_error.as_deref()),
                items_buffered = self.turn.items.len(),
                diffs_buffered = self.turn.diffs.len(),
                elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                "event forwarder exited without turn completion; releasing active-turn ownership"
            );
        } else {
            debug!(
                %project_id,
                %thread_id,
                context_kind = turn_context_kind_label(self.turn.context.kind),
                owned_turn = display_opt(self.turn.owned_turn),
                turn_id = display_opt(self.turn.observed_turn),
                turn_gate_held,
                exit_reason = forwarder_exit_reason_label(exit_reason),
                stream_error = display_opt(self.stream_error.as_deref()),
                elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                "event forwarder exited"
            );
        }
        if let Some(turn_gate) = self.turn.lease.as_mut()
            && let Some(overview) = turn_gate.release()
        {
            self.services.hub.publish_runtime_overview(overview).await;
        }
        exit_reason
    }

    async fn handle_stream_error(&mut self, e: EventStreamError) -> ForwarderControl {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let hub = self.services.hub.clone();
        let runtime = self.services.runtime.clone();
        let gap = matches!(&e, EventStreamError::Gap { .. });
        self.stream_error = Some(e.to_string());
        if self.turn.context.kind == TurnContextKind::ManualCompaction {
            let live_buffer_active = runtime.live_is_active(&self.authority);
            warn!(
                %project_id,
                %thread_id,
                ?e,
                owned_turn = display_opt(self.turn.owned_turn),
                turn_id = display_opt(self.turn.observed_turn),
                items_buffered = self.turn.items.len(),
                live_buffer_active,
                turn_gate_held = self.turn.lease.is_some(),
                elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                "context compaction event stream ended before completion"
            );
        } else {
            debug!(%thread_id, ?e, "event stream ended");
        }
        if let Some(incomplete_turn) = self.turn.observed_turn.or(self.turn.owned_turn) {
            let live_buffer_active = runtime.live_is_active(&self.authority);
            let turn_gate_held = self
                .turn
                .lease
                .as_ref()
                .is_some_and(|lease| !lease.is_released());
            let status = TurnStatus {
                kind: TurnStatusKind::Interrupted,
                message: Some(if gap {
                    "Harness event log overflowed before turn completion".into()
                } else {
                    "Harness event stream ended before turn completion".into()
                }),
            };
            warn!(
                %project_id,
                %thread_id,
                turn = %incomplete_turn,
                context_kind = turn_context_kind_label(self.turn.context.kind),
                mode = ?self.turn.context.mode,
                model = ?self.turn.context.model,
                owned_turn = display_opt(self.turn.owned_turn),
                turn_id = display_opt(self.turn.observed_turn),
                stream_error = display_opt(self.stream_error.as_deref()),
                items_buffered = self.turn.items.len(),
                diffs_buffered = self.turn.diffs.len(),
                live_buffer_active,
                turn_gate_held,
                elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                "persisting incomplete turn after event stream ended"
            );
            let completion_event = AgentEvent::TurnCompleted {
                thread: thread_id,
                turn: incomplete_turn,
                usage: self.turn.live_usage.unwrap_or_default(),
                status: status.clone(),
            };
            let Some((_, sequence)) = self
                .complete_forwarded_turn(
                    incomplete_turn,
                    self.turn.live_usage.unwrap_or_default(),
                    status,
                )
                .await
            else {
                return ForwarderControl::Exit(ForwarderExitReason::PersistenceBlocked);
            };
            hub.publish(
                thread_id,
                Outbound::Transcript {
                    event: Box::new(completion_event),
                    user_input: None,
                    command_output: None,
                    input_id: None,
                    sequence,
                },
            )
            .await;
            if gap {
                self.turn.reset(&self.idle_context);
                self.stream_error = None;
                return ForwarderControl::Continue;
            }
            ForwarderControl::Exit(ForwarderExitReason::StreamEndedRecovered)
        } else if let EventStreamError::Gap { dropped } = e {
            error!(
                %project_id,
                %thread_id,
                dropped,
                "event log overflowed while idle; N events dropped"
            );
            self.stream_error = None;
            ForwarderControl::Continue
        } else {
            ForwarderControl::Exit(ForwarderExitReason::StreamEndedWithoutTurn)
        }
    }

    async fn handle_event(&mut self, event: AgentEvent) -> ForwarderControl {
        let disposition = classify(self.thread_id(), &self.turn, &self.seen_turn_ids, &event);
        if !matches!(
            disposition,
            EventDisposition::Drop(DropReason::ForeignThread { .. })
        ) {
            self.turn.remember(&event);
        }
        self.apply(event, disposition).await
    }

    async fn apply(
        &mut self,
        event: AgentEvent,
        disposition: EventDisposition,
    ) -> ForwarderControl {
        match disposition {
            EventDisposition::Drop(reason) => {
                self.log_drop(reason, &event);
                ForwarderControl::Continue
            }
            EventDisposition::LateForPersistedTurn(_) => self.apply_late(event).await,
            EventDisposition::Turnless => self.apply_turnless(event).await,
            EventDisposition::Owned {
                attaches,
                completes,
            } => self.apply_owned(event, attaches, completes).await,
        }
    }

    /// The five drop logs behind one door; two keep their free functions because tests call them.
    fn log_drop(&self, reason: DropReason, event: &AgentEvent) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        match reason {
            DropReason::ForeignThread { event_thread } => {
                log_foreign_thread_event_drop(project_id, thread_id, event_thread, event);
            }
            DropReason::DuplicateNotice => {
                debug!(
                    %project_id,
                    %thread_id,
                    event_turn_id = display_opt(event.turn()),
                    "skipping duplicate harness notice"
                );
            }
            DropReason::ItemIdentityConflict {
                turn,
                harness_item_id,
                existing,
                conflicting,
            } => {
                error!(
                    %project_id,
                    %thread_id,
                    turn_id = %turn,
                    event_kind = event.kind(),
                    harness_item_id,
                    existing_item_id = %existing,
                    conflicting_item_id = %conflicting,
                    "dropping harness event because a native item id remapped to a different Giskard item id"
                );
            }
            DropReason::CrossTurn { owned, event_turn } => {
                log_cross_turn_event_drop(
                    project_id,
                    thread_id,
                    owned,
                    event_turn,
                    event,
                    self.forwarder_started.elapsed().as_millis(),
                );
            }
            DropReason::UsageForPersistedTurn { turn } => {
                debug!(
                    %project_id,
                    %thread_id,
                    %turn,
                    "ignoring usage update for an already-persisted turn"
                );
            }
        }
    }

    /// The late path: an event for a turn this forwarder has already persisted. It updates
    /// runtime task state only and cannot enter a newer turn's transcript.
    async fn apply_late(&mut self, event: AgentEvent) -> ForwarderControl {
        // A sub-agent's outcome has no runtime task and no addressable output: it takes its own
        // path, not the command and tool branches below. It still writes the store and reaches
        // clients, so, as `prepare_output` and the runtime application do for a completion, a
        // forwarder whose runtime authority was replaced stops here.
        if is_subagent_outcome(&event) || is_steer_outcome_row(&event) {
            let runtime = &self.services.runtime;
            let current = runtime
                .event_application_permit(&self.authority)
                .is_some_and(|permit| runtime.restoration_is_current(&permit));
            if !current {
                return ForwarderControl::Exit(ForwarderExitReason::RuntimeAuthorityReplaced);
            }
            if is_steer_outcome_row(&event) {
                self.apply_late_steer_outcome(event).await;
            } else {
                self.apply_late_subagent_outcome(event).await;
            }
            return ForwarderControl::Continue;
        }
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let hub = self.services.hub.clone();
        let runtime = self.services.runtime.clone();
        let PreparedEvent {
            event,
            output: prepared_item_output,
            permit: preparation_permit,
        } = match self.prepare_output(event).await {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return ForwarderControl::Continue,
            Err(reason) => return ForwarderControl::Exit(reason),
        };
        let command_state_changed = if is_terminal_command_completion(&event) {
            let before =
                terminating_command_before_terminal_completion(&runtime, &self.authority, &event)
                    .await;
            let Some(applied) = self.apply_to_runtime(
                preparation_permit.as_ref(),
                &event,
                false,
                prepared_item_output,
            ) else {
                return ForwarderControl::Exit(ForwarderExitReason::RuntimeAuthorityReplaced);
            };
            if let AgentEvent::ItemCompleted { turn, item, .. } = &event {
                // The runtime copy is what every reader has until the amendment is durable, so it
                // is dropped only once the write succeeded. A failed write keeps it: a live client
                // and the lazy route still serve the settled output, and only a reload loses it.
                match self
                    .services
                    .thread_metadata
                    .amend_turn_item(project_id, thread_id, *turn, item)
                    .await
                {
                    Ok(AmendOutcome::Amended) => {
                        self.services.runtime.remove_command_output(
                            &self.authority,
                            *turn,
                            item.id,
                        );
                        self.services
                            .runtime
                            .forget_persisted_command_output_version(
                                &self.authority,
                                *turn,
                                item.id,
                            );
                        info!(
                            %project_id,
                            %thread_id,
                            %turn,
                            item_id = %item.id,
                            harness_item_id = %item.harness_item_id,
                            action = "amend_turn_item",
                            kind = "command",
                            "amended a persisted turn with a late command completion"
                        );
                    }
                    Ok(AmendOutcome::Unsupported) => {
                        self.services.runtime.remove_command_output(
                            &self.authority,
                            *turn,
                            item.id,
                        );
                        warn!(
                            %project_id,
                            %thread_id,
                            %turn,
                            item_id = %item.id,
                            harness_item_id = %item.harness_item_id,
                            action = "amend_turn_item",
                            "deferred durable command-output update for already-persisted turn"
                        );
                    }
                    Err(error) => {
                        error!(
                            %project_id,
                            %thread_id,
                            %turn,
                            item_id = %item.id,
                            harness_item_id = %item.harness_item_id,
                            action = "amend_turn_item",
                            %error,
                            "failed to amend a persisted turn with a late command completion"
                        );
                    }
                }
            }
            log_command_completion_after_terminate(project_id, before.as_ref(), &event);
            debug!(
                %thread_id,
                event_sequence = display_opt(applied.sequence),
                event_kind = event.kind(),
                "applied late terminal event to thread runtime"
            );
            let changed = applied.tasks_changed;
            hub.publish(thread_id, Outbound::RuntimeEffects(applied))
                .await;
            changed
        } else {
            log_ignored_seen_turn_running_task_start(project_id, &event);
            false
        };
        if is_terminal_command_completion(&event) {
            if !command_state_changed && let AgentEvent::ItemCompleted { turn, item, .. } = &event {
                warn!(
                    %project_id,
                    %thread_id,
                    %turn,
                    item_id = %item.id,
                    harness_item_id = %item.harness_item_id,
                    "broadcasting terminal command completion for a persisted turn without matching running-task state"
                );
            }
            if let AgentEvent::ItemCompleted { item, .. } = &event {
                let command_output = late_command_output(item);
                hub.publish(
                    thread_id,
                    Outbound::Transcript {
                        event: Box::new(event.clone()),
                        user_input: None,
                        command_output,
                        input_id: None,
                        // Unnumbered (spec RS1): it never enters the live buffer, so no snapshot
                        // holds it, and a bootstrap must not drop it against one.
                        sequence: None,
                    },
                )
                .await;
            }
        }
        if let AgentEvent::ItemCompleted { turn, item, .. } = &event
            && let ItemPayload::ToolCall { name, server, .. } = &item.payload
        {
            match self
                .services
                .thread_metadata
                .amend_turn_item(project_id, thread_id, *turn, item)
                .await
            {
                Ok(AmendOutcome::Amended) => {
                    self.services
                        .runtime
                        .remove_tool_output(&self.authority, *turn, item.id);
                    info!(
                        %project_id,
                        %thread_id,
                        %turn,
                        item_id = %item.id,
                        harness_item_id = %item.harness_item_id,
                        tool_name = %name,
                        tool_server = server.as_deref(),
                        action = "amend_turn_item",
                        kind = "tool",
                        "amended a persisted turn with a late tool completion"
                    );
                }
                Ok(AmendOutcome::Unsupported) => {
                    self.services
                        .runtime
                        .remove_tool_output(&self.authority, *turn, item.id);
                    if completed_tool_has_terminal_output(item) {
                        warn!(
                            %project_id,
                            %thread_id,
                            %turn,
                            item_id = %item.id,
                            harness_item_id = %item.harness_item_id,
                            tool_name = %name,
                            tool_server = server.as_deref(),
                            action = "amend_turn_item",
                            "ignoring completed tool output for an already-persisted turn"
                        );
                    }
                }
                Err(error) => {
                    error!(
                        %project_id,
                        %thread_id,
                        %turn,
                        item_id = %item.id,
                        harness_item_id = %item.harness_item_id,
                        tool_name = %name,
                        tool_server = server.as_deref(),
                        action = "amend_turn_item",
                        %error,
                        "failed to amend a persisted turn with a late tool completion"
                    );
                }
            }
        }
        // Everything else for a saved turn has nowhere to go: its transcript is closed. That is
        // routine for the output of a command that outlived its turn, and worth a line for
        // anything else. A request is worse: nobody is shown it, so the harness waits on it.
        let amended = is_terminal_command_completion(&event)
            || matches!(&event, AgentEvent::ItemCompleted { item, .. }
                if matches!(&item.payload, ItemPayload::ToolCall { .. }));
        if !amended {
            let turn = display_opt(event.turn());
            match &event {
                AgentEvent::ApprovalRequested { .. } | AgentEvent::ServerRequestReceived { .. } => {
                    warn!(%project_id, %thread_id, turn_id = turn, event_kind = event.kind(),
                        "a request arrived for a turn that is already saved; it is not shown, \
                         and the harness will wait for an answer nobody can give");
                }
                _ => debug!(%project_id, %thread_id, turn_id = turn, event_kind = event.kind(),
                    "ignoring a late event for an already-persisted turn"),
            }
        }
        ForwarderControl::Continue
    }

    /// A steer's outcome row for a turn already saved: a failed row an adapter emits once the turn
    /// it steered has ended (spec SO1). It is amended into that turn, applied to the runtime so the
    /// pending list drops the steer, and published unnumbered, since no snapshot holds it (RS1).
    async fn apply_late_steer_outcome(&mut self, event: AgentEvent) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let AgentEvent::ItemCompleted { turn, item, .. } = &event else {
            return;
        };
        let ItemPayload::UserMessage {
            input_id: Some(input_id),
            failure,
            ..
        } = &item.payload
        else {
            return;
        };
        let (turn, item_id, input_id) = (*turn, item.id, *input_id);
        let failure = failure.as_ref().map(|failure| failure.reason);
        match self
            .services
            .thread_metadata
            .amend_turn_item(project_id, thread_id, turn, item)
            .await
        {
            Ok(AmendOutcome::Amended) => info!(
                %project_id,
                %thread_id,
                %turn,
                %item_id,
                %input_id,
                failure = ?failure,
                action = "amend_turn_item",
                kind = "steer_outcome",
                "amended a persisted turn with a steer's outcome"
            ),
            Ok(AmendOutcome::Unsupported) => warn!(
                %project_id,
                %thread_id,
                %turn,
                %item_id,
                %input_id,
                action = "amend_turn_item",
                kind = "steer_outcome",
                "a steer's outcome is shown but not persisted: the thread has no per-turn payload"
            ),
            Err(error) => error!(
                %project_id,
                %thread_id,
                %turn,
                %item_id,
                %input_id,
                action = "amend_turn_item",
                kind = "steer_outcome",
                %error,
                "failed to amend a persisted turn with a steer's outcome"
            ),
        }
        let applied = self
            .services
            .runtime
            .apply_event(&self.authority, &event, false);
        self.services
            .hub
            .publish(thread_id, Outbound::RuntimeEffects(applied))
            .await;
        self.services
            .hub
            .publish(
                thread_id,
                Outbound::Transcript {
                    event: Box::new(event),
                    user_input: None,
                    command_output: None,
                    input_id: None,
                    sequence: None,
                },
            )
            .await;
    }

    /// A backgrounded sub-agent outlives its delegating turn, so its outcome row (the `Activity`
    /// carrying its link) arrives for a turn already persisted. The row is amended into that turn
    /// (LA5), shown to an open browser, and its link offered to the driver as on the owned path.
    async fn apply_late_subagent_outcome(&mut self, event: AgentEvent) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let AgentEvent::ItemCompleted { turn, item, .. } = &event else {
            return;
        };
        let ItemPayload::Activity {
            subagent: Some(link),
            ..
        } = &item.payload
        else {
            return;
        };
        let (turn, item_id) = (*turn, item.id);
        match self
            .services
            .thread_metadata
            .amend_turn_item(project_id, thread_id, turn, item)
            .await
        {
            Ok(AmendOutcome::Amended) => {
                info!(
                    %project_id,
                    %thread_id,
                    %turn,
                    %item_id,
                    harness_item_id = %item.harness_item_id,
                    subagent_harness_thread_id = %link.harness_thread_id,
                    subagent_action = ?link.action,
                    action = "amend_turn_item",
                    kind = "subagent_outcome",
                    "amended a persisted turn with a late sub-agent outcome"
                );
            }
            Ok(AmendOutcome::Unsupported) => {
                warn!(
                    %project_id,
                    %thread_id,
                    %turn,
                    %item_id,
                    harness_item_id = %item.harness_item_id,
                    subagent_harness_thread_id = %link.harness_thread_id,
                    action = "amend_turn_item",
                    kind = "subagent_outcome",
                    "a late sub-agent outcome is shown but not persisted: the thread has no per-turn payload"
                );
            }
            Err(error) => {
                error!(
                    %project_id,
                    %thread_id,
                    %turn,
                    %item_id,
                    harness_item_id = %item.harness_item_id,
                    subagent_harness_thread_id = %link.harness_thread_id,
                    action = "amend_turn_item",
                    kind = "subagent_outcome",
                    %error,
                    "failed to amend a persisted turn with a late sub-agent outcome"
                );
            }
        }
        let info = subagent_activity_info(item);
        // Published whatever the write did, as a late command completion is: an open browser
        // shows the row now, and a failed or unsupported write costs it only on a reload.
        self.services
            .hub
            .publish(
                thread_id,
                Outbound::Transcript {
                    event: Box::new(event),
                    user_input: None,
                    command_output: None,
                    input_id: None,
                    sequence: None,
                },
            )
            .await;
        // The `Spawned` link was admitted while the delegating turn ran, so this one finds the
        // sub-agent's thread already classified and admits nothing new.
        if let Some(info) = info {
            self.send_subagent_link(turn, item_id, "late_item_completed", info)
                .await;
        }
    }

    /// The turnless path: an event that names no turn while this forwarder owns none.
    async fn apply_turnless(&mut self, event: AgentEvent) -> ForwarderControl {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let hub = self.services.hub.clone();
        let applied = self
            .services
            .runtime
            .apply_event(&self.authority, &event, false);
        debug!(
            %thread_id,
            event_sequence = display_opt(applied.sequence),
            event_kind = event.kind(),
            "applied turnless agent event to thread runtime"
        );
        hub.publish(thread_id, Outbound::RuntimeEffects(applied))
            .await;
        let reaches_transcript = match &event {
            AgentEvent::Error { error, .. } => {
                warn!(
                    %project_id,
                    %thread_id,
                    error = %error,
                    turn_gate_held = self.turn.lease
                        .as_ref()
                        .is_some_and(|lease| !lease.is_released()),
                    elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                    "turnless harness error received before turn ownership"
                );
                true
            }
            AgentEvent::Notice { message, .. } => {
                debug!(
                    %project_id,
                    %thread_id,
                    message,
                    turn_gate_held = self.turn.lease
                        .as_ref()
                        .is_some_and(|lease| !lease.is_released()),
                    elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                    "turnless harness notice received before turn ownership"
                );
                true
            }
            AgentEvent::ServerRequestReceived { request, .. } => {
                warn!(
                    %project_id,
                    %thread_id,
                    request_id = %request.id,
                    method = %request.method,
                    turn_gate_held = self.turn.lease
                        .as_ref()
                        .is_some_and(|lease| !lease.is_released()),
                    elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                    "turnless server request received before turn ownership"
                );
                true
            }
            _ => false,
        };
        if reaches_transcript {
            hub.publish(
                thread_id,
                Outbound::Transcript {
                    event: Box::new(event),
                    user_input: None,
                    command_output: None,
                    input_id: None,
                    // Unnumbered (spec RS1): applied outside the live buffer, so no snapshot
                    // holds it, and a bootstrap must not drop it against one.
                    sequence: None,
                },
            )
            .await;
        }
        ForwarderControl::Continue
    }

    /// The owned path: an event for the turn this forwarder owns, or the first event of a turn
    /// it attaches to here.
    async fn apply_owned(
        &mut self,
        event: AgentEvent,
        attaches: Option<TurnId>,
        completes: Option<(TurnId, giskard_core::token::TokenUsage, TurnStatus)>,
    ) -> ForwarderControl {
        let thread_id = self.thread_id();
        let hub = self.services.hub.clone();
        let runtime = self.services.runtime.clone();
        let event_turn = event.turn();
        if let Some(turn) = attaches
            && let Err(reason) = self.attach_to_turn(turn, &event).await
        {
            return ForwarderControl::Exit(reason);
        }

        let PreparedEvent {
            event,
            output: prepared_item_output,
            permit: preparation_permit,
        } = match self.prepare_output(event).await {
            Ok(Some(prepared)) => prepared,
            Ok(None) => return ForwarderControl::Continue,
            Err(reason) => return ForwarderControl::Exit(reason),
        };

        // Only admitted events may mutate lazy diff storage. Extract bodies after the
        // wrong-turn and already-persisted-turn exits, but before reconnect state,
        // persistence assembly, or browser projection can observe the event.
        let event = runtime.capture_event_diffs(&self.authority, event);

        self.record_turn_usage(&event).await;

        self.note_owned_event(&event).await;

        let append_to_live_buffer = self.admit_to_live_buffer(event_turn, &event);
        let mut sequence = None;
        if completes.is_none() {
            let Some(applied) = self.apply_to_runtime(
                preparation_permit.as_ref(),
                &event,
                append_to_live_buffer,
                prepared_item_output,
            ) else {
                return ForwarderControl::Exit(ForwarderExitReason::RuntimeAuthorityReplaced);
            };
            debug!(
                %thread_id,
                event_sequence = display_opt(applied.sequence),
                event_kind = event.kind(),
                "applied agent event to thread runtime"
            );
            sequence = applied.sequence;
            hub.publish(thread_id, Outbound::RuntimeEffects(applied))
                .await;
        }

        if let Some((completed_turn, usage, status)) = completes {
            return self
                .finish_owned_turn(event, completed_turn, usage, status)
                .await;
        }

        hub.publish(
            thread_id,
            Outbound::Transcript {
                event: Box::new(event),
                user_input: live_turn_user_input(&self.turn.context),
                input_id: self.turn.context.user_input.input_id(),
                command_output: None,
                sequence,
            },
        )
        .await;
        ForwarderControl::Continue
    }

    /// Take the admitted intent or build an external turn context, reserve the turn, acknowledge
    /// it, and record the forwarder's ownership of it.
    async fn attach_to_turn(
        &mut self,
        turn: TurnId,
        event: &AgentEvent,
    ) -> Result<(), ForwarderExitReason> {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let runtime = self.services.runtime.clone();
        let (context, mut lease) = if let Some(admitted) = self.admitted.take() {
            (admitted.context, admitted.lease)
        } else {
            let persisted = self
                .services
                .store
                .load_thread(project_id, thread_id)
                .await
                .ok()
                .flatten();
            // An external turn is already running in the harness, so it cannot be refused: if the
            // thread's crashed turn still cannot be committed, the thread is blocked instead.
            if let Err(error) = self.ensure_crashed_turn_recovered().await {
                error!(%project_id, %thread_id, %turn, %error,
                    "cannot recover the thread's interrupted turn before an external turn; blocking the thread");
                self.services
                    .hub
                    .publish(
                        thread_id,
                        Outbound::Error(giskard_proto::ErrorInfo {
                            code: "turn_persistence_blocked".into(),
                            severity: giskard_proto::ErrorSeverity::Error,
                            message: "The thread's interrupted turn could not be recovered; this \
                                      thread remains blocked."
                                .into(),
                            detail: Some(error.to_string()),
                            thread_id: Some(thread_id),
                            action: Some("recover_live_turn".into()),
                            request_id: None,
                            process_id: None,
                        }),
                    )
                    .await;
                return Err(ForwarderExitReason::PersistenceBlocked);
            }
            let defaults = external_turn_defaults(&self.binding, persisted.as_ref());
            let classification = self.coordinator.classification().await;
            let context = TurnContext {
                user_input: external_turn_input_label(classification),
                model: defaults.model,
                mode: defaults.mode,
                kind: match classification {
                    ClassificationPhase::Primary => TurnContextKind::User,
                    ClassificationPhase::Subagent => TurnContextKind::ExternalSubagent,
                    ClassificationPhase::Orphan => TurnContextKind::ExternalOrphan,
                },
            };
            let lease = match runtime.reserve_turn(
                &self.authority,
                turn_reservation(project_id, &self.binding.handle, &context),
            ) {
                Ok(lease) => lease,
                Err(error) => {
                    error!(%project_id, %thread_id, %turn, %error,
                        "event owner could not reserve an external native turn");
                    return Err(ForwarderExitReason::RuntimeAuthorityReplaced);
                }
            };
            (context, lease)
        };
        if let Some(overview) = lease.acknowledge_turn(turn) {
            self.services.hub.publish_runtime_overview(overview).await;
        }
        self.turn.context = context;
        self.turn.lease = Some(lease);
        self.turn.owned_turn = Some(turn);
        // The attach time, not whatever the previous turn left in `started_at`: it is what a
        // recovered turn starts at if this one crashes before `TurnStarted`, which re-stamps it.
        let started_at = Utc::now();
        self.turn.started_at = started_at;
        let live = self
            .services
            .thread_metadata
            .begin_live_turn(
                project_id,
                thread_id,
                turn,
                &self.turn.context.user_input,
                &self.turn.context.model,
                self.turn.context.mode,
                started_at,
            )
            .await;
        debug!(%project_id, %thread_id, %turn, outcome = ?live, "began the turn's live file");
        if !matches!(event, AgentEvent::TurnStarted { .. }) {
            debug!(
                %thread_id,
                %turn,
                "event forwarder attached to turn before seeing turn start"
            );
        }
        Ok(())
    }

    /// A turn Giskard did not start (a sub-agent's, an orphan's) runs on whatever model its harness
    /// reports, not on the thread's stored guess: the reported model replaces the turn context's
    /// and becomes the thread's `current_model`. A sub-agent thread is admitted with the model its
    /// delegation asked for, or `unknown`, until its first frame names the one it runs on. A turn
    /// Giskard started keeps the model it asked for; a mismatch there is the context-window
    /// write's to report.
    async fn adopt_external_turn_model(&mut self, turn: TurnId, model: &ModelRef) {
        if !matches!(
            self.turn.context.kind,
            TurnContextKind::ExternalSubagent | TurnContextKind::ExternalOrphan
        ) {
            return;
        }
        if self
            .turn
            .context
            .model
            .as_known()
            .is_some_and(|known| same_model(known, model))
        {
            return;
        }
        let previous = std::mem::replace(
            &mut self.turn.context.model,
            TurnModel::Known(model.clone()),
        );
        info!(
            project_id = %self.binding.project_id,
            thread_id = %self.thread_id(),
            %turn,
            turn_kind = turn_context_kind_label(self.turn.context.kind),
            previous_model = ?previous,
            provider = %model.provider,
            model = %model.model,
            action = "external_model_adopted",
            "adopting the harness-reported model of an external turn"
        );
        persist_external_turn_model(
            &self.services.thread_metadata,
            self.binding.project_id,
            self.thread_id(),
            turn,
            model,
        )
        .await;
    }

    /// Live usage, live context window, model adoption, and the durable context-window write.
    async fn record_turn_usage(&mut self, event: &AgentEvent) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        if let AgentEvent::TurnUsageUpdated {
            turn,
            usage,
            model,
            context_window,
            ..
        } = event
        {
            self.turn.live_usage = Some(*usage);
            if let Some(window) = context_window {
                self.turn.live_context_window = Some(*window);
            }
            if let Some(model) = model {
                self.adopt_external_turn_model(*turn, model).await;
            }
            if let (Some(model), Some(window)) = (model, context_window) {
                if self
                    .turn
                    .context
                    .model
                    .as_known()
                    .is_some_and(|expected| !same_model(expected, model))
                {
                    error!(
                        %project_id,
                        %thread_id,
                        turn = %turn,
                        expected_model = ?self.turn.context.model,
                        event_provider = %model.provider,
                        event_model = %model.model,
                        "skipping model context-window persistence for the wrong turn model"
                    );
                } else {
                    if self.turn.context.model.as_known().is_none() {
                        self.turn.context.model = TurnModel::Known(model.clone());
                    }
                    if self.turn.persisted_context_window != Some(*window) {
                        persist_model_context_window(
                            &self.services.thread_metadata,
                            project_id,
                            thread_id,
                            *turn,
                            model,
                            *window,
                        )
                        .await;
                        self.turn.persisted_context_window = Some(*window);
                    }
                }
            }
            // After both adoption paths: the record carries the model the turn has resolved to,
            // which is what its index record would name, not the one this event reported.
            if let Some(owned) = self.turn.owned_turn {
                self.services
                    .thread_metadata
                    .append_live_usage(
                        project_id,
                        thread_id,
                        owned,
                        usage,
                        self.turn.context.model.as_known(),
                    )
                    .await;
            }
        }
    }

    /// Append a completion to the turn's live file at its display position, with the bodies of
    /// its captured diffs so the record is complete on disk. `event_turn` keys the runtime's diff
    /// storage, the owned turn the live file.
    async fn append_live_item(&mut self, event_turn: TurnId, item: &Item) {
        let Some(owned) = self.turn.owned_turn else {
            return;
        };
        let Some(index) = self.turn.items.index_of(item.id) else {
            return;
        };
        let mut captured = Vec::new();
        if let ItemPayload::FileChange { changes, .. } = &item.payload {
            for descriptor in changes
                .iter()
                .filter_map(|change| change.captured_diff.as_ref())
            {
                if let crate::thread_runtime::RuntimeDiffLookup::Found(record) = self
                    .services
                    .runtime
                    .captured_diff(&self.authority, event_turn, &descriptor.id)
                {
                    captured.push(record);
                }
            }
        }
        self.services
            .thread_metadata
            .append_live_item(
                self.binding.project_id,
                self.thread_id(),
                owned,
                index,
                item,
                &captured,
            )
            .await;
    }

    /// Make sure the thread has no crashed live turn left to commit (spec LF6, LO1–LO2). The one
    /// place recovery runs from: when the forwarder starts, which is when its thread is opened,
    /// and again at a turn start, where it does nothing unless every attempt so far failed. No
    /// file can be left behind on this thread while its one forwarder runs, since that forwarder
    /// commits or keeps every turn it writes, so once an attempt succeeds there is nothing more
    /// to look for.
    ///
    /// Credits the recovered usage to the project and global ledgers, as a commit does, and marks
    /// the turn persisted so a replayed event for it takes the late path. An error means the
    /// file is still in place and no turn may start.
    async fn ensure_crashed_turn_recovered(&mut self) -> Result<(), giskard_persist::PersistError> {
        if !self.crashed_turn_pending {
            return Ok(());
        }
        let project_id = self.binding.project_id;
        let thread_id = self.thread_id();
        let recovered = self
            .services
            .thread_metadata
            .recover_live_turn(project_id, thread_id)
            .await;
        self.crashed_turn_pending = recovered.is_err();
        let recovered = match recovered {
            Ok(Some(recovered)) => recovered,
            Ok(None) => return Ok(()),
            Err(error) => {
                warn!(%project_id, %thread_id, %error, action = "recover_live_turn",
                    "could not recover the thread's interrupted turn; no turn can start on it");
                return Err(error);
            }
        };
        self.seen_turn_ids.insert(recovered.turn_id);
        // As a commit does: the ledgers learn of the usage once the thread's own aggregates hold it.
        if matches!(
            recovered.commit,
            TurnCommitOutcome::MetadataMutation(
                ThreadMutation::Changed { .. } | ThreadMutation::Unchanged { .. }
            )
        ) {
            let date = recovered.completed_at.format("%Y-%m-%d").to_string();
            match recovered.model.into_known() {
                Some(model) => {
                    self.services
                        .ledger
                        .record(
                            project_id,
                            date,
                            model.provider,
                            model.model,
                            recovered.usage,
                        )
                        .await;
                }
                None => {
                    self.services
                        .ledger
                        .record_unattributed(project_id, date, recovered.usage)
                        .await;
                }
            }
        }
        Ok(())
    }

    /// Per-kind bookkeeping for an owned event: turn start state, driver links for started and
    /// completed items, the compaction marker, current-turn item assembly, and diff accumulation.
    async fn note_owned_event(&mut self, event: &AgentEvent) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        match &event {
            AgentEvent::TurnStarted { turn, .. } => {
                self.turn.observed_turn = Some(*turn);
                self.turn.started_at = Utc::now();
                self.turn.items.rebuild_indexes();
                if self.turn.context.kind == TurnContextKind::ManualCompaction {
                    info!(
                        %project_id,
                        %thread_id,
                        %turn,
                        elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                        "context compaction turn started"
                    );
                }
            }
            AgentEvent::ItemStarted { item, turn, .. } => {
                if let Some(info) = subagent_start_info(item) {
                    self.send_subagent_link(*turn, item.id, "item_started", info)
                        .await;
                }
            }
            AgentEvent::ItemCompleted { item, turn, .. } => {
                if let Some(info) = subagent_activity_info(item) {
                    self.send_subagent_link(*turn, item.id, "item_completed", info)
                        .await;
                }
                if self.turn.items.upsert(item) {
                    error!(
                        %project_id,
                        %thread_id,
                        %turn,
                        item_id = %item.id,
                        harness_item_id = %item.harness_item_id,
                        "recovered stale current-turn item index"
                    );
                }
                self.append_live_item(*turn, item).await;
            }
            AgentEvent::DiffUpdated { diff, .. } => {
                let existing = self.turn.diffs.iter_mut().find(|d| d.path == diff.path);
                if let Some(existing) = existing {
                    *existing = diff.clone();
                } else {
                    self.turn.diffs.push(diff.clone());
                }
            }
            _ => {}
        }
    }

    /// Hand a sub-agent link to the project driver, which admits or classifies its native thread.
    /// The send has no reply: a driver that is gone is logged and the event keeps flowing.
    /// `&mut self` only so the future stays `Send`: the forwarder is not `Sync`.
    async fn send_subagent_link(
        &mut self,
        turn: TurnId,
        item_id: ItemId,
        origin: &'static str,
        info: SubagentActivityInfo,
    ) {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        if let Err(error) = self
            .driver
            .link(Link {
                parent_thread_id: thread_id,
                spawned_by_turn_id: turn,
                item_id,
                origin,
                info,
                reply: None,
            })
            .await
        {
            warn!(%project_id, parent_thread_id = %thread_id, turn_id = %turn, %item_id, origin,
                %error, "failed to send linked native identity to the project event driver");
        }
    }

    /// A harness may deliver an item for an unseen turn before TurnStarted. Start the
    /// reconnect buffer from the first turn-scoped event and reuse it when the delayed
    /// start arrives, otherwise a reload in that window loses the already-visible item.
    fn admit_to_live_buffer(&self, event_turn: Option<TurnId>, event: &AgentEvent) -> bool {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let runtime = &self.services.runtime;
        let mut append_to_live_buffer = true;
        if let Some(buffer_turn) = event_turn
            && let Err(existing_turn) = runtime.ensure_live_turn(
                &self.authority,
                buffer_turn,
                live_turn_user_input(&self.turn.context),
                self.turn.context.user_input.input_id(),
            )
        {
            if matches!(event, AgentEvent::TurnStarted { .. }) {
                warn!(
                    %project_id,
                    %thread_id,
                    %buffer_turn,
                    %existing_turn,
                    "replacing a stale live buffer when a new turn started"
                );
                runtime.replace_live_turn(
                    &self.authority,
                    buffer_turn,
                    live_turn_user_input(&self.turn.context),
                    self.turn.context.user_input.input_id(),
                );
            } else {
                error!(
                    %project_id,
                    %thread_id,
                    %buffer_turn,
                    %existing_turn,
                    event_kind = event.kind(),
                    "not buffering an event for a different turn; live delivery and persistence continue"
                );
                append_to_live_buffer = false;
            }
        }
        append_to_live_buffer
    }

    /// Close the owned turn: the two completion logs, persistence, the completion transcript
    /// publish, the after-turn running-command notice, and the reset back to the idle context.
    async fn finish_owned_turn(
        &mut self,
        event: AgentEvent,
        completed_turn: TurnId,
        usage: giskard_core::token::TokenUsage,
        status: TurnStatus,
    ) -> ForwarderControl {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let hub = self.services.hub.clone();
        let runtime = self.services.runtime.clone();
        info!(
            %project_id,
            %thread_id,
            turn = %completed_turn,
            started_turn = display_opt(self.turn.observed_turn),
            status = ?status.kind,
            context_kind = turn_context_kind_label(self.turn.context.kind),
            items_buffered = self.turn.items.len(),
            diffs_buffered = self.turn.diffs.len(),
            elapsed_ms = self.forwarder_started.elapsed().as_millis(),
            "turn completion event received"
        );
        if self.turn.context.kind == TurnContextKind::ManualCompaction {
            info!(
                %project_id,
                %thread_id,
                turn = %completed_turn,
                status = ?status.kind,
                items_buffered = self.turn.items.len(),
                elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                "context compaction turn completed"
            );
        }
        let Some((tid, sequence)) = self
            .complete_forwarded_turn(completed_turn, usage, status.clone())
            .await
        else {
            return ForwarderControl::Exit(ForwarderExitReason::PersistenceBlocked);
        };
        hub.publish(
            thread_id,
            Outbound::Transcript {
                event: Box::new(event),
                user_input: None,
                command_output: None,
                input_id: None,
                sequence,
            },
        )
        .await;
        if runtime.has_running_for_turn(&self.authority, tid) {
            info!(
                %project_id,
                %thread_id,
                turn = %tid,
                elapsed_ms = self.forwarder_started.elapsed().as_millis(),
                "event forwarder monitoring after-turn running commands"
            );
        }
        self.turn.reset(&self.idle_context);
        ForwarderControl::Continue
    }

    /// Normalize every admitted completed-item payload once before runtime state, wire
    /// projection, current-turn assembly, or persistence can observe it. Command
    /// terminality is handled separately: providers may send a nonterminal
    /// ItemCompleted followed by a later terminal replacement.
    ///
    /// `Ok(None)` when the preparation itself panicked: the item is dropped, which is logged and
    /// reported to the browser, and the forwarder carries on with the turn. Preparation is pure
    /// computation on the item, so it would panic on that item again; ending the forwarder over
    /// it would abandon the whole turn for one item.
    async fn prepare_output(
        &mut self,
        event: AgentEvent,
    ) -> Result<Option<PreparedEvent>, ForwarderExitReason> {
        let is_completed_addressable_output = matches!(
            &event,
            AgentEvent::ItemCompleted { item, .. }
                if matches!(&item.payload, ItemPayload::CommandExecution { .. } | ItemPayload::ToolCall { .. })
        );
        if !is_completed_addressable_output {
            return Ok(Some(PreparedEvent {
                event,
                output: None,
                permit: None,
            }));
        }
        let project_id = self.binding.project_id;
        let thread_id = self.thread_id();
        let runtime = self.services.runtime.clone();
        let Some(permit) = runtime.event_application_permit(&self.authority) else {
            return Err(ForwarderExitReason::RuntimeAuthorityReplaced);
        };
        let preparation_diagnostics = completed_item_diagnostics(&event);
        let preparation_runtime = runtime.clone();
        match tokio::task::spawn_blocking(move || preparation_runtime.prepare_item_output(event))
            .await
        {
            Ok((event, prepared)) => Ok(Some(PreparedEvent {
                event,
                output: prepared,
                permit: Some(permit),
            })),
            Err(error) => {
                tracing::error!(
                    %project_id,
                    %thread_id,
                    self.turn.observed_turn = preparation_diagnostics.as_ref().map(|value| tracing::field::display(value.turn_id)),
                    item_id = preparation_diagnostics.as_ref().map(|value| tracing::field::display(value.item_id)),
                    harness_item_id = preparation_diagnostics.as_ref().map(|value| value.harness_item_id.as_str()),
                    item_payload_kind = preparation_diagnostics.as_ref().map(|value| value.payload_kind),
                    error = %error,
                    "addressable item-output event preparation task failed; dropping the item"
                );
                // The task took the event with it, so the item cannot be shown or saved. Say so
                // where the user is looking: the transcript would otherwise just lack a row.
                self.services
                    .hub
                    .publish(
                        thread_id,
                        Outbound::Error(giskard_proto::ErrorInfo {
                            code: "item_output_failed".into(),
                            severity: giskard_proto::ErrorSeverity::Error,
                            message: "A completed command or tool result could not be processed \
                                      and is missing from this turn."
                                .into(),
                            detail: Some(error.to_string()),
                            thread_id: Some(thread_id),
                            action: Some("prepare_item_output".into()),
                            request_id: None,
                            process_id: None,
                        }),
                    )
                    .await;
                Ok(None)
            }
        }
    }

    /// Apply through the preparation permit when there is one, otherwise through the authority.
    /// `None` means the permit no longer names the current runtime entry.
    fn apply_to_runtime(
        &self,
        permit: Option<&RestorePermit>,
        event: &AgentEvent,
        append_live: bool,
        output: Option<PreparedItemOutput>,
    ) -> Option<AppliedRuntimeEvent> {
        match permit {
            Some(permit) => self.services.runtime.apply_prepared_event_if_current(
                permit,
                event,
                append_live,
                output,
            ),
            None => Some(self.services.runtime.apply_prepared_event(
                &self.authority,
                event,
                append_live,
                output,
            )),
        }
    }

    async fn complete_forwarded_turn(
        &mut self,
        completed_turn: TurnId,
        usage: giskard_core::token::TokenUsage,
        status: TurnStatus,
    ) -> Option<(TurnId, Option<u64>)> {
        let thread_id = self.thread_id();
        let project_id = self.binding.project_id;
        let ctx = &self.turn.context;
        let turn_id = self.turn.observed_turn;
        let tid = turn_id.unwrap_or(completed_turn);
        let item_count = self.turn.items.len();
        let diff_count = self.turn.diffs.len();
        if ctx.kind == TurnContextKind::ManualCompaction {
            info!(
                %project_id,
                %thread_id,
                turn = %tid,
                completed_turn = %completed_turn,
                started_turn = display_opt(turn_id),
                item_count,
                status = ?status.kind,
                "persisting context compaction turn"
            );
        }
        let turn = Turn {
            id: tid,
            user_input: ctx.user_input.clone(),
            items: self.turn.items.take(),
            model: ctx.model.clone(),
            mode: ctx.mode,
            status: status.clone(),
            usage,
            diffs: std::mem::take(&mut self.turn.diffs),
            started_at: self.turn.started_at,
            completed_at: Some(Utc::now()),
            skipped_records: 0,
        };
        let captured_diffs = self
            .services
            .runtime
            .captured_diff_records(&self.authority, tid);
        let persist_outcome = persist_turn(
            &self.services.thread_metadata,
            &self.services.ledger,
            project_id,
            thread_id,
            &turn,
            &captured_diffs,
        )
        .await;
        if ctx.kind == TurnContextKind::ManualCompaction {
            info!(
                %project_id,
                %thread_id,
                turn = %tid,
                item_count,
                history_appended = persist_outcome.history_appended,
                metadata_updated = persist_outcome.metadata_updated,
                "context compaction persistence path finished"
            );
        }
        let completion_event = AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: completed_turn,
            usage,
            status: status.clone(),
        };
        let completion_sequence;
        if persist_outcome.history_appended {
            self.seen_turn_ids.insert(tid);
            let applied = match self.turn.lease.as_mut() {
                Some(turn_gate) => turn_gate.commit_after_persistence(&completion_event),
                None => self.services.runtime.settle_completed_turn(
                    &self.authority,
                    &completion_event,
                    None,
                ),
            };
            completion_sequence = applied.sequence;
            self.services
                .hub
                .publish(thread_id, Outbound::RuntimeEffects(applied))
                .await;
        } else {
            let error = persist_outcome
                .history_error
                .clone()
                .unwrap_or_else(|| "turn history append failed".into());
            let applied = match self.turn.lease.as_mut() {
                Some(turn_gate) => {
                    turn_gate.retain_after_persistence_failure(&completion_event, turn, error)
                }
                None => self.services.runtime.settle_completed_turn(
                    &self.authority,
                    &completion_event,
                    Some((turn, error)),
                ),
            };
            self.services
                .hub
                .publish(thread_id, Outbound::RuntimeEffects(applied))
                .await;
            self.services
                .hub
                .publish(
                    thread_id,
                    Outbound::Error(giskard_proto::ErrorInfo {
                        code: "turn_persistence_blocked".into(),
                        severity: giskard_proto::ErrorSeverity::Error,
                        message:
                            "The completed turn could not be saved; this thread remains blocked."
                                .into(),
                        detail: persist_outcome.history_error,
                        thread_id: Some(thread_id),
                        action: Some("persist_turn".into()),
                        request_id: None,
                        process_id: None,
                    }),
                )
                .await;
            return None;
        }
        info!(
            %project_id,
            %thread_id,
            turn = %tid,
            completed_turn = %completed_turn,
            status = ?status.kind,
            context_kind = turn_context_kind_label(ctx.kind),
            item_count,
            diff_count,
            history_appended = persist_outcome.history_appended,
            metadata_updated = persist_outcome.metadata_updated,
            "completed turn cleanup finished"
        );
        Some((tid, completion_sequence))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use chrono::Utc;
    use giskard_core::approval::{ApprovalKind, ApprovalRequest};
    use giskard_core::item::{CommandExecutionStart, ItemDelta, ItemKind, ItemStart};
    use giskard_core::model::ModelRef;
    use giskard_core::server_request::{ServerRequest, ServerRequestResponse};
    use giskard_core::token::{TokenLedger, TokenUsage};
    use giskard_core::turn::{Mode, PermissionPreset, TurnMode, TurnModel, TurnStatusKind};
    use giskard_core::user_input::UserInput;
    use giskard_harness::{
        AgentEventStream, EventLog, HarnessCapabilities, OpenThreadOptions, ThreadHandle,
    };
    use giskard_persist::PersistStore;
    use giskard_persist::store::ThreadFile;
    use giskard_proto::{RequestStatus as WireRequestStatus, ServerMessage, WireAgentEvent};
    use tokio::sync::{Notify, mpsc};
    use tokio::task::JoinHandle;

    use super::*;
    use crate::hub::Hub;
    use crate::ledger;
    use crate::log_checks::{a_line_with, lines_with, no_line_with};
    use crate::thread_runtime::{RequestResolution, RuntimeRequestId, ThreadRuntimeSupport};
    use tracing_test::traced_test;

    struct TestIntentHarness {
        start_result: Result<TurnId, HarnessError>,
        compact_result: Result<(), HarnessError>,
        start_gate: Option<Arc<Notify>>,
        compact_gate: Option<Arc<Notify>>,
        start_calls: AtomicUsize,
        compact_calls: AtomicUsize,
    }

    impl TestIntentHarness {
        fn accepting(turn: TurnId) -> Self {
            Self {
                start_result: Ok(turn),
                compact_result: Ok(()),
                start_gate: None,
                compact_gate: None,
                start_calls: AtomicUsize::new(0),
                compact_calls: AtomicUsize::new(0),
            }
        }

        fn gated(turn: TurnId, gate: Arc<Notify>) -> Self {
            Self {
                start_gate: Some(gate),
                ..Self::accepting(turn)
            }
        }
    }

    #[async_trait]
    impl AgentHarness for TestIntentHarness {
        fn capabilities(&self) -> HarnessCapabilities {
            HarnessCapabilities::default()
        }

        async fn list_models(
            &self,
        ) -> Result<Vec<giskard_core::model::ModelDescriptor>, HarnessError> {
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
            self.start_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &self.start_gate {
                gate.notified().await;
            }
            self.start_result.clone()
        }

        async fn compact_thread(&self, _thread: &ThreadHandle) -> Result<(), HarnessError> {
            self.compact_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(gate) = &self.compact_gate {
                gate.notified().await;
            }
            self.compact_result.clone()
        }

        fn subscribe(&self, _thread: &ThreadHandle) -> AgentEventStream {
            let log = Arc::new(EventLog::new());
            log.close();
            AgentEventStream::new(log.reader())
        }

        async fn respond_approval(
            &self,
            _req: giskard_core::ids::ApprovalId,
            _decision: giskard_core::approval::ApprovalDecision,
        ) -> Result<(), HarnessError> {
            Ok(())
        }

        async fn respond_server_request(
            &self,
            _req: giskard_core::ids::ServerRequestId,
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

    fn start_intent(
        context: TurnContext,
    ) -> (TurnIntent, oneshot::Receiver<Result<TurnId, HarnessError>>) {
        let (reply, response) = oneshot::channel();
        (
            TurnIntent::StartTurn {
                input: context.user_input.clone(),
                overrides: giskard_core::turn::TurnOverrides {
                    model: None,
                    mode: Mode::Build,
                    permission_preset: PermissionPreset::AskFirst,
                },
                context,
                reply,
            },
            response,
        )
    }

    async fn intent_forwarder(
        classification: ClassificationPhase,
        harness: Arc<TestIntentHarness>,
    ) -> (
        ThreadEventForwarder,
        mpsc::Sender<TurnIntent>,
        Arc<EventLog>,
        Arc<Services>,
        Arc<ThreadAuthority>,
        Arc<ThreadCoordinator>,
        Arc<dyn AgentHarness>,
        ProjectId,
        ThreadId,
        tempfile::TempDir,
    ) {
        let temp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(temp.path().to_path_buf()));
        let services = Arc::new(Services::for_test(
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store),
        ));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let authority = Arc::new(ThreadAuthority::new_for_test(thread_id, project_id));
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let (intent_tx, intent_rx) = mpsc::channel(crate::registry::thread::TURN_INTENT_CAPACITY);
        let coordinator = Arc::new(ThreadCoordinator::new_live(
            LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: ThreadHandle::detached(thread_id, format!("native-{thread_id}")),
                turn_steering: false,
                native_model: None,
            },
            classification,
            cancel_tx,
            intent_tx.clone(),
        ));
        let log = Arc::new(EventLog::new());
        let trait_harness: Arc<dyn AgentHarness> = harness;
        let forwarder = ThreadEventForwarder::new(
            services.clone(),
            authority.clone(),
            coordinator.clone(),
            Arc::downgrade(&trait_harness),
            AgentEventStream::new(log.reader()),
            cancel_rx,
            intent_rx,
            DriverHandle::disconnected(),
        )
        .await;
        (
            forwarder,
            intent_tx,
            log,
            services,
            authority,
            coordinator,
            trait_harness,
            project_id,
            thread_id,
            temp,
        )
    }

    async fn running_intent_forwarder(
        classification: ClassificationPhase,
        harness: Arc<TestIntentHarness>,
    ) -> (
        JoinHandle<ForwarderExitReason>,
        mpsc::Sender<TurnIntent>,
        Arc<EventLog>,
        Arc<Services>,
        Arc<ThreadAuthority>,
        ProjectId,
        ThreadId,
        tempfile::TempDir,
    ) {
        let (
            forwarder,
            intent_tx,
            log,
            services,
            authority,
            _coordinator,
            trait_harness,
            project_id,
            thread_id,
            temp,
        ) = intent_forwarder(classification, harness).await;
        let handle = tokio::spawn(async move {
            let result = forwarder.run().await;
            drop(trait_harness);
            result
        });
        (
            handle, intent_tx, log, services, authority, project_id, thread_id, temp,
        )
    }

    async fn wait_for_call_count(counter: &AtomicUsize, expected: usize) {
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while counter.load(Ordering::SeqCst) != expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("harness call count should reach the expected value");
    }

    #[tokio::test]
    async fn a_second_intent_while_one_is_admitted_is_thread_busy() {
        let gate = Arc::new(Notify::new());
        let harness = Arc::new(TestIntentHarness::gated(TurnId::new(), gate));
        let (handle, intents, log, _shared, _authority, _project_id, _thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let (first, _first_response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(first).await.unwrap();
        wait_for_call_count(&harness.start_calls, 1).await;

        let (second, second_response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(second).await.unwrap();
        assert!(matches!(
            second_response.await.unwrap(),
            Err(HarnessError::ThreadBusy { .. })
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 1);
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_subagent_owner_rejects_intents_as_read_only() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (handle, intents, log, services, authority, _project_id, _thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Subagent, harness.clone()).await;
        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::ThreadReadOnly { .. })
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 0);
        assert!(!services.runtime.has_active_turn(&authority));
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_retained_event_is_processed_before_a_queued_intent() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (
            forwarder,
            intents,
            log,
            services,
            _authority,
            _coordinator,
            trait_harness,
            project_id,
            thread_id,
            _temp,
        ) = intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let external_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: external_turn,
        }));
        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();

        let handle = tokio::spawn(async move {
            let result = forwarder.run().await;
            drop(trait_harness);
            result
        });
        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::ThreadBusy { thread }) if thread == thread_id
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 0);

        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: external_turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        wait_for_turn_count(&services.store, project_id, thread_id, 1).await;
        let saved = services
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(saved[0].user_input, UserInput::text(""));
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn an_intent_delivered_after_detach_began_is_refused() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (
            forwarder,
            intents,
            _log,
            _shared,
            _authority,
            coordinator,
            _trait_harness,
            _project_id,
            thread_id,
            _temp,
        ) = intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let (detach_reply, _detach_response) = oneshot::channel();
        let _ = coordinator.request_detach(detach_reply).await;
        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        let handle = tokio::spawn(async move { forwarder.run().await });

        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::Protocol(message))
                if message == format!("thread {thread_id} has no live event owner")
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            handle.await.unwrap(),
            ForwarderExitReason::Detached,
            "a requested detach is its own ending, not a stream end"
        );
    }

    #[tokio::test]
    async fn an_intent_reserves_the_runtime_and_the_first_native_turn_adopts_it() {
        let turn_id = TurnId::new();
        let harness = Arc::new(TestIntentHarness::accepting(turn_id));
        let (handle, intents, log, services, authority, project_id, thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness).await;
        let context = crate::registry::tests::test_turn_context();
        let expected_input = context.user_input.clone();
        let expected_model = context.model.clone();
        let expected_mode = context.mode;
        let (intent, response) = start_intent(context);
        intents.send(intent).await.unwrap();
        assert_eq!(response.await.unwrap().unwrap(), turn_id);
        assert!(matches!(
            services.runtime
                .current_overview()
                .threads
                .iter()
                .find(|summary| summary.thread_id == thread_id)
                .map(|summary| &summary.turn_state),
            Some(giskard_proto::RuntimeTurnState::Active {
                turn_id: Some(id)
            }) if *id == turn_id
        ));
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: turn_id
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None
            },
        }));
        wait_for_turn_count(&services.store, project_id, thread_id, 1).await;
        let saved = services
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(saved[0].user_input, expected_input);
        assert_eq!(saved[0].model, expected_model);
        assert_eq!(saved[0].mode, expected_mode);
        assert!(!services.runtime.has_active_turn(&authority));
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn native_turn_start_before_the_harness_reply_still_adopts_the_intent() {
        let turn_id = TurnId::new();
        let gate = Arc::new(Notify::new());
        let harness = Arc::new(TestIntentHarness::gated(turn_id, gate.clone()));
        let (handle, intents, log, services, _authority, project_id, thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let context = crate::registry::tests::test_turn_context();
        let expected_input = context.user_input.clone();
        let (intent, response) = start_intent(context);
        intents.send(intent).await.unwrap();
        wait_for_call_count(&harness.start_calls, 1).await;
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: turn_id
        }));
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !matches!(
                services
                    .runtime
                    .current_overview()
                    .threads
                    .iter()
                    .find(|summary| summary.thread_id == thread_id)
                    .map(|summary| &summary.turn_state),
                Some(giskard_proto::RuntimeTurnState::Active {
                    turn_id: Some(id)
                }) if *id == turn_id
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the native start should attach before the harness reply");
        gate.notify_one();
        assert_eq!(response.await.unwrap().unwrap(), turn_id);
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None
            },
        }));
        wait_for_turn_count(&services.store, project_id, thread_id, 1).await;
        let saved = services
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(saved[0].user_input, expected_input);
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_short_native_turn_can_complete_before_the_harness_reply() {
        let turn_id = TurnId::new();
        let gate = Arc::new(Notify::new());
        let harness = Arc::new(TestIntentHarness::gated(turn_id, gate.clone()));
        let (handle, intents, log, services, _authority, project_id, thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let context = crate::registry::tests::test_turn_context();
        let expected_input = context.user_input.clone();
        let (intent, response) = start_intent(context);
        intents.send(intent).await.unwrap();
        wait_for_call_count(&harness.start_calls, 1).await;
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: turn_id
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None
            },
        }));
        wait_for_turn_count(&services.store, project_id, thread_id, 1).await;
        gate.notify_one();
        assert_eq!(response.await.unwrap().unwrap(), turn_id);
        let saved = services
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(saved[0].user_input, expected_input);
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_harness_rejection_releases_the_admitted_lease() {
        let mut configured = TestIntentHarness::accepting(TurnId::new());
        configured.start_result = Err(HarnessError::Protocol("rejected".into()));
        let harness = Arc::new(configured);
        let (handle, intents, log, services, authority, _project_id, _thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::Protocol(_))
        ));
        assert!(!services.runtime.has_active_turn(&authority));

        let (second, second_response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(second).await.unwrap();
        assert!(matches!(
            second_response.await.unwrap(),
            Err(HarnessError::Protocol(_))
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 2);
        log.close();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn a_compaction_intent_labels_the_native_turn_as_manual_compaction() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (handle, intents, log, services, _authority, project_id, thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let mut context = crate::registry::tests::test_turn_context();
        context.user_input = UserInput::text("/compact");
        context.kind = TurnContextKind::ManualCompaction;
        let (reply, response) = oneshot::channel();
        intents
            .send(TurnIntent::Compact { context, reply })
            .await
            .unwrap();
        assert!(response.await.unwrap().is_ok());
        assert_eq!(harness.compact_calls.load(Ordering::SeqCst), 1);

        let turn_id = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: turn_id
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None
            },
        }));
        wait_for_turn_count(&services.store, project_id, thread_id, 1).await;
        let saved = services
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(saved[0].user_input, UserInput::text("/compact"));
        assert!(
            committed_by_rename(&services.store, project_id, thread_id, turn_id).await,
            "a compaction turn has a live file and commits through it"
        );
        log.close();
        handle.await.unwrap();
    }

    #[test]
    fn command_completion_success_requires_success_status_and_zero_exit() {
        assert!(command_completion_is_normal_success("completed", Some(0)));
        assert!(command_completion_is_normal_success("succeeded", Some(0)));
        assert!(command_completion_is_normal_success("success", Some(0)));

        assert!(!command_completion_is_normal_success(
            "completed",
            Some(143)
        ));
        assert!(!command_completion_is_normal_success("failed", Some(0)));
        assert!(!command_completion_is_normal_success("interrupted", None));
    }

    /// Log the cross-turn drop warning for `event` on a fresh thread, and return the
    /// `thread_id=…` field that tells its line apart from the test's other lines.
    fn log_cross_turn_warning(event: &AgentEvent) -> String {
        let thread = ThreadId::new();
        log_cross_turn_event_drop(
            ProjectId::new(),
            thread,
            TurnId::new(),
            event.turn().unwrap(),
            event,
            42,
        );
        format!("thread_id={thread}")
    }

    #[test]
    #[traced_test]
    fn cross_turn_item_delta_warning_reports_bare_identity_without_content() {
        let item_id = ItemId::new();
        let event = AgentEvent::ItemDelta {
            thread: ThreadId::new(),
            turn: TurnId::new(),
            item_id,
            delta: ItemDelta::CommandOutput {
                chunk: "sensitive output".into(),
            },
        };

        assert_eq!(event.item_id(), Some(item_id));
        assert_eq!(event_item_delta_kind(&event), Some("command_output"));

        let delta_line = log_cross_turn_warning(&event);
        let item_field = format!("event_item_id={item_id}");
        logs_assert(a_line_with(&[
            " WARN ",
            delta_line.as_str(),
            item_field.as_str(),
            "item_delta_kind=\"command_output\"",
            "elapsed_ms=42",
        ]));

        let text_event = AgentEvent::ItemDelta {
            thread: ThreadId::new(),
            turn: TurnId::new(),
            item_id: ItemId::new(),
            delta: ItemDelta::Text {
                text: "sensitive text".into(),
            },
        };
        assert_eq!(event_item_delta_kind(&text_event), Some("text"));
        let text_line = log_cross_turn_warning(&text_event);
        logs_assert(a_line_with(&[
            " WARN ",
            text_line.as_str(),
            "item_delta_kind=\"text\"",
        ]));

        let turn_event = AgentEvent::TurnStarted {
            thread: ThreadId::new(),
            turn: TurnId::new(),
        };
        let turn_line = log_cross_turn_warning(&turn_event);
        logs_assert(lines_with(1, &[" WARN ", turn_line.as_str()]));
        logs_assert(lines_with(0, &[turn_line.as_str(), "event_item_id"]));
        logs_assert(lines_with(0, &[turn_line.as_str(), "item_delta_kind"]));

        // No line of the test carries content or an `Option`'s debug form.
        logs_assert(no_line_with("Some("));
        logs_assert(no_line_with("sensitive output"));
        logs_assert(no_line_with("sensitive text"));
    }

    #[test]
    #[traced_test]
    fn dropped_and_rejected_event_logs_include_bare_identity_without_content() {
        let project_id = ProjectId::new();
        let expected_thread_id = ThreadId::new();
        let event_thread_id = ThreadId::new();
        let turn_id = TurnId::new();
        let item_id = ItemId::new();
        let event = AgentEvent::ItemDelta {
            thread: event_thread_id,
            turn: turn_id,
            item_id,
            delta: ItemDelta::Text {
                text: "foreign sensitive text".into(),
            },
        };

        log_foreign_thread_event_drop(project_id, expected_thread_id, event_thread_id, &event);
        let expected = [
            format!("project_id={project_id}"),
            format!("thread_id={expected_thread_id}"),
            format!("event_thread_id={event_thread_id}"),
            format!("event_turn_id={turn_id}"),
            format!("event_item_id={item_id}"),
            "event_kind=\"item_delta\"".into(),
            "item_delta_kind=\"text\"".into(),
        ];
        let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
        logs_assert(a_line_with(&expected));
        logs_assert(no_line_with("foreign sensitive text"));
        logs_assert(no_line_with("Some("));
    }

    #[test]
    fn late_tool_warning_requires_terminal_output() {
        let item = |status: Option<&str>, output: Option<serde_json::Value>| Item {
            id: ItemId::new(),
            harness_item_id: "tool-1".into(),
            payload: ItemPayload::ToolCall {
                description: None,
                name: "lookup".into(),
                input: serde_json::Value::Null,
                output,
                server: None,
                status: status.map(str::to_owned),
                metadata: None,
                subagent: None,
                error: None,
            },
            created_at: Utc::now(),
        };
        assert!(!completed_tool_has_terminal_output(&item(
            Some("completed"),
            None,
        )));
        assert!(!completed_tool_has_terminal_output(&item(
            Some("running"),
            Some(serde_json::json!({"partial": true})),
        )));
        assert!(completed_tool_has_terminal_output(&item(
            Some("completed"),
            Some(serde_json::Value::Null),
        )));
    }

    #[test]
    fn late_untruncated_command_completion_ignores_original_counts() {
        let item = Item {
            id: ItemId::new(),
            harness_item_id: "command-1".into(),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: "printf ok".into(),
                cwd: std::path::PathBuf::from("/tmp/project"),
                output: "ok\n".into(),
                output_truncated: false,
                output_original_bytes: Some(999),
                output_original_lines: Some(88),
                exit_code: Some(0),
                status: Some("completed".into()),
                process_id: None,
                duration_ms: None,
            },
            created_at: Utc::now(),
        };
        let output = late_command_output(&item).unwrap();
        assert_eq!(output.original_bytes, 3);
        assert_eq!(output.original_lines, 1);
    }

    #[test]
    fn current_turn_items_take_clears_indexes_for_reused_item_id() {
        let item_id = ItemId::new();
        let mut buffer = CurrentTurnItems::default();
        let first = Item {
            id: item_id,
            harness_item_id: "native_first".into(),
            payload: ItemPayload::AgentMessage {
                text: "first".into(),
            },
            created_at: Utc::now(),
        };
        assert!(!buffer.upsert(&first));
        assert_eq!(buffer.take(), vec![first]);
        assert!(buffer.indexes.is_empty());

        let second = Item {
            id: item_id,
            harness_item_id: "native_second".into(),
            payload: ItemPayload::AgentMessage {
                text: "second".into(),
            },
            created_at: Utc::now(),
        };
        assert!(!buffer.upsert(&second));
        assert_eq!(buffer.take(), vec![second]);
    }

    #[test]
    fn current_turn_items_repairs_stale_index_without_panicking() {
        let mut buffer = CurrentTurnItems::default();
        let item_id = ItemId::new();
        buffer.indexes.insert(item_id, 7);
        let item = Item {
            id: item_id,
            harness_item_id: "stale_item".into(),
            payload: ItemPayload::AgentMessage {
                text: "recovered".into(),
            },
            created_at: Utc::now(),
        };

        assert!(buffer.upsert(&item));
        assert_eq!(buffer.items, vec![item]);
        assert_eq!(buffer.indexes.get(&item_id), Some(&0));
    }

    #[test]
    fn current_turn_items_repairs_in_range_stale_index() {
        let first_id = ItemId::new();
        let second_id = ItemId::new();
        let first = Item {
            id: first_id,
            harness_item_id: "first".into(),
            payload: ItemPayload::AgentMessage {
                text: "first".into(),
            },
            created_at: Utc::now(),
        };
        let second = Item {
            id: second_id,
            harness_item_id: "second".into(),
            payload: ItemPayload::AgentMessage {
                text: "second".into(),
            },
            created_at: Utc::now(),
        };
        let replacement = Item {
            payload: ItemPayload::AgentMessage {
                text: "updated second".into(),
            },
            ..second.clone()
        };
        let mut buffer = CurrentTurnItems::default();
        assert!(!buffer.upsert(&first));
        assert!(!buffer.upsert(&second));
        buffer.indexes.insert(second_id, 0);

        assert!(buffer.upsert(&replacement));
        assert_eq!(buffer.items, vec![first, replacement]);
        assert_eq!(buffer.indexes.get(&first_id), Some(&0));
        assert_eq!(buffer.indexes.get(&second_id), Some(&1));
    }

    #[test]
    fn current_turn_items_upserts_empty_native_id_by_item_id() {
        let item_id = ItemId::new();
        let mut buffer = CurrentTurnItems::default();
        let first = Item {
            id: item_id,
            harness_item_id: String::new(),
            payload: ItemPayload::AgentMessage {
                text: "partial".into(),
            },
            created_at: Utc::now(),
        };
        let completed = Item {
            payload: ItemPayload::AgentMessage {
                text: "complete".into(),
            },
            ..first.clone()
        };

        assert!(!buffer.upsert(&first));
        assert!(!buffer.upsert(&completed));
        assert_eq!(buffer.items, vec![completed]);
    }

    #[test]
    fn command_status_running_accepts_codex_variants() {
        assert!(command_status_is_running("in_progress"));
        assert!(command_status_is_running("in-progress"));
        assert!(command_status_is_running("running"));

        assert!(!command_status_is_running("completed"));
        assert!(!command_status_is_running("interrupted"));
    }

    #[test]
    fn item_identity_tracking_rejects_native_id_remapping_within_a_turn() {
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let original_item = ItemId::new();
        let conflicting_item = ItemId::new();
        let mut identities = Default::default();

        let started = AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: original_item,
                harness_item_id: "cmd_1".into(),
                kind: ItemKind::CommandExecution,
                command: None,
                tool: None,
            },
        };
        assert!(track_item_identity(&mut identities, &started).is_none());

        let repeated = AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: original_item,
                harness_item_id: "cmd_1".into(),
                payload: ItemPayload::AgentMessage {
                    text: "same identity".into(),
                },
                created_at: Utc::now(),
            },
        };
        assert!(track_item_identity(&mut identities, &repeated).is_none());

        let conflicting = AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: conflicting_item,
                harness_item_id: "cmd_1".into(),
                payload: ItemPayload::AgentMessage {
                    text: "different identity".into(),
                },
                created_at: Utc::now(),
            },
        };
        assert_eq!(
            track_item_identity(&mut identities, &conflicting),
            Some((turn, "cmd_1".into(), original_item, conflicting_item))
        );
    }

    /// A sub-agent thread file in a fresh store, on `current_model`, behind a metadata service.
    async fn subagent_metadata(
        current_model: TurnModel,
    ) -> (
        tempfile::TempDir,
        Arc<PersistStore>,
        ThreadMetadataService,
        ProjectId,
        ThreadId,
    ) {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        store
            .create_project(project_id, "proj", "/tmp/test", "claude-code")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "task:toolu_1".into(),
                    harness: "claude-code".into(),
                    parent_thread_id: Some(ThreadId::new()),
                    spawned_by_turn_id: Some(TurnId::new()),
                    kind: giskard_core::ThreadKind::Subagent,
                    mode: TurnMode::Known(Mode::Build),
                    current_model,
                    context_window: 0,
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
        let service = ThreadMetadataService::new(store.clone(), Arc::new(Hub::new()));
        (tmp, store, service, project_id, thread_id)
    }

    fn claude_model(model: &str) -> ModelRef {
        ModelRef {
            provider: "anthropic".into(),
            model: model.into(),
            reasoning_effort: None,
        }
    }

    #[tokio::test]
    #[traced_test]
    async fn an_external_turn_model_is_persisted_once() {
        let (_tmp, store, service, project_id, thread_id) =
            subagent_metadata(TurnModel::Unknown).await;
        let turn = TurnId::new();
        let haiku = claude_model("haiku");
        persist_external_turn_model(&service, project_id, thread_id, turn, &haiku).await;
        let after = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.current_model, TurnModel::Known(haiku.clone()));
        logs_assert(a_line_with(&[
            " INFO ",
            r#"action="external_model_adopted""#,
            "persisted an external turn's reported model as the thread's",
        ]));

        // The same model again, with another effort, changes nothing and bumps no revision.
        let with_effort = ModelRef {
            reasoning_effort: Some(giskard_core::model::Effort("high".into())),
            ..haiku.clone()
        };
        persist_external_turn_model(&service, project_id, thread_id, turn, &with_effort).await;
        let again = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again.revision, after.revision);
        assert_eq!(again.current_model, TurnModel::Known(haiku));
        logs_assert(a_line_with(&[
            " DEBUG ",
            "an external turn's reported model was already the thread's",
        ]));
    }

    #[tokio::test]
    #[traced_test]
    async fn an_external_turn_model_for_a_missing_thread_is_a_warning() {
        let (_tmp, _store, service, project_id, _thread_id) =
            subagent_metadata(TurnModel::Unknown).await;
        let missing = ThreadId::new();
        persist_external_turn_model(
            &service,
            project_id,
            missing,
            TurnId::new(),
            &claude_model("haiku"),
        )
        .await;
        logs_assert(a_line_with(&[
            " WARN ",
            &missing.to_string(),
            "thread file missing while persisting an external turn's reported model",
        ]));
    }

    #[tokio::test]
    #[traced_test]
    async fn an_external_turn_model_that_cannot_be_written_is_an_error() {
        let (tmp, _store, service, project_id, thread_id) =
            subagent_metadata(TurnModel::Unknown).await;
        // Corrupt every JSON file of the thread, so the read half of the update fails.
        let mut corrupted = 0;
        for entry in walk(tmp.path()) {
            if entry.extension().is_some_and(|ext| ext == "json")
                && entry.to_string_lossy().contains(&thread_id.to_string())
            {
                std::fs::write(&entry, "{").unwrap();
                corrupted += 1;
            }
        }
        assert!(corrupted > 0, "the thread's metadata file was not found");
        persist_external_turn_model(
            &service,
            project_id,
            thread_id,
            TurnId::new(),
            &claude_model("haiku"),
        )
        .await;
        logs_assert(a_line_with(&[
            " ERROR ",
            &thread_id.to_string(),
            "failed to persist an external turn's reported model",
        ]));
    }

    fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut files = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files.extend(walk(&path));
            } else {
                files.push(path);
            }
        }
        files
    }

    #[tokio::test]
    async fn resumed_context_window_uses_resumed_model_and_metadata_service() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "historical-model".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "native-thread".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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
        let hub = Arc::new(Hub::new());
        let shared = Arc::new(super::RegistryShared::new(
            hub,
            store.clone(),
            ledger::spawn(store.clone()),
        ));
        let (sink, stream, permit) = prepare_thread_updates(&shared, project_id, thread_id).await;
        let forwarder =
            spawn_thread_update_forwarder(shared.clone(), project_id, thread_id, stream, permit)
                .unwrap();
        sink.send(ThreadUpdate::ContextWindowRestored {
            model: model.clone(),
            context_window: 258_400,
        })
        .unwrap();
        forwarder.await.unwrap();
        assert_eq!(
            store
                .load_thread(project_id, thread_id)
                .await
                .unwrap()
                .unwrap()
                .context_window,
            258_400
        );

        for invalidate_with_turn in [true, false] {
            let stale_thread_id = ThreadId::new();
            let mut stale_thread = store
                .load_thread(project_id, thread_id)
                .await
                .unwrap()
                .unwrap();
            stale_thread.id = stale_thread_id;
            stale_thread.revision = 0;
            stale_thread.context_window = 128_000;
            stale_thread.model_context_windows.clear();
            store.save_thread(project_id, &stale_thread).await.unwrap();
            let (sink, stream, permit) =
                prepare_thread_updates(&shared, project_id, stale_thread_id).await;
            let stale_authority = shared.thread_authority(stale_thread_id).await.unwrap();
            if invalidate_with_turn {
                let handle = ThreadHandle::detached(stale_thread_id, "native-stale".into());
                let ctx = TurnContext {
                    user_input: UserInput::text("newer turn"),
                    model: TurnModel::Known(model.clone()),
                    mode: TurnMode::Known(Mode::Build),
                    kind: TurnContextKind::User,
                };
                let _lease = shared
                    .services
                    .runtime
                    .reserve_turn(
                        &stale_authority,
                        turn_reservation(project_id, &handle, &ctx),
                    )
                    .unwrap();
            } else {
                shared.services.runtime.forget_threads(&[stale_authority]);
            }
            let forwarder = spawn_thread_update_forwarder(
                shared.clone(),
                project_id,
                stale_thread_id,
                stream,
                permit,
            )
            .unwrap();
            sink.send(ThreadUpdate::ContextWindowRestored {
                model: model.clone(),
                context_window: 400_000,
            })
            .unwrap();
            forwarder.await.unwrap();
            assert_eq!(
                store
                    .load_thread(project_id, stale_thread_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .context_window,
                128_000
            );
        }
    }

    #[tokio::test]
    async fn forwarder_skips_persistence_for_mismatched_turn_model() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let turn_id = TurnId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.6-sol".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let replacements = hub.register_client(1, client_tx.clone()).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let handle = spawn_forwarder_handle(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model.clone(),
            "context window mismatch",
        );

        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: turn_id,
        }));
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            model: Some(ModelRef {
                provider: model.provider.clone(),
                model: "gpt-5.6-pro".into(),
                reasoning_effort: None,
            }),
            context_window: Some(400_000),
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        log.close();

        tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .expect("forwarder should exit after turn completion")
            .unwrap();

        let persisted = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.context_window, 128_000);
        assert!(
            persisted.model_context_windows.is_empty(),
            "a mismatched turn model must not be persisted"
        );
        assert!(
            std::iter::from_fn(|| client_rx.try_recv().ok()).any(|message| matches!(
                message,
                ServerMessage::Event { agent_event, .. }
                    if matches!(*agent_event, WireAgentEvent::TurnUsageUpdated { .. })
            ))
        );
        while let Some(message) = replacements.try_recv() {
            if let ServerMessage::ThreadState(state) = message {
                assert_ne!(state.metadata.context_window, 400_000);
            }
        }
    }

    #[tokio::test]
    async fn unchanged_windows_do_not_bump_revision_and_usage_is_broadcast() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let turn_id = TurnId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.6-sol".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let replacements = hub.register_client(1, client_tx.clone()).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let handle = spawn_forwarder_handle(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model.clone(),
            "context window match",
        );

        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: turn_id,
        }));
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage {
                input: 10,
                output: 1,
                total: 11,
            },
            model: Some(model.clone()),
            context_window: Some(258_400),
        }));
        for input in [20, 30] {
            assert!(log.append(AgentEvent::TurnUsageUpdated {
                thread: thread_id,
                turn: turn_id,
                usage: TokenUsage {
                    input,
                    output: 1,
                    total: input + 1,
                },
                model: Some(model.clone()),
                context_window: Some(258_400),
            }));
        }
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        loop {
            let current = store
                .load_thread(project_id, thread_id)
                .await
                .unwrap()
                .unwrap();
            if current.context_window == 258_400 {
                assert_eq!(
                    current.revision, 1,
                    "unchanged windows must produce one metadata revision bump"
                );
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "window was not persisted"
            );
            tokio::task::yield_now().await;
        }
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: turn_id,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        log.close();

        tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .expect("forwarder should exit after turn completion")
            .unwrap();

        let persisted = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.context_window, 258_400);
        assert_eq!(
            persisted
                .model_context_windows
                .get("openai")
                .and_then(|models| models.get("gpt-5.6-sol")),
            Some(&258_400)
        );

        let mut matching_states = 0;
        while let Some(message) = replacements.try_recv() {
            if let ServerMessage::ThreadState(state) = message {
                assert_eq!(state.metadata.thread_id, thread_id);
                assert!(state.metadata.revision <= persisted.revision);
                assert_eq!(state.active_turn, None);
                if state.metadata.context_window == 258_400 {
                    matching_states += 1;
                    assert_eq!(state.metadata.revision, persisted.revision);
                    assert_eq!(
                        state.metadata.current_model,
                        TurnModel::Known(model.clone())
                    );
                }
            }
        }
        assert_eq!(
            matching_states, 1,
            "matching update must survive coalescing into the latest committed thread state"
        );
        assert!(
            std::iter::from_fn(|| client_rx.try_recv().ok()).any(|message| matches!(
                message,
                ServerMessage::Event { agent_event, .. }
                    if matches!(*agent_event, WireAgentEvent::TurnUsageUpdated { .. })
            ))
        );
    }

    #[tokio::test]
    async fn forwarder_broadcasts_live_usage_for_an_unknown_model_turn_and_persists_nothing() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (handle, runtime, _coordinator, authority) = spawn_forwarder_handle_with_runtime(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "unknown model usage",
            None,
        );
        let turn = TurnId::new();
        let usage = TokenUsage {
            input: 42,
            output: 3,
            total: 45,
        };
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn,
            usage,
            context_window: Some(258_400),
            model: None,
        }));

        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        loop {
            if runtime.live_snapshot(&authority, usize::MAX).is_some_and(|snapshot| {
                snapshot.accumulated.iter().any(|event| {
                    matches!(event, WireAgentEvent::TurnUsageUpdated { usage: got, .. } if *got == usage)
                })
            }) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "usage was not live-buffered"
            );
            tokio::task::yield_now().await;
        }
        let persisted = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.context_window, 128_000);
        assert!(persisted.model_context_windows.is_empty());
        while let Some(message) = replacements.try_recv() {
            if let ServerMessage::ThreadState(state) = message {
                assert_ne!(state.metadata.context_window, 258_400);
            }
        }
        assert!(std::iter::from_fn(|| client_rx.try_recv().ok()).any(|message| matches!(
            message,
            ServerMessage::Event { agent_event, .. }
                if matches!(*agent_event, WireAgentEvent::TurnUsageUpdated { usage: got, .. } if got == usage)
        )));

        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage,
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        log.close();
        tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();
        let turns = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(turns[0].usage, usage);
    }

    #[tokio::test]
    async fn forwarder_ignores_usage_for_an_already_persisted_turn() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let old_turn = TurnId::new();
        store
            .append_turn(
                project_id,
                thread_id,
                &Turn {
                    id: old_turn,
                    user_input: UserInput::text("old"),
                    items: Vec::new(),
                    diffs: Vec::new(),
                    model: TurnModel::Known(model.clone()),
                    mode: TurnMode::Known(Mode::Build),
                    usage: TokenUsage::default(),
                    status: TurnStatus {
                        kind: TurnStatusKind::Completed,
                        message: None,
                    },
                    started_at: Utc::now(),
                    completed_at: Some(Utc::now()),
                    skipped_records: 0,
                },
            )
            .await
            .unwrap();
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (handle, _runtime, _coordinator, _authority) = spawn_forwarder_handle_with_runtime(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "late usage",
            None,
        );
        let late_usage = AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn: old_turn,
            usage: TokenUsage {
                input: 999,
                output: 1,
                total: 1_000,
            },
            context_window: Some(400_000),
            model: None,
        };
        assert!(log.append(late_usage.clone()));
        let new_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: new_turn,
        }));
        assert!(log.append(late_usage));
        let new_usage = TokenUsage {
            input: 12,
            output: 1,
            total: 13,
        };
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn: new_turn,
            usage: new_usage,
            context_window: Some(258_400),
            model: None,
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: new_turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        log.close();
        tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .unwrap()
            .unwrap();
        let messages = std::iter::from_fn(|| client_rx.try_recv().ok()).collect::<Vec<_>>();
        assert!(!messages.iter().any(|message| matches!(
            message,
            ServerMessage::Event { agent_event, .. }
                if matches!(agent_event.as_ref(), WireAgentEvent::TurnUsageUpdated { turn, .. } if *turn == old_turn)
        )));
        assert!(messages.iter().any(|message| matches!(
            message,
            ServerMessage::Event { agent_event, .. }
                if matches!(agent_event.as_ref(), WireAgentEvent::TurnUsageUpdated { turn, usage, .. } if *turn == new_turn && *usage == new_usage)
        )));
        let persisted = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.context_window, 128_000);
        assert!(persisted.model_context_windows.is_empty());
        assert_eq!(
            store
                .load_all_turns(project_id, thread_id)
                .await
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn one_long_lived_forwarder_persists_successive_native_turns() {
        let tmp = tempfile::TempDir::new().unwrap();
        let data_dir = tmp.path().to_path_buf();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());

        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub.clone(),
            store.clone(),
            ledger.clone(),
            model.clone(),
            "first",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the first intent should be admitted before native events arrive");
        let first_turn = TurnId::new();
        let second_turn = TurnId::new();
        let mut first_events = turn_events(
            thread_id,
            first_turn,
            "first",
            "one",
            TokenUsage::new(10, 1),
        );
        assert!(log.append(first_events.remove(0)));
        let rejected_diff = giskard_core::FileDiff {
            path: "src/rejected.rs".into(),
            change: giskard_core::FileChangeKind::Modified,
            old_text: Some("old".into()),
            new_text: Some("foreign".into()),
            hunks: Vec::new(),
            binary: false,
            captured: None,
        };
        let rejected_id = giskard_core::capture_structured_diff(rejected_diff.clone())
            .1
            .id;
        assert!(log.append(AgentEvent::DiffUpdated {
            thread: thread_id,
            turn: second_turn,
            diff: rejected_diff,
        }));
        for event in first_events {
            assert!(log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 1).await;
        assert!(matches!(
            runtime.captured_diff(&authority, second_turn, &rejected_id),
            crate::thread_runtime::RuntimeDiffLookup::Missing
        ));

        for event in turn_events(
            thread_id,
            second_turn,
            "second",
            "two",
            TokenUsage::new(20, 2),
        ) {
            assert!(log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

        // The bounded index carries one record per turn, after its one-line header.
        let raw_history = tokio::fs::read_to_string(
            data_dir
                .join("projects")
                .join(project_id.to_string())
                .join("threads")
                .join(thread_id.to_string())
                .join("history.jsonl"),
        )
        .await
        .unwrap();
        assert_eq!(
            raw_history
                .lines()
                .filter(|line| line.contains(r#""kind":"turn""#))
                .count(),
            2
        );

        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved.len(), 2);
        assert_eq!(saved[0].id, first_turn);
        assert_eq!(saved[0].user_input, UserInput::text("first"));
        assert_eq!(saved[1].id, second_turn);
        assert_eq!(saved[1].user_input, UserInput::text(""));
    }

    #[tokio::test]
    async fn long_lived_forwarder_uses_current_external_context_for_each_turn() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let parent_thread_id = ThreadId::new();
        let initial_model = ModelRef {
            provider: "openai".into(),
            model: "initial".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "orphan".into(),
                    harness_thread_id: "native-orphan".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Orphan,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(initial_model.clone()),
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

        let log = Arc::new(EventLog::new());
        let services = Arc::new(Services::for_test(
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
        ));
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (intent_tx, intent_rx) = mpsc::channel(crate::registry::thread::TURN_INTENT_CAPACITY);
        let coordinator = Arc::new(super::ThreadCoordinator::new_live(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: ThreadHandle::detached(thread_id, "native-orphan".into()),
                turn_steering: false,
                native_model: Some(initial_model),
            },
            super::ClassificationPhase::Orphan,
            cancel_tx,
            intent_tx,
        ));
        let authority = Arc::new(super::ThreadAuthority::new_for_test(thread_id, project_id));
        let harness: Arc<dyn AgentHarness> = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let forwarder = tokio::spawn(
            ThreadEventForwarder::new(
                services.clone(),
                authority,
                coordinator.clone(),
                Arc::downgrade(&harness),
                AgentEventStream::new(log.reader()),
                cancel_rx,
                intent_rx,
                DriverHandle::disconnected(),
            )
            .await
            .run(),
        );
        assert_eq!(log.reader_count(), 1);

        let first_turn = TurnId::new();
        for event in turn_events(
            thread_id,
            first_turn,
            "ignored",
            "first",
            TokenUsage::new(1, 1),
        ) {
            assert!(log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 1).await;

        let orphan = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        services
            .thread_metadata
            .classify_orphan(
                project_id,
                thread_id,
                orphan.revision,
                crate::thread_metadata::OrphanClassification {
                    parent_thread_id,
                    spawned_by_turn_id: first_turn,
                    title: "sub-agent".into(),
                    mode: TurnMode::Known(Mode::Plan),
                    permission_preset: PermissionPreset::AskFirst,
                },
            )
            .await
            .unwrap();
        coordinator.classify_orphan_as_subagent().await.unwrap();

        let second_turn = TurnId::new();
        for event in turn_events(
            thread_id,
            second_turn,
            "ignored",
            "second",
            TokenUsage::new(2, 2),
        ) {
            assert!(log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        assert_eq!(log.reader_count(), 1);
        log.close();
        forwarder.await.unwrap();

        let turns = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].id, first_turn);
        assert_eq!(
            turns[0].user_input,
            UserInput::text("Unclassified native turn")
        );
        assert_eq!(turns[0].mode, TurnMode::Known(Mode::Build));
        assert_eq!(turns[1].id, second_turn);
        assert_eq!(turns[1].user_input, UserInput::text("Sub-agent turn"));
        assert_eq!(turns[1].mode, TurnMode::Known(Mode::Plan));
    }

    #[tokio::test]
    async fn completed_turn_forwarder_drains_processless_command_completion() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());
        let (handle, runtime, _coordinator, authority) = spawn_forwarder_handle_with_runtime(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "first",
            None,
        );

        let turn = TurnId::new();
        let command_item = ItemId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(AgentEvent::ItemStarted {
            thread: thread_id,
            turn,
            item: ItemStart {
                id: command_item,
                harness_item_id: "long_running_command".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 600".into(),
                    cwd: "/tmp/test".into(),
                    status: Some("running".into()),
                    process_id: None,
                    started_at_ms: Some(1),
                }),
                tool: None,
            },
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: command_item,
                harness_item_id: "long_running_command".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "sleep 600".into(),
                    cwd: "/tmp/test".into(),
                    output: "still running".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: None,
                    status: Some("running".into()),
                    process_id: None,
                    duration_ms: None,
                },
                created_at: Utc::now(),
            },
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        wait_for_turn_count(&store, project_id, thread_id, 1).await;
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        let tasks = loop {
            let tasks = runtime.tasks_snapshot(&authority).1;
            if tasks.first().is_some_and(|task| task.after_turn) {
                break tasks;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "persisted command was not marked after-turn"
            );
            tokio::task::yield_now().await;
        };
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0].after_turn);
        assert!(tasks[0].process_id.is_none());

        // A newer turn may begin while a process from the persisted turn is still running. The
        // old process's terminal replacement must update running-task state without being mistaken
        // for an event belonging to the new turn.
        let next_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: next_turn,
        }));

        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: command_item,
                harness_item_id: "long_running_command".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "sleep 600".into(),
                    cwd: "/tmp/test".into(),
                    output: "done".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(0),
                    status: Some("completed".into()),
                    process_id: None,
                    duration_ms: Some(60_000),
                },
                created_at: Utc::now(),
            },
        }));

        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        while !runtime.tasks_snapshot(&authority).1.is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "old command completion was not applied while the next turn was active"
            );
            tokio::task::yield_now().await;
        }
        assert!(runtime.has_active_turn(&authority));

        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: next_turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        let turns = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].id, turn);
        assert_eq!(turns[1].id, next_turn);
        assert!(turns[1].items.is_empty());
        log.close();

        tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .expect("forwarder should exit after the event stream closes")
            .unwrap();

        assert!(runtime.tasks_snapshot(&authority).1.is_empty());
        assert!(!runtime.has_active_turn(&authority));
    }

    #[tokio::test]
    async fn synthesized_interrupted_completion_carries_live_usage() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (handle, runtime, _coordinator, authority) = spawn_forwarder_handle_with_runtime(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "incomplete",
            None,
        );

        let turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        let live_usage = TokenUsage {
            input: 120,
            output: 30,
            total: 150,
        };
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn,
            usage: live_usage,
            context_window: Some(258_400),
            model: None,
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: ItemId::new(),
                harness_item_id: "agent_partial".into(),
                payload: ItemPayload::AgentMessage {
                    text: "partial answer".into(),
                },
                created_at: Utc::now(),
            },
        }));
        assert!(log.append(AgentEvent::ItemStarted {
            thread: thread_id,
            turn,
            item: ItemStart {
                id: ItemId::new(),
                harness_item_id: "partial_command".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 600".into(),
                    cwd: "/tmp/test".into(),
                    status: Some("running".into()),
                    process_id: Some("proc_partial".into()),
                    started_at_ms: Some(1),
                }),
                tool: None,
            },
        }));
        log.close();

        tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .expect("forwarder should exit when stream closes")
            .unwrap();

        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].id, turn);
        assert!(matches!(saved[0].status.kind, TurnStatusKind::Interrupted));
        assert_eq!(saved[0].usage, live_usage);
        assert!(
            committed_by_rename(&store, project_id, thread_id, turn).await,
            "a synthesized completion finishes the live file like any other"
        );
        assert!(
            std::iter::from_fn(|| client_rx.try_recv().ok()).any(|message| matches!(
                message,
                ServerMessage::Event { agent_event, .. }
                    if matches!(
                        *agent_event,
                        WireAgentEvent::TurnCompleted { usage, .. } if usage == live_usage
                    )
            ))
        );
        assert_eq!(saved[0].items.len(), 1);
        assert!(
            runtime.live_snapshot(&authority, usize::MAX).is_none(),
            "synthetic completion should clear live state"
        );

        let tasks = runtime.tasks_snapshot(&authority).1;
        assert_eq!(tasks.len(), 1);
        assert!(tasks[0].after_turn);
    }

    #[tokio::test]
    async fn stream_end_before_native_turn_releases_admitted_intent() {
        let gate = Arc::new(Notify::new());
        let harness = Arc::new(TestIntentHarness::gated(TurnId::new(), gate));
        let (handle, intents, log, services, authority, _project_id, _thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        wait_for_call_count(&harness.start_calls, 1).await;
        log.close();

        let reason = tokio::time::timeout(tokio::time::Duration::from_secs(2), handle)
            .await
            .expect("forwarder should exit after the event stream closes")
            .unwrap();
        assert!(matches!(
            reason,
            ForwarderExitReason::StreamEndedWithoutTurn
        ));
        assert!(!services.runtime.has_active_turn(&authority));
        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::Protocol(message))
                if message == "event owner exited before the harness answered"
        ));
    }

    #[tokio::test]
    async fn persisted_turn_command_starts_do_not_recreate_running_tasks() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "target".into(),
                    harness_thread_id: "th_target".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let turn = TurnId::new();
        let item_id = ItemId::new();
        let harness_item_id = "cmd_1".to_string();
        store
            .append_turn(
                project_id,
                thread_id,
                &Turn {
                    id: turn,
                    user_input: UserInput::text("already done"),
                    items: vec![Item {
                        id: item_id,
                        harness_item_id: harness_item_id.clone(),
                        payload: ItemPayload::CommandExecution {
                            description: None,
                            command: "sleep 1".into(),
                            cwd: "/tmp/test".into(),
                            output: "done".into(),
                            output_truncated: false,
                            output_original_bytes: None,
                            output_original_lines: None,
                            exit_code: Some(0),
                            status: Some("completed".into()),
                            process_id: Some("proc_1".into()),
                            duration_ms: Some(1_000),
                        },
                        created_at: now,
                    }],
                    model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());

        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store,
            ledger,
            model,
            "next",
        );

        assert!(log.append(AgentEvent::ItemStarted {
            thread: thread_id,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id,
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 1".into(),
                    cwd: "/tmp/test".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_1".into()),
                    started_at_ms: Some(1),
                }),
                tool: None,
            },
        }));

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        assert!(
            runtime.tasks_snapshot(&authority).1.is_empty(),
            "historical starts for already-persisted turns must not create stale running tasks"
        );
    }

    #[tokio::test]
    async fn persisted_turn_terminal_command_completion_is_broadcast_without_running_task() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "target".into(),
                    harness_thread_id: "th_target".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let turn = TurnId::new();
        let item_id = ItemId::new();
        let harness_item_id = "cmd_late".to_string();
        store
            .append_turn(
                project_id,
                thread_id,
                &Turn {
                    id: turn,
                    user_input: UserInput::text("already persisted"),
                    items: vec![Item {
                        id: item_id,
                        harness_item_id: harness_item_id.clone(),
                        payload: ItemPayload::CommandExecution {
                            description: None,
                            command: "<command included NUL byte>".into(),
                            cwd: "/tmp/test".into(),
                            output: String::new(),
                            output_truncated: false,
                            output_original_bytes: None,
                            output_original_lines: None,
                            exit_code: None,
                            status: Some("in_progress".into()),
                            process_id: None,
                            duration_ms: None,
                        },
                        created_at: now,
                    }],
                    model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());

        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store,
            ledger,
            model,
            "next",
        );

        assert!(runtime.tasks_snapshot(&authority).1.is_empty());
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: item_id,
                harness_item_id,
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "<command included NUL byte>".into(),
                    cwd: "/tmp/test".into(),
                    output: "failed before spawn".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(1),
                    status: Some("failed".into()),
                    process_id: None,
                    duration_ms: Some(10),
                },
                created_at: now,
            },
        }));

        let message = tokio::time::timeout(tokio::time::Duration::from_secs(1), async {
            loop {
                if let Some(message) = client_rx.recv().await
                    && matches!(
                        &message,
                        ServerMessage::Event {
                            agent_event,
                            ..
                        } if matches!(**agent_event, WireAgentEvent::ItemCompleted { .. })
                    )
                {
                    break message;
                }
            }
        })
        .await
        .expect("late terminal command completion should be broadcast");
        let ServerMessage::Event { agent_event, .. } = message else {
            panic!("expected event");
        };
        let WireAgentEvent::ItemCompleted { item, .. } = *agent_event else {
            panic!("expected item completion");
        };
        assert_eq!(item.id, item_id);
    }

    /// A forwarder whose thread has one persisted turn, the delegating one, so every event for
    /// that turn takes the late path. The driver records the links it is sent.
    struct LateOutcomeFixture {
        _tmp: tempfile::TempDir,
        store: Arc<PersistStore>,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: TurnId,
        log: Arc<EventLog>,
        client_rx: mpsc::Receiver<ServerMessage>,
        links: mpsc::UnboundedReceiver<Link>,
        forwarder: JoinHandle<()>,
        runtime: Arc<ThreadRuntimeSupport>,
        authority: Arc<super::ThreadAuthority>,
    }

    async fn late_outcome_fixture() -> LateOutcomeFixture {
        let (tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let turn = TurnId::new();
        let now = Utc::now();
        store
            .append_turn(
                project_id,
                thread_id,
                &Turn {
                    id: turn,
                    user_input: UserInput::text("delegate in the background"),
                    items: vec![Item {
                        id: ItemId::new(),
                        harness_item_id: "msg_launched".into(),
                        payload: ItemPayload::AgentMessage {
                            text: "launched".into(),
                        },
                        created_at: now,
                    }],
                    model: TurnModel::Known(model.clone()),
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
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (driver, links) = DriverHandle::recording_links_for_test();
        let (forwarder, runtime, _coordinator, authority) = spawn_forwarder_handle_with_driver(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "next",
            None,
            driver,
        );
        // Admission reserves the runtime for the queued intent. Wait for it, so a test that later
        // replaces the runtime's authority knows the reservation cannot land after that and make
        // the stale authority current again.
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the queued intent should be admitted");
        LateOutcomeFixture {
            _tmp: tmp,
            store,
            project_id,
            thread_id,
            turn,
            log,
            client_rx,
            links,
            forwarder,
            runtime,
            authority,
        }
    }

    /// The row the Claude adapter emits when a backgrounded sub-agent ends after its delegating
    /// turn: a completed `Activity`, with no `ItemStarted` before it.
    fn late_activity(
        thread: ThreadId,
        turn: TurnId,
        harness_item_id: &str,
        subagent: Option<giskard_core::item::SubagentLink>,
    ) -> (ItemId, AgentEvent) {
        let id = ItemId::new();
        let event = AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id,
                harness_item_id: harness_item_id.into(),
                payload: ItemPayload::Activity {
                    title: "Read data.txt".into(),
                    detail: Some("completed".into()),
                    metadata: None,
                    subagent,
                },
                created_at: Utc::now(),
            },
        };
        (id, event)
    }

    fn completed_link(native: &str) -> giskard_core::item::SubagentLink {
        giskard_core::item::SubagentLink {
            harness_thread_id: native.into(),
            path: None,
            initial_prompt: None,
            action: giskard_core::item::SubagentAction::Completed,
            status: Some(giskard_core::item::SubagentStatus::Completed),
            message: None,
        }
    }

    /// The ids of every `ItemCompleted` broadcast up to and including `until`, in order.
    async fn broadcast_item_completions_until(
        client_rx: &mut mpsc::Receiver<ServerMessage>,
        until: ItemId,
    ) -> Vec<ItemId> {
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            let mut seen = Vec::new();
            loop {
                let message = client_rx.recv().await.expect("the hub stays open");
                if let ServerMessage::Event { agent_event, .. } = message
                    && let WireAgentEvent::ItemCompleted { item, .. } = *agent_event
                {
                    seen.push(item.id);
                    if item.id == until {
                        return seen;
                    }
                }
            }
        })
        .await
        .expect("the late sub-agent outcome should be broadcast")
    }

    async fn next_link(links: &mut mpsc::UnboundedReceiver<Link>) -> Link {
        tokio::time::timeout(tokio::time::Duration::from_secs(2), links.recv())
            .await
            .expect("a link should reach the driver")
            .expect("the recording driver stays open")
    }

    #[tokio::test]
    #[traced_test]
    async fn a_late_subagent_outcome_is_amended_broadcast_and_linked() {
        let mut fixture = late_outcome_fixture().await;
        let (item_id, event) = late_activity(
            fixture.thread_id,
            fixture.turn,
            "task_updated:b1",
            Some(completed_link("task:toolu_bg")),
        );
        assert!(fixture.log.append(event));

        let seen = broadcast_item_completions_until(&mut fixture.client_rx, item_id).await;
        assert_eq!(seen, vec![item_id]);
        // The amendment is written before the broadcast, so it is on disk by now.
        let amended = fixture
            .store
            .load_turn_item(fixture.project_id, fixture.thread_id, fixture.turn, item_id)
            .await
            .unwrap()
            .expect("the outcome row is amended into the delegating turn");
        assert!(matches!(
            amended.payload,
            ItemPayload::Activity {
                subagent: Some(ref link),
                ..
            } if link.action == giskard_core::item::SubagentAction::Completed
        ));
        let turns = fixture
            .store
            .load_all_turns(fixture.project_id, fixture.thread_id)
            .await
            .unwrap();
        assert_eq!(turns.len(), 1, "an amendment adds no turn");
        assert_eq!(turns[0].items.len(), 2, "the row joins the turn's items");

        let link = next_link(&mut fixture.links).await;
        assert_eq!(link.parent_thread_id, fixture.thread_id);
        assert_eq!(link.spawned_by_turn_id, fixture.turn);
        assert_eq!(link.item_id, item_id);
        assert_eq!(link.origin, "late_item_completed");
        assert_eq!(link.info.native_thread_id, "task:toolu_bg");
        assert!(link.reply.is_none());

        logs_assert(a_line_with(&[
            " INFO ",
            "action=\"amend_turn_item\"",
            "kind=\"subagent_outcome\"",
            "amended a persisted turn with a late sub-agent outcome",
        ]));
    }

    #[tokio::test]
    async fn a_late_activity_without_a_link_is_neither_amended_nor_broadcast() {
        let mut fixture = late_outcome_fixture().await;
        let (plain_id, plain) =
            late_activity(fixture.thread_id, fixture.turn, "activity:plain", None);
        let (linked_id, linked) = late_activity(
            fixture.thread_id,
            fixture.turn,
            "task_updated:b2",
            Some(completed_link("task:toolu_after")),
        );
        assert!(fixture.log.append(plain));
        assert!(fixture.log.append(linked));

        // Events are applied in order, so once the linked row is out the plain one was handled.
        let seen = broadcast_item_completions_until(&mut fixture.client_rx, linked_id).await;
        assert_eq!(
            seen,
            vec![linked_id],
            "a row without a link is not broadcast"
        );
        assert!(
            fixture
                .store
                .load_turn_item(
                    fixture.project_id,
                    fixture.thread_id,
                    fixture.turn,
                    plain_id
                )
                .await
                .unwrap()
                .is_none(),
            "a row without a link is not amended"
        );
        // Nor offered to the driver: the only link is the linked row's.
        assert_eq!(next_link(&mut fixture.links).await.item_id, linked_id);
        assert!(fixture.links.try_recv().is_err());
    }

    #[tokio::test]
    #[traced_test]
    async fn a_late_subagent_outcome_that_cannot_be_written_is_still_broadcast_and_linked() {
        let mut fixture = late_outcome_fixture().await;
        // A first outcome proves the forwarder has loaded the turn as persisted: a payload gone
        // before that load would drop the turn from what the forwarder knows to be persisted.
        let (first_id, first) = late_activity(
            fixture.thread_id,
            fixture.turn,
            "task_updated:first",
            Some(completed_link("task:toolu_first")),
        );
        assert!(fixture.log.append(first));
        broadcast_item_completions_until(&mut fixture.client_rx, first_id).await;
        next_link(&mut fixture.links).await;

        let payload = giskard_persist::layout::ThreadPaths::new(
            fixture
                .store
                .data_dir()
                .join("projects")
                .join(fixture.project_id.to_string())
                .join("threads"),
            fixture.thread_id,
            giskard_persist::ThreadLayout::Directory,
        )
        .turn_payload(fixture.turn);
        tokio::fs::remove_file(&payload).await.unwrap();

        let (item_id, event) = late_activity(
            fixture.thread_id,
            fixture.turn,
            "task_updated:second",
            Some(completed_link("task:toolu_second")),
        );
        assert!(fixture.log.append(event));
        let seen = broadcast_item_completions_until(&mut fixture.client_rx, item_id).await;
        assert_eq!(
            seen,
            vec![item_id],
            "a failed write still reaches an open browser"
        );
        let link = next_link(&mut fixture.links).await;
        assert_eq!(link.item_id, item_id);
        assert_eq!(link.origin, "late_item_completed");
        assert!(
            !payload.exists(),
            "a failed amendment does not conjure a payload"
        );

        logs_assert(a_line_with(&[
            " ERROR ",
            "action=\"amend_turn_item\"",
            "kind=\"subagent_outcome\"",
            "failed to amend a persisted turn with a late sub-agent outcome",
            "cannot amend a turn whose payload is missing",
        ]));
    }

    #[tokio::test]
    async fn a_stale_forwarder_neither_amends_nor_broadcasts_a_late_subagent_outcome() {
        let mut fixture = late_outcome_fixture().await;
        // A first outcome proves the forwarder has loaded the turn as persisted.
        let (first_id, first) = late_activity(
            fixture.thread_id,
            fixture.turn,
            "task_updated:first",
            Some(completed_link("task:toolu_first")),
        );
        assert!(fixture.log.append(first));
        broadcast_item_completions_until(&mut fixture.client_rx, first_id).await;
        next_link(&mut fixture.links).await;

        // Another owner took the thread's runtime: this forwarder's authority is no longer current.
        fixture
            .runtime
            .forget_threads(std::slice::from_ref(&fixture.authority));
        let (item_id, event) = late_activity(
            fixture.thread_id,
            fixture.turn,
            "task_updated:stale",
            Some(completed_link("task:toolu_stale")),
        );
        assert!(fixture.log.append(event));
        tokio::time::timeout(tokio::time::Duration::from_secs(2), &mut fixture.forwarder)
            .await
            .expect("a stale forwarder exits")
            .unwrap();

        assert!(
            fixture
                .store
                .load_turn_item(fixture.project_id, fixture.thread_id, fixture.turn, item_id)
                .await
                .unwrap()
                .is_none(),
            "a stale forwarder does not amend the store"
        );
        while let Ok(message) = fixture.client_rx.try_recv() {
            if let ServerMessage::Event { agent_event, .. } = message
                && let WireAgentEvent::ItemCompleted { item, .. } = *agent_event
            {
                assert_ne!(item.id, item_id, "a stale forwarder does not broadcast");
            }
        }
        assert!(
            fixture.links.try_recv().is_err(),
            "a stale forwarder sends no link"
        );
    }

    #[tokio::test]
    async fn live_turn_forwarder_ignores_events_for_other_threads() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let other_thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "target".into(),
                    harness_thread_id: "th_target".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);

        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "target",
        );
        let foreign_turn = TurnId::new();
        for event in turn_events(
            other_thread_id,
            foreign_turn,
            "foreign",
            "wrong",
            TokenUsage::new(99, 1),
        ) {
            assert!(log.append(event));
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert!(
            saved.is_empty(),
            "events for another thread must not be persisted into the target thread"
        );
        assert!(
            runtime.live_snapshot(&authority, usize::MAX).is_none(),
            "events for another thread must not create a live snapshot"
        );
        assert!(
            matches!(
                client_rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "events for another thread must not be broadcast to target-thread subscribers"
        );
    }

    #[tokio::test]
    async fn live_turn_forwarder_rejects_foreign_side_effect_events() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let other_thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "target".into(),
                    harness_thread_id: "th_target".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);

        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "target",
        );

        let foreign_turn = TurnId::new();
        let foreign_item = ItemId::new();
        let approval_id = ApprovalId("foreign_approval".into());
        let server_request_id = ServerRequestId("foreign_request".into());
        let foreign_events = vec![
            AgentEvent::Notice {
                thread: other_thread_id,
                turn: None,
                message: "wrong thread notice".into(),
            },
            AgentEvent::Error {
                thread: other_thread_id,
                turn: None,
                error: HarnessError::Protocol("wrong thread error".into()),
            },
            AgentEvent::ApprovalRequested {
                thread: other_thread_id,
                turn: foreign_turn,
                request: ApprovalRequest {
                    id: approval_id.clone(),
                    kind: ApprovalKind::CommandExecution {
                        command: "sleep 60".into(),
                        cwd: "/tmp/test".into(),
                    },
                    reason: Some("wrong thread approval".into()),
                    metadata: Vec::new(),
                    available: vec![ApprovalDecision::Accept, ApprovalDecision::Cancel],
                },
            },
            AgentEvent::ServerRequestReceived {
                thread: other_thread_id,
                turn: Some(foreign_turn),
                request: ServerRequest {
                    id: server_request_id.clone(),
                    method: "tool/request_user_input".into(),
                    params: serde_json::json!({"message": "wrong thread request"}),
                    received_at: Utc::now(),
                },
            },
            AgentEvent::ItemStarted {
                thread: other_thread_id,
                turn: foreign_turn,
                item: ItemStart {
                    id: foreign_item,
                    harness_item_id: "foreign_command".into(),
                    kind: ItemKind::CommandExecution,
                    command: Some(CommandExecutionStart {
                        description: None,
                        command: "sleep 60".into(),
                        cwd: "/tmp/test".into(),
                        status: Some("running".into()),
                        process_id: Some("foreign_process".into()),
                        started_at_ms: Some(1),
                    }),
                    tool: None,
                },
            },
        ];

        for event in foreign_events {
            assert!(log.append(event));
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        assert!(
            store
                .load_all_turns(project_id, thread_id)
                .await
                .unwrap()
                .is_empty(),
            "foreign events must not be persisted into the target thread"
        );
        assert!(
            runtime.live_snapshot(&authority, usize::MAX).is_none(),
            "foreign events must not create target-thread live state"
        );
        assert!(
            runtime.tasks_snapshot(&authority).1.is_empty(),
            "foreign running commands must not appear in the target-thread task list"
        );
        assert!(
            matches!(
                client_rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "foreign notices/errors must not be broadcast to target-thread subscribers"
        );
    }

    #[tokio::test]
    async fn forwarder_broadcasts_turnless_server_request_before_turn_start() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "target".into(),
                    harness_thread_id: "th_target".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);

        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "target",
        );

        let request_id = ServerRequestId("turnless_request".into());
        assert!(log.append(AgentEvent::ServerRequestReceived {
            thread: thread_id,
            turn: None,
            request: ServerRequest {
                id: request_id.clone(),
                method: "mcpServer/elicitation/request".into(),
                params: serde_json::json!({
                    "message": "Allow cf-mcp to run tool \"wiki_search\"?"
                }),
                received_at: Utc::now(),
            },
        }));

        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            loop {
                match client_rx
                    .recv()
                    .await
                    .expect("subscriber should remain connected")
                {
                    ServerMessage::Event { agent_event, .. } => match *agent_event {
                        WireAgentEvent::ServerRequestReceived { turn, request, .. } => {
                            assert!(turn.is_none());
                            assert_eq!(request.id, request_id);
                            assert_eq!(request.method, "mcpServer/elicitation/request");
                            break;
                        }
                        other => panic!("expected turnless server request event, got {other:?}"),
                    },
                    ServerMessage::RequestState(_) => {}
                    other => panic!("expected turnless server request event, got {other:?}"),
                }
            }
        })
        .await
        .expect("normal forwarder should broadcast the turnless request");

        assert!(
            store
                .load_all_turns(project_id, thread_id)
                .await
                .unwrap()
                .is_empty(),
            "turnless request alone must not persist a turn"
        );
        assert!(
            runtime.live_snapshot(&authority, usize::MAX).is_none(),
            "turnless request alone must not create target-thread live turn state"
        );
    }

    #[tokio::test]
    async fn forwarder_applied_harness_resolution_does_not_break_a_pending_claim() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub.clone(),
            store,
            ledger,
            model,
            "request claim",
        );
        let turn = TurnId::new();
        let request_id = ServerRequestId("q".into());
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(AgentEvent::ServerRequestReceived {
            thread: thread_id,
            turn: Some(turn),
            request: ServerRequest {
                id: request_id.clone(),
                method: "tool/request_user_input".into(),
                params: serde_json::json!({"message": "Choose"}),
                received_at: Utc::now(),
            },
        }));

        let pending = tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            loop {
                if let Some(ServerMessage::RequestState(state)) = client_rx.recv().await
                    && state.request_id == request_id.0
                {
                    break state;
                }
            }
        })
        .await
        .expect("forwarder should publish the pending request");
        assert_eq!(pending.revision, 1);
        assert!(matches!(pending.status, WireRequestStatus::Pending));

        let (claim, responding) = runtime
            .claim_request(&authority, RuntimeRequestId::Server(request_id.clone()))
            .unwrap();
        assert_eq!(responding.request_state.revision, 2);
        assert!(matches!(
            responding.request_state.status,
            WireRequestStatus::Responding
        ));
        hub.publish(thread_id, Outbound::RuntimeEffects(responding.into()))
            .await;

        assert!(log.append(AgentEvent::ServerRequestResolved {
            thread: thread_id,
            turn: Some(turn),
            request_id: request_id.clone(),
        }));
        assert!(log.append(AgentEvent::Notice {
            thread: thread_id,
            turn: Some(turn),
            message: "fence-13".into(),
        }));

        let request_states = tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            let mut request_states = Vec::new();
            loop {
                match client_rx
                    .recv()
                    .await
                    .expect("subscriber should remain connected")
                {
                    ServerMessage::RequestState(state) => request_states.push(state),
                    ServerMessage::Event { agent_event, .. }
                        if matches!(
                            *agent_event,
                            WireAgentEvent::Notice { ref message, .. }
                                if message == "fence-13"
                        ) =>
                    {
                        break request_states;
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("forwarder should apply the resolution before the notice fence");
        assert_eq!(request_states.len(), 1);
        assert_eq!(request_states[0].revision, 2);
        assert!(matches!(
            request_states[0].status,
            WireRequestStatus::Responding
        ));

        let committed = claim
            .commit(RequestResolution::Server(ServerRequestResponse::result(
                serde_json::json!({"answer": 1}),
            )))
            .unwrap();
        assert_eq!(committed.request_state.revision, 3);
        assert!(matches!(
            committed.request_state.status,
            WireRequestStatus::Resolved { .. }
        ));
        assert!(matches!(
            client_rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn forwarder_publishes_harness_resolution_for_an_unclaimed_request() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (_runtime, _authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store,
            ledger,
            model,
            "unclaimed request",
        );
        let turn = TurnId::new();
        let request_id = ServerRequestId("q".into());
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(AgentEvent::ServerRequestReceived {
            thread: thread_id,
            turn: Some(turn),
            request: ServerRequest {
                id: request_id.clone(),
                method: "tool/request_user_input".into(),
                params: serde_json::json!({"message": "Choose"}),
                received_at: Utc::now(),
            },
        }));
        assert!(log.append(AgentEvent::ServerRequestResolved {
            thread: thread_id,
            turn: Some(turn),
            request_id: request_id.clone(),
        }));

        let states = tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            let mut states = Vec::new();
            loop {
                if let Some(ServerMessage::RequestState(state)) = client_rx.recv().await
                    && state.request_id == request_id.0
                {
                    let resolved = matches!(state.status, WireRequestStatus::Resolved { .. });
                    states.push(state);
                    if resolved {
                        break states;
                    }
                }
            }
        })
        .await
        .expect("forwarder should publish the harness resolution");
        assert_eq!(states.len(), 2);
        assert_eq!(states[0].revision, 1);
        assert!(matches!(states[0].status, WireRequestStatus::Pending));
        assert_eq!(states[1].revision, 2);
        assert!(matches!(
            states[1].status,
            WireRequestStatus::Resolved { .. }
        ));
    }

    #[tokio::test]
    async fn forwarder_deduplicates_notices_per_turn_and_resets_between_turns() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());

        spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store,
            ledger,
            model,
            "compact",
        );

        let turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        for _ in 0..2 {
            assert!(log.append(AgentEvent::Notice {
                thread: thread_id,
                turn: Some(turn),
                message: "Heads up: Long threads and multiple compactions can cause drift.".into(),
            }));
        }
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        let mut notice_count = 0;
        let mut completed = false;
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline && !completed {
            match tokio::time::timeout(tokio::time::Duration::from_secs(1), client_rx.recv()).await
            {
                Ok(Some(ServerMessage::Event { agent_event, .. })) => match *agent_event {
                    WireAgentEvent::Notice { .. } => notice_count += 1,
                    WireAgentEvent::TurnCompleted { .. } => completed = true,
                    _ => {}
                },
                Ok(Some(_)) => {}
                _ => {}
            }
        }

        assert!(completed, "turn should complete");
        assert_eq!(notice_count, 1);

        let next_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: next_turn,
        }));
        assert!(log.append(AgentEvent::Notice {
            thread: thread_id,
            turn: Some(next_turn),
            message: "Heads up: Long threads and multiple compactions can cause drift.".into(),
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: next_turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        let mut second_notice_count = 0;
        loop {
            if let ServerMessage::Event { agent_event, .. } =
                tokio::time::timeout(tokio::time::Duration::from_secs(5), client_rx.recv())
                    .await
                    .expect("second turn events should arrive")
                    .expect("subscriber should remain connected")
            {
                match *agent_event {
                    WireAgentEvent::Notice { .. } => second_notice_count += 1,
                    WireAgentEvent::TurnCompleted { turn, .. } if turn == next_turn => break,
                    _ => {}
                }
            }
        }
        assert_eq!(second_notice_count, 1);
    }

    #[tokio::test]
    async fn forwarder_gap_recovers_but_truncates_the_interrupted_native_turn() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "lag test".into(),
                    harness_thread_id: "th-lag".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::with_limit(2));
        let stream = AgentEventStream::new(log.reader());
        for sequence in 0..3 {
            assert!(log.append(AgentEvent::Notice {
                thread: thread_id,
                turn: None,
                message: format!("queued notice {sequence}"),
            }));
        }
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let (forwarder, runtime, _coordinator, _authority) = spawn_forwarder_handle_with_runtime(
            thread_id,
            project_id,
            stream,
            hub,
            store.clone(),
            ledger,
            model,
            "lag test",
            None,
        );
        drop(forwarder);

        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if matches!(
                    client_rx.recv().await,
                    Some(ServerMessage::Event { agent_event, .. })
                        if matches!(*agent_event, WireAgentEvent::Notice { .. })
                ) {
                    break;
                }
            }
        })
        .await
        .expect("the forwarder should continue after reporting lag");

        let turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if store
                    .load_all_turns(project_id, thread_id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|saved| saved.id == turn)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a turn after lag should be persisted normally");

        let lagged_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: lagged_turn,
        }));
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if runtime.current_overview().threads.iter().any(|summary| {
                    summary.thread_id == thread_id
                        && matches!(summary.turn_state, giskard_proto::RuntimeTurnState::Active { turn_id: Some(id) } if id == lagged_turn)
                }) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the native turn should become active before forcing lag");

        for sequence in 0..3 {
            assert!(log.append(AgentEvent::Notice {
                thread: thread_id,
                turn: Some(lagged_turn),
                message: format!("lagging active turn {sequence}"),
            }));
        }
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if store
                    .load_all_turns(project_id, thread_id)
                    .await
                    .unwrap()
                    .iter()
                    .any(|saved| {
                        saved.id == lagged_turn && saved.status.kind == TurnStatusKind::Interrupted
                    })
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("lag should persist the active native turn as interrupted");

        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: lagged_turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        assert!(log.append(AgentEvent::Notice {
            thread: thread_id,
            turn: None,
            message: "completion fence after lag".into(),
        }));
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if matches!(
                    client_rx.recv().await,
                    Some(ServerMessage::Event { agent_event, .. })
                        if matches!(&*agent_event, WireAgentEvent::Notice { message, .. } if message == "completion fence after lag")
                ) {
                    break;
                }
            }
        })
        .await
        .expect("the owner should consume the real completion after lag");
        let following_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: following_turn,
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: following_turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                let turns = store.load_all_turns(project_id, thread_id).await.unwrap();
                if turns.iter().any(|saved| saved.id == following_turn) {
                    let lagged = turns.iter().find(|saved| saved.id == lagged_turn).unwrap();
                    assert_eq!(lagged.status.kind, TurnStatusKind::Interrupted);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the real completion is ignored and later native turns still proceed");
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_forwarder(
        thread_id: ThreadId,
        project_id: ProjectId,
        stream: AgentEventStream,
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: ledger::LedgerHandle,
        model: ModelRef,
        user_input: &str,
    ) -> (Arc<ThreadRuntimeSupport>, Arc<super::ThreadAuthority>) {
        let (handle, runtime, _coordinator, authority) = spawn_forwarder_handle_with_runtime(
            thread_id, project_id, stream, hub, store, ledger, model, user_input, None,
        );
        std::mem::drop(handle);
        (runtime, authority)
    }

    async fn usage_forwarder_fixture() -> (
        tempfile::TempDir,
        Arc<PersistStore>,
        ProjectId,
        ThreadId,
        ModelRef,
    ) {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "usage".into(),
                    harness_thread_id: "usage-native".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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
        (tmp, store, project_id, thread_id, model)
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_forwarder_handle(
        thread_id: ThreadId,
        project_id: ProjectId,
        stream: AgentEventStream,
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: ledger::LedgerHandle,
        model: ModelRef,
        user_input: &str,
    ) -> JoinHandle<()> {
        spawn_forwarder_handle_with_runtime(
            thread_id, project_id, stream, hub, store, ledger, model, user_input, None,
        )
        .0
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_forwarder_handle_with_runtime(
        thread_id: ThreadId,
        project_id: ProjectId,
        stream: AgentEventStream,
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: ledger::LedgerHandle,
        model: ModelRef,
        user_input: &str,
        harness_turn_id: Option<TurnId>,
    ) -> (
        JoinHandle<()>,
        Arc<ThreadRuntimeSupport>,
        Arc<super::ThreadCoordinator>,
        Arc<super::ThreadAuthority>,
    ) {
        spawn_forwarder_handle_with_driver(
            thread_id,
            project_id,
            stream,
            hub,
            store,
            ledger,
            model,
            user_input,
            harness_turn_id,
            DriverHandle::disconnected(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_forwarder_handle_with_driver(
        thread_id: ThreadId,
        project_id: ProjectId,
        stream: AgentEventStream,
        hub: Arc<Hub>,
        store: Arc<PersistStore>,
        ledger: ledger::LedgerHandle,
        model: ModelRef,
        user_input: &str,
        harness_turn_id: Option<TurnId>,
        driver: DriverHandle,
    ) -> (
        JoinHandle<()>,
        Arc<ThreadRuntimeSupport>,
        Arc<super::ThreadCoordinator>,
        Arc<super::ThreadAuthority>,
    ) {
        let ctx = TurnContext {
            user_input: UserInput::text(user_input),
            model: TurnModel::Known(model.clone()),
            mode: TurnMode::Known(Mode::Build),
            kind: TurnContextKind::User,
        };
        let services = Services::for_test(hub, store, ledger);
        let services = Arc::new(services);
        let runtime = services.runtime.clone();
        let native_handle = ThreadHandle::detached(thread_id, format!("native-{thread_id}"));
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (intent_tx, intent_rx) = mpsc::channel(crate::registry::thread::TURN_INTENT_CAPACITY);
        let coordinator = Arc::new(super::ThreadCoordinator::new_live(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: native_handle.clone(),
                turn_steering: false,
                native_model: Some(model),
            },
            super::ClassificationPhase::Primary,
            cancel_tx,
            intent_tx.clone(),
        ));
        let authority = Arc::new(super::ThreadAuthority::new_for_test(thread_id, project_id));
        let coordinator_for_task = coordinator.clone();
        let task_authority = authority.clone();
        let harness: Arc<dyn AgentHarness> = Arc::new(TestIntentHarness::accepting(
            harness_turn_id.unwrap_or_default(),
        ));
        let weak_harness = Arc::downgrade(&harness);
        // Instrumented so a `#[traced_test]` sees the forwarder's lines as its own.
        let handle = tokio::spawn(
            async move {
                let (reply, _response) = oneshot::channel();
                intent_tx
                    .send(TurnIntent::StartTurn {
                        input: ctx.user_input.clone(),
                        overrides: giskard_core::turn::TurnOverrides {
                            model: None,
                            mode: Mode::Build,
                            permission_preset: PermissionPreset::AskFirst,
                        },
                        context: ctx.clone(),
                        reply,
                    })
                    .await
                    .unwrap();
                ThreadEventForwarder::new(
                    services,
                    task_authority,
                    coordinator_for_task,
                    weak_harness,
                    stream,
                    cancel_rx,
                    intent_rx,
                    driver,
                )
                .await
                .run()
                .await;
                drop(harness);
            }
            .in_current_span(),
        );
        (handle, runtime, coordinator, authority)
    }

    /// Drive an owner over a promptless externally started turn, the way a provider-owned thread
    /// arrives: no admitted intent, so the turn is labelled from the coordinator's classification
    /// alone.
    async fn persist_external_turn_input(classification: super::ClassificationPhase) -> UserInput {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let turn = TurnId::new();
        let ledger = ledger::spawn(store.clone());
        let services = Arc::new(Services::for_test(
            Arc::new(Hub::new()),
            store.clone(),
            ledger,
        ));
        let native_handle = ThreadHandle::detached(thread_id, format!("native-{thread_id}"));
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (intent_tx, intent_rx) = mpsc::channel(crate::registry::thread::TURN_INTENT_CAPACITY);
        let coordinator = Arc::new(super::ThreadCoordinator::new_live(
            super::LoadedThreadBinding {
                project_id,
                harness: "codex".into(),
                handle: native_handle,
                turn_steering: false,
                native_model: Some(ModelRef {
                    provider: "openai".into(),
                    model: "test".into(),
                    reasoning_effort: None,
                }),
            },
            classification,
            cancel_tx,
            intent_tx,
        ));
        let authority = Arc::new(super::ThreadAuthority::new_for_test(thread_id, project_id));
        let log = Arc::new(EventLog::new());
        let harness: Arc<dyn AgentHarness> = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let weak_harness = Arc::downgrade(&harness);
        let forwarder = tokio::spawn(
            ThreadEventForwarder::new(
                services,
                authority,
                coordinator,
                weak_harness,
                AgentEventStream::new(log.reader()),
                cancel_rx,
                intent_rx,
                DriverHandle::disconnected(),
            )
            .await
            .run(),
        );
        for event in turn_events(
            thread_id,
            turn,
            "ignored",
            "external output",
            TokenUsage::new(1, 1),
        ) {
            assert!(log.append(event));
        }
        log.close();
        forwarder.await.unwrap();
        drop(harness);

        let turns = store.load_all_turns(project_id, thread_id).await.unwrap();
        turns
            .into_iter()
            .find(|saved| saved.id == turn)
            .expect("the external turn should be persisted")
            .user_input
    }

    #[tokio::test]
    async fn an_unclassified_native_turn_does_not_claim_to_be_a_sub_agent() {
        let subagent = persist_external_turn_input(super::ClassificationPhase::Subagent).await;
        assert_eq!(subagent.as_text().unwrap(), "Sub-agent turn");
        let orphan = persist_external_turn_input(super::ClassificationPhase::Orphan).await;
        assert_eq!(orphan.as_text().unwrap(), "Unclassified native turn");
    }

    fn turn_events(
        thread: ThreadId,
        turn: TurnId,
        input: &str,
        output: &str,
        usage: TokenUsage,
    ) -> Vec<AgentEvent> {
        let now = Utc::now();
        vec![
            AgentEvent::TurnStarted { thread, turn },
            AgentEvent::ItemCompleted {
                thread,
                turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: format!("user_{input}"),
                    payload: ItemPayload::UserMessage {
                        text: input.into(),
                        input_id: None,
                        failure: None,
                    },
                    created_at: now,
                },
            },
            AgentEvent::ItemCompleted {
                thread,
                turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: format!("agent_{output}"),
                    payload: ItemPayload::AgentMessage {
                        text: output.into(),
                    },
                    created_at: now,
                },
            },
            AgentEvent::TurnCompleted {
                thread,
                turn,
                usage,
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
            },
        ]
    }

    #[tokio::test]
    async fn forwarder_upserts_items_and_drops_conflicting_native_identity() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let first_turn = TurnId::new();
        let reused_harness = "agent_reply".to_string();
        let first_item_id = ItemId::new();
        let second_item_id = ItemId::new();
        let conflicting_item_id = ItemId::new();

        store
            .append_turn(
                project_id,
                thread_id,
                &Turn {
                    id: first_turn,
                    user_input: UserInput::text("first"),
                    items: vec![Item {
                        id: first_item_id,
                        harness_item_id: reused_harness.clone(),
                        payload: ItemPayload::AgentMessage {
                            text: "first answer".into(),
                        },
                        created_at: now,
                    }],
                    model: TurnModel::Known(model.clone()),
                    mode: TurnMode::Known(Mode::Build),
                    status: TurnStatus {
                        kind: TurnStatusKind::Completed,
                        message: None,
                    },
                    usage: TokenUsage::new(1, 1),
                    diffs: vec![],
                    started_at: now,
                    completed_at: Some(now),
                    skipped_records: 0,
                },
            )
            .await
            .unwrap();

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(64);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());

        spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "second",
        );

        let second_turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: second_turn,
        }));
        // Two ItemCompleted events for the same harness id within the new turn: this should
        // upsert to a single persisted item carrying the latest payload, while the earlier
        // persisted turn keeps its own distinct item.
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn: second_turn,
            item: Item {
                id: second_item_id,
                harness_item_id: reused_harness.clone(),
                payload: ItemPayload::AgentMessage {
                    text: "first version in second turn".into(),
                },
                created_at: now,
            },
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn: second_turn,
            item: Item {
                id: second_item_id,
                harness_item_id: reused_harness.clone(),
                payload: ItemPayload::AgentMessage {
                    text: "second version in second turn".into(),
                },
                created_at: now,
            },
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn: second_turn,
            item: Item {
                id: conflicting_item_id,
                harness_item_id: reused_harness.clone(),
                payload: ItemPayload::AgentMessage {
                    text: "conflicting identity".into(),
                },
                created_at: now,
            },
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: second_turn,
            usage: TokenUsage::new(2, 2),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved.len(), 2);
        assert_eq!(saved[0].id, first_turn);
        assert_eq!(saved[1].id, second_turn);
        assert_eq!(saved[0].items.len(), 1);
        assert_eq!(
            saved[1].items.len(),
            1,
            "repeated harness id in same turn should upsert to one item"
        );
        assert_eq!(saved[1].items[0].id, second_item_id);
        assert!(
            matches!(
                &saved[1].items[0].payload,
                ItemPayload::AgentMessage { text } if text == "second version in second turn"
            ),
            "upsert should keep the latest occurrence within the turn"
        );
        assert!(
            saved[0].items[0].id == first_item_id,
            "earlier turn item must remain untouched"
        );
        while let Ok(message) = client_rx.try_recv() {
            if let ServerMessage::Event { agent_event, .. } = message
                && let WireAgentEvent::ItemCompleted { item, .. } = *agent_event
            {
                assert_ne!(
                    item.id, conflicting_item_id,
                    "conflicting native identity must not be broadcast"
                );
            }
        }
    }

    #[tokio::test]
    async fn forwarder_forwards_item_started_and_delta_for_harness_id_reused_across_turns() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let first_turn = TurnId::new();
        let reused_harness = "agent_stream".to_string();
        let first_item_id = ItemId::new();

        store
            .append_turn(
                project_id,
                thread_id,
                &Turn {
                    id: first_turn,
                    user_input: UserInput::text("first"),
                    items: vec![Item {
                        id: first_item_id,
                        harness_item_id: reused_harness.clone(),
                        payload: ItemPayload::AgentMessage {
                            text: "first answer".into(),
                        },
                        created_at: now,
                    }],
                    model: TurnModel::Known(model.clone()),
                    mode: TurnMode::Known(Mode::Build),
                    status: TurnStatus {
                        kind: TurnStatusKind::Completed,
                        message: None,
                    },
                    usage: TokenUsage::new(1, 1),
                    diffs: vec![],
                    started_at: now,
                    completed_at: Some(now),
                    skipped_records: 0,
                },
            )
            .await
            .unwrap();

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(64);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());

        spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "second",
        );

        let second_turn = TurnId::new();
        let second_item_id = ItemId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: second_turn,
        }));
        assert!(log.append(AgentEvent::ItemStarted {
            thread: thread_id,
            turn: second_turn,
            item: ItemStart {
                id: second_item_id,
                harness_item_id: reused_harness.clone(),
                kind: ItemKind::AgentMessage,
                command: None,
                tool: None,
            },
        }));
        assert!(log.append(AgentEvent::ItemDelta {
            thread: thread_id,
            turn: second_turn,
            item_id: second_item_id,
            delta: giskard_core::item::ItemDelta::Text {
                text: "streaming".into(),
            },
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn: second_turn,
            item: Item {
                id: second_item_id,
                harness_item_id: reused_harness.clone(),
                payload: ItemPayload::AgentMessage {
                    text: "second answer".into(),
                },
                created_at: now,
            },
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn: second_turn,
            usage: TokenUsage::new(2, 2),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        wait_for_turn_count(&store, project_id, thread_id, 2).await;

        // Collect broadcast events for the new turn and ensure the reused harness id did not
        // cause ItemStarted/ItemDelta/ItemCompleted to be suppressed.
        let mut saw_started = false;
        let mut saw_delta = false;
        let mut saw_completed = false;
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(ServerMessage::Event { agent_event, .. })) =
                tokio::time::timeout(tokio::time::Duration::from_millis(100), client_rx.recv())
                    .await
            {
                match *agent_event {
                    WireAgentEvent::ItemStarted { item, .. }
                        if item.harness_item_id == reused_harness =>
                    {
                        saw_started = true;
                    }
                    WireAgentEvent::ItemDelta { item_id, .. } if item_id == second_item_id => {
                        saw_delta = true;
                    }
                    WireAgentEvent::ItemCompleted { item, .. }
                        if item.harness_item_id == reused_harness =>
                    {
                        saw_completed = true;
                    }
                    _ => {}
                }
            }
        }

        assert!(
            saw_started,
            "ItemStarted for reused harness id must be forwarded"
        );
        assert!(
            saw_delta,
            "ItemDelta for reused harness id must be forwarded"
        );
        assert!(
            saw_completed,
            "ItemCompleted for reused harness id must be forwarded"
        );

        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved[1].items.len(), 1);
        assert_eq!(saved[1].items[0].id, second_item_id);
        assert!(
            saved[0].items[0].id == first_item_id,
            "earlier turn item must remain untouched"
        );
    }

    #[tokio::test]
    async fn forwarder_upserts_item_deltas_for_repeated_item_id_within_turn() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "t".into(),
                    harness_thread_id: "th".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(64);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());

        spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger,
            model,
            "delta-upsert",
        );

        let turn = TurnId::new();
        let item_id = ItemId::new();
        let harness = "agent_text";
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(AgentEvent::ItemStarted {
            thread: thread_id,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: harness.into(),
                kind: ItemKind::AgentMessage,
                command: None,
                tool: None,
            },
        }));
        assert!(log.append(AgentEvent::ItemDelta {
            thread: thread_id,
            turn,
            item_id,
            delta: giskard_core::item::ItemDelta::Text {
                text: "first".into(),
            },
        }));
        assert!(log.append(AgentEvent::ItemDelta {
            thread: thread_id,
            turn,
            item_id,
            delta: giskard_core::item::ItemDelta::Text {
                text: " second".into(),
            },
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: item_id,
                harness_item_id: harness.into(),
                payload: ItemPayload::AgentMessage {
                    text: "final".into(),
                },
                created_at: now,
            },
        }));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage: TokenUsage::new(3, 3),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        wait_for_turn_count(&store, project_id, thread_id, 1).await;

        // Collect broadcast events before querying persistence; the live buffer may already have
        // been cleared by the time the persisted turn is visible.
        let mut delta_texts = Vec::new();
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if let Ok(Some(ServerMessage::Event { agent_event, .. })) =
                tokio::time::timeout(tokio::time::Duration::from_millis(100), client_rx.recv())
                    .await
                && let WireAgentEvent::ItemDelta {
                    delta: giskard_proto::ItemDelta::Text { text },
                    ..
                } = *agent_event
            {
                delta_texts.push(text);
            }
        }
        assert_eq!(
            delta_texts.len(),
            2,
            "both deltas for the same item id must be forwarded"
        );
        assert_eq!(delta_texts.concat(), "first second");

        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].items.len(), 1);
        assert_eq!(saved[0].items[0].id, item_id);
    }

    /// A forwarder detached in the middle of a turn does not commit it, and a replacement does
    /// not pick it up again: the turn is saved as interrupted with what the first one recorded,
    /// and what the harness sends for it afterwards is dropped, which the log says.
    #[tokio::test]
    #[traced_test]
    async fn a_turn_its_forwarder_was_detached_from_is_saved_as_interrupted() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(tmp.path().to_path_buf()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        store
            .create_project(project_id, "proj", "/tmp/test", "codex")
            .await
            .unwrap();
        let now = Utc::now();
        store
            .save_thread(
                project_id,
                &ThreadFile {
                    revision: 0,
                    version: 1,
                    id: thread_id,
                    project_id,
                    title: "gap test".into(),
                    harness_thread_id: "th-gap".into(),
                    harness: "codex".into(),
                    parent_thread_id: None,
                    spawned_by_turn_id: None,
                    kind: giskard_core::ThreadKind::Primary,
                    mode: TurnMode::Known(Mode::Build),
                    current_model: TurnModel::Known(model.clone()),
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

        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(64);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let ledger = ledger::spawn(store.clone());
        let turn = TurnId::new();
        let (first_forwarder, _runtime, coordinator, _authority) =
            spawn_forwarder_handle_with_runtime(
                thread_id,
                project_id,
                AgentEventStream::new(log.reader()),
                hub.clone(),
                store.clone(),
                ledger.clone(),
                model.clone(),
                "first",
                Some(turn),
            );

        let completed_item = |harness_item_id: &str| AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: ItemId::new(),
                harness_item_id: harness_item_id.to_owned(),
                payload: ItemPayload::AgentMessage {
                    text: harness_item_id.to_owned(),
                },
                created_at: Utc::now(),
            },
        };
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(completed_item("before")));
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if matches!(
                    client_rx.recv().await,
                    Some(ServerMessage::Event { agent_event, .. })
                        if matches!(&*agent_event, WireAgentEvent::ItemCompleted { item, .. }
                            if item.harness_item_id == "before")
                ) {
                    break;
                }
            }
        })
        .await
        .expect("the first forwarder should consume the item before the gap");

        let (reply, response) = tokio::sync::oneshot::channel();
        let _ = coordinator.request_detach(reply).await;
        first_forwarder.await.unwrap();
        let outcome = coordinator
            .owner_exited(ForwarderExitReason::Detached)
            .await;
        if let super::thread::OwnerExitOutcome::Detached(waiters) = outcome {
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
        response.await.unwrap();

        // The detached forwarder let go of the turn's live file: with no writer the turn reads
        // as interrupted at once, holding what was recorded, and nothing has been committed yet.
        let live = live_turn_path(&store, project_id, thread_id);
        assert!(live.exists());
        let shown = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].id, turn);
        assert_eq!(shown[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(shown[0].items.len(), 1);
        assert_eq!(shown[0].items[0].harness_item_id, "before");
        assert!(
            store
                .load_turn_records(project_id, thread_id)
                .await
                .unwrap()
                .len()
                == 1
        );

        // The harness kept going. A replacement forwarder receives what was sent meanwhile, since
        // the log retains it, but the turn is one it already knows as saved: those events are
        // late ones for a persisted turn, never a second attach of it.
        assert!(log.append(completed_item("during-gap")));
        let (_second_forwarder, second_runtime, _coordinator, second_authority) =
            spawn_forwarder_handle_with_runtime(
                thread_id,
                project_id,
                AgentEventStream::new(log.reader()),
                hub,
                store.clone(),
                ledger,
                model,
                "second",
                None,
            );
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        // The replacement commits the interrupted turn as it starts. A real turn then follows on
        // the same stream, and once it is saved the replacement has handled everything before it.
        // Its events are sent only once the replacement's own prompt is admitted: the forwarder
        // reads its stream before its prompts, so a turn arriving first would be an external one.
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            while !second_runtime.has_active_turn(&second_authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the replacement admits its prompt");
        let next = TurnId::new();
        for event in turn_events(thread_id, next, "second", "done", TokenUsage::new(1, 1)) {
            assert!(log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            while live.exists() {
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both turns are committed");

        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved.len(), 2);
        assert_eq!(saved[0].id, turn);
        assert_eq!(saved[0].status.kind, TurnStatusKind::Interrupted);
        let item_ids: Vec<&str> = saved[0]
            .items
            .iter()
            .map(|item| item.harness_item_id.as_str())
            .collect();
        assert_eq!(item_ids, vec!["before"]);

        // What picking the turn up again would have left: the admitted prompt spent on it, a
        // second index record for it, and its second live file set aside beside the first payload.
        assert_eq!(saved[1].id, next);
        assert_eq!(
            saved[1].user_input,
            UserInput::text("second"),
            "the admitted prompt went to the real turn"
        );
        let index = tokio::fs::read_to_string(live.with_file_name("history.jsonl"))
            .await
            .unwrap();
        assert_eq!(
            index
                .lines()
                .filter(|line| line.contains(&turn.to_string()))
                .count(),
            1
        );
        let set_aside = std::fs::read_dir(live.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("live.jsonl."))
            .count();
        assert_eq!(set_aside, 0);
        assert!(logs_contain(
            "ignoring a late event for an already-persisted turn"
        ));
    }

    /// The event log keeps what is appended while no forwarder reads it, so a replacement
    /// forwarder starts where the previous one stopped: a turn that begins in the gap is
    /// attached and persisted whole.
    #[tokio::test]
    async fn a_replacement_forwarder_persists_a_turn_that_began_while_no_forwarder_ran() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let ledger = ledger::spawn(store.clone());
        let (first_forwarder, runtime, coordinator, authority) =
            spawn_forwarder_handle_with_runtime(
                thread_id,
                project_id,
                AgentEventStream::new(log.reader()),
                hub.clone(),
                store.clone(),
                ledger.clone(),
                model.clone(),
                "first",
                None,
            );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let (reply, response) = tokio::sync::oneshot::channel();
        let _ = coordinator.request_detach(reply).await;
        first_forwarder.await.unwrap();
        let outcome = coordinator
            .owner_exited(ForwarderExitReason::Detached)
            .await;
        if let super::thread::OwnerExitOutcome::Detached(waiters) = outcome {
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
        response.await.unwrap();
        assert!(
            !live_turn_path(&store, project_id, thread_id).exists(),
            "no turn was in flight, so there is no file to let go of"
        );

        let turn = TurnId::new();
        let mut events = turn_events(thread_id, turn, "gap", "during-gap", TokenUsage::new(1, 1));
        let completed = events.pop().unwrap();
        for event in events {
            assert!(log.append(event));
        }
        let (_second_forwarder, _runtime, _coordinator, _authority) =
            spawn_forwarder_handle_with_runtime(
                thread_id,
                project_id,
                AgentEventStream::new(log.reader()),
                hub,
                store.clone(),
                ledger,
                model,
                "second",
                None,
            );
        assert!(log.append(completed));

        wait_for_turn_count(&store, project_id, thread_id, 1).await;
        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved[0].id, turn);
        assert_eq!(saved[0].status.kind, TurnStatusKind::Completed);
        let item_ids: Vec<&str> = saved[0]
            .items
            .iter()
            .map(|item| item.harness_item_id.as_str())
            .collect();
        assert_eq!(item_ids, vec!["user_gap", "agent_during-gap"]);
    }

    async fn wait_for_turn_count(
        store: &PersistStore,
        project_id: ProjectId,
        thread_id: ThreadId,
        count: usize,
    ) {
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
        loop {
            let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
            if saved.len() >= count {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                panic!("timed out waiting for {count} persisted turns");
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }
    }
    fn classify_turn_state() -> ForwardedTurnState {
        ForwardedTurnState::new(TurnContext {
            user_input: UserInput::text(""),
            model: TurnModel::Unknown,
            mode: TurnMode::Unknown,
            kind: TurnContextKind::User,
        })
    }

    fn classify_notice(thread: ThreadId, turn: Option<TurnId>, message: &str) -> AgentEvent {
        AgentEvent::Notice {
            thread,
            turn,
            message: message.into(),
        }
    }

    #[test]
    fn classify_drops_foreign_thread_events() {
        let thread = ThreadId::new();
        let foreign_thread = ThreadId::new();
        let state = classify_turn_state();
        let seen = HashSet::new();
        let event = classify_notice(foreign_thread, None, "from another thread");

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::Drop(DropReason::ForeignThread {
                event_thread: foreign_thread
            })
        );
    }

    #[test]
    fn classify_drops_a_repeated_notice_after_remember() {
        let thread = ThreadId::new();
        let mut state = classify_turn_state();
        let seen = HashSet::new();
        let event = classify_notice(thread, None, "config deprecated");

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::Turnless
        );

        state.remember(&event);

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::Drop(DropReason::DuplicateNotice)
        );
    }

    #[test]
    fn classify_drops_a_remapped_native_item_id() {
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let original_item = ItemId::new();
        let conflicting_item = ItemId::new();
        let mut state = classify_turn_state();
        state.owned_turn = Some(turn);
        let seen = HashSet::new();

        let started = AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: original_item,
                harness_item_id: "cmd_1".into(),
                kind: ItemKind::CommandExecution,
                command: None,
                tool: None,
            },
        };
        state.remember(&started);

        let conflicting = AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: conflicting_item,
                harness_item_id: "cmd_1".into(),
                payload: ItemPayload::AgentMessage {
                    text: "different identity".into(),
                },
                created_at: Utc::now(),
            },
        };

        assert_eq!(
            classify(thread, &state, &seen, &conflicting),
            EventDisposition::Drop(DropReason::ItemIdentityConflict {
                turn,
                harness_item_id: "cmd_1".into(),
                existing: original_item,
                conflicting: conflicting_item,
            })
        );
    }

    #[test]
    fn classify_drops_events_for_another_unpersisted_turn() {
        let thread = ThreadId::new();
        let owned = TurnId::new();
        let other = TurnId::new();
        let mut state = classify_turn_state();
        state.owned_turn = Some(owned);
        let seen = HashSet::new();
        let event = classify_notice(thread, Some(other), "for a different turn");

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::Drop(DropReason::CrossTurn {
                owned,
                event_turn: other
            })
        );
    }

    #[test]
    fn classify_routes_persisted_turn_events_to_the_late_path() {
        let thread = ThreadId::new();
        let owned = TurnId::new();
        let persisted = TurnId::new();
        let mut state = classify_turn_state();
        state.owned_turn = Some(owned);
        let seen = HashSet::from([persisted]);
        let event = AgentEvent::ItemCompleted {
            thread,
            turn: persisted,
            item: Item {
                id: ItemId::new(),
                harness_item_id: "cmd_late".into(),
                payload: ItemPayload::AgentMessage {
                    text: "late".into(),
                },
                created_at: Utc::now(),
            },
        };

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::LateForPersistedTurn(persisted)
        );
    }

    #[test]
    fn classify_drops_usage_updates_for_persisted_turns() {
        let thread = ThreadId::new();
        let persisted = TurnId::new();
        let state = classify_turn_state();
        let seen = HashSet::from([persisted]);
        let event = AgentEvent::TurnUsageUpdated {
            thread,
            turn: persisted,
            usage: TokenUsage::new(3, 4),
            context_window: None,
            model: None,
        };

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::Drop(DropReason::UsageForPersistedTurn { turn: persisted })
        );
    }

    #[test]
    fn classify_marks_turnless_events() {
        let thread = ThreadId::new();
        let state = classify_turn_state();
        let seen = HashSet::new();
        let event = classify_notice(thread, None, "before turn ownership");

        assert_eq!(
            classify(thread, &state, &seen, &event),
            EventDisposition::Turnless
        );
    }

    #[test]
    fn classify_attaches_the_first_event_of_a_new_turn_and_completes_the_owned_one() {
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let mut state = classify_turn_state();
        let seen = HashSet::new();

        let started = AgentEvent::TurnStarted { thread, turn };
        assert_eq!(
            classify(thread, &state, &seen, &started),
            EventDisposition::Owned {
                attaches: Some(turn),
                completes: None,
            }
        );

        state.owned_turn = Some(turn);
        let usage = TokenUsage::new(11, 22);
        let status = TurnStatus {
            kind: TurnStatusKind::Completed,
            message: None,
        };
        let completed = AgentEvent::TurnCompleted {
            thread,
            turn,
            usage,
            status: status.clone(),
        };
        assert_eq!(
            classify(thread, &state, &seen, &completed),
            EventDisposition::Owned {
                attaches: None,
                completes: Some((turn, usage, status)),
            }
        );
    }

    // ---- Live turn file (spec LF1–LF6) ----

    fn live_turn_path(
        store: &PersistStore,
        project: ProjectId,
        thread: ThreadId,
    ) -> std::path::PathBuf {
        store
            .data_dir()
            .join("projects")
            .join(project.to_string())
            .join("threads")
            .join(thread.to_string())
            .join("live.jsonl")
    }

    /// Whether a turn's committed payload was finished from its live file. Only that path leaves
    /// the header's live fields in the payload: the whole-file write has none.
    async fn committed_by_rename(
        store: &PersistStore,
        project: ProjectId,
        thread: ThreadId,
        turn: TurnId,
    ) -> bool {
        let live = live_turn_path(store, project, thread);
        let committed = live.with_file_name("turns").join(format!("{turn}.jsonl"));
        let data = tokio::fs::read_to_string(&committed).await.unwrap();
        let payload = giskard_persist::history::parse_turn_payload(&committed, &data).unwrap();
        !live.exists()
            && payload
                .header
                .is_some_and(|header| header.started_at.is_some())
    }

    async fn wait_for_live_lines(path: &std::path::Path, lines: usize) -> String {
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if let Ok(data) = tokio::fs::read_to_string(path).await
                    && data.lines().count() >= lines
                {
                    return data;
                }
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the live turn file should reach the expected record count")
    }

    /// What a process dying mid-turn leaves: a live file with a prologue, one item and a usage
    /// update, and nothing registered as its writer.
    async fn write_crashed_turn(
        store: &PersistStore,
        project: ProjectId,
        thread: ThreadId,
        model: &ModelRef,
    ) -> TurnId {
        use giskard_persist::history;
        let turn = TurnId::new();
        // Days ago, so a test can tell the crashed turn's own date from the day it is recovered.
        let started = Utc::now() - chrono::Duration::days(3);
        let mut data = String::from_utf8(
            history::live_turn_prologue(
                turn,
                &UserInput::text("before the crash"),
                &TurnModel::Known(model.clone()),
                TurnMode::Known(Mode::Build),
                started,
            )
            .unwrap(),
        )
        .unwrap();
        let reply = Item {
            id: ItemId::new(),
            harness_item_id: "agent_crashed".into(),
            payload: ItemPayload::AgentMessage {
                text: "halfway".into(),
            },
            created_at: started,
        };
        data.push_str(&history::payload_item_line_indexed(0, &reply).unwrap());
        data.push_str(&history::payload_usage_line(&TokenUsage::new(40, 4), Some(model)).unwrap());
        tokio::fs::write(live_turn_path(store, project, thread), data)
            .await
            .unwrap();
        turn
    }

    /// While the turn runs, its prompt, items and usage accumulate in its live file; the commit
    /// renames that file into `turns/` and nothing is left at the live path.
    #[tokio::test]
    async fn a_turn_accumulates_in_its_live_file_and_commits_by_rename() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
            model.clone(),
            "first",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let turn = TurnId::new();
        let mut events = turn_events(thread_id, turn, "first", "one", TokenUsage::new(10, 1));
        let completed = events.pop().unwrap();
        for event in events {
            assert!(log.append(event));
        }
        // An event that names another model than the turn asked for: the record carries the
        // turn's own, which is what its index record will name.
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn,
            usage: TokenUsage::new(9, 1),
            context_window: Some(100_000),
            model: Some(ModelRef {
                provider: "anthropic".into(),
                model: "claude-haiku-5-5".into(),
                reasoning_effort: None,
            }),
        }));

        let path = live_turn_path(&store, project_id, thread_id);
        let live = wait_for_live_lines(&path, 5).await;
        let payload = giskard_persist::history::parse_turn_payload(&path, &live).unwrap();
        assert_eq!(payload.user_input, UserInput::text("first"));
        assert_eq!(payload.items.len(), 2);
        let usage = payload.usage.unwrap();
        assert_eq!(usage.usage, TokenUsage::new(9, 1));
        assert_eq!(usage.model, Some(model));

        assert!(log.append(completed));
        wait_for_turn_count(&store, project_id, thread_id, 1).await;
        assert!(!path.exists());
        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved[0].id, turn);
        assert_eq!(saved[0].items.len(), 2);
        // Only a payload finished from the live file carries `usage` records and the header's
        // live fields: the whole-file fallback writes neither, so this proves the rename.
        let committed = path.with_file_name("turns").join(format!("{turn}.jsonl"));
        let committed = giskard_persist::history::parse_turn_payload(
            &committed,
            &tokio::fs::read_to_string(&committed).await.unwrap(),
        )
        .unwrap();
        assert!(
            committed.usage.is_some(),
            "committed by rename, not written whole"
        );
        assert!(committed.header.unwrap().started_at.is_some());
    }

    /// A panic while preparing a completed command's output costs that item and nothing else:
    /// the browser is told, the forwarder keeps the turn, and the turn commits with the items
    /// around the one that was dropped. Ending the forwarder there would abandon the whole turn.
    #[tokio::test]
    async fn a_panic_preparing_an_item_drops_the_item_and_keeps_the_turn() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let hub = Arc::new(Hub::new());
        let (client_tx, mut client_rx) = mpsc::channel(64);
        let _replacements = hub.register_client(1, client_tx).await;
        assert!(hub.subscribe(thread_id, 1).await);
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            hub,
            store.clone(),
            ledger::spawn(store.clone()),
            model,
            "first",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let turn = TurnId::new();
        let message = |text: &str| AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: ItemId::new(),
                harness_item_id: text.to_owned(),
                payload: ItemPayload::AgentMessage { text: text.into() },
                created_at: Utc::now(),
            },
        };
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        }));
        assert!(log.append(message("before")));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: ItemId::new(),
                harness_item_id: "cmd_panics".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: crate::thread_runtime::PANIC_IN_PREPARATION_COMMAND.into(),
                    cwd: "/tmp".into(),
                    output: "done".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(0),
                    status: Some("completed".into()),
                    process_id: None,
                    duration_ms: Some(1),
                },
                created_at: Utc::now(),
            },
        }));
        let reported = tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if let Some(ServerMessage::Error { error }) = client_rx.recv().await
                    && error.code == "item_output_failed"
                {
                    return error;
                }
            }
        })
        .await
        .expect("the browser is told an item was dropped");
        assert_eq!(reported.thread_id, Some(thread_id));

        assert!(log.append(message("after")));
        assert!(log.append(AgentEvent::TurnCompleted {
            thread: thread_id,
            turn,
            usage: TokenUsage::new(1, 1),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));
        wait_for_turn_count(&store, project_id, thread_id, 1).await;
        let saved = store.load_all_turns(project_id, thread_id).await.unwrap();
        assert_eq!(saved[0].status.kind, TurnStatusKind::Completed);
        assert_eq!(
            saved[0]
                .items
                .iter()
                .map(|item| item.harness_item_id.as_str())
                .collect::<Vec<_>>(),
            vec!["before", "after"]
        );
        assert!(committed_by_rename(&store, project_id, thread_id, turn).await);
    }

    /// A crashed turn is committed when its thread's forwarder starts: before any new turn in the
    /// index, interrupted, and credited to the thread and the ledgers.
    #[tokio::test]
    async fn a_crashed_turn_is_committed_and_credited_before_the_next_turn() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let crashed = write_crashed_turn(&store, project_id, thread_id, &model).await;
        let log = Arc::new(EventLog::new());
        let ledger = ledger::spawn(store.clone());
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            Arc::new(Hub::new()),
            store.clone(),
            ledger.clone(),
            model.clone(),
            "after",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let next = TurnId::new();
        for event in turn_events(thread_id, next, "after", "done", TokenUsage::new(10, 1)) {
            assert!(log.append(event));
        }
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            while store
                .load_turn_records(project_id, thread_id)
                .await
                .unwrap()
                .len()
                < 2
                || live_turn_path(&store, project_id, thread_id).exists()
            {
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let records = store
            .load_turn_records(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(records[0].turn_id, crashed);
        assert_eq!(records[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(records[1].turn_id, next);
        let thread = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(thread.tokens.total.total, 44 + 11);
        ledger.shutdown().await;
        let credited = store
            .load_project_tokens(project_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(credited.total.total, 44 + 11);
        let global = store.load_global_tokens().await.unwrap().unwrap();
        assert_eq!(global.total.total, 44 + 11);
        // Dated by the crashed turn's completion, which is its last item's, not by the recovery.
        let crashed_day = records[0]
            .completed_at
            .unwrap()
            .format("%Y-%m-%d")
            .to_string();
        assert_ne!(crashed_day, Utc::now().format("%Y-%m-%d").to_string());
        assert_eq!(
            credited.by_day.get(&crashed_day).map(|usage| usage.total),
            Some(44),
            "the crashed turn's usage alone, on the day it stopped"
        );
        assert_eq!(
            global.by_day.get(&crashed_day).map(|usage| usage.total),
            Some(44)
        );
    }

    /// Opening a thread is enough to commit its crashed turn: the forwarder recovers when it
    /// starts, with no prompt and no event. A sub-agent thread shows why that matters: it is
    /// read-only, so nothing a user does could ever start its next turn.
    #[tokio::test]
    async fn a_crashed_turn_is_committed_when_its_thread_is_opened() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (
            forwarder,
            intents,
            log,
            services,
            _authority,
            _coordinator,
            trait_harness,
            project_id,
            thread_id,
            _temp,
        ) = intent_forwarder(ClassificationPhase::Subagent, harness.clone()).await;
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        };
        let path = live_turn_path(&services.store, project_id, thread_id);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let crashed = write_crashed_turn(&services.store, project_id, thread_id, &model).await;
        let handle = tokio::spawn(async move {
            let result = forwarder.run().await;
            drop(trait_harness);
            result
        });

        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            while path.exists() {
                tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the crashed turn is committed without any turn starting");
        let records = services
            .store
            .load_turn_records(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].turn_id, crashed);
        assert_eq!(records[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(records[0].usage, TokenUsage::new(40, 4));

        // Nothing started a turn, and nothing could have: the thread refuses prompts.
        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::ThreadReadOnly { .. })
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 0);
        log.close();
        handle.await.unwrap();
    }

    /// If the crashed turn cannot be committed when the forwarder starts, whoever is watching the
    /// thread is told at once. A send is then refused before the harness sees the prompt, and the
    /// crashed file stays where it is.
    #[tokio::test]
    async fn a_send_is_refused_before_the_harness_when_recovery_fails() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        // The file is there before the forwarder starts, as a crash leaves it: a forwarder
        // recovers when it starts, and nothing can leave a file behind while it runs.
        let (
            forwarder,
            intents,
            log,
            services,
            _authority,
            _coordinator,
            trait_harness,
            project_id,
            thread_id,
            _temp,
        ) = intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let path = live_turn_path(&services.store, project_id, thread_id);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let newer = concat!(
            r#"{"kind":"turn_header","format":2,"turn_id":"01KAAAAAAAAAAAAAAAAAAAAAAA"}"#,
            "\n",
            r#"{"kind":"user_input","user_input":{"type":"text","text":"x"}}"#,
            "\n",
        );
        tokio::fs::write(&path, newer).await.unwrap();
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = services.hub.register_client(1, client_tx).await;
        assert!(services.hub.subscribe(thread_id, 1).await);
        let handle = tokio::spawn(async move {
            let result = forwarder.run().await;
            drop(trait_harness);
            result
        });

        // Told when the thread is opened, before any prompt: a read-only thread never gets one.
        let told = tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if let Some(ServerMessage::Error { error }) = client_rx.recv().await
                    && error.code == "turn_persistence_blocked"
                {
                    return error;
                }
            }
        })
        .await
        .expect("the browser is told the interrupted turn could not be saved");
        assert_eq!(told.thread_id, Some(thread_id));
        assert_eq!(told.action.as_deref(), Some("recover_live_turn"));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 0);

        let (intent, response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        assert!(matches!(
            response.await.unwrap(),
            Err(HarnessError::TurnRecoveryBlocked { thread, .. }) if thread == thread_id
        ));
        assert_eq!(harness.start_calls.load(Ordering::SeqCst), 0);
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), newer);

        // Once the obstruction is dealt with, the next send recovers nothing and starts.
        tokio::fs::remove_file(&path).await.unwrap();
        let (intent, _response) = start_intent(crate::registry::tests::test_turn_context());
        intents.send(intent).await.unwrap();
        wait_for_call_count(&harness.start_calls, 1).await;
        log.close();
        handle.await.unwrap();
    }

    async fn live_payload_once(
        path: &std::path::Path,
        lines: usize,
    ) -> giskard_persist::history::TurnPayload {
        let data = wait_for_live_lines(path, lines).await;
        giskard_persist::history::parse_turn_payload(path, &data).unwrap()
    }

    /// An external turn is already running, so a recovery failure cannot refuse it: the thread is
    /// blocked instead, the browser is told why, and the crashed file stays where it is.
    #[tokio::test]
    async fn an_external_turn_whose_recovery_fails_blocks_the_thread() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (
            forwarder,
            _intents,
            log,
            services,
            _authority,
            _coordinator,
            trait_harness,
            project_id,
            thread_id,
            _temp,
        ) = intent_forwarder(ClassificationPhase::Primary, harness).await;
        let (client_tx, mut client_rx) = mpsc::channel(16);
        let _replacements = services.hub.register_client(1, client_tx).await;
        assert!(services.hub.subscribe(thread_id, 1).await);
        let path = live_turn_path(&services.store, project_id, thread_id);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        let newer = concat!(
            r#"{"kind":"turn_header","format":2,"turn_id":"01KAAAAAAAAAAAAAAAAAAAAAAA"}"#,
            "\n",
        );
        tokio::fs::write(&path, newer).await.unwrap();
        let handle = tokio::spawn(async move {
            let result = forwarder.run().await;
            drop(trait_harness);
            result
        });

        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: TurnId::new(),
        }));
        let exit = tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
            .await
            .expect("the forwarder exits")
            .unwrap();
        assert_eq!(exit, ForwarderExitReason::PersistenceBlocked);
        assert_eq!(tokio::fs::read_to_string(&path).await.unwrap(), newer);
        let blocked = tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            loop {
                if let Some(ServerMessage::Error { error }) = client_rx.recv().await
                    && error.code == "turn_persistence_blocked"
                {
                    return error;
                }
            }
        })
        .await
        .expect("the browser is told the thread is blocked");
        assert_eq!(blocked.thread_id, Some(thread_id));
    }

    /// A completed file change is written with its diff body inline, looked up from the runtime
    /// that captured it, so the record stands on its own on disk.
    #[tokio::test]
    async fn a_file_change_is_written_with_its_diff_body() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
            model,
            "edit",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let turn = TurnId::new();
        let body = "@@ -1 +1 @@\n-old line\n+new line\n";
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn
        }));
        assert!(log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn,
            item: Item {
                id: ItemId::new(),
                harness_item_id: "edit_1".into(),
                payload: ItemPayload::FileChange {
                    path: "src/lib.rs".into(),
                    change: giskard_core::FileChangeKind::Modified,
                    changes: vec![giskard_core::item::FileChangeEntry {
                        path: "src/lib.rs".into(),
                        change: giskard_core::FileChangeKind::Modified,
                        diff: Some(body.into()),
                        captured_diff: None,
                    }],
                    status: Some("completed".into()),
                },
                created_at: Utc::now(),
            },
        }));

        let payload = live_payload_once(&live_turn_path(&store, project_id, thread_id), 3).await;
        let ItemPayload::FileChange { changes, .. } = &payload.items[0].payload else {
            panic!("expected the file change");
        };
        let descriptor = changes[0]
            .captured_diff
            .as_ref()
            .expect("re-captured on read");
        assert!(matches!(
            payload.diff_contents.get(&descriptor.id),
            Some(giskard_core::CapturedDiffContent::Unified { text }) if text == body
        ));
    }

    /// The header's `started_at` is the attach time, not the end of the previous turn that the
    /// forwarder's turn state was last reset at.
    #[tokio::test]
    async fn the_live_header_starts_at_the_attach_not_at_the_previous_turn() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let log = Arc::new(EventLog::new());
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(log.reader()),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
            model,
            "first",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        for event in turn_events(
            thread_id,
            TurnId::new(),
            "first",
            "one",
            TokenUsage::new(1, 1),
        ) {
            assert!(log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 1).await;
        let first_done = Utc::now();
        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;

        // A second turn the harness starts on its own: attached without an admitted intent, and
        // on an item, so no `TurnStarted` ever re-stamps its start.
        let second = TurnId::new();
        let mut events = turn_events(thread_id, second, "second", "two", TokenUsage::new(1, 1));
        events.remove(0);
        let completed = events.pop().unwrap();
        for event in events {
            assert!(log.append(event));
        }
        let payload = live_payload_once(&live_turn_path(&store, project_id, thread_id), 2).await;
        let started_at = payload.header.unwrap().started_at.unwrap();
        assert!(
            started_at >= first_done + chrono::Duration::milliseconds(250),
            "stamped at attach ({started_at}), not at the previous turn's end ({first_done})"
        );

        // The turn itself starts then too: its index record carries the attach time, not the
        // time the forwarder's turn state was last reset at.
        assert!(log.append(completed));
        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        let records = store
            .load_turn_records(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(records[1].turn_id, second);
        assert_eq!(records[1].started_at, started_at);
    }

    /// A Giskard-started turn with no known model adopts the one a usage update names alongside a
    /// window; the usage record carries it while the header still says unknown.
    #[tokio::test]
    async fn a_usage_record_carries_a_model_adopted_mid_turn() {
        let turn = TurnId::new();
        let harness = Arc::new(TestIntentHarness::accepting(turn));
        let (handle, intents, log, services, _authority, project_id, thread_id, _temp) =
            running_intent_forwarder(ClassificationPhase::Primary, harness.clone()).await;
        let mut context = crate::registry::tests::test_turn_context();
        context.model = TurnModel::Unknown;
        let (intent, _response) = start_intent(context);
        intents.send(intent).await.unwrap();
        wait_for_call_count(&harness.start_calls, 1).await;
        let adopted = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5-mini".into(),
            reasoning_effort: None,
        };
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn
        }));
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn,
            usage: TokenUsage::new(3, 1),
            context_window: Some(200_000),
            model: Some(adopted.clone()),
        }));

        let path = live_turn_path(&services.store, project_id, thread_id);
        let payload = live_payload_once(&path, 3).await;
        assert_eq!(payload.header.unwrap().model, Some(TurnModel::Unknown));
        assert_eq!(payload.usage.unwrap().model, Some(adopted));
        log.close();
        let _ = handle.await;
    }

    /// A sub-agent turn starts on the model its thread last recorded, as a guess, and adopts the
    /// one its harness reports: the usage record carries the reported model, not the guess.
    #[tokio::test]
    async fn a_usage_record_carries_a_sub_agents_reported_model() {
        let harness = Arc::new(TestIntentHarness::accepting(TurnId::new()));
        let (
            forwarder,
            _intents,
            log,
            services,
            _authority,
            _coordinator,
            trait_harness,
            project_id,
            thread_id,
            _temp,
        ) = intent_forwarder(ClassificationPhase::Subagent, harness).await;
        let guess = ModelRef {
            provider: "anthropic".into(),
            model: "claude-sonnet-5-5".into(),
            reasoning_effort: None,
        };
        let mut thread = crate::registry::tests::test_thread_file(
            project_id,
            thread_id,
            &format!("native-{thread_id}"),
            giskard_core::ThreadKind::Primary,
        );
        thread.current_model = TurnModel::Known(guess.clone());
        services
            .store
            .save_thread(project_id, &thread)
            .await
            .unwrap();
        let handle = tokio::spawn(async move {
            let exit = forwarder.run().await;
            drop(trait_harness);
            exit
        });
        let reported = ModelRef {
            provider: "anthropic".into(),
            model: "claude-haiku-5-5".into(),
            reasoning_effort: None,
        };
        let turn = TurnId::new();
        assert!(log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn
        }));
        assert!(log.append(AgentEvent::TurnUsageUpdated {
            thread: thread_id,
            turn,
            usage: TokenUsage::new(5, 1),
            context_window: None,
            model: Some(reported.clone()),
        }));

        let path = live_turn_path(&services.store, project_id, thread_id);
        let payload = live_payload_once(&path, 3).await;
        assert_eq!(payload.header.unwrap().model, Some(TurnModel::Known(guess)));
        assert_eq!(payload.usage.unwrap().model, Some(reported));
        log.close();
        let _ = handle.await;
    }

    /// A forwarder that exits mid-turn without committing leaves its live file registered; the
    /// next forwarder's send recovers it as the interrupted turn it is.
    #[tokio::test]
    async fn the_next_send_recovers_a_turn_a_replaced_forwarder_left() {
        let (_tmp, store, project_id, thread_id, model) = usage_forwarder_fixture().await;
        let first_log = Arc::new(EventLog::new());
        let (runtime, authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(first_log.reader()),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
            model.clone(),
            "abandoned",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
            while !runtime.has_active_turn(&authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let abandoned = TurnId::new();
        let mut events = turn_events(
            thread_id,
            abandoned,
            "abandoned",
            "one",
            TokenUsage::new(1, 1),
        );
        events.pop();
        for event in events {
            assert!(first_log.append(event));
        }
        wait_for_live_lines(&live_turn_path(&store, project_id, thread_id), 4).await;

        // The runtime moves to another owner; the next command completion finds this forwarder's
        // authority stale and it exits, its turn uncommitted.
        runtime.forget_threads(std::slice::from_ref(&authority));
        assert!(first_log.append(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn: abandoned,
            item: Item {
                id: ItemId::new(),
                harness_item_id: "cmd_after".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "true".into(),
                    cwd: "/tmp".into(),
                    output: String::new(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(0),
                    status: Some("completed".into()),
                    process_id: None,
                    duration_ms: Some(1),
                },
                created_at: Utc::now(),
            },
        }));

        let second_log = Arc::new(EventLog::new());
        let (second_runtime, second_authority) = spawn_forwarder(
            thread_id,
            project_id,
            AgentEventStream::new(second_log.reader()),
            Arc::new(Hub::new()),
            store.clone(),
            ledger::spawn(store.clone()),
            model,
            "after",
        );
        tokio::time::timeout(tokio::time::Duration::from_secs(5), async {
            while !second_runtime.has_active_turn(&second_authority) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let records = store
            .load_turn_records(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(records[0].turn_id, abandoned);
        assert_eq!(records[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(records[0].item_count, 2);

        // The recovered turn was hidden behind its writer when this forwarder started, so only
        // the recovery could mark it persisted. An event replayed for it must take the late path:
        // attaching it instead would spend the admitted intent on a turn already committed and
        // leave the real turn's events dropped as cross-turn.
        assert!(second_log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn: abandoned,
        }));
        let next = TurnId::new();
        for event in turn_events(thread_id, next, "after", "done", TokenUsage::new(1, 1)) {
            assert!(second_log.append(event));
        }
        wait_for_turn_count(&store, project_id, thread_id, 2).await;
        let records = store
            .load_turn_records(project_id, thread_id)
            .await
            .unwrap();
        assert_eq!(records[1].turn_id, next);
        assert_eq!(records[1].prompt_preview, "after");
    }
}
