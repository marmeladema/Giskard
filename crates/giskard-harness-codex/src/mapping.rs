//! Mapping between `codex-codes` types and `giskard-core` types (spec §4.6).

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use chrono::Utc;
use serde::Serialize;
use serde_json::{Value, json};
use tracing::{debug, warn};

use giskard_core::approval::{ApprovalDecision, ApprovalKind, ApprovalMetadata, ApprovalRequest};
use giskard_core::diff::{DiffHunk, DiffLine, FileDiff};
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ApprovalId, InputId, ItemId, ServerRequestId, ThreadId, TurnId};
use giskard_core::item::{
    CommandExecutionStart, FileChangeEntry, FileChangeKind, Item, ItemDelta, ItemKind, ItemPayload,
    ItemStart, SubagentAction, SubagentLink, SubagentStatus, ToolCallStart, command_description,
    command_status_is_running, normalized_command_status, tool_status_is_running,
};
use giskard_core::model::ModelRef;
use giskard_core::server_request::ServerRequest as GiskardServerRequest;
use giskard_core::text::trimmed_non_empty;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Mode, PermissionPreset, TurnStatus, TurnStatusKind};

use codex_codes::jsonrpc::RequestId;
use codex_codes::messages::{Notification, ServerRequest as CodexServerRequest};
use codex_codes::protocol::{
    AgentMessageDeltaNotification, CommandExecutionOutputDeltaNotification,
    ItemCompletedNotification, ItemStartedNotification, ServerRequestResolvedNotification,
    TurnCompletedNotification, TurnDiffUpdatedNotification, TurnStartedNotification,
};

use crate::log_fields::display_opt;
use crate::native_ids::{
    NativeItemId, NativeItemKey, NativeProcessId, NativeProcessKey, NativeThreadId, NativeTurnId,
    NativeTurnKey,
};
use crate::native_routes::{NativeThreadRoutes, UnknownNativeThread};

// ---- MCP tool-call approval detection (spec §9.2) ----
//
// Codex surfaces MCP tool-call approvals as generic `ToolRequestUserInput` or
// `McpServerElicitationRequest` server requests rather than first-class approval
// requests.  Both carry a marker that lets Giskard promote them to approval cards
// with `AcceptForSession` support, mirroring the command/file/permission flow.
//
// Marker constants mirror `codex-rs/protocol/src/mcp_approval_meta.rs`.
const MCP_APPROVAL_KIND_KEY: &str = "codex_approval_kind";
const MCP_APPROVAL_KIND_MCP_TOOL_CALL: &str = "mcp_tool_call";
const MCP_APPROVAL_PERSIST_KEY: &str = "persist";
const MCP_APPROVAL_PERSIST_SESSION: &str = "session";
/// Header Codex sets on the requestUserInput question for MCP tool approvals.
const MCP_TOOL_APPROVAL_QUESTION_HEADER: &str = "Approve app tool call?";
/// Labels for the requestUserInput answer options (mcp_tool_call.rs).
const MCP_TOOL_APPROVAL_LABEL_ACCEPT: &str = "Allow";
const MCP_TOOL_APPROVAL_LABEL_ACCEPT_FOR_SESSION: &str = "Allow for this session";
const MCP_TOOL_APPROVAL_LABEL_CANCEL: &str = "Cancel";

type MappingResult<T> = Result<T, UnknownNativeThread>;

/// Everything the adapter tracks for one native turn between its start and its completion.
#[derive(Default)]
struct NativeTurnState {
    /// Latest `thread/tokenUsage/updated.last` for the turn; attached to `TurnCompleted`.
    usage: TokenUsage,
    /// Last `(usage, context_window)` pair emitted as `TurnUsageUpdated`, for dedup.
    emitted_usage: Option<(TokenUsage, Option<u32>)>,
    /// Model acknowledged by `turn/start`, when Giskard supplied one.
    model: Option<ModelRef>,
    /// Whether an invalid context window was already logged for this turn.
    invalid_window_warned: bool,
}

/// Maps Codex app-server messages onto `giskard-core` events, owning the id-translation registries
/// (spec §4.7): native `threadId → ThreadId` (B4),
/// `(ThreadId, native turnId) → TurnId`, and
/// `(ThreadId, TurnId, native itemId) → ItemId` (B2). The Giskard-owned item id is minted once and
/// reused for every subsequent response, delta, or completion in that turn's item lifecycle.
///
/// Adapter state is grouped by lifetime, not by key type:
/// - harness lifetime, never removed while the process runs: `routes`, `native_parents`,
///   `turn_ids`, `item_ids` (identity must stay stable for late events);
/// - one native turn, removed at `turn/completed` or `clear_active_turn`: `turns`,
///   `file_change_previews`;
/// - one running command, removed when the command ends, which may be after its turn:
///   `running_commands`, `running_command_turns`;
/// - one started command or tool call, removed when the item ends, or with its turn
///   (`turn/completed`, `clear_active_turn`) unless it is a command still running:
///   `item_started_at_ms`;
/// - one pending request, removed when answered: `pending_approval_responses`,
///   `pending_server_requests`.
///
/// A new field joins the struct whose cleanup site matches its lifetime; a field that needs
/// its own cleanup site gets its own map and its own exception comment.
pub struct CodexMapper {
    workspace_root: PathBuf,
    routes: NativeThreadRoutes,
    /// Native parentage the provider attested through its own routing: child native id → parent
    /// native id. See [`CodexMapper::track_native_parentage`].
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Retain provider-attested native parent-to-child routing relationships.
    // Source of truth: Codex subagent protocol events establish these relationships.
    // Structural reason: Native relationships must be resolved before server identity translation.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Relationships live for one harness process and drop on shutdown.
    native_parents: HashMap<NativeThreadId, NativeThreadId>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Translate provider turn IDs within their owning thread to Giskard turn IDs.
    // Source of truth: Native turn acknowledgements and events establish each translation.
    // Structural reason: Provider protocol routing belongs in the lower harness adapter.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Entries live for one harness process and drop with the mapper.
    turn_ids: HashMap<NativeTurnKey, TurnId>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Translate provider item IDs within their thread and turn to Giskard item IDs.
    // Source of truth: First observation mints the stable Giskard item identity.
    // Structural reason: Provider item routing belongs in the lower harness adapter.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Entries live for one harness process and drop with the mapper.
    item_ids: HashMap<NativeItemKey, ItemId>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Correlate out-of-band Codex usage, usage dedup, the acknowledged model, and the
    //       invalid-window warning with their owning native turn.
    // Source of truth: turn/start (model) and thread/tokenUsage/updated (the rest).
    // Structural reason: Codex delivers these separately from turn completion.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Turn completion or thread cleanup removes the entry; shutdown drops the rest.
    turns: HashMap<NativeTurnKey, NativeTurnState>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Route thread-scoped Codex events to the currently active native turn.
    // Source of truth: Codex turn start and terminal events update this adapter state.
    // Structural reason: Active native-turn translation belongs to the provider adapter.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Terminal events remove entries; shutdown drops remaining entries.
    active_turns: HashMap<ThreadId, NativeTurnId>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Correlate running command items with their owning thread and native turn.
    // Source of truth: Codex command lifecycle events establish and clear correlations.
    // Structural reason: Command protocol routing belongs to the lower harness adapter.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Command completion removes entries; shutdown drops remaining entries.
    running_command_turns: HashMap<NativeProcessKey, NativeTurnId>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Track running command items by native thread, turn, and item identity.
    // Source of truth: Codex command lifecycle events establish and clear membership.
    // Structural reason: Command protocol routing belongs to the lower harness adapter.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Command completion removes entries; shutdown drops remaining entries.
    running_commands: HashSet<NativeItemKey>,
    /// The start time reported for each command or tool call, so a completion Codex sends without
    /// `durationMs` still gets one.
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Remember when each native command or tool call item started.
    // Source of truth: Codex `item/started` notifications, as reported in `ItemStarted`.
    // Structural reason: Codex completions carry only their own end time.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Item completion with an ended status removes entries; the end of the
    // item's turn removes the rest but a running command's; shutdown drops remaining entries.
    item_started_at_ms: HashMap<NativeItemKey, i64>,
    /// File-change items arrive before approval requests, whose payloads only identify the item.
    /// Retain their structured changes so the approval card can name what it will modify.
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Correlate file-change previews with later native approval requests.
    // Source of truth: Codex file-change items provide the structured preview.
    // Structural reason: Codex approval payloads omit details held by earlier item events.
    // Synchronization: The single Codex background task owns and mutates the mapper.
    // Invalidation/removal: Approval handling consumes entries; shutdown drops remaining entries.
    file_change_previews: HashMap<NativeItemKey, Vec<FileChangeEntry>>,
    pending_approval_responses: HashMap<ApprovalId, PendingApprovalResponse>,
    pending_server_requests: HashMap<ServerRequestId, PendingServerRequest>,
}

impl CodexMapper {
    pub fn new(workspace_root: PathBuf) -> Self {
        Self {
            workspace_root,
            routes: NativeThreadRoutes::default(),
            native_parents: HashMap::new(),
            turn_ids: HashMap::new(),
            item_ids: HashMap::new(),
            turns: HashMap::new(),
            active_turns: HashMap::new(),
            running_command_turns: HashMap::new(),
            running_commands: HashSet::new(),
            item_started_at_ms: HashMap::new(),
            file_change_previews: HashMap::new(),
            pending_approval_responses: HashMap::new(),
            pending_server_requests: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub fn has_running_commands(&self) -> bool {
        !self.running_commands.is_empty()
    }

    pub fn running_command_fallback_thread(&self) -> Option<ThreadId> {
        self.running_commands.iter().next().map(|key| key.thread_id)
    }

    pub fn active_native_turn_for_thread(&self, thread: ThreadId) -> Option<&str> {
        self.active_turns.get(&thread).map(NativeTurnId::as_str)
    }

    pub fn clear_active_turn(&mut self, thread: ThreadId) {
        self.active_turns.remove(&thread);
        self.turns.retain(|key, _| key.thread_id != thread);
        self.file_change_previews
            .retain(|key, _| key.thread_id != thread);
        self.item_started_at_ms
            .retain(|key, _| key.thread_id != thread || self.running_commands.contains(key));
    }

    /// Register the native turn id returned by `turn/start` before notifications start streaming.
    ///
    /// Codex returns the native turn id in the `turn/start` response, then repeats it on
    /// `turn/started`, deltas, and `turn/completed`. Binding it here keeps the `TurnId` returned to
    /// the server identical to the ids used by later events and by synthesized failed completions.
    pub fn register_active_turn(
        &mut self,
        thread: ThreadId,
        native_turn_id: &str,
    ) -> Option<TurnId> {
        let native_turn_id = native_turn_id.trim();
        if native_turn_id.is_empty() {
            return None;
        }
        self.active_turns
            .insert(thread, NativeTurnId::new(native_turn_id.to_string()));
        Some(self.resolve_turn(thread, native_turn_id))
    }

    pub fn register_active_turn_with_model(
        &mut self,
        thread: ThreadId,
        native_turn_id: &str,
        model: ModelRef,
    ) -> Option<TurnId> {
        let native_turn_id = native_turn_id.trim();
        let turn = self.register_active_turn(thread, native_turn_id)?;
        let key = NativeTurnKey::new(thread, NativeTurnId::new(native_turn_id.to_string()));
        self.turns.entry(key).or_default().model = Some(model);
        Some(turn)
    }

    fn active_turn_for_thread(&mut self, thread: ThreadId) -> Option<TurnId> {
        let native = self.active_turns.get(&thread).cloned()?;
        Some(self.resolve_turn(thread, native.as_str()))
    }

    fn explicit_or_active_turn(
        &mut self,
        thread: ThreadId,
        explicit: Option<TurnId>,
    ) -> Option<TurnId> {
        explicit.or_else(|| self.active_turn_for_thread(thread))
    }

    pub fn native_turn_for_process(&self, thread: ThreadId, process_id: &str) -> Option<&str> {
        self.running_command_turns
            .get(&NativeProcessKey::new(
                thread,
                NativeProcessId::new(process_id.to_owned()),
            ))
            .map(NativeTurnId::as_str)
    }

    /// B4: bind a native thread id to its owned `ThreadId`. Called at `open_thread` for both fresh
    /// `thread/start` and `thread/resume` (and re-bound after a resume-fallback, §4.7/C5).
    pub(super) fn claim_thread(
        &mut self,
        harness_thread_id: String,
        thread: ThreadId,
    ) -> Result<u64, HarnessError> {
        self.routes
            .claim(harness_thread_id, thread)
            .map(|route| route.epoch.into_inner())
    }

    pub(super) fn claim_or_adopt_thread(
        &mut self,
        harness_thread_id: String,
        proposed_thread: ThreadId,
    ) -> Result<ThreadId, HarnessError> {
        self.routes
            .claim_or_adopt(harness_thread_id, proposed_thread)
            .map(|route| route.thread_id)
    }

    pub(super) fn replace_thread_route(
        &mut self,
        expected_harness_thread_id: String,
        new_harness_thread_id: String,
        thread: ThreadId,
    ) -> Result<u64, HarnessError> {
        self.routes
            .replace(expected_harness_thread_id, new_harness_thread_id, thread)
            .map(|route| route.epoch.into_inner())
    }

    /// Record the native parentage a sub-agent link item attests.
    ///
    /// A link item is delivered on its owner's native thread, so the provider is stating that
    /// `child` belongs to `parent` — the same fact `thread/resume` reports as
    /// `parent_harness_thread_id`. Recording it here lets an identity claim answer with it without
    /// a resume round trip, which a claim is forbidden to make.
    ///
    /// The child of a link may also be an *ancestor*: a child thread reporting activity back to
    /// its parent produces a link naming the parent. Parentage is a DAG, so an edge is refused
    /// when it is a self-loop or when it would invert an edge already attested. The spawning link
    /// always precedes any activity the spawned thread can report, so first write wins.
    fn track_native_parentage(&mut self, parent: &str, child: &str) {
        let parent = parent.trim();
        let child = child.trim();
        if parent.is_empty() || child.is_empty() || parent == child {
            return;
        }
        if self
            .native_parents
            .get(parent)
            .is_some_and(|existing| existing.as_str() == child)
        {
            debug!(
                parent_harness_thread_id = parent,
                child_harness_thread_id = child,
                "ignoring a sub-agent link that would invert attested native parentage"
            );
            return;
        }
        self.native_parents
            .entry(NativeThreadId::new(child.to_owned()))
            .or_insert_with(|| NativeThreadId::new(parent.to_owned()));
    }

    /// The native parent this harness lifetime has attested for a native thread, if any.
    pub fn native_parent(&self, harness_thread_id: &str) -> Option<String> {
        self.native_parents
            .get(harness_thread_id)
            .cloned()
            .map(NativeThreadId::into_inner)
    }

    #[cfg(test)]
    pub fn register_thread(&mut self, harness_thread_id: String, thread: ThreadId) {
        if let Err(error) = self.claim_thread(harness_thread_id, thread) {
            warn!(%error, "rejected conflicting native thread identity");
        }
    }

    /// Resolve a native thread id to its owned `ThreadId`.
    ///
    /// Codex legitimately omits `threadId` on a few global messages; those keep using the caller's
    /// scoped fallback. Native IDs are trimmed consistently with route claims, so whitespace-only
    /// IDs count as omitted. Once at least one native thread is registered, however, an unknown
    /// normalized native ID is a routing bug and must not be relabeled as the fallback thread.
    fn resolve_thread(&self, native: &str, fallback: ThreadId) -> MappingResult<ThreadId> {
        self.routes.resolve(native, fallback)
    }

    /// Resolve (get-or-mint) the owned `TurnId` for a native turn id in one Giskard thread.
    fn resolve_turn(&mut self, thread: ThreadId, native: &str) -> TurnId {
        if native.is_empty() {
            return TurnId::new();
        }
        *self
            .turn_ids
            .entry(NativeTurnKey::new(
                thread,
                NativeTurnId::new(native.to_string()),
            ))
            .or_default()
    }

    /// Resolve the owned `ItemId` for one native item lifecycle (B2).
    fn resolve_item(&mut self, thread: ThreadId, turn: TurnId, native: &str) -> ItemId {
        if native.is_empty() {
            return ItemId::new();
        }
        *self
            .item_ids
            .entry(NativeItemKey::new(
                thread,
                turn,
                NativeItemId::new(native.to_owned()),
            ))
            .or_default()
    }

    #[cfg(test)]
    pub fn map_notification(
        &mut self,
        notif: &Notification,
        fallback_thread: ThreadId,
    ) -> Option<AgentEvent> {
        match self.try_map_notification(notif, fallback_thread) {
            Ok(event) => event,
            Err(error) => {
                warn!(
                    native_thread_id = error.native_thread_id.as_str(),
                    fallback_thread = %fallback_thread,
                    notification_method = notif.method(),
                    native_turn_id = display_opt(notif.turn_id()),
                    native_item_id = display_opt(notification_item_id(notif)),
                    native_request_id = display_opt(notification_request_id(notif)),
                    "dropping Codex notification for unknown native thread"
                );
                None
            }
        }
    }

    pub(super) fn try_map_notification(
        &mut self,
        notif: &Notification,
        fallback_thread: ThreadId,
    ) -> MappingResult<Option<AgentEvent>> {
        Ok(match notif {
            Notification::TurnStarted(TurnStartedNotification { thread_id, turn }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                self.active_turns
                    .insert(thread, NativeTurnId::new(turn.id.clone()));
                Some(AgentEvent::TurnStarted {
                    thread,
                    turn: self.resolve_turn(thread, &turn.id),
                })
            }

            Notification::TurnCompleted(TurnCompletedNotification { thread_id, turn }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                if self
                    .active_turns
                    .get(&thread)
                    .map(|active| active.as_str() == turn.id)
                    .unwrap_or(false)
                {
                    self.active_turns.remove(&thread);
                }
                // Attach the usage cached from the last `thread/tokenUsage/updated` for this turn
                // (spec §10.1). Defaults to zero if Codex sent no usage update for the turn.
                let key = NativeTurnKey::new(thread, NativeTurnId::new(turn.id.clone()));
                let usage = self
                    .turns
                    .remove(&key)
                    .map(|turn| turn.usage)
                    .unwrap_or_default();
                let completed_turn = self.resolve_turn(thread, &turn.id);
                self.file_change_previews
                    .retain(|key, _| key.thread_id != thread || key.turn_id != completed_turn);
                // A command that outlives its turn keeps its start for the completion that ends it.
                self.item_started_at_ms.retain(|key, _| {
                    key.thread_id != thread
                        || key.turn_id != completed_turn
                        || self.running_commands.contains(key)
                });
                let status = map_turn_status(turn);
                Some(AgentEvent::TurnCompleted {
                    thread,
                    turn: completed_turn,
                    usage,
                    status,
                })
            }

            Notification::ThreadTokenUsageUpdated(n) => {
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                if n.turn_id.is_empty() {
                    return Ok(None);
                }
                // Codex replays historical usage after resume. It is metadata for the thread,
                // not usage belonging to a newly active Giskard turn.
                if self.active_turns.get(&thread).map(NativeTurnId::as_str)
                    != Some(n.turn_id.as_str())
                {
                    debug!(%thread, native_thread_id = %n.thread_id,
                        native_turn_id = %n.turn_id,
                        active_native_turn_id = display_opt(self.active_turns.get(&thread)),
                        "routing Codex usage outside the active turn ledger");
                    return Ok(None);
                }
                let key = NativeTurnKey::new(thread, NativeTurnId::new(n.turn_id.clone()));
                let usage = breakdown_to_usage(&n.token_usage.last);
                let turn = self.turns.entry(key).or_default();
                turn.usage = usage;

                let context_window = match n.token_usage.model_context_window {
                    None => None,
                    Some(native_context_window) => match u32::try_from(native_context_window) {
                        Ok(0) => {
                            if !turn.invalid_window_warned {
                                turn.invalid_window_warned = true;
                                warn!(
                                    native_thread_id = %n.thread_id,
                                    native_turn_id = %n.turn_id,
                                    "ignoring zero Codex model context window"
                                );
                            }
                            None
                        }
                        Ok(window) => {
                            turn.invalid_window_warned = false;
                            Some(window)
                        }
                        Err(_) => {
                            if !turn.invalid_window_warned {
                                turn.invalid_window_warned = true;
                                warn!(
                                    native_thread_id = %n.thread_id,
                                    native_turn_id = %n.turn_id,
                                    native_context_window,
                                    "ignoring invalid Codex model context window"
                                );
                            }
                            None
                        }
                    },
                };
                if turn.emitted_usage == Some((usage, context_window)) {
                    return Ok(None);
                }
                turn.emitted_usage = Some((usage, context_window));
                let model = turn.model.clone();
                Some(AgentEvent::TurnUsageUpdated {
                    thread,
                    turn: self.resolve_turn(thread, &n.turn_id),
                    usage,
                    context_window,
                    model,
                })
            }

            Notification::ItemStarted(ItemStartedNotification {
                item,
                started_at_ms,
                thread_id,
                turn_id,
                ..
            }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, turn_id);
                if let codex_codes::ThreadItemPayload::FileChange { id, changes, .. } =
                    &item.payload
                {
                    self.file_change_previews.insert(
                        NativeItemKey::new(thread, turn, NativeItemId::new(id.clone())),
                        map_file_changes(changes),
                    );
                }
                let (harness_item_id, kind, command, tool) =
                    map_thread_item_start(item, *started_at_ms);
                if let Some(link) = tool.as_ref().and_then(|tool| tool.subagent.as_ref()) {
                    self.track_native_parentage(thread_id, &link.harness_thread_id);
                }
                let id = self.resolve_item(thread, turn, &harness_item_id);
                self.track_command_start(&harness_item_id, command.as_ref(), thread, turn, turn_id);
                let started_at_ms = command
                    .as_ref()
                    .map(|command| command.started_at_ms)
                    .or(tool.as_ref().map(|tool| tool.started_at_ms));
                if let Some(started_at_ms) = started_at_ms {
                    self.item_started_at_ms.insert(
                        NativeItemKey::new(
                            thread,
                            turn,
                            NativeItemId::new(harness_item_id.clone()),
                        ),
                        started_at_ms,
                    );
                }
                Some(AgentEvent::ItemStarted {
                    thread,
                    turn,
                    item: ItemStart {
                        id,
                        harness_item_id,
                        kind,
                        command,
                        tool,
                    },
                })
            }

            Notification::ItemCompleted(ItemCompletedNotification {
                item,
                completed_at_ms,
                thread_id,
                turn_id,
                ..
            }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, turn_id);
                let harness_item_id = thread_item_id(item);
                let id = self.resolve_item(thread, turn, &harness_item_id);
                let start_key =
                    NativeItemKey::new(thread, turn, NativeItemId::new(harness_item_id.clone()));
                let mut giskard_item =
                    map_thread_item_complete(item, id, harness_item_id, *completed_at_ms);
                let started_at_ms = self.item_started_at_ms.get(&start_key).copied();
                if fill_missing_duration(&mut giskard_item.payload, started_at_ms, *completed_at_ms)
                {
                    self.item_started_at_ms.remove(&start_key);
                }
                if let Some(link) = completed_item_subagent_link(&giskard_item) {
                    self.track_native_parentage(thread_id, &link.harness_thread_id);
                }
                self.track_completed_item(&giskard_item, thread, turn, turn_id);
                Some(AgentEvent::ItemCompleted {
                    thread,
                    turn,
                    item: giskard_item,
                })
            }

            Notification::AgentMessageDelta(AgentMessageDeltaNotification {
                delta,
                item_id,
                thread_id,
                turn_id,
            }) => self.map_text_delta(thread_id, turn_id, item_id, delta, fallback_thread)?,

            Notification::CmdOutputDelta(CommandExecutionOutputDeltaNotification {
                delta,
                item_id,
                thread_id,
                turn_id,
                ..
            }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, turn_id);
                Some(AgentEvent::ItemDelta {
                    thread,
                    turn,
                    item_id: self.resolve_item(thread, turn, item_id),
                    delta: ItemDelta::CommandOutput {
                        chunk: delta.clone(),
                    },
                })
            }

            Notification::FileChangeOutputDelta(n) => self.map_text_delta(
                &n.thread_id,
                &n.turn_id,
                &n.item_id,
                &n.delta,
                fallback_thread,
            )?,

            Notification::FileChangePatchUpdated(n) => {
                let text = summarize_file_changes(&n.changes);
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &n.turn_id);
                self.file_change_previews.insert(
                    NativeItemKey::new(thread, turn, NativeItemId::new(n.item_id.clone())),
                    map_file_changes(&n.changes),
                );
                self.map_text_delta(&n.thread_id, &n.turn_id, &n.item_id, &text, fallback_thread)?
            }

            Notification::ReasoningDelta(n) => self.map_text_delta(
                &n.thread_id,
                &n.turn_id,
                &n.item_id,
                &n.delta,
                fallback_thread,
            )?,

            Notification::ReasoningTextDelta(n) => self.map_text_delta(
                &n.thread_id,
                &n.turn_id,
                &n.item_id,
                &n.delta,
                fallback_thread,
            )?,

            Notification::PlanDelta(n) => self.map_text_delta(
                &n.thread_id,
                &n.turn_id,
                &n.item_id,
                &n.delta,
                fallback_thread,
            )?,

            Notification::McpToolCallProgress(n) => self.map_text_delta(
                &n.thread_id,
                &n.turn_id,
                &n.item_id,
                &n.message,
                fallback_thread,
            )?,

            Notification::ReasoningSummaryPartAdded(n) => {
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &n.turn_id);
                self.resolve_item(thread, turn, &n.item_id);
                None
            }

            Notification::TurnDiffUpdated(TurnDiffUpdatedNotification {
                diff,
                thread_id,
                turn_id,
                ..
            }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, turn_id);
                Some(AgentEvent::DiffUpdated {
                    thread,
                    turn,
                    diff: FileDiff {
                        path: PathBuf::new(),
                        change: FileChangeKind::Modified,
                        old_text: None,
                        new_text: Some(diff.clone()),
                        hunks: parse_diff_hunks(diff),
                        binary: false,
                        captured: None,
                    },
                })
            }

            Notification::Error(n) => {
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                let turn = (!n.turn_id.is_empty()).then(|| self.resolve_turn(thread, &n.turn_id));
                Some(AgentEvent::Error {
                    thread,
                    turn,
                    error: giskard_core::error::HarnessError::Protocol(compose_turn_error(
                        &n.error,
                        n.will_retry,
                    )),
                })
            }

            Notification::TurnPlanUpdated(n) => {
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &n.turn_id);
                let mut lines = Vec::new();
                if let Some(explanation) = &n.explanation
                    && !explanation.trim().is_empty()
                {
                    lines.push(explanation.clone());
                }
                for step in &n.plan {
                    lines.push(format!("{}: {}", enum_string(&step.status), step.step));
                }
                Some(self.activity_event(
                    thread,
                    turn,
                    format!("turn_plan:{}", n.turn_id),
                    "Plan updated",
                    lines.join("\n"),
                    &n.plan,
                ))
            }

            Notification::ModelRerouted(n) => {
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &n.turn_id);
                Some(self.activity_event(
                    thread,
                    turn,
                    format!("model_rerouted:{}", n.turn_id),
                    "Model rerouted",
                    format!("{} -> {}", n.from_model, n.to_model),
                    n,
                ))
            }

            Notification::ServerRequestResolved(ServerRequestResolvedNotification {
                request_id,
                thread_id,
            }) => {
                let thread = self.resolve_thread(thread_id, fallback_thread)?;
                let request_id = ServerRequestId(protocol_request_id_to_string(request_id));
                let turn = self
                    .pending_server_requests
                    .remove(&request_id)
                    .and_then(|pending| pending.turn);
                Some(AgentEvent::ServerRequestResolved {
                    thread,
                    turn,
                    request_id,
                })
            }

            // Codex advisories are non-fatal — surface them as notices (warnings), not hard errors,
            // so they don't fail the turn or the pending message.
            Notification::Warning(n) => {
                let thread = n
                    .thread_id
                    .as_deref()
                    .map(|id| self.resolve_thread(id, fallback_thread))
                    .unwrap_or(Ok(fallback_thread))?;
                Some(AgentEvent::Notice {
                    thread,
                    turn: None,
                    message: n.message.clone(),
                })
            }

            Notification::ConfigWarning(n) => Some(AgentEvent::Notice {
                thread: fallback_thread,
                turn: None,
                message: format!(
                    "Configuration: {}{}",
                    n.summary,
                    n.details
                        .as_ref()
                        .map(|d| format!(": {d}"))
                        .unwrap_or_default()
                ),
            }),

            Notification::GuardianWarning(n) => {
                let thread = self.resolve_thread(&n.thread_id, fallback_thread)?;
                Some(AgentEvent::Notice {
                    thread,
                    turn: None,
                    message: format!("Guardian: {}", n.message),
                })
            }

            Notification::DeprecationNotice(n) => Some(AgentEvent::Notice {
                thread: fallback_thread,
                turn: None,
                message: format!(
                    "Deprecation: {}{}",
                    n.summary,
                    n.details
                        .as_ref()
                        .map(|d| format!(": {d}"))
                        .unwrap_or_default()
                ),
            }),

            _ => None,
        })
    }

    fn track_command_start(
        &mut self,
        harness_item_id: &str,
        command: Option<&CommandExecutionStart>,
        thread: ThreadId,
        turn: TurnId,
        native_turn_id: &str,
    ) {
        let Some(command) = command else {
            return;
        };
        if command
            .status
            .as_deref()
            .map(command_status_is_running)
            .unwrap_or(true)
        {
            self.running_commands.insert(NativeItemKey::new(
                thread,
                turn,
                NativeItemId::new(harness_item_id.to_owned()),
            ));
            if let Some(process_id) = &command.process_id {
                let turn_id = if native_turn_id.is_empty() {
                    self.active_turns.get(&thread).cloned()
                } else {
                    Some(NativeTurnId::new(native_turn_id.to_owned()))
                }
                .filter(|turn_id| !turn_id.as_str().is_empty());
                if let Some(turn_id) = turn_id {
                    self.running_command_turns.insert(
                        NativeProcessKey::new(thread, NativeProcessId::new(process_id.clone())),
                        turn_id,
                    );
                }
            }
        }
    }

    fn track_completed_item(
        &mut self,
        item: &Item,
        thread: ThreadId,
        turn: TurnId,
        native_turn_id: &str,
    ) {
        let ItemPayload::CommandExecution {
            status, process_id, ..
        } = &item.payload
        else {
            return;
        };
        if status
            .as_deref()
            .map(command_status_is_running)
            .unwrap_or(false)
        {
            self.running_commands.insert(NativeItemKey::new(
                thread,
                turn,
                NativeItemId::new(item.harness_item_id.clone()),
            ));
            if let Some(process_id) = process_id
                && !native_turn_id.is_empty()
            {
                self.running_command_turns.insert(
                    NativeProcessKey::new(thread, NativeProcessId::new(process_id.clone())),
                    NativeTurnId::new(native_turn_id.to_owned()),
                );
            }
        } else {
            self.running_commands.remove(&NativeItemKey::new(
                thread,
                turn,
                NativeItemId::new(item.harness_item_id.clone()),
            ));
            if let Some(process_id) = process_id {
                self.running_command_turns.remove(&NativeProcessKey::new(
                    thread,
                    NativeProcessId::new(process_id.clone()),
                ));
            }
        }
    }

    fn map_text_delta(
        &mut self,
        thread_id: &str,
        turn_id: &str,
        item_id: &str,
        text: &str,
        fallback_thread: ThreadId,
    ) -> MappingResult<Option<AgentEvent>> {
        if text.is_empty() {
            return Ok(None);
        }
        let thread = self.resolve_thread(thread_id, fallback_thread)?;
        let turn = self.resolve_turn(thread, turn_id);
        Ok(Some(AgentEvent::ItemDelta {
            thread,
            turn,
            item_id: self.resolve_item(thread, turn, item_id),
            delta: ItemDelta::Text {
                text: text.to_owned(),
            },
        }))
    }

    fn activity_event<T: Serialize>(
        &mut self,
        thread: ThreadId,
        turn: TurnId,
        harness_item_id: String,
        title: impl Into<String>,
        detail: impl Into<String>,
        metadata: &T,
    ) -> AgentEvent {
        let id = self.resolve_item(thread, turn, &harness_item_id);
        let detail = detail.into();
        AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id,
                harness_item_id,
                payload: ItemPayload::Activity {
                    title: title.into(),
                    detail: (!detail.trim().is_empty()).then_some(detail),
                    metadata: serde_json::to_value(metadata).ok(),
                    subagent: None,
                },
                created_at: Utc::now(),
            },
        }
    }

    #[cfg(test)]
    pub fn map_server_request(
        &mut self,
        id: &RequestId,
        request: &CodexServerRequest,
        fallback_thread: ThreadId,
    ) -> Option<AgentEvent> {
        match self.try_map_server_request(id, request, fallback_thread) {
            Ok(event) => event,
            Err(error) => {
                let scope = server_request_native_scope(request);
                warn!(
                    native_thread_id = error.native_thread_id.as_str(),
                    fallback_thread = %fallback_thread,
                    request_method = request.method(),
                    request_id = %request_id_to_string(id),
                    native_turn_id = display_opt(scope.turn_id),
                    native_item_id = display_opt(scope.item_id),
                    "dropping Codex server request for unknown native thread"
                );
                None
            }
        }
    }

    pub(super) fn try_map_server_request(
        &mut self,
        id: &RequestId,
        request: &CodexServerRequest,
        fallback_thread: ThreadId,
    ) -> MappingResult<Option<AgentEvent>> {
        let req_id = request_id_to_string(id);

        Ok(match request {
            CodexServerRequest::CmdExecApproval(params) => {
                let thread = self.resolve_thread(&params.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &params.turn_id);
                let approval_id = ApprovalId(req_id);
                self.pending_approval_responses.insert(
                    approval_id.clone(),
                    PendingApprovalResponse {
                        request_id: id.clone(),
                        thread,
                        turn,
                        kind: PendingApprovalResponseKind::Decision,
                    },
                );
                Some(AgentEvent::ApprovalRequested {
                    thread,
                    turn,
                    request: ApprovalRequest {
                        id: approval_id,
                        kind: ApprovalKind::CommandExecution {
                            command: command_approval_preview(params),
                            cwd: params
                                .cwd
                                .as_ref()
                                .map(|c| PathBuf::from(&c.0))
                                .unwrap_or_default(),
                        },
                        reason: params.reason.clone(),
                        metadata: command_approval_metadata(&self.workspace_root, params),
                        available: vec![
                            ApprovalDecision::Accept,
                            ApprovalDecision::AcceptForSession,
                            ApprovalDecision::Decline,
                            ApprovalDecision::Cancel,
                        ],
                    },
                })
            }
            CodexServerRequest::FileChangeApproval(params) => {
                let thread = self.resolve_thread(&params.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &params.turn_id);
                let preview = self
                    .file_change_previews
                    .get(&NativeItemKey::new(
                        thread,
                        turn,
                        NativeItemId::new(params.item_id.clone()),
                    ))
                    .cloned()
                    .unwrap_or_default();
                let preview_path = preview
                    .first()
                    .map(|entry| entry.path.clone())
                    .unwrap_or_default();
                let preview_change = preview
                    .first()
                    .map(|entry| entry.change)
                    .unwrap_or(FileChangeKind::Modified);
                if preview.is_empty() {
                    warn!(
                        %thread,
                        %turn,
                        native_item_id = params.item_id,
                        has_grant_root = params
                            .grant_root
                            .as_deref()
                            .is_some_and(|path| !path.trim().is_empty()),
                        "Codex file-change approval omitted changed paths"
                    );
                }
                let approval_id = ApprovalId(req_id);
                self.pending_approval_responses.insert(
                    approval_id.clone(),
                    PendingApprovalResponse {
                        request_id: id.clone(),
                        thread,
                        turn,
                        kind: PendingApprovalResponseKind::Decision,
                    },
                );
                Some(AgentEvent::ApprovalRequested {
                    thread,
                    turn,
                    request: ApprovalRequest {
                        id: approval_id,
                        kind: ApprovalKind::FileChange {
                            path: preview_path,
                            change: preview_change,
                        },
                        reason: params.reason.clone(),
                        metadata: file_change_approval_metadata(
                            &self.workspace_root,
                            params,
                            &preview,
                        ),
                        available: vec![
                            ApprovalDecision::Accept,
                            ApprovalDecision::AcceptForSession,
                            ApprovalDecision::Decline,
                            ApprovalDecision::Cancel,
                        ],
                    },
                })
            }
            CodexServerRequest::PermissionsRequestApproval(params) => {
                let thread = self.resolve_thread(&params.thread_id, fallback_thread)?;
                let turn = self.resolve_turn(thread, &params.turn_id);
                let permissions = serde_json::to_value(&params.permissions).unwrap_or_default();
                let approval_id = ApprovalId(req_id);
                self.pending_approval_responses.insert(
                    approval_id.clone(),
                    PendingApprovalResponse {
                        request_id: id.clone(),
                        thread,
                        turn,
                        kind: PendingApprovalResponseKind::Permissions {
                            permissions: permissions.clone(),
                        },
                    },
                );
                Some(AgentEvent::ApprovalRequested {
                    thread,
                    turn,
                    request: ApprovalRequest {
                        id: approval_id,
                        kind: ApprovalKind::Permission {
                            detail: format_permissions_detail(&permissions),
                        },
                        reason: params.reason.clone(),
                        metadata: permissions_approval_metadata(&self.workspace_root, params),
                        available: vec![
                            ApprovalDecision::Accept,
                            ApprovalDecision::AcceptForSession,
                            ApprovalDecision::Decline,
                            ApprovalDecision::Cancel,
                        ],
                    },
                })
            }
            CodexServerRequest::ExecCommandApproval(params) => {
                let thread = self.thread_from_native_value(
                    serde_json::to_value(&params.conversation_id).ok().as_ref(),
                    fallback_thread,
                )?;
                let Some(turn) = self.active_turn_for_thread(thread) else {
                    warn!(
                        %thread,
                        request_id = %req_id,
                        method = request.method(),
                        "dropping Codex approval request without an active turn"
                    );
                    return Ok(None);
                };
                let approval_id = ApprovalId(req_id);
                self.pending_approval_responses.insert(
                    approval_id.clone(),
                    PendingApprovalResponse {
                        request_id: id.clone(),
                        thread,
                        turn,
                        kind: PendingApprovalResponseKind::LegacyReviewDecision,
                    },
                );
                Some(AgentEvent::ApprovalRequested {
                    thread,
                    turn,
                    request: ApprovalRequest {
                        id: approval_id,
                        kind: ApprovalKind::CommandExecution {
                            command: legacy_command_preview(&params.command),
                            cwd: PathBuf::from(&params.cwd),
                        },
                        reason: params.reason.clone(),
                        metadata: legacy_exec_approval_metadata(&self.workspace_root, params),
                        available: vec![
                            ApprovalDecision::Accept,
                            ApprovalDecision::AcceptForSession,
                            ApprovalDecision::Decline,
                            ApprovalDecision::Cancel,
                        ],
                    },
                })
            }
            CodexServerRequest::ApplyPatchApproval(params) => {
                let thread = self.thread_from_native_value(
                    serde_json::to_value(&params.conversation_id).ok().as_ref(),
                    fallback_thread,
                )?;
                let Some(turn) = self.active_turn_for_thread(thread) else {
                    warn!(
                        %thread,
                        request_id = %req_id,
                        method = request.method(),
                        "dropping Codex approval request without an active turn"
                    );
                    return Ok(None);
                };
                let approval_id = ApprovalId(req_id);
                self.pending_approval_responses.insert(
                    approval_id.clone(),
                    PendingApprovalResponse {
                        request_id: id.clone(),
                        thread,
                        turn,
                        kind: PendingApprovalResponseKind::LegacyReviewDecision,
                    },
                );
                Some(AgentEvent::ApprovalRequested {
                    thread,
                    turn,
                    request: ApprovalRequest {
                        id: approval_id,
                        kind: ApprovalKind::FileChange {
                            path: legacy_patch_preview_path(params),
                            change: FileChangeKind::Modified,
                        },
                        reason: params.reason.clone(),
                        metadata: legacy_patch_approval_metadata(&self.workspace_root, params),
                        available: vec![
                            ApprovalDecision::Accept,
                            ApprovalDecision::AcceptForSession,
                            ApprovalDecision::Decline,
                            ApprovalDecision::Cancel,
                        ],
                    },
                })
            }
            // MCP tool-call approvals are surfaced by Codex as generic
            // `ToolRequestUserInput` / `McpServerElicitationRequest` server
            // requests.  When the MCP approval marker is present, promote the
            // request to a first-class approval card so the user gets the same
            // Accept / Accept-for-session / Decline / Cancel affordance as
            // command and file approvals (spec §9.2).  Non-MCP-tool requests
            // fall through to the generic server-request path unchanged.
            CodexServerRequest::ToolRequestUserInput(params) => {
                match detect_mcp_tool_approval_from_user_input(params) {
                    Some(detected) => {
                        let (thread, turn) = self.server_request_scope(request, fallback_thread)?;
                        if let Some(turn) = self.explicit_or_active_turn(thread, turn) {
                            self.build_mcp_tool_approval_event(
                                id.clone(),
                                req_id,
                                thread,
                                turn,
                                detected,
                                McpToolApprovalTransport::RequestUserInput,
                            )
                        } else {
                            warn!(
                                %thread,
                                request_id = %req_id,
                                method = request.method(),
                                "surfacing MCP tool approval as generic server request because no turn id is available"
                            );
                            self.map_generic_server_request(
                                id.clone(),
                                req_id,
                                request,
                                fallback_thread,
                            )?
                        }
                    }
                    None => self.map_generic_server_request(
                        id.clone(),
                        req_id,
                        request,
                        fallback_thread,
                    )?,
                }
            }
            CodexServerRequest::McpServerElicitationRequest(params) => {
                match detect_mcp_tool_approval_from_elicitation(params) {
                    Some(detected) => {
                        let (thread, turn) = self.server_request_scope(request, fallback_thread)?;
                        if let Some(turn) = self.explicit_or_active_turn(thread, turn) {
                            self.build_mcp_tool_approval_event(
                                id.clone(),
                                req_id,
                                thread,
                                turn,
                                detected,
                                McpToolApprovalTransport::Elicitation,
                            )
                        } else {
                            warn!(
                                %thread,
                                request_id = %req_id,
                                method = request.method(),
                                "surfacing MCP tool approval as generic server request because no turn id is available"
                            );
                            self.map_generic_server_request(
                                id.clone(),
                                req_id,
                                request,
                                fallback_thread,
                            )?
                        }
                    }
                    None => self.map_generic_server_request(
                        id.clone(),
                        req_id,
                        request,
                        fallback_thread,
                    )?,
                }
            }
            _ => self.map_generic_server_request(id.clone(), req_id, request, fallback_thread)?,
        })
    }

    pub fn prepare_approval_response(
        &self,
        id: &ApprovalId,
        decision: &ApprovalDecision,
    ) -> Result<PreparedApprovalResponse, String> {
        let pending = self
            .pending_approval_responses
            .get(id)
            .ok_or_else(|| format!("no pending approval for id {id}"))?;
        let response = match pending {
            PendingApprovalResponse {
                request_id,
                thread,
                turn,
                kind: PendingApprovalResponseKind::Permissions { permissions },
            } => ApprovalResponse::from_parts(
                request_id.clone(),
                ApprovalResponseOwner {
                    thread: *thread,
                    turn: *turn,
                },
                map_permissions_approval_decision(decision, permissions.clone()),
            ),
            PendingApprovalResponse {
                request_id,
                thread,
                turn,
                kind: PendingApprovalResponseKind::LegacyReviewDecision,
            } => ApprovalResponse::from_parts(
                request_id.clone(),
                ApprovalResponseOwner {
                    thread: *thread,
                    turn: *turn,
                },
                map_legacy_review_decision(decision),
            ),
            PendingApprovalResponse {
                request_id,
                thread,
                turn,
                kind: PendingApprovalResponseKind::Decision,
            } => ApprovalResponse::from_parts(
                request_id.clone(),
                ApprovalResponseOwner {
                    thread: *thread,
                    turn: *turn,
                },
                ApprovalResponseBody::Result(map_approval_decision(decision)),
            ),
            PendingApprovalResponse {
                request_id,
                thread,
                turn,
                kind:
                    PendingApprovalResponseKind::McpToolCall {
                        transport,
                        question_id,
                    },
            } => ApprovalResponse::from_parts(
                request_id.clone(),
                ApprovalResponseOwner {
                    thread: *thread,
                    turn: *turn,
                },
                map_mcp_tool_approval_decision(decision, transport, question_id.as_deref()),
            ),
        };
        Ok(PreparedApprovalResponse {
            approval_id: id.clone(),
            response,
        })
    }

    pub fn commit_approval_response(&mut self, prepared: &PreparedApprovalResponse) -> bool {
        self.remove_exact_approval_response(prepared)
    }

    pub fn discard_approval_response(&mut self, prepared: &PreparedApprovalResponse) -> bool {
        self.remove_exact_approval_response(prepared)
    }

    fn remove_exact_approval_response(&mut self, prepared: &PreparedApprovalResponse) -> bool {
        let matches = self
            .pending_approval_responses
            .get(&prepared.approval_id)
            .is_some_and(|pending| pending.request_id == *prepared.request_id());
        if matches {
            self.pending_approval_responses
                .remove(&prepared.approval_id);
        }
        matches
    }

    pub fn pending_server_request(
        &self,
        id: &ServerRequestId,
    ) -> Result<PendingServerRequest, String> {
        self.pending_server_requests
            .get(id)
            .cloned()
            .ok_or_else(|| format!("no pending server request for id {id}"))
    }

    pub fn pending_approval_ids_for_thread(&self, thread: ThreadId) -> Vec<ApprovalId> {
        self.pending_approval_responses
            .iter()
            .filter_map(|(id, pending)| (pending.thread == thread).then_some(id.clone()))
            .collect()
    }

    pub fn pending_server_request_ids_for_thread(&self, thread: ThreadId) -> Vec<ServerRequestId> {
        self.pending_server_requests
            .iter()
            .filter_map(|(id, pending)| (pending.thread == thread).then_some(id.clone()))
            .collect()
    }

    pub fn resolve_server_request(&mut self, id: &ServerRequestId, request_id: &RequestId) -> bool {
        let matches = self
            .pending_server_requests
            .get(id)
            .is_some_and(|pending| pending.request_id == *request_id);
        if matches {
            self.pending_server_requests.remove(id);
        }
        matches
    }

    /// Build a first-class MCP tool-call approval event from a detected
    /// `ToolRequestUserInput` / `McpServerElicitationRequest`, registering a
    /// pending approval response so `respond_approval` can route the decision
    /// back to Codex in the correct wire shape.
    fn build_mcp_tool_approval_event(
        &mut self,
        request_id: RequestId,
        req_id: String,
        thread: ThreadId,
        turn: TurnId,
        detected: McpToolApprovalDetected,
        transport: McpToolApprovalTransport,
    ) -> Option<AgentEvent> {
        let approval_id = ApprovalId(req_id);
        self.pending_approval_responses.insert(
            approval_id.clone(),
            PendingApprovalResponse {
                request_id,
                thread,
                turn,
                kind: PendingApprovalResponseKind::McpToolCall {
                    transport,
                    question_id: detected.question_id.clone(),
                },
            },
        );
        Some(AgentEvent::ApprovalRequested {
            thread,
            turn,
            request: ApprovalRequest {
                id: approval_id,
                kind: ApprovalKind::McpToolCall {
                    server: detected.server.clone(),
                    tool_name: detected.tool_name.clone(),
                },
                reason: Some(detected.message.clone()),
                metadata: vec![],
                available: mcp_tool_approval_available_decisions(&detected),
            },
        })
    }

    /// Fallback path: a non-MCP-tool `ToolRequestUserInput` or
    /// `McpServerElicitationRequest` (or any unknown request) is surfaced as a
    /// generic pending server request, unchanged from the pre-promotion
    /// behaviour.
    fn map_generic_server_request(
        &mut self,
        id: RequestId,
        req_id: String,
        request: &CodexServerRequest,
        fallback_thread: ThreadId,
    ) -> MappingResult<Option<AgentEvent>> {
        let (thread, turn) = self.server_request_scope(request, fallback_thread)?;
        let server_request_id = ServerRequestId(req_id);
        self.pending_server_requests.insert(
            server_request_id.clone(),
            PendingServerRequest {
                request_id: id,
                thread,
                turn,
            },
        );
        Ok(Some(AgentEvent::ServerRequestReceived {
            thread,
            turn,
            request: GiskardServerRequest {
                id: server_request_id,
                method: request.method().to_owned(),
                params: server_request_params(request),
                received_at: Utc::now(),
            },
        }))
    }

    fn server_request_scope(
        &mut self,
        request: &CodexServerRequest,
        fallback_thread: ThreadId,
    ) -> MappingResult<(ThreadId, Option<TurnId>)> {
        Ok(match request {
            CodexServerRequest::ToolRequestUserInput(params) => {
                let thread = self.resolve_thread(&params.thread_id, fallback_thread)?;
                let turn = (!params.turn_id.is_empty())
                    .then(|| self.resolve_turn(thread, &params.turn_id));
                (thread, turn)
            }
            CodexServerRequest::ItemToolCall(params) => {
                let thread = self.resolve_thread(&params.thread_id, fallback_thread)?;
                let turn = (!params.turn_id.is_empty())
                    .then(|| self.resolve_turn(thread, &params.turn_id));
                (thread, turn)
            }
            CodexServerRequest::McpServerElicitationRequest(params) => {
                self.server_request_scope_from_meta(mcp_elicitation_meta(params), fallback_thread)?
            }
            CodexServerRequest::Unknown { params, .. } => {
                self.server_request_scope_from_meta(params.as_ref(), fallback_thread)?
            }
            _ => (fallback_thread, None),
        })
    }

    fn server_request_scope_from_meta(
        &mut self,
        meta: Option<&Value>,
        fallback_thread: ThreadId,
    ) -> MappingResult<(ThreadId, Option<TurnId>)> {
        let Some(meta) = meta.and_then(Value::as_object) else {
            return Ok((fallback_thread, None));
        };
        let native_thread = string_field(meta, "threadId")
            .or_else(|| string_field(meta, "thread_id"))
            .unwrap_or_default();
        let thread = self.resolve_thread(native_thread, fallback_thread)?;
        let turn = string_field(meta, "turnId")
            .or_else(|| string_field(meta, "turn_id"))
            .filter(|native| !native.is_empty())
            .map(|native| self.resolve_turn(thread, native));
        Ok((thread, turn))
    }

    fn thread_from_native_value(
        &self,
        native_value: Option<&Value>,
        fallback_thread: ThreadId,
    ) -> MappingResult<ThreadId> {
        let native = native_value.and_then(Value::as_str).unwrap_or_default();
        self.resolve_thread(native, fallback_thread)
    }
}

#[derive(Debug, Clone)]
pub struct PendingServerRequest {
    pub request_id: RequestId,
    pub thread: ThreadId,
    pub turn: Option<TurnId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApprovalResponseOwner {
    pub thread: ThreadId,
    pub turn: TurnId,
}

#[derive(Debug)]
pub struct PreparedApprovalResponse {
    pub approval_id: ApprovalId,
    pub response: ApprovalResponse,
}

impl PreparedApprovalResponse {
    pub fn request_id(&self) -> &RequestId {
        match &self.response {
            ApprovalResponse::Result { request_id, .. }
            | ApprovalResponse::Error { request_id, .. } => request_id,
        }
    }
}

#[derive(Debug)]
pub enum ApprovalResponse {
    Result {
        request_id: RequestId,
        owner: ApprovalResponseOwner,
        value: Value,
    },
    Error {
        request_id: RequestId,
        owner: ApprovalResponseOwner,
        code: i64,
        message: String,
    },
}

struct PendingApprovalResponse {
    request_id: RequestId,
    thread: ThreadId,
    turn: TurnId,
    kind: PendingApprovalResponseKind,
}

enum PendingApprovalResponseKind {
    Decision,
    Permissions {
        permissions: Value,
    },
    LegacyReviewDecision,
    /// MCP tool-call approval promoted from a generic server request.
    ///
    /// `transport` records whether Codex surfaced the approval as a
    /// `ToolRequestUserInput` (answer-based) or an
    /// `McpServerElicitationRequest` (meta-based) so the response can be built
    /// in the shape Codex expects.
    McpToolCall {
        transport: McpToolApprovalTransport,
        /// The requestUserInput question id, when applicable.  Codex keys the
        /// answer map by this id.
        question_id: Option<String>,
    },
}

/// How Codex transported the MCP tool approval prompt.
#[derive(Debug, Clone)]
enum McpToolApprovalTransport {
    /// `item/tool/requestUserInput` — response is an answer map keyed by
    /// question id with the chosen option label.
    RequestUserInput,
    /// `mcpServer/elicitation/request` — response is an action + optional
    /// `_meta.persist` marker that Codex reads to decide session/always scope.
    Elicitation,
}

enum ApprovalResponseBody {
    Result(Value),
    Error { code: i64, message: String },
}

impl ApprovalResponse {
    fn from_parts(
        request_id: RequestId,
        owner: ApprovalResponseOwner,
        body: ApprovalResponseBody,
    ) -> Self {
        match body {
            ApprovalResponseBody::Result(value) => Self::Result {
                request_id,
                owner,
                value,
            },
            ApprovalResponseBody::Error { code, message } => Self::Error {
                request_id,
                owner,
                code,
                message,
            },
        }
    }
}

// ---- Free functions ----

pub fn map_user_input(input: &giskard_core::user_input::UserInput) -> Vec<codex_codes::UserInput> {
    match input {
        giskard_core::user_input::UserInput::Text {
            text, attachments, ..
        } => {
            let mut input = Vec::new();
            if !text.is_empty() {
                input.push(codex_codes::UserInput::Text {
                    text: text.clone(),
                    text_elements: None,
                });
            }
            input.extend(attachments.iter().filter_map(|attachment| {
                if attachment.kind != giskard_core::AttachmentKind::Image {
                    return None;
                }
                Some(codex_codes::UserInput::Image {
                    detail: None,
                    image: codex_codes::UserInputImageReference::Inline {
                        url: format!(
                            "data:{};base64,{}",
                            attachment.mime_type, attachment.data_base64
                        ),
                    },
                })
            }));
            input
        }
    }
}

pub fn map_mode_to_collaboration_mode(mode: Mode) -> codex_codes::ModeKind {
    match mode {
        Mode::Plan => codex_codes::ModeKind::Plan,
        Mode::Build => codex_codes::ModeKind::Default,
    }
}

pub fn map_permission_preset_to_codex_approval(
    preset: PermissionPreset,
) -> codex_codes::AskForApproval {
    match preset {
        PermissionPreset::AskFirst => codex_codes::AskForApproval::OnRequest,
        PermissionPreset::AutoApprove => codex_codes::AskForApproval::OnRequest,
        PermissionPreset::FullAccess => codex_codes::AskForApproval::Never,
    }
}

pub fn map_permission_preset_to_codex_permissions(preset: PermissionPreset) -> &'static str {
    match preset {
        PermissionPreset::AskFirst => ":read-only",
        PermissionPreset::AutoApprove => ":workspace",
        PermissionPreset::FullAccess => ":danger-full-access",
    }
}

pub fn map_effort(effort: giskard_core::model::Effort) -> codex_codes::ReasoningEffort {
    // Reasoning efforts are model-defined strings on both sides, so this is a straight pass-through:
    // whatever a model advertised (via `model/list`) and the user selected goes back to Codex as-is.
    codex_codes::ReasoningEffort(effort.0)
}

fn map_permissions_approval_decision(
    decision: &ApprovalDecision,
    permissions: Value,
) -> ApprovalResponseBody {
    match decision {
        ApprovalDecision::Accept => ApprovalResponseBody::Result(serde_json::json!({
            "permissions": permissions,
            "scope": "turn",
        })),
        ApprovalDecision::AcceptForSession => ApprovalResponseBody::Result(serde_json::json!({
            "permissions": permissions,
            "scope": "session",
        })),
        ApprovalDecision::Decline => ApprovalResponseBody::Error {
            code: -32000,
            message: "Permissions request declined.".into(),
        },
        ApprovalDecision::Cancel => ApprovalResponseBody::Error {
            code: -32000,
            message: "Permissions request cancelled.".into(),
        },
        ApprovalDecision::AcceptWithExecPolicyAmendment { .. } => ApprovalResponseBody::Error {
            code: -32000,
            message: "Exec policy amendments are not valid for permissions requests.".into(),
        },
    }
}

fn map_legacy_review_decision(decision: &ApprovalDecision) -> ApprovalResponseBody {
    match decision {
        ApprovalDecision::Accept => {
            ApprovalResponseBody::Result(serde_json::json!({"decision": "approved"}))
        }
        ApprovalDecision::AcceptForSession => {
            ApprovalResponseBody::Result(serde_json::json!({"decision": "approved_for_session"}))
        }
        ApprovalDecision::Decline => {
            ApprovalResponseBody::Result(serde_json::json!({"decision": "denied"}))
        }
        ApprovalDecision::Cancel => {
            ApprovalResponseBody::Result(serde_json::json!({"decision": "abort"}))
        }
        ApprovalDecision::AcceptWithExecPolicyAmendment { amendment } => {
            ApprovalResponseBody::Result(serde_json::json!({
                "decision": {
                    "approved_execpolicy_amendment": {
                        "proposed_execpolicy_amendment": amendment,
                    },
                },
            }))
        }
    }
}

fn command_approval_metadata(
    workspace_root: &Path,
    params: &codex_codes::protocol::CommandExecutionRequestApprovalParams,
) -> Vec<ApprovalMetadata> {
    let mut metadata = Vec::new();
    if let Some(environment_id) = &params.environment_id {
        add_text_metadata(&mut metadata, "Environment", environment_id);
    }
    if let Some(cwd) = &params.cwd {
        add_path_metadata(&mut metadata, "Working directory", &cwd.0, false);
    }
    if let Some(context) = &params.network_approval_context {
        add_host_metadata(
            &mut metadata,
            "Network host",
            &context.host,
            Some(enum_string(&context.protocol)),
            None,
            None,
        );
    }
    if let Some(amendments) = &params.proposed_network_policy_amendments {
        for amendment in amendments {
            add_host_metadata(
                &mut metadata,
                &format!("Proposed network {}", enum_string(&amendment.action)),
                &amendment.host,
                None,
                None,
                None,
            );
        }
    }
    if let Some(amendment) = &params.proposed_execpolicy_amendment {
        let value = amendment
            .iter()
            .map(|part| part.trim())
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        add_text_metadata(&mut metadata, "Proposed exec policy", &value);
    }
    if let Some(actions) = &params.command_actions {
        for action in actions {
            add_command_action_metadata(&mut metadata, workspace_root, action);
        }
    }
    metadata
}

fn file_change_approval_metadata(
    workspace_root: &Path,
    params: &codex_codes::protocol::FileChangeRequestApprovalParams,
    changes: &[FileChangeEntry],
) -> Vec<ApprovalMetadata> {
    let mut metadata = Vec::new();
    if let Some(grant_root) = &params.grant_root {
        add_path_metadata(&mut metadata, "Grant root", grant_root, false);
    }
    for change in changes {
        add_workspace_path_metadata(
            &mut metadata,
            workspace_root,
            &format!("File {}", file_change_label(change.change)),
            &change.path.to_string_lossy(),
        );
    }
    metadata
}

fn permissions_approval_metadata(
    workspace_root: &Path,
    params: &codex_codes::protocol::PermissionsRequestApprovalParams,
) -> Vec<ApprovalMetadata> {
    let mut metadata = Vec::new();
    add_path_metadata(&mut metadata, "Working directory", &params.cwd.0, false);
    if let Some(environment_id) = &params.environment_id {
        add_text_metadata(&mut metadata, "Environment", environment_id);
    }
    add_permission_profile_metadata(&mut metadata, workspace_root, &params.permissions);
    metadata
}

fn legacy_exec_approval_metadata(
    workspace_root: &Path,
    params: &codex_codes::protocol::ExecCommandApprovalParams,
) -> Vec<ApprovalMetadata> {
    let mut metadata = Vec::new();
    for parsed in &params.parsed_cmd {
        add_parsed_command_metadata(&mut metadata, workspace_root, parsed);
    }
    metadata
}

fn legacy_patch_approval_metadata(
    workspace_root: &Path,
    params: &codex_codes::protocol::ApplyPatchApprovalParams,
) -> Vec<ApprovalMetadata> {
    let mut metadata = Vec::new();
    if let Some(grant_root) = &params.grant_root {
        add_path_metadata(&mut metadata, "Grant root", grant_root, false);
    }
    for (path, change) in &params.file_changes {
        add_workspace_path_metadata(
            &mut metadata,
            workspace_root,
            &format!(
                "File {}",
                file_change_label(legacy_file_change_kind(change))
            ),
            path,
        );
        if let codex_codes::protocol::FileChange::Update {
            move_path: Some(move_path),
            ..
        } = change
        {
            add_workspace_path_metadata(&mut metadata, workspace_root, "Move target", move_path);
        }
    }
    metadata
}

fn command_approval_preview(
    params: &codex_codes::protocol::CommandExecutionRequestApprovalParams,
) -> String {
    params
        .command_actions
        .as_ref()
        .and_then(|actions| actions.iter().find_map(command_action_command))
        .or_else(|| params.command.clone())
        .unwrap_or_default()
}

fn command_action_command(action: &codex_codes::protocol::CommandAction) -> Option<String> {
    let command = match action {
        codex_codes::protocol::CommandAction::Read { command, .. }
        | codex_codes::protocol::CommandAction::ListFiles { command, .. }
        | codex_codes::protocol::CommandAction::Search { command, .. }
        | codex_codes::protocol::CommandAction::Unknown { command } => command,
    };
    (!command.trim().is_empty()).then(|| command.clone())
}

fn add_command_action_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    workspace_root: &Path,
    action: &codex_codes::protocol::CommandAction,
) {
    match action {
        codex_codes::protocol::CommandAction::Read { name, path, .. } => {
            add_workspace_path_metadata(metadata, workspace_root, "Read path", &path.0);
            add_text_metadata(metadata, "Read name", name);
        }
        codex_codes::protocol::CommandAction::ListFiles { path, .. } => {
            if let Some(path) = path {
                add_workspace_path_metadata(metadata, workspace_root, "List path", path);
            }
        }
        codex_codes::protocol::CommandAction::Search { path, query, .. } => {
            if let Some(path) = path {
                add_workspace_path_metadata(metadata, workspace_root, "Search path", path);
            }
            if let Some(query) = query {
                add_text_metadata(metadata, "Search query", query);
            }
        }
        codex_codes::protocol::CommandAction::Unknown { .. } => {}
    }
}

/// Most file names a run of consecutive reads lists before it collapses the rest into `+N`.
const COMMAND_TITLE_READ_NAMES: usize = 3;

/// A short title for a command from Codex's parse of it: "Read a.rs, b.rs · Search \"foo\" in src".
/// Codex sends no description of its own, so only a command whose every action it recognized gets
/// a title; any `Unknown` action leaves the raw command line as the row's title.
fn command_title_from_actions(actions: &[codex_codes::protocol::CommandAction]) -> Option<String> {
    use codex_codes::protocol::CommandAction;

    let mut fragments: Vec<String> = Vec::new();
    let mut reads: Vec<&str> = Vec::new();
    let flush_reads = |reads: &mut Vec<&str>, fragments: &mut Vec<String>| {
        if reads.is_empty() {
            return;
        }
        let shown = reads
            .iter()
            .take(COMMAND_TITLE_READ_NAMES)
            .copied()
            .collect::<Vec<_>>()
            .join(", ");
        let hidden = reads.len().saturating_sub(COMMAND_TITLE_READ_NAMES);
        fragments.push(if hidden > 0 {
            format!("Read {shown} +{hidden}")
        } else {
            format!("Read {shown}")
        });
        reads.clear();
    };
    for action in actions {
        match action {
            CommandAction::Read { name, path, .. } => {
                let name = Some(name.trim())
                    .filter(|name| !name.is_empty())
                    .or_else(|| Some(path.0.trim()).filter(|path| !path.is_empty()))?;
                reads.push(name);
            }
            CommandAction::ListFiles { path, .. } => {
                flush_reads(&mut reads, &mut fragments);
                let path = path.as_deref().map(str::trim).filter(|p| !p.is_empty());
                fragments.push(format!("List {}", path.unwrap_or(".")));
            }
            CommandAction::Search { path, query, .. } => {
                flush_reads(&mut reads, &mut fragments);
                let mut fragment = String::from("Search");
                if let Some(query) = query.as_deref().map(str::trim).filter(|q| !q.is_empty()) {
                    fragment.push_str(&format!(" \"{query}\""));
                }
                if let Some(path) = path.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
                    fragment.push_str(&format!(" in {path}"));
                }
                fragments.push(fragment);
            }
            CommandAction::Unknown { .. } => return None,
        }
    }
    flush_reads(&mut reads, &mut fragments);
    command_description(Some(&fragments.join(" · ")))
}

fn add_parsed_command_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    workspace_root: &Path,
    parsed: &codex_codes::protocol::ParsedCommand,
) {
    match parsed {
        codex_codes::protocol::ParsedCommand::Read { name, path, .. } => {
            add_workspace_path_metadata(metadata, workspace_root, "Read path", path);
            add_text_metadata(metadata, "Read name", name);
        }
        codex_codes::protocol::ParsedCommand::List_files { path, .. } => {
            if let Some(path) = path {
                add_workspace_path_metadata(metadata, workspace_root, "List path", path);
            }
        }
        codex_codes::protocol::ParsedCommand::Search { path, query, .. } => {
            if let Some(path) = path {
                add_workspace_path_metadata(metadata, workspace_root, "Search path", path);
            }
            if let Some(query) = query {
                add_text_metadata(metadata, "Search query", query);
            }
        }
        codex_codes::protocol::ParsedCommand::Unknown { .. } => {}
    }
}

fn add_permission_profile_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    workspace_root: &Path,
    permissions: &codex_codes::protocol::RequestPermissionProfile,
) {
    if let Some(file_system) = &permissions.file_system {
        add_file_system_permissions_metadata(metadata, workspace_root, file_system);
    }
    if let Some(network) = &permissions.network
        && let Some(enabled) = network.enabled
    {
        add_text_metadata(
            metadata,
            "Network access",
            if enabled { "enabled" } else { "disabled" },
        );
    }
}

fn add_file_system_permissions_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    workspace_root: &Path,
    file_system: &codex_codes::protocol::AdditionalFileSystemPermissions,
) {
    if let Some(entries) = &file_system.entries {
        for entry in entries {
            let label = format!("Filesystem {}", enum_string(&entry.access));
            add_file_system_path_metadata(metadata, workspace_root, &label, &entry.path);
        }
    }
    if let Some(read_paths) = &file_system.read {
        for path in read_paths {
            add_workspace_path_metadata(metadata, workspace_root, "Filesystem read", &path.0);
        }
    }
    if let Some(write_paths) = &file_system.write {
        for path in write_paths {
            add_workspace_path_metadata(metadata, workspace_root, "Filesystem write", &path.0);
        }
    }
    if let Some(depth) = file_system.glob_scan_max_depth {
        add_text_metadata(metadata, "Glob scan max depth", &depth.to_string());
    }
}

fn add_file_system_path_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    workspace_root: &Path,
    label: &str,
    path: &codex_codes::protocol::FileSystemPath,
) {
    match path {
        codex_codes::protocol::FileSystemPath::Path { path } => {
            add_workspace_path_metadata(metadata, workspace_root, label, &path.0);
        }
        codex_codes::protocol::FileSystemPath::Glob_pattern { pattern } => {
            add_text_metadata(metadata, label, &format!("glob: {pattern}"));
        }
        codex_codes::protocol::FileSystemPath::Special { value } => {
            add_text_metadata(metadata, label, &format!("special: {}", enum_string(value)));
        }
    }
}

fn request_id_to_string(id: &RequestId) -> String {
    match id {
        RequestId::Integer(i) => i.to_string(),
        RequestId::String(s) => s.clone(),
    }
}

fn protocol_request_id_to_string(id: &codex_codes::protocol::RequestId) -> String {
    match id {
        codex_codes::protocol::RequestId::Variant0(s) => s.clone(),
        codex_codes::protocol::RequestId::Variant1(i) => i.to_string(),
    }
}

fn legacy_command_preview(command: &[String]) -> String {
    command
        .iter()
        .filter(|part| !part.trim().is_empty())
        .map(|part| {
            if part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_./:@%+=,-".contains(c))
            {
                part.clone()
            } else {
                serde_json::to_string(part).unwrap_or_else(|_| part.clone())
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn legacy_patch_preview_path(params: &codex_codes::protocol::ApplyPatchApprovalParams) -> PathBuf {
    if let Some(grant_root) = params.grant_root.as_ref().filter(|s| !s.trim().is_empty()) {
        return PathBuf::from(grant_root);
    }
    params
        .file_changes
        .keys()
        .next()
        .map(PathBuf::from)
        .unwrap_or_default()
}

fn legacy_file_change_kind(change: &codex_codes::protocol::FileChange) -> FileChangeKind {
    match change {
        codex_codes::protocol::FileChange::Add { .. } => FileChangeKind::Created,
        codex_codes::protocol::FileChange::Delete { .. } => FileChangeKind::Deleted,
        codex_codes::protocol::FileChange::Update { .. } => FileChangeKind::Modified,
    }
}

fn add_text_metadata(metadata: &mut Vec<ApprovalMetadata>, label: &str, value: &str) {
    let value = value.trim();
    if value.is_empty() {
        return;
    }
    metadata.push(ApprovalMetadata::Text {
        label: label.into(),
        value: value.into(),
    });
}

fn add_workspace_path_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    workspace_root: &Path,
    label: &str,
    path: &str,
) {
    add_path_metadata(
        metadata,
        label,
        path,
        source_link_for_path(workspace_root, path),
    );
}

fn add_path_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    label: &str,
    path: &str,
    source_link: bool,
) {
    let path = path.trim();
    if path.is_empty() {
        return;
    }
    metadata.push(ApprovalMetadata::Path {
        label: label.into(),
        path: PathBuf::from(path),
        source_link,
    });
}

fn source_link_for_path(workspace_root: &Path, path: &str) -> bool {
    let path = path.trim();
    if path.is_empty() {
        return false;
    }
    let Ok(root) = std::fs::canonicalize(workspace_root) else {
        return false;
    };
    let path = Path::new(path);
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        workspace_root.join(path)
    };
    let Ok(metadata) = std::fs::metadata(&candidate) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    std::fs::canonicalize(candidate)
        .map(|path| path.starts_with(root))
        .unwrap_or(false)
}

fn add_host_metadata(
    metadata: &mut Vec<ApprovalMetadata>,
    label: &str,
    host: &str,
    protocol: Option<String>,
    port: Option<i64>,
    target: Option<String>,
) {
    let host = host.trim();
    if host.is_empty() {
        return;
    }
    metadata.push(ApprovalMetadata::Host {
        label: label.into(),
        host: host.into(),
        protocol: protocol.filter(|value| !value.trim().is_empty()),
        port,
        target: target.filter(|value| !value.trim().is_empty()),
    });
}

fn server_request_params(request: &CodexServerRequest) -> Value {
    match request {
        CodexServerRequest::ToolRequestUserInput(params) => to_json_value(params),
        CodexServerRequest::McpServerElicitationRequest(params) => to_json_value(params),
        CodexServerRequest::ItemToolCall(params) => to_json_value(params),
        CodexServerRequest::ChatgptAuthTokensRefresh(params) => to_json_value(params),
        CodexServerRequest::AttestationGenerate(params) => to_json_value(params),
        CodexServerRequest::Unknown { params, .. } => params.clone().unwrap_or(Value::Null),
        CodexServerRequest::CmdExecApproval(params) => to_json_value(params),
        CodexServerRequest::FileChangeApproval(params) => to_json_value(params),
        CodexServerRequest::PermissionsRequestApproval(params) => to_json_value(params),
        CodexServerRequest::ApplyPatchApproval(params) => to_json_value(params),
        CodexServerRequest::ExecCommandApproval(params) => to_json_value(params),
    }
}

fn mcp_elicitation_meta(
    params: &codex_codes::protocol::McpServerElicitationRequestParams,
) -> Option<&Value> {
    match params {
        codex_codes::protocol::McpServerElicitationRequestParams::Form { _meta, .. }
        | codex_codes::protocol::McpServerElicitationRequestParams::OpenaiForm { _meta, .. }
        | codex_codes::protocol::McpServerElicitationRequestParams::OpenAiElicitationForm {
            _meta,
            ..
        }
        | codex_codes::protocol::McpServerElicitationRequestParams::Url { _meta, .. } => {
            _meta.as_ref()
        }
    }
}

fn string_field<'a>(map: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    map.get(key)
        .and_then(Value::as_str)
        .and_then(trimmed_non_empty)
}

fn to_json_value<T: Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap_or_else(|error| {
        json!({
            "serializationError": error.to_string(),
        })
    })
}

pub fn map_approval_decision(decision: &ApprovalDecision) -> Value {
    match decision {
        ApprovalDecision::Accept => serde_json::json!({"decision": "accept"}),
        ApprovalDecision::AcceptForSession => {
            serde_json::json!({"decision": "acceptForSession"})
        }
        ApprovalDecision::Decline => serde_json::json!({"decision": "decline"}),
        ApprovalDecision::Cancel => serde_json::json!({"decision": "cancel"}),
        ApprovalDecision::AcceptWithExecPolicyAmendment { amendment } => {
            serde_json::json!({
                "decision": {
                    "acceptWithExecpolicyAmendment": {
                        "execpolicy_amendment": amendment,
                    },
                },
            })
        }
    }
}

// ---- MCP tool-call approval detection & response building (spec §9.2) ----

/// Information extracted from a detected MCP tool approval request.
#[derive(Debug, Clone)]
struct McpToolApprovalDetected {
    /// Best-effort MCP server name.  May be empty when Codex did not include it.
    server: String,
    /// Best-effort tool name.  May fall back to a title or empty string.
    tool_name: String,
    /// Human-readable approval prompt message.
    message: String,
    /// Whether Codex offered a session-scoped "remember" option.
    allow_session_remember: bool,
    /// `requestUserInput` only: the question id Codex expects the answer keyed by.
    question_id: Option<String>,
}

/// Detect an MCP tool-call approval from a `ToolRequestUserInput` request.
///
/// Codex builds the question with header `"Approve app tool call?"` and option
/// labels `"Allow"` / `"Allow for this session"` / `"Cancel"`.  The server and
/// tool name are not structured fields here, so we extract them best-effort from
/// the question text (`Allow <server> to run tool "<tool>"?`).
fn detect_mcp_tool_approval_from_user_input(
    params: &codex_codes::protocol::ToolRequestUserInputParams,
) -> Option<McpToolApprovalDetected> {
    let question = params.questions.first()?;
    if question.header != MCP_TOOL_APPROVAL_QUESTION_HEADER {
        return None;
    }
    let options = question.options.as_deref().unwrap_or(&[]);
    let allow_session_remember = options
        .iter()
        .any(|o| o.label == MCP_TOOL_APPROVAL_LABEL_ACCEPT_FOR_SESSION);
    let (server, tool_name) = parse_mcp_tool_approval_question(&question.question);
    Some(McpToolApprovalDetected {
        server,
        tool_name,
        message: question.question.clone(),
        allow_session_remember,
        question_id: Some(question.id.clone()),
    })
}

/// Detect an MCP tool-call approval from an `McpServerElicitationRequest`.
///
/// The elicitation `_meta` carries `codex_approval_kind: "mcp_tool_call"` and
/// optionally `persist: "session"` / `persist: ["session", "always"]` plus
/// `tool_name`.  The server name is not a structured field in the vendored
/// protocol params, so we extract it best-effort from the message text.
fn detect_mcp_tool_approval_from_elicitation(
    params: &codex_codes::protocol::McpServerElicitationRequestParams,
) -> Option<McpToolApprovalDetected> {
    let meta = mcp_elicitation_meta(params)?.as_object()?;
    let kind = meta.get(MCP_APPROVAL_KIND_KEY).and_then(Value::as_str)?;
    if kind != MCP_APPROVAL_KIND_MCP_TOOL_CALL {
        return None;
    }
    let tool_name = meta
        .get("tool_name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let allow_session_remember = match meta.get(MCP_APPROVAL_PERSIST_KEY) {
        Some(Value::String(s)) => *s == MCP_APPROVAL_PERSIST_SESSION,
        Some(Value::Array(arr)) => arr
            .iter()
            .any(|v| v.as_str() == Some(MCP_APPROVAL_PERSIST_SESSION)),
        _ => false,
    };
    let message = match params {
        codex_codes::protocol::McpServerElicitationRequestParams::Form { message, .. }
        | codex_codes::protocol::McpServerElicitationRequestParams::OpenaiForm {
            message, ..
        }
        | codex_codes::protocol::McpServerElicitationRequestParams::OpenAiElicitationForm {
            message,
            ..
        }
        | codex_codes::protocol::McpServerElicitationRequestParams::Url { message, .. } => {
            message.clone()
        }
    };
    let (parsed_server, parsed_tool) = parse_mcp_tool_approval_question(&message);
    let server = parsed_server;
    let tool_name = if tool_name.is_empty() {
        parsed_tool
    } else {
        tool_name
    };
    Some(McpToolApprovalDetected {
        server,
        tool_name,
        message,
        allow_session_remember,
        question_id: None,
    })
}

/// Parse `Allow <server> to run tool "<tool>"?` into `(server, tool)`.
/// Falls back to empty strings when the message shape is unrecognized.
fn parse_mcp_tool_approval_question(question: &str) -> (String, String) {
    // "Allow <actor> to run tool "<tool>"?"
    let after_allow = question.strip_prefix("Allow ").unwrap_or(question);
    if let Some(tool_idx) = after_allow.rfind(r#" to run tool ""#) {
        let server = after_allow[..tool_idx].to_owned();
        let rest = &after_allow[tool_idx + r#" to run tool ""#.len()..];
        // Strip trailing "?" or ""?" then the closing quote.
        let tool = rest
            .strip_suffix(r#""?"#)
            .or_else(|| rest.strip_suffix(r#"""#))
            .or_else(|| rest.strip_suffix('"'))
            .unwrap_or(rest)
            .to_owned();
        return (server, tool);
    }
    (String::new(), String::new())
}

/// Decisions the approval card should offer for an MCP tool approval.
/// `AcceptForSession` is only offered when Codex advertised it.
fn mcp_tool_approval_available_decisions(
    detected: &McpToolApprovalDetected,
) -> Vec<ApprovalDecision> {
    let mut available = vec![
        ApprovalDecision::Accept,
        ApprovalDecision::Decline,
        ApprovalDecision::Cancel,
    ];
    if detected.allow_session_remember {
        available.insert(1, ApprovalDecision::AcceptForSession);
    }
    available
}

/// Build the wire response Codex expects for an MCP tool approval decision.
///
/// `RequestUserInput` responses are an answer map keyed by question id with the
/// chosen option label.  `Elicitation` responses are `{action, _meta?, content?}`
/// where `_meta.persist = "session"` signals `AcceptForSession`.
fn map_mcp_tool_approval_decision(
    decision: &ApprovalDecision,
    transport: &McpToolApprovalTransport,
    question_id: Option<&str>,
) -> ApprovalResponseBody {
    match transport {
        McpToolApprovalTransport::RequestUserInput => {
            let label = match decision {
                ApprovalDecision::Accept => MCP_TOOL_APPROVAL_LABEL_ACCEPT,
                ApprovalDecision::AcceptForSession => MCP_TOOL_APPROVAL_LABEL_ACCEPT_FOR_SESSION,
                ApprovalDecision::Decline | ApprovalDecision::Cancel => {
                    MCP_TOOL_APPROVAL_LABEL_CANCEL
                }
                ApprovalDecision::AcceptWithExecPolicyAmendment { .. } => {
                    MCP_TOOL_APPROVAL_LABEL_ACCEPT
                }
            };
            let answers = match question_id {
                Some(qid) => {
                    let mut map = serde_json::Map::new();
                    map.insert(qid.to_owned(), json!({ "answers": [label] }));
                    serde_json::Value::Object(map)
                }
                None => json!({}),
            };
            ApprovalResponseBody::Result(json!({ "answers": answers }))
        }
        McpToolApprovalTransport::Elicitation => match decision {
            ApprovalDecision::Accept => ApprovalResponseBody::Result(json!({
                "action": "accept",
                "content": {},
            })),
            ApprovalDecision::AcceptForSession => ApprovalResponseBody::Result(json!({
                "action": "accept",
                "content": {},
                "_meta": { MCP_APPROVAL_PERSIST_KEY: MCP_APPROVAL_PERSIST_SESSION },
            })),
            ApprovalDecision::Decline => {
                ApprovalResponseBody::Result(json!({ "action": "decline" }))
            }
            ApprovalDecision::Cancel => ApprovalResponseBody::Result(json!({ "action": "cancel" })),
            ApprovalDecision::AcceptWithExecPolicyAmendment { .. } => {
                ApprovalResponseBody::Result(json!({
                    "action": "accept",
                    "content": {},
                }))
            }
        },
    }
}

fn format_permissions_detail(permissions: &Value) -> String {
    let mut parts = Vec::new();
    if let Some(file_system) = permissions.get("fileSystem").filter(|v| !v.is_null()) {
        parts.push(format!("fileSystem: {file_system}"));
    }
    if let Some(network) = permissions.get("network").filter(|v| !v.is_null()) {
        parts.push(format!("network: {network}"));
    }
    if parts.is_empty() {
        permissions.to_string()
    } else {
        parts.join("; ")
    }
}

/// Map a finished Codex turn to the neutral status, keeping `turn.error` as the message.
///
/// Codex fills `turn.error` on failed turns and, since Guardian's `tooManyDenials` circuit breaker,
/// on interrupted ones too; without it an auto-review stop looks like a plain user interrupt.
/// A completed turn's message stays empty even if Codex attached an error to it.
fn map_turn_status(turn: &codex_codes::Turn) -> TurnStatus {
    let message = || {
        turn.error
            .as_ref()
            .map(|err| compose_turn_error(err, false))
    };
    match turn.status {
        codex_codes::TurnStatus::Interrupted => TurnStatus {
            kind: TurnStatusKind::Interrupted,
            message: message(),
        },
        codex_codes::TurnStatus::Failed => TurnStatus {
            kind: TurnStatusKind::Failed,
            message: message(),
        },
        _ => TurnStatus {
            kind: TurnStatusKind::Completed,
            message: None,
        },
    }
}

/// Convert a Codex `TokenUsageBreakdown` into the neutral `TokenUsage` (spec §10.1).
///
/// `input`/`output`/`total` map to Codex's `input_tokens`/`output_tokens`/`total_tokens`
/// (cached-input and reasoning-output sub-counts are folded into those totals by Codex and are
/// not tracked separately in v1).
fn breakdown_to_usage(b: &codex_codes::protocol::TokenUsageBreakdown) -> TokenUsage {
    TokenUsage {
        input: b.input_tokens.max(0) as u64,
        output: b.output_tokens.max(0) as u64,
        total: b.total_tokens.max(0) as u64,
    }
}

/// Extract the native item id string from a Codex `ThreadItem`.
fn thread_item_id(item: &codex_codes::ThreadItem) -> String {
    thread_item_id_ref(item).to_owned()
}

fn thread_item_id_ref(item: &codex_codes::ThreadItem) -> &str {
    match &item.payload {
        codex_codes::ThreadItemPayload::UserMessage { id, .. }
        | codex_codes::ThreadItemPayload::HookPrompt { id, .. }
        | codex_codes::ThreadItemPayload::AgentMessage { id, .. }
        | codex_codes::ThreadItemPayload::Plan { id, .. }
        | codex_codes::ThreadItemPayload::Reasoning { id, .. }
        | codex_codes::ThreadItemPayload::CommandExecution { id, .. }
        | codex_codes::ThreadItemPayload::FileChange { id, .. }
        | codex_codes::ThreadItemPayload::McpToolCall { id, .. }
        | codex_codes::ThreadItemPayload::DynamicToolCall { id, .. }
        | codex_codes::ThreadItemPayload::CollabAgentToolCall { id, .. }
        | codex_codes::ThreadItemPayload::SubAgentActivity { id, .. }
        | codex_codes::ThreadItemPayload::WebSearch { id, .. }
        | codex_codes::ThreadItemPayload::ImageView { id, .. }
        | codex_codes::ThreadItemPayload::Sleep { id, .. }
        | codex_codes::ThreadItemPayload::ImageGeneration { id, .. }
        | codex_codes::ThreadItemPayload::EnteredReviewMode { id, .. }
        | codex_codes::ThreadItemPayload::ExitedReviewMode { id, .. }
        | codex_codes::ThreadItemPayload::ContextCompaction { id, .. }
        | codex_codes::ThreadItemPayload::FunctionCallOutput { id, .. } => id,
    }
}

#[cfg(test)]
fn notification_item_id(notification: &Notification) -> Option<&str> {
    if let Some(item) = notification.thread_item() {
        return Some(thread_item_id_ref(item));
    }
    match notification {
        Notification::AgentMessageDelta(n) => Some(&n.item_id),
        Notification::CmdOutputDelta(n) => Some(&n.item_id),
        Notification::FileChangeOutputDelta(n) => Some(&n.item_id),
        Notification::FileChangePatchUpdated(n) => Some(&n.item_id),
        Notification::ReasoningDelta(n) => Some(&n.item_id),
        Notification::ReasoningTextDelta(n) => Some(&n.item_id),
        Notification::PlanDelta(n) => Some(&n.item_id),
        Notification::McpToolCallProgress(n) => Some(&n.item_id),
        Notification::ReasoningSummaryPartAdded(n) => Some(&n.item_id),
        _ => None,
    }
}

#[cfg(test)]
fn notification_request_id(notification: &Notification) -> Option<String> {
    let Notification::ServerRequestResolved(notification) = notification else {
        return None;
    };
    Some(protocol_request_id_to_string(&notification.request_id))
}

#[cfg(test)]
struct NativeMessageScope<'a> {
    turn_id: Option<&'a str>,
    item_id: Option<&'a str>,
}

#[cfg(test)]
fn server_request_native_scope(request: &CodexServerRequest) -> NativeMessageScope<'_> {
    let direct = |turn_id, item_id| NativeMessageScope {
        turn_id: trimmed_non_empty(turn_id),
        item_id: trimmed_non_empty(item_id),
    };
    match request {
        CodexServerRequest::CmdExecApproval(params) => direct(&params.turn_id, &params.item_id),
        CodexServerRequest::FileChangeApproval(params) => direct(&params.turn_id, &params.item_id),
        CodexServerRequest::ToolRequestUserInput(params) => {
            direct(&params.turn_id, &params.item_id)
        }
        CodexServerRequest::McpServerElicitationRequest(params) => {
            native_scope_from_value(mcp_elicitation_meta(params))
        }
        CodexServerRequest::PermissionsRequestApproval(params) => {
            direct(&params.turn_id, &params.item_id)
        }
        CodexServerRequest::ItemToolCall(params) => direct(&params.turn_id, ""),
        CodexServerRequest::AttestationGenerate(params) => {
            native_scope_from_fields(Some(&params.extra))
        }
        CodexServerRequest::Unknown { params, .. } => native_scope_from_value(params.as_ref()),
        CodexServerRequest::ChatgptAuthTokensRefresh(_)
        | CodexServerRequest::ApplyPatchApproval(_)
        | CodexServerRequest::ExecCommandApproval(_) => NativeMessageScope {
            turn_id: None,
            item_id: None,
        },
    }
}

#[cfg(test)]
fn native_scope_from_value(value: Option<&Value>) -> NativeMessageScope<'_> {
    native_scope_from_fields(value.and_then(Value::as_object))
}

#[cfg(test)]
fn native_scope_from_fields(
    fields: Option<&serde_json::Map<String, Value>>,
) -> NativeMessageScope<'_> {
    let meta = fields
        .and_then(|fields| fields.get("_meta"))
        .and_then(Value::as_object);
    let value = |camel: &str, snake: &str| {
        fields
            .and_then(|fields| string_field(fields, camel).or_else(|| string_field(fields, snake)))
            .or_else(|| {
                meta.and_then(|meta| {
                    string_field(meta, camel).or_else(|| string_field(meta, snake))
                })
            })
    };
    NativeMessageScope {
        turn_id: value("turnId", "turn_id"),
        item_id: value("itemId", "item_id"),
    }
}

/// Returns the native item id, Giskard `ItemKind`, and any start-time metadata for an item.
fn map_thread_item_start(
    item: &codex_codes::ThreadItem,
    started_at_ms: i64,
) -> (
    String,
    ItemKind,
    Option<CommandExecutionStart>,
    Option<ToolCallStart>,
) {
    // Codex reports 0 when it has no start time; the adapter's clock is the next best, and a start
    // time is required (`CommandExecutionStart::started_at_ms`).
    let started_at_ms = if started_at_ms > 0 {
        started_at_ms
    } else {
        Utc::now().timestamp_millis()
    };
    let kind = match &item.payload {
        codex_codes::ThreadItemPayload::UserMessage { .. } => ItemKind::UserMessage,
        codex_codes::ThreadItemPayload::AgentMessage { .. }
        | codex_codes::ThreadItemPayload::Plan { .. } => ItemKind::AgentMessage,
        codex_codes::ThreadItemPayload::Reasoning { .. } => ItemKind::Reasoning,
        codex_codes::ThreadItemPayload::CommandExecution { .. } => ItemKind::CommandExecution,
        codex_codes::ThreadItemPayload::FileChange { .. } => ItemKind::FileChange,
        codex_codes::ThreadItemPayload::McpToolCall { .. }
        | codex_codes::ThreadItemPayload::DynamicToolCall { .. }
        | codex_codes::ThreadItemPayload::CollabAgentToolCall { .. }
        | codex_codes::ThreadItemPayload::FunctionCallOutput { .. } => ItemKind::ToolCall,
        codex_codes::ThreadItemPayload::HookPrompt { .. }
        | codex_codes::ThreadItemPayload::SubAgentActivity { .. }
        | codex_codes::ThreadItemPayload::WebSearch { .. }
        | codex_codes::ThreadItemPayload::ImageView { .. }
        | codex_codes::ThreadItemPayload::Sleep { .. }
        | codex_codes::ThreadItemPayload::ImageGeneration { .. }
        | codex_codes::ThreadItemPayload::EnteredReviewMode { .. }
        | codex_codes::ThreadItemPayload::ExitedReviewMode { .. }
        | codex_codes::ThreadItemPayload::ContextCompaction { .. } => ItemKind::Activity,
    };
    let command = match &item.payload {
        codex_codes::ThreadItemPayload::CommandExecution {
            command,
            command_actions,
            cwd,
            process_id,
            status,
            ..
        } => Some(CommandExecutionStart {
            description: command_title_from_actions(command_actions),
            command: command.clone(),
            cwd: json_display(cwd),
            status: Some(command_status_string(status)),
            process_id: process_id.clone(),
            started_at_ms,
        }),
        _ => None,
    };
    let tool = match &item.payload {
        codex_codes::ThreadItemPayload::McpToolCall {
            server,
            tool,
            arguments,
            status,
            ..
        } => Some(ToolCallStart {
            description: None,
            name: tool.clone(),
            input: arguments.clone(),
            server: Some(server.clone()),
            status: Some(tool_status_string(status)),
            metadata: None,
            subagent: None,
            started_at_ms,
        }),
        codex_codes::ThreadItemPayload::DynamicToolCall {
            tool,
            arguments,
            status,
            namespace,
            ..
        } => Some(ToolCallStart {
            description: None,
            name: tool.clone(),
            input: arguments.clone(),
            server: namespace.clone(),
            status: Some(tool_status_string(status)),
            metadata: None,
            subagent: None,
            started_at_ms,
        }),
        codex_codes::ThreadItemPayload::CollabAgentToolCall {
            tool,
            status,
            prompt,
            model,
            agents_states,
            receiver_thread_ids,
            ..
        } => Some(ToolCallStart {
            description: None,
            name: json_display(tool),
            input: json!({
                "prompt": prompt,
                "model": model,
            }),
            server: Some("collab-agent".into()),
            status: Some(json_display(status)),
            metadata: None,
            subagent: collab_agent_link(
                tool,
                agents_states,
                receiver_thread_ids,
                prompt.as_deref(),
            ),
            started_at_ms,
        }),
        _ => None,
    };
    (thread_item_id(item), kind, command, tool)
}

/// The input id a `UserMessage` echoes as `clientId`: the `clientUserMessageId` Giskard sent with
/// `turn/start` or `turn/steer` (spec IN4). Absent for input Giskard did not submit (a synthetic
/// prompt, another client's turn without one). One that is not a canonical v4 UUID cannot be an id
/// Giskard minted and is left out. Another client's v4 id (the Codex TUI sends those) does parse;
/// that is harmless, since no browser entry names it.
fn echoed_input_id(client_id: Option<&str>, harness_item_id: &str) -> Option<InputId> {
    let client_id = client_id?;
    match client_id.parse::<InputId>() {
        Ok(input_id) => Some(input_id),
        Err(error) => {
            debug!(
                harness_item_id,
                client_id,
                %error,
                "user message echoes a clientId that is not a v4 UUID; leaving it out"
            );
            None
        }
    }
}

fn map_thread_item_complete(
    item: &codex_codes::ThreadItem,
    id: ItemId,
    harness_item_id: String,
    completed_at_ms: i64,
) -> Item {
    let payload = match &item.payload {
        codex_codes::ThreadItemPayload::UserMessage {
            content, client_id, ..
        } => {
            let text = content
                .iter()
                .filter_map(|c| match c {
                    codex_codes::UserInput::Text { text, .. } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            ItemPayload::UserMessage {
                text,
                input_id: echoed_input_id(client_id.as_deref(), &harness_item_id),
                failure: None,
            }
        }
        codex_codes::ThreadItemPayload::AgentMessage { text, .. } => {
            ItemPayload::AgentMessage { text: text.clone() }
        }
        codex_codes::ThreadItemPayload::Plan { text, .. } => {
            ItemPayload::AgentMessage { text: text.clone() }
        }
        codex_codes::ThreadItemPayload::Reasoning {
            content, summary, ..
        } => {
            let text = summary
                .as_ref()
                .or(content.as_ref())
                .map(|s| s.join("\n"))
                .unwrap_or_default();
            ItemPayload::Reasoning { text }
        }
        codex_codes::ThreadItemPayload::CommandExecution {
            command,
            command_actions,
            cwd,
            aggregated_output,
            exit_code,
            process_id,
            status,
            duration_ms,
            ..
        } => {
            let output = aggregated_output.clone().unwrap_or_default();
            let exit = exit_code.map(|c| c as i32);
            ItemPayload::CommandExecution {
                description: command_title_from_actions(command_actions),
                command: command.clone(),
                cwd: path_from_json_value(cwd),
                output,
                output_truncated: false,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: exit,
                status: Some(command_status_string(status)),
                process_id: process_id.clone(),
                duration_ms: *duration_ms,
            }
        }
        codex_codes::ThreadItemPayload::FileChange {
            changes, status, ..
        } => {
            let changes = map_file_changes(changes);
            let first = changes.first().cloned();
            ItemPayload::FileChange {
                path: first.as_ref().map(|c| c.path.clone()).unwrap_or_default(),
                change: first
                    .as_ref()
                    .map(|c| c.change)
                    .unwrap_or(FileChangeKind::Modified),
                changes,
                status: Some(enum_string(status)),
            }
        }
        codex_codes::ThreadItemPayload::McpToolCall {
            server,
            tool,
            arguments,
            result,
            error,
            status,
            duration_ms,
            ..
        } => ItemPayload::ToolCall {
            description: None,
            name: tool.clone(),
            input: arguments.clone(),
            output: result.as_ref().and_then(json_value),
            server: Some(server.clone()),
            status: Some(enum_string(status)),
            metadata: None,
            subagent: None,
            error: error.as_ref().map(|e| e.message.clone()),
            duration_ms: *duration_ms,
        },
        codex_codes::ThreadItemPayload::DynamicToolCall {
            tool,
            arguments,
            content_items,
            status,
            namespace,
            success,
            duration_ms,
            ..
        } => ItemPayload::ToolCall {
            description: None,
            name: tool.clone(),
            input: arguments.clone(),
            output: content_items
                .as_ref()
                .and_then(json_value)
                .or_else(|| success.map(|s| json!({ "success": s }))),
            server: namespace.clone(),
            status: Some(enum_string(status)),
            metadata: None,
            subagent: None,
            error: None,
            duration_ms: *duration_ms,
        },
        codex_codes::ThreadItemPayload::CollabAgentToolCall {
            tool,
            status,
            prompt,
            model,
            agents_states,
            receiver_thread_ids,
            ..
        } => ItemPayload::ToolCall {
            description: None,
            name: json_display(tool),
            input: json!({
                "prompt": prompt,
                "model": model,
            }),
            output: Some(status.clone()),
            server: Some("collab-agent".into()),
            status: Some(json_display(status)),
            metadata: None,
            subagent: collab_agent_link(
                tool,
                agents_states,
                receiver_thread_ids,
                prompt.as_deref(),
            ),
            error: None,
            // Codex reports no duration for collab-agent calls; the item's start fills it in.
            duration_ms: None,
        },
        codex_codes::ThreadItemPayload::HookPrompt { fragments, .. } => ItemPayload::Activity {
            title: "Hook prompt".into(),
            detail: Some(
                fragments
                    .iter()
                    .map(|f| f.text.as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            metadata: json_value(fragments),
            subagent: None,
        },
        codex_codes::ThreadItemPayload::SubAgentActivity {
            agent_path,
            agent_thread_id,
            kind,
            model,
            reasoning_effort,
            ..
        } => ItemPayload::Activity {
            title: subagent_activity_title(agent_path, kind),
            detail: subagent_activity_detail(model.as_deref(), reasoning_effort.as_ref()),
            metadata: None,
            subagent: Some(SubagentLink {
                harness_thread_id: agent_thread_id.clone(),
                path: Some(agent_path.clone()),
                initial_prompt: None,
                action: subagent_activity_action(kind),
                status: None,
                message: None,
            }),
        },
        codex_codes::ThreadItemPayload::WebSearch { query, action, .. } => ItemPayload::Activity {
            title: "Web search".into(),
            detail: Some(query.clone()),
            metadata: action.as_ref().and_then(json_value),
            subagent: None,
        },
        codex_codes::ThreadItemPayload::ImageView { path, .. } => ItemPayload::Activity {
            title: "Image viewed".into(),
            detail: Some(path.0.clone()),
            metadata: json_value(item),
            subagent: None,
        },
        codex_codes::ThreadItemPayload::Sleep { duration_ms, .. } => ItemPayload::Activity {
            title: "Sleep".into(),
            detail: Some(format!("{duration_ms} ms")),
            metadata: json_value(item),
            subagent: None,
        },
        codex_codes::ThreadItemPayload::ImageGeneration {
            status,
            image,
            revised_prompt,
            saved_path,
            input_images,
            ..
        } => ItemPayload::Activity {
            title: "Image generation".into(),
            detail: Some(
                [
                    Some(format!("status: {status}")),
                    saved_path.as_ref().map(|p| format!("saved: {}", p.0)),
                    revised_prompt.as_ref().map(|p| format!("prompt: {p}")),
                    match image {
                        codex_codes::GeneratedImageRef::File { file_id } => {
                            Some(format!("file: {file_id}"))
                        }
                        codex_codes::GeneratedImageRef::Inline { result } => {
                            (!result.trim().is_empty()).then(|| format!("result: {result}"))
                        }
                    },
                ]
                .into_iter()
                .flatten()
                .chain(
                    input_images
                        .iter()
                        .flatten()
                        .map(|input| format!("input: {}", input.path.0)),
                )
                .collect::<Vec<_>>()
                .join("\n"),
            ),
            metadata: json_value(item),
            subagent: None,
        },
        codex_codes::ThreadItemPayload::EnteredReviewMode { review, .. } => ItemPayload::Activity {
            title: "Entered review mode".into(),
            detail: Some(review.clone()),
            metadata: None,
            subagent: None,
        },
        codex_codes::ThreadItemPayload::ExitedReviewMode { review, .. } => ItemPayload::Activity {
            title: "Exited review mode".into(),
            detail: Some(review.clone()),
            metadata: None,
            subagent: None,
        },
        codex_codes::ThreadItemPayload::ContextCompaction { .. } => ItemPayload::Activity {
            title: "Context compacted".into(),
            detail: None,
            metadata: None,
            subagent: None,
        },
        codex_codes::ThreadItemPayload::FunctionCallOutput {
            name,
            namespace,
            output,
            ..
        } => ItemPayload::ToolCall {
            description: None,
            name: name.clone(),
            // Codex injects this item to carry a tool result the client supplied on turn start
            // (`turn/start` `toolOutput`); the matching call and its arguments are not part of the
            // item, so there is no input to record.
            input: Value::Null,
            output: function_call_output_value(output),
            server: namespace.clone(),
            status: None,
            metadata: None,
            subagent: None,
            error: None,
            // An injected result, not a call that ran here: it never started.
            duration_ms: None,
        },
    };

    let created_at =
        chrono::DateTime::from_timestamp_millis(completed_at_ms).unwrap_or_else(Utc::now);

    Item {
        id,
        harness_item_id,
        payload,
        created_at,
    }
}

/// Give a finished command or tool call a duration when Codex sent none: the time between the start
/// the adapter reported and Codex's completion time.
///
/// Returns whether the item ended. A command that outlives its turn first completes still
/// running; its start is kept for the completion that ends it.
fn fill_missing_duration(
    payload: &mut ItemPayload,
    started_at_ms: Option<i64>,
    completed_at_ms: i64,
) -> bool {
    let (duration_ms, running) = match payload {
        ItemPayload::CommandExecution {
            duration_ms,
            status,
            ..
        } => (
            duration_ms,
            status.as_deref().is_some_and(command_status_is_running),
        ),
        ItemPayload::ToolCall {
            duration_ms,
            status,
            ..
        } => (
            duration_ms,
            status.as_deref().is_some_and(tool_status_is_running),
        ),
        _ => return true,
    };
    if running {
        return false;
    }
    if duration_ms.is_none() && completed_at_ms > 0 {
        *duration_ms = started_at_ms
            .and_then(|started| completed_at_ms.checked_sub(started))
            .filter(|duration| *duration >= 0);
    }
    true
}

/// Render a `functionCallOutput` body as the opaque tool result Giskard stores.
///
/// Codex sends either a bare string or Responses-API content items. The bare string stays a JSON
/// string so the transcript shows the tool's own text instead of a wrapper object.
fn function_call_output_value(output: &codex_codes::FunctionCallOutputBody) -> Option<Value> {
    match output {
        codex_codes::FunctionCallOutputBody::Text(text) => Some(Value::String(text.clone())),
        codex_codes::FunctionCallOutputBody::Items(items) => json_value(items),
    }
}

fn json_value<T: Serialize>(value: &T) -> Option<Value> {
    serde_json::to_value(value).ok()
}

fn json_display(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        _ => value.to_string(),
    }
}

/// The sub-agent link a completed item carries, whichever payload shape holds it.
fn completed_item_subagent_link(item: &Item) -> Option<&SubagentLink> {
    match &item.payload {
        ItemPayload::Activity { subagent, .. } | ItemPayload::ToolCall { subagent, .. } => {
            subagent.as_ref()
        }
        _ => None,
    }
}

fn collab_agent_link(
    tool: &Value,
    agents_states: &impl Serialize,
    receiver_thread_ids: &[String],
    prompt: Option<&str>,
) -> Option<SubagentLink> {
    let tool = json_display(tool);
    let mut receivers = receiver_thread_ids
        .iter()
        .map(|id| id.trim())
        .filter(|id| !id.is_empty());
    let harness_thread_id = receivers.next()?.to_owned();
    // `wait` may target multiple children, while the neutral item schema deliberately carries one
    // link. Do not attribute aggregate status or fallback output to an arbitrary receiver.
    if tool == "wait" && receivers.next().is_some() {
        return None;
    }
    let action = match tool.as_str() {
        "spawnAgent" => SubagentAction::Spawned,
        "sendInput" | "wait" => SubagentAction::Interacted,
        "resumeAgent" => SubagentAction::Started,
        "closeAgent" => SubagentAction::Interrupted,
        _ => return None,
    };
    let state = serde_json::to_value(agents_states)
        .ok()
        .and_then(|value| subagent_link_state_from_json(&value, &harness_thread_id));
    let (status, message) = state
        .map(|state| (state.status, state.message))
        .unwrap_or_default();
    Some(SubagentLink {
        harness_thread_id,
        path: None,
        initial_prompt: (tool == "spawnAgent")
            .then(|| prompt.and_then(trimmed_non_empty).map(ToOwned::to_owned))
            .flatten(),
        action,
        status,
        message,
    })
}

struct SubagentLinkState {
    status: Option<SubagentStatus>,
    message: Option<String>,
}

fn subagent_link_state_from_json(
    value: &Value,
    harness_thread_id: &str,
) -> Option<SubagentLinkState> {
    // Codex keys `agentsStates` by native thread id, not by nickname or agent path. Looking up the
    // linked receiver is essential when a `wait` result contains states for multiple children.
    let state = value.as_object()?.get(harness_thread_id)?;
    let status = state
        .get("status")
        .and_then(Value::as_str)
        .and_then(codex_subagent_status);
    let message = state
        .get("message")
        .and_then(Value::as_str)
        .and_then(trimmed_non_empty)
        .map(ToOwned::to_owned);
    Some(SubagentLinkState { status, message })
}

fn codex_subagent_status(status: &str) -> Option<SubagentStatus> {
    match status {
        "pendingInit" => Some(SubagentStatus::Pending),
        "running" => Some(SubagentStatus::Running),
        "completed" => Some(SubagentStatus::Completed),
        "interrupted" => Some(SubagentStatus::Interrupted),
        "errored" => Some(SubagentStatus::Failed),
        "shutdown" => Some(SubagentStatus::Shutdown),
        "notFound" => Some(SubagentStatus::NotFound),
        _ => None,
    }
}

fn subagent_activity_action(kind: &codex_codes::SubAgentActivityKind) -> SubagentAction {
    match kind {
        codex_codes::SubAgentActivityKind::Started => SubagentAction::Started,
        codex_codes::SubAgentActivityKind::Interacted => SubagentAction::Interacted,
        codex_codes::SubAgentActivityKind::Interrupted => SubagentAction::Interrupted,
        codex_codes::SubAgentActivityKind::Completed => SubagentAction::Completed,
    }
}

fn subagent_activity_title(agent_path: &str, kind: &codex_codes::SubAgentActivityKind) -> String {
    let action = enum_string(kind);
    let task_name = agent_path
        .rsplit('/')
        .map(str::trim)
        .find(|segment| !segment.is_empty());

    match task_name {
        Some(task_name) => format!("Sub-agent {task_name} {action}"),
        None => format!("Sub-agent {action}"),
    }
}

/// The model and reasoning effort Codex resolved when it created the sub-agent. Older records and
/// activities other than creation carry neither, and then there is no detail line at all.
fn subagent_activity_detail(
    model: Option<&str>,
    reasoning_effort: Option<&codex_codes::ReasoningEffort>,
) -> Option<String> {
    let parts = [
        model.map(|model| format!("model: {model}")),
        reasoning_effort.map(|effort| format!("effort: {}", effort.0)),
    ];
    let detail = parts.into_iter().flatten().collect::<Vec<_>>().join(" · ");
    (!detail.is_empty()).then_some(detail)
}

fn enum_string<T: Serialize>(value: &T) -> String {
    json_value(value)
        .map(|v| match v {
            Value::String(s) => s,
            other => other.to_string(),
        })
        .unwrap_or_else(|| "unknown".into())
}

fn command_status_string(status: &codex_codes::CommandExecutionStatus) -> String {
    match status {
        codex_codes::CommandExecutionStatus::InProgress => "in_progress",
        codex_codes::CommandExecutionStatus::Completed => "completed",
        codex_codes::CommandExecutionStatus::Failed => "failed",
        codex_codes::CommandExecutionStatus::Declined => "declined",
    }
    .into()
}

fn tool_status_string<T: Serialize>(status: &T) -> String {
    match normalized_command_status(&enum_string(status)).as_str() {
        "inprogress" => "in_progress".into(),
        other => other.into(),
    }
}

/// If `notif` is a non-retryable turn error, return its composed message.
///
/// Codex sends no `turn/completed` after a fatal error, so the harness uses this to synthesize a
/// terminal `Failed` turn (persisted to history, §7.1) instead of leaving the turn hanging with
/// only an ephemeral error event. Retryable errors (`will_retry`) are left alone — Codex retries
/// internally and eventually emits its own `turn/completed` or a final non-retryable error.
pub(crate) fn fatal_turn_error(notif: &Notification) -> Option<String> {
    match notif {
        Notification::Error(n) if !n.will_retry => Some(compose_turn_error(&n.error, false)),
        _ => None,
    }
}

/// Compose a human-readable message from a Codex `TurnError` (spec §12.2).
///
/// Codex puts the primary text in `message`, optional supplementary text in `additional_details`,
/// and a structured classification (e.g. `unauthorized`, `badRequest`, `contextWindowExceeded`) in
/// `codex_error_info`. The earlier code read only `additional_details` and fell back to a bare
/// `"error"`, discarding the real cause — so a Codex rejection surfaced in the browser as the
/// useless `protocol error: error`. Here we keep all three, preferring the most specific.
fn compose_turn_error(err: &codex_codes::protocol::TurnError, will_retry: bool) -> String {
    let mut body = String::new();
    let message = err.message.trim();
    if !message.is_empty() {
        body.push_str(message);
    }
    // A misalignment block states its whole reason in `misalignment.detailedExplanation` and leaves
    // `message` a terse refusal, so that explanation is appended exactly like `additionalDetails`.
    // Text the body already carries is skipped, which also keeps the two supplements from repeating
    // each other.
    let supplements = [
        err.additional_details.as_deref(),
        err.misalignment
            .as_ref()
            .and_then(|misalignment| misalignment.detailed_explanation.as_deref()),
    ];
    for supplement in supplements.into_iter().flatten().map(str::trim) {
        if supplement.is_empty() || body.contains(supplement) {
            continue;
        }
        if !body.is_empty() {
            body.push_str(": ");
        }
        body.push_str(supplement);
    }
    if body.is_empty() {
        body.push_str("Codex reported an unspecified error");
    }

    // Prefix the structured classification when present, e.g. "unauthorized: <message>".
    let mut msg = match &err.codex_error_info {
        Some(info) => format!("{}: {body}", describe_codex_error_info(info)),
        None => body,
    };
    if will_retry {
        msg.push_str(" (retrying)");
    }
    msg
}

/// Short label for a Codex error classification. Unit variants serialize to their camelCase tag
/// (e.g. `unauthorized`); the connection-failure variants also carry an HTTP status we surface.
fn describe_codex_error_info(info: &codex_codes::protocol::CodexErrorInfo) -> String {
    use codex_codes::protocol::CodexErrorInfo as E;
    match info {
        E::HttpConnectionFailed { http_status_code }
        | E::ResponseStreamConnectionFailed { http_status_code }
        | E::ResponseStreamDisconnected { http_status_code }
        | E::ResponseTooManyFailedAttempts { http_status_code } => match http_status_code {
            Some(code) => format!("{} (HTTP {code})", enum_label(info)),
            None => enum_label(info),
        },
        other => enum_label(other),
    }
}

/// The variant tag of a serde-tagged enum value: the string itself for a unit variant, or the
/// first (tag) key for a struct variant — avoids dumping a whole JSON object into the message.
fn enum_label<T: Serialize>(value: &T) -> String {
    match json_value(value) {
        Some(Value::String(s)) => s,
        Some(Value::Object(map)) => map.keys().next().cloned().unwrap_or_else(|| "error".into()),
        _ => "error".into(),
    }
}

fn path_from_json_value(value: &Value) -> PathBuf {
    match value {
        Value::String(s) => PathBuf::from(s),
        other => PathBuf::from(other.to_string()),
    }
}

fn map_file_changes(changes: &[codex_codes::FileUpdateChange]) -> Vec<FileChangeEntry> {
    changes
        .iter()
        .map(|change| FileChangeEntry {
            path: PathBuf::from(&change.path),
            change: map_patch_change_kind(&change.kind),
            diff: (!change.diff.is_empty()).then(|| change.diff.clone()),
            captured_diff: None,
        })
        .collect()
}

fn map_patch_change_kind(kind: &codex_codes::PatchChangeKind) -> FileChangeKind {
    match kind {
        codex_codes::PatchChangeKind::Add => FileChangeKind::Created,
        codex_codes::PatchChangeKind::Delete => FileChangeKind::Deleted,
        codex_codes::PatchChangeKind::Update { .. } => FileChangeKind::Modified,
    }
}

fn summarize_file_changes(changes: &[codex_codes::FileUpdateChange]) -> String {
    if changes.is_empty() {
        return "File changes updated.".into();
    }
    changes
        .iter()
        .map(|change| {
            format!(
                "{} {}",
                file_change_label(map_patch_change_kind(&change.kind)),
                change.path
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn file_change_label(change: FileChangeKind) -> &'static str {
    match change {
        FileChangeKind::Created => "created",
        FileChangeKind::Modified => "modified",
        FileChangeKind::Deleted => "deleted",
    }
}

fn parse_diff_hunks(diff_text: &str) -> Vec<DiffHunk> {
    if diff_text.is_empty() {
        return vec![];
    }

    let mut hunks = Vec::new();
    let mut current_lines = Vec::new();
    let mut old_start = 0u32;
    let mut old_lines = 0u32;
    let mut new_start = 0u32;
    let mut new_lines = 0u32;

    for line in diff_text.lines() {
        if line.starts_with("@@") {
            if !current_lines.is_empty() {
                hunks.push(DiffHunk {
                    old_start,
                    old_lines,
                    new_start,
                    new_lines,
                    lines: std::mem::take(&mut current_lines),
                });
            }
            if let Some((os, ol, ns, nl)) = parse_hunk_header(line) {
                old_start = os;
                old_lines = ol;
                new_start = ns;
                new_lines = nl;
            }
        } else if let Some(stripped) = line.strip_prefix('+') {
            current_lines.push(DiffLine::Added(stripped.to_string()));
        } else if let Some(stripped) = line.strip_prefix('-') {
            current_lines.push(DiffLine::Removed(stripped.to_string()));
        } else {
            current_lines.push(DiffLine::Context(
                line.strip_prefix(' ').unwrap_or(line).to_string(),
            ));
        }
    }

    if !current_lines.is_empty() {
        hunks.push(DiffHunk {
            old_start,
            old_lines,
            new_start,
            new_lines,
            lines: current_lines,
        });
    }

    hunks
}

fn parse_hunk_header(line: &str) -> Option<(u32, u32, u32, u32)> {
    let line = line.trim_start_matches('@').trim_start_matches(' ');
    let line = line.split_whitespace().next()?;
    let line = line.trim_matches('@');

    let (old_part, new_part) = line.split_once(' ')?;
    let old_part = old_part.strip_prefix('-')?;
    let new_part = new_part.strip_prefix('+')?;

    let parse = |s: &str| -> Option<(u32, u32)> {
        let mut parts = s.split(',');
        let start = parts.next()?.parse().ok()?;
        let count = parts.next().unwrap_or("1").parse().ok()?;
        Some((start, count))
    };

    let (os, ol) = parse(old_part)?;
    let (ns, nl) = parse(new_part)?;
    Some((os, ol, ns, nl))
}

#[cfg(test)]
mod tests {
    use tracing_test::traced_test;

    use super::*;
    use crate::log_checks::{a_line_with, no_line_with};

    #[test]
    fn native_parentage_is_attested_by_link_items_and_never_inverted() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));

        // A spawn link arrives on the parent's own native thread: the provider stating that the
        // linked child belongs to that parent, which is what `thread/resume` would have reported.
        mapper.track_native_parentage("native-parent", "native-child");
        assert_eq!(
            mapper.native_parent("native-child"),
            Some("native-parent".to_owned())
        );
        assert_eq!(mapper.native_parent("native-parent"), None);

        // The child later reports activity naming its parent. That link must not reverse the
        // edge already attested, or a claim would answer with the child as its parent's parent.
        mapper.track_native_parentage("native-child", "native-parent");
        assert_eq!(mapper.native_parent("native-parent"), None);
        assert_eq!(
            mapper.native_parent("native-child"),
            Some("native-parent".to_owned())
        );

        // Neither a self-link nor a blank id is parentage.
        mapper.track_native_parentage("native-child", "native-child");
        mapper.track_native_parentage("native-parent", "   ");
        assert_eq!(
            mapper.native_parent("native-child"),
            Some("native-parent".to_owned())
        );

        // A first attestation wins; a later contradicting one does not silently rewrite it.
        mapper.track_native_parentage("native-other-parent", "native-child");
        assert_eq!(
            mapper.native_parent("native-child"),
            Some("native-parent".to_owned())
        );
    }

    #[test]
    #[traced_test]
    fn unknown_native_thread_warning_identifies_notification_without_payload() {
        let fallback = ThreadId::new();
        let mut mapper = CodexMapper::new(PathBuf::new());
        mapper.register_thread("known-thread".into(), fallback);
        let notification = Notification::AgentMessageDelta(AgentMessageDeltaNotification {
            thread_id: "unknown-thread".into(),
            turn_id: "native-turn".into(),
            item_id: "native-item".into(),
            delta: "sensitive delta payload".into(),
        });

        assert!(mapper.map_notification(&notification, fallback).is_none());

        let fallback_field = format!("fallback_thread={fallback}");
        logs_assert(a_line_with(&[
            " WARN ",
            "notification_method=\"item/agentMessage/delta\"",
            "native_thread_id=\"unknown-thread\"",
            "native_turn_id=native-turn",
            "native_item_id=native-item",
            fallback_field.as_str(),
        ]));
        logs_assert(no_line_with("sensitive delta payload"));
    }

    #[test]
    fn turn_completed_keeps_turn_error_on_interrupted_and_failed_turns() {
        let fallback = ThreadId::new();
        let mut mapper = CodexMapper::new(PathBuf::new());
        mapper.register_thread("th1".into(), fallback);
        let mut status_of = |turn: serde_json::Value| {
            let completed = Notification::TurnCompleted(
                serde_json::from_value(serde_json::json!({ "threadId": "th1", "turn": turn }))
                    .unwrap(),
            );
            match mapper.map_notification(&completed, fallback).unwrap() {
                AgentEvent::TurnCompleted { status, .. } => status,
                other => panic!("expected TurnCompleted, got {other:?}"),
            }
        };

        // Guardian's circuit breaker interrupts the turn and says why in `turn.error`.
        let denied = status_of(serde_json::json!({
            "id": "t1",
            "status": "interrupted",
            "error": { "message": "too many denied actions", "codexErrorInfo": "tooManyDenials" }
        }));
        assert_eq!(denied.kind, TurnStatusKind::Interrupted);
        assert_eq!(
            denied.message.as_deref(),
            Some("tooManyDenials: too many denied actions")
        );

        let failed = status_of(serde_json::json!({
            "id": "t2",
            "status": "failed",
            "error": { "message": "stream failed", "codexErrorInfo": { "responseStreamDisconnected": { "httpStatusCode": 502 } } }
        }));
        assert_eq!(failed.kind, TurnStatusKind::Failed);
        assert_eq!(
            failed.message.as_deref(),
            Some("responseStreamDisconnected (HTTP 502): stream failed")
        );

        // A plain user interrupt carries no error, and a completed turn never gets a message.
        let interrupted = status_of(serde_json::json!({ "id": "t3", "status": "interrupted" }));
        assert_eq!(interrupted.kind, TurnStatusKind::Interrupted);
        assert_eq!(interrupted.message, None);
        let completed = status_of(serde_json::json!({
            "id": "t4",
            "status": "completed",
            "error": { "message": "ignored" }
        }));
        assert_eq!(completed.kind, TurnStatusKind::Completed);
        assert_eq!(completed.message, None);
    }

    #[test]
    #[traced_test]
    fn unknown_native_thread_resolved_request_warning_includes_request_id() {
        let fallback = ThreadId::new();
        let mut mapper = CodexMapper::new(PathBuf::new());
        mapper.register_thread("known-thread".into(), fallback);
        let notification = Notification::ServerRequestResolved(
            serde_json::from_value(serde_json::json!({
                "threadId": "unknown-thread",
                "requestId": "native-request"
            }))
            .unwrap(),
        );

        assert!(mapper.map_notification(&notification, fallback).is_none());

        let fallback_field = format!("fallback_thread={fallback}");
        logs_assert(a_line_with(&[
            " WARN ",
            "notification_method=\"serverRequest/resolved\"",
            "native_thread_id=\"unknown-thread\"",
            "native_request_id=native-request",
            fallback_field.as_str(),
        ]));
    }

    #[test]
    #[traced_test]
    fn unknown_native_thread_warning_identifies_server_request_without_payload() {
        let fallback = ThreadId::new();
        let mut mapper = CodexMapper::new(PathBuf::new());
        mapper.register_thread("known-thread".into(), fallback);
        let sensitive_payload = "sensitive request payload".repeat(65_536);
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "unknown-thread",
                "turnId": "native-turn",
                "itemId": "native-item",
                "questions": [{
                    "id": "question-1",
                    "header": "Secret",
                    "question": sensitive_payload
                }]
            }))
            .unwrap(),
        );

        assert!(
            mapper
                .map_server_request(&RequestId::Integer(42), &request, fallback)
                .is_none()
        );

        let fallback_field = format!("fallback_thread={fallback}");
        logs_assert(a_line_with(&[
            " WARN ",
            "request_method=\"item/tool/requestUserInput\"",
            "request_id=42",
            "native_thread_id=\"unknown-thread\"",
            "native_turn_id=native-turn",
            "native_item_id=native-item",
            fallback_field.as_str(),
        ]));
        logs_assert(no_line_with("sensitive request payload"));
    }

    #[test]
    fn server_request_native_scope_borrows_direct_fields() {
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "native-thread",
                "turnId": "native-turn",
                "itemId": "native-item",
                "questions": []
            }))
            .unwrap(),
        );
        let CodexServerRequest::ToolRequestUserInput(params) = &request else {
            panic!("expected request-user-input params");
        };

        let scope = server_request_native_scope(&request);

        assert_eq!(scope.turn_id, Some(params.turn_id.as_str()));
        assert_eq!(scope.item_id, Some(params.item_id.as_str()));
    }

    #[test]
    fn server_request_native_scope_borrows_elicitation_meta_fields() {
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "form",
                "_meta": {
                    "turn_id": "meta-turn",
                    "item_id": "meta-item"
                },
                "message": "Need input",
                "requestedSchema": { "type": "object" }
            }))
            .unwrap(),
        );

        let scope = server_request_native_scope(&request);

        assert_eq!(scope.turn_id, Some("meta-turn"));
        assert_eq!(scope.item_id, Some("meta-item"));
    }

    #[test]
    fn server_request_native_scope_reads_unknown_nested_meta() {
        let request = CodexServerRequest::Unknown {
            method: "future/request".into(),
            params: Some(serde_json::json!({
                "payload": "not inspected",
                "_meta": {
                    "turnId": "meta-turn",
                    "itemId": "meta-item"
                }
            })),
        };

        let scope = server_request_native_scope(&request);

        assert_eq!(scope.turn_id, Some("meta-turn"));
        assert_eq!(scope.item_id, Some("meta-item"));
    }

    #[test]
    fn attachment_only_user_input_maps_without_empty_text() {
        let input = giskard_core::UserInput::text_with_attachments(
            "",
            vec![giskard_core::UserAttachment {
                name: "diagram.png".into(),
                mime_type: "image/png".into(),
                size: 5,
                kind: giskard_core::AttachmentKind::Image,
                data_base64: "aW1hZ2U=".into(),
            }],
        );

        let mapped = map_user_input(&input);

        assert_eq!(mapped.len(), 1);
        match &mapped[0] {
            codex_codes::UserInput::Image { image, detail } => {
                assert_eq!(
                    image,
                    &codex_codes::UserInputImageReference::Inline {
                        url: "data:image/png;base64,aW1hZ2U=".into(),
                    }
                );
                assert!(detail.is_none());
            }
            other => panic!("expected one image input, got {other:?}"),
        }
    }

    #[test]
    fn map_effort_passes_arbitrary_strings_through() {
        use giskard_core::model::Effort;
        // A common level and a model-defined one the old closed enum could not represent both go to
        // Codex unchanged.
        assert_eq!(map_effort(Effort::new("high")).0, "high");
        assert_eq!(map_effort(Effort::new("ultra")).0, "ultra");
    }

    fn approval_result_value(response: ApprovalResponse) -> Value {
        match response {
            ApprovalResponse::Result { value, .. } => value,
            ApprovalResponse::Error { code, message, .. } => {
                panic!("expected approval result, got JSON-RPC error {code}: {message}")
            }
        }
    }

    fn assert_response_schema<T>(value: Value) -> T
    where
        T: serde::de::DeserializeOwned,
    {
        serde_json::from_value(value).expect("response should match Codex schema")
    }

    fn completed_item(item: Value) -> Notification {
        completed_item_in_turn(item, "t1")
    }

    fn completed_item_in_turn(item: Value, turn_id: &str) -> Notification {
        Notification::ItemCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": turn_id,
                "completedAtMs": 1000,
                "item": item,
            }))
            .unwrap(),
        )
    }

    fn started_item(item: Value) -> Notification {
        started_item_in_turn(item, "t1")
    }

    fn started_item_in_turn(item: Value, turn_id: &str) -> Notification {
        Notification::ItemStarted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": turn_id,
                "startedAtMs": 500,
                "item": item,
            }))
            .unwrap(),
        )
    }

    fn turn_started(turn_id: &str) -> Notification {
        Notification::TurnStarted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turn": { "id": turn_id, "status": "inProgress" }
            }))
            .unwrap(),
        )
    }

    fn turn_completed(turn_id: &str) -> Notification {
        Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turn": { "id": turn_id, "status": "completed" }
            }))
            .unwrap(),
        )
    }

    fn text_delta(event: AgentEvent) -> String {
        match event {
            AgentEvent::ItemDelta {
                delta: ItemDelta::Text { text },
                ..
            } => text,
            other => panic!("expected text delta, got {other:?}"),
        }
    }

    fn test_workspace(name: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "giskard-approval-metadata-{name}-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    fn write_test_file(root: &Path, relative: &str, content: &str) -> PathBuf {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, content).unwrap();
        path
    }

    fn metadata_has_host(
        metadata: &[ApprovalMetadata],
        label: &str,
        host: &str,
        protocol: Option<&str>,
    ) -> bool {
        metadata.iter().any(|item| {
            matches!(
                item,
                ApprovalMetadata::Host {
                    label: got_label,
                    host: got_host,
                    protocol: got_protocol,
                    ..
                } if got_label == label
                    && got_host == host
                    && got_protocol.as_deref() == protocol
            )
        })
    }

    fn metadata_has_path(
        metadata: &[ApprovalMetadata],
        label: &str,
        path: &str,
        source_link: bool,
    ) -> bool {
        metadata.iter().any(|item| {
            matches!(
                item,
                ApprovalMetadata::Path {
                    label: got_label,
                    path: got_path,
                    source_link: got_source_link,
                } if got_label == label
                    && got_path == &PathBuf::from(path)
                    && *got_source_link == source_link
            )
        })
    }

    fn metadata_has_text(metadata: &[ApprovalMetadata], label: &str, value: &str) -> bool {
        metadata.iter().any(|item| {
            matches!(
                item,
                ApprovalMetadata::Text {
                    label: got_label,
                    value: got_value,
                } if got_label == label && got_value == value
            )
        })
    }

    fn assert_no_opaque_approval_ids(metadata: &[ApprovalMetadata]) {
        for label in ["Approval id", "Item id", "Call id"] {
            assert!(
                !metadata.iter().any(|item| {
                    matches!(item, ApprovalMetadata::Text { label: got_label, .. } if got_label == label)
                }),
                "{label} should stay out of user-facing approval metadata"
            );
        }
    }

    fn usage_update(
        thread_id: &str,
        turn_id: &str,
        input: u64,
        context_window: Option<i64>,
    ) -> Notification {
        let mut token_usage = serde_json::json!({
            "last": {
                "cachedInputTokens": 0,
                "inputTokens": input,
                "outputTokens": 1,
                "reasoningOutputTokens": 0,
                "totalTokens": input + 1
            },
            "total": {
                "cachedInputTokens": 0,
                "inputTokens": input,
                "outputTokens": 1,
                "reasoningOutputTokens": 0,
                "totalTokens": input + 1
            }
        });
        if let Some(window) = context_window {
            token_usage["modelContextWindow"] = serde_json::json!(window);
        }
        Notification::ThreadTokenUsageUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": thread_id,
                "turnId": turn_id,
                "tokenUsage": token_usage
            }))
            .unwrap(),
        )
    }

    #[test]
    fn usage_updates_emit_for_a_native_turn_without_a_registered_model() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        assert!(
            mapper
                .map_notification(&turn_started("t1"), thread)
                .is_some()
        );

        assert!(matches!(
            mapper.map_notification(&usage_update("th1", "t1", 12, Some(258_400)), thread),
            Some(AgentEvent::TurnUsageUpdated {
                usage: TokenUsage { input: 12, .. },
                context_window: Some(258_400),
                model: None,
                ..
            })
        ));
        assert!(matches!(
            mapper.map_notification(&turn_completed("t1"), thread),
            Some(AgentEvent::TurnCompleted {
                usage: TokenUsage { input: 12, .. },
                ..
            })
        ));
    }

    #[test]
    fn turn_state_is_created_on_first_usage_and_removed_on_completion() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let key = NativeTurnKey::new(thread, NativeTurnId::new("t1".to_string()));

        assert!(
            mapper
                .map_notification(&turn_started("t1"), thread)
                .is_some()
        );
        assert!(!mapper.turns.contains_key(&key));

        assert!(
            mapper
                .map_notification(&usage_update("th1", "t1", 12, Some(258_400)), thread)
                .is_some()
        );
        assert_eq!(mapper.turns.len(), 1);
        assert!(mapper.turns.contains_key(&key));

        assert!(
            mapper
                .map_notification(&turn_completed("t1"), thread)
                .is_some()
        );
        assert!(!mapper.turns.contains_key(&key));
        assert!(mapper.turn_ids.contains_key(&key));
    }

    #[test]
    fn changed_usage_re_emits_with_the_unchanged_window() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        assert!(
            mapper
                .map_notification(&turn_started("t1"), thread)
                .is_some()
        );

        assert!(
            mapper
                .map_notification(&usage_update("th1", "t1", 12, Some(258_400)), thread)
                .is_some()
        );
        assert!(matches!(
            mapper.map_notification(&usage_update("th1", "t1", 24, Some(258_400)), thread),
            Some(AgentEvent::TurnUsageUpdated {
                usage: TokenUsage { input: 24, .. },
                context_window: Some(258_400),
                ..
            })
        ));
    }

    #[test]
    fn usage_after_turn_completed_is_ignored() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        assert!(
            mapper
                .map_notification(&turn_started("t1"), thread)
                .is_some()
        );
        assert!(
            mapper
                .map_notification(&turn_completed("t1"), thread)
                .is_some()
        );
        assert!(
            mapper
                .map_notification(&usage_update("th1", "t1", 12, Some(258_400)), thread)
                .is_none()
        );
        assert!(matches!(
            mapper.map_notification(&turn_started("t2"), thread),
            Some(AgentEvent::TurnStarted { .. })
        ));
    }

    /// Usage from a `thread/tokenUsage/updated` notification is emitted live and cached for the
    /// matching `TurnCompleted`; changed usage re-emits even when the window is unchanged.
    #[test]
    fn token_usage_attached_on_turn_completed() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let started = Notification::TurnStarted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1", "turn": { "id": "t1", "status": "inProgress", "items": [] }
            }))
            .unwrap(),
        );
        assert!(matches!(
            mapper.map_notification(&started, fallback),
            Some(AgentEvent::TurnStarted { .. })
        ));
        let model = ModelRef {
            provider: "openai".into(),
            model: "gpt-5.6-sol".into(),
            reasoning_effort: None,
        };
        mapper.register_active_turn_with_model(fallback, "t1", model.clone());

        let usage_notif = Notification::ThreadTokenUsageUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "tokenUsage": {
                    "last": {
                        "cachedInputTokens": 10, "inputTokens": 100,
                        "outputTokens": 40, "reasoningOutputTokens": 5, "totalTokens": 140
                    },
                    "total": {
                        "cachedInputTokens": 10, "inputTokens": 100,
                        "outputTokens": 40, "reasoningOutputTokens": 5, "totalTokens": 140
                    },
                    "modelContextWindow": 258400
                }
            }))
            .unwrap(),
        );
        match mapper.map_notification(&usage_notif, fallback).unwrap() {
            AgentEvent::TurnUsageUpdated {
                thread,
                turn,
                model: reported_model,
                context_window,
                usage,
            } => {
                assert_eq!(thread, fallback);
                assert_eq!(turn, mapper.resolve_turn(fallback, "t1"));
                assert_eq!(reported_model, Some(model));
                assert_eq!(context_window, Some(258_400));
                assert_eq!(usage.input, 100);
            }
            other => panic!("expected TurnUsageUpdated, got {other:?}"),
        }
        // Codex repeats the same context window with every usage update; emit it only once per turn.
        assert!(mapper.map_notification(&usage_notif, fallback).is_none());

        let completed = Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turn": { "id": "t1", "status": "completed" }
            }))
            .unwrap(),
        );
        match mapper.map_notification(&completed, fallback).unwrap() {
            AgentEvent::TurnCompleted { usage, .. } => {
                assert_eq!(usage.input, 100);
                assert_eq!(usage.output, 40);
                assert_eq!(usage.total, 140);
            }
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
    }

    #[test]
    fn invalid_context_window_does_not_hide_token_usage() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let started = Notification::TurnStarted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1", "turn": { "id": "t1", "status": "inProgress", "items": [] }
            }))
            .unwrap(),
        );
        assert!(mapper.map_notification(&started, fallback).is_some());
        let usage_notif = Notification::ThreadTokenUsageUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "tokenUsage": {
                    "last": {
                        "cachedInputTokens": 0, "inputTokens": 12,
                        "outputTokens": 3, "reasoningOutputTokens": 0, "totalTokens": 15
                    },
                    "total": {
                        "cachedInputTokens": 0, "inputTokens": 12,
                        "outputTokens": 3, "reasoningOutputTokens": 0, "totalTokens": 15
                    },
                    "modelContextWindow": -1
                }
            }))
            .unwrap(),
        );
        assert!(matches!(
            mapper.map_notification(&usage_notif, fallback),
            Some(AgentEvent::TurnUsageUpdated {
                usage: TokenUsage { total: 15, .. },
                context_window: None,
                model: None,
                ..
            })
        ));
        assert!(matches!(
            mapper.map_notification(&usage_update("th1", "t1", 14, Some(258_400)), fallback),
            Some(AgentEvent::TurnUsageUpdated {
                context_window: Some(258_400),
                model: None,
                ..
            })
        ));

        let completed = Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turn": { "id": "t1", "status": "completed" }
            }))
            .unwrap(),
        );
        match mapper.map_notification(&completed, fallback).unwrap() {
            AgentEvent::TurnCompleted { usage, .. } => assert_eq!(usage.total, 15),
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
    }

    #[test]
    fn historical_usage_replay_is_not_attributed_to_a_turn() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        mapper.register_thread("native".into(), thread);
        let replay = Notification::ThreadTokenUsageUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": "native", "turnId": "historical",
                "tokenUsage": { "last": { "cachedInputTokens": 0, "inputTokens": 99,
                    "outputTokens": 1, "reasoningOutputTokens": 0, "totalTokens": 100 },
                    "total": { "cachedInputTokens": 0, "inputTokens": 99,
                    "outputTokens": 1, "reasoningOutputTokens": 0, "totalTokens": 100 },
                    "modelContextWindow": 258400 }
            }))
            .unwrap(),
        );
        assert!(mapper.map_notification(&replay, thread).is_none());
        let completed = Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "native", "turn": { "id": "historical", "status": "completed" }
            }))
            .unwrap(),
        );
        match mapper.map_notification(&completed, thread).unwrap() {
            AgentEvent::TurnCompleted { usage, .. } => assert_eq!(usage.total, 0),
            other => panic!("expected turn completion, got {other:?}"),
        }
    }

    #[test]
    fn token_usage_is_scoped_by_thread_when_native_turn_ids_repeat() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let first_thread = ThreadId::new();
        let second_thread = ThreadId::new();
        mapper.register_thread("th1".into(), first_thread);
        mapper.register_thread("th2".into(), second_thread);
        let started = |thread_id: &str| {
            Notification::TurnStarted(
                serde_json::from_value(serde_json::json!({
                    "threadId": thread_id,
                    "turn": { "id": "reused_turn", "status": "inProgress", "items": [] }
                }))
                .expect("turn start should deserialize"),
            )
        };
        assert!(
            mapper
                .map_notification(&started("th1"), first_thread)
                .is_some()
        );
        assert!(
            mapper
                .map_notification(&started("th2"), second_thread)
                .is_some()
        );
        let usage_notification = |thread_id: &str, input_tokens: u64| {
            Notification::ThreadTokenUsageUpdated(
                serde_json::from_value(serde_json::json!({
                    "threadId": thread_id,
                    "turnId": "reused_turn",
                    "tokenUsage": {
                        "last": {
                            "cachedInputTokens": 0,
                            "inputTokens": input_tokens,
                            "outputTokens": 1,
                            "reasoningOutputTokens": 0,
                            "totalTokens": input_tokens + 1
                        },
                        "total": {
                            "cachedInputTokens": 0,
                            "inputTokens": input_tokens,
                            "outputTokens": 1,
                            "reasoningOutputTokens": 0,
                            "totalTokens": input_tokens + 1
                        }
                    }
                }))
                .expect("usage update should deserialize"),
            )
        };
        let completed = |thread_id: &str| {
            Notification::TurnCompleted(
                serde_json::from_value(serde_json::json!({
                    "threadId": thread_id,
                    "turn": { "id": "reused_turn", "status": "completed" }
                }))
                .expect("turn completion should deserialize"),
            )
        };

        assert!(matches!(
            mapper.map_notification(&usage_notification("th1", 10), first_thread),
            Some(AgentEvent::TurnUsageUpdated { thread, usage, .. })
                if thread == first_thread && usage.input == 10
        ));
        assert!(matches!(
            mapper.map_notification(&usage_notification("th2", 20), second_thread),
            Some(AgentEvent::TurnUsageUpdated { thread, usage, .. })
                if thread == second_thread && usage.input == 20
        ));
        let usage = |event| match event {
            AgentEvent::TurnCompleted { usage, .. } => usage,
            other => panic!("expected turn completion, got {other:?}"),
        };

        assert_eq!(
            usage(
                mapper
                    .map_notification(&completed("th1"), first_thread)
                    .expect("first turn should complete")
            )
            .input,
            10
        );
        assert_eq!(
            usage(
                mapper
                    .map_notification(&completed("th2"), second_thread)
                    .expect("second turn should complete")
            )
            .input,
            20
        );
    }

    #[test]
    fn unknown_native_thread_notification_is_rejected_after_registration() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        mapper.register_thread("known".into(), fallback);

        assert!(
            mapper
                .map_notification(&turn_started("turn1"), fallback)
                .is_none()
        );
        assert_eq!(mapper.active_native_turn_for_thread(fallback), None);
    }

    #[test]
    fn unknown_thread_mapping_leaves_registries_untouched() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        mapper.register_thread("known".into(), fallback);
        let notification = started_item(serde_json::json!({
            "type": "agentMessage",
            "id": "unknown-item",
            "text": "hello"
        }));

        assert!(
            mapper
                .try_map_notification(&notification, fallback)
                .is_err()
        );
        assert!(mapper.turn_ids.is_empty());
        assert!(mapper.item_ids.is_empty());
        assert!(mapper.pending_approval_responses.is_empty());
    }

    #[test]
    fn unknown_native_thread_usage_is_not_cached_after_registration() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        mapper.register_thread("known".into(), fallback);

        let usage_notif = Notification::ThreadTokenUsageUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": "unknown",
                "turnId": "turn1",
                "tokenUsage": {
                    "last": {
                        "cachedInputTokens": 0, "inputTokens": 123,
                        "outputTokens": 45, "reasoningOutputTokens": 0, "totalTokens": 168
                    },
                    "total": {
                        "cachedInputTokens": 0, "inputTokens": 123,
                        "outputTokens": 45, "reasoningOutputTokens": 0, "totalTokens": 168
                    }
                }
            }))
            .unwrap(),
        );
        assert!(mapper.map_notification(&usage_notif, fallback).is_none());

        let completed = Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "known",
                "turn": { "id": "turn1", "status": "completed" }
            }))
            .unwrap(),
        );
        match mapper.map_notification(&completed, fallback).unwrap() {
            AgentEvent::TurnCompleted { usage, .. } => {
                assert_eq!(usage, TokenUsage::default());
            }
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
    }

    #[test]
    fn unknown_native_thread_server_request_is_rejected_after_registration() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        mapper.register_thread("known".into(), fallback);
        let request = CodexServerRequest::ItemToolCall(
            serde_json::from_value(serde_json::json!({
                "threadId": "unknown",
                "turnId": "turn1",
                "callId": "call1",
                "namespace": "cf-mcp",
                "tool": "wiki_search",
                "arguments": { "query": "test" }
            }))
            .unwrap(),
        );

        assert!(
            mapper
                .map_server_request(&RequestId::Integer(42), &request, fallback)
                .is_none()
        );
        assert!(
            mapper
                .pending_server_request(&ServerRequestId("42".into()))
                .is_err()
        );
    }

    /// The `clientId` Codex echoes on a `UserMessage` is the input id Giskard sent as
    /// `clientUserMessageId` (spec IN4); absent, it is `None`, and one that is not a v4 UUID (a
    /// non-UUID scheme of another client's) is left out.
    #[test]
    #[traced_test]
    fn a_user_message_carries_the_client_id_codex_echoes() {
        let echoed = |client_id: Option<&str>| {
            let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
            let mut item = serde_json::json!({
                "type": "userMessage",
                "id": "um1",
                "content": [{ "type": "text", "text": "fix the bug" }],
            });
            if let Some(client_id) = client_id {
                item["clientId"] = serde_json::json!(client_id);
            }
            match mapper.map_notification(&completed_item(item), ThreadId::new()) {
                Some(AgentEvent::ItemCompleted { item, .. }) => match item.payload {
                    ItemPayload::UserMessage { text, input_id, .. } => {
                        assert_eq!(text, "fix the bug");
                        input_id
                    }
                    other => panic!("expected a user message, got {other:?}"),
                },
                other => panic!("expected an item completion, got {other:?}"),
            }
        };

        let ours = InputId::new();
        assert_eq!(echoed(Some(&ours.to_string())), Some(ours));
        assert_eq!(echoed(None), None);
        assert!(!logs_contain("not a v4 UUID"));
        assert_eq!(echoed(Some("tui-7")), None);
        assert!(logs_contain("not a v4 UUID"));
    }

    #[test]
    fn file_change_item_preserves_all_changed_paths() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "fileChange",
            "id": "fc1",
            "status": "completed",
            "changes": [
                { "path": "src/main.rs", "kind": { "type": "update" }, "diff": "@@ -1 +1 @@\n-old\n+new" },
                { "path": "src/lib.rs", "kind": { "type": "add" }, "diff": "" }
            ]
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::FileChange {
                    path,
                    change,
                    changes,
                    status,
                } => {
                    assert_eq!(path, PathBuf::from("src/main.rs"));
                    assert_eq!(change, FileChangeKind::Modified);
                    assert_eq!(changes.len(), 2);
                    assert_eq!(changes[0].change, FileChangeKind::Modified);
                    assert_eq!(changes[1].change, FileChangeKind::Created);
                    assert_eq!(status.as_deref(), Some("completed"));
                }
                other => panic!("expected file change, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn mode_maps_to_matching_codex_collaboration_mode() {
        assert_eq!(
            map_mode_to_collaboration_mode(Mode::Plan),
            codex_codes::ModeKind::Plan
        );
        assert_eq!(
            map_mode_to_collaboration_mode(Mode::Build),
            codex_codes::ModeKind::Default
        );
    }

    #[test]
    fn permission_presets_map_to_codex_approval_and_permissions() {
        let cases = [
            (
                PermissionPreset::AskFirst,
                codex_codes::AskForApproval::OnRequest,
                ":read-only",
            ),
            (
                PermissionPreset::AutoApprove,
                codex_codes::AskForApproval::OnRequest,
                ":workspace",
            ),
            (
                PermissionPreset::FullAccess,
                codex_codes::AskForApproval::Never,
                ":danger-full-access",
            ),
        ];

        for (preset, approval, permissions) in cases {
            assert_eq!(map_permission_preset_to_codex_approval(preset), approval);
            assert_eq!(
                map_permission_preset_to_codex_permissions(preset),
                permissions
            );
        }
    }

    #[test]
    fn permissions_request_maps_to_approval_and_codex_response_shape() {
        let workspace = test_workspace("permissions");
        let cwd = workspace.to_string_lossy().to_string();
        let source_path = write_test_file(&workspace, "src/lib.rs", "pub fn lib() {}\n");
        let readme_path = write_test_file(&workspace, "README.md", "# Test\n");
        let generated_path = workspace.join("generated.rs").to_string_lossy().to_string();
        let outside_workspace = test_workspace("permissions-outside");
        let outside_path = write_test_file(&outside_workspace, "secret.rs", "fn secret() {}\n");
        let mut mapper = CodexMapper::new(workspace);
        let request = CodexServerRequest::PermissionsRequestApproval(
            serde_json::from_value(serde_json::json!({
                "cwd": cwd,
                "itemId": "perm1",
                "permissions": {
                    "fileSystem": {
                        "entries": [
                            {
                                "access": "write",
                                "path": { "type": "path", "path": source_path }
                            },
                            {
                                "access": "read",
                                "path": { "type": "glob_pattern", "pattern": "src/**/*.rs" }
                            }
                        ],
                        "read": [readme_path, outside_path],
                        "write": [generated_path],
                        "globScanMaxDepth": 3
                    },
                    "network": { "enabled": true }
                },
                "reason": "Need network access",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        let request_id = RequestId::String("perm_req".into());

        let (expected_thread, expected_turn) = match mapper
            .map_server_request(&request_id, &request, ThreadId::new())
            .unwrap()
        {
            AgentEvent::ApprovalRequested {
                thread,
                turn,
                request,
            } => {
                assert_eq!(request.id, ApprovalId("perm_req".into()));
                assert!(matches!(request.kind, ApprovalKind::Permission { .. }));
                assert_eq!(request.reason.as_deref(), Some("Need network access"));
                assert_no_opaque_approval_ids(&request.metadata);
                assert!(metadata_has_path(
                    &request.metadata,
                    "Working directory",
                    &cwd,
                    false
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "Filesystem write",
                    &source_path.to_string_lossy(),
                    true
                ));
                assert!(metadata_has_text(
                    &request.metadata,
                    "Filesystem read",
                    "glob: src/**/*.rs"
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "Filesystem read",
                    &readme_path.to_string_lossy(),
                    true
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "Filesystem read",
                    &outside_path.to_string_lossy(),
                    false
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "Filesystem write",
                    &generated_path,
                    false
                ));
                assert!(metadata_has_text(
                    &request.metadata,
                    "Network access",
                    "enabled"
                ));
                assert!(metadata_has_text(
                    &request.metadata,
                    "Glob scan max depth",
                    "3"
                ));
                (thread, turn)
            }
            other => panic!("expected permissions approval, got {other:?}"),
        };

        match mapper
            .prepare_approval_response(
                &ApprovalId("perm_req".into()),
                &ApprovalDecision::AcceptForSession,
            )
            .unwrap()
            .response
        {
            ApprovalResponse::Result {
                request_id,
                owner,
                value,
            } => {
                assert_eq!(request_id, RequestId::String("perm_req".into()));
                assert_eq!(owner.thread, expected_thread);
                assert_eq!(owner.turn, expected_turn);
                assert_eq!(value["permissions"]["network"]["enabled"], true);
                assert_eq!(value["scope"], "session");
            }
            ApprovalResponse::Error { .. } => panic!("accept should grant requested permissions"),
        }
    }

    #[test]
    fn declined_permissions_request_maps_to_json_rpc_error() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::PermissionsRequestApproval(
            serde_json::from_value(serde_json::json!({
                "cwd": "/tmp/project",
                "itemId": "perm1",
                "permissions": {
                    "network": { "enabled": true }
                },
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        let request_id = RequestId::String("perm_req".into());
        let _ = mapper.map_server_request(&request_id, &request, ThreadId::new());

        match mapper
            .prepare_approval_response(&ApprovalId("perm_req".into()), &ApprovalDecision::Decline)
            .unwrap()
            .response
        {
            ApprovalResponse::Error {
                request_id,
                owner: _,
                code,
                message,
            } => {
                assert_eq!(request_id, RequestId::String("perm_req".into()));
                assert_eq!(code, -32000);
                assert!(message.contains("declined"));
            }
            ApprovalResponse::Result { .. } => panic!("decline should use a JSON-RPC error"),
        }
    }

    #[test]
    fn command_approval_uses_command_actions_for_preview() {
        let workspace = test_workspace("command");
        let read_path = write_test_file(&workspace, "src/lib.rs", "pub fn lib() {}\n");
        let search_path = workspace.join("src").to_string_lossy().to_string();
        let cwd = workspace.to_string_lossy().to_string();
        let mut mapper = CodexMapper::new(workspace);
        let request = CodexServerRequest::CmdExecApproval(
            serde_json::from_value(serde_json::json!({
                "approvalId": "approval1",
                "commandActions": [
                    {
                        "type": "search",
                        "command": "rg marmeladema tf",
                        "path": search_path,
                        "query": "marmeladema"
                    },
                    {
                        "type": "read",
                        "command": "cat src/lib.rs",
                        "name": "lib.rs",
                        "path": read_path
                    }
                ],
                "cwd": cwd,
                "environmentId": "env_1",
                "itemId": "cmd1",
                "networkApprovalContext": {
                    "host": "api.openai.com",
                    "protocol": "https"
                },
                "proposedExecpolicyAmendment": ["cargo", "check"],
                "proposedNetworkPolicyAmendments": [
                    { "action": "allow", "host": "api.openai.com" }
                ],
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(
                &RequestId::String("cmd_req".into()),
                &request,
                ThreadId::new(),
            )
            .unwrap()
        {
            AgentEvent::ApprovalRequested { request, .. } => match request.kind {
                ApprovalKind::CommandExecution { command, .. } => {
                    assert_eq!(command, "rg marmeladema tf");
                    assert_no_opaque_approval_ids(&request.metadata);
                    assert!(metadata_has_text(&request.metadata, "Environment", "env_1"));
                    assert!(metadata_has_path(
                        &request.metadata,
                        "Working directory",
                        &cwd,
                        false
                    ));
                    assert!(metadata_has_host(
                        &request.metadata,
                        "Network host",
                        "api.openai.com",
                        Some("https")
                    ));
                    assert!(metadata_has_host(
                        &request.metadata,
                        "Proposed network allow",
                        "api.openai.com",
                        None
                    ));
                    assert!(metadata_has_text(
                        &request.metadata,
                        "Proposed exec policy",
                        "cargo check"
                    ));
                    assert!(metadata_has_path(
                        &request.metadata,
                        "Search path",
                        &search_path,
                        false
                    ));
                    assert!(metadata_has_path(
                        &request.metadata,
                        "Read path",
                        &read_path.to_string_lossy(),
                        true
                    ));
                    assert!(metadata_has_text(
                        &request.metadata,
                        "Search query",
                        "marmeladema"
                    ));
                }
                other => panic!("expected command approval, got {other:?}"),
            },
            other => panic!("expected command approval event, got {other:?}"),
        }
    }

    #[test]
    fn approval_metadata_skips_empty_values() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::CmdExecApproval(
            serde_json::from_value(serde_json::json!({
                "commandActions": [],
                "cwd": "/tmp/project",
                "itemId": "cmd1",
                "networkApprovalContext": {
                    "host": "",
                    "protocol": "https"
                },
                "proposedExecpolicyAmendment": ["", "  "],
                "proposedNetworkPolicyAmendments": [
                    { "action": "allow", "host": "" }
                ],
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(
                &RequestId::String("cmd_req".into()),
                &request,
                ThreadId::new(),
            )
            .unwrap()
        {
            AgentEvent::ApprovalRequested { request, .. } => {
                assert_eq!(request.metadata.len(), 1);
                assert!(metadata_has_path(
                    &request.metadata,
                    "Working directory",
                    "/tmp/project",
                    false
                ));
                assert!(!metadata_has_host(
                    &request.metadata,
                    "Network host",
                    "",
                    Some("https")
                ));
                assert!(!metadata_has_text(
                    &request.metadata,
                    "Proposed exec policy",
                    ""
                ));
            }
            other => panic!("expected command approval event, got {other:?}"),
        }
    }

    #[test]
    fn command_approval_response_matches_codex_schema() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::CmdExecApproval(
            serde_json::from_value(serde_json::json!({
                "commandActions": [],
                "cwd": "/tmp/project",
                "itemId": "cmd1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        let _ = mapper.map_server_request(
            &RequestId::String("cmd_req".into()),
            &request,
            ThreadId::new(),
        );

        let value = approval_result_value(
            mapper
                .prepare_approval_response(
                    &ApprovalId("cmd_req".into()),
                    &ApprovalDecision::AcceptWithExecPolicyAmendment {
                        amendment: vec!["cargo test".into()],
                    },
                )
                .unwrap()
                .response,
        );
        let decoded: codex_codes::protocol::CommandExecutionRequestApprovalResponse =
            assert_response_schema(value);
        assert_eq!(
            decoded.decision,
            codex_codes::protocol::CommandExecutionApprovalDecision::AcceptWithExecpolicyAmendment {
                execpolicy_amendment: vec!["cargo test".into()],
            }
        );
    }

    #[test]
    fn file_change_approval_response_matches_codex_schema() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::FileChangeApproval(
            serde_json::from_value(serde_json::json!({
                "grantRoot": "/tmp/project",
                "itemId": "file1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        match mapper
            .map_server_request(
                &RequestId::String("file_req".into()),
                &request,
                ThreadId::new(),
            )
            .unwrap()
        {
            AgentEvent::ApprovalRequested { request, .. } => match request.kind {
                ApprovalKind::FileChange { path, change } => {
                    assert_eq!(path, PathBuf::new());
                    assert_eq!(change, FileChangeKind::Modified);
                    assert_no_opaque_approval_ids(&request.metadata);
                    assert!(metadata_has_path(
                        &request.metadata,
                        "Grant root",
                        "/tmp/project",
                        false
                    ));
                }
                other => panic!("expected file-change approval, got {other:?}"),
            },
            other => panic!("expected file-change approval event, got {other:?}"),
        }

        let value = approval_result_value(
            mapper
                .prepare_approval_response(
                    &ApprovalId("file_req".into()),
                    &ApprovalDecision::AcceptForSession,
                )
                .unwrap()
                .response,
        );
        let decoded: codex_codes::protocol::FileChangeRequestApprovalResponse =
            assert_response_schema(value);
        assert_eq!(
            decoded.decision,
            codex_codes::protocol::FileChangeApprovalDecision::AcceptForSession
        );
    }

    #[test]
    fn file_change_approval_uses_the_structured_item_preview() {
        let workspace = test_workspace("file-approval-preview");
        write_test_file(&workspace, "src/main.rs", "fn main() {}\n");
        let mut mapper = CodexMapper::new(workspace.clone());
        let fallback = ThreadId::new();
        let file_change = Notification::ItemStarted(
            serde_json::from_value(serde_json::json!({
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123,
                "item": {
                    "type": "fileChange",
                    "id": "file1",
                    "status": "inProgress",
                    "changes": [
                        { "path": "src/main.rs", "kind": { "type": "update", "movePath": null }, "diff": "" },
                        { "path": "src/new.rs", "kind": { "type": "add" }, "diff": "" }
                    ]
                }
            }))
            .unwrap(),
        );
        mapper
            .map_notification(&file_change, fallback)
            .expect("file-change start should map");

        let request = CodexServerRequest::FileChangeApproval(
            serde_json::from_value(serde_json::json!({
                "itemId": "file1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123,
                "grantRoot": "/tmp/project"
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::String("file_req".into()), &request, fallback)
            .expect("file approval should map");
        let AgentEvent::ApprovalRequested { request, .. } = event else {
            panic!("expected file-change approval event");
        };
        assert_eq!(
            request.kind,
            ApprovalKind::FileChange {
                path: "src/main.rs".into(),
                change: FileChangeKind::Modified,
            }
        );
        assert!(metadata_has_path(
            &request.metadata,
            "File modified",
            "src/main.rs",
            true
        ));
        assert!(metadata_has_path(
            &request.metadata,
            "File created",
            "src/new.rs",
            false
        ));
        assert!(metadata_has_path(
            &request.metadata,
            "Grant root",
            "/tmp/project",
            false
        ));
    }

    #[test]
    fn file_change_approval_without_targets_stays_explicitly_empty() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::FileChangeApproval(
            serde_json::from_value(serde_json::json!({
                "itemId": "file1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::String("file_req".into()), &request, fallback)
            .expect("file approval should map");
        let AgentEvent::ApprovalRequested { request, .. } = event else {
            panic!("expected file-change approval event");
        };
        assert_eq!(
            request.kind,
            ApprovalKind::FileChange {
                path: PathBuf::new(),
                change: FileChangeKind::Modified,
            }
        );
        assert!(request.reason.is_none());
        assert!(request.metadata.is_empty());
    }

    #[test]
    fn file_change_previews_are_replaced_scoped_and_cleared() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let first_thread = ThreadId::new();
        let second_thread = ThreadId::new();
        mapper.register_thread("thread1".into(), first_thread);
        mapper.register_thread("thread2".into(), second_thread);

        for (thread, turn, path) in [
            ("thread1", "turn1", "src/old.rs"),
            ("thread1", "turn1", "src/new.rs"),
            ("thread1", "turn2", "src/other-turn.rs"),
            ("thread2", "turn1", "src/other-thread.rs"),
        ] {
            let file_change = Notification::ItemStarted(
                serde_json::from_value(serde_json::json!({
                    "threadId": thread,
                    "turnId": turn,
                    "startedAtMs": 123,
                    "item": {
                        "type": "fileChange",
                        "id": "file1",
                        "status": "inProgress",
                        "changes": [
                            { "path": path, "kind": { "type": "update", "movePath": null }, "diff": "" }
                        ]
                    }
                }))
                .unwrap(),
            );
            mapper
                .map_notification(&file_change, first_thread)
                .expect("file-change start should map");
        }

        assert_eq!(mapper.file_change_previews.len(), 3);
        let first_turn = mapper.resolve_turn(first_thread, "turn1");
        let refresh = Notification::FileChangePatchUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": "thread1",
                "turnId": "turn1",
                "itemId": "file1",
                "changes": [
                    { "path": "src/refreshed.rs", "kind": { "type": "update", "movePath": null }, "diff": "" }
                ]
            }))
            .unwrap(),
        );
        mapper
            .map_notification(&refresh, first_thread)
            .expect("patch refresh should map");
        assert_eq!(
            mapper.file_change_previews
                [&NativeItemKey::new(first_thread, first_turn, NativeItemId::new("file1".into()),)]
                [0]
            .path,
            PathBuf::from("src/refreshed.rs")
        );

        let completed = Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "thread1",
                "turn": { "id": "turn1", "status": "completed" }
            }))
            .unwrap(),
        );
        mapper
            .map_notification(&completed, first_thread)
            .expect("turn completion should map");
        assert_eq!(mapper.file_change_previews.len(), 2);
        mapper.clear_active_turn(first_thread);
        assert_eq!(mapper.file_change_previews.len(), 1);
        assert!(
            mapper
                .file_change_previews
                .keys()
                .all(|key| key.thread_id == second_thread)
        );
    }

    #[test]
    fn legacy_apply_patch_approval_response_matches_codex_schema() {
        let workspace = test_workspace("legacy-patch");
        write_test_file(&workspace, "src/main.rs", "fn main() {}\n");
        let mut mapper = CodexMapper::new(workspace);
        let fallback = ThreadId::new();
        mapper.register_active_turn(fallback, "legacy-turn");
        let request = CodexServerRequest::ApplyPatchApproval(
            serde_json::from_value(serde_json::json!({
                "callId": "call1",
                "conversationId": "thread1",
                "fileChanges": {
                    "src/lib.rs": { "type": "add", "content": "" },
                    "src/main.rs": {
                        "type": "update",
                        "move_path": "src/bin/main.rs",
                        "unified_diff": "@@ -1 +1 @@\n-old\n+new"
                    }
                },
                "grantRoot": "/tmp/project"
            }))
            .unwrap(),
        );
        match mapper
            .map_server_request(&RequestId::String("patch_req".into()), &request, fallback)
            .unwrap()
        {
            AgentEvent::ApprovalRequested { request, .. } => {
                assert_no_opaque_approval_ids(&request.metadata);
                assert!(metadata_has_path(
                    &request.metadata,
                    "Grant root",
                    "/tmp/project",
                    false
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "File created",
                    "src/lib.rs",
                    false
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "File modified",
                    "src/main.rs",
                    true
                ));
                assert!(metadata_has_path(
                    &request.metadata,
                    "Move target",
                    "src/bin/main.rs",
                    false
                ));
            }
            other => panic!("expected patch approval event, got {other:?}"),
        }

        let value = approval_result_value(
            mapper
                .prepare_approval_response(
                    &ApprovalId("patch_req".into()),
                    &ApprovalDecision::AcceptWithExecPolicyAmendment {
                        amendment: vec!["apply patch".into()],
                    },
                )
                .unwrap()
                .response,
        );
        let decoded: codex_codes::protocol::ApplyPatchApprovalResponse =
            assert_response_schema(value);
        assert_eq!(
            decoded.decision,
            codex_codes::protocol::ReviewDecision::ApprovedExecpolicyAmendment {
                proposed_execpolicy_amendment: vec!["apply patch".into()],
            }
        );
    }

    #[test]
    fn unknown_approval_response_id_is_an_error() {
        let mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let err = mapper
            .prepare_approval_response(&ApprovalId("missing".into()), &ApprovalDecision::Accept)
            .unwrap_err();
        assert!(err.contains("missing"));
    }

    #[test]
    fn approval_response_is_removed_only_after_commit() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::CmdExecApproval(
            serde_json::from_value(serde_json::json!({
                "commandActions": [],
                "cwd": "/tmp/project",
                "itemId": "cmd1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        let request_id = RequestId::String("approval".into());
        mapper
            .map_server_request(&request_id, &request, ThreadId::new())
            .unwrap();

        let first = mapper
            .prepare_approval_response(&ApprovalId("approval".into()), &ApprovalDecision::Accept)
            .unwrap();
        let second = mapper
            .prepare_approval_response(&ApprovalId("approval".into()), &ApprovalDecision::Accept)
            .unwrap();
        assert_eq!(first.request_id(), second.request_id());
        assert_eq!(
            approval_result_value(first.response),
            approval_result_value(second.response)
        );
        let prepared = mapper
            .prepare_approval_response(&ApprovalId("approval".into()), &ApprovalDecision::Accept)
            .unwrap();
        assert!(mapper.commit_approval_response(&prepared));
        assert!(
            mapper
                .prepare_approval_response(
                    &ApprovalId("approval".into()),
                    &ApprovalDecision::Accept
                )
                .is_err()
        );
    }

    #[test]
    fn stale_approval_completion_cannot_remove_a_colliding_request() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::CmdExecApproval(
            serde_json::from_value(serde_json::json!({
                "commandActions": [],
                "cwd": "/tmp/project",
                "itemId": "cmd1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        mapper
            .map_server_request(&RequestId::Integer(42), &request, ThreadId::new())
            .unwrap();
        let stale = mapper
            .prepare_approval_response(&ApprovalId("42".into()), &ApprovalDecision::Accept)
            .unwrap();
        mapper
            .map_server_request(&RequestId::String("42".into()), &request, ThreadId::new())
            .unwrap();

        assert!(!mapper.commit_approval_response(&stale));
        assert!(!mapper.discard_approval_response(&stale));
        let current = mapper
            .prepare_approval_response(&ApprovalId("42".into()), &ApprovalDecision::Accept)
            .unwrap();
        assert_eq!(current.request_id(), &RequestId::String("42".into()));
    }

    #[test]
    fn dynamic_tool_call_maps_to_pending_server_request() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::ItemToolCall(
            serde_json::from_value(serde_json::json!({
                "threadId": "thread1",
                "turnId": "turn1",
                "callId": "call1",
                "namespace": "cf-mcp",
                "tool": "gitlab_get_mr_changes",
                "arguments": { "mr_iid": 1534 }
            }))
            .unwrap(),
        );
        mapper.register_thread("thread1".into(), fallback);
        let event = mapper
            .map_server_request(&RequestId::Integer(42), &request, ThreadId::new())
            .unwrap();

        match event {
            AgentEvent::ServerRequestReceived {
                thread,
                turn,
                request,
            } => {
                assert_eq!(thread, fallback);
                assert!(turn.is_some());
                assert_eq!(request.id, ServerRequestId("42".into()));
                assert_eq!(request.method, "item/tool/call");
                assert_eq!(request.params["tool"], "gitlab_get_mr_changes");
                assert_eq!(request.params["arguments"]["mr_iid"], 1534);
            }
            other => panic!("expected pending server request, got {other:?}"),
        }

        let pending = mapper
            .pending_server_request(&ServerRequestId("42".into()))
            .unwrap();
        assert_eq!(pending.request_id, RequestId::Integer(42));
        assert_eq!(pending.thread, fallback);
        assert!(pending.turn.is_some());
        assert!(!mapper.resolve_server_request(
            &ServerRequestId("42".into()),
            &RequestId::String("42".into())
        ));
        assert!(
            mapper.resolve_server_request(&ServerRequestId("42".into()), &RequestId::Integer(42))
        );
        assert!(
            mapper
                .pending_server_request(&ServerRequestId("42".into()))
                .is_err()
        );
    }

    #[test]
    fn pending_request_ids_are_scoped_to_their_owner_thread() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let owner = ThreadId::new();
        let other = ThreadId::new();
        mapper.register_thread("thread1".into(), owner);
        mapper.register_thread("thread2".into(), other);

        let approval = CodexServerRequest::CmdExecApproval(
            serde_json::from_value(serde_json::json!({
                "approvalId": "approval1",
                "commandActions": [],
                "cwd": "/tmp",
                "environmentId": "env_1",
                "itemId": "cmd1",
                "threadId": "thread1",
                "turnId": "turn1",
                "startedAtMs": 123
            }))
            .unwrap(),
        );
        let generic = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "itemId": "input1",
                "threadId": "thread1",
                "turnId": "turn1",
                "questions": [{
                    "id": "confirm",
                    "header": "Confirm",
                    "question": "Continue?"
                }]
            }))
            .unwrap(),
        );

        mapper
            .map_server_request(&RequestId::String("approval_req".into()), &approval, other)
            .unwrap();
        mapper
            .map_server_request(&RequestId::String("server_req".into()), &generic, other)
            .unwrap();

        assert_eq!(
            mapper.pending_approval_ids_for_thread(owner),
            vec![ApprovalId("approval_req".into())]
        );
        assert_eq!(
            mapper.pending_server_request_ids_for_thread(owner),
            vec![ServerRequestId("server_req".into())]
        );
        assert!(mapper.pending_approval_ids_for_thread(other).is_empty());
        assert!(
            mapper
                .pending_server_request_ids_for_thread(other)
                .is_empty()
        );
    }

    #[test]
    fn known_non_approval_server_requests_preserve_method_and_params() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let scoped_thread = ThreadId::new();
        mapper.register_thread("thread1".into(), scoped_thread);

        let cases = [
            (
                "tool_user_input",
                CodexServerRequest::ToolRequestUserInput(
                    serde_json::from_value(serde_json::json!({
                        "itemId": "input1",
                        "threadId": "thread1",
                        "turnId": "turn1",
                        "questions": [{
                            "id": "confirm",
                            "header": "Confirm",
                            "question": "Continue?"
                        }]
                    }))
                    .unwrap(),
                ),
                "item/tool/requestUserInput",
                Some(scoped_thread),
            ),
            (
                "mcp_elicitation",
                CodexServerRequest::McpServerElicitationRequest(
                    serde_json::from_value(serde_json::json!({
                        "mode": "form",
                        "message": "Need input",
                        "requestedSchema": {
                            "type": "object",
                            "properties": {
                                "name": { "type": "string", "title": "Name" }
                            }
                        }
                    }))
                    .unwrap(),
                ),
                "mcpServer/elicitation/request",
                None,
            ),
            (
                "auth_refresh",
                CodexServerRequest::ChatgptAuthTokensRefresh(
                    serde_json::from_value(serde_json::json!({
                        "reason": "unauthorized",
                        "previousAccountId": "acct_1"
                    }))
                    .unwrap(),
                ),
                "account/chatgptAuthTokens/refresh",
                None,
            ),
            (
                "attestation",
                CodexServerRequest::AttestationGenerate(
                    serde_json::from_value(serde_json::json!({})).unwrap(),
                ),
                "attestation/generate",
                None,
            ),
        ];

        for (id, request, method, expected_thread) in cases {
            match mapper
                .map_server_request(&RequestId::String(id.into()), &request, fallback)
                .unwrap()
            {
                AgentEvent::ServerRequestReceived {
                    thread,
                    turn,
                    request,
                } => {
                    assert_eq!(request.method, method);
                    assert!(request.params.get("serializationError").is_none());
                    assert!(mapper.pending_server_request(&request.id).is_ok());
                    if let Some(expected_thread) = expected_thread {
                        assert_eq!(thread, expected_thread);
                        assert!(turn.is_some());
                    } else {
                        assert_eq!(thread, fallback);
                        assert!(turn.is_none());
                    }
                }
                other => panic!("expected pending server request for {method}, got {other:?}"),
            }
        }
    }

    #[test]
    fn server_request_resolved_notification_clears_pending_request() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let scoped_thread = ThreadId::new();
        mapper.register_thread("thread1".into(), scoped_thread);
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "itemId": "input1",
                "threadId": "thread1",
                "turnId": "turn1",
                "questions": []
            }))
            .unwrap(),
        );
        let request_id = ServerRequestId("tool_req".into());
        mapper
            .map_server_request(&RequestId::String("tool_req".into()), &request, fallback)
            .expect("request maps");
        let expected_turn = mapper
            .pending_server_request(&request_id)
            .expect("pending request")
            .turn;

        let resolved = Notification::ServerRequestResolved(
            serde_json::from_value(serde_json::json!({
                "threadId": "thread1",
                "requestId": "tool_req"
            }))
            .unwrap(),
        );

        match mapper.map_notification(&resolved, fallback).unwrap() {
            AgentEvent::ServerRequestResolved {
                thread,
                turn,
                request_id: got_request_id,
            } => {
                assert_eq!(thread, scoped_thread);
                assert_eq!(turn, expected_turn);
                assert_eq!(got_request_id, request_id);
            }
            other => panic!("expected server request resolution, got {other:?}"),
        }
        assert!(mapper.pending_server_request(&request_id).is_err());
    }

    #[test]
    fn mcp_elicitation_meta_can_scope_thread_and_turn() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let scoped_thread = ThreadId::new();
        mapper.register_thread("thread1".into(), scoped_thread);
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "form",
                "_meta": { "threadId": "thread1", "turnId": "turn1" },
                "message": "Need input",
                "requestedSchema": { "type": "object" }
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(&RequestId::String("mcp_req".into()), &request, fallback)
            .unwrap()
        {
            AgentEvent::ServerRequestReceived { thread, turn, .. } => {
                assert_eq!(thread, scoped_thread);
                assert_eq!(turn, Some(mapper.resolve_turn(scoped_thread, "turn1")));
            }
            other => panic!("expected scoped MCP request, got {other:?}"),
        }
    }

    #[test]
    fn unknown_server_request_uses_raw_thread_and_turn_ids_when_present() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let scoped_thread = ThreadId::new();
        mapper.register_thread("thread1".into(), scoped_thread);
        let request = CodexServerRequest::Unknown {
            method: "future/request".into(),
            params: Some(serde_json::json!({
                "threadId": "thread1",
                "turnId": "turn1",
                "answer": 42
            })),
        };

        match mapper
            .map_server_request(&RequestId::String("future_req".into()), &request, fallback)
            .unwrap()
        {
            AgentEvent::ServerRequestReceived {
                thread,
                turn,
                request,
            } => {
                assert_eq!(thread, scoped_thread);
                assert_eq!(turn, Some(mapper.resolve_turn(scoped_thread, "turn1")));
                assert_eq!(request.params["answer"], 42);
            }
            other => panic!("expected scoped unknown request, got {other:?}"),
        }
    }

    #[test]
    fn unknown_server_request_with_unknown_native_thread_is_rejected() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        mapper.register_thread("thread1".into(), fallback);
        let request = CodexServerRequest::Unknown {
            method: "future/request".into(),
            params: Some(serde_json::json!({
                "threadId": "other_thread",
                "turnId": "turn1"
            })),
        };

        assert!(
            mapper
                .map_server_request(&RequestId::String("future_req".into()), &request, fallback)
                .is_none()
        );
    }

    #[test]
    fn unknown_server_request_preserves_method_and_params() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::Unknown {
            method: "future/request".into(),
            params: Some(serde_json::json!({ "answer": 42 })),
        };

        match mapper
            .map_server_request(
                &RequestId::String("future_req".into()),
                &request,
                ThreadId::new(),
            )
            .unwrap()
        {
            AgentEvent::ServerRequestReceived { request, .. } => {
                assert_eq!(request.id, ServerRequestId("future_req".into()));
                assert_eq!(request.method, "future/request");
                assert_eq!(request.params["answer"], 42);
            }
            other => panic!("expected pending server request, got {other:?}"),
        }
    }

    #[test]
    fn unknown_server_request_response_id_is_an_error() {
        let mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let err = mapper
            .pending_server_request(&ServerRequestId("missing".into()))
            .unwrap_err();
        assert!(err.contains("missing"));
    }

    #[test]
    fn legacy_exec_command_approval_uses_review_decision_shape() {
        let workspace = test_workspace("legacy-exec");
        write_test_file(&workspace, "src/lib.rs", "pub fn lib() {}\n");
        let cwd_string = workspace.to_string_lossy().to_string();
        let mut mapper = CodexMapper::new(workspace);
        let fallback = ThreadId::new();
        mapper.register_active_turn(fallback, "legacy-turn");
        let request = CodexServerRequest::ExecCommandApproval(
            serde_json::from_value(serde_json::json!({
                "callId": "call1",
                "conversationId": "thread1",
                "command": ["cargo", "test"],
                "cwd": cwd_string,
                "parsedCmd": [
                    {
                        "type": "read",
                        "cmd": "cat src/lib.rs",
                        "name": "lib.rs",
                        "path": "src/lib.rs"
                    }
                ]
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(&RequestId::String("legacy_cmd".into()), &request, fallback)
            .unwrap()
        {
            AgentEvent::ApprovalRequested { request, .. } => match request.kind {
                ApprovalKind::CommandExecution { command, cwd } => {
                    assert_eq!(command, "cargo test");
                    assert_eq!(cwd, PathBuf::from(&cwd_string));
                    assert_no_opaque_approval_ids(&request.metadata);
                    assert!(metadata_has_path(
                        &request.metadata,
                        "Read path",
                        "src/lib.rs",
                        true
                    ));
                    assert!(metadata_has_text(&request.metadata, "Read name", "lib.rs"));
                }
                other => panic!("expected command approval, got {other:?}"),
            },
            other => panic!("expected approval event, got {other:?}"),
        }

        match mapper
            .prepare_approval_response(&ApprovalId("legacy_cmd".into()), &ApprovalDecision::Decline)
            .unwrap()
            .response
        {
            ApprovalResponse::Result { value, .. } => {
                assert_eq!(value["decision"], "denied");
            }
            ApprovalResponse::Error { .. } => {
                panic!("legacy review decisions should use result payloads")
            }
        }
    }

    #[test]
    fn legacy_approval_without_active_turn_is_not_mapped() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let request = CodexServerRequest::ExecCommandApproval(
            serde_json::from_value(serde_json::json!({
                "callId": "call1",
                "conversationId": "thread1",
                "command": ["cargo", "test"],
                "cwd": "/tmp/project",
                "parsedCmd": []
            }))
            .unwrap(),
        );

        assert!(
            mapper
                .map_server_request(
                    &RequestId::String("legacy_cmd".into()),
                    &request,
                    ThreadId::new(),
                )
                .is_none()
        );
    }

    fn command_actions(actions: serde_json::Value) -> Vec<codex_codes::protocol::CommandAction> {
        serde_json::from_value(actions).unwrap()
    }

    #[test]
    fn command_title_names_recognized_actions() {
        let title = |actions| command_title_from_actions(&command_actions(actions));
        assert_eq!(title(serde_json::json!([])), None);
        assert_eq!(
            title(serde_json::json!([
                {"type": "read", "command": "cat a.rs", "name": "a.rs", "path": "/w/a.rs"},
                {"type": "read", "command": "cat b.rs", "name": "b.rs", "path": "/w/b.rs"}
            ])),
            Some("Read a.rs, b.rs".into())
        );
        assert_eq!(
            title(serde_json::json!([
                {"type": "read", "command": "cat a", "name": "a", "path": "a"},
                {"type": "read", "command": "cat b", "name": "b", "path": "b"},
                {"type": "read", "command": "cat c", "name": "c", "path": "c"},
                {"type": "read", "command": "cat d", "name": "d", "path": "d"},
                {"type": "read", "command": "cat e", "name": "e", "path": "e"}
            ])),
            Some("Read a, b, c +2".into())
        );
        assert_eq!(
            title(serde_json::json!([
                {"type": "search", "command": "rg foo src", "query": "foo", "path": "src"},
                {"type": "listFiles", "command": "ls"},
                {"type": "search", "command": "rg bar", "query": "bar"},
                {"type": "read", "command": "cat a.rs", "name": "a.rs", "path": "a.rs"}
            ])),
            Some(r#"Search "foo" in src · List . · Search "bar" · Read a.rs"#.into())
        );
        // One unrecognized action and the raw command line stays the title.
        assert_eq!(
            title(serde_json::json!([
                {"type": "read", "command": "cat a.rs", "name": "a.rs", "path": "a.rs"},
                {"type": "unknown", "command": "cargo test"}
            ])),
            None
        );
    }

    #[test]
    fn command_item_carries_a_title_from_its_actions() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let item = serde_json::json!({
            "type": "commandExecution",
            "id": "cmd1",
            "command": "rg -n foo src | head",
            "cwd": "/tmp/project",
            "commandActions": [
                {"type": "search", "command": "rg -n foo src", "query": "foo", "path": "src"}
            ],
            "status": "inProgress"
        });
        match mapper
            .map_notification(&started_item(item.clone()), thread)
            .unwrap()
        {
            AgentEvent::ItemStarted { item, .. } => assert_eq!(
                item.command
                    .expect("command metadata")
                    .description
                    .as_deref(),
                Some(r#"Search "foo" in src"#)
            ),
            other => panic!("expected command item start, got {other:?}"),
        }
        let mut done = item;
        done["status"] = "completed".into();
        match mapper
            .map_notification(&completed_item(done), thread)
            .unwrap()
        {
            AgentEvent::ItemCompleted { item, .. } => assert!(matches!(
                item.payload,
                ItemPayload::CommandExecution { description: Some(description), .. }
                    if description == r#"Search "foo" in src"#
            )),
            other => panic!("expected command item completion, got {other:?}"),
        }
    }

    /// A start time is required: when Codex reports none (0), the adapter's clock stands in.
    #[test]
    fn command_start_without_a_reported_time_takes_the_adapters_clock() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let start = Notification::ItemStarted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "startedAtMs": 0,
                "item": {
                    "type": "commandExecution",
                    "id": "cmd1",
                    "command": "sleep 60",
                    "cwd": "/tmp/project",
                    "commandActions": [],
                    "status": "inProgress"
                },
            }))
            .unwrap(),
        );
        let before = Utc::now().timestamp_millis();
        let started_at_ms = match mapper.map_notification(&start, thread).unwrap() {
            AgentEvent::ItemStarted { item, .. } => {
                item.command.expect("command metadata").started_at_ms
            }
            other => panic!("expected command item start, got {other:?}"),
        };
        let after = Utc::now().timestamp_millis();
        assert!((before..=after).contains(&started_at_ms), "{started_at_ms}");
    }

    #[test]
    fn command_item_preserves_running_metadata() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let start = started_item(serde_json::json!({
            "type": "commandExecution",
            "id": "cmd1",
            "command": "sleep 60",
            "cwd": "/tmp/project",
            "commandActions": [],
            "status": "inProgress",
            "processId": "proc_1"
        }));

        let started_item_id = match mapper.map_notification(&start, thread).unwrap() {
            AgentEvent::ItemStarted { item, .. } => {
                let item_id = item.id;
                assert_eq!(item.kind, ItemKind::CommandExecution);
                let command = item.command.expect("command metadata");
                assert_eq!(command.command, "sleep 60");
                assert_eq!(command.cwd, "/tmp/project");
                assert_eq!(command.status.as_deref(), Some("in_progress"));
                assert_eq!(command.process_id.as_deref(), Some("proc_1"));
                assert_eq!(command.started_at_ms, 500);
                item_id
            }
            other => panic!("expected command item start, got {other:?}"),
        };
        assert!(mapper.has_running_commands());

        let completed = completed_item(serde_json::json!({
            "type": "commandExecution",
            "id": "cmd1",
            "command": "sleep 60",
            "cwd": "/tmp/project",
            "commandActions": [],
            "aggregatedOutput": "",
            "status": "failed",
            "exitCode": 130,
            "processId": "proc_1",
            "durationMs": 60000
        }));

        match mapper.map_notification(&completed, thread).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => {
                assert_eq!(item.id, started_item_id);
                match item.payload {
                    ItemPayload::CommandExecution {
                        command,
                        cwd,
                        status,
                        process_id,
                        exit_code,
                        duration_ms,
                        ..
                    } => {
                        assert_eq!(command, "sleep 60");
                        assert_eq!(cwd, PathBuf::from("/tmp/project"));
                        assert_eq!(status.as_deref(), Some("failed"));
                        assert_eq!(process_id.as_deref(), Some("proc_1"));
                        assert_eq!(exit_code, Some(130));
                        assert_eq!(duration_ms, Some(60000));
                    }
                    other => panic!("expected command execution, got {other:?}"),
                }
            }
            other => panic!("expected command item completion, got {other:?}"),
        }
        assert!(!mapper.has_running_commands());
    }

    #[test]
    fn native_item_ids_are_scoped_to_their_turn() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let item = serde_json::json!({
            "type": "agentMessage",
            "id": "reused_item",
            "text": "hello"
        });

        let first = mapper
            .map_notification(&started_item_in_turn(item.clone(), "t1"), thread)
            .expect("first item should map");
        let repeated = mapper
            .map_notification(&started_item_in_turn(item.clone(), "t1"), thread)
            .expect("repeated item should map");
        let second_turn = mapper
            .map_notification(&started_item_in_turn(item, "t2"), thread)
            .expect("second-turn item should map");

        let item_id = |event| match event {
            AgentEvent::ItemStarted { item, .. } => item.id,
            other => panic!("expected item start, got {other:?}"),
        };
        let first_id = item_id(first);
        assert_eq!(item_id(repeated), first_id);
        assert_ne!(item_id(second_turn), first_id);
    }

    #[test]
    fn empty_native_item_ids_are_not_correlated() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let turn = TurnId::new();

        let first = mapper.resolve_item(thread, turn, "");
        let second = mapper.resolve_item(thread, turn, "");

        assert_ne!(first, second);
        assert!(mapper.item_ids.is_empty());
    }

    #[test]
    fn native_item_ids_are_scoped_to_their_thread() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let first_thread = ThreadId::new();
        let second_thread = ThreadId::new();
        mapper.register_thread("th1".into(), first_thread);
        mapper.register_thread("th2".into(), second_thread);
        let item = serde_json::json!({
            "type": "agentMessage",
            "id": "copied_item",
            "text": "hello"
        });
        let notification = |thread_id: &str| {
            Notification::ItemStarted(
                serde_json::from_value(serde_json::json!({
                    "threadId": thread_id,
                    "turnId": "copied_turn",
                    "startedAtMs": 500,
                    "item": item.clone(),
                }))
                .expect("item start should deserialize"),
            )
        };

        let first = mapper
            .map_notification(&notification("th1"), first_thread)
            .expect("first-thread item should map");
        let second = mapper
            .map_notification(&notification("th2"), second_thread)
            .expect("second-thread item should map");
        let item_id = |event| match event {
            AgentEvent::ItemStarted { item, .. } => item.id,
            other => panic!("expected item start, got {other:?}"),
        };

        assert_ne!(item_id(first), item_id(second));
    }

    #[test]
    fn native_turn_ids_are_scoped_to_their_thread() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let first_thread = ThreadId::new();
        let second_thread = ThreadId::new();
        mapper.register_thread("th1".into(), first_thread);
        mapper.register_thread("th2".into(), second_thread);
        let notification = |thread_id: &str| {
            Notification::TurnStarted(
                serde_json::from_value(serde_json::json!({
                    "threadId": thread_id,
                    "turn": { "id": "copied_turn", "status": "inProgress" }
                }))
                .expect("turn start should deserialize"),
            )
        };

        let first = mapper
            .map_notification(&notification("th1"), first_thread)
            .expect("first-thread turn should map");
        let second = mapper
            .map_notification(&notification("th2"), second_thread)
            .expect("second-thread turn should map");
        let turn_id = |event| match event {
            AgentEvent::TurnStarted { turn, .. } => turn,
            other => panic!("expected turn start, got {other:?}"),
        };

        assert_ne!(turn_id(first), turn_id(second));
    }

    #[test]
    fn running_commands_with_reused_item_ids_remain_independent() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let running_command = |process_id: &str| {
            serde_json::json!({
                "type": "commandExecution",
                "id": "reused_command",
                "command": "sleep 60",
                "cwd": "/tmp/project",
                "commandActions": [],
                "status": "inProgress",
                "processId": process_id
            })
        };
        let completed_command = |process_id: &str| {
            serde_json::json!({
                "type": "commandExecution",
                "id": "reused_command",
                "command": "sleep 60",
                "cwd": "/tmp/project",
                "commandActions": [],
                "aggregatedOutput": "",
                "status": "completed",
                "exitCode": 0,
                "processId": process_id,
                "durationMs": 1000
            })
        };

        mapper.map_notification(
            &started_item_in_turn(running_command("proc_1"), "t1"),
            thread,
        );
        mapper.map_notification(
            &started_item_in_turn(running_command("proc_2"), "t2"),
            thread,
        );
        assert_eq!(mapper.native_turn_for_process(thread, "proc_1"), Some("t1"));
        assert_eq!(mapper.native_turn_for_process(thread, "proc_2"), Some("t2"));

        mapper.map_notification(
            &completed_item_in_turn(completed_command("proc_1"), "t1"),
            thread,
        );
        assert!(mapper.has_running_commands());
        assert_eq!(mapper.native_turn_for_process(thread, "proc_1"), None);
        assert_eq!(mapper.native_turn_for_process(thread, "proc_2"), Some("t2"));

        mapper.map_notification(
            &completed_item_in_turn(completed_command("proc_2"), "t2"),
            thread,
        );
        assert!(!mapper.has_running_commands());
    }

    #[test]
    fn command_process_tracks_native_turn_for_interrupt() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();

        assert!(matches!(
            mapper.map_notification(&turn_started("native_turn_1"), thread),
            Some(AgentEvent::TurnStarted { .. })
        ));
        assert_eq!(
            mapper.active_native_turn_for_thread(thread),
            Some("native_turn_1")
        );

        let start = started_item_in_turn(
            serde_json::json!({
                "type": "commandExecution",
                "id": "cmd1",
                "command": "sleep 60",
                "cwd": "/tmp/project",
                "commandActions": [],
                "status": "inProgress",
                "processId": "proc_1"
            }),
            "native_turn_1",
        );
        assert!(matches!(
            mapper.map_notification(&start, thread),
            Some(AgentEvent::ItemStarted { .. })
        ));
        assert_eq!(
            mapper.native_turn_for_process(thread, "proc_1"),
            Some("native_turn_1")
        );

        let completed = completed_item(serde_json::json!({
            "type": "commandExecution",
            "id": "cmd1",
            "command": "sleep 60",
            "cwd": "/tmp/project",
            "commandActions": [],
            "aggregatedOutput": "",
            "status": "failed",
            "exitCode": 130,
            "processId": "proc_1",
            "durationMs": 60000
        }));
        assert!(matches!(
            mapper.map_notification(&completed, thread),
            Some(AgentEvent::ItemCompleted { .. })
        ));
        assert_eq!(mapper.native_turn_for_process(thread, "proc_1"), None);

        assert!(matches!(
            mapper.map_notification(&turn_completed("native_turn_1"), thread),
            Some(AgentEvent::TurnCompleted { .. })
        ));
        assert_eq!(mapper.active_native_turn_for_thread(thread), None);
    }

    #[test]
    fn turn_start_response_id_is_reused_by_turn_notifications() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();

        let acknowledged = mapper
            .register_active_turn(thread, "native_turn_1")
            .expect("native turn id registers");
        assert_eq!(
            mapper.active_native_turn_for_thread(thread),
            Some("native_turn_1")
        );

        match mapper.map_notification(&turn_started("native_turn_1"), thread) {
            Some(AgentEvent::TurnStarted { turn, .. }) => assert_eq!(turn, acknowledged),
            other => panic!("expected TurnStarted, got {other:?}"),
        }
        match mapper.map_notification(&turn_completed("native_turn_1"), thread) {
            Some(AgentEvent::TurnCompleted { turn, .. }) => assert_eq!(turn, acknowledged),
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
        assert_eq!(mapper.active_native_turn_for_thread(thread), None);
    }

    #[test]
    fn turn_start_response_without_id_is_rejected() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        assert!(mapper.register_active_turn(ThreadId::new(), "").is_none());
        assert!(
            mapper
                .register_active_turn(ThreadId::new(), "   ")
                .is_none()
        );
    }

    #[test]
    fn clear_active_turn_removes_registered_native_turn() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        assert!(
            mapper
                .register_active_turn(thread, "native_turn_1")
                .is_some()
        );

        mapper.clear_active_turn(thread);

        assert_eq!(mapper.active_native_turn_for_thread(thread), None);
    }

    #[test]
    fn mcp_tool_call_item_preserves_tool_fields() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "mcpToolCall",
            "id": "tool1",
            "server": "cf-tools",
            "tool": "jira_search",
            "arguments": { "jql": "project = ERE" },
            "status": "failed",
            "error": { "message": "bad query" }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall {
                    name,
                    input,
                    server,
                    status,
                    error,
                    ..
                } => {
                    assert_eq!(name, "jira_search");
                    assert_eq!(input["jql"], "project = ERE");
                    assert_eq!(server.as_deref(), Some("cf-tools"));
                    assert_eq!(status.as_deref(), Some("failed"));
                    assert_eq!(error.as_deref(), Some("bad query"));
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_call_item_preserves_success_status() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "mcpToolCall",
            "id": "tool1",
            "server": "cf-tools",
            "tool": "wiki_search",
            "arguments": { "query": "text ~ \"Giskard\"" },
            "status": "completed",
            "result": { "content": [{ "type": "text", "text": "found" }] }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall {
                    name,
                    server,
                    status,
                    error,
                    output,
                    ..
                } => {
                    assert_eq!(name, "wiki_search");
                    assert_eq!(server.as_deref(), Some("cf-tools"));
                    assert_eq!(status.as_deref(), Some("completed"));
                    assert_eq!(error, None);
                    assert!(output.is_some(), "successful tool result should be kept");
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn collab_agent_spawn_maps_to_subagent_link() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "collabAgentToolCall",
            "id": "collab1",
            "tool": "spawnAgent",
            "status": "completed",
            "prompt": "Investigate the issue",
            "model": "gpt-5.6-terra",
            "senderThreadId": "parent-native",
            "receiverThreadIds": ["child-native"],
            "agentsStates": {
                "child-native": { "status": "completed", "message": "Done" }
            }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall {
                    name,
                    server,
                    metadata,
                    subagent,
                    ..
                } => {
                    assert_eq!(name, "spawnAgent");
                    assert_eq!(server.as_deref(), Some("collab-agent"));
                    assert_eq!(metadata, None);
                    let subagent = subagent.expect("spawn link is preserved");
                    assert_eq!(subagent.harness_thread_id, "child-native");
                    assert_eq!(subagent.path, None);
                    assert_eq!(
                        subagent.initial_prompt.as_deref(),
                        Some("Investigate the issue")
                    );
                    assert_eq!(subagent.action, SubagentAction::Spawned);
                    assert_eq!(subagent.status, Some(SubagentStatus::Completed));
                    assert_eq!(subagent.message.as_deref(), Some("Done"));
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn legacy_collab_agent_spawn_start_without_receiver_has_no_link() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = started_item(serde_json::json!({
            "type": "collabAgentToolCall",
            "id": "collab-start",
            "tool": "spawnAgent",
            "status": "inProgress",
            "prompt": "Investigate while streaming",
            "model": "gpt-5.5",
            "senderThreadId": "parent-native",
            "receiverThreadIds": [],
            "agentsStates": {}
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemStarted { item, .. } => {
                let tool = item.tool.expect("spawn start metadata is preserved");
                assert_eq!(tool.name, "spawnAgent");
                assert_eq!(tool.subagent, None);
            }
            other => panic!("expected item start, got {other:?}"),
        }
    }

    #[test]
    fn collab_agent_spawn_does_not_use_receiver_id_as_display_path() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "collabAgentToolCall",
            "id": "collab1",
            "tool": "spawnAgent",
            "status": "completed",
            "prompt": "Investigate the issue",
            "model": "gpt-5.6-terra",
            "senderThreadId": "parent-native",
            "receiverThreadIds": ["child-native"],
            "agentsStates": {
                "child-native": { "status": "completed", "message": "Done" }
            }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall { subagent, .. } => {
                    let subagent = subagent.expect("spawn link is preserved");
                    assert_eq!(subagent.harness_thread_id, "child-native");
                    assert_eq!(subagent.path, None);
                    assert_eq!(subagent.status, Some(SubagentStatus::Completed));
                    assert_eq!(subagent.message.as_deref(), Some("Done"));
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn collab_agent_state_is_selected_by_receiver_thread_id() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "collabAgentToolCall",
            "id": "collab1",
            "tool": "sendInput",
            "status": "completed",
            "prompt": "Continue",
            "model": null,
            "senderThreadId": "parent-native",
            "receiverThreadIds": ["child-native"],
            "agentsStates": {
                "aaa-other-child": { "status": "completed", "message": "Wrong child" },
                "child-native": { "status": "running", "message": "Still working" }
            }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall { subagent, .. } => {
                    let subagent = subagent.expect("interaction link is preserved");
                    assert_eq!(subagent.harness_thread_id, "child-native");
                    assert_eq!(subagent.path, None);
                    assert_eq!(subagent.initial_prompt, None);
                    assert_eq!(subagent.action, SubagentAction::Interacted);
                    assert_eq!(subagent.status, Some(SubagentStatus::Running));
                    assert_eq!(subagent.message.as_deref(), Some("Still working"));
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn legacy_collab_lifecycle_tools_map_single_child_links() {
        for (tool, expected_action, status) in [
            ("resumeAgent", SubagentAction::Started, "running"),
            ("wait", SubagentAction::Interacted, "completed"),
            ("closeAgent", SubagentAction::Interrupted, "shutdown"),
        ] {
            let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
            let notif = completed_item(serde_json::json!({
                "type": "collabAgentToolCall",
                "id": format!("collab-{tool}"),
                "tool": tool,
                "status": "completed",
                "prompt": null,
                "model": null,
                "senderThreadId": "parent-native",
                "receiverThreadIds": ["child-native"],
                "agentsStates": {
                    "child-native": { "status": status, "message": "Lifecycle result" }
                }
            }));

            match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
                AgentEvent::ItemCompleted { item, .. } => match item.payload {
                    ItemPayload::ToolCall { subagent, .. } => {
                        let subagent = subagent.expect("lifecycle link is preserved");
                        assert_eq!(subagent.harness_thread_id, "child-native");
                        assert_eq!(subagent.action, expected_action);
                        assert_eq!(subagent.message.as_deref(), Some("Lifecycle result"));
                    }
                    other => panic!("expected tool call, got {other:?}"),
                },
                other => panic!("expected item completion, got {other:?}"),
            }
        }
    }

    /// Codex emits `functionCallOutput` for a tool result the client supplied on `turn/start`. The
    /// item carries the tool's name, namespace, and output but never the arguments, so the recorded
    /// input stays `null` rather than an invented object.
    #[test]
    fn function_call_output_maps_to_a_tool_call_without_input() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "functionCallOutput",
            "id": "function-output",
            "name": "lookup_invoice",
            "namespace": "acme",
            "output": "invoice 42 is paid"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => {
                assert_eq!(item.harness_item_id, "function-output");
                match item.payload {
                    ItemPayload::ToolCall {
                        name,
                        input,
                        output,
                        server,
                        status,
                        subagent,
                        ..
                    } => {
                        assert_eq!(name, "lookup_invoice");
                        assert_eq!(input, Value::Null);
                        // A text body stays a JSON string so the transcript shows the tool's own
                        // text instead of a wrapper object.
                        assert_eq!(output, Some(Value::String("invoice 42 is paid".into())));
                        assert_eq!(server.as_deref(), Some("acme"));
                        assert_eq!(status, None);
                        assert_eq!(subagent, None);
                    }
                    other => panic!("expected tool call, got {other:?}"),
                }
            }
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    /// The Responses-API content-item form of the same body is kept structured, and a namespace-less
    /// output reports no server.
    #[test]
    fn function_call_output_content_items_are_kept_structured() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "functionCallOutput",
            "id": "function-output",
            "name": "render_chart",
            "output": [{ "type": "input_text", "text": "done" }]
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall { output, server, .. } => {
                    assert_eq!(
                        output,
                        Some(serde_json::json!([{ "type": "input_text", "text": "done" }]))
                    );
                    assert_eq!(server, None);
                }
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    /// `completed` joins `interrupted` as a terminal sub-agent action; the server reads it as
    /// evidence that never arms a passive monitor.
    #[test]
    fn subagent_activity_completion_maps_to_a_terminal_action() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "subAgentActivity",
            "id": "subagent1",
            "kind": "completed",
            "agentThreadId": "child-native",
            "agentPath": "/root/explorer"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity {
                    title, subagent, ..
                } => {
                    assert_eq!(title, "Sub-agent explorer completed");
                    let subagent = subagent.expect("activity links the child");
                    assert_eq!(subagent.action, SubagentAction::Completed);
                    assert_eq!(subagent.harness_thread_id, "child-native");
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    /// Codex can report terminal collaboration activity in an `item/started` frame. Keep the
    /// raw JSON-RPC boundary covered because an SDK enum drift here terminates the whole stream
    /// before the mapper sees the notification.
    #[test]
    fn started_subagent_completion_deserializes() {
        #[derive(serde::Deserialize)]
        struct ItemStartedEnvelope {
            method: String,
            params: ItemStartedNotification,
        }

        let raw = r#"{
            "method": "item/started",
            "params": {
                "item": {
                    "agentPath": "/root/codex_semantics",
                    "agentThreadId": "child-native",
                    "id": "subagent-completed-child-native",
                    "kind": "completed",
                    "type": "subAgentActivity"
                },
                "startedAtMs": 1788336000388,
                "threadId": "parent-native",
                "turnId": "parent-turn"
            }
        }"#;
        let envelope: ItemStartedEnvelope = serde_json::from_str(raw).unwrap();
        assert_eq!(envelope.method, "item/started");
        match envelope.params.item.payload {
            codex_codes::ThreadItemPayload::SubAgentActivity { id, kind, .. } => {
                assert_eq!(id, "subagent-completed-child-native");
                assert_eq!(kind, codex_codes::SubAgentActivityKind::Completed);
            }
            other => panic!("expected sub-agent activity, got {other:?}"),
        }
    }

    #[test]
    fn legacy_wait_with_multiple_receivers_has_no_ambiguous_link() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "collabAgentToolCall",
            "id": "collab-wait",
            "tool": "wait",
            "status": "completed",
            "prompt": null,
            "model": null,
            "senderThreadId": "parent-native",
            "receiverThreadIds": ["child-a", "child-b"],
            "agentsStates": {
                "child-a": { "status": "completed", "message": "A" },
                "child-b": { "status": "completed", "message": "B" }
            }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall { subagent, .. } => assert_eq!(subagent, None),
                other => panic!("expected tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn subagent_activity_maps_to_subagent_link() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "subAgentActivity",
            "id": "subagent1",
            "kind": "interacted",
            "agentThreadId": "child-native",
            "agentPath": "explorer"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity {
                    title,
                    detail,
                    metadata,
                    subagent,
                    ..
                } => {
                    assert_eq!(title, "Sub-agent explorer interacted");
                    assert_eq!(detail, None);
                    assert_eq!(metadata, None);
                    let subagent = subagent.expect("activity link is preserved");
                    assert_eq!(subagent.harness_thread_id, "child-native");
                    assert_eq!(subagent.path.as_deref(), Some("explorer"));
                    assert_eq!(subagent.action, SubagentAction::Interacted);
                    assert_eq!(subagent.status, None);
                    assert_eq!(subagent.message, None);
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn subagent_activity_detail_names_the_resolved_model_and_effort() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "subAgentActivity",
            "id": "subagent-model",
            "kind": "started",
            "agentThreadId": "child-native",
            "agentPath": "/root/explorer",
            "model": "gpt-6-sol",
            "reasoningEffort": "high"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity { detail, .. } => {
                    assert_eq!(detail.as_deref(), Some("model: gpt-6-sol · effort: high"));
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }

        assert_eq!(
            subagent_activity_detail(None, Some(&codex_codes::ReasoningEffort("low".into()))),
            Some("effort: low".into())
        );
    }

    #[test]
    fn current_subagent_started_activity_maps_without_inventing_a_prompt() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "subAgentActivity",
            "id": "subagent-started",
            "kind": "started",
            "agentThreadId": "child-native",
            "agentPath": "/root/explorer"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity {
                    title,
                    detail,
                    subagent,
                    ..
                } => {
                    assert_eq!(title, "Sub-agent explorer started");
                    assert_eq!(detail, None);
                    let subagent = subagent.expect("started activity exposes the child link");
                    assert_eq!(subagent.harness_thread_id, "child-native");
                    assert_eq!(subagent.path.as_deref(), Some("/root/explorer"));
                    assert_eq!(subagent.initial_prompt, None);
                    assert_eq!(subagent.action, SubagentAction::Started);
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn subagent_activity_title_uses_path_leaf_with_a_safe_fallback() {
        assert_eq!(
            subagent_activity_title(
                "/root/nested_reload_parent",
                &codex_codes::SubAgentActivityKind::Started,
            ),
            "Sub-agent nested_reload_parent started"
        );
        assert_eq!(
            subagent_activity_title("///", &codex_codes::SubAgentActivityKind::Interrupted),
            "Sub-agent interrupted"
        );
    }

    #[test]
    fn mcp_tool_call_started_preserves_pending_tool_metadata() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = started_item(serde_json::json!({
            "type": "mcpToolCall",
            "id": "tool1",
            "server": "cf-tools",
            "tool": "gitlab_get_merge_request",
            "arguments": { "project_path": "cloudflare/iac/terraform-github-cloudflare", "mr_iid": 1534 },
            "status": "inProgress"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemStarted { item, .. } => {
                assert_eq!(item.kind, ItemKind::ToolCall);
                let tool = item.tool.expect("tool metadata should be present");
                assert_eq!(tool.name, "gitlab_get_merge_request");
                assert_eq!(tool.server.as_deref(), Some("cf-tools"));
                assert_eq!(tool.status.as_deref(), Some("in_progress"));
                assert_eq!(tool.input["mr_iid"], 1534);
                assert_eq!(tool.started_at_ms, 500);
            }
            other => panic!("expected item start, got {other:?}"),
        }
    }

    fn completed_duration(mapper: &mut CodexMapper, thread: ThreadId, item: Value) -> Option<i64> {
        match mapper
            .map_notification(&completed_item(item), thread)
            .unwrap()
        {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::ToolCall { duration_ms, .. }
                | ItemPayload::CommandExecution { duration_ms, .. } => duration_ms,
                other => panic!("expected a command or tool call, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    /// Every finished command or tool call has a duration: Codex's own `durationMs` when it sends
    /// one, otherwise its completion time less the start the adapter reported.
    #[test]
    fn finished_items_keep_codexs_duration_or_take_it_from_their_start() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        let mcp = serde_json::json!({
            "type": "mcpToolCall",
            "id": "tool1",
            "server": "cf-tools",
            "tool": "wiki_search",
            "arguments": {},
            "status": "inProgress"
        });
        mapper.map_notification(&started_item(mcp), thread).unwrap();
        let duration = completed_duration(
            &mut mapper,
            thread,
            serde_json::json!({
                "type": "mcpToolCall",
                "id": "tool1",
                "server": "cf-tools",
                "tool": "wiki_search",
                "arguments": {},
                "status": "completed",
                "durationMs": 42
            }),
        );
        assert_eq!(duration, Some(42));

        let dynamic = |status: &str| {
            serde_json::json!({
                "type": "dynamicToolCall",
                "id": "tool2",
                "tool": "lookup",
                "arguments": {},
                "status": status
            })
        };
        mapper
            .map_notification(&started_item(dynamic("inProgress")), thread)
            .unwrap();
        // Started at 500, completed at 1000.
        let duration = completed_duration(&mut mapper, thread, dynamic("completed"));
        assert_eq!(duration, Some(500));

        // A command that outlives its turn first completes still running: no duration yet, and
        // the start is kept for the completion that ends it.
        let command = |status: &str| {
            serde_json::json!({
                "type": "commandExecution",
                "id": "cmd1",
                "command": "sleep 60",
                "cwd": "/tmp/project",
                "commandActions": [],
                "status": status
            })
        };
        mapper
            .map_notification(&started_item(command("inProgress")), thread)
            .unwrap();
        let duration = completed_duration(&mut mapper, thread, command("inProgress"));
        assert_eq!(duration, None);
        let duration = completed_duration(&mut mapper, thread, command("completed"));
        assert_eq!(duration, Some(500));
        assert!(mapper.item_started_at_ms.is_empty());
    }

    /// A start whose item never completes goes with its turn, except a command still running,
    /// whose completion may come after the turn.
    #[test]
    fn item_starts_are_dropped_with_their_turn_except_running_commands() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = ThreadId::new();
        mapper
            .map_notification(
                &started_item(serde_json::json!({
                    "type": "dynamicToolCall",
                    "id": "tool1",
                    "tool": "lookup",
                    "arguments": {},
                    "status": "inProgress"
                })),
                thread,
            )
            .unwrap();
        mapper
            .map_notification(
                &started_item(serde_json::json!({
                    "type": "commandExecution",
                    "id": "cmd1",
                    "command": "sleep 60",
                    "cwd": "/tmp/project",
                    "commandActions": [],
                    "status": "inProgress"
                })),
                thread,
            )
            .unwrap();
        assert_eq!(mapper.item_started_at_ms.len(), 2);

        mapper
            .map_notification(&turn_completed("t1"), thread)
            .unwrap();
        let kept: Vec<String> = mapper
            .item_started_at_ms
            .keys()
            .map(|key| key.native_item_id.to_string())
            .collect();
        assert_eq!(kept, vec!["cmd1"]);

        mapper.running_commands.clear();
        mapper.clear_active_turn(thread);
        assert!(mapper.item_started_at_ms.is_empty());
    }

    #[test]
    fn codex_non_chat_item_maps_to_activity() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "webSearch",
            "id": "search1",
            "query": "rust serde",
            "action": { "type": "search", "query": "rust serde" }
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity { title, detail, .. } => {
                    assert_eq!(title, "Web search");
                    assert_eq!(detail.as_deref(), Some("rust serde"));
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn image_view_item_maps_to_previewable_activity() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "imageView",
            "id": "image1",
            "path": "/tmp/project/screenshot.png"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity {
                    title,
                    detail,
                    metadata,
                    ..
                } => {
                    assert_eq!(title, "Image viewed");
                    assert_eq!(detail.as_deref(), Some("/tmp/project/screenshot.png"));
                    let metadata = metadata.expect("raw Codex item metadata is preserved");
                    assert_eq!(metadata["type"], "imageView");
                    assert_eq!(metadata["id"], "image1");
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    fn image_generation_detail(item: Value) -> String {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        match mapper
            .map_notification(&completed_item(item), ThreadId::new())
            .unwrap()
        {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity { title, detail, .. } => {
                    assert_eq!(title, "Image generation");
                    detail.expect("image generation always has a detail")
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn image_generation_shows_an_inline_result_or_a_file_reference() {
        assert_eq!(
            image_generation_detail(serde_json::json!({
                "type": "imageGeneration",
                "id": "gen-inline",
                "status": "completed",
                "result": "aGVsbG8="
            })),
            "status: completed\nresult: aGVsbG8="
        );
        assert_eq!(
            image_generation_detail(serde_json::json!({
                "type": "imageGeneration",
                "id": "gen-file",
                "status": "completed",
                "fileId": "file_abc",
                "savedPath": "/tmp/project/out.png"
            })),
            "status: completed\nsaved: /tmp/project/out.png\nfile: file_abc"
        );
        // A migration-era item with both an empty `result` and a `fileId` resolves to the file.
        assert_eq!(
            image_generation_detail(serde_json::json!({
                "type": "imageGeneration",
                "id": "gen-both",
                "status": "completed",
                "result": "",
                "fileId": "file_abc"
            })),
            "status: completed\nfile: file_abc"
        );
    }

    #[test]
    fn image_generation_lists_the_input_images_it_read() {
        assert_eq!(
            image_generation_detail(serde_json::json!({
                "type": "imageGeneration",
                "id": "gen-edit",
                "status": "completed",
                "result": "",
                "revisedPrompt": "a red bicycle",
                "inputImages": [
                    {"path": "/tmp/project/a.png", "sha256": "00"},
                    {"path": "/tmp/project/b.png", "sha256": "11"}
                ]
            })),
            "status: completed\nprompt: a red bicycle\ninput: /tmp/project/a.png\ninput: /tmp/project/b.png"
        );
    }

    #[test]
    fn context_compaction_item_maps_to_clean_activity() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let notif = completed_item(serde_json::json!({
            "type": "contextCompaction",
            "id": "compact1"
        }));

        match mapper.map_notification(&notif, ThreadId::new()).unwrap() {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::Activity {
                    title,
                    detail,
                    metadata,
                    ..
                } => {
                    assert_eq!(title, "Context compacted");
                    assert_eq!(detail, None);
                    assert_eq!(metadata, None);
                }
                other => panic!("expected activity, got {other:?}"),
            },
            other => panic!("expected item completion, got {other:?}"),
        }
    }

    #[test]
    fn additional_item_deltas_are_mapped() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();

        let plan = Notification::PlanDelta(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "plan1",
                "delta": "step one"
            }))
            .unwrap(),
        );
        assert_eq!(
            text_delta(mapper.map_notification(&plan, fallback).unwrap()),
            "step one"
        );

        let patch = Notification::FileChangePatchUpdated(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "fc1",
                "changes": [
                    { "path": "src/main.rs", "kind": { "type": "delete" }, "diff": "" }
                ]
            }))
            .unwrap(),
        );
        assert_eq!(
            text_delta(mapper.map_notification(&patch, fallback).unwrap()),
            "deleted src/main.rs"
        );

        let reasoning = Notification::ReasoningTextDelta(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "r1",
                "delta": "thinking"
            }))
            .unwrap(),
        );
        assert_eq!(
            text_delta(mapper.map_notification(&reasoning, fallback).unwrap()),
            "thinking"
        );

        let progress = Notification::McpToolCallProgress(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "tool1",
                "message": "running"
            }))
            .unwrap(),
        );
        assert_eq!(
            text_delta(mapper.map_notification(&progress, fallback).unwrap()),
            "running"
        );
    }

    #[test]
    fn reasoning_summary_part_added_binds_item_id_for_later_deltas() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let part = Notification::ReasoningSummaryPartAdded(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "reasoning1",
                "summaryIndex": 0
            }))
            .unwrap(),
        );

        assert!(mapper.item_ids.is_empty());
        assert!(mapper.map_notification(&part, fallback).is_none());
        let turn = *mapper
            .turn_ids
            .get(&NativeTurnKey::new(
                fallback,
                NativeTurnId::new("t1".into()),
            ))
            .expect("summary part should bind native turn id");
        let expected_item = *mapper
            .item_ids
            .get(&NativeItemKey::new(
                fallback,
                turn,
                NativeItemId::new("reasoning1".into()),
            ))
            .expect("summary part should bind native item id");

        let delta = Notification::ReasoningDelta(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "reasoning1",
                "summaryIndex": 0,
                "delta": "summary"
            }))
            .unwrap(),
        );

        match mapper.map_notification(&delta, fallback).unwrap() {
            AgentEvent::ItemDelta { item_id, .. } => assert_eq!(item_id, expected_item),
            other => panic!("expected reasoning delta, got {other:?}"),
        }
    }

    fn error_message(event: AgentEvent) -> String {
        match event {
            AgentEvent::Error {
                error: giskard_core::error::HarnessError::Protocol(msg),
                ..
            } => msg,
            other => panic!("expected protocol error, got {other:?}"),
        }
    }

    /// An `error` notification must surface Codex's real message and classification — not the old
    /// `protocol error: error` placeholder that discarded `message`/`codexErrorInfo`.
    #[test]
    fn error_notification_surfaces_message_and_classification() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();

        // Real cause available in `message` + structured `codexErrorInfo`.
        let unauthorized = Notification::Error(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "willRetry": false,
                "error": {
                    "message": "No API key configured for provider openai",
                    "codexErrorInfo": "unauthorized"
                }
            }))
            .unwrap(),
        );
        match mapper.map_notification(&unauthorized, fallback).unwrap() {
            AgentEvent::Error {
                turn: Some(turn),
                error: giskard_core::error::HarnessError::Protocol(msg),
                ..
            } => {
                assert_eq!(turn, mapper.resolve_turn(fallback, "t1"));
                assert_eq!(
                    msg,
                    "unauthorized: No API key configured for provider openai"
                );
            }
            other => panic!("expected turn-scoped protocol error, got {other:?}"),
        }

        // Connection failure carries an HTTP status; retry is flagged.
        let http = Notification::Error(
            serde_json::from_value(serde_json::json!({
                "willRetry": true,
                "error": {
                    "message": "stream failed",
                    "codexErrorInfo": { "httpConnectionFailed": { "httpStatusCode": 503 } }
                }
            }))
            .unwrap(),
        );
        assert_eq!(
            error_message(mapper.map_notification(&http, fallback).unwrap()),
            "httpConnectionFailed (HTTP 503): stream failed (retrying)"
        );

        // Even with an empty error object we never emit a bare "error".
        let empty = Notification::Error(
            serde_json::from_value(serde_json::json!({ "error": {} })).unwrap(),
        );
        assert_eq!(
            error_message(mapper.map_notification(&empty, fallback).unwrap()),
            "Codex reported an unspecified error"
        );
    }

    /// A non-retryable `error` is fatal (drives a synthesized Failed turn); a retryable one is not.
    #[test]
    fn fatal_turn_error_detects_non_retryable_errors() {
        let fatal: Notification = Notification::Error(
            serde_json::from_value(serde_json::json!({
                "willRetry": false,
                "error": { "message": "Quota exceeded", "codexErrorInfo": "usageLimitExceeded" }
            }))
            .unwrap(),
        );
        assert_eq!(
            fatal_turn_error(&fatal).as_deref(),
            Some("usageLimitExceeded: Quota exceeded")
        );

        let retryable: Notification = Notification::Error(
            serde_json::from_value(serde_json::json!({
                "willRetry": true,
                "error": { "message": "transient blip" }
            }))
            .unwrap(),
        );
        assert!(fatal_turn_error(&retryable).is_none());

        // A non-error notification is never fatal.
        let plan = Notification::PlanDelta(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1", "turnId": "t1", "itemId": "p1", "delta": "x"
            }))
            .unwrap(),
        );
        assert!(fatal_turn_error(&plan).is_none());
    }

    /// A misalignment block is fatal and puts its reason in `misalignment.detailedExplanation`;
    /// composing only `message` would surface the refusal without saying what was refused.
    #[test]
    fn misalignment_explanation_is_kept_in_the_turn_error() {
        let blocked: Notification = Notification::Error(
            serde_json::from_value(serde_json::json!({
                "willRetry": false,
                "error": {
                    "message": "Turn blocked",
                    "misalignment": {
                        "errorType": "policy",
                        "detailedExplanation": "The requested change would disable audit logging",
                        "steer": { "message": "Confirm you want to proceed" }
                    }
                }
            }))
            .unwrap(),
        );
        assert_eq!(
            fatal_turn_error(&blocked).as_deref(),
            Some("Turn blocked: The requested change would disable audit logging")
        );

        // An explanation the message already carries is not repeated.
        let repeated: Notification = Notification::Error(
            serde_json::from_value(serde_json::json!({
                "willRetry": false,
                "error": {
                    "message": "Turn blocked: audit logging",
                    "additionalDetails": "audit logging",
                    "misalignment": { "detailedExplanation": "audit logging" }
                }
            }))
            .unwrap(),
        );
        assert_eq!(
            fatal_turn_error(&repeated).as_deref(),
            Some("Turn blocked: audit logging")
        );
    }

    /// A Codex `warning` is a non-fatal advisory: it maps to `Notice`, not `Error`, so it never
    /// fails the turn or the pending message (which previously caused a duplicate user bubble).
    #[test]
    fn warning_notification_maps_to_notice() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let warn = Notification::Warning(
            serde_json::from_value(serde_json::json!({
                "message": "Model metadata for `glm` not found. Using fallback."
            }))
            .unwrap(),
        );
        match mapper.map_notification(&warn, ThreadId::new()).unwrap() {
            AgentEvent::Notice { message, .. } => {
                assert!(message.contains("Model metadata"), "got {message:?}");
            }
            other => panic!("expected Notice, got {other:?}"),
        }
    }

    /// With no usage notification, a completed turn reports zero (not a panic).
    #[test]
    fn token_usage_defaults_to_zero() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let completed = Notification::TurnCompleted(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turn": { "id": "t9", "status": "completed" }
            }))
            .unwrap(),
        );
        match mapper
            .map_notification(&completed, ThreadId::new())
            .unwrap()
        {
            AgentEvent::TurnCompleted { usage, .. } => assert_eq!(usage.total, 0),
            other => panic!("expected TurnCompleted, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_from_request_user_input_is_promoted() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let scoped_thread = ThreadId::new();
        mapper.register_thread("thread1".into(), scoped_thread);
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "itemId": "input1",
                "threadId": "thread1",
                "turnId": "turn1",
                "questions": [{
                    "id": "mcp_tool_call_approval_call_42",
                    "header": "Approve app tool call?",
                    "question": "Allow brave-search to run tool \"brave_web_search\"?",
                    "options": [
                        { "label": "Allow", "description": "Run the tool and continue." },
                        { "label": "Allow for this session", "description": "Run the tool and remember this choice for this session." },
                        { "label": "Cancel", "description": "Cancel this tool call." }
                    ]
                }]
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::String("mcp1".into()), &request, fallback)
            .unwrap();
        match event {
            AgentEvent::ApprovalRequested {
                thread, request, ..
            } => {
                assert_eq!(thread, scoped_thread);
                assert_eq!(request.id, ApprovalId("mcp1".into()));
                match request.kind {
                    ApprovalKind::McpToolCall { server, tool_name } => {
                        assert_eq!(server, "brave-search");
                        assert_eq!(tool_name, "brave_web_search");
                    }
                    other => panic!("expected McpToolCall, got {other:?}"),
                }
                // Session option was advertised by Codex.
                assert!(
                    request
                        .available
                        .contains(&ApprovalDecision::AcceptForSession)
                );
            }
            other => panic!("expected ApprovalRequested, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_without_session_option_omits_accept_for_session() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "i1",
                "questions": [{
                    "id": "mcp_tool_call_approval_call_1",
                    "header": "Approve app tool call?",
                    "question": "Allow my-server to run tool \"my_tool\"?",
                    "options": [
                        { "label": "Allow", "description": "" },
                        { "label": "Cancel", "description": "" }
                    ]
                }]
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::Integer(7), &request, fallback)
            .unwrap();
        match event {
            AgentEvent::ApprovalRequested { request, .. } => {
                assert!(
                    !request
                        .available
                        .contains(&ApprovalDecision::AcceptForSession)
                );
            }
            other => panic!("expected ApprovalRequested, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_without_turn_uses_active_turn() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let active_turn = mapper
            .register_active_turn(fallback, "active-turn")
            .expect("active turn");
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "",
                "turnId": "",
                "itemId": "i1",
                "questions": [{
                    "id": "mcp_tool_call_approval_call_1",
                    "header": "Approve app tool call?",
                    "question": "Allow cf-mcp to run tool \"wiki_search\"?",
                    "options": [
                        { "label": "Allow", "description": "" },
                        { "label": "Allow for this session", "description": "" },
                        { "label": "Cancel", "description": "" }
                    ]
                }]
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(&RequestId::Integer(11), &request, fallback)
            .unwrap()
        {
            AgentEvent::ApprovalRequested { turn, request, .. } => {
                assert_eq!(turn, active_turn);
                assert_eq!(request.id, ApprovalId("11".into()));
            }
            other => panic!("expected ApprovalRequested, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_without_turn_or_active_turn_stays_generic() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "",
                "turnId": "",
                "itemId": "i1",
                "questions": [{
                    "id": "mcp_tool_call_approval_call_1",
                    "header": "Approve app tool call?",
                    "question": "Allow cf-mcp to run tool \"wiki_search\"?",
                    "options": [
                        { "label": "Allow", "description": "" },
                        { "label": "Allow for this session", "description": "" },
                        { "label": "Cancel", "description": "" }
                    ]
                }]
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(&RequestId::Integer(12), &request, fallback)
            .unwrap()
        {
            AgentEvent::ServerRequestReceived { turn, request, .. } => {
                assert!(turn.is_none());
                assert_eq!(request.id, ServerRequestId("12".into()));
                assert_eq!(request.method, "item/tool/requestUserInput");
            }
            other => panic!("expected ServerRequestReceived, got {other:?}"),
        }
    }

    #[test]
    fn non_mcp_request_user_input_stays_generic_server_request() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "i1",
                "questions": [{
                    "id": "q1",
                    "header": "Confirm",
                    "question": "Continue?"
                }]
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::String("ru1".into()), &request, fallback)
            .unwrap();
        match event {
            AgentEvent::ServerRequestReceived { request, .. } => {
                assert_eq!(request.method, "item/tool/requestUserInput");
            }
            other => panic!("expected ServerRequestReceived, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_from_elicitation_is_promoted() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "form",
                "_meta": {
                    "codex_approval_kind": "mcp_tool_call",
                    "persist": "session",
                    "tool_name": "brave_web_search",
                    "threadId": "th1",
                    "turnId": "t1"
                },
                "message": "Allow brave-search to run tool \"brave_web_search\"?",
                "requestedSchema": { "type": "object", "properties": {} }
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::String("mcp2".into()), &request, fallback)
            .unwrap();
        match event {
            AgentEvent::ApprovalRequested { request, .. } => {
                assert_eq!(request.id, ApprovalId("mcp2".into()));
                match request.kind {
                    ApprovalKind::McpToolCall { server, tool_name } => {
                        assert_eq!(server, "brave-search");
                        assert_eq!(tool_name, "brave_web_search");
                    }
                    other => panic!("expected McpToolCall, got {other:?}"),
                }
                assert!(
                    request
                        .available
                        .contains(&ApprovalDecision::AcceptForSession)
                );
            }
            other => panic!("expected ApprovalRequested, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_from_openai_elicitation_form_is_promoted() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "openaiForm",
                "_meta": {
                    "codex_approval_kind": "mcp_tool_call",
                    "tool_name": "brave_web_search",
                    "threadId": "th1",
                    "turnId": "t1"
                },
                "message": "Allow brave-search to run tool \"brave_web_search\"?",
                "requestedSchema": { "type": "object", "properties": {} }
            }))
            .unwrap(),
        );

        let event = mapper
            .map_server_request(
                &RequestId::String("mcp-openai-form".into()),
                &request,
                fallback,
            )
            .unwrap();
        match event {
            AgentEvent::ApprovalRequested { request, .. } => match request.kind {
                ApprovalKind::McpToolCall { server, tool_name } => {
                    assert_eq!(server, "brave-search");
                    assert_eq!(tool_name, "brave_web_search");
                }
                other => panic!("expected McpToolCall, got {other:?}"),
            },
            other => panic!("expected ApprovalRequested, got {other:?}"),
        }
    }

    #[test]
    fn mcp_elicitation_approval_without_turn_uses_active_turn() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let active_turn = mapper
            .register_active_turn(fallback, "active-turn")
            .expect("active turn");
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "form",
                "_meta": {
                    "codex_approval_kind": "mcp_tool_call",
                    "persist": "session",
                    "tool_name": "wiki_search"
                },
                "message": "Allow cf-mcp to run tool \"wiki_search\"?",
                "requestedSchema": { "type": "object", "properties": {} }
            }))
            .unwrap(),
        );

        match mapper
            .map_server_request(&RequestId::String("mcp-active".into()), &request, fallback)
            .unwrap()
        {
            AgentEvent::ApprovalRequested { turn, request, .. } => {
                assert_eq!(turn, active_turn);
                assert_eq!(request.id, ApprovalId("mcp-active".into()));
            }
            other => panic!("expected ApprovalRequested, got {other:?}"),
        }
    }

    #[test]
    fn non_mcp_elicitation_stays_generic_server_request() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "form",
                "message": "Need input",
                "requestedSchema": { "type": "object", "properties": {} }
            }))
            .unwrap(),
        );
        let event = mapper
            .map_server_request(&RequestId::String("e1".into()), &request, fallback)
            .unwrap();
        match event {
            AgentEvent::ServerRequestReceived { request, .. } => {
                assert_eq!(request.method, "mcpServer/elicitation/request");
            }
            other => panic!("expected ServerRequestReceived, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_response_request_user_input_shape() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::ToolRequestUserInput(
            serde_json::from_value(serde_json::json!({
                "threadId": "th1",
                "turnId": "t1",
                "itemId": "i1",
                "questions": [{
                    "id": "mcp_tool_call_approval_call_5",
                    "header": "Approve app tool call?",
                    "question": "Allow srv to run tool \"t\"?",
                    "options": [
                        { "label": "Allow" },
                        { "label": "Allow for this session" },
                        { "label": "Cancel" }
                    ]
                }]
            }))
            .unwrap(),
        );
        mapper
            .map_server_request(&RequestId::String("mcp3".into()), &request, fallback)
            .unwrap();

        // Accept (once)
        let resp = mapper
            .prepare_approval_response(&ApprovalId("mcp3".into()), &ApprovalDecision::Accept)
            .unwrap();
        match resp.response {
            ApprovalResponse::Result { value, .. } => {
                let answers = value.get("answers").unwrap();
                let q = answers.get("mcp_tool_call_approval_call_5").unwrap();
                assert_eq!(q["answers"][0], "Allow");
            }
            other => panic!("expected Result, got {other:?}"),
        }

        // Re-register and test AcceptForSession
        mapper
            .map_server_request(&RequestId::String("mcp4".into()), &request, fallback)
            .unwrap();
        let resp = mapper
            .prepare_approval_response(
                &ApprovalId("mcp4".into()),
                &ApprovalDecision::AcceptForSession,
            )
            .unwrap();
        match resp.response {
            ApprovalResponse::Result { value, .. } => {
                let q = value
                    .get("answers")
                    .unwrap()
                    .get("mcp_tool_call_approval_call_5")
                    .unwrap();
                assert_eq!(q["answers"][0], "Allow for this session");
            }
            other => panic!("expected Result, got {other:?}"),
        }
    }

    #[test]
    fn mcp_tool_approval_response_elicitation_shape() {
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let fallback = ThreadId::new();
        let request = CodexServerRequest::McpServerElicitationRequest(
            serde_json::from_value(serde_json::json!({
                "mode": "form",
                "_meta": {
                    "codex_approval_kind": "mcp_tool_call",
                    "persist": "session",
                    "tool_name": "t",
                    "threadId": "th1",
                    "turnId": "t1"
                },
                "message": "Allow srv to run tool \"t\"?",
                "requestedSchema": { "type": "object", "properties": {} }
            }))
            .unwrap(),
        );
        mapper
            .map_server_request(&RequestId::String("mcp5".into()), &request, fallback)
            .unwrap();

        let resp = mapper
            .prepare_approval_response(
                &ApprovalId("mcp5".into()),
                &ApprovalDecision::AcceptForSession,
            )
            .unwrap();
        match resp.response {
            ApprovalResponse::Result { value, .. } => {
                assert_eq!(value["action"], "accept");
                assert_eq!(value["_meta"]["persist"], "session");
            }
            other => panic!("expected Result, got {other:?}"),
        }

        // Decline
        mapper
            .map_server_request(&RequestId::String("mcp6".into()), &request, fallback)
            .unwrap();
        let resp = mapper
            .prepare_approval_response(&ApprovalId("mcp6".into()), &ApprovalDecision::Decline)
            .unwrap();
        match resp.response {
            ApprovalResponse::Result { value, .. } => {
                assert_eq!(value["action"], "decline");
            }
            other => panic!("expected Result, got {other:?}"),
        }
    }
}
