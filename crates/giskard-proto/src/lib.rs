//! Shared client↔server wire protocol types (spec §13.6).
//!
//! Defined once here so `giskard-server` and `giskard-ui` never disagree on the protocol.

use serde::{Deserialize, Serialize};

use chrono::{DateTime, Utc};
use giskard_core::ids::{InputId, ProjectId, ThreadId, TurnId};
use giskard_core::thread::ThreadKind;
use giskard_core::user_input::UserInput;

pub mod wire;
pub use wire::{
    WireAgentEvent, WireApprovalKind, WireApprovalMetadata, WireApprovalRequest,
    WireCapturedDiffDescriptor, WireCommandOutput, WireFileDiff, WireHarnessError, WireItem,
    WireItemPayload, WireItemStart, WireTextPreview, WireToolOutput, WireTurn, WireTurnItem,
};

// C1/§3.5: `giskard-proto` is the single wire vocabulary. Path-free `giskard-core` domain types
// are re-exported here so `giskard-ui` depends only on this crate; path-bearing streamed types are
// mirrored in `wire` above.
pub use giskard_core::approval::{
    ApprovalDecision, ApprovalKind, ApprovalMetadata, ApprovalRequest,
};
pub use giskard_core::diff::{DiffHunk, DiffLine};
pub use giskard_core::error::HarnessError;
pub use giskard_core::event::AgentEvent;
pub use giskard_core::ids::{ApprovalId, ItemId, ServerRequestId};
pub use giskard_core::item::{
    CommandExecutionStart, FileChangeEntry, FileChangeKind, ItemDelta, ItemKind, ItemStart,
    SteerFailure, SteerFailureReason, SubagentAction, SubagentLink, SubagentStatus,
};
pub use giskard_core::mcp::{
    McpAuthStatus, McpConnection, McpConnectionState, McpOauthStart, McpResource,
    McpResourceTemplate, McpServerInfo, McpServerStatus, McpTool,
};
pub use giskard_core::model::{Effort, ModelDescriptor, ModelRef};
pub use giskard_core::server_request::{ServerRequest, ServerRequestResponse};
pub use giskard_core::token::{ByModel, DailyTokenLedger, TokenLedger, TokenUsage};
pub use giskard_core::turn::{Mode, PermissionPreset, TurnStatus, TurnStatusKind};
pub use giskard_core::user_input::{AttachmentKind, UserAttachment};

// ---- Client → Server ----

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Subscribe {
        thread_id: ThreadId,
        /// Incremental resync cursor: the newest turn the client already has rendered. When present
        /// and resolvable, the server replies with a `HistoryDelta` of just the turns after it.
        /// An unresolvable cursor, or an omitted cursor on a fresh subscription, produces a
        /// bounded reset delta. Older-page pagination is loaded independently over HTTP.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<TurnId>,
    },
    Unsubscribe {
        thread_id: ThreadId,
    },
    /// Start a turn. The server answers the sending connection with [`ServerMessage::InputAssigned`]
    /// before it calls the harness, and puts `request_id` on any `error` for this send (spec IN2).
    SendInput {
        thread_id: ThreadId,
        /// The browser's token for this send; copied back, never checked (spec IN3).
        request_id: String,
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<UserAttachment>,
    },
    /// Append text to an already acknowledged active turn. `turn_id` is an exact precondition:
    /// a late frame must fail rather than steering whichever turn happens to be active next.
    /// Answered like [`Self::SendInput`].
    SteerInput {
        thread_id: ThreadId,
        /// The browser's token for this steer; copied back, never checked (spec IN3).
        request_id: String,
        turn_id: TurnId,
        text: String,
    },
    SwitchMode {
        thread_id: ThreadId,
        request_id: String,
        mode: Mode,
    },
    SelectModel {
        thread_id: ThreadId,
        request_id: String,
        model_ref: ModelRef,
    },
    SetPermissionPreset {
        thread_id: ThreadId,
        request_id: String,
        preset: PermissionPreset,
    },
    Interrupt {
        thread_id: ThreadId,
    },
    CompactContext {
        thread_id: ThreadId,
    },
    TerminateCommand {
        thread_id: ThreadId,
        process_id: String,
    },
    ApprovalDecision {
        thread_id: ThreadId,
        request_id: String,
        decision: ApprovalDecision,
    },
    ServerRequestResponse {
        thread_id: ThreadId,
        request_id: String,
        response: ServerRequestResponse,
    },
    SavePlan {
        thread_id: ThreadId,
        path: String,
    },
    Ping,
}

// ---- Server → Client ----

/// Audited browser projection of persisted thread metadata (spec §13.6.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadMetadata {
    pub thread_id: ThreadId,
    pub revision: u64,
    pub title: String,
    pub mode: giskard_core::turn::TurnMode,
    pub current_model: giskard_core::turn::TurnModel,
    pub context_window: u32,
    pub permission_preset: PermissionPreset,
    pub tokens: TokenLedger,
}

/// A persisted thread snapshot sent on subscribe/resync or after a committed metadata mutation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadState {
    #[serde(flatten)]
    pub metadata: ThreadMetadata,
    /// Whether a turn is in flight for this thread *right now*, answered from the server's turn
    /// gate rather than from anything persisted in [`Self::metadata`].
    ///
    /// A turn can be started over HTTP (`POST /threads/start`) before the browser's socket for that
    /// thread exists, so the client cannot always learn a turn's liveness from the event stream: if
    /// such a turn finishes before the socket attaches, its `TurnCompleted` was addressed to nobody
    /// and no [`LiveTurnSnapshot`] follows it. This flag closes that gap. The gate is held for the
    /// whole turn — reserved before the start request returns, released when the turn ends — so it
    /// also covers the window before the harness emits its first event, where the live buffer is
    /// still empty but the turn is very much running.
    /// Live metadata publications omit this field because the metadata revision cannot order a
    /// runtime transition. Subscribe/resync snapshots always include it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_turn: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RequestPayload {
    Approval { request: WireApprovalRequest },
    Server { request: ServerRequest },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RequestResolution {
    Approval { decision: ApprovalDecision },
    Server,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum RequestStatus {
    Pending,
    Responding,
    Resolved { resolution: RequestResolution },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestState {
    pub thread_id: ThreadId,
    pub request_id: String,
    /// Monotonic within this request ID for the lifetime of its runtime entry.
    pub revision: u64,
    pub payload: RequestPayload,
    pub status: RequestStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Approval,
    Server,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutstandingRequest {
    pub request_id: String,
    pub kind: RequestKind,
    pub responding: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum RuntimeTurnState {
    Idle,
    Active {
        #[serde(skip_serializing_if = "Option::is_none")]
        turn_id: Option<TurnId>,
    },
    PersistenceBlocked {
        turn_id: TurnId,
        error: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRuntimeSummary {
    pub thread_id: ThreadId,
    pub turn_state: RuntimeTurnState,
    pub outstanding_requests: Vec<OutstandingRequest>,
    /// The thread has no turn but one of its shell commands, which outlived its turn, is still
    /// running: the thread is still working. Never set while a turn runs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub command_running: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThreadRuntimeOverview {
    pub revision: u64,
    pub threads: Vec<ThreadRuntimeSummary>,
}

/// In-flight turn reconstruction on reconnect (spec §13.6). Carries wire types (§3.5).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveTurnSnapshot {
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_input: Option<UserInput>,
    /// The turn as the browser should see it, including what it is still waiting on the user for.
    ///
    /// Every `ApprovalRequested` rides along here, answered ones included; the client renders
    /// answered ones resolved using [`Self::answered_approvals`] and treats the rest as
    /// actionable. There is no separate "pending approval" field: a turn can be blocked on several
    /// approvals at once (three commands proposed together, say), and a single field would name
    /// only the most recently raised one and silently drop the rest.
    pub accumulated: Vec<WireAgentEvent>,
    /// Approvals the user already answered during this in-flight turn, with the decision they made.
    ///
    /// Approval resolution lives only in browser memory, so a reload would otherwise re-surface an
    /// answered approval as actionable — and answering it again routes a stale id to the harness,
    /// which errors (spec §13.6). Carrying the answered set lets the reconnecting client render those
    /// cards in their resolved state instead of re-prompting.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answered_approvals: Vec<AnsweredApproval>,
    /// Server requests the user already answered during this in-flight turn.
    ///
    /// A harness emits its own resolved event for these, but on its own schedule and not
    /// guaranteed at all. Until that lands the request looks outstanding in the replayed events, so
    /// a reload would render it actionable again and re-answering routes a stale id to the harness.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answered_server_requests: Vec<ServerRequestId>,
    /// Present exactly when settled items older than the tail were left out of `accumulated`
    /// (spec §13.6, LP2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub omitted: Option<OmittedItems>,
}

/// The settled items a bounded [`LiveTurnSnapshot`] left out, and where paging them starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OmittedItems {
    /// How many settled items precede the tail and were not sent.
    pub count: u32,
    /// Where paging starts (`GET …/items?before=`): the first item at or after the cut, open or
    /// completed. A position, not a content reference, which is why an open item serves as well.
    pub before: ItemId,
}

/// An approval the user resolved during an in-flight turn (part of [`LiveTurnSnapshot`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnsweredApproval {
    pub request_id: ApprovalId,
    pub decision: ApprovalDecision,
}

/// Whether a running task is a shell command or a tool/MCP call. Both are tracked and surfaced the
/// same way (right-panel row, elapsed time, stop control); they differ only in labeling and how a
/// stop request is routed (commands terminate by process id, tools interrupt the owning turn).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    #[default]
    Command,
    Tool,
}

/// A unit of agent work still running (or outliving an interrupted turn): a shell command or a
/// tool/MCP call. Formerly `RunningCommand`; generalized so tool calls share the running-work UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningTask {
    #[serde(default)]
    pub kind: TaskKind,
    pub thread_id: ThreadId,
    pub turn_id: TurnId,
    pub item_id: ItemId,
    pub harness_item_id: String,
    /// Primary label: the command line for commands, the tool name for tool calls.
    pub command: String,
    /// Short human-readable title for the command or tool call, when the harness has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Secondary label: the working directory for commands (empty for tools).
    pub cwd: String,
    /// MCP/tool server name, when this is a tool call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_id: Option<String>,
    pub started_at_ms: i64,
    pub after_turn: bool,
    #[serde(default)]
    pub terminating: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorSeverity {
    Info,
    Warning,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorInfo {
    pub code: String,
    pub severity: ErrorSeverity,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    /// Correlates a failed direct action (a metadata action, `send_input`, `steer_input`) with its
    /// browser-side pending state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// Command process the error refers to, when the failing action targeted a specific command
    /// (e.g. `terminate_command`). Lets the client scope any recovery to that one command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_id: Option<String>,
}

/// A steer the harness has not yet reported on: no echo and no failed row yet (spec SP1, SO3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSteer {
    pub input_id: InputId,
    /// The turn it steers.
    pub turn_id: TurnId,
    pub text: String,
    /// The token of the `steer_input` that sent it, so the sending tab knows its own steer after a
    /// reconnect even if its `input_assigned` was lost; other tabs ignore it.
    pub request_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Event {
        thread_id: ThreadId,
        /// The process-local sequence the event received when the runtime applied it (spec RT1,
        /// RS1). Absent for an event no live snapshot holds: an amendment to a persisted turn, a
        /// late completion, or an event that names no turn. A client always applies those.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sequence: Option<u64>,
        agent_event: Box<WireAgentEvent>,
    },
    /// Authoritative replacement state for one approval or server request.
    RequestState(RequestState),
    /// Authoritative cross-thread replacement projection; an empty vector clears stale badges.
    ThreadRuntimeOverview(ThreadRuntimeOverview),
    ThreadState(ThreadState),
    /// Authoritative result of a browser-initiated metadata mutation. This is sent even when the
    /// mutation is a no-op, so pending UI state never depends on a revision changing.
    ThreadMetadataResult {
        request_id: String,
        #[serde(flatten)]
        metadata: ThreadMetadata,
    },
    /// The id the server minted for one `send_input` / `steer_input` (spec IN2), sent only to the
    /// connection that sent it, after the checks that need no harness and before the harness is
    /// called, so it precedes every event for that input. It names the input; it does not say the
    /// agent accepted it.
    InputAssigned {
        thread_id: ThreadId,
        request_id: String,
        input_id: InputId,
    },
    /// The last ordered message of a subscribe bootstrap (spec RS3). Its history and live snapshot
    /// hold every event of the thread numbered through `through`; the client applies live events
    /// it held during the bootstrap only above it, and drops later ones at or below it. `steers`
    /// are the steers the harness has neither echoed nor refused, read under the same lock as the
    /// snapshot (SP3), so a steer is either listed here or echoed in that snapshot or the history.
    BootstrapComplete {
        thread_id: ThreadId,
        through: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        steers: Vec<PendingSteer>,
    },
    /// A steer was recorded and is about to reach the harness (SP2). Sent to every subscriber of
    /// the thread, so each tab shows it pending until its echo or its `SteerFailed`. Numbered like
    /// an `Event` (RS1).
    SteerPending {
        thread_id: ThreadId,
        sequence: u64,
        steer: PendingSteer,
    },
    /// A committed thread-catalog projection changed, or a workspace size the thread list shows.
    /// The browser refetches the authoritative project list; repeated invalidations coalesce
    /// client-side.
    ThreadCatalogChanged,
    /// A thread did something that may have changed the files or commits of the workspace it works
    /// in (spec GW1). Sent to every connected client, because the thread is often not the one on
    /// screen: a sub-agent works in its parent's workspace. It carries no status; a browser showing
    /// that workspace refetches `GET .../git/status`.
    GitWorkspaceChanged {
        project_id: ProjectId,
        /// The thread whose worktree it is, or absent for the project's checkout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree_thread_id: Option<ThreadId>,
    },
    /// Latest-wins progress of a background thread deletion, keyed by its root thread. Sent to
    /// every connected client; a slow socket sees only the most recent count.
    ThreadDeletionProgress(ThreadDeletionProgress),
    /// Bootstrap-only reconnect history, oldest-first. Normally contains turns after `since`;
    /// `reset` marks the bounded replacement returned for a stale cursor.
    HistoryDelta {
        thread_id: ThreadId,
        turns: Vec<WireTurn>,
        /// The cursor was stale; replace completed history with this bounded initial view.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        reset: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        has_more: Option<bool>,
    },
    LiveTurnSnapshot(LiveTurnSnapshot),
    RunningTasks {
        thread_id: ThreadId,
        revision: u64,
        tasks: Vec<RunningTask>,
        /// The server's clock when the message was sent, in Unix milliseconds. A task's
        /// `started_at_ms` is on this clock, so the browser counts elapsed time from it and not
        /// from a device clock that may be off.
        server_time_ms: i64,
    },
    Error {
        #[serde(flatten)]
        error: ErrorInfo,
    },
    Pong,
}

// ---- HTTP API types ----

#[derive(Debug, Clone, Deserialize)]
pub struct LoginRequest {
    pub password: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct LoginResponse {
    pub ok: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct WsTicketResponse {
    pub ticket: String,
}

/// `GET /api/status`: process-wide health. The browser reads it on a timer, before it opens a
/// WebSocket, and before it creates a thread from a draft. It carries no project or thread state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppStatus {
    /// Content identity of the server's embedded JavaScript. A tab whose page carries a different
    /// identity predates a server upgrade and must reload before it talks to the server again.
    pub ui_version: String,
    pub disk_usage: DiskUsage,
}

/// The disk usage monitor's latest projection. `checked_at` is `None` until the first sample.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskUsage {
    pub enabled: bool,
    /// The monitor's sampling interval, which is also the browser's polling cadence.
    pub check_interval_seconds: u64,
    pub checked_at: Option<DateTime<Utc>>,
    /// One entry per configured path, in configuration order (the data directory first). Paths
    /// that share a filesystem stay separate entries with their own thresholds.
    pub paths: Vec<DiskUsagePath>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskUsagePath {
    pub path: String,
    pub available_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    pub min_available_bytes: u64,
    pub low: bool,
    /// When set, the capacity fields and `low` are from the last successful sample, if any.
    pub error: Option<String>,
}

/// Disk usage of one workspace: a thread's worktree, or a project's main checkout. Carried by the
/// thread list (`ThreadSummary::worktree_size`, `ListThreadsResponse::checkout_size`). An entry
/// with no `bytes` is not measured yet.
///
/// `bytes`, `measured_at`, `partial`, `unreadable_dirs` and `large_dirs` describe the last
/// successful measurement and survive a later failure, which sets `error`. An entry changes only
/// when one of its values does (or a requested re-measure completes), so a later walk that finds
/// the same values leaves both times as they were.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSize {
    /// The directory last walked, successfully or not: a worktree's whole checkout, or a
    /// checkout's repository top level. `None` before the first walk gets that far.
    pub path: Option<String>,
    /// Disk usage in bytes, `du` style. `None` until the first successful measurement.
    pub bytes: Option<u64>,
    /// When the successful walk that produced `bytes` ended.
    pub measured_at: Option<DateTime<Utc>>,
    /// When the walk behind this entry's latest change ended, successful or not.
    pub attempted_at: Option<DateTime<Utc>>,
    /// The measurement skipped directories it could not read, so `bytes` is a lower bound.
    pub partial: bool,
    pub unreadable_dirs: u64,
    /// Why the last attempt failed, if it did.
    pub error: Option<String>,
    /// The directories that explain most of `bytes`, largest first.
    pub large_dirs: Vec<WorkspaceLargeDir>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceLargeDir {
    /// Relative to the walked directory.
    pub path: String,
    pub bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProjectSummary {
    pub id: ProjectId,
    pub name: String,
    pub dir: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GitFileStatus {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    pub index_status: String,
    pub worktree_status: String,
    pub kind: String,
    /// Added/deleted line counts from `git diff --numstat`, kept separate for the index and the
    /// worktree so a file that is both staged and modified reports each side accurately instead of
    /// showing one combined figure twice. `None` where there is no countable diff: the side that
    /// has no changes, untracked files, and binary files (which numstat reports as `-`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_added: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_deleted: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unstaged_added: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unstaged_deleted: Option<u32>,
}

/// Serde skips for the Git status additions, so a workspace that is not a repository — or one with
/// nothing on top of its base — serializes exactly the fields it did before commits were listed.
fn is_zero(value: &usize) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One commit on the current branch, above the branch it was cut from.
///
/// Summary only: the row shows a sha, a subject and how much changed, and the file list behind it
/// is read separately when the row is opened (`GET .../git/commit`). Listing 25 commits' files on
/// an endpoint the browser polls would send far more than the collapsed row ever displays.
#[derive(Debug, Clone, Serialize)]
pub struct GitCommitSummary {
    /// Abbreviated, as Git chose to abbreviate it — long enough to be unambiguous in this
    /// repository, which is what the row shows and what the diff endpoint accepts back.
    pub sha: String,
    pub title: String,
    /// A merge has no honest diffstat against any single parent, so its counts are all zero and the
    /// row prints no figures rather than a measurement it cannot make.
    pub is_merge: bool,
    pub files_changed: usize,
    pub added: u32,
    pub deleted: u32,
}

/// The files one commit touched, read when its row is opened.
#[derive(Debug, Clone, Serialize)]
pub struct GitCommitFile {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_path: Option<String>,
    /// The same status vocabulary `GitFileStatus` uses, so both lists colour their rows from one
    /// set of names.
    pub status: String,
    /// Absent when there is nothing to count *or* nothing was counted — a binary file, or a numstat
    /// read that failed. `binary` is what tells those apart; absent counts alone do not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deleted: Option<u32>,
    /// The file changed but has no lines to count, which `--numstat` reports as `-`. Stated rather
    /// than inferred from absent counts: a numstat read that failed leaves every file with no
    /// counts, and calling those binary would mark a whole commit's files unopenable.
    #[serde(default, skip_serializing_if = "is_false")]
    pub binary: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct GitCommitFilesResponse {
    pub sha: String,
    pub files: Vec<GitCommitFile>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GitStatusResponse {
    /// The workspace this describes, named as [`ServerMessage::GitWorkspaceChanged`] names it: the
    /// thread whose worktree it is, or absent for the project's checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_thread_id: Option<ThreadId>,
    pub is_repository: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub detached: bool,
    pub ahead: u32,
    pub behind: u32,
    pub dirty: bool,
    pub staged_count: usize,
    pub unstaged_count: usize,
    pub untracked_count: usize,
    pub conflicted_count: usize,
    /// Totals across `files`; binary and untracked files contribute nothing.
    pub added_total: u32,
    pub deleted_total: u32,
    pub files: Vec<GitFileStatus>,
    /// The ref the commits below are counted against — the branch this one was cut from, resolved
    /// fresh on every read. It is named rather than assumed because it is detected (see
    /// `git_base_ref`), and a detection the user cannot see is one they cannot correct.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    /// How many commits `base..HEAD` holds — the true total, which `commits` may not reach.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub commit_count: usize,
    /// The most recent of them, newest first, capped so a long-running branch cannot make one
    /// status read expensive.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commits: Vec<GitCommitSummary>,
    /// Whether the cap was reached, so the list can offer the rest rather than silently ending.
    #[serde(default, skip_serializing_if = "is_false")]
    pub commits_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct GitDiffResponse {
    /// The workspace-relative path that was diffed, or `None` for the whole working tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub diff: String,
    pub is_empty: bool,
}

/// What deleting a thread would destroy, per worktree in the subtree it cascades to (spec §7.1).
#[derive(Debug, Clone, Serialize)]
pub struct ThreadDeletionImpactResponse {
    /// Empty when no thread in the subtree has a worktree, which is the ordinary case.
    pub worktrees: Vec<WorktreeImpactResponse>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorktreeImpactResponse {
    pub thread_id: ThreadId,
    pub branch: String,
    /// Modified or untracked files in the worktree. Ignored files are excluded: they do not block
    /// removal and are not work.
    pub uncommitted_changes: usize,
    /// Commits on the thread's branch that no other ref reaches, which deleting it destroys.
    pub unreachable_commits: usize,
    /// A sentence naming what would be lost, or `None` when nothing would be.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ListProjectsResponse {
    pub projects: Vec<ProjectSummary>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateProjectRequest {
    pub name: String,
    pub dir: String,
    pub workspace_root: Option<String>,
    /// The `[harnesses.<name>]` declaration to create the project on. Omitted means the
    /// declaration marked default.
    #[serde(default)]
    pub harness: Option<String>,
}

/// One declared harness, as `GET /api/harnesses` lists it.
#[derive(Debug, Clone, Serialize)]
pub struct HarnessDeclarationSummary {
    pub name: String,
    pub kind: String,
    pub default: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ListHarnessesResponse {
    pub harnesses: Vec<HarnessDeclarationSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CreateProjectResponse {
    pub id: ProjectId,
}

#[derive(Debug, Clone, Serialize)]
pub struct ThreadSummary {
    pub id: ThreadId,
    /// Same durable metadata revision carried by `ThreadState`.
    pub revision: u64,
    pub title: String,
    /// The `[harnesses.<name>]` declaration this thread runs on, fixed at creation.
    pub harness: String,
    /// Workspace root this thread reads and writes through. For isolated threads this is the
    /// worktree workspace, inherited by sub-agents; otherwise it is the project's workspace.
    pub workspace_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_thread_id: Option<ThreadId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spawned_by_turn_id: Option<TurnId>,
    #[serde(default, skip_serializing_if = "is_primary_thread")]
    pub kind: ThreadKind,
    pub mode: giskard_core::turn::TurnMode,
    pub archived: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// Present while a background deletion rooted at this thread runs, or after one failed or was
    /// cancelled and nothing has retried it yet. Lets a tab that missed the progress messages
    /// show the same state as one that watched them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion: Option<ThreadDeletionProgress>,
    /// Disk usage of the worktree this thread holds the record of. Only the thread list
    /// (`GET /api/projects/{id}/threads`) fills it, and only while the workspace size monitor runs;
    /// other responses carrying a summary leave it out, which says nothing about a worktree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_size: Option<WorkspaceSize>,
}

fn is_primary_thread(value: &ThreadKind) -> bool {
    *value == ThreadKind::Primary
}

#[derive(Debug, Clone, Serialize)]
pub struct ListThreadsResponse {
    pub threads: Vec<ThreadSummary>,
    /// Disk usage of the project's main checkout, where its threads work unless they hold or
    /// inherit a worktree. Absent when the workspace size monitor does not run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_size: Option<WorkspaceSize>,
}

/// Where a background thread deletion stands. `Running` is the only non-terminal state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThreadDeletionState {
    Running,
    /// Every thread in the subtree is gone; the root no longer appears in the catalog.
    Done,
    /// The cascade stopped at a thread it could not delete. `deleted` threads are gone for good;
    /// the root and every thread it still reaches remain, so the same request can be retried.
    Failed,
    /// Stopped between two threads at the user's request. Same partial state as `Failed`.
    Cancelled,
}

/// Progress of one thread deletion. The subtree is deleted leaf-first, so at any point the root
/// and every ancestor of an undeleted thread still exist: `deleted` of `total` is a prefix of the
/// cascade, never a scattering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadDeletionProgress {
    pub project_id: ProjectId,
    /// The thread whose deletion was requested; descendants are counted in `total`.
    pub thread_id: ThreadId,
    pub state: ThreadDeletionState,
    pub deleted: usize,
    pub total: usize,
    /// Why a `Failed` deletion stopped, worded for the browser.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `DELETE /api/projects/{id}/threads/{thread_id}` answers `202 Accepted` with this once the
/// preflight passed and the cascade is running in the background.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteThreadResponse {
    pub thread_id: ThreadId,
    /// Threads the cascade will delete, the root included.
    pub total: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenThreadRequest {
    pub thread_id: ThreadId,
}

#[derive(Debug, Clone, Serialize)]
pub struct OpenSubagentLinkResponse {
    pub thread_id: ThreadId,
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct OpenThreadResponse {
    pub thread_id: ThreadId,
    pub harness_thread_id: String,
    /// The `[harnesses.<name>]` declaration this thread runs on.
    pub harness: String,
    /// Whether this attached harness accepts text input during an active turn.
    pub turn_steering: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<ErrorInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StartThreadRequest {
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<UserAttachment>,
    pub model_ref: ModelRef,
    pub mode: Mode,
    pub permission_preset: PermissionPreset,
    /// How this thread gets the working tree it runs in (spec §7.1).
    ///
    /// Only creation carries this: a thread's workspace is fixed once it exists, so there is no
    /// endpoint that changes it afterwards.
    #[serde(default)]
    pub git_strategy: GitStrategy,
    /// The `[harnesses.<name>]` declaration the thread is created on, fixed for its lifetime like
    /// its provider. `None` means the project's default declaration.
    #[serde(default)]
    pub harness: Option<String>,
}

/// Where a thread's working tree comes from.
///
/// An enum rather than a flag because the question has more than two answers and the set is open —
/// giving a thread a checkout it genuinely owns, rather than a second view of the project's
/// repository, is a different strategy again. A boolean could never carry a third choice, and a
/// client that had learned to send `true` could not be told about one.
///
/// Serde rejects a variant it does not know, so a client asking for a strategy this server does not
/// implement is refused rather than quietly started in the shared checkout — which is the failure
/// worth designing against here, since it looks like it worked.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GitStrategy {
    /// The project's own checkout, shared with every other thread of the project. The default, and
    /// the only possibility when the workspace is not a Git repository.
    #[default]
    Shared,
    /// A linked Git worktree of the project's repository, private to this thread and the sub-agents
    /// it spawns. Isolates files; shares the repository (`docs/git-worktrees.md`).
    Worktree,
}

#[derive(Debug, Clone, Serialize)]
pub struct StartThreadResponse {
    pub thread_id: ThreadId,
    pub title: String,
    pub harness_thread_id: String,
    /// The `[harnesses.<name>]` declaration the thread was created on.
    pub harness: String,
    pub turn_id: TurnId,
    /// The id the server minted for the first prompt (spec IN2); this response is its reply.
    pub input_id: InputId,
    /// Whether this attached harness accepts text input during an active turn.
    pub turn_steering: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warning: Option<ErrorInfo>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ArchiveThreadRequest {
    pub archived: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RenameThreadRequest {
    pub title: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DirEntry {
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime: DateTime<Utc>,
}

/// The folders browsing is confined to: the `browse.roots` that exist, as canonical paths.
#[derive(Debug, Clone, Serialize)]
pub struct BrowseRootsResponse {
    pub roots: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct BrowseResponse {
    pub path: String,
    pub entries: Vec<DirEntry>,
}

/// A non-fatal failure from one source participating in model-list composition (§8.3).
///
/// `source` identifies either a configured provider (`provider:<id>`) or a harness declaration
/// (`harness:<name>`), so the browser can report degraded discovery without conflating the two.
/// `harness` names the declaration whose catalog composition raised it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelListingWarning {
    pub harness: String,
    pub source: String,
    pub message: String,
}

/// The model picker list (spec §8.3): one flat list over every composed declaration, with a
/// per-declaration index.
#[derive(Debug, Clone, Serialize)]
pub struct ListModelsResponse {
    /// Every offered model, each naming the declaration whose instance offers it. A single
    /// declaration yields exactly the list served before this field existed.
    pub models: Vec<HarnessModelEntry>,
    /// Non-fatal provider or harness listing failures (empty for the static listing).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<ModelListingWarning>,
    /// One entry per composed declaration, in declaration order.
    pub harnesses: Vec<HarnessModelGroup>,
    /// The project's default declaration, which the draft preselects.
    pub project_harness: String,
}

/// One model of the picker, stamped with the declaration that offers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessModelEntry {
    pub harness: String,
    #[serde(flatten)]
    pub model: ModelDescriptor,
}

/// One composed `[harnesses.<name>]` declaration in a models response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessModelGroup {
    pub name: String,
    pub kind: String,
    /// Whether this is the catalog's default declaration.
    pub default: bool,
    /// The instance's capabilities, when it answered. Absent when it could not be reached;
    /// `warnings` then carries a `harness:<name>` entry saying why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<HarnessCapabilitiesInfo>,
}

/// The capability flags of a project's harness (spec §4.2), mirrored for the browser so it can
/// gate its controls (§13.5). A mirror rather than the harness type itself: this crate holds wire
/// shapes and depends on `giskard-core` alone.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessCapabilitiesInfo {
    pub live_approvals: bool,
    pub plan_build_modes: bool,
    pub per_turn_model: bool,
    pub reasoning_effort: bool,
    pub structured_diffs: bool,
    pub resumable_threads: bool,
    pub model_listing: bool,
    pub provider_listing: bool,
    pub token_usage: bool,
    pub mcp_status: bool,
    pub mcp_reload: bool,
    pub mcp_oauth_login: bool,
    pub context_compaction: bool,
    pub turn_steering: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct McpCapabilitiesResponse {
    pub status: bool,
    pub reload: bool,
    pub oauth_login: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ListMcpServersResponse {
    pub servers: Vec<McpServerStatus>,
    pub capabilities: McpCapabilitiesResponse,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StartMcpOauthLoginRequest {
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReloadMcpServersResponse {
    pub ok: bool,
}

/// Token dashboard report for a project or the global scope (spec §10.2). All figures reuse the
/// one [`TokenUsage`] struct (B3); the day/week/month windows are derived from `by_day` on read.
#[derive(Debug, Clone, Serialize)]
pub struct TokenReport {
    pub total: TokenUsage,
    pub today: TokenUsage,
    pub this_week: TokenUsage,
    pub this_month: TokenUsage,
    pub by_day: std::collections::BTreeMap<String, TokenUsage>,
    pub by_model: ByModel,
    /// Estimated spend in euros, present only when cost estimation is enabled (§10.4).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_cost_eur: Option<f64>,
}

/// Result of a "Save plan to project" action (spec §7.4.1).
#[derive(Debug, Clone, Serialize)]
pub struct SavePlanResponse {
    /// Path the plan markdown was written to (relative to the project dir when possible).
    pub path: String,
}

/// Syntax-highlighted file content (spec §11.2).
///
/// The overlay displays the file's path, size, and language alongside the
/// highlighted HTML. When `is_binary` is true or the file exceeds the size
/// threshold, `html` is empty and the UI shows a fallback message.
#[derive(Debug, Clone, Serialize)]
pub struct HighlightResponse {
    /// Syntax-highlighted HTML (empty for binary or oversized files).
    pub html: String,
    /// Detected language name (e.g. "Rust", "Python").
    pub language: Option<String>,
    /// True if the file contains null bytes (§11.3 binary detection).
    pub is_binary: bool,
    /// Total number of lines in the file (before range slicing).
    pub total_lines: usize,
    /// File size in bytes (spec §11.2: overlay shows path, size, and language).
    pub file_size: u64,
}

/// A linkified span within agent text (spec §11.2).
#[derive(Debug, Clone, Serialize)]
pub struct LinkSpanResponse {
    pub start: usize,
    pub end: usize,
    pub path: String,
    /// Optional 1-based source line parsed from `path#<line>`, `path:<line>`,
    /// or `path:<line>:<column>` suffixes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
}

/// Result of path linkification (spec §11.2).
#[derive(Debug, Clone, Serialize)]
pub struct LinkifyResponse {
    pub links: Vec<LinkSpanResponse>,
}

/// Request body for linkification (spec §11.2).
#[derive(Debug, Clone, Deserialize)]
pub struct LinkifyRequest {
    pub text: String,
}

/// Request body for Markdown rendering of agent text (spec §11.2).
#[derive(Debug, Clone, Deserialize)]
pub struct RenderRequest {
    pub text: String,
}

/// Result of rendering agent Markdown to sanitized HTML with embedded path links.
#[derive(Debug, Clone, Serialize)]
pub struct RenderResponse {
    /// Sanitized HTML: agent-authored raw HTML is escaped, link URLs are scheme-checked, and
    /// detected workspace paths are wrapped in `.path-link` buttons the client wires up.
    pub html: String,
}

/// Request to create a directory under `parent` (filesystem picker "New folder"). `name` is a
/// single path segment; the server rejects separators and `.`/`..` and enforces the browse roots.
#[derive(Debug, Clone, Deserialize)]
pub struct MkdirRequest {
    pub parent: String,
    pub name: String,
}

/// The canonical path of the directory created via [`MkdirRequest`].
#[derive(Debug, Clone, Serialize)]
pub struct MkdirResponse {
    pub path: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_message_send_input_serde() {
        let msg = ClientMessage::SendInput {
            thread_id: ThreadId::new(),
            request_id: "send-1".into(),
            text: "Refactor the auth module".into(),
            attachments: Vec::new(),
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"type\":\"send_input\""));
        assert!(json.contains("\"request_id\":\"send-1\""));
        let back: ClientMessage = serde_json::from_str(&json).unwrap();
        match back {
            ClientMessage::SendInput {
                text, request_id, ..
            } => {
                assert_eq!(text, "Refactor the auth module");
                assert_eq!(request_id, "send-1");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn client_message_send_input_serde_with_attachments() {
        let msg = ClientMessage::SendInput {
            thread_id: ThreadId::new(),
            request_id: "send-2".into(),
            text: "Inspect this".into(),
            attachments: vec![UserAttachment {
                name: "diagram.png".into(),
                mime_type: "image/png".into(),
                size: 12,
                kind: AttachmentKind::Image,
                data_base64: "aW1hZ2U=".into(),
            }],
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("\"data_base64\":\"aW1hZ2U=\""));
        // A frame without its token is not a send (spec IN2).
        let mut missing: serde_json::Value = serde_json::from_str(&json).unwrap();
        missing.as_object_mut().unwrap().remove("request_id");
        assert!(serde_json::from_value::<ClientMessage>(missing).is_err());
        let back: ClientMessage = serde_json::from_str(&json).unwrap();
        match back {
            ClientMessage::SendInput {
                text, attachments, ..
            } => {
                assert_eq!(text, "Inspect this");
                assert_eq!(attachments.len(), 1);
                assert_eq!(attachments[0].kind, AttachmentKind::Image);
                assert_eq!(attachments[0].data_base64, "aW1hZ2U=");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn client_message_steer_input_serde() {
        let thread_id = ThreadId::new();
        let turn_id = TurnId::new();
        let msg = ClientMessage::SteerInput {
            thread_id,
            request_id: "steer-1".into(),
            turn_id,
            text: "Use the existing helper instead".into(),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "steer_input");
        assert_eq!(json["thread_id"], thread_id.to_string());
        assert_eq!(json["turn_id"], turn_id.to_string());
        assert!(json.get("attachments").is_none());

        let back: ClientMessage = serde_json::from_value(json).unwrap();
        match back {
            ClientMessage::SteerInput {
                thread_id: actual_thread,
                request_id,
                turn_id: actual_turn,
                text,
            } => {
                assert_eq!(request_id, "steer-1");
                assert_eq!(actual_thread, thread_id);
                assert_eq!(actual_turn, turn_id);
                assert_eq!(text, "Use the existing helper instead");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn input_assigned_names_the_send_and_its_id() {
        let thread_id = ThreadId::new();
        let input_id = InputId::new();
        let json = serde_json::to_value(ServerMessage::InputAssigned {
            thread_id,
            request_id: "send-1".into(),
            input_id,
        })
        .unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "type": "input_assigned",
                "thread_id": thread_id.to_string(),
                "request_id": "send-1",
                "input_id": input_id.to_string(),
            })
        );
    }

    /// The browser reads these field names (spec SP2–SP3, RS3).
    #[test]
    fn pending_steer_messages_carry_the_steer_and_its_token() {
        let thread_id = ThreadId::new();
        let input_id = InputId::new();
        let turn_id = TurnId::new();
        let steer = PendingSteer {
            input_id,
            turn_id,
            text: "also check the tests".into(),
            request_id: "steer-1".into(),
        };
        let steer_json = serde_json::json!({
            "input_id": input_id.to_string(),
            "turn_id": turn_id.to_string(),
            "text": "also check the tests",
            "request_id": "steer-1",
        });
        assert_eq!(
            serde_json::to_value(ServerMessage::SteerPending {
                thread_id,
                sequence: 7,
                steer: steer.clone(),
            })
            .unwrap(),
            serde_json::json!({
                "type": "steer_pending",
                "thread_id": thread_id.to_string(),
                "sequence": 7,
                "steer": steer_json,
            })
        );
        assert_eq!(
            serde_json::to_value(ServerMessage::BootstrapComplete {
                thread_id,
                through: 9,
                steers: vec![steer],
            })
            .unwrap(),
            serde_json::json!({
                "type": "bootstrap_complete",
                "thread_id": thread_id.to_string(),
                "through": 9,
                "steers": [steer_json],
            })
        );
        // No pending steer: the field is left out, and reads back empty.
        let quiet = serde_json::json!({
            "type": "bootstrap_complete",
            "thread_id": thread_id.to_string(),
            "through": 9,
        });
        assert_eq!(
            serde_json::to_value(ServerMessage::BootstrapComplete {
                thread_id,
                through: 9,
                steers: Vec::new(),
            })
            .unwrap(),
            quiet
        );
        assert!(matches!(
            serde_json::from_value::<ServerMessage>(quiet).unwrap(),
            ServerMessage::BootstrapComplete { steers, .. } if steers.is_empty()
        ));
    }

    #[test]
    fn open_thread_request_requires_thread_id() {
        assert!(serde_json::from_value::<OpenThreadRequest>(serde_json::json!({})).is_err());
    }

    #[test]
    fn open_thread_request_rejects_native_resume() {
        assert!(
            serde_json::from_value::<OpenThreadRequest>(serde_json::json!({
                "thread_id": ThreadId::new(),
                "resume": "native-thread"
            }))
            .is_err()
        );
    }

    #[test]
    fn open_thread_request_rejects_client_asserted_subagent_metadata() {
        assert!(
            serde_json::from_value::<OpenThreadRequest>(serde_json::json!({
                "thread_id": ThreadId::new(),
                "subagent_action": "spawned",
                "subagent_status": "completed",
                "subagent_message": "done"
            }))
            .is_err()
        );
    }

    #[test]
    fn open_thread_request_accepts_giskard_thread_id() {
        let thread_id = ThreadId::new();
        let request: OpenThreadRequest = serde_json::from_value(serde_json::json!({
            "thread_id": thread_id
        }))
        .unwrap();
        assert_eq!(request.thread_id, thread_id);
    }

    #[test]
    fn client_message_terminate_command_serde() {
        let tid = ThreadId::new();
        let msg = ClientMessage::TerminateCommand {
            thread_id: tid,
            process_id: "proc_1".into(),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "terminate_command");
        assert_eq!(json["thread_id"], tid.to_string());
        assert_eq!(json["process_id"], "proc_1");
        let back: ClientMessage = serde_json::from_value(json).unwrap();
        match back {
            ClientMessage::TerminateCommand { process_id, .. } => {
                assert_eq!(process_id, "proc_1");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn client_message_compact_context_serde() {
        let tid = ThreadId::new();
        let msg = ClientMessage::CompactContext { thread_id: tid };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "compact_context");
        assert_eq!(json["thread_id"], tid.to_string());

        let back: ClientMessage = serde_json::from_value(json).unwrap();
        match back {
            ClientMessage::CompactContext { thread_id } => assert_eq!(thread_id, tid),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn client_message_set_permission_preset_is_thread_scoped() {
        let tid = ThreadId::new();
        let msg = ClientMessage::SetPermissionPreset {
            thread_id: tid,
            request_id: "metadata-1".into(),
            preset: PermissionPreset::AskFirst,
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "set_permission_preset");
        assert_eq!(json["thread_id"], tid.to_string());
        assert_eq!(json["preset"], "ask_first");
        assert!(json.get("project_id").is_none());

        let mut missing_request_id = json.clone();
        missing_request_id
            .as_object_mut()
            .unwrap()
            .remove("request_id");
        assert!(serde_json::from_value::<ClientMessage>(missing_request_id).is_err());

        let back: ClientMessage = serde_json::from_value(json).unwrap();
        match back {
            ClientMessage::SetPermissionPreset {
                thread_id,
                request_id,
                preset,
            } => {
                assert_eq!(thread_id, tid);
                assert_eq!(request_id, "metadata-1");
                assert_eq!(preset, PermissionPreset::AskFirst);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn live_apis_reject_legacy_permission_names() {
        let thread_id = ThreadId::new();
        let legacy_ws = serde_json::json!({
            "type": "set_permission_preset",
            "thread_id": thread_id,
            "preset": "auto"
        });
        assert!(serde_json::from_value::<ClientMessage>(legacy_ws).is_err());

        let legacy_http = serde_json::json!({
            "text": "hello",
            "model_ref": {
                "provider": "openai",
                "model": "gpt-5.5"
            },
            "mode": "build",
            "approval_policy": "ask"
        });
        assert!(serde_json::from_value::<StartThreadRequest>(legacy_http).is_err());
    }

    #[test]
    fn client_message_server_request_response_serde() {
        let thread_id = ThreadId::new();
        let msg = ClientMessage::ServerRequestResponse {
            thread_id,
            request_id: "req_1".into(),
            response: ServerRequestResponse::result(serde_json::json!({
                "success": true,
                "contentItems": [],
            })),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "server_request_response");
        assert_eq!(json["request_id"], "req_1");
        assert_eq!(json["response"]["kind"], "result");
        assert_eq!(json["response"]["value"]["success"], true);

        let back: ClientMessage = serde_json::from_value(json).unwrap();
        match back {
            ClientMessage::ServerRequestResponse {
                thread_id: decoded_thread_id,
                request_id,
                response: ServerRequestResponse::Result { value },
            } => {
                assert_eq!(request_id, "req_1");
                assert_eq!(decoded_thread_id, thread_id);
                assert_eq!(value["contentItems"], serde_json::json!([]));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn client_message_server_request_error_response_serde() {
        let thread_id = ThreadId::new();
        let msg = ClientMessage::ServerRequestResponse {
            thread_id,
            request_id: "req_1".into(),
            response: ServerRequestResponse::error(-32000, "unsupported"),
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "server_request_response");
        assert_eq!(json["request_id"], "req_1");
        assert_eq!(json["response"]["kind"], "error");
        assert_eq!(json["response"]["code"], -32000);
        assert_eq!(json["response"]["message"], "unsupported");

        let back: ClientMessage = serde_json::from_value(json).unwrap();
        match back {
            ClientMessage::ServerRequestResponse {
                thread_id: decoded_thread_id,
                request_id,
                response: ServerRequestResponse::Error { code, message },
            } => {
                assert_eq!(request_id, "req_1");
                assert_eq!(decoded_thread_id, thread_id);
                assert_eq!(code, -32000);
                assert_eq!(message, "unsupported");
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn client_message_ping() {
        let json = serde_json::to_string(&ClientMessage::Ping).unwrap();
        assert_eq!(json, "{\"type\":\"ping\"}");
    }

    #[test]
    fn server_message_pong() {
        let json = serde_json::to_string(&ServerMessage::Pong).unwrap();
        assert_eq!(json, "{\"type\":\"pong\"}");
    }

    #[test]
    fn thread_deletion_progress_is_tagged_and_omits_an_absent_error() {
        let progress = ThreadDeletionProgress {
            project_id: ProjectId::new(),
            thread_id: ThreadId::new(),
            state: ThreadDeletionState::Running,
            deleted: 3,
            total: 10,
            error: None,
        };
        let json =
            serde_json::to_value(ServerMessage::ThreadDeletionProgress(progress.clone())).unwrap();
        assert_eq!(json["type"], "thread_deletion_progress");
        assert_eq!(json["state"], "running");
        assert_eq!(json["deleted"], 3);
        assert_eq!(json["total"], 10);
        assert!(json.get("error").is_none());
        let failed = ThreadDeletionProgress {
            state: ThreadDeletionState::Failed,
            error: Some("stuck".into()),
            ..progress
        };
        let json = serde_json::to_value(&failed).unwrap();
        assert_eq!(json["state"], "failed");
        assert_eq!(json["error"], "stuck");
    }

    #[test]
    fn thread_catalog_invalidation_is_one_global_signal() {
        let json = serde_json::to_string(&ServerMessage::ThreadCatalogChanged).unwrap();
        assert_eq!(json, "{\"type\":\"thread_catalog_changed\"}");
        assert!(matches!(
            serde_json::from_str::<ServerMessage>(&json).unwrap(),
            ServerMessage::ThreadCatalogChanged
        ));
    }

    #[test]
    fn a_git_workspace_change_names_the_worktrees_owner_or_nothing_for_the_checkout() {
        let project_id = ProjectId::new();
        let owner = ThreadId::new();
        let checkout = serde_json::to_value(ServerMessage::GitWorkspaceChanged {
            project_id,
            worktree_thread_id: None,
        })
        .unwrap();
        assert_eq!(
            checkout,
            serde_json::json!({ "type": "git_workspace_changed", "project_id": project_id })
        );
        let worktree = serde_json::to_value(ServerMessage::GitWorkspaceChanged {
            project_id,
            worktree_thread_id: Some(owner),
        })
        .unwrap();
        assert_eq!(worktree["worktree_thread_id"], owner.to_string());
    }

    #[test]
    fn server_message_thread_state_is_a_typed_revisioned_projection() {
        let tid = ThreadId::new();
        let msg = ServerMessage::ThreadState(ThreadState {
            metadata: ThreadMetadata {
                thread_id: tid,
                revision: 7,
                title: "Typed state".into(),
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(ModelRef {
                    provider: "openai".into(),
                    model: "gpt-5.5".into(),
                    reasoning_effort: None,
                }),
                context_window: 258_400,
                permission_preset: PermissionPreset::AskFirst,
                tokens: TokenLedger::default(),
            },
            active_turn: None,
        });

        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "thread_state");
        assert_eq!(json["thread_id"], tid.to_string());
        assert_eq!(json["revision"], 7);
        assert_eq!(json["context_window"], 258_400);
        assert!(json.get("active_turn").is_none());

        let back: ServerMessage = serde_json::from_value(json).unwrap();
        match back {
            ServerMessage::ThreadState(state) => {
                assert_eq!(state.metadata.thread_id, tid);
                assert_eq!(state.metadata.revision, 7);
                assert_eq!(state.active_turn, None);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn metadata_action_result_is_correlated_and_authoritative() {
        let tid = ThreadId::new();
        let msg = ServerMessage::ThreadMetadataResult {
            request_id: "metadata-7".into(),
            metadata: ThreadMetadata {
                thread_id: tid,
                revision: 7,
                title: "Committed state".into(),
                mode: giskard_core::turn::TurnMode::Known(Mode::Plan),
                current_model: giskard_core::turn::TurnModel::Known(ModelRef {
                    provider: "openai".into(),
                    model: "gpt-5.5".into(),
                    reasoning_effort: None,
                }),
                context_window: 258_400,
                permission_preset: PermissionPreset::AskFirst,
                tokens: TokenLedger::default(),
            },
        };

        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "thread_metadata_result");
        assert_eq!(json["request_id"], "metadata-7");
        assert_eq!(json["thread_id"], tid.to_string());
        assert_eq!(json["revision"], 7);

        let back: ServerMessage = serde_json::from_value(json).unwrap();
        match back {
            ServerMessage::ThreadMetadataResult {
                request_id,
                metadata,
            } => {
                assert_eq!(request_id, "metadata-7");
                assert_eq!(metadata.thread_id, tid);
                assert_eq!(metadata.revision, 7);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn server_message_running_tasks_serde() {
        let tid = ThreadId::new();
        let turn_id = TurnId::new();
        let item_id = ItemId::new();
        let tool_item = ItemId::new();
        let msg = ServerMessage::RunningTasks {
            thread_id: tid,
            revision: 3,
            tasks: vec![
                RunningTask {
                    description: None,
                    kind: TaskKind::Command,
                    thread_id: tid,
                    turn_id,
                    item_id,
                    harness_item_id: "cmd1".into(),
                    command: "sleep 60".into(),
                    cwd: "/tmp/project".into(),
                    server: None,
                    status: "in_progress".into(),
                    process_id: Some("proc_1".into()),
                    started_at_ms: 1_785_000_000_000,
                    after_turn: true,
                    terminating: true,
                },
                RunningTask {
                    description: None,
                    kind: TaskKind::Tool,
                    thread_id: tid,
                    turn_id,
                    item_id: tool_item,
                    harness_item_id: "tool1".into(),
                    command: "search".into(),
                    cwd: String::new(),
                    server: Some("wiki".into()),
                    status: "in_progress".into(),
                    process_id: None,
                    started_at_ms: 1_785_000_000_500,
                    after_turn: false,
                    terminating: false,
                },
            ],
            server_time_ms: 1_785_000_000_000,
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "running_tasks");
        assert_eq!(json["server_time_ms"], 1_785_000_000_000_i64);
        assert_eq!(json["thread_id"], tid.to_string());
        assert_eq!(json["tasks"][0]["kind"], "command");
        assert!(json["tasks"][0].get("output").is_none());
        assert_eq!(json["tasks"][0]["process_id"], "proc_1");
        assert_eq!(json["tasks"][0]["after_turn"], true);
        assert_eq!(json["tasks"][1]["kind"], "tool");
        assert_eq!(json["tasks"][1]["server"], "wiki");
        let back: ServerMessage = serde_json::from_value(json).unwrap();
        match back {
            ServerMessage::RunningTasks { tasks, .. } => {
                assert_eq!(tasks[0].item_id, item_id);
                assert_eq!(tasks[0].kind, TaskKind::Command);
                assert!(tasks[0].terminating);
                assert_eq!(tasks[1].kind, TaskKind::Tool);
                assert_eq!(tasks[1].server.as_deref(), Some("wiki"));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn server_message_error_is_flattened() {
        let tid = ThreadId::new();
        let msg = ServerMessage::Error {
            error: ErrorInfo {
                code: "thread_not_found".into(),
                severity: ErrorSeverity::Error,
                message: "Thread not found.".into(),
                detail: Some("missing".into()),
                thread_id: Some(tid),
                action: Some("subscribe".into()),
                request_id: None,
                process_id: None,
            },
        };
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json["type"], "error");
        assert_eq!(json["code"], "thread_not_found");
        assert_eq!(json["message"], "Thread not found.");
        assert_eq!(json["thread_id"], tid.to_string());
        let back: ServerMessage = serde_json::from_value(json).unwrap();
        match back {
            ServerMessage::Error { error } => {
                assert_eq!(error.code, "thread_not_found");
                assert_eq!(error.action.as_deref(), Some("subscribe"));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn live_turn_snapshot_replays_server_requests_from_accumulated() {
        let turn = TurnId::new();
        let thread = ThreadId::new();
        let snapshot = LiveTurnSnapshot {
            thread_id: thread,
            turn_id: turn,
            user_input: None,
            accumulated: vec![WireAgentEvent::ServerRequestReceived {
                thread,
                turn: Some(turn),
                request: ServerRequest {
                    id: giskard_core::ids::ServerRequestId("req_1".into()),
                    method: "item/tool/call".into(),
                    params: serde_json::json!({ "tool": "example" }),
                    received_at: chrono::Utc::now(),
                },
            }],
            answered_approvals: vec![],
            answered_server_requests: vec![],
            omitted: None,
        };
        let json = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(json["thread_id"], thread.to_string());
        assert!(json.get("omitted").is_none());
        assert_eq!(json["accumulated"][0]["kind"], "server_request_received");
        assert_eq!(json["accumulated"][0]["request"]["id"], "req_1");
        assert_eq!(
            json["accumulated"][0]["request"]["method"],
            "item/tool/call"
        );
    }

    #[test]
    fn live_turn_snapshot_includes_answered_approvals() {
        let omitted_before = ItemId::new();
        let snapshot = LiveTurnSnapshot {
            thread_id: ThreadId::new(),
            turn_id: TurnId::new(),
            user_input: None,
            accumulated: vec![],
            answered_approvals: vec![AnsweredApproval {
                request_id: ApprovalId("ap_1".into()),
                decision: ApprovalDecision::Accept,
            }],
            answered_server_requests: vec![ServerRequestId("req_1".into())],
            omitted: Some(OmittedItems {
                count: 20,
                before: omitted_before,
            }),
        };
        let json = serde_json::to_value(&snapshot).unwrap();
        assert_eq!(json["omitted"]["count"], 20);
        assert_eq!(json["omitted"]["before"], omitted_before.to_string());
        assert_eq!(json["answered_approvals"][0]["request_id"], "ap_1");
        assert_eq!(json["answered_approvals"][0]["decision"], "accept");
        let back: LiveTurnSnapshot = serde_json::from_value(json).unwrap();
        assert_eq!(back.answered_approvals.len(), 1);
        assert_eq!(
            back.answered_approvals[0].request_id,
            ApprovalId("ap_1".into())
        );
        assert_eq!(
            back.answered_approvals[0].decision,
            ApprovalDecision::Accept
        );
        assert_eq!(
            back.omitted,
            Some(OmittedItems {
                count: 20,
                before: omitted_before,
            })
        );
    }

    #[test]
    fn list_mcp_servers_response_carries_the_connection_and_omits_unreported_resources() {
        let response = ListMcpServersResponse {
            servers: vec![
                McpServerStatus {
                    name: "mini".into(),
                    auth_status: McpAuthStatus::Unsupported,
                    connection: Some(McpConnection {
                        state: McpConnectionState::Connected,
                        error: None,
                    }),
                    server_info: None,
                    tools: vec![McpTool {
                        name: "echo".into(),
                        title: None,
                        description: None,
                        input_schema: serde_json::Value::Null,
                        output_schema: None,
                    }],
                    resources: None,
                    resource_templates: None,
                },
                McpServerStatus {
                    name: "codex-side".into(),
                    auth_status: McpAuthStatus::OAuth,
                    connection: None,
                    server_info: None,
                    tools: Vec::new(),
                    resources: Some(Vec::new()),
                    resource_templates: Some(Vec::new()),
                },
            ],
            capabilities: McpCapabilitiesResponse {
                status: true,
                reload: false,
                oauth_login: false,
            },
        };
        let json = serde_json::to_value(&response).unwrap();
        let mini = &json["servers"][0];
        assert_eq!(
            mini["connection"],
            serde_json::json!({"state": "connected"})
        );
        assert_eq!(mini["tools"][0]["name"], "echo");
        assert!(mini.get("resources").is_none());
        assert!(mini.get("resource_templates").is_none());
        let codex = &json["servers"][1];
        assert!(codex.get("connection").is_none());
        assert_eq!(codex["resources"], serde_json::json!([]));
        assert_eq!(codex["resource_templates"], serde_json::json!([]));
    }
}
