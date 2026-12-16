//! Wire-mirror types for the streamed event tree (spec §3.5, C1/C2).
//!
//! `giskard-core` is authoritative and native-facing: it holds `PathBuf` internally, which
//! round-trips **lossily** through JSON for non-UTF-8 paths. The browser must never see that, so
//! any payload that carries a path is mirrored here with a plain UTF-8 `String`, and the server
//! maps `core → wire` once, at the outbound fan-out boundary, via `Path::to_string_lossy()`.
//!
//! Path-free domain types (ids, `ItemStart`, `ItemDelta`, `DiffHunk`/`DiffLine`, `FileChangeKind`,
//! `TokenUsage`, `TurnStatus`, `ApprovalDecision`) are **not** mirrored — they are re-exported
//! from `giskard-core` by this crate's `lib.rs`.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use giskard_core::approval::{ApprovalDecision, ApprovalKind, ApprovalMetadata, ApprovalRequest};
use giskard_core::diff::{CapturedDiffDescriptor, DiffContentKind, FileDiff};
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ApprovalId, InputId, ItemId, ServerRequestId, ThreadId, TurnId};
use giskard_core::item::{
    CommandExecutionStart, CommandOutputDescriptor, FileChangeEntry, FileChangeKind, Item,
    ItemDelta, ItemKind, ItemPayload, ItemStart, REASONING_PREVIEW_MAX_BYTES, SteerFailure,
    SubagentAction, SubagentLink, SubagentStatus, ToolCallStart, ToolOutputDescriptor,
};
use giskard_core::server_request::ServerRequest;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Turn, TurnStatus};
use giskard_core::user_input::UserInput;

fn path_to_wire(p: &std::path::Path) -> String {
    p.to_string_lossy().into_owned()
}

/// Wire-mirror of [`AgentEvent`] with UTF-8 `String` paths (spec §3.5).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WireAgentEvent {
    ThreadOpened {
        thread: ThreadId,
        harness_thread_id: String,
    },
    TurnStarted {
        thread: ThreadId,
        turn: TurnId,
        /// The prompt of an externally started turn, which no browser sent. `None` for a turn
        /// Giskard started: the browser that sent it already shows it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user_input: Option<UserInput>,
        /// The id of the prompt that started this turn, for every turn Giskard started (spec IN1),
        /// so the browser binds its pending row to the turn by id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_id: Option<InputId>,
    },
    TurnUsageUpdated {
        thread: ThreadId,
        turn: TurnId,
        usage: TokenUsage,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_window: Option<u32>,
    },
    ItemStarted {
        thread: ThreadId,
        turn: TurnId,
        item: WireItemStart,
    },
    ItemDelta {
        thread: ThreadId,
        turn: TurnId,
        item_id: ItemId,
        delta: ItemDelta,
    },
    ItemCompleted {
        thread: ThreadId,
        turn: TurnId,
        item: WireItem,
    },
    DiffUpdated {
        thread: ThreadId,
        turn: TurnId,
        diff: WireFileDiff,
    },
    ApprovalRequested {
        thread: ThreadId,
        turn: TurnId,
        request: WireApprovalRequest,
    },
    ServerRequestReceived {
        thread: ThreadId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<TurnId>,
        request: ServerRequest,
    },
    ServerRequestResolved {
        thread: ThreadId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<TurnId>,
        request_id: ServerRequestId,
    },
    TurnCompleted {
        thread: ThreadId,
        turn: TurnId,
        usage: TokenUsage,
        status: TurnStatus,
    },
    Error {
        thread: ThreadId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<TurnId>,
        error: WireHarnessError,
    },
    Notice {
        thread: ThreadId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn: Option<TurnId>,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireHarnessError {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Wire-mirror of [`Item`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireItem {
    pub id: ItemId,
    pub harness_item_id: String,
    pub payload: WireItemPayload,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum WireTurnItem {
    Started { item: WireItemStart },
    Completed { item: WireItem },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireTextPreview {
    pub prefix_bytes: u64,
    pub total_bytes: u64,
    pub total_lines: u64,
}

/// Bounded completed-command output projection.
pub type WireCommandOutput = CommandOutputDescriptor;

/// Preview-free descriptor for an addressable completed tool result.
pub type WireToolOutput = ToolOutputDescriptor;

/// Wire-mirror of [`ItemStart`]. Native routing identifiers stay server-side.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireItemStart {
    pub id: ItemId,
    pub harness_item_id: String,
    pub kind: ItemKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<CommandExecutionStart>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<WireToolCallStart>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireToolCallStart {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub input: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent: Option<WireSubagentLink>,
    pub started_at_ms: i64,
}

/// Browser-safe sub-agent metadata. The harness-native thread id is intentionally omitted; link
/// opening is resolved server-side from the owning Giskard thread and item ids.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireSubagentLink {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_prompt: Option<String>,
    pub action: SubagentAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<SubagentStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Wire-mirror of [`ItemPayload`] (paths as `String`; `serde_json::Value` kept as-is).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WireItemPayload {
    UserMessage {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_id: Option<InputId>,
        /// A steer that never reached the agent (spec SO1).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        failure: Option<SteerFailure>,
    },
    AgentMessage {
        text: String,
    },
    Reasoning {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preview: Option<WireTextPreview>,
    },
    CommandExecution {
        command: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        cwd: String,
        output: WireCommandOutput,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exit_code: Option<i32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        process_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<i64>,
    },
    FileChange {
        path: String,
        change: FileChangeKind,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        changes: Vec<WireFileChangeEntry>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
    },
    ToolCall {
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        input: serde_json::Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<WireToolOutput>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        server: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent: Option<WireSubagentLink>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<i64>,
    },
    Activity {
        title: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subagent: Option<WireSubagentLink>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireFileChangeEntry {
    pub path: String,
    pub change: FileChangeKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<WireCapturedDiffDescriptor>,
}

/// Bounded wire projection of captured diff content.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCapturedDiffDescriptor {
    pub id: giskard_core::DiffId,
    pub path: String,
    pub change: FileChangeKind,
    pub content_kind: DiffContentKind,
    pub available: bool,
    pub byte_size: u64,
    pub additions: u64,
    pub deletions: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub binary: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<ItemId>,
}

pub type WireFileDiff = WireCapturedDiffDescriptor;

/// Wire-mirror of [`ApprovalRequest`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireApprovalRequest {
    pub id: ApprovalId,
    pub kind: WireApprovalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metadata: Vec<WireApprovalMetadata>,
    pub available: Vec<ApprovalDecision>,
}

/// Wire-mirror of [`ApprovalKind`] (paths as `String`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WireApprovalKind {
    CommandExecution {
        command: String,
        cwd: String,
    },
    FileChange {
        path: String,
        change: FileChangeKind,
    },
    Permission {
        detail: String,
    },
    McpToolCall {
        server: String,
        tool_name: String,
    },
}

/// Wire-mirror of [`ApprovalMetadata`] (paths as `String`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WireApprovalMetadata {
    Text {
        label: String,
        value: String,
    },
    Path {
        label: String,
        path: String,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        source_link: bool,
    },
    Host {
        label: String,
        host: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        protocol: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        port: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target: Option<String>,
    },
}

// ---- core → wire conversions (lossy path narrowing happens here, server-side) ----

impl WireAgentEvent {
    /// Convert a harness event that belongs on the browser's transcript stream.
    ///
    pub fn from_agent_event(e: AgentEvent) -> Option<Self> {
        let event = match e {
            AgentEvent::ThreadOpened {
                thread,
                harness_thread_id,
            } => Self::ThreadOpened {
                thread,
                harness_thread_id,
            },
            AgentEvent::TurnStarted { thread, turn } => Self::TurnStarted {
                thread,
                turn,
                user_input: None,
                input_id: None,
            },
            AgentEvent::TurnUsageUpdated {
                thread,
                turn,
                usage,
                context_window,
                ..
            } => Self::TurnUsageUpdated {
                thread,
                turn,
                usage,
                context_window,
            },
            AgentEvent::ItemStarted { thread, turn, item } => Self::ItemStarted {
                thread,
                turn,
                item: item.into(),
            },
            AgentEvent::ItemDelta {
                thread,
                turn,
                item_id,
                delta,
            } => Self::ItemDelta {
                thread,
                turn,
                item_id,
                delta,
            },
            AgentEvent::ItemCompleted { thread, turn, item } => Self::ItemCompleted {
                thread,
                turn,
                item: item.into(),
            },
            AgentEvent::DiffUpdated { thread, turn, diff } => Self::DiffUpdated {
                thread,
                turn,
                diff: diff.into(),
            },
            AgentEvent::ApprovalRequested {
                thread,
                turn,
                request,
            } => Self::ApprovalRequested {
                thread,
                turn,
                request: request.into(),
            },
            AgentEvent::ServerRequestReceived {
                thread,
                turn,
                request,
            } => Self::ServerRequestReceived {
                thread,
                turn,
                request,
            },
            AgentEvent::ServerRequestResolved {
                thread,
                turn,
                request_id,
            } => Self::ServerRequestResolved {
                thread,
                turn,
                request_id,
            },
            AgentEvent::TurnCompleted {
                thread,
                turn,
                usage,
                status,
            } => Self::TurnCompleted {
                thread,
                turn,
                usage,
                status,
            },
            AgentEvent::Error {
                thread,
                turn,
                error,
            } => Self::Error {
                thread,
                turn,
                error: error.into(),
            },
            AgentEvent::Notice {
                thread,
                turn,
                message,
            } => Self::Notice {
                thread,
                turn,
                message,
            },
        };
        Some(event)
    }
}

impl From<HarnessError> for WireHarnessError {
    fn from(error: HarnessError) -> Self {
        let code = match &error {
            HarnessError::Spawn(_) => "harness_spawn_failed",
            HarnessError::NotInitialized => "harness_not_initialized",
            HarnessError::Unauthenticated => "harness_unauthenticated",
            HarnessError::Transport(_) => "harness_transport_error",
            HarnessError::Protocol(_) => "harness_protocol_error",
            HarnessError::Overloaded => "harness_overloaded",
            HarnessError::Unsupported(_) => "harness_unsupported",
            HarnessError::ThreadNotFound(_) => "thread_not_open",
            HarnessError::ThreadBusy { .. } => "thread_turn_active",
            HarnessError::ThreadReadOnly { .. } => "thread_read_only",
            HarnessError::Timeout(_) => "harness_timeout",
            HarnessError::TurnRecoveryBlocked { .. } => "turn_persistence_blocked",
        };
        Self {
            code: code.into(),
            message: error.to_string(),
            detail: None,
        }
    }
}

impl From<Item> for WireItem {
    fn from(i: Item) -> Self {
        Self {
            id: i.id,
            harness_item_id: i.harness_item_id,
            payload: i.payload.into(),
            created_at: i.created_at,
        }
    }
}

impl WireItem {
    pub fn from_persisted_item(item: Item) -> Self {
        Self::from(item).with_reasoning_preview()
    }

    /// Cut a reasoning note's text to its 1 KiB head and describe the full note in `preview` when
    /// the note is longer (spec RP1). Any other payload, and a note that fits, is returned as is.
    pub fn with_reasoning_preview(mut self) -> Self {
        if let WireItemPayload::Reasoning { text, preview } = &mut self.payload {
            let full = std::mem::take(text);
            let (prefix, truncated) =
                giskard_core::item::reasoning_head_preview(&full, REASONING_PREVIEW_MAX_BYTES);
            if truncated {
                *preview = Some(WireTextPreview {
                    prefix_bytes: prefix.len() as u64,
                    total_bytes: full.len() as u64,
                    total_lines: giskard_core::item::command_output_logical_lines(&full),
                });
                *text = prefix;
            } else {
                *text = full;
            }
        }
        self
    }

    /// Convert an item with the descriptor produced at the command normalization boundary.
    pub fn from_item_with_command_output(
        item: Item,
        command_output: Option<WireCommandOutput>,
    ) -> Self {
        let mut wire: Self = item.into();
        if let (Some(output), WireItemPayload::CommandExecution { output: slot, .. }) =
            (command_output, &mut wire.payload)
        {
            *slot = output;
        }
        wire
    }

    /// Convert an item with descriptors prepared before browser publication.
    pub fn from_item_with_outputs(
        item: Item,
        command_output: Option<WireCommandOutput>,
        tool_output: Option<WireToolOutput>,
    ) -> Self {
        let Item {
            id,
            harness_item_id,
            payload,
            created_at,
        } = item;
        let ItemPayload::ToolCall {
            name,
            description,
            input,
            output: _,
            server,
            status,
            metadata,
            subagent,
            error,
            duration_ms,
        } = payload
        else {
            return Self::from_item_with_command_output(
                Item {
                    id,
                    harness_item_id,
                    payload,
                    created_at,
                },
                command_output,
            );
        };
        Self {
            id,
            harness_item_id,
            payload: WireItemPayload::ToolCall {
                name,
                description,
                input,
                output: tool_output,
                server,
                status,
                metadata,
                subagent: subagent.map(Into::into),
                error,
                duration_ms,
            },
            created_at,
        }
    }
}

impl From<ItemStart> for WireItemStart {
    fn from(item: ItemStart) -> Self {
        let ItemStart {
            id,
            harness_item_id,
            kind,
            command,
            tool,
        } = item;
        Self {
            id,
            harness_item_id,
            kind,
            command,
            tool: tool.map(Into::into),
        }
    }
}

impl From<ToolCallStart> for WireToolCallStart {
    fn from(tool: ToolCallStart) -> Self {
        // Exhaustive, so a field added to `ToolCallStart` cannot be dropped here unnoticed.
        let ToolCallStart {
            name,
            description,
            input,
            server,
            status,
            metadata,
            subagent,
            started_at_ms,
        } = tool;
        Self {
            name,
            description,
            input,
            server,
            status,
            metadata,
            subagent: subagent.map(Into::into),
            started_at_ms,
        }
    }
}

impl From<SubagentLink> for WireSubagentLink {
    fn from(link: SubagentLink) -> Self {
        Self {
            path: link.path,
            initial_prompt: link.initial_prompt,
            action: link.action,
            status: link.status,
            message: link.message,
        }
    }
}

impl From<ItemPayload> for WireItemPayload {
    fn from(p: ItemPayload) -> Self {
        match p {
            ItemPayload::UserMessage {
                text,
                input_id,
                failure,
            } => Self::UserMessage {
                text,
                input_id,
                failure,
            },
            ItemPayload::AgentMessage { text } => Self::AgentMessage { text },
            ItemPayload::Reasoning { text } => Self::Reasoning {
                text,
                preview: None,
            },
            ItemPayload::CommandExecution {
                command,
                description,
                cwd,
                output,
                output_truncated,
                output_original_bytes,
                output_original_lines,
                exit_code,
                status,
                process_id,
                duration_ms,
            } => {
                let output_available = status
                    .as_deref()
                    .is_none_or(|value| !giskard_core::item::command_status_is_running(value));
                let (original_bytes, original_lines) = giskard_core::resolve_command_output_counts(
                    &output,
                    output_truncated,
                    output_original_bytes,
                    output_original_lines,
                );
                Self::CommandExecution {
                    command,
                    description,
                    cwd: path_to_wire(&cwd),
                    output: CommandOutputDescriptor::from_durable(
                        &output,
                        output_truncated,
                        original_bytes,
                        original_lines,
                        output_available,
                    ),
                    exit_code,
                    status,
                    process_id,
                    duration_ms,
                }
            }
            ItemPayload::FileChange {
                path,
                change,
                changes,
                status,
            } => Self::FileChange {
                path: path_to_wire(&path),
                change,
                changes: changes.into_iter().map(Into::into).collect(),
                status,
            },
            ItemPayload::ToolCall {
                name,
                description,
                input,
                output,
                server,
                status,
                metadata,
                subagent,
                error,
                duration_ms,
            } => {
                let output = output.and_then(|value| {
                    let terminal = status
                        .as_deref()
                        .is_none_or(|value| !giskard_core::item::tool_status_is_running(value));
                    terminal
                        .then(|| {
                            giskard_core::item::serialize_tool_output(&value)
                                .ok()
                                .map(|(_, descriptor)| descriptor)
                        })
                        .flatten()
                });
                Self::ToolCall {
                    name,
                    description,
                    input,
                    output,
                    server,
                    status,
                    metadata,
                    subagent: subagent.map(Into::into),
                    error,
                    duration_ms,
                }
            }
            ItemPayload::Activity {
                title,
                detail,
                metadata,
                subagent,
            } => Self::Activity {
                title,
                detail,
                metadata,
                subagent: subagent.map(Into::into),
            },
        }
    }
}

impl From<FileChangeEntry> for WireFileChangeEntry {
    fn from(entry: FileChangeEntry) -> Self {
        Self {
            path: path_to_wire(&entry.path),
            change: entry.change,
            diff: entry.captured_diff.map(Into::into),
        }
    }
}

impl From<CapturedDiffDescriptor> for WireCapturedDiffDescriptor {
    fn from(d: CapturedDiffDescriptor) -> Self {
        Self {
            id: d.id,
            path: path_to_wire(&d.path),
            change: d.change,
            content_kind: d.content_kind,
            available: d.available,
            byte_size: d.byte_size,
            additions: d.additions,
            deletions: d.deletions,
            binary: d.binary,
            item_id: d.item_id,
        }
    }
}

impl From<FileDiff> for WireFileDiff {
    fn from(d: FileDiff) -> Self {
        d.captured.map(Into::into).unwrap_or_else(|| Self {
            id: giskard_core::DiffId::from_digest("unavailable"),
            path: path_to_wire(&d.path),
            change: d.change,
            content_kind: DiffContentKind::Structured,
            available: false,
            byte_size: 0,
            additions: 0,
            deletions: 0,
            binary: d.binary,
            item_id: None,
        })
    }
}

impl From<ApprovalRequest> for WireApprovalRequest {
    fn from(r: ApprovalRequest) -> Self {
        Self {
            id: r.id,
            kind: r.kind.into(),
            reason: r.reason,
            metadata: r.metadata.into_iter().map(Into::into).collect(),
            available: r.available,
        }
    }
}

impl From<ApprovalKind> for WireApprovalKind {
    fn from(k: ApprovalKind) -> Self {
        match k {
            ApprovalKind::CommandExecution { command, cwd } => Self::CommandExecution {
                command,
                cwd: path_to_wire(&cwd),
            },
            ApprovalKind::FileChange { path, change } => Self::FileChange {
                path: path_to_wire(&path),
                change,
            },
            ApprovalKind::Permission { detail } => Self::Permission { detail },
            ApprovalKind::McpToolCall { server, tool_name } => {
                Self::McpToolCall { server, tool_name }
            }
        }
    }
}

impl From<ApprovalMetadata> for WireApprovalMetadata {
    fn from(metadata: ApprovalMetadata) -> Self {
        match metadata {
            ApprovalMetadata::Text { label, value } => Self::Text { label, value },
            ApprovalMetadata::Path {
                label,
                path,
                source_link,
            } => Self::Path {
                label,
                path: path_to_wire(&path),
                source_link,
            },
            ApprovalMetadata::Host {
                label,
                host,
                protocol,
                port,
                target,
            } => Self::Host {
                label,
                host,
                protocol,
                port,
                target,
            },
        }
    }
}

/// Wire-mirror of [`Turn`] (§4.5), used by HTTP history pages and reconnect bootstrap. Items and diffs use
/// their path-mirrored wire forms (C1/§3.5).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireTurn {
    pub id: TurnId,
    pub user_input: UserInput,
    pub items: Vec<WireItem>,
    pub model: giskard_core::turn::TurnModel,
    pub mode: giskard_core::turn::TurnMode,
    pub status: TurnStatus,
    pub usage: TokenUsage,
    pub diffs: Vec<WireFileDiff>,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// Records of this turn's payload that could not be read and were skipped, so the browser can
    /// say the turn may be incomplete. Omitted when zero, which is every healthy turn.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub skipped_records: u32,
}

fn is_zero(count: &u32) -> bool {
    *count == 0
}

impl From<Turn> for WireTurn {
    fn from(t: Turn) -> Self {
        Self {
            id: t.id,
            user_input: t.user_input,
            items: t
                .items
                .into_iter()
                .map(WireItem::from_persisted_item)
                .collect(),
            model: t.model,
            mode: t.mode,
            status: t.status,
            usage: t.usage,
            diffs: t.diffs.into_iter().map(Into::into).collect(),
            started_at: t.started_at,
            completed_at: t.completed_at,
            skipped_records: t.skipped_records,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use giskard_core::approval::{ApprovalKind, ApprovalMetadata};
    use giskard_core::model::ModelRef;
    use std::path::PathBuf;

    #[test]
    fn a_user_message_carries_its_input_id_to_the_wire_and_only_when_it_has_one() {
        let input_id = InputId::new();
        let item = |input_id| Item {
            id: ItemId::new(),
            harness_item_id: "user".into(),
            payload: ItemPayload::UserMessage {
                text: "go".into(),
                input_id,
                failure: None,
            },
            created_at: Utc::now(),
        };
        let json = serde_json::to_value(WireItem::from(item(Some(input_id)))).unwrap();
        assert_eq!(json["payload"]["input_id"], input_id.to_string());
        let json = serde_json::to_value(WireItem::from(item(None))).unwrap();
        assert!(json["payload"].get("input_id").is_none());
    }

    #[test]
    fn turn_started_leaves_out_an_absent_input_id() {
        let event = WireAgentEvent::from_agent_event(AgentEvent::TurnStarted {
            thread: ThreadId::new(),
            turn: TurnId::new(),
        })
        .unwrap();
        let json = serde_json::to_value(&event).unwrap();
        assert!(json.get("input_id").is_none());
        let WireAgentEvent::TurnStarted { input_id, .. } = event else {
            panic!("expected turn_started");
        };
        assert_eq!(input_id, None);
    }

    #[test]
    fn persisted_reasoning_is_previewed_but_direct_items_are_full() {
        let text = format!("summary\n{}\ntail\n", "x".repeat(2048));
        let item = Item {
            id: ItemId::new(),
            harness_item_id: "reasoning".into(),
            payload: ItemPayload::Reasoning { text: text.clone() },
            created_at: Utc::now(),
        };
        let persisted = WireItem::from_persisted_item(item.clone());
        let WireItemPayload::Reasoning {
            text: prefix,
            preview,
        } = persisted.payload
        else {
            panic!("expected reasoning payload");
        };
        let preview = preview.expect("long persisted reasoning has preview metadata");
        assert!(prefix.len() <= REASONING_PREVIEW_MAX_BYTES);
        assert!(prefix.ends_with('\n'));
        assert_eq!(preview.prefix_bytes, prefix.len() as u64);
        assert_eq!(preview.total_bytes, text.len() as u64);
        assert_eq!(preview.total_lines, 3);

        let direct = WireItem::from(item);
        let WireItemPayload::Reasoning {
            text: direct_text,
            preview,
        } = direct.payload
        else {
            panic!("expected reasoning payload");
        };
        assert_eq!(direct_text, text);
        assert!(preview.is_none());
    }

    #[test]
    fn turn_item_states_round_trip_and_absent_preview_is_omitted() {
        let item = WireItem {
            id: ItemId::new(),
            harness_item_id: "reasoning".into(),
            payload: WireItemPayload::Reasoning {
                text: "short".into(),
                preview: None,
            },
            created_at: Utc::now(),
        };
        let completed = WireTurnItem::Completed { item };
        let json = serde_json::to_value(&completed).unwrap();
        assert_eq!(json["state"], "completed");
        assert!(json["item"]["payload"].get("preview").is_none());
        let _: WireTurnItem = serde_json::from_value(json).unwrap();

        let started = WireTurnItem::Started {
            item: ItemStart {
                id: ItemId::new(),
                harness_item_id: "command".into(),
                kind: ItemKind::CommandExecution,
                command: None,
                tool: None,
            }
            .into(),
        };
        let json = serde_json::to_value(&started).unwrap();
        assert_eq!(json["state"], "started");
        let _: WireTurnItem = serde_json::from_value(json).unwrap();
    }

    #[test]
    fn tool_start_description_reaches_the_wire() {
        let start: WireItemStart = ItemStart {
            id: ItemId::new(),
            harness_item_id: "toolu_1".into(),
            kind: ItemKind::ToolCall,
            command: None,
            tool: Some(ToolCallStart {
                name: "Read".into(),
                description: Some("Read src/main.rs".into()),
                input: serde_json::json!({"file_path": "/work/src/main.rs"}),
                server: None,
                status: Some("in_progress".into()),
                metadata: None,
                subagent: None,
                started_at_ms: 1_700_000_000_000,
            }),
        }
        .into();
        let json = serde_json::to_value(&start).unwrap();
        assert_eq!(json["tool"]["description"], "Read src/main.rs");
    }

    #[test]
    fn approval_kind_path_becomes_string() {
        let core = ApprovalKind::CommandExecution {
            command: "ls".into(),
            cwd: PathBuf::from("/home/user/dev"),
        };
        let wire: WireApprovalKind = core.into();
        let json = serde_json::to_value(&wire).unwrap();
        assert_eq!(json["cwd"], "/home/user/dev");
        assert_eq!(json["kind"], "command_execution");
    }

    #[test]
    fn completed_tool_wire_projection_contains_descriptor_not_json() {
        let sentinel = "tool-output-must-stay-behind-http";
        let item = Item {
            id: ItemId::new(),
            harness_item_id: "native-tool".into(),
            payload: ItemPayload::ToolCall {
                description: None,
                name: "lookup".into(),
                input: serde_json::json!({"query": "kept-inline"}),
                output: Some(serde_json::json!({"secret": sentinel})),
                server: Some("example".into()),
                status: Some("completed".into()),
                metadata: Some(serde_json::json!({"meta": true})),
                subagent: None,
                error: None,
                duration_ms: None,
            },
            created_at: Utc::now(),
        };
        let encoded = serde_json::to_string(&WireItem::from(item)).unwrap();
        assert!(!encoded.contains(sentinel));
        assert!(encoded.contains("kept-inline"));
        assert!(encoded.contains("serialized_bytes"));
        assert!(encoded.contains("sha256_"));
    }

    #[test]
    fn prepared_tool_projection_uses_supplied_descriptor() {
        let sentinel = "prepared-tool-output-must-not-be-projected";
        let item = Item {
            id: ItemId::new(),
            harness_item_id: "native-tool".into(),
            payload: ItemPayload::ToolCall {
                description: None,
                name: "lookup".into(),
                input: serde_json::Value::Null,
                output: Some(serde_json::json!({"secret": sentinel})),
                server: None,
                status: Some("completed".into()),
                metadata: None,
                subagent: None,
                error: None,
                duration_ms: None,
            },
            created_at: Utc::now(),
        };
        let supplied = WireToolOutput {
            serialized_bytes: 17,
            version: "\"sha256_prepared\"".into(),
        };
        let wire = WireItem::from_item_with_outputs(item, None, Some(supplied.clone()));
        let WireItemPayload::ToolCall { output, .. } = &wire.payload else {
            panic!("expected tool payload");
        };
        assert_eq!(output, &Some(supplied));
        assert!(!serde_json::to_string(&wire).unwrap().contains(sentinel));
    }

    #[test]
    fn explicit_json_null_is_available_but_missing_output_is_not() {
        let project = |output| {
            WireItemPayload::from(ItemPayload::ToolCall {
                description: None,
                name: "lookup".into(),
                input: serde_json::Value::Null,
                output,
                server: None,
                status: None,
                metadata: None,
                subagent: None,
                error: None,
                duration_ms: None,
            })
        };
        let WireItemPayload::ToolCall { output, .. } = project(Some(serde_json::Value::Null))
        else {
            panic!("expected tool call");
        };
        assert_eq!(output.unwrap().serialized_bytes, 4);
        let WireItemPayload::ToolCall { output, .. } = project(None) else {
            panic!("expected tool call");
        };
        assert!(output.is_none());
    }

    #[test]
    fn approval_metadata_paths_become_strings() {
        let request = ApprovalRequest {
            id: ApprovalId("ap_1".into()),
            kind: ApprovalKind::Permission {
                detail: "fileSystem".into(),
            },
            reason: None,
            metadata: vec![
                ApprovalMetadata::Text {
                    label: "Environment".into(),
                    value: "env_1".into(),
                },
                ApprovalMetadata::Path {
                    label: "Write".into(),
                    path: PathBuf::from("/home/user/dev/src/lib.rs"),
                    source_link: true,
                },
                ApprovalMetadata::Host {
                    label: "Network host".into(),
                    host: "api.example.com".into(),
                    protocol: Some("https".into()),
                    port: Some(443),
                    target: Some("https://api.example.com/v1".into()),
                },
                ApprovalMetadata::Path {
                    label: "Grant root".into(),
                    path: PathBuf::from("/home/user/dev"),
                    source_link: false,
                },
            ],
            available: vec![ApprovalDecision::Accept],
        };
        let wire: WireApprovalRequest = request.into();
        let json = serde_json::to_value(&wire).unwrap();
        assert_eq!(json["metadata"][0]["kind"], "text");
        assert_eq!(json["metadata"][0]["label"], "Environment");
        assert_eq!(json["metadata"][0]["value"], "env_1");
        assert_eq!(json["metadata"][1]["kind"], "path");
        assert_eq!(json["metadata"][1]["path"], "/home/user/dev/src/lib.rs");
        assert_eq!(json["metadata"][1]["source_link"], true);
        assert_eq!(json["metadata"][2]["kind"], "host");
        assert_eq!(json["metadata"][2]["host"], "api.example.com");
        assert_eq!(json["metadata"][2]["protocol"], "https");
        assert_eq!(json["metadata"][2]["port"], 443);
        assert_eq!(json["metadata"][2]["target"], "https://api.example.com/v1");
        assert_eq!(json["metadata"][3]["kind"], "path");
        assert_eq!(json["metadata"][3]["path"], "/home/user/dev");
        assert!(
            !json["metadata"][3]
                .as_object()
                .unwrap()
                .contains_key("source_link")
        );
    }

    #[test]
    fn item_payload_path_becomes_string() {
        let core = ItemPayload::FileChange {
            path: PathBuf::from("/src/main.rs"),
            change: FileChangeKind::Modified,
            changes: vec![FileChangeEntry {
                path: PathBuf::from("/src/lib.rs"),
                change: FileChangeKind::Created,
                diff: None,
                captured_diff: None,
            }],
            status: Some("completed".into()),
        };
        let wire: WireItemPayload = core.into();
        let json = serde_json::to_value(&wire).unwrap();
        assert_eq!(json["path"], "/src/main.rs");
        assert_eq!(json["changes"][0]["path"], "/src/lib.rs");
        assert_eq!(json["status"], "completed");
    }

    #[test]
    fn command_execution_payload_metadata_becomes_wire() {
        let core = ItemPayload::CommandExecution {
            description: Some("Run the tests".into()),
            command: "cargo test".into(),
            cwd: PathBuf::from("/tmp/project"),
            output: "ok".into(),
            output_truncated: false,
            output_original_bytes: None,
            output_original_lines: None,
            exit_code: Some(0),
            status: Some("completed".into()),
            process_id: Some("proc_1".into()),
            duration_ms: Some(1_250),
        };
        let wire: WireItemPayload = core.into();
        let json = serde_json::to_value(&wire).unwrap();
        assert_eq!(json["kind"], "command_execution");
        assert_eq!(json["command"], "cargo test");
        assert_eq!(json["description"], "Run the tests");
        assert_eq!(json["cwd"], "/tmp/project");
        assert_eq!(json["status"], "completed");
        assert_eq!(json["process_id"], "proc_1");
        assert_eq!(json["duration_ms"], 1_250);
        assert_eq!(json["output"]["preview"], "ok");
        assert_eq!(json["output"]["output_available"], true);
    }

    #[test]
    fn untruncated_command_wire_ignores_original_counts() {
        let wire: WireItemPayload = ItemPayload::CommandExecution {
            description: None,
            command: "printf ok".into(),
            cwd: PathBuf::from("/tmp/project"),
            output: "ok\n".into(),
            output_truncated: false,
            output_original_bytes: Some(999),
            output_original_lines: Some(88),
            exit_code: Some(0),
            status: Some("completed".into()),
            process_id: None,
            duration_ms: None,
        }
        .into();
        let WireItemPayload::CommandExecution { output, .. } = wire else {
            panic!("expected command execution payload");
        };
        assert_eq!(output.original_bytes, 3);
        assert_eq!(output.original_lines, 1);
    }

    #[test]
    fn completed_command_wire_never_contains_full_output() {
        let sentinel = "FULL-OUTPUT-SENTINEL";
        let output = format!("{sentinel}{}tail", "x".repeat(20_000));
        let wire: WireItemPayload = ItemPayload::CommandExecution {
            description: None,
            command: "generate".into(),
            cwd: PathBuf::from("/tmp/project"),
            output,
            output_truncated: false,
            output_original_bytes: None,
            output_original_lines: None,
            exit_code: Some(0),
            status: Some("completed".into()),
            process_id: None,
            duration_ms: None,
        }
        .into();
        let encoded = serde_json::to_string(&wire).unwrap();
        assert!(!encoded.contains(sentinel));
        assert!(encoded.len() < 10_000);
    }

    #[test]
    fn agent_event_error_is_serializable() {
        let core = AgentEvent::Error {
            thread: ThreadId::new(),
            turn: None,
            error: HarnessError::Protocol("bad frame".into()),
        };
        let wire = WireAgentEvent::from_agent_event(core).unwrap();
        let json = serde_json::to_value(&wire).unwrap();
        assert_eq!(json["kind"], "error");
        assert_eq!(json["error"]["code"], "harness_protocol_error");
        assert_eq!(json["error"]["message"], "protocol error: bad frame");
    }

    #[test]
    fn turn_usage_update_has_transcript_wire_variant_without_model() {
        let event = AgentEvent::TurnUsageUpdated {
            thread: ThreadId::new(),
            turn: TurnId::new(),
            usage: TokenUsage {
                input: 12,
                output: 3,
                total: 15,
            },
            context_window: Some(258_400),
            model: Some(ModelRef {
                provider: "openai".into(),
                model: "gpt-5.5".into(),
                reasoning_effort: None,
            }),
        };
        let wire = WireAgentEvent::from_agent_event(event).unwrap();
        let json = serde_json::to_value(wire).unwrap();
        assert_eq!(json["kind"], "turn_usage_updated");
        assert_eq!(json["usage"]["input"], 12);
        assert_eq!(json["context_window"], 258_400);
        assert!(json.get("model").is_none());
    }

    #[test]
    fn subagent_native_thread_id_is_redacted_from_started_and_completed_items() {
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();
        let native_thread_id = "native-secret-child";
        let link = SubagentLink {
            harness_thread_id: native_thread_id.into(),
            path: Some("reviewer".into()),
            initial_prompt: Some("review this".into()),
            action: SubagentAction::Spawned,
            status: Some(SubagentStatus::Running),
            message: None,
        };
        let started = WireAgentEvent::from_agent_event(AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: "spawn-call".into(),
                kind: ItemKind::ToolCall,
                command: None,
                tool: Some(ToolCallStart {
                    description: None,
                    name: "spawn_subagent".into(),
                    input: serde_json::json!({"prompt": "review this"}),
                    server: None,
                    status: Some("in_progress".into()),
                    metadata: None,
                    subagent: Some(link.clone()),
                    started_at_ms: 1_700_000_000_000,
                }),
            },
        })
        .unwrap();
        let completed = WireAgentEvent::from_agent_event(AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item_id,
                harness_item_id: "spawn-call".into(),
                payload: ItemPayload::Activity {
                    title: "Sub-agent started".into(),
                    detail: None,
                    metadata: None,
                    subagent: Some(link),
                },
                created_at: Utc::now(),
            },
        })
        .unwrap();

        for event in [started, completed] {
            let json = serde_json::to_value(event).unwrap();
            assert!(!json.to_string().contains(native_thread_id));
            let subagent = json
                .pointer("/item/tool/subagent")
                .or_else(|| json.pointer("/item/payload/subagent"))
                .expect("wire item should retain browser-safe sub-agent metadata");
            assert!(subagent.get("harness_thread_id").is_none());
            assert_eq!(subagent["path"], "reviewer");
        }
    }
}
