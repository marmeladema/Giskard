use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures_util::{SinkExt, StreamExt};
use giskard_core::approval::{ApprovalDecision, ApprovalKind, ApprovalRequest};
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ApprovalId, ItemId, ProjectId, ServerRequestId, ThreadId, TurnId};
use giskard_core::item::{
    CommandExecutionStart, Item, ItemDelta, ItemKind, ItemPayload, ItemStart, SubagentAction,
    SubagentLink, ToolCallStart,
};
use giskard_core::model::ModelRef;
use giskard_core::server_request::{ServerRequest, ServerRequestResponse};
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Mode, PermissionPreset, TurnOverrides, TurnStatus, TurnStatusKind};
use giskard_core::user_input::UserInput;
use giskard_harness::{AgentHarness, HarnessCapabilities, OpenThreadOptions, ThreadHandle};
use giskard_harness_replay::ReplayFixture;
use giskard_proto::{
    ClientMessage, ErrorSeverity, RequestKind, RuntimeTurnState, ServerMessage,
    ThreadDeletionProgress, ThreadDeletionState, WireAgentEvent,
};
use giskard_server::AppState;
use giskard_server::hub::Outbound;
use giskard_testenv::driver::{self, DriverProbe};
use giskard_testenv::fake::{self, Call, FakeCore, FakeHarness, Gate, Script, TurnCall, caps};
use giskard_testenv::server::wait_for_thread_deletion;
use giskard_testenv::{TestServer, auth, factory, fixtures, ws};
use tracing_test::traced_test;

use fixtures::fake_native_model;

struct NoMcpScript;

struct UnsupportedCompactionScript;

struct SlowCompactionScript {
    compaction: Gate,
}

struct SlowStartScript {
    first_start: Gate,
    first_seen: AtomicBool,
}

struct ActivityScript {
    /// Holds the open/claim of the two native-child ids while a test arranges a race.
    child_open: Gate,
    pending_approvals: tokio::sync::Mutex<HashMap<ApprovalId, (ThreadId, TurnId)>>,
    pending_server_requests: tokio::sync::Mutex<HashMap<ServerRequestId, (ThreadId, TurnId)>>,
}

impl Default for ActivityScript {
    fn default() -> Self {
        Self {
            child_open: Gate::open(),
            pending_approvals: Default::default(),
            pending_server_requests: Default::default(),
        }
    }
}

#[derive(Default)]
struct CountingScript {
    /// Claims that found no log for the thread, which is what the old fake counted.
    new_claims: AtomicUsize,
    start_error: tokio::sync::Mutex<Option<HarnessError>>,
}

impl SlowCompactionScript {
    fn open() -> Self {
        Self {
            compaction: Gate::open(),
        }
    }

    fn held() -> Self {
        Self {
            compaction: Gate::held(),
        }
    }

    fn release_compaction(&self) {
        self.compaction.release();
    }
}

impl SlowStartScript {
    fn new() -> Self {
        Self {
            first_start: Gate::held(),
            first_seen: AtomicBool::new(false),
        }
    }

    fn release_first_start(&self) {
        self.first_start.release();
    }
}

/// The native parentage this fake attests, standing in for what the Codex adapter records from
/// sub-agent link events. A claim reports it without resuming, exactly as the adapter does.
fn attested_native_parent(harness_thread_id: &str) -> Option<String> {
    match harness_thread_id {
        "native-collab-child" | "native-terminal-child" => Some("native-parent".to_string()),
        "native-grandchild" => Some("native-collab-child".to_string()),
        "native-foreign-child" => Some("native-other-parent".to_string()),
        _ => None,
    }
}

impl ActivityScript {
    fn hold_native_child_open(&self) {
        self.child_open.hold();
    }

    fn release_native_child_open(&self) {
        self.child_open.release();
    }
}

fn resumed_native_ids(core: &FakeCore) -> Vec<String> {
    core.calls()
        .into_iter()
        .filter_map(|c| match c {
            Call::Open { resume, .. } => resume,
            _ => None,
        })
        .collect()
}

/// Native identity claims, which replaced `thread/resume` for provider-owned children.
fn claims(core: &FakeCore) -> Vec<(String, ThreadId)> {
    core.calls()
        .into_iter()
        .filter_map(|c| match c {
            Call::Claim {
                harness_thread_id,
                thread,
                ..
            } => Some((harness_thread_id, thread)),
            _ => None,
        })
        .collect()
}

fn deleted_harness_thread_ids(core: &FakeCore) -> Vec<String> {
    core.calls()
        .into_iter()
        .filter_map(|c| match c {
            Call::DeleteThread {
                harness_thread_id, ..
            } => Some(harness_thread_id),
            _ => None,
        })
        .collect()
}

async fn wait_for_approval_response(core: &FakeCore) -> (ApprovalId, ApprovalDecision) {
    core.wait_for_call(|call| match call {
        Call::RespondApproval { request, decision } => Some((request.clone(), decision.clone())),
        _ => None,
    })
    .await
}

async fn wait_for_server_response(core: &FakeCore) -> (ServerRequestId, ServerRequestResponse) {
    core.wait_for_call(|call| match call {
        Call::RespondServerRequest { request, response } => {
            Some((request.clone(), response.clone()))
        }
        _ => None,
    })
    .await
}

async fn emit_external_turn(
    core: &FakeCore,
    thread: ThreadId,
    text: &str,
) -> Result<TurnId, HarnessError> {
    let Some(log) = core.try_log(thread) else {
        return Err(HarnessError::ThreadNotFound(thread));
    };
    let turn = TurnId::new();
    let item = Item {
        id: ItemId::new(),
        harness_item_id: format!("external_{turn}"),
        payload: ItemPayload::AgentMessage {
            text: text.to_string(),
        },
        created_at: chrono::Utc::now(),
    };
    log.append(AgentEvent::TurnStarted { thread, turn });
    tokio::task::yield_now().await;
    log.append(AgentEvent::ItemCompleted { thread, turn, item });
    tokio::task::yield_now().await;
    core.complete_turn(thread, turn);
    Ok(turn)
}

/// An externally started child turn whose transcript names another native thread — the reverse
/// link shape. A sub-agent is read-only, so this arrives as provider-owned native work rather
/// than through `start_turn`.
async fn emit_external_reverse_activity(
    core: &FakeCore,
    thread: ThreadId,
    target_harness_thread_id: &str,
) -> Result<TurnId, HarnessError> {
    let Some(log) = core.try_log(thread) else {
        return Err(HarnessError::ThreadNotFound(thread));
    };
    let turn = TurnId::new();
    let item = Item {
        id: ItemId::new(),
        harness_item_id: format!("reverse_parent_activity_{turn}"),
        payload: ItemPayload::Activity {
            title: "Sub-agent interacted".into(),
            detail: Some(format!("/root ({target_harness_thread_id})")),
            metadata: None,
            subagent: Some(SubagentLink {
                harness_thread_id: target_harness_thread_id.to_string(),
                path: Some("/root".into()),
                initial_prompt: None,
                action: SubagentAction::Interacted,
                status: None,
                message: None,
            }),
        },
        created_at: chrono::Utc::now(),
    };
    log.append(AgentEvent::TurnStarted { thread, turn });
    tokio::task::yield_now().await;
    log.append(AgentEvent::ItemCompleted { thread, turn, item });
    tokio::task::yield_now().await;
    core.complete_turn(thread, turn);
    Ok(turn)
}

async fn emit_external_turn_without_completion(
    core: &FakeCore,
    thread: ThreadId,
    text: &str,
) -> Result<TurnId, HarnessError> {
    let Some(log) = core.try_log(thread) else {
        return Err(HarnessError::ThreadNotFound(thread));
    };
    let turn = TurnId::new();
    let item = Item {
        id: ItemId::new(),
        harness_item_id: format!("external_{turn}"),
        payload: ItemPayload::AgentMessage {
            text: text.to_string(),
        },
        created_at: chrono::Utc::now(),
    };
    log.append(AgentEvent::TurnStarted { thread, turn });
    tokio::task::yield_now().await;
    log.append(AgentEvent::ItemCompleted { thread, turn, item });
    Ok(turn)
}

async fn emit_external_command_without_completion(
    core: &FakeCore,
    thread: ThreadId,
    command: &str,
) -> Result<(TurnId, ItemId), HarnessError> {
    let Some(log) = core.try_log(thread) else {
        return Err(HarnessError::ThreadNotFound(thread));
    };
    let turn = TurnId::new();
    let item_id = ItemId::new();
    log.append(AgentEvent::TurnStarted { thread, turn });
    tokio::task::yield_now().await;
    log.append(AgentEvent::ItemStarted {
        thread,
        turn,
        item: ItemStart {
            id: item_id,
            harness_item_id: format!("external_command_{turn}"),
            kind: ItemKind::CommandExecution,
            command: Some(CommandExecutionStart {
                description: None,
                command: command.to_string(),
                cwd: "/tmp/subagent-command".into(),
                status: Some("in_progress".into()),
                process_id: Some(format!("process_{turn}")),
                started_at_ms: None,
            }),
            tool: None,
        },
    });
    Ok((turn, item_id))
}

async fn complete_external_command(
    core: &FakeCore,
    thread: ThreadId,
    turn: TurnId,
    item_id: ItemId,
    command: &str,
) -> Result<(), HarnessError> {
    let Some(log) = core.try_log(thread) else {
        return Err(HarnessError::ThreadNotFound(thread));
    };
    log.append(AgentEvent::ItemCompleted {
        thread,
        turn,
        item: Item {
            id: item_id,
            harness_item_id: format!("external_command_{turn}"),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: command.to_string(),
                cwd: "/tmp/subagent-command".into(),
                output: String::new(),
                output_truncated: false,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: Some(0),
                status: Some("completed".into()),
                process_id: Some(format!("process_{turn}")),
                duration_ms: Some(30_000),
            },
            created_at: chrono::Utc::now(),
        },
    });
    Ok(())
}

impl CountingScript {
    async fn fail_start_with(&self, error: HarnessError) {
        *self.start_error.lock().await = Some(error);
    }
}

fn open_calls(core: &FakeCore) -> usize {
    core.count(|c| matches!(c, Call::Open { .. }))
}

fn start_calls(core: &FakeCore) -> usize {
    core.count(|c| matches!(c, Call::StartTurn { .. }))
}

fn delete_calls(core: &FakeCore) -> usize {
    core.count(|c| matches!(c, Call::DeleteThread { .. }))
}

fn shutdown_calls(core: &FakeCore) -> usize {
    core.count(|c| matches!(c, Call::Shutdown))
}

/// What each `open_thread` requested.
fn opened_models(core: &FakeCore) -> Vec<ModelRef> {
    core.calls()
        .into_iter()
        .filter_map(|c| match c {
            Call::Open { model, .. } => Some(model),
            _ => None,
        })
        .collect()
}

fn started_models(core: &FakeCore) -> Vec<Option<ModelRef>> {
    core.calls()
        .into_iter()
        .filter_map(|c| match c {
            Call::StartTurn { overrides, .. } => Some(overrides.model),
            _ => None,
        })
        .collect()
}

fn started_inputs(core: &FakeCore) -> Vec<String> {
    core.calls()
        .into_iter()
        .filter_map(|c| match c {
            Call::StartTurn { input, .. } => Some(input.as_text().unwrap_or_default().to_string()),
            _ => None,
        })
        .collect()
}

#[async_trait::async_trait]
impl Script for UnsupportedCompactionScript {
    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            turn_steering: false,
            live_approvals: false,
            plan_build_modes: false,
            per_turn_model: false,
            reasoning_effort: false,
            structured_diffs: false,
            resumable_threads: true,
            model_listing: false,
            provider_listing: false,
            token_usage: false,
            mcp_status: false,
            mcp_reload: false,
            mcp_oauth_login: false,
            context_compaction: false,
        }
    }

    async fn list_models(&self) -> Result<Vec<giskard_core::ModelDescriptor>, HarnessError> {
        Ok(Vec::new())
    }

    async fn start_turn(&self, _core: &FakeCore, _call: &TurnCall) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "turns are not supported by this harness".into(),
        ))
    }

    async fn respond_approval(
        &self,
        _core: &FakeCore,
        _req: ApprovalId,
        _decision: ApprovalDecision,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "approvals are not supported by this harness".into(),
        ))
    }

    async fn respond_server_request(
        &self,
        _core: &FakeCore,
        _req: ServerRequestId,
        _response: ServerRequestResponse,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "server requests are not supported by this harness".into(),
        ))
    }

    async fn interrupt(
        &self,
        _core: &FakeCore,
        _thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "interrupts are not supported by this harness".into(),
        ))
    }
}

#[async_trait::async_trait]
impl Script for SlowCompactionScript {
    fn capabilities(&self) -> HarnessCapabilities {
        caps::RESUMABLE_COMPACTION
    }

    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        let log = call.log.clone();
        let thread_id = call.thread;
        let turn = call.turn;
        tokio::spawn(async move {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("reply_{turn}"),
                payload: ItemPayload::AgentMessage {
                    text: "other thread reply".into(),
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::TurnStarted {
                thread: thread_id,
                turn,
            });
            tokio::task::yield_now().await;
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
            tokio::task::yield_now().await;
            log.append(AgentEvent::TurnCompleted {
                thread: thread_id,
                turn,
                usage: TokenUsage::default(),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
            });
        });
        Ok(())
    }

    async fn compact_thread(
        &self,
        core: &FakeCore,
        thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        self.compaction.pass().await;
        let Some(log) = core.try_log(thread.thread) else {
            return Err(HarnessError::ThreadNotFound(thread.thread));
        };
        let thread_id = thread.thread;
        tokio::spawn(async move {
            let turn = TurnId::new();
            log.append(AgentEvent::TurnStarted {
                thread: thread_id,
                turn,
            });
            tokio::task::yield_now().await;
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: format!("compact_{turn}"),
                    payload: ItemPayload::Activity {
                        title: "Context compacted".into(),
                        detail: None,
                        metadata: None,
                        subagent: None,
                    },
                    created_at: chrono::Utc::now(),
                },
            });
            tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
            log.append(AgentEvent::TurnCompleted {
                thread: thread_id,
                turn,
                usage: TokenUsage::default(),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
            });
        });
        Ok(())
    }
}

#[async_trait::async_trait]
impl Script for ActivityScript {
    fn capabilities(&self) -> HarnessCapabilities {
        caps::ACTIVITY
    }

    async fn open_thread(
        &self,
        core: &FakeCore,
        opts: &OpenThreadOptions,
    ) -> Result<ThreadHandle, HarnessError> {
        if matches!(
            opts.resume.as_deref(),
            Some("native-child" | "native-terminal-child")
        ) {
            self.child_open.pass().await;
        }
        let handle = core.opened(opts, format!("test_{}", opts.thread));
        let native_id = handle.harness_thread_id.clone();
        Ok(ThreadHandle {
            agent_name: (native_id == "native-collab-child").then(|| "James".to_string()),
            parent_harness_thread_id: attested_native_parent(&native_id),
            ..handle
        })
    }

    async fn claim_native_thread(
        &self,
        core: &FakeCore,
        thread: ThreadId,
        harness_thread_id: &str,
        workspace_root: &std::path::Path,
    ) -> Result<ThreadHandle, HarnessError> {
        if matches!(harness_thread_id, "native-child" | "native-terminal-child") {
            self.child_open.pass().await;
        }
        // Mirrors the Codex adapter: a claim reports the parentage this harness lifetime already
        // attested through its own events, and nothing a resume would have to ask for.
        Ok(ThreadHandle {
            parent_harness_thread_id: attested_native_parent(harness_thread_id),
            ..core.claimed(thread, harness_thread_id, workspace_root)
        })
    }

    async fn start_turn(&self, core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        let log = call.log.clone();
        let thread_id = call.thread;
        let turn = call.turn;
        let text = call.input.as_text().unwrap_or_default().to_string();
        log.append(AgentEvent::TurnStarted {
            thread: thread_id,
            turn,
        });

        if text.contains("approval") {
            let approval_id = ApprovalId(format!("approval_{thread_id}"));
            self.pending_approvals
                .lock()
                .await
                .insert(approval_id.clone(), (thread_id, turn));
            log.append(AgentEvent::ApprovalRequested {
                thread: thread_id,
                turn,
                request: ApprovalRequest {
                    id: approval_id,
                    kind: ApprovalKind::CommandExecution {
                        command: "cargo test".into(),
                        cwd: "/tmp".into(),
                    },
                    reason: Some("inactive approval".into()),
                    metadata: Vec::new(),
                    available: vec![ApprovalDecision::Accept, ApprovalDecision::Decline],
                },
            });
        } else if text.contains("server request") {
            let request_id = ServerRequestId(format!("server_request_{thread_id}"));
            self.pending_server_requests
                .lock()
                .await
                .insert(request_id.clone(), (thread_id, turn));
            log.append(AgentEvent::ServerRequestReceived {
                thread: thread_id,
                turn: Some(turn),
                request: ServerRequest {
                    id: request_id,
                    method: "item/tool/requestUserInput".into(),
                    params: serde_json::json!({
                        "questions": [{
                            "id": "confirm",
                            "header": "Confirm",
                            "question": "Continue?",
                            "options": [{ "label": "Yes", "description": "Continue" }],
                        }]
                    }),
                    received_at: chrono::Utc::now(),
                },
            });
        } else if text.contains("subagent terminal fallback") {
            let item_id = ItemId::new();
            let harness_item_id = format!("subagent_terminal_{turn}");
            log.append(AgentEvent::ItemStarted {
                thread: thread_id,
                turn,
                item: ItemStart {
                    id: item_id,
                    harness_item_id: harness_item_id.clone(),
                    kind: ItemKind::ToolCall,
                    command: None,
                    tool: Some(ToolCallStart {
                        description: None,
                        name: "spawn_subagent".into(),
                        input: serde_json::json!({ "prompt": "recover completed work" }),
                        server: Some("test-harness".into()),
                        status: Some("in_progress".into()),
                        metadata: None,
                        subagent: Some(SubagentLink {
                            harness_thread_id: "native-terminal-child".into(),
                            path: Some("terminal-reviewer".into()),
                            initial_prompt: Some("recover completed work".into()),
                            action: SubagentAction::Spawned,
                            status: Some(giskard_core::item::SubagentStatus::Pending),
                            message: None,
                        }),
                        started_at_ms: Some(1_785_000_000_000),
                    }),
                },
            });
            let item = Item {
                id: item_id,
                harness_item_id,
                payload: ItemPayload::ToolCall {
                    description: None,
                    name: "spawn_subagent".into(),
                    input: serde_json::json!({ "prompt": "recover completed work" }),
                    output: Some(serde_json::json!({ "status": "completed" })),
                    server: Some("test-harness".into()),
                    status: Some("completed".into()),
                    metadata: None,
                    subagent: Some(SubagentLink {
                        harness_thread_id: "native-terminal-child".into(),
                        path: Some("terminal-reviewer".into()),
                        initial_prompt: Some("recover completed work".into()),
                        action: SubagentAction::Spawned,
                        status: Some(giskard_core::item::SubagentStatus::Completed),
                        message: Some("Recovered terminal child output".into()),
                    }),
                    error: None,
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
            core.complete_turn(thread_id, turn);
        } else if text.contains("subagent interrupted") {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("subagent_interrupted_{turn}"),
                payload: ItemPayload::Activity {
                    title: "Sub-agent interrupted".into(),
                    detail: Some("explorer (native-child)".into()),
                    metadata: None,
                    subagent: Some(SubagentLink {
                        harness_thread_id: "native-child".into(),
                        path: Some("explorer".into()),
                        initial_prompt: None,
                        action: SubagentAction::Interrupted,
                        status: None,
                        message: None,
                    }),
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
            core.complete_turn(thread_id, turn);
        } else if text.contains("plain activity") {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("plain_activity_{turn}"),
                payload: ItemPayload::Activity {
                    title: "Plain activity".into(),
                    detail: Some("not a linked thread".into()),
                    metadata: None,
                    subagent: None,
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
        } else if text.contains("foreign subagent activity") {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("foreign_subagent_activity_{turn}"),
                payload: ItemPayload::Activity {
                    title: "Sub-agent running".into(),
                    detail: Some("foreign (native-foreign-child)".into()),
                    metadata: None,
                    subagent: Some(SubagentLink {
                        harness_thread_id: "native-foreign-child".into(),
                        path: Some("foreign".into()),
                        initial_prompt: None,
                        action: SubagentAction::Started,
                        status: None,
                        message: None,
                    }),
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
        } else if text.contains("subagent activity") {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("subagent_activity_{turn}"),
                payload: ItemPayload::Activity {
                    title: "Sub-agent running".into(),
                    detail: Some("explorer (native-child)".into()),
                    metadata: None,
                    subagent: Some(SubagentLink {
                        harness_thread_id: "native-child".into(),
                        path: Some("explorer".into()),
                        initial_prompt: None,
                        action: SubagentAction::Started,
                        status: None,
                        message: None,
                    }),
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
        } else if text.contains("subagent delayed metadata") {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("subagent_activity_{turn}"),
                payload: ItemPayload::Activity {
                    title: "Sub-agent running".into(),
                    detail: Some("explorer (native-collab-child)".into()),
                    metadata: None,
                    subagent: Some(SubagentLink {
                        harness_thread_id: "native-collab-child".into(),
                        path: Some("explorer".into()),
                        initial_prompt: None,
                        action: SubagentAction::Started,
                        status: None,
                        message: None,
                    }),
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
            tokio::spawn(async move {
                tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
                log.append(AgentEvent::ItemStarted {
                    thread: thread_id,
                    turn,
                    item: ItemStart {
                        id: ItemId::new(),
                        harness_item_id: format!("collab_spawn_{turn}"),
                        kind: ItemKind::ToolCall,
                        command: None,
                        tool: Some(ToolCallStart {
                            description: None,
                            name: "spawn_subagent".into(),
                            input: serde_json::json!({ "prompt": "delayed investigate" }),
                            server: Some("test-harness".into()),
                            status: Some("in_progress".into()),
                            metadata: None,
                            subagent: Some(SubagentLink {
                                harness_thread_id: "native-collab-child".into(),
                                path: Some("explorer".into()),
                                initial_prompt: Some("delayed investigate".into()),
                                action: SubagentAction::Spawned,
                                status: None,
                                message: None,
                            }),
                            started_at_ms: Some(1_785_000_000_000),
                        }),
                    },
                });
            });
        } else if text.contains("collab spawn input fallback") {
            log.append(AgentEvent::ItemStarted {
                thread: thread_id,
                turn,
                item: ItemStart {
                    id: ItemId::new(),
                    harness_item_id: format!("collab_spawn_{turn}"),
                    kind: ItemKind::ToolCall,
                    command: None,
                    tool: Some(ToolCallStart {
                        description: None,
                        name: "spawn_subagent".into(),
                        input: serde_json::json!({ "message": "fallback investigate" }),
                        server: Some("test-harness".into()),
                        status: Some("in_progress".into()),
                        metadata: None,
                        subagent: Some(SubagentLink {
                            harness_thread_id: "native-collab-child".into(),
                            path: Some("explorer".into()),
                            initial_prompt: None,
                            action: SubagentAction::Spawned,
                            status: None,
                            message: None,
                        }),
                        started_at_ms: Some(1_785_000_000_000),
                    }),
                },
            });
        } else if text.contains("nested collab spawn") {
            log.append(AgentEvent::ItemStarted {
                thread: thread_id,
                turn,
                item: ItemStart {
                    id: ItemId::new(),
                    harness_item_id: format!("nested_collab_spawn_{turn}"),
                    kind: ItemKind::ToolCall,
                    command: None,
                    tool: Some(ToolCallStart {
                        description: None,
                        name: "spawn_subagent".into(),
                        input: serde_json::json!({ "prompt": "nested investigate" }),
                        server: Some("test-harness".into()),
                        status: Some("in_progress".into()),
                        metadata: None,
                        subagent: Some(SubagentLink {
                            harness_thread_id: "native-grandchild".into(),
                            path: Some("nested-explorer".into()),
                            initial_prompt: Some("nested investigate".into()),
                            action: SubagentAction::Spawned,
                            status: None,
                            message: None,
                        }),
                        started_at_ms: Some(1_785_000_000_000),
                    }),
                },
            });
        } else if text.contains("collab spawn") {
            log.append(AgentEvent::ItemStarted {
                thread: thread_id,
                turn,
                item: ItemStart {
                    id: ItemId::new(),
                    harness_item_id: format!("collab_spawn_{turn}"),
                    kind: ItemKind::ToolCall,
                    command: None,
                    tool: Some(ToolCallStart {
                        description: None,
                        name: "spawn_subagent".into(),
                        input: serde_json::json!({ "prompt": "investigate" }),
                        server: Some("test-harness".into()),
                        status: Some("in_progress".into()),
                        metadata: None,
                        subagent: Some(SubagentLink {
                            harness_thread_id: "native-collab-child".into(),
                            path: Some("explorer".into()),
                            initial_prompt: Some("investigate".into()),
                            action: SubagentAction::Spawned,
                            status: None,
                            message: None,
                        }),
                        started_at_ms: Some(1_785_000_000_000),
                    }),
                },
            });
        } else if text.contains("reverse parent activity") {
            let item = Item {
                id: ItemId::new(),
                harness_item_id: format!("reverse_parent_activity_{turn}"),
                payload: ItemPayload::Activity {
                    title: "Sub-agent interacted".into(),
                    detail: Some("/root (native-parent)".into()),
                    metadata: None,
                    subagent: Some(SubagentLink {
                        harness_thread_id: "native-parent".into(),
                        path: Some("/root".into()),
                        initial_prompt: None,
                        action: SubagentAction::Interacted,
                        status: None,
                        message: None,
                    }),
                },
                created_at: chrono::Utc::now(),
            };
            log.append(AgentEvent::ItemCompleted {
                thread: thread_id,
                turn,
                item,
            });
            core.complete_turn(thread_id, turn);
        } else {
            core.complete_turn(thread_id, turn);
        }

        Ok(())
    }

    async fn respond_approval(
        &self,
        core: &FakeCore,
        req: ApprovalId,
        _decision: ApprovalDecision,
    ) -> Result<(), HarnessError> {
        let Some((thread, turn)) = self.pending_approvals.lock().await.remove(&req) else {
            return Err(HarnessError::Protocol(format!(
                "unknown approval response {req}"
            )));
        };
        core.complete_turn(thread, turn);
        Ok(())
    }

    async fn respond_server_request(
        &self,
        core: &FakeCore,
        req: ServerRequestId,
        _response: ServerRequestResponse,
    ) -> Result<(), HarnessError> {
        let Some((thread, turn)) = self.pending_server_requests.lock().await.remove(&req) else {
            return Err(HarnessError::Protocol(format!(
                "unknown server request response {req}"
            )));
        };
        core.complete_turn(thread, turn);
        Ok(())
    }
}

#[async_trait::async_trait]
impl Script for SlowStartScript {
    fn capabilities(&self) -> HarnessCapabilities {
        caps::RESUMABLE_COMPACTION
    }

    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        if !self.first_seen.swap(true, Ordering::SeqCst) {
            self.first_start.pass().await;
        }

        let sequence = 1;
        let text = call.input.as_text().unwrap_or("message").to_owned();
        let item = Item {
            id: ItemId::new(),
            harness_item_id: format!("reply_{sequence}_{}", call.turn),
            payload: ItemPayload::AgentMessage {
                text: format!("reply to {text}"),
            },
            created_at: chrono::Utc::now(),
        };
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        tokio::task::yield_now().await;
        call.log.append(AgentEvent::ItemCompleted {
            thread: call.thread,
            turn: call.turn,
            item,
        });
        tokio::task::yield_now().await;
        call.log.append(AgentEvent::TurnCompleted {
            thread: call.thread,
            turn: call.turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        });
        Ok(())
    }

    async fn respond_approval(
        &self,
        _core: &FakeCore,
        _req: ApprovalId,
        _decision: ApprovalDecision,
    ) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn respond_server_request(
        &self,
        _core: &FakeCore,
        _req: ServerRequestId,
        _response: ServerRequestResponse,
    ) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn interrupt(
        &self,
        _core: &FakeCore,
        _thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        Ok(())
    }

    async fn compact_thread(
        &self,
        _core: &FakeCore,
        _thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl Script for CountingScript {
    fn capabilities(&self) -> HarnessCapabilities {
        caps::RESUMABLE
    }

    async fn open_thread(
        &self,
        core: &FakeCore,
        opts: &OpenThreadOptions,
    ) -> Result<ThreadHandle, HarnessError> {
        // The harness recorded this call before the script ran, so the count already includes it.
        let open_call = core.count(|c| matches!(c, Call::Open { .. }));
        Ok(core.opened(opts, format!("count_{}_{open_call}", opts.thread)))
    }

    async fn claim_native_thread(
        &self,
        core: &FakeCore,
        thread: ThreadId,
        harness_thread_id: &str,
        workspace_root: &std::path::Path,
    ) -> Result<ThreadHandle, HarnessError> {
        // Counted only for a thread with no log yet, as the vacant-entry check did.
        if core.ensure_log(thread).1 {
            self.new_claims.fetch_add(1, Ordering::SeqCst);
        }
        Ok(core.claimed(thread, harness_thread_id, workspace_root))
    }

    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        if let Some(error) = self.start_error.lock().await.clone() {
            return Err(error);
        }
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        Ok(())
    }
}

#[async_trait::async_trait]
impl Script for NoMcpScript {
    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            turn_steering: false,
            live_approvals: false,
            plan_build_modes: false,
            per_turn_model: false,
            reasoning_effort: false,
            structured_diffs: false,
            resumable_threads: false,
            model_listing: false,
            provider_listing: false,
            token_usage: false,
            mcp_status: false,
            mcp_reload: false,
            mcp_oauth_login: false,
            context_compaction: false,
        }
    }

    async fn list_models(&self) -> Result<Vec<giskard_core::ModelDescriptor>, HarnessError> {
        Ok(Vec::new())
    }

    async fn open_thread(
        &self,
        _core: &FakeCore,
        _opts: &OpenThreadOptions,
    ) -> Result<ThreadHandle, HarnessError> {
        Err(HarnessError::Unsupported(
            "thread opening is not supported by this harness".into(),
        ))
    }

    async fn start_turn(&self, _core: &FakeCore, _call: &TurnCall) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "turns are not supported by this harness".into(),
        ))
    }

    async fn respond_approval(
        &self,
        _core: &FakeCore,
        _req: ApprovalId,
        _decision: ApprovalDecision,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "approvals are not supported by this harness".into(),
        ))
    }

    async fn respond_server_request(
        &self,
        _core: &FakeCore,
        _req: ServerRequestId,
        _response: ServerRequestResponse,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "server requests are not supported by this harness".into(),
        ))
    }

    async fn interrupt(
        &self,
        _core: &FakeCore,
        _thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        Err(HarnessError::Unsupported(
            "interrupts are not supported by this harness".into(),
        ))
    }
}

fn make_fixture() -> ReplayFixture {
    let thread = ThreadId::new();
    let turn = TurnId::new();
    let it_1 = ItemId::new();
    let now = chrono::Utc::now();

    ReplayFixture::from_events(vec![
        AgentEvent::ThreadOpened {
            thread,
            harness_thread_id: "th_test".into(),
        },
        AgentEvent::TurnStarted { thread, turn },
        AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: it_1,
                harness_item_id: "it_1".into(),
                kind: ItemKind::AgentMessage,
                command: None,
                tool: None,
            },
        },
        AgentEvent::ItemDelta {
            thread,
            turn,
            item_id: it_1,
            delta: ItemDelta::Text {
                text: "Hello from replay!".into(),
            },
        },
        AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: it_1,
                harness_item_id: "it_1".into(),
                payload: ItemPayload::AgentMessage {
                    text: "Hello from replay!".into(),
                },
                created_at: now,
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::new(100, 50),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
    ])
}

fn reused_item_id_across_turns_fixture(
    thread: ThreadId,
    old_turn: TurnId,
    new_turn: TurnId,
    item_id: ItemId,
) -> ReplayFixture {
    let now = chrono::Utc::now();
    let shared_harness = "shared_agent".to_string();

    ReplayFixture::from_events(vec![
        AgentEvent::ThreadOpened {
            thread,
            harness_thread_id: "th_reuse".into(),
        },
        AgentEvent::TurnStarted {
            thread,
            turn: old_turn,
        },
        AgentEvent::ItemCompleted {
            thread,
            turn: old_turn,
            item: Item {
                id: item_id,
                harness_item_id: shared_harness.clone(),
                payload: ItemPayload::AgentMessage {
                    text: "old answer".into(),
                },
                created_at: now,
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn: old_turn,
            usage: TokenUsage::new(10, 10),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
        AgentEvent::TurnStarted {
            thread,
            turn: new_turn,
        },
        AgentEvent::ItemCompleted {
            thread,
            turn: new_turn,
            item: Item {
                id: item_id,
                harness_item_id: shared_harness.clone(),
                payload: ItemPayload::AgentMessage {
                    text: "new answer".into(),
                },
                created_at: now,
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn: new_turn,
            usage: TokenUsage::new(20, 20),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
    ])
}

fn duplicate_history_fixture(
    thread: ThreadId,
    old_turn: TurnId,
    new_turn: TurnId,
) -> ReplayFixture {
    let now = chrono::Utc::now();
    let old_user = ItemId::new();
    let old_agent = ItemId::new();
    let new_user = ItemId::new();
    let new_agent = ItemId::new();

    ReplayFixture::from_events(vec![
        AgentEvent::ThreadOpened {
            thread,
            harness_thread_id: "th_dupe".into(),
        },
        AgentEvent::TurnStarted {
            thread,
            turn: old_turn,
        },
        AgentEvent::ItemCompleted {
            thread,
            turn: old_turn,
            item: Item {
                id: old_user,
                harness_item_id: "old_user".into(),
                payload: ItemPayload::UserMessage {
                    text: "old input".into(),
                    input_id: None,
                    failure: None,
                },
                created_at: now,
            },
        },
        AgentEvent::ItemCompleted {
            thread,
            turn: old_turn,
            item: Item {
                id: old_agent,
                harness_item_id: "old_agent".into(),
                payload: ItemPayload::AgentMessage {
                    text: "old answer".into(),
                },
                created_at: now,
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn: old_turn,
            usage: TokenUsage::new(10, 10),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
        AgentEvent::TurnStarted {
            thread,
            turn: new_turn,
        },
        AgentEvent::ItemCompleted {
            thread,
            turn: new_turn,
            item: Item {
                id: new_user,
                harness_item_id: "new_user".into(),
                payload: ItemPayload::UserMessage {
                    text: "new input".into(),
                    input_id: None,
                    failure: None,
                },
                created_at: now,
            },
        },
        AgentEvent::ItemCompleted {
            thread,
            turn: new_turn,
            item: Item {
                id: new_agent,
                harness_item_id: "new_agent".into(),
                payload: ItemPayload::AgentMessage {
                    text: "new answer".into(),
                },
                created_at: now,
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn: new_turn,
            usage: TokenUsage::new(20, 20),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
    ])
}

/// A turn that starts, hits a fatal (non-retryable) error, and produces no agent output — the
/// sequence the Codex harness synthesizes for e.g. a quota rejection. The `Failed` `TurnCompleted`
/// carries the real message so it can be persisted to history rather than lost as a toast.
fn failed_turn_fixture(thread: ThreadId, turn: TurnId) -> ReplayFixture {
    let message = "usageLimitExceeded: Quota exceeded. Check your plan and billing details.";
    ReplayFixture::from_events(vec![
        AgentEvent::ThreadOpened {
            thread,
            harness_thread_id: "th_fail".into(),
        },
        AgentEvent::TurnStarted { thread, turn },
        AgentEvent::Error {
            thread,
            turn: Some(turn),
            error: HarnessError::Protocol(message.into()),
        },
        AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Failed,
                message: Some(message.into()),
            },
        },
    ])
}

/// A turn that emits a non-fatal advisory (a Codex warning) alongside normal agent output. The
/// notice must reach the client as a `Notice` event and must not fail the turn.
fn notice_fixture(thread: ThreadId, turn: TurnId) -> ReplayFixture {
    let item = ItemId::new();
    ReplayFixture::from_events(vec![
        AgentEvent::ThreadOpened {
            thread,
            harness_thread_id: "th_notice".into(),
        },
        AgentEvent::TurnStarted { thread, turn },
        AgentEvent::Notice {
            thread,
            turn: None,
            message: "Model metadata for `glm` not found. Using fallback.".into(),
        },
        AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item,
                harness_item_id: "a1".into(),
                payload: ItemPayload::AgentMessage { text: "hi".into() },
                created_at: chrono::Utc::now(),
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::new(1, 1),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
    ])
}

async fn start_server_with_extra_config_on_available_port(extra_config: &str) -> TestServer {
    start_server_with_fixture_and_extra_config_on_available_port(make_fixture(), extra_config).await
}

async fn start_server_with_fixture_and_extra_config_on_available_port(
    fixture: ReplayFixture,
    extra_config: &str,
) -> TestServer {
    let factory = factory::fixture(fixture);
    start_custom_server_with_extra_config_on_available_port(factory, extra_config).await
}

async fn start_no_mcp_server_on_available_port() -> TestServer {
    start_custom_server_on_available_port(fake::factory(FakeHarness::new(NoMcpScript))).await
}

async fn start_unsupported_compaction_server_on_available_port() -> TestServer {
    start_custom_server_on_available_port(fake::factory(FakeHarness::new(
        UnsupportedCompactionScript,
    )))
    .await
}

async fn start_slow_compaction_server_on_available_port() -> TestServer {
    start_custom_server_on_available_port(fake::factory(FakeHarness::new(
        SlowCompactionScript::open(),
    )))
    .await
}

async fn start_held_compaction_server_on_available_port(
    harness: Arc<FakeHarness<SlowCompactionScript>>,
) -> TestServer {
    start_custom_server_on_available_port(fake::factory(harness)).await
}

async fn start_slow_start_server_on_available_port(
    harness: Arc<FakeHarness<SlowStartScript>>,
) -> TestServer {
    start_custom_server_on_available_port(fake::factory(harness)).await
}

async fn start_activity_server_on_available_port(
    harness: Arc<FakeHarness<ActivityScript>>,
) -> TestServer {
    start_custom_server_on_available_port(fake::factory(harness)).await
}

/// As above, with a driver probe installed so a test can await an admission by native id
/// instead of polling the store for the thread file it wrote.
async fn start_activity_server_with_probe(
    harness: Arc<FakeHarness<ActivityScript>>,
) -> (TestServer, DriverProbe) {
    let (sink, probe) = driver::probe();
    let server = TestServer::builder(fake::factory(harness))
        .driver_events(sink)
        .start()
        .await;
    (server, probe)
}

async fn start_custom_server_on_available_port(
    factory: Arc<dyn giskard_server::HarnessFactory>,
) -> TestServer {
    start_custom_server_with_extra_config_on_available_port(factory, "").await
}

async fn start_custom_server_with_extra_config_on_available_port(
    factory: Arc<dyn giskard_server::HarnessFactory>,
    extra_config: &str,
) -> TestServer {
    TestServer::builder(factory)
        .config(extra_config)
        .start()
        .await
}

async fn create_project_and_thread(
    state: &AppState,
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
) -> (ProjectId, ThreadId) {
    let project_id = create_project_only(client, base, cookie).await;
    let thread_id = fixtures::persist_primary_thread(
        &state.store,
        project_id,
        ThreadId::new(),
        "th_test",
        fake_native_model(),
    )
    .await;

    let thread_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", cookie)
        .json(&serde_json::json!({"thread_id": thread_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(thread_resp.status(), 200);
    let opened: ThreadId = thread_resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(opened, thread_id);

    (project_id, opened)
}

async fn create_project_only(client: &reqwest::Client, base: &str, cookie: &str) -> ProjectId {
    let project_resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", cookie)
        .json(&serde_json::json!({
            "name": "thread-actions",
            "dir": "/tmp/thread-actions",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(project_resp.status(), 200);
    let project_id: ProjectId = project_resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    project_id
}

async fn wait_for_live_item_id(
    state: &AppState,
    thread_id: ThreadId,
    harness_item_prefix: &str,
) -> ItemId {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if let Some(item_id) = state
            .registry
            .thread_runtime(thread_id)
            .await
            .unwrap()
            .live_snapshot()
            .and_then(|snapshot| {
                snapshot
                    .accumulated
                    .into_iter()
                    .find_map(|event| match event {
                        WireAgentEvent::ItemStarted { item, .. }
                            if item.harness_item_id.starts_with(harness_item_prefix) =>
                        {
                            Some(item.id)
                        }
                        WireAgentEvent::ItemCompleted { item, .. }
                            if item.harness_item_id.starts_with(harness_item_prefix) =>
                        {
                            Some(item.id)
                        }
                        _ => None,
                    })
            })
        {
            return item_id;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("item with harness prefix {harness_item_prefix} did not become live");
        }
        tokio::task::yield_now().await;
    }
}

async fn open_subagent_link(
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
    project_id: ProjectId,
    parent_thread_id: ThreadId,
    item_id: ItemId,
) -> reqwest::Response {
    client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{parent_thread_id}/subagent-links/{item_id}/open"
        ))
        .header("cookie", cookie)
        .send()
        .await
        .unwrap()
}

async fn wait_for_ws_error(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    action: &str,
    code: &str,
) -> giskard_proto::ErrorInfo {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Error { error }) = serde_json::from_str(&text)
                    && error.action.as_deref() == Some(action)
                    && error.code == code
                {
                    return error;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("websocket error {code}/{action} was not observed");
}

async fn wait_for_turn_completed(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
) {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Event {
                    thread_id: event_thread,
                    agent_event,
                    ..
                }) = serde_json::from_str(&text)
                    && event_thread == thread_id
                    && matches!(*agent_event, WireAgentEvent::TurnCompleted { .. })
                {
                    return;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("turn completion for {thread_id} was not observed");
}

/// Wait for the `TurnStarted` event and return the turn id carried on the wire — the id the browser
/// stamps transcript rows with.
async fn wait_for_turn_started(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
) -> TurnId {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Event {
                    thread_id: event_thread,
                    agent_event,
                    ..
                }) = serde_json::from_str(&text)
                    && event_thread == thread_id
                    && let WireAgentEvent::TurnStarted { turn, .. } = *agent_event
                {
                    return turn;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("turn start for {thread_id} was not observed");
}

async fn wait_for_turn_started_with_input(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
) -> (TurnId, Option<UserInput>) {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Event {
                    thread_id: event_thread,
                    agent_event,
                    ..
                }) = serde_json::from_str(&text)
                    && event_thread == thread_id
                    && let WireAgentEvent::TurnStarted {
                        turn, user_input, ..
                    } = *agent_event
                {
                    return (turn, user_input);
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("turn start for {thread_id} was not observed");
}

async fn wait_for_thread_state(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
) -> giskard_proto::ThreadState {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::ThreadState(state)) = serde_json::from_str(&text)
                    && state.metadata.thread_id == thread_id
                {
                    return state;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("thread state for {thread_id} was not observed");
}

async fn wait_for_agent_message_item(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
    expected_text: &str,
) -> TurnId {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Event {
                    thread_id: event_thread,
                    agent_event,
                    ..
                }) = serde_json::from_str(&text)
                    && event_thread == thread_id
                    && let WireAgentEvent::ItemCompleted { turn, item, .. } = *agent_event
                    && matches!(
                        item.payload,
                        giskard_proto::WireItemPayload::AgentMessage { ref text }
                            if text == expected_text
                    )
                {
                    return turn;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("agent message item for {thread_id} was not observed");
}

async fn wait_for_command_started(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
    expected_command: &str,
) -> TurnId {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Event {
                    thread_id: event_thread,
                    agent_event,
                    ..
                }) = serde_json::from_str(&text)
                    && event_thread == thread_id
                    && let WireAgentEvent::ItemStarted { turn, item, .. } = *agent_event
                    && item.kind == ItemKind::CommandExecution
                    && matches!(
                        item.command,
                        Some(command) if command.command == expected_command
                    )
                {
                    return turn;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("command start for {thread_id} was not observed");
}

async fn wait_for_approval_request(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
) -> String {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::Event {
                    thread_id: event_thread,
                    agent_event,
                    ..
                }) = serde_json::from_str(&text)
                    && event_thread == thread_id
                    && let WireAgentEvent::ApprovalRequested { request, .. } = *agent_event
                {
                    return request.id.to_string();
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("approval request for {thread_id} was not observed");
}

async fn wait_for_approval_resolution(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    thread_id: ThreadId,
    request_id: &str,
) -> ApprovalDecision {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::RequestState(state)) = serde_json::from_str(&text)
                    && state.thread_id == thread_id
                    && state.request_id == request_id
                    && let giskard_proto::RequestStatus::Resolved {
                        resolution: giskard_proto::RequestResolution::Approval { decision },
                    } = state.status
                {
                    return decision;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("approval resolution for {thread_id}/{request_id} was not observed");
}

struct ThreadActivity {
    kind: ThreadActivityKind,
    active_turn: bool,
}

enum ThreadActivityKind {
    ApprovalRequested { approval_id: String },
    ServerRequestReceived { server_request_id: String },
    TurnCompleted,
}

async fn wait_for_thread_activity(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    active_thread: ThreadId,
    inactive_thread: ThreadId,
    expected: fn(&ThreadActivityKind) -> bool,
    expected_name: &str,
) -> ThreadActivity {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                let Ok(server_msg) = serde_json::from_str::<ServerMessage>(&text) else {
                    continue;
                };
                match server_msg {
                    ServerMessage::Event {
                        thread_id,
                        agent_event,
                        ..
                    } if thread_id == inactive_thread => {
                        panic!(
                            "inactive thread full event leaked without subscription: {agent_event:?}"
                        );
                    }
                    ServerMessage::Event { thread_id, .. }
                    | ServerMessage::HistoryDelta { thread_id, .. }
                    | ServerMessage::RunningTasks { thread_id, .. }
                    | ServerMessage::BootstrapComplete { thread_id, .. }
                    | ServerMessage::SteerPending { thread_id, .. } => {
                        assert_eq!(
                            thread_id, active_thread,
                            "thread-scoped message should belong to subscribed thread"
                        );
                    }
                    ServerMessage::LiveTurnSnapshot(snapshot) => {
                        assert_eq!(
                            snapshot.thread_id, active_thread,
                            "live snapshot should belong to subscribed thread"
                        );
                    }
                    ServerMessage::RequestState(_) => {}
                    ServerMessage::ThreadRuntimeOverview(overview) => {
                        let summary = overview
                            .threads
                            .iter()
                            .find(|summary| summary.thread_id == inactive_thread);
                        let kind = match expected_name {
                            "approval_requested" => summary.and_then(|summary| {
                                summary.outstanding_requests.iter().find_map(|request| {
                                    matches!(request.kind, RequestKind::Approval).then(|| {
                                        ThreadActivityKind::ApprovalRequested {
                                            approval_id: request.request_id.clone(),
                                        }
                                    })
                                })
                            }),
                            "server_request_received" => summary.and_then(|summary| {
                                summary.outstanding_requests.iter().find_map(|request| {
                                    matches!(request.kind, RequestKind::Server).then(|| {
                                        ThreadActivityKind::ServerRequestReceived {
                                            server_request_id: request.request_id.clone(),
                                        }
                                    })
                                })
                            }),
                            "turn_completed" if overview.revision > 0 && summary.is_none() => {
                                Some(ThreadActivityKind::TurnCompleted)
                            }
                            _ => None,
                        };
                        if let Some(kind) = kind.filter(expected) {
                            return ThreadActivity {
                                active_turn: summary.is_some_and(|summary| {
                                    !matches!(summary.turn_state, RuntimeTurnState::Idle)
                                }),
                                kind,
                            };
                        }
                    }
                    // `InputAssigned` is a direct reply to this socket's own send, whichever thread
                    // it named.
                    ServerMessage::ThreadState(_)
                    | ServerMessage::InputAssigned { .. }
                    | ServerMessage::ThreadMetadataResult { .. }
                    | ServerMessage::ThreadCatalogChanged
                    | ServerMessage::ThreadDeletionProgress(_)
                    | ServerMessage::Error { .. }
                    | ServerMessage::Pong => {}
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }
    panic!("thread activity {expected_name} for {inactive_thread} was not observed");
}

fn is_approval_requested_activity(kind: &ThreadActivityKind) -> bool {
    matches!(kind, ThreadActivityKind::ApprovalRequested { .. })
}

fn is_server_request_received_activity(kind: &ThreadActivityKind) -> bool {
    matches!(kind, ThreadActivityKind::ServerRequestReceived { .. })
}

fn is_turn_completed_activity(kind: &ThreadActivityKind) -> bool {
    matches!(kind, ThreadActivityKind::TurnCompleted)
}

#[tokio::test]
async fn send_input_rejects_second_turn_before_turn_started() {
    let harness = FakeHarness::new(SlowStartScript::new());
    let server = start_slow_start_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (_, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut first = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    let mut second = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    for ws in [&mut first, &mut second] {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    }

    first
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::SendInput {
                thread_id,
                text: "first message".into(),
                attachments: Vec::new(),
                request_id: "send".into(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    harness
        .core
        .wait_for_calls(|c| matches!(c, Call::StartTurn { .. }), 1)
        .await;

    second
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::SendInput {
                thread_id,
                text: "overlapping message".into(),
                attachments: Vec::new(),
                request_id: "send".into(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

    let error = wait_for_ws_error(&mut second, "send_input", "thread_turn_active").await;
    assert_eq!(error.severity, ErrorSeverity::Error);
    assert_eq!(error.thread_id, Some(thread_id));
    assert_eq!(
        harness.core.count(|c| matches!(c, Call::StartTurn { .. })),
        1
    );

    harness.script.release_first_start();
    wait_for_turn_completed(&mut first, thread_id).await;

    second
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::SendInput {
                thread_id,
                text: "after completion".into(),
                attachments: Vec::new(),
                request_id: "send".into(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    harness
        .core
        .wait_for_calls(|c| matches!(c, Call::StartTurn { .. }), 2)
        .await;
    wait_for_turn_completed(&mut second, thread_id).await;
    assert_eq!(
        harness.core.count(|c| matches!(c, Call::StartTurn { .. })),
        2
    );
}

#[tokio::test]
async fn cancelling_start_turn_caller_does_not_abandon_admitted_operation() {
    let harness = FakeHarness::new(SlowStartScript::new());
    let server = start_slow_start_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let thread = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap();

    let registry = state.registry.clone();
    let model = thread.current_model.as_known().unwrap().clone();
    let request = tokio::spawn(async move {
        registry
            .start_turn(
                thread_id,
                UserInput::text("cancelled caller"),
                TurnOverrides {
                    model: Some(model.clone()),
                    mode: thread.mode.as_known().unwrap(),
                    permission_preset: thread.permission_preset,
                },
                model,
            )
            .await
    });
    harness
        .core
        .wait_for_calls(|c| matches!(c, Call::StartTurn { .. }), 1)
        .await;
    request.abort();
    harness.script.release_first_start();

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while state.registry.thread_has_active_turn(thread_id).await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the detached harness workflow did not finish its admitted operation"
        );
        tokio::task::yield_now().await;
    }

    state
        .registry
        .start_turn(
            thread_id,
            UserInput::text("next turn"),
            TurnOverrides {
                model: Some(thread.current_model.as_known().unwrap().clone()),
                mode: thread.mode.as_known().unwrap(),
                permission_preset: thread.permission_preset,
            },
            thread.current_model.into_known().unwrap(),
        )
        .await
        .expect("the completed detached operation must not strand admission");
    assert_eq!(
        harness.core.count(|c| matches!(c, Call::StartTurn { .. })),
        2
    );
}

#[tokio::test]
async fn cancelling_compaction_caller_does_not_abandon_admitted_operation() {
    let harness = FakeHarness::new(SlowCompactionScript::held());
    let server = start_held_compaction_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let thread = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap();

    let registry = state.registry.clone();
    let model = thread.current_model.as_known().unwrap().clone();
    let request = tokio::spawn(async move {
        registry
            .compact_thread(thread_id, model, thread.mode.as_known().unwrap())
            .await
    });
    harness
        .core
        .wait_for_calls(|c| matches!(c, Call::CompactThread { .. }), 1)
        .await;
    request.abort();
    harness.script.release_compaction();

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(7);
    while state.registry.thread_has_active_turn(thread_id).await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the detached compaction workflow did not finish its admitted operation"
        );
        tokio::task::yield_now().await;
    }

    state
        .registry
        .start_turn(
            thread_id,
            UserInput::text("after compaction"),
            TurnOverrides {
                model: Some(thread.current_model.as_known().unwrap().clone()),
                mode: thread.mode.as_known().unwrap(),
                permission_preset: thread.permission_preset,
            },
            thread.current_model.into_known().unwrap(),
        )
        .await
        .expect("the completed detached compaction must not strand admission");
}

/// A thread's first turn is started over HTTP (`POST /threads/start`), before the browser has a
/// socket for that thread. If that turn finishes before the subscribe lands, nothing else on the
/// socket describes it: the `TurnCompleted` was broadcast to a thread nobody was subscribed to, and
/// a turn that is over leaves no `LiveTurnSnapshot` behind. The subscribe's `ThreadState` is then
/// the only place the browser can learn the turn is done — without it the composer stays locked on
/// a turn that ended before it was ever watched.
#[tokio::test]
async fn subscribe_thread_state_reports_a_turn_that_ended_before_the_socket_attached() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    // The whole turn happens with no socket subscribed to this thread — the window the browser
    // races when it starts a turn over HTTP and only then opens the thread. Driven through the
    // registry rather than `POST /threads/start` so the test can control when the turn completes.
    let thread_file = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap();
    state
        .registry
        .start_turn(
            thread_id,
            UserInput::text("a turn nobody is subscribed to"),
            TurnOverrides {
                model: Some(thread_file.current_model.as_known().unwrap().clone()),
                mode: thread_file.mode.as_known().unwrap(),
                permission_preset: thread_file.permission_preset,
            },
            thread_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while state.registry.thread_has_active_turn(thread_id).await {
        if tokio::time::Instant::now() >= deadline {
            panic!("the unsubscribed turn never finished");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let thread_state = wait_for_thread_state(&mut ws, thread_id).await;
    assert!(
        thread_state.active_turn == Some(false),
        "a turn that finished before this socket subscribed must be reported as done"
    );
}

/// The counterpart: a turn the harness has accepted but not yet said anything about. The live
/// buffer is still empty here — there is no `TurnStarted` to put in it — so a liveness answer read
/// from the buffer would wrongly say "idle" and unlock a composer whose turn is about to stream.
/// The turn gate, reserved before the start request returns, is what covers this window.
#[tokio::test]
async fn subscribe_thread_state_reports_a_turn_the_harness_has_not_streamed_yet() {
    let harness = FakeHarness::new(SlowStartScript::new());
    let server = start_slow_start_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (_, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    let mut sender = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    sender
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    sender
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::SendInput {
                thread_id,
                text: "held inside the harness".into(),
                attachments: Vec::new(),
                request_id: "send".into(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    harness
        .core
        .wait_for_calls(|c| matches!(c, Call::StartTurn { .. }), 1)
        .await;
    assert!(
        !state
            .registry
            .thread_runtime(thread_id)
            .await
            .unwrap()
            .live_is_active(),
        "the harness is still inside start_turn, so there is nothing buffered for this turn"
    );

    let mut latecomer = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    latecomer
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

    let thread_state = wait_for_thread_state(&mut latecomer, thread_id).await;
    assert!(
        thread_state.active_turn == Some(true),
        "a turn the harness has accepted is running, even before it streams anything"
    );

    harness.script.release_first_start();
    wait_for_turn_completed(&mut sender, thread_id).await;
}

#[tokio::test]
async fn send_input_rejects_same_thread_during_compaction() {
    let server = start_slow_compaction_server_on_available_port().await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (_, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::CompactContext { thread_id })
            .unwrap()
            .into(),
    ))
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !state
        .registry
        .thread_runtime(thread_id)
        .await
        .unwrap()
        .live_is_active()
    {
        if tokio::time::Instant::now() >= deadline {
            panic!("compaction thread did not become active");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
    }

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id,
            text: "overlap compaction".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let error = wait_for_ws_error(&mut ws, "send_input", "thread_turn_active").await;
    assert_eq!(error.severity, ErrorSeverity::Error);
    assert_eq!(error.thread_id, Some(thread_id));
}

#[tokio::test]
async fn compact_context_streams_and_persists_compaction_turn() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::CompactContext { thread_id })
            .unwrap()
            .into(),
    ))
    .await
    .unwrap();

    let mut saw_activity = false;
    let mut saw_completed = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && !saw_completed {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&text).unwrap();
                if let ServerMessage::Event { agent_event, .. } = server_msg {
                    match *agent_event {
                        WireAgentEvent::ItemCompleted { item, .. } => {
                            if let giskard_proto::WireItemPayload::Activity { title, .. } =
                                item.payload
                            {
                                saw_activity = title == "Context compacted";
                            }
                        }
                        WireAgentEvent::TurnCompleted { .. } => saw_completed = true,
                        _ => {}
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }

    assert!(
        saw_activity,
        "compaction should stream a visible activity item"
    );
    assert!(saw_completed, "compaction should complete a turn");

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let saved_turns = loop {
        let turns = state
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        if turns
            .iter()
            .any(|turn| turn.user_input.as_text() == Some("/compact"))
        {
            break turns;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("compaction turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
    };
    let compact_turn = saved_turns
        .iter()
        .find(|turn| turn.user_input.as_text() == Some("/compact"))
        .unwrap();
    assert!(
        compact_turn.items.iter().any(|item| matches!(
            &item.payload,
            ItemPayload::Activity { title, .. } if title == "Context compacted"
        )),
        "persisted compaction turn should contain the activity item"
    );
}

/// The turn id the browser receives on the wire (`TurnStarted` / `LiveTurnSnapshot`) is the id it
/// stamps transcript rows with. Incremental reconnect uses the *persisted* turn id as its "give me
/// turns after this" cursor, so the two must be the same value — otherwise a resync would re-render
/// the in-flight turn instead of skipping it. This is not tautological: the replay harness returns a
/// fresh id from `start_turn` that differs from the id it streams, so this also pins the registry to
/// the streamed/persisted id rather than the harness return value.
#[tokio::test]
async fn wire_turn_id_matches_persisted_turn_id() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::CompactContext { thread_id })
            .unwrap()
            .into(),
    ))
    .await
    .unwrap();

    // The id the browser would stamp rows with.
    let wire_turn = wait_for_turn_started(&mut ws, thread_id).await;
    wait_for_turn_completed(&mut ws, thread_id).await;

    // The persisted turn — the resync cursor — must carry that same id.
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let saved_turns = loop {
        let turns = state
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap();
        if !turns.is_empty() {
            break turns;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
    };
    assert!(
        saved_turns.iter().any(|turn| turn.id == wire_turn),
        "persisted history must carry the turn under the same id the browser saw on the wire \
         (wire={wire_turn}, persisted={:?})",
        saved_turns.iter().map(|t| t.id).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn new_turn_start_replaces_stale_live_buffer_without_dropping_events() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let stale_turn = TurnId::new();
    state
        .registry
        .thread_runtime(thread_id)
        .await
        .unwrap()
        .replace_live_turn_for_test(stale_turn, Some(UserInput::text("stale interrupted turn")));
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    wait_for_thread_state(&mut ws, thread_id).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::CompactContext { thread_id })
            .unwrap()
            .into(),
    ))
    .await
    .unwrap();

    let new_turn = wait_for_turn_started(&mut ws, thread_id).await;
    assert_ne!(new_turn, stale_turn);
    wait_for_turn_completed(&mut ws, thread_id).await;
    assert!(
        state
            .registry
            .thread_runtime(thread_id)
            .await
            .unwrap()
            .live_snapshot()
            .is_none()
    );
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if state
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap()
            .iter()
            .any(|turn| turn.id == new_turn)
        {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("new turn was not persisted after replacing its stale live buffer");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn compact_context_does_not_block_turns_on_other_threads_or_projects() {
    let server = start_slow_compaction_server_on_available_port().await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, compacting_thread) =
        create_project_and_thread(state, &client, &base, &cookie).await;
    let other_thread =
        open_thread_with_resume(state, &client, &base, &cookie, project_id, "other_thread").await;
    let (_, other_project_thread) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    for thread_id in [compacting_thread, other_thread, other_project_thread] {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    }

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::CompactContext {
            thread_id: compacting_thread,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !state
        .registry
        .thread_runtime(compacting_thread)
        .await
        .unwrap()
        .live_is_active()
    {
        if tokio::time::Instant::now() >= deadline {
            panic!("compaction thread did not become active");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
    }

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: other_thread,
            text: "work on another thread".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: other_project_thread,
            text: "work on another project".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let mut other_completed = false;
    let mut other_project_completed = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline && (!other_completed || !other_project_completed) {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&text).unwrap();
                if let ServerMessage::Event {
                    thread_id,
                    agent_event,
                    ..
                } = server_msg
                    && matches!(*agent_event, WireAgentEvent::TurnCompleted { .. })
                {
                    if thread_id == other_thread {
                        other_completed = true;
                    } else if thread_id == other_project_thread {
                        other_project_completed = true;
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }

    assert!(
        other_completed,
        "a compaction turn must not block another thread from completing work"
    );
    assert!(
        other_project_completed,
        "a compaction turn must not block another project from completing work"
    );
    assert!(
        state
            .registry
            .thread_runtime(compacting_thread)
            .await
            .unwrap()
            .live_is_active(),
        "precondition check: compaction should still be active while the other thread completed"
    );
}

#[tokio::test]
async fn inactive_thread_progress_sends_activity_without_full_event_subscription() {
    let server = start_slow_compaction_server_on_available_port().await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, active_thread) =
        create_project_and_thread(state, &client, &base, &cookie).await;
    let inactive_thread = open_thread_with_resume(
        state,
        &client,
        &base,
        &cookie,
        project_id,
        "inactive_thread",
    )
    .await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: active_thread,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: inactive_thread,
            text: "work in inactive thread".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let mut saw_inactive_runtime = false;
    let mut saw_final_empty_runtime = false;
    let mut saw_active_state = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&text).unwrap();
                match server_msg {
                    ServerMessage::ThreadState(state) => {
                        if state.metadata.thread_id == active_thread {
                            saw_active_state = true;
                        }
                    }
                    ServerMessage::Event {
                        thread_id,
                        agent_event,
                        ..
                    } if thread_id == inactive_thread => {
                        panic!(
                            "inactive thread full event leaked without subscription: {agent_event:?}"
                        );
                    }
                    ServerMessage::Event { thread_id, .. } => {
                        assert_eq!(
                            thread_id, active_thread,
                            "only the subscribed thread may deliver full events"
                        );
                    }
                    ServerMessage::HistoryDelta { thread_id, .. }
                    | ServerMessage::RunningTasks { thread_id, .. }
                    | ServerMessage::BootstrapComplete { thread_id, .. }
                    | ServerMessage::SteerPending { thread_id, .. } => {
                        assert_eq!(
                            thread_id, active_thread,
                            "snapshots should belong to the subscribed thread"
                        );
                    }
                    ServerMessage::LiveTurnSnapshot(snapshot) => {
                        assert_eq!(
                            snapshot.thread_id, active_thread,
                            "live snapshot should belong to the subscribed thread"
                        );
                    }
                    ServerMessage::RequestState(_) => {}
                    ServerMessage::ThreadRuntimeOverview(overview) => {
                        if overview.threads.iter().any(|summary| {
                            summary.thread_id == inactive_thread
                                && !matches!(summary.turn_state, RuntimeTurnState::Idle)
                        }) {
                            saw_inactive_runtime = true;
                        }
                        if overview.revision > 0
                            && !overview
                                .threads
                                .iter()
                                .any(|summary| summary.thread_id == inactive_thread)
                        {
                            saw_final_empty_runtime = true;
                        }
                    }
                    // A direct reply to this socket's own send, whichever thread it named.
                    ServerMessage::InputAssigned { .. } => {}
                    ServerMessage::ThreadCatalogChanged
                    | ServerMessage::ThreadDeletionProgress(_)
                    | ServerMessage::ThreadMetadataResult { .. }
                    | ServerMessage::Error { .. }
                    | ServerMessage::Pong => {}
                }
                if saw_inactive_runtime && saw_final_empty_runtime {
                    break;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => {}
        }
    }

    assert!(
        saw_active_state,
        "subscribe should return active thread state"
    );
    assert!(
        saw_inactive_runtime,
        "inactive thread should appear in the runtime overview"
    );
    assert!(
        saw_final_empty_runtime,
        "completion should remove the inactive thread from the runtime overview"
    );
}

#[tokio::test]
async fn inactive_thread_requests_send_activity_and_route_responses() {
    let harness = FakeHarness::new(ActivityScript::default());
    let server = start_activity_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, active_thread) =
        create_project_and_thread(state, &client, &base, &cookie).await;
    let inactive_thread = open_thread_with_resume(
        state,
        &client,
        &base,
        &cookie,
        project_id,
        "inactive_requests",
    )
    .await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: active_thread,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: inactive_thread,
            text: "approval please".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let approval_activity = wait_for_thread_activity(
        &mut ws,
        active_thread,
        inactive_thread,
        is_approval_requested_activity,
        "approval_requested",
    )
    .await;
    assert!(approval_activity.active_turn);
    let ThreadActivityKind::ApprovalRequested { approval_id } = approval_activity.kind else {
        panic!("approval activity should carry approval_id");
    };

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::ApprovalDecision {
            thread_id: inactive_thread,
            request_id: approval_id.clone(),
            decision: ApprovalDecision::Accept,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let (handled_approval, decision) = wait_for_approval_response(&harness.core).await;
    assert_eq!(handled_approval.0, approval_id);
    assert_eq!(decision, ApprovalDecision::Accept);
    let completion_activity = wait_for_thread_activity(
        &mut ws,
        active_thread,
        inactive_thread,
        is_turn_completed_activity,
        "turn_completed",
    )
    .await;
    assert!(!completion_activity.active_turn);

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: inactive_thread,
            text: "server request please".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let request_activity = wait_for_thread_activity(
        &mut ws,
        active_thread,
        inactive_thread,
        is_server_request_received_activity,
        "server_request_received",
    )
    .await;
    assert!(request_activity.active_turn);
    let ThreadActivityKind::ServerRequestReceived { server_request_id } = request_activity.kind
    else {
        panic!("server-request activity should carry server_request_id");
    };

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::ServerRequestResponse {
            thread_id: inactive_thread,
            request_id: server_request_id.clone(),
            response: ServerRequestResponse::result(serde_json::json!({
                "answers": { "confirm": "Yes" }
            })),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let (handled_request, response) = wait_for_server_response(&harness.core).await;
    assert_eq!(handled_request.0, server_request_id);
    match response {
        ServerRequestResponse::Result { value } => {
            assert_eq!(value["answers"]["confirm"], "Yes");
        }
        other => panic!("expected result response, got {other:?}"),
    }
    let completion_activity = wait_for_thread_activity(
        &mut ws,
        active_thread,
        inactive_thread,
        is_turn_completed_activity,
        "turn_completed",
    )
    .await;
    assert!(!completion_activity.active_turn);
}

#[tokio::test]
async fn approval_decision_broadcasts_resolution_to_other_tabs() {
    let harness = FakeHarness::new(ActivityScript::default());
    let server = start_activity_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (_project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut first_ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    let mut second_ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    for ws in [&mut first_ws, &mut second_ws] {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    }

    first_ws
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::SendInput {
                thread_id,
                text: "approval please".into(),
                attachments: Vec::new(),
                request_id: "send".into(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

    let first_approval_id = wait_for_approval_request(&mut first_ws, thread_id).await;
    let second_approval_id = wait_for_approval_request(&mut second_ws, thread_id).await;
    assert_eq!(second_approval_id, first_approval_id);

    first_ws
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::ApprovalDecision {
                thread_id,
                request_id: first_approval_id.clone(),
                decision: ApprovalDecision::Accept,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

    let decision =
        wait_for_approval_resolution(&mut second_ws, thread_id, &first_approval_id).await;
    assert_eq!(decision, ApprovalDecision::Accept);
    let (handled_approval, handled_decision) = wait_for_approval_response(&harness.core).await;
    assert_eq!(handled_approval.0, first_approval_id);
    assert_eq!(handled_decision, ApprovalDecision::Accept);
}

#[tokio::test]
async fn compact_context_unsupported_harness_returns_structured_error() {
    let server = start_unsupported_compaction_server_on_available_port().await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (_, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::CompactContext { thread_id })
            .unwrap()
            .into(),
    ))
    .await
    .unwrap();

    let error = wait_for_ws_error(&mut ws, "compact_context", "harness_unsupported").await;
    assert_eq!(error.severity, ErrorSeverity::Error);
    assert_eq!(error.thread_id, Some(thread_id));
    assert!(
        error
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains("context compaction is not supported"))
    );
}

#[tokio::test]
async fn mcp_status_routes_surface_empty_replay_status_and_reload() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    let status: serde_json::Value = client
        .get(format!(
            "{base}/api/projects/{project_id}/harnesses/codex/mcp"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["servers"].as_array().unwrap().len(), 0);
    assert_eq!(status["capabilities"]["status"], true);
    assert_eq!(status["capabilities"]["reload"], true);
    assert_eq!(status["capabilities"]["oauth_login"], false);

    // The open thread as a hint: the replay harness ignores it, so the body is the same. A thread
    // that is not open is answered for the instance; a malformed id is Axum's `400`.
    let mcp = |query: String| {
        let client = client.clone();
        let cookie = cookie.clone();
        let url = format!("{base}/api/projects/{project_id}/harnesses/codex/mcp{query}");
        async move {
            client
                .get(url)
                .header("cookie", &cookie)
                .send()
                .await
                .unwrap()
        }
    };
    let hinted = mcp(format!("?thread={thread_id}")).await;
    assert_eq!(hinted.status(), 200);
    assert_eq!(hinted.json::<serde_json::Value>().await.unwrap(), status);
    let not_open = mcp(format!("?thread={}", ThreadId::new())).await;
    assert_eq!(not_open.status(), 200);
    assert_eq!(not_open.json::<serde_json::Value>().await.unwrap(), status);
    assert_eq!(mcp("?thread=nope".into()).await.status(), 400);

    let reload: serde_json::Value = client
        .post(format!(
            "{base}/api/projects/{project_id}/harnesses/codex/mcp/reload"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reload["ok"], true);

    // The routes moved under the harness declaration; the project-wide paths are gone.
    let old = client
        .get(format!("{base}/api/projects/{project_id}/mcp"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(old.status(), 404);
    let undeclared = client
        .get(format!(
            "{base}/api/projects/{project_id}/harnesses/nope/mcp"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(undeclared.status(), 404);
}

/// A server declaring `stable` (the default) and `nightly`, both constructing replay harnesses.
/// Duplicated from `thread_lifecycle.rs`, where it is private.
async fn start_two_declaration_server() -> TestServer {
    TestServer::spawn(factory::with_catalog(
        factory::from_fn(|_, _| Ok(Arc::new(giskard_harness_replay::ReplayHarness::new()))),
        factory::catalog(
            r#"
[harnesses.stable]
kind = "codex"
default = true

[harnesses.nightly]
kind = "codex"
"#,
        ),
    ))
    .await
}

/// Start a thread on `harness` (the project default when `None`) and return its id.
async fn start_thread_on(server: &TestServer, pid: ProjectId, harness: Option<&str>) -> ThreadId {
    let mut body = serde_json::json!({
        "text": "hello",
        "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
        "mode": "build",
        "permission_preset": "ask_first",
    });
    if let Some(harness) = harness {
        body["harness"] = harness.into();
    }
    let response = server
        .client
        .post(server.url(&format!("/api/projects/{pid}/threads/start")))
        .header("cookie", &server.cookie)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let started: serde_json::Value = response.json().await.unwrap();
    started["thread_id"].as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn mcp_status_hint_is_checked_against_the_path() {
    let server = start_two_declaration_server().await;
    let project = server.create_project("mcp-hint").await;
    let nightly = start_thread_on(&server, project.id, Some("nightly")).await;
    let get = |pid: ProjectId, harness: &str, thread: ThreadId| {
        server
            .client
            .get(server.url(&format!(
                "/api/projects/{pid}/harnesses/{harness}/mcp?thread={thread}"
            )))
            .header("cookie", &server.cookie)
            .send()
    };

    assert_eq!(
        get(project.id, "nightly", nightly).await.unwrap().status(),
        200
    );
    let other_declaration = get(project.id, "stable", nightly).await.unwrap();
    assert_eq!(other_declaration.status(), 400);
    let body = other_declaration.text().await.unwrap();
    assert!(body.contains("nightly"), "{body}");

    let other = server.create_project("mcp-hint-other").await;
    let foreign = start_thread_on(&server, other.id, None).await;
    assert_eq!(
        get(project.id, "stable", foreign).await.unwrap().status(),
        404,
        "a thread of another project is not addressable through this project's path"
    );
}

/// Answers MCP status with one server named after the hint's native id, or `none`.
struct McpHintScript;

#[async_trait::async_trait]
impl Script for McpHintScript {
    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            mcp_status: true,
            ..caps::TURNS
        }
    }

    async fn list_mcp_servers(
        &self,
        _core: &FakeCore,
        thread: Option<&ThreadHandle>,
    ) -> Result<Vec<giskard_core::mcp::McpServerStatus>, HarnessError> {
        let name = thread.map_or("none", |handle| handle.harness_thread_id.as_str());
        Ok(vec![giskard_core::mcp::McpServerStatus {
            name: name.to_owned(),
            auth_status: giskard_core::mcp::McpAuthStatus::Unknown,
            connection: None,
            server_info: None,
            tools: Vec::new(),
            resources: None,
            resource_templates: None,
        }])
    }
}

#[tokio::test]
async fn mcp_status_hint_reaches_the_harness() {
    let server =
        start_custom_server_on_available_port(fake::factory(FakeHarness::new(McpHintScript))).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let name = |query: String| {
        let client = client.clone();
        let cookie = cookie.clone();
        let url = format!("{base}/api/projects/{project_id}/harnesses/codex/mcp{query}");
        async move {
            let status: serde_json::Value = client
                .get(url)
                .header("cookie", &cookie)
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            status["servers"][0]["name"].as_str().unwrap().to_owned()
        }
    };
    assert_eq!(name(format!("?thread={thread_id}")).await, "th_test");
    assert_eq!(name(String::new()).await, "none");
    assert_eq!(
        name(format!("?thread={}", ThreadId::new())).await,
        "none",
        "a thread that is not open is answered for the instance"
    );
}

#[tokio::test]
async fn mcp_status_routes_surface_unsupported_capabilities_without_failing() {
    let server = start_no_mcp_server_on_available_port().await;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let status: serde_json::Value = client
        .get(format!(
            "{base}/api/projects/{project_id}/harnesses/codex/mcp"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["servers"].as_array().unwrap().len(), 0);
    assert_eq!(status["capabilities"]["status"], false);
    assert_eq!(status["capabilities"]["reload"], false);
    assert_eq!(status["capabilities"]["oauth_login"], false);

    let reload = client
        .post(format!(
            "{base}/api/projects/{project_id}/harnesses/codex/mcp/reload"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(reload.status(), 400);
    assert!(
        reload
            .text()
            .await
            .unwrap()
            .contains("MCP server reload is not supported")
    );
}

#[tokio::test]
async fn mcp_oauth_login_rejects_empty_and_unsupported_requests() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, _) = create_project_and_thread(state, &client, &base, &cookie).await;

    let empty = client
        .post(format!(
            "{base}/api/projects/{project_id}/harnesses/codex/mcp/oauth-login"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"name": "   "}))
        .send()
        .await
        .unwrap();
    assert_eq!(empty.status(), 400);
    assert!(empty.text().await.unwrap().contains("cannot be empty"));

    let unsupported = client
        .post(format!(
            "{base}/api/projects/{project_id}/harnesses/codex/mcp/oauth-login"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"name": "cf-mcp"}))
        .send()
        .await
        .unwrap();
    assert_eq!(unsupported.status(), 400);
    assert!(
        unsupported
            .text()
            .await
            .unwrap()
            .contains("MCP OAuth login is not supported")
    );
}

#[tokio::test]
async fn thread_archive_unarchive_updates_thread_summary() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    let archived: serde_json::Value = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/archive"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"archived": true}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(archived["id"].as_str().unwrap(), thread_id.to_string());
    assert_eq!(archived["archived"].as_bool(), Some(true));

    let listed: serde_json::Value = client
        .get(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["threads"][0]["archived"].as_bool(), Some(true));

    let unarchived: serde_json::Value = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/archive"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"archived": false}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(unarchived["archived"].as_bool(), Some(false));
}

#[tokio::test]
async fn thread_rename_updates_thread_summary_and_persistence() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    let renamed = client
        .patch(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/title"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"title": "  Better   title\nnow  "}))
        .send()
        .await
        .unwrap();
    assert_eq!(renamed.status(), 200);
    let renamed: serde_json::Value = renamed.json().await.unwrap();
    assert_eq!(renamed["id"].as_str().unwrap(), thread_id.to_string());
    assert_eq!(renamed["title"].as_str(), Some("Better title now"));

    let saved = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.title, "Better title now");

    let listed: serde_json::Value = client
        .get(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listed["threads"][0]["title"].as_str(),
        Some("Better title now")
    );

    let empty = client
        .patch(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/title"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"title": " \n\t "}))
        .send()
        .await
        .unwrap();
    assert_eq!(empty.status(), 400);
    let saved = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.title, "Better title now");
}

/// A sub-agent's thread is admitted without a model when its harness names none, and adopts the
/// model its first turn's usage reports: on the thread, which the browser shows, and on the turn.
#[tokio::test]
async fn a_subagent_thread_adopts_the_model_its_turn_reports() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;
    let parent_id = fixtures::persist_primary_thread(
        &state.store,
        project_id,
        ThreadId::new(),
        "native-parent",
        fake_native_model(),
    )
    .await;
    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({ "thread_id": parent_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let parent_model = parent_file.current_model.as_known().unwrap().clone();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent activity"),
            TurnOverrides {
                model: Some(parent_model.clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_model.clone(),
        )
        .await
        .unwrap();

    let child_id = probe.expect_admitted("native-child").await;
    let admitted = state
        .store
        .load_thread(project_id, child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admitted.kind, giskard_core::ThreadKind::Subagent);
    assert_eq!(
        admitted.current_model,
        giskard_core::turn::TurnModel::Unknown
    );

    let reported = ModelRef {
        provider: parent_model.provider.clone(),
        model: format!("{}-subagent", parent_model.model),
        reasoning_effort: None,
    };
    assert_ne!(reported.model, parent_model.model);
    harness.core.wait_for_readers(child_id, 1).await;
    let log = harness.core.try_log(child_id).unwrap();
    let turn = TurnId::new();
    log.append(AgentEvent::TurnStarted {
        thread: child_id,
        turn,
    });
    log.append(AgentEvent::TurnUsageUpdated {
        thread: child_id,
        turn,
        usage: TokenUsage::default(),
        context_window: None,
        model: Some(reported.clone()),
    });
    harness.core.complete_turn(child_id, turn);

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child_id)
            .await
            .unwrap();
        if let Some(record) = turns.iter().find(|record| record.id == turn) {
            assert_eq!(record.model.as_known(), Some(&reported));
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("the sub-agent turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
    let child = state
        .store
        .load_thread(project_id, child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.current_model.as_known(), Some(&reported));
    // The parent keeps its own model.
    let parent = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.current_model.as_known(), Some(&parent_model));
    harness.core.complete_turn(parent_id, spawned_by_turn_id);
}

#[tokio::test]
async fn importing_subagent_thread_records_parent_and_reuses_native_child() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent activity"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();
    let link_item_id = wait_for_live_item_id(state, parent_id, "subagent_activity_").await;

    let child_id = probe.expect_admitted("native-child").await;
    let saved = state
        .store
        .load_thread(project_id, child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.harness_thread_id, "native-child");
    assert_eq!(saved.parent_thread_id, Some(parent_id));
    assert_eq!(saved.spawned_by_turn_id, Some(spawned_by_turn_id));
    assert_eq!(saved.kind, giskard_core::ThreadKind::Subagent);
    assert!(
        !resumed_native_ids(&harness.core)
            .iter()
            .any(|native_id| native_id == "native-child"),
        "materializing a read-only sub-agent must not issue a native resume"
    );

    harness.core.wait_for_readers(child_id, 1).await;
    let external_turn = emit_external_turn(&harness.core, child_id, "subagent live output")
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child_id)
            .await
            .unwrap();
        if let Some(turn) = turns.iter().find(|turn| turn.id == external_turn) {
            assert_eq!(turn.user_input.as_text(), Some("Sub-agent turn"));
            assert!(turn.items.iter().any(|item| {
                matches!(
                    &item.payload,
                    ItemPayload::AgentMessage { text } if text == "subagent live output"
                )
            }));
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("passive subagent turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
    harness.core.complete_turn(parent_id, spawned_by_turn_id);

    let listed = client
        .get(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json::<serde_json::Value>()
        .await
        .unwrap();
    let child_summary = listed["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|thread| thread["id"].as_str() == Some(&child_id.to_string()))
        .unwrap();
    assert!(
        listed["threads"]
            .as_array()
            .unwrap()
            .iter()
            .all(|thread| thread.get("harness_thread_id").is_none()),
        "thread summaries must not expose native harness thread ids"
    );
    assert_eq!(child_summary["kind"], "subagent");
    let parent_id_string = parent_id.to_string();
    let spawned_by_turn_id_string = spawned_by_turn_id.to_string();
    assert_eq!(
        child_summary["parent_thread_id"].as_str(),
        Some(parent_id_string.as_str())
    );
    assert_eq!(
        child_summary["spawned_by_turn_id"].as_str(),
        Some(spawned_by_turn_id_string.as_str())
    );

    let duplicate =
        open_subagent_link(&client, &base, &cookie, project_id, parent_id, link_item_id)
            .await
            .json::<serde_json::Value>()
            .await
            .unwrap();
    let child_id_string = child_id.to_string();
    assert_eq!(
        duplicate["thread_id"].as_str(),
        Some(child_id_string.as_str())
    );
    assert_eq!(state.store.list_threads(project_id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn route_and_forwarder_import_same_native_child_once() {
    let harness = FakeHarness::new(ActivityScript::default());
    harness.script.hold_native_child_open();
    let server = start_activity_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    let parent_id: ThreadId = parent_resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent activity"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();

    harness.script.child_open.wait_blocked().await;
    let link_item_id = wait_for_live_item_id(state, parent_id, "subagent_activity_").await;

    let blocked_delete = tokio::time::timeout(
        tokio::time::Duration::from_secs(6),
        client
            .delete(format!(
                "{base}/api/projects/{project_id}/threads/{parent_id}"
            ))
            .header("cookie", &cookie)
            .send(),
    )
    .await
    .expect("active parent deletion should have a bounded HTTP response")
    .unwrap();
    assert_eq!(blocked_delete.status(), 409);

    let route_client = client.clone();
    let route_base = base.clone();
    let route_cookie = cookie.clone();
    let route_import = tokio::spawn(async move {
        open_subagent_link(
            &route_client,
            &route_base,
            &route_cookie,
            project_id,
            parent_id,
            link_item_id,
        )
        .await
    });
    tokio::task::yield_now().await;
    harness.script.release_native_child_open();

    let route_response = route_import.await.unwrap();
    assert_eq!(route_response.status(), 200);
    let route_child_id: ThreadId =
        route_response.json::<serde_json::Value>().await.unwrap()["thread_id"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
    let threads = state.store.list_threads(project_id).await.unwrap();
    assert_eq!(threads.len(), 2);
    let native_children = futures_util::future::join_all(threads.into_iter().map(|thread_id| {
        let store = state.store.clone();
        async move { store.load_thread(project_id, thread_id).await.unwrap() }
    }))
    .await
    .into_iter()
    .flatten()
    .filter(|thread| thread.harness_thread_id == "native-child")
    .collect::<Vec<_>>();
    assert_eq!(native_children.len(), 1);
    assert_eq!(native_children[0].id, route_child_id);
    // Both admissions use the harness's idempotent claim instead of resuming provider-owned work.
    assert_eq!(
        resumed_native_ids(&harness.core)
            .iter()
            .filter(|native_id| *native_id == "native-child")
            .count(),
        0,
        "claiming a native child must not resume it"
    );
    assert_eq!(
        claims(&harness.core)
            .iter()
            .filter(|(native_id, _)| native_id == "native-child")
            .count(),
        2
    );

    emit_external_turn(&harness.core, route_child_id, "child complete")
        .await
        .unwrap();
    harness.core.complete_turn(parent_id, spawned_by_turn_id);
}

#[tokio::test]
async fn passive_subagent_command_start_streams_before_completion() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent activity"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();

    let child_id = probe.expect_admitted("native-child").await;

    harness.core.wait_for_readers(child_id, 1).await;

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: child_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    wait_for_thread_state(&mut ws, child_id).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: child_id,
            text: "   ".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let error = wait_for_ws_error(&mut ws, "send_input", "thread_read_only").await;
    assert_eq!(error.thread_id, Some(child_id));

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SavePlan {
            thread_id: child_id,
            path: "../must-not-win-over-read-only.md".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let error = wait_for_ws_error(&mut ws, "save_plan", "thread_read_only").await;
    assert_eq!(error.thread_id, Some(child_id));

    let before_mutations = state
        .store
        .load_thread(project_id, child_id)
        .await
        .unwrap()
        .unwrap();
    let mutations = [
        (
            ClientMessage::SwitchMode {
                thread_id: child_id,
                request_id: "read-only-mode".into(),
                mode: Mode::Plan,
            },
            "switch_mode",
        ),
        (
            ClientMessage::SelectModel {
                thread_id: child_id,
                request_id: "read-only-model".into(),
                model_ref: ModelRef {
                    provider: "other-provider".into(),
                    model: "other-model".into(),
                    reasoning_effort: None,
                },
            },
            "select_model",
        ),
        (
            ClientMessage::SetPermissionPreset {
                thread_id: child_id,
                request_id: "read-only-permission".into(),
                preset: PermissionPreset::AutoApprove,
            },
            "set_permission_preset",
        ),
        (
            ClientMessage::CompactContext {
                thread_id: child_id,
            },
            "compact_context",
        ),
        (
            ClientMessage::SteerInput {
                thread_id: child_id,
                turn_id: TurnId::new(),
                text: "must not steer a read-only child".into(),
                request_id: "steer".into(),
            },
            "steer_input",
        ),
    ];
    for (message, action) in mutations {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&message).unwrap().into(),
        ))
        .await
        .unwrap();
        let error = wait_for_ws_error(&mut ws, action, "thread_read_only").await;
        assert_eq!(error.thread_id, Some(child_id));
    }
    let after_mutations = state
        .store
        .load_thread(project_id, child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_mutations.mode, before_mutations.mode);
    assert_eq!(
        after_mutations.current_model,
        before_mutations.current_model
    );
    assert_eq!(
        after_mutations.permission_preset,
        before_mutations.permission_preset
    );
    assert!(!state.registry.thread_has_active_turn(child_id).await);

    let command = "sleep 30";
    let (external_turn, command_item_id) =
        emit_external_command_without_completion(&harness.core, child_id, command)
            .await
            .unwrap();
    let streamed_turn = wait_for_command_started(&mut ws, child_id, command).await;
    assert_eq!(streamed_turn, external_turn);

    let archive = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{child_id}/archive"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"archived": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(archive.status(), 409);
    assert_eq!(
        archive.text().await.unwrap(),
        "Agent-owned threads are read-only."
    );

    let rename = client
        .patch(format!(
            "{base}/api/projects/{project_id}/threads/{child_id}/title"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"title": "   "}))
        .send()
        .await
        .unwrap();
    assert_eq!(rename.status(), 409);
    assert_eq!(
        rename.text().await.unwrap(),
        "Agent-owned threads are read-only."
    );

    let snapshot = state
        .registry
        .thread_runtime(child_id)
        .await
        .unwrap()
        .live_snapshot()
        .expect("sub-agent live turn should remain buffered before completion");
    assert_eq!(snapshot.thread_id, child_id);
    assert_eq!(snapshot.turn_id, external_turn);
    assert!(snapshot.accumulated.iter().any(|event| {
        matches!(
            event,
            WireAgentEvent::ItemStarted { item, .. }
                if item.id == command_item_id
                    && item.kind == ItemKind::CommandExecution
                    && matches!(&item.command, Some(start) if start.command == command)
        )
    }));
    assert!(
        state
            .store
            .load_all_turns(project_id, child_id)
            .await
            .unwrap()
            .iter()
            .all(|turn| turn.id != external_turn),
        "sub-agent turn should not be persisted before completion"
    );

    complete_external_command(
        &harness.core,
        child_id,
        external_turn,
        command_item_id,
        command,
    )
    .await
    .unwrap();
    harness.core.complete_turn(child_id, external_turn);
    wait_for_turn_completed(&mut ws, child_id).await;
    harness.core.wait_for_reader_count(child_id, 1).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: child_id,
            text: "idle child follow-up".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    let error = wait_for_ws_error(&mut ws, "send_input", "thread_read_only").await;
    assert_eq!(error.thread_id, Some(child_id));
    assert!(
        state
            .store
            .load_all_turns(project_id, child_id)
            .await
            .unwrap()
            .iter()
            .all(|turn| turn.user_input.as_text() != Some("idle child follow-up"))
    );
    harness.core.complete_turn(parent_id, spawned_by_turn_id);
}

#[tokio::test]
async fn collab_agent_spawn_start_imports_subagent_thread() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("collab spawn"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();

    let child = {
        let id = probe.expect_admitted("native-collab-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };

    assert_eq!(child.parent_thread_id, Some(parent_id));
    assert_eq!(child.spawned_by_turn_id, Some(spawned_by_turn_id));
    assert_eq!(child.kind, giskard_core::ThreadKind::Subagent);
    assert_eq!(child.revision, 1);
    assert_eq!(child.title, "Sub-agent: explorer");

    harness.core.wait_for_readers(child.id, 1).await;
    let external_turn = emit_external_turn(&harness.core, child.id, "collab child output")
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child.id)
            .await
            .unwrap();
        if let Some(turn) = turns.iter().find(|turn| turn.id == external_turn) {
            assert_eq!(turn.user_input.as_text(), Some("Sub-agent turn"));
            assert!(turn.items.iter().any(|item| {
                matches!(
                    &item.payload,
                    ItemPayload::AgentMessage { text } if text == "collab child output"
                )
            }));
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("passive collab sub-agent turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn collab_agent_spawn_uses_tool_input_prompt_when_link_prompt_is_missing() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("collab spawn input fallback"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();

    let child = {
        let id = probe.expect_admitted("native-collab-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };

    harness.core.wait_for_readers(child.id, 1).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: child.id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    wait_for_thread_state(&mut ws, child.id).await;

    let external_turn =
        emit_external_turn_without_completion(&harness.core, child.id, "fallback child output")
            .await
            .unwrap();
    let (streamed_turn, streamed_input) = wait_for_turn_started_with_input(&mut ws, child.id).await;
    assert_eq!(streamed_turn, external_turn);
    assert_eq!(
        streamed_input.as_ref().and_then(UserInput::as_text),
        Some("Sub-agent turn")
    );
    harness.core.complete_turn(child.id, external_turn);

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child.id)
            .await
            .unwrap();
        if let Some(turn) = turns.iter().find(|turn| turn.id == external_turn) {
            assert_eq!(turn.user_input.as_text(), Some("Sub-agent turn"));
            assert!(
                turn.items
                    .iter()
                    .all(|item| !matches!(item.payload, ItemPayload::UserMessage { .. })),
                "native child turns must not receive a synthetic user-message item"
            );
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("passive sub-agent turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn passive_subagent_prompt_updates_when_spawn_metadata_arrives_late() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent delayed metadata"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();

    let child = {
        let id = probe.expect_admitted("native-collab-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };

    harness.core.wait_for_readers(child.id, 1).await;
    let external_turn = emit_external_turn_without_completion(
        &harness.core,
        child.id,
        "delayed metadata child output",
    )
    .await
    .unwrap();
    tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
    harness.core.complete_turn(child.id, external_turn);
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child.id)
            .await
            .unwrap();
        if let Some(turn) = turns.iter().find(|turn| turn.id == external_turn) {
            assert_eq!(turn.user_input.as_text(), Some("Sub-agent turn"));
            assert!(
                turn.items
                    .iter()
                    .all(|item| !matches!(item.payload, ItemPayload::UserMessage { .. })),
                "native child turns must not receive a synthetic user-message item"
            );
            assert!(turn.items.iter().any(|item| {
                matches!(
                    &item.payload,
                    ItemPayload::AgentMessage { text } if text == "delayed metadata child output"
                )
            }));
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("passive sub-agent turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn server_resolved_subagent_link_uses_agent_name_prompt_and_turn() {
    let harness = FakeHarness::new(ActivityScript::default());
    let server = start_activity_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("collab spawn"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let link_item_id = wait_for_live_item_id(state, parent_id, "collab_spawn_").await;

    let import_resp =
        open_subagent_link(&client, &base, &cookie, project_id, parent_id, link_item_id).await;
    assert_eq!(import_resp.status(), 200);
    let import_body = import_resp.json::<serde_json::Value>().await.unwrap();
    let child_id: ThreadId = import_body["thread_id"].as_str().unwrap().parse().unwrap();
    let child = state
        .store
        .load_thread(project_id, child_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child.title, "Sub-agent: explorer");
    assert_eq!(child.parent_thread_id, Some(parent_id));
    assert_eq!(child.spawned_by_turn_id, Some(spawned_by_turn_id));

    harness.core.wait_for_readers(child_id, 1).await;
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: child_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    wait_for_thread_state(&mut ws, child_id).await;

    let external_turn = emit_external_turn_without_completion(
        &harness.core,
        child_id,
        "server-resolved child output",
    )
    .await
    .unwrap();
    let (streamed_turn, streamed_input) = wait_for_turn_started_with_input(&mut ws, child_id).await;
    assert_eq!(streamed_turn, external_turn);
    assert_eq!(
        streamed_input.as_ref().and_then(UserInput::as_text),
        Some("Sub-agent turn")
    );
    let snapshot = state
        .registry
        .thread_runtime(child_id)
        .await
        .unwrap()
        .live_snapshot()
        .expect("server-resolved sub-agent live turn should remain buffered before completion");
    assert_eq!(
        snapshot.user_input.as_ref().and_then(UserInput::as_text),
        Some("Sub-agent turn")
    );
    let streamed_turn =
        wait_for_agent_message_item(&mut ws, child_id, "server-resolved child output").await;
    assert_eq!(streamed_turn, external_turn);

    harness.core.complete_turn(child_id, external_turn);
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child_id)
            .await
            .unwrap();
        if let Some(turn) = turns.iter().find(|turn| turn.id == external_turn) {
            assert_eq!(turn.user_input.as_text(), Some("Sub-agent turn"));
            assert!(
                turn.items
                    .iter()
                    .all(|item| !matches!(item.payload, ItemPayload::UserMessage { .. })),
                "native child turns must not receive a synthetic user-message item"
            );
            assert!(turn.items.iter().any(|item| {
                matches!(
                    &item.payload,
                    ItemPayload::AgentMessage { text } if text == "server-resolved child output"
                )
            }));
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("server-resolved passive sub-agent turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
    harness.core.complete_turn(parent_id, spawned_by_turn_id);
}

#[tokio::test]
async fn subagent_link_open_rejects_unknown_and_non_link_items() {
    let harness = FakeHarness::new(ActivityScript::default());
    let server = start_activity_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;
    let parent: serde_json::Value = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let parent_id: ThreadId = parent["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("plain activity"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let plain_item_id = wait_for_live_item_id(state, parent_id, "plain_activity_").await;

    let non_link = open_subagent_link(
        &client,
        &base,
        &cookie,
        project_id,
        parent_id,
        plain_item_id,
    )
    .await;
    assert_eq!(non_link.status(), 409);

    let unknown = open_subagent_link(
        &client,
        &base,
        &cookie,
        project_id,
        parent_id,
        ItemId::new(),
    )
    .await;
    assert_eq!(unknown.status(), 409);
    harness.core.complete_turn(parent_id, turn_id);
}

#[tokio::test]
async fn terminal_subagent_link_does_not_synthesize_a_fallback_turn() {
    let harness = FakeHarness::new(ActivityScript::default());
    harness.script.hold_native_child_open();
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();

    state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent terminal fallback"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();

    harness.script.child_open.wait_blocked().await;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let terminal_link_persisted = state
            .store
            .load_all_turns(project_id, parent_id)
            .await
            .unwrap()
            .iter()
            .flat_map(|turn| &turn.items)
            .any(|item| item.harness_item_id.starts_with("subagent_terminal_"));
        if terminal_link_persisted {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("terminal lifecycle evidence was not queued behind active evidence");
        }
        tokio::task::yield_now().await;
    }
    harness.script.release_native_child_open();

    let child = {
        let id = probe.expect_admitted("native-terminal-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };

    assert_eq!(child.title, "Sub-agent: terminal-reviewer");
    assert!(
        state
            .store
            .load_all_turns(project_id, child.id)
            .await
            .unwrap()
            .is_empty(),
        "parent terminal evidence must not synthesize a child turn"
    );
    harness.core.wait_for_reader_count(child.id, 1).await;
}

#[tokio::test]
async fn persisted_or_interrupted_subagent_keeps_one_event_owner() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let spawned_by_turn_id = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent activity"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();

    let child = {
        let id = probe.expect_admitted("native-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };

    harness.core.wait_for_readers(child.id, 1).await;
    let child_turn = emit_external_turn(&harness.core, child.id, "persisted child output")
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if state
            .store
            .load_all_turns(project_id, child.id)
            .await
            .unwrap()
            .iter()
            .any(|turn| turn.id == child_turn)
        {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("child turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
    harness.core.wait_for_reader_count(child.id, 1).await;
    harness.core.complete_turn(parent_id, spawned_by_turn_id);
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if !state.registry.thread_has_active_turn(parent_id).await
            && !state
                .store
                .load_all_turns(project_id, parent_id)
                .await
                .unwrap()
                .is_empty()
        {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("parent turn did not finish before interrupted activity test");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }

    state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("subagent interrupted"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if state
            .store
            .load_all_turns(project_id, parent_id)
            .await
            .unwrap()
            .len()
            >= 2
        {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("interrupted sub-agent activity was not processed");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
    harness.core.wait_for_reader_count(child.id, 1).await;

    let interrupted_item_id = state
        .store
        .load_all_turns(project_id, parent_id)
        .await
        .unwrap()
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| item.harness_item_id.starts_with("subagent_interrupted_"))
        .map(|item| item.id)
        .expect("interrupted sub-agent link should be persisted on the parent turn");

    let before_reopen = state
        .store
        .load_thread(project_id, child.id)
        .await
        .unwrap()
        .unwrap();
    let reopen = open_subagent_link(
        &client,
        &base,
        &cookie,
        project_id,
        parent_id,
        interrupted_item_id,
    )
    .await;
    assert_eq!(reopen.status(), 200);
    harness.core.wait_for_reader_count(child.id, 1).await;
    let after_reopen = state
        .store
        .load_thread(project_id, child.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_reopen.updated_at, before_reopen.updated_at);
}

#[tokio::test]
#[traced_test]
async fn reverse_subagent_activity_preserves_parent_and_uses_one_forwarder() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(parent_resp.status(), 200);
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let parent_turn = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("collab spawn"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.as_known().unwrap().clone(),
        )
        .await
        .unwrap();

    let child = {
        let id = probe.expect_admitted("native-collab-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };
    harness.core.wait_for_readers(child.id, 1).await;
    assert!(state.registry.thread_has_active_turn(parent_id).await);

    let mut child_ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    child_ws
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id: child.id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    wait_for_thread_state(&mut child_ws, child.id).await;

    let child_turn = emit_external_reverse_activity(&harness.core, child.id, "native-parent")
        .await
        .unwrap();

    let mut reverse_items = 0;
    let mut completions = 0;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let mut completion_observed_at = None;
    while tokio::time::Instant::now() < deadline
        && completion_observed_at.is_none_or(|observed| {
            tokio::time::Instant::now().duration_since(observed)
                < tokio::time::Duration::from_millis(200)
        })
    {
        let Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) =
            tokio::time::timeout(tokio::time::Duration::from_millis(100), child_ws.next()).await
        else {
            continue;
        };
        let Ok(ServerMessage::Event {
            thread_id,
            agent_event,
            ..
        }) = serde_json::from_str(&text)
        else {
            continue;
        };
        if thread_id != child.id {
            continue;
        }
        match *agent_event {
            WireAgentEvent::ItemCompleted { turn, item, .. }
                if turn == child_turn
                    && item.harness_item_id.starts_with("reverse_parent_activity_") =>
            {
                reverse_items += 1;
            }
            WireAgentEvent::TurnCompleted { turn, .. } if turn == child_turn => {
                completions += 1;
                completion_observed_at.get_or_insert_with(tokio::time::Instant::now);
            }
            _ => {}
        }
    }
    assert_eq!(
        reverse_items, 1,
        "reverse activity should be broadcast once"
    );
    assert_eq!(completions, 1, "child completion should be broadcast once");

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !logs_contain("recognized reverse sub-agent activity targeting the existing parent") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "reverse activity was not classified as targeting the existing parent"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }
    logs_assert(|lines: &[&str]| {
        if !lines.iter().any(|line| {
            line.contains(" DEBUG ")
                && line
                    .contains("recognized reverse sub-agent activity targeting the existing parent")
        }) {
            return Err("the reverse activity was not recognized at DEBUG".into());
        }
        if lines
            .iter()
            .any(|line| line.contains("incompatible ownership"))
        {
            return Err("the existing parent was treated as an incompatible owner".into());
        }
        Ok(())
    });

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let turns = state
            .store
            .load_all_turns(project_id, child.id)
            .await
            .unwrap();
        if turns.iter().any(|turn| turn.id == child_turn) {
            assert_eq!(turns.iter().filter(|turn| turn.id == child_turn).count(), 1);
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("child reverse-interaction turn was not persisted");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }

    let saved_parent = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved_parent.kind, giskard_core::ThreadKind::Primary);
    assert_eq!(saved_parent.parent_thread_id, None);
    assert_eq!(saved_parent.spawned_by_turn_id, None);
    assert_eq!(state.store.list_threads(project_id).await.unwrap().len(), 2);
    assert!(state.registry.thread_has_active_turn(parent_id).await);

    let reverse_item_id = state
        .store
        .load_all_turns(project_id, child.id)
        .await
        .unwrap()
        .iter()
        .flat_map(|turn| &turn.items)
        .find(|item| item.harness_item_id.starts_with("reverse_parent_activity_"))
        .map(|item| item.id)
        .expect("reverse parent activity should be persisted");
    let navigation = open_subagent_link(
        &client,
        &base,
        &cookie,
        project_id,
        child.id,
        reverse_item_id,
    )
    .await;
    assert_eq!(navigation.status(), 200);
    let navigation = navigation.json::<serde_json::Value>().await.unwrap();
    assert_eq!(
        navigation["thread_id"].as_str(),
        Some(parent_id.to_string().as_str())
    );

    let blocked_delete = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{parent_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(blocked_delete.status(), 409);

    let saved_parent = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved_parent.kind, giskard_core::ThreadKind::Primary);
    assert_eq!(saved_parent.parent_thread_id, None);

    // A direct-parent shape inside a malformed live graph must not take the reverse-link fast path.
    // This reproduces the state that used to classify differently before and after a restart.
    state
        .store
        .update_thread(project_id, parent_id, |thread| {
            thread.kind = giskard_core::ThreadKind::Subagent;
            thread.parent_thread_id = Some(child.id);
        })
        .await
        .unwrap();
    // A provider-owned child has no authoritative model of its own, so the caller has to name one.
    // The read-only guard rejects the send before any of it is used.
    let error = state
        .registry
        .start_turn(
            child.id,
            UserInput::text("reverse parent activity"),
            TurnOverrides {
                model: Some(fake_native_model()),
                mode: Mode::Build,
                permission_preset: child.permission_preset,
            },
            fake_native_model(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, HarnessError::ThreadReadOnly { thread } if thread == child.id));
    state
        .store
        .update_thread(project_id, parent_id, |thread| {
            thread.kind = giskard_core::ThreadKind::Primary;
            thread.parent_thread_id = None;
        })
        .await
        .unwrap();

    harness.core.complete_turn(parent_id, parent_turn);
}

#[tokio::test]
async fn sibling_links_open_live_and_persisted_without_changing_ownership() {
    let harness = FakeHarness::new(ActivityScript::default());
    let server = start_activity_server_on_available_port(harness.clone()).await;
    let state = &server.state;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let project = create_project_only(&client, &server.base, &cookie).await;
    let root = fixtures::persist_primary_thread(
        &state.store,
        project,
        ThreadId::new(),
        "family-root",
        fake_native_model(),
    )
    .await;
    let root_file = state
        .store
        .load_thread(project, root)
        .await
        .unwrap()
        .unwrap();
    let mut children = Vec::new();
    for native in ["family-a", "family-b"] {
        let mut child = root_file.clone();
        child.id = ThreadId::new();
        child.harness_thread_id = native.into();
        child.kind = giskard_core::ThreadKind::Subagent;
        child.parent_thread_id = Some(root);
        child.spawned_by_turn_id = Some(TurnId::new());
        state.store.save_thread(project, &child).await.unwrap();
        children.push(child);
    }
    let source = &children[0];
    let target = &children[1];
    let opened = client
        .post(format!("{}/api/projects/{project}/threads", server.base))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": source.id}))
        .send()
        .await
        .unwrap();
    assert_eq!(opened.status(), 200);
    harness.core.wait_for_readers(source.id, 1).await;
    let mut socket = ws::connect(server.addr, &cookie).await;
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::Subscribe {
                thread_id: source.id,
                since: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    wait_for_thread_state(&mut socket, source.id).await;
    let turn = TurnId::new();
    let item_id = ItemId::new();
    let log = harness.core.try_log(source.id).unwrap();
    log.append(AgentEvent::TurnStarted {
        thread: source.id,
        turn,
    });
    log.append(AgentEvent::ItemCompleted {
        thread: source.id,
        turn,
        item: Item {
            id: item_id,
            harness_item_id: "sibling-link".into(),
            created_at: chrono::Utc::now(),
            payload: ItemPayload::Activity {
                title: "Sub-agent interacted".into(),
                detail: None,
                metadata: None,
                subagent: Some(SubagentLink {
                    harness_thread_id: target.harness_thread_id.clone(),
                    path: None,
                    initial_prompt: None,
                    action: SubagentAction::Interacted,
                    status: None,
                    message: None,
                }),
            },
        },
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text))) = socket.next().await else { continue };
            if let Ok(ServerMessage::Event { agent_event, .. }) = serde_json::from_str(&text)
                && matches!(*agent_event, WireAgentEvent::ItemCompleted { ref item, .. } if item.id == item_id) {
                break;
            }
        }
    }).await.unwrap();
    assert!(
        state
            .store
            .load_all_turns(project, source.id)
            .await
            .unwrap()
            .is_empty()
    );
    for persisted in [false, true] {
        if persisted {
            harness.core.complete_turn(source.id, turn);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while state
                    .store
                    .load_all_turns(project, source.id)
                    .await
                    .unwrap()
                    .is_empty()
                {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
        let response =
            open_subagent_link(&client, &server.base, &cookie, project, source.id, item_id).await;
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap()["thread_id"],
            target.id.to_string()
        );
        for child in &children {
            let saved = state
                .store
                .load_thread(project, child.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.parent_thread_id, child.parent_thread_id);
            assert_eq!(saved.spawned_by_turn_id, child.spawned_by_turn_id);
            assert_eq!(saved.title, child.title);
        }
        assert_eq!(state.store.list_threads(project).await.unwrap().len(), 3);
    }
    // Clear the live owner and its runtime: opening now depends entirely on persisted evidence.
    state.registry.retire_thread(source.id).await;
    let cold =
        open_subagent_link(&client, &server.base, &cookie, project, source.id, item_id).await;
    assert_eq!(cold.status(), 200);
    assert_eq!(
        cold.json::<serde_json::Value>().await.unwrap()["thread_id"],
        target.id.to_string()
    );
    let unknown = open_subagent_link(
        &client,
        &server.base,
        &cookie,
        project,
        source.id,
        ItemId::new(),
    )
    .await;
    assert_eq!(unknown.status(), 409);
}

#[tokio::test]
async fn route_rejects_native_child_with_a_different_parent() {
    let harness = FakeHarness::new(ActivityScript::default());
    let server = start_activity_server_on_available_port(harness).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    let parent_body = parent_resp.json::<serde_json::Value>().await.unwrap();
    let parent_id: ThreadId = parent_body["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("foreign subagent activity"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let item_id = wait_for_live_item_id(state, parent_id, "foreign_subagent_activity_").await;

    let import = open_subagent_link(&client, &base, &cookie, project_id, parent_id, item_id).await;
    assert_eq!(import.status(), 409);
    let thread_ids = state.store.list_threads(project_id).await.unwrap();
    assert_eq!(thread_ids.len(), 2);
    // The rejected link still left the foreign child installed as an orphan, and the listing
    // above already saw it, so this is an assertion rather than a wait. The probe cannot serve
    // it: the admission that installs an orphan reports `Ok(None)`, indistinguishable from a
    // refusal until the disposition reaches the event.
    let mut foreign = None;
    for thread_id in &thread_ids {
        let thread = state
            .store
            .load_thread(project_id, *thread_id)
            .await
            .unwrap()
            .unwrap();
        if thread.harness_thread_id == "native-foreign-child" {
            foreign = Some(thread);
            break;
        }
    }
    let foreign = foreign.expect("the rejected link must leave the foreign child as an orphan");
    assert_eq!(foreign.kind, giskard_core::ThreadKind::Orphan);
    assert_eq!(foreign.parent_thread_id, None);
}

#[tokio::test]
async fn parent_deletion_cascades_to_all_descendants_leaf_first() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent: serde_json::Value = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let parent_id: ThreadId = parent["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let parent_turn = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("collab spawn"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let child = {
        let id = probe.expect_admitted("native-collab-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };
    let child_id = child.id;
    harness.core.wait_for_readers(child_id, 1).await;
    let child_handle = state
        .registry
        .loaded_thread_binding(child_id)
        .await
        .map(|binding| binding.handle().clone())
        .expect("materialized child should remain open");
    // Native work the provider drives on its own child, reproduced by calling the harness
    // directly: the child is read-only through Giskard and reports no model of its own.
    let child_turn = harness
        .start_turn(
            &child_handle,
            UserInput::text("nested collab spawn"),
            TurnOverrides {
                model: Some(fake_native_model()),
                mode: Mode::Build,
                permission_preset: child.permission_preset,
            },
        )
        .await
        .unwrap();
    let grandchild = {
        let id = probe.expect_admitted("native-grandchild").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };
    let grandchild_id = grandchild.id;
    harness.core.complete_turn(child_id, child_turn);
    harness.core.complete_turn(parent_id, parent_turn);
    harness.core.wait_for_reader_count(child_id, 1).await;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while state.registry.thread_has_active_turn(parent_id).await {
        if tokio::time::Instant::now() >= deadline {
            panic!("parent spawn turn did not complete");
        }
        tokio::task::yield_now().await;
    }
    assert!(!state.registry.thread_has_active_turn(parent_id).await);
    assert_eq!(state.store.list_threads(project_id).await.unwrap().len(), 3);

    let deletion = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{parent_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(deletion.status(), 202);
    let accepted: serde_json::Value = deletion.json().await.unwrap();
    assert_eq!(accepted["total"], 3);
    assert_eq!(
        wait_for_thread_deletion(&client, &base, &cookie, project_id, parent_id).await,
        None,
        "the cascade must finish cleanly"
    );
    assert!(
        state
            .store
            .list_threads(project_id)
            .await
            .unwrap()
            .is_empty()
    );
    for deleted_id in [grandchild_id, child_id, parent_id] {
        assert!(
            state
                .store
                .load_thread(project_id, deleted_id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            state
                .registry
                .loaded_thread_binding(deleted_id)
                .await
                .map(|binding| binding.project_id()),
            None
        );
    }
    assert_eq!(
        deleted_harness_thread_ids(&harness.core),
        vec![
            "native-grandchild".to_string(),
            "native-collab-child".to_string(),
            "native-parent".to_string(),
        ]
    );
}

#[tokio::test]
async fn parent_deletion_rejects_active_descendant_before_deleting_anything() {
    let harness = FakeHarness::new(ActivityScript::default());
    let (server, mut probe) = start_activity_server_with_probe(harness.clone()).await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let parent: serde_json::Value = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "native-parent", fake_native_model()).await}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let parent_id: ThreadId = parent["thread_id"].as_str().unwrap().parse().unwrap();
    let parent_file = state
        .store
        .load_thread(project_id, parent_id)
        .await
        .unwrap()
        .unwrap();
    let parent_turn = state
        .registry
        .start_turn(
            parent_id,
            UserInput::text("collab spawn"),
            TurnOverrides {
                model: Some(parent_file.current_model.as_known().unwrap().clone()),
                mode: parent_file.mode.as_known().unwrap(),
                permission_preset: parent_file.permission_preset,
            },
            parent_file.current_model.into_known().unwrap(),
        )
        .await
        .unwrap();
    let child_file = {
        let id = probe.expect_admitted("native-collab-child").await;
        state
            .store
            .load_thread(project_id, id)
            .await
            .unwrap()
            .unwrap()
    };
    let child_id = child_file.id;
    harness.core.wait_for_readers(child_id, 1).await;
    harness.core.complete_turn(parent_id, parent_turn);
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while state.registry.thread_has_active_turn(parent_id).await {
        if tokio::time::Instant::now() >= deadline {
            panic!("parent spawn turn did not complete before descendant activity");
        }
        tokio::task::yield_now().await;
    }
    let child_handle = state
        .registry
        .loaded_thread_binding(child_id)
        .await
        .map(|binding| binding.handle().clone())
        .expect("imported child should remain open");
    // Provider-driven native work on the read-only child; its own model is unreported, so the
    // caller names one.
    harness
        .start_turn(
            &child_handle,
            UserInput::text("approval"),
            TurnOverrides {
                model: Some(fake_native_model()),
                mode: Mode::Build,
                permission_preset: child_file.permission_preset,
            },
        )
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !state.registry.thread_has_active_turn(child_id).await {
        if tokio::time::Instant::now() >= deadline {
            panic!("event owner did not claim the active child turn");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
    }

    let deletion = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{parent_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(deletion.status(), 409);
    assert_eq!(state.store.list_threads(project_id).await.unwrap().len(), 2);
    assert!(deleted_harness_thread_ids(&harness.core).is_empty());
}

#[tokio::test]
async fn starting_thread_generates_title_from_first_prompt() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;

    let started = client
        .post(format!("{base}/api/projects/{project_id}/threads/start"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "text": "Task:\n\n- [ ] Investigate thread title generation. Keep the rest as context.",
            "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
            "mode": "build",
            "permission_preset": "ask_first",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), 200);
    let started: serde_json::Value = started.json().await.unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    assert_eq!(
        started["title"].as_str(),
        Some("Investigate thread title generation")
    );

    let saved = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.title, "Investigate thread title generation");

    let listed: serde_json::Value = client
        .get(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listed["threads"][0]["title"].as_str(),
        Some("Investigate thread title generation")
    );
}

#[tokio::test]
async fn thread_delete_removes_native_and_persisted_thread() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    assert_eq!(
        state
            .registry
            .loaded_thread_binding(thread_id)
            .await
            .map(|binding| binding.project_id()),
        Some(project_id)
    );

    let resp = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 202);
    assert_eq!(
        wait_for_thread_deletion(&client, &base, &cookie, project_id, thread_id).await,
        None
    );
    assert!(
        state
            .store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        state
            .registry
            .loaded_thread_binding(thread_id)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn project_remove_shuts_down_harness_and_removes_giskard_data_only() {
    let harness = FakeHarness::new(CountingScript::default());
    let server =
        start_custom_server_with_extra_config_on_available_port(fake::factory(harness.clone()), "")
            .await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let source_dir = server.data_dir().join("source-project");
    tokio::fs::create_dir_all(&source_dir).await.unwrap();

    let project_resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "remove-me",
            "dir": source_dir.to_string_lossy(),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(project_resp.status(), 200);
    let project_id: ProjectId = project_resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    let thread_resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id, ThreadId::new(), "th_remove_project", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(thread_resp.status(), 200);
    let thread_id: ThreadId = thread_resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        state
            .registry
            .loaded_thread_binding(thread_id)
            .await
            .map(|binding| binding.project_id()),
        Some(project_id)
    );

    let resp = client
        .delete(format!("{base}/api/projects/{project_id}"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204);
    assert_eq!(shutdown_calls(&harness.core), 1);
    assert!(
        state
            .registry
            .loaded_thread_binding(thread_id)
            .await
            .is_none()
    );
    assert!(
        state
            .store
            .load_project(project_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        state
            .store
            .list_threads(project_id)
            .await
            .unwrap()
            .is_empty(),
        "project lifecycle data should be removed from Giskard storage"
    );
    assert!(
        source_dir.is_dir(),
        "removing a project from Giskard must not touch the source directory"
    );
}

#[tokio::test]
async fn project_remove_returns_not_found_for_missing_project() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;

    let resp = client
        .delete(format!("{base}/api/projects/{}", ProjectId::new()))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn thread_archive_and_delete_reject_active_turns() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    state
        .registry
        .thread_runtime(thread_id)
        .await
        .unwrap()
        .replace_live_turn_for_test(TurnId::new(), None);

    let archive = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/archive"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"archived": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(archive.status(), 409);

    let delete = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(delete.status(), 409);
}

#[tokio::test]
async fn project_remove_rejects_active_turns() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    state
        .registry
        .thread_runtime(thread_id)
        .await
        .unwrap()
        .replace_live_turn_for_test(TurnId::new(), None);

    let resp = client
        .delete(format!("{base}/api/projects/{project_id}"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
    assert!(
        state
            .store
            .load_project(project_id)
            .await
            .unwrap()
            .is_some()
    );
}

/// A running command must block archive/delete even when there is no live turn: the guard checks
/// the running-command registry independently of the live buffer (§7 / `reject_thread_mutation_if_live`).
#[tokio::test]
async fn thread_archive_and_delete_reject_running_commands() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    // Track a running command without starting a turn, so only the running-command branch of the
    // guard can trip (not the live-turn branch).
    let runtime = state.registry.thread_runtime(thread_id).await.unwrap();
    runtime.apply_event_for_test(
        &AgentEvent::ItemStarted {
            thread: thread_id,
            turn: TurnId::new(),
            item: ItemStart {
                id: ItemId::new(),
                harness_item_id: "cmd_guard".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 60".into(),
                    cwd: "/tmp/thread-actions".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_guard".into()),
                    started_at_ms: None,
                }),
                tool: None,
            },
        },
        false,
    );
    assert!(
        !runtime.tasks_snapshot().1.is_empty(),
        "command should be tracked as running"
    );
    assert!(
        !runtime.live_is_active(),
        "precondition: no live turn — only a running command"
    );

    let archive = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/archive"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"archived": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(archive.status(), 409);

    let delete = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(delete.status(), 409);
}

#[tokio::test]
async fn project_remove_rejects_running_commands() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    let runtime = state.registry.thread_runtime(thread_id).await.unwrap();
    runtime.apply_event_for_test(
        &AgentEvent::ItemStarted {
            thread: thread_id,
            turn: TurnId::new(),
            item: ItemStart {
                id: ItemId::new(),
                harness_item_id: "cmd_project_guard".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 60".into(),
                    cwd: "/tmp/thread-actions".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_project_guard".into()),
                    started_at_ms: None,
                }),
                tool: None,
            },
        },
        false,
    );
    assert!(
        !runtime.tasks_snapshot().1.is_empty(),
        "command should be tracked as running"
    );

    let resp = client
        .delete(format!("{base}/api/projects/{project_id}"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 409);
    assert!(
        state
            .store
            .load_project(project_id)
            .await
            .unwrap()
            .is_some()
    );
}

/// AP2: permission preset is thread-scoped, so two threads in the same project keep independent
/// presets. Setting one thread's preset must not disturb the other's.
#[tokio::test]
async fn threads_in_a_project_keep_independent_permission_presets() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &base).await;
    let project_id = create_project_only(&client, &base, &cookie).await;
    let thread_a =
        open_thread_with_resume(state, &client, &base, &cookie, project_id, "th_policy_a").await;
    let thread_b =
        open_thread_with_resume(state, &client, &base, &cookie, project_id, "th_policy_b").await;

    // New threads default to `ask_first`.
    assert_eq!(
        load_policy(state, project_id, thread_a).await,
        PermissionPreset::AskFirst
    );
    assert_eq!(
        load_policy(state, project_id, thread_b).await,
        PermissionPreset::AskFirst
    );

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    // Give the two threads different presets.
    for (thread_id, policy) in [
        (thread_a, PermissionPreset::AskFirst),
        (thread_b, PermissionPreset::AutoApprove),
    ] {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&ClientMessage::SetPermissionPreset {
                thread_id,
                request_id: "set-permission".into(),
                preset: policy,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
    }

    // Each thread retains its own preset; setting B did not overwrite A (which a project-scoped
    // preset would have done).
    wait_for_policy(state, project_id, thread_b, PermissionPreset::AutoApprove).await;
    assert_eq!(
        load_policy(state, project_id, thread_a).await,
        PermissionPreset::AskFirst
    );
}

async fn open_thread_with_resume(
    state: &AppState,
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
    project_id: ProjectId,
    resume: &str,
) -> ThreadId {
    let thread_id = fixtures::persist_primary_thread(
        &state.store,
        project_id,
        ThreadId::new(),
        resume,
        fake_native_model(),
    )
    .await;
    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", cookie)
        .json(&serde_json::json!({ "thread_id": thread_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let opened = resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(opened, thread_id);
    opened
}

async fn load_policy(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
) -> PermissionPreset {
    state
        .store
        .load_thread(project_id, thread_id)
        .await
        .unwrap()
        .unwrap()
        .permission_preset
}

async fn wait_for_policy(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
    expected: PermissionPreset,
) {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if load_policy(state, project_id, thread_id).await == expected {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("thread {thread_id} permission preset did not become {expected:?}");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn subscribe_unknown_thread_returns_structured_error() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let port = server.addr.port();
    let cookie = server.cookie.clone();

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    let tid = ThreadId::new();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let error = wait_for_ws_error(&mut ws, "subscribe", "thread_not_found").await;
    assert_eq!(error.severity, ErrorSeverity::Error);
    assert_eq!(error.thread_id, Some(tid));
    assert!(!error.message.is_empty());
}

#[tokio::test]
async fn websocket_accepts_ticket_without_cookie_header() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let port = server.addr.port();
    let base = server.base.clone();
    let ws_base = format!("ws://127.0.0.1:{port}");

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let ticket_resp: serde_json::Value = client
        .get(format!("{base}/api/ws-ticket"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ticket = ticket_resp["ticket"].as_str().unwrap();

    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let (mut ws, _) =
        tokio_tungstenite::client_async(format!("{ws_base}/api/ws?ticket={ticket}"), stream)
            .await
            .expect("WS connect with ticket");

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Ping).unwrap().into(),
    ))
    .await
    .unwrap();

    loop {
        let msg = tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if matches!(
            serde_json::from_str::<ServerMessage>(msg.to_text().unwrap()).unwrap(),
            ServerMessage::Pong
        ) {
            break;
        }
    }
}

#[tokio::test]
async fn websocket_serializes_harness_error_events() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": fixtures::persist_primary_thread(&state.store, project_id.parse().unwrap(), ThreadId::new(), "th_test", fake_native_model()).await}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let tid: ThreadId = resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    loop {
        let msg = tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if matches!(
            serde_json::from_str::<ServerMessage>(msg.to_text().unwrap()).unwrap(),
            ServerMessage::ThreadState(_)
        ) {
            break;
        }
    }

    state
        .hub
        .publish(
            tid,
            Outbound::Transcript {
                event: Box::new(AgentEvent::Error {
                    thread: tid,
                    turn: None,
                    error: HarnessError::Protocol("bad frame".into()),
                }),
                user_input: None,
                command_output: None,
                input_id: None,
                sequence: None,
            },
        )
        .await;

    // Skip the snapshot messages sent on subscribe and wait for the broadcast Error event.
    loop {
        let msg = tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match serde_json::from_str::<ServerMessage>(msg.to_text().unwrap()).unwrap() {
            ServerMessage::Event { agent_event, .. } => match *agent_event {
                WireAgentEvent::Error { error, .. } => {
                    assert_eq!(error.code, "harness_protocol_error");
                    assert_eq!(error.message, "protocol error: bad frame");
                    break;
                }
                other => panic!("expected error event, got {other:?}"),
            },
            // The rest of the bootstrap is still being sent when the event is published, so
            // any of it may arrive before the event.
            ServerMessage::HistoryDelta { .. }
            | ServerMessage::LiveTurnSnapshot(_)
            | ServerMessage::BootstrapComplete { .. }
            | ServerMessage::RunningTasks { .. } => continue,
            other => panic!("expected event, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn subscribe_reopens_persisted_thread() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();

    let tid = ThreadId::new();
    let now = chrono::Utc::now();
    state
        .store
        .save_thread(
            pid,
            &giskard_persist::store::ThreadFile {
                revision: 0,
                version: 1,
                id: tid,
                project_id: pid,
                title: "Saved thread".into(),
                harness_thread_id: "th_test".into(),
                harness: "codex".into(),
                parent_thread_id: None,
                spawned_by_turn_id: None,
                kind: giskard_core::ThreadKind::Primary,
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(model.clone()),
                context_window: 128_000,
                model_context_windows: HashMap::from([(
                    "openai".into(),
                    HashMap::from([("gpt-5.5".into(), 258_400)]),
                )]),
                permission_preset: PermissionPreset::AskFirst,
                model_efforts: Default::default(),
                tokens: Default::default(),
                created_at: now,
                updated_at: now,
                archived: false,
                git_workspace: None,
            },
        )
        .await
        .unwrap();
    assert!(state.registry.loaded_thread_binding(tid).await.is_none());

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let mut got_thread_state = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(2), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&t).unwrap();
                if let ServerMessage::ThreadState(state) = server_msg {
                    assert_eq!(state.metadata.thread_id, tid);
                    assert_eq!(state.metadata.context_window, 258_400);
                    got_thread_state = true;
                    break;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }

    assert!(got_thread_state, "subscribe should return ThreadState");
    let persisted = state.store.load_thread(pid, tid).await.unwrap().unwrap();
    assert_eq!(persisted.context_window, 258_400);
    assert_eq!(
        state
            .registry
            .loaded_thread_binding(tid)
            .await
            .map(|binding| binding.project_id()),
        Some(pid)
    );
}

#[tokio::test]
async fn persisted_thread_can_be_reopened_before_ws_send() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();
    let cookie = server.cookie.clone();

    let model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();

    let tid = ThreadId::new();
    let now = chrono::Utc::now();
    state
        .store
        .save_thread(
            pid,
            &giskard_persist::store::ThreadFile {
                revision: 0,
                version: 1,
                id: tid,
                project_id: pid,
                title: "Saved thread".into(),
                harness_thread_id: "th_test".into(),
                harness: "codex".into(),
                parent_thread_id: None,
                spawned_by_turn_id: None,
                kind: giskard_core::ThreadKind::Primary,
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(model.clone()),
                context_window: 128_000,
                model_context_windows: Default::default(),
                permission_preset: PermissionPreset::AskFirst,
                model_efforts: Default::default(),
                tokens: Default::default(),
                created_at: now,
                updated_at: now,
                archived: false,
                git_workspace: None,
            },
        )
        .await
        .unwrap();
    assert!(state.registry.loaded_thread_binding(tid).await.is_none());

    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["thread_id"].as_str().unwrap(), tid.to_string());
    assert_eq!(
        state
            .registry
            .loaded_thread_binding(tid)
            .await
            .map(|binding| binding.project_id()),
        Some(pid)
    );

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: tid,
            text: "Hello".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let mut saw_completed = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&t).unwrap();
                if let ServerMessage::Event { agent_event, .. } = server_msg
                    && matches!(*agent_event, WireAgentEvent::TurnCompleted { .. })
                {
                    saw_completed = true;
                    break;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }

    assert!(saw_completed, "reopened persisted thread should run a turn");
}

#[tokio::test]
async fn replayed_persisted_turn_events_are_not_duplicated() {
    let tid = ThreadId::new();
    let old_turn = TurnId::new();
    let new_turn = TurnId::new();
    let fixture = duplicate_history_fixture(tid, old_turn, new_turn);
    let server = start_server_with_fixture_and_extra_config_on_available_port(fixture, "").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();

    let now = chrono::Utc::now();
    state
        .store
        .save_thread(
            pid,
            &giskard_persist::store::ThreadFile {
                revision: 0,
                version: 1,
                id: tid,
                project_id: pid,
                title: "Saved thread".into(),
                harness_thread_id: "th_dupe".into(),
                harness: "codex".into(),
                parent_thread_id: None,
                spawned_by_turn_id: None,
                kind: giskard_core::ThreadKind::Primary,
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(model.clone()),
                context_window: 128_000,
                model_context_windows: Default::default(),
                permission_preset: PermissionPreset::AskFirst,
                model_efforts: Default::default(),
                tokens: Default::default(),
                created_at: now,
                updated_at: now,
                archived: false,
                git_workspace: None,
            },
        )
        .await
        .unwrap();
    // The persisted turn lives in the authoritative JSONL history (H1), not the metadata file.
    state
        .store
        .append_turn(
            pid,
            tid,
            &giskard_core::turn::Turn {
                id: old_turn,
                user_input: giskard_core::user_input::UserInput::text("old input"),
                items: vec![
                    Item {
                        id: ItemId::new(),
                        harness_item_id: "old_user".into(),
                        payload: ItemPayload::UserMessage {
                            text: "old input".into(),
                            input_id: None,
                            failure: None,
                        },
                        created_at: now,
                    },
                    Item {
                        id: ItemId::new(),
                        harness_item_id: "old_agent".into(),
                        payload: ItemPayload::AgentMessage {
                            text: "old answer".into(),
                        },
                        created_at: now,
                    },
                ],
                model: giskard_core::turn::TurnModel::Known(model.clone()),
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
                usage: TokenUsage::new(10, 10),
                diffs: vec![],
                started_at: now,
                completed_at: Some(now),
                skipped_records: 0,
            },
        )
        .await
        .unwrap();

    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: tid,
            text: "new input".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let mut seen_old = false;
    let mut seen_new_answer = false;
    let mut seen_new_completion = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && !seen_new_completion {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&t).unwrap();
                if let ServerMessage::Event { agent_event, .. } = server_msg {
                    match *agent_event {
                        WireAgentEvent::ItemCompleted { item, .. } => match item.payload {
                            giskard_proto::WireItemPayload::AgentMessage { text }
                            | giskard_proto::WireItemPayload::UserMessage { text, .. } => {
                                if text.starts_with("old ") {
                                    seen_old = true;
                                }
                                if text == "new answer" {
                                    seen_new_answer = true;
                                }
                            }
                            _ => {}
                        },
                        WireAgentEvent::TurnCompleted { turn, .. } if turn == new_turn => {
                            seen_new_completion = true;
                        }
                        _ => {}
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }

    assert!(
        !seen_old,
        "persisted replay items should not be rebroadcast"
    );
    assert!(seen_new_answer, "new turn should still be streamed");
    assert!(seen_new_completion, "new turn should complete");

    let saved = state.store.load_all_turns(pid, tid).await.unwrap();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].id, old_turn);
    assert_eq!(saved[1].id, new_turn);
    let old_item_count = saved
        .iter()
        .flat_map(|turn| &turn.items)
        .filter(|item| item.harness_item_id.starts_with("old_"))
        .count();
    assert_eq!(old_item_count, 2);
}

/// A turn that fails without producing agent output must still be persisted as a `Failed` turn
/// carrying the user's input and the real error message, so history explains why the message got
/// no response (rather than the error only flashing by as a transient toast).
#[tokio::test]
async fn replayed_persisted_turns_keep_reused_item_ids_separate() {
    let tid = ThreadId::new();
    let old_turn = TurnId::new();
    let new_turn = TurnId::new();
    let shared_item_id = ItemId::new();
    let fixture = reused_item_id_across_turns_fixture(tid, old_turn, new_turn, shared_item_id);
    let server = start_server_with_fixture_and_extra_config_on_available_port(fixture, "").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();

    let now = chrono::Utc::now();
    state
        .store
        .save_thread(
            pid,
            &giskard_persist::store::ThreadFile {
                revision: 0,
                version: 1,
                id: tid,
                project_id: pid,
                title: "Saved thread".into(),
                harness_thread_id: "th_reuse".into(),
                harness: "codex".into(),
                parent_thread_id: None,
                spawned_by_turn_id: None,
                kind: giskard_core::ThreadKind::Primary,
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(model.clone()),
                context_window: 128_000,
                model_context_windows: Default::default(),
                permission_preset: PermissionPreset::AskFirst,
                model_efforts: Default::default(),
                tokens: Default::default(),
                created_at: now,
                updated_at: now,
                archived: false,
                git_workspace: None,
            },
        )
        .await
        .unwrap();

    // Persist the first turn up-front so the replayed old-turn events are marked as seen
    // and the forwarder does not exit early after handling them.
    state
        .store
        .append_turn(
            pid,
            tid,
            &giskard_core::turn::Turn {
                id: old_turn,
                user_input: UserInput::text("old input"),
                items: vec![Item {
                    id: shared_item_id,
                    harness_item_id: "shared_agent".into(),
                    payload: ItemPayload::AgentMessage {
                        text: "old answer".into(),
                    },
                    created_at: now,
                }],
                model: giskard_core::turn::TurnModel::Known(model.clone()),
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
                usage: TokenUsage::new(10, 10),
                diffs: vec![],
                started_at: now,
                completed_at: Some(now),
                skipped_records: 0,
            },
        )
        .await
        .unwrap();

    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: tid,
            text: "new input".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    // Wait until the replayed new turn completes.
    let mut saw_new_turn_complete = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline && !saw_new_turn_complete {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                let server_msg: ServerMessage = serde_json::from_str(&t).unwrap();
                if let ServerMessage::Event { agent_event, .. } = server_msg
                    && let WireAgentEvent::TurnCompleted { turn, .. } = *agent_event
                    && turn == new_turn
                {
                    saw_new_turn_complete = true;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }
    assert!(saw_new_turn_complete, "new replayed turn should complete");

    let saved = state.store.load_all_turns(pid, tid).await.unwrap();
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].id, old_turn);
    assert_eq!(saved[1].id, new_turn);
    assert_eq!(saved[0].items.len(), 1);
    assert_eq!(saved[1].items.len(), 1);
    assert_eq!(
        saved[0].items[0].id, saved[1].items[0].id,
        "fixture deliberately reuses item id"
    );
    assert!(
        matches!(
            &saved[0].items[0].payload,
            ItemPayload::AgentMessage { text } if text == "old answer"
        ),
        "old turn keeps its own payload"
    );
    assert!(
        matches!(
            &saved[1].items[0].payload,
            ItemPayload::AgentMessage { text } if text == "new answer"
        ),
        "new turn keeps its own payload"
    );
}

#[tokio::test]
async fn failed_turn_is_persisted_with_error_message() {
    let tid = ThreadId::new();
    let turn = TurnId::new();
    let fixture = failed_turn_fixture(tid, turn);
    let server = start_server_with_fixture_and_extra_config_on_available_port(fixture, "").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();

    fixtures::persist_primary_thread(&state.store, pid, tid, "th_fail", fake_native_model()).await;
    // Open the persisted thread to trigger the replay fixture.
    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let thread_id = resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(thread_id, tid.to_string());

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: tid,
            text: "please summarize the repo".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    // Drive the WS until the failed turn completes, asserting the error surfaces live too.
    let mut saw_error = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                if let ServerMessage::Event { agent_event, .. } =
                    serde_json::from_str::<ServerMessage>(&t).unwrap()
                {
                    match *agent_event {
                        WireAgentEvent::Error { error, .. } => {
                            assert!(error.message.contains("usageLimitExceeded"));
                            saw_error = true;
                        }
                        WireAgentEvent::TurnCompleted { .. } => break,
                        _ => {}
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }
    assert!(saw_error, "the error event should reach the client live");

    // The failed attempt is persisted: one turn, Failed, with the real message and the user input.
    let saved = state.store.load_all_turns(pid, tid).await.unwrap();
    assert_eq!(saved.len(), 1, "the failed turn should be persisted once");
    let failed = &saved[0];
    assert_eq!(failed.status.kind, TurnStatusKind::Failed);
    assert_eq!(
        failed.status.message.as_deref(),
        Some("usageLimitExceeded: Quota exceeded. Check your plan and billing details.")
    );
    assert_eq!(
        failed.user_input.as_text(),
        Some("please summarize the repo")
    );
    assert!(
        failed.items.is_empty(),
        "a turn that failed before output has no items"
    );
}

/// A non-fatal advisory reaches the client as a `Notice` event (not an `Error`) and the turn still
/// completes normally.
#[tokio::test]
async fn notice_event_is_delivered_to_client() {
    let tid = ThreadId::new();
    let turn = TurnId::new();
    let fixture = notice_fixture(tid, turn);
    let server = start_server_with_fixture_and_extra_config_on_available_port(fixture, "").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();
    let cookie = server.cookie.clone();

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "p",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();
    fixtures::persist_primary_thread(&state.store, pid, tid, "th_notice", fake_native_model())
        .await;

    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;

    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::Subscribe {
            thread_id: tid,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: tid,
            text: "hi".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let mut saw_notice = false;
    let mut saw_error = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                if let ServerMessage::Event { agent_event, .. } =
                    serde_json::from_str::<ServerMessage>(&t).unwrap()
                {
                    match *agent_event {
                        WireAgentEvent::Notice { message, .. } => {
                            assert!(message.contains("Model metadata"));
                            saw_notice = true;
                        }
                        WireAgentEvent::Error { .. } => saw_error = true,
                        WireAgentEvent::TurnCompleted { .. } => break,
                        _ => {}
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }
    assert!(saw_notice, "a notice event should reach the client");
    assert!(!saw_error, "a warning must not surface as an error");
}

#[tokio::test]
async fn open_thread_normalizes_stale_provider_from_configured_model() {
    let extra_config = r#"
[providers.proxy]

  [[providers.proxy.models]]
  id = "gpt-5.5"
  display_name = "GPT-5.5"
  context_window = 262144
  supports_reasoning_effort = true
"#;
    let server = start_server_with_extra_config_on_available_port(extra_config).await;
    let state = &server.state;
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_id = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let pid: ProjectId = project_id.parse().unwrap();

    let tid = ThreadId::new();
    let now = chrono::Utc::now();
    state
        .store
        .save_thread(
            pid,
            &giskard_persist::store::ThreadFile {
                revision: 0,
                version: 1,
                id: tid,
                project_id: pid,
                title: "Saved thread".into(),
                harness_thread_id: "th_test".into(),
                harness: "codex".into(),
                parent_thread_id: None,
                spawned_by_turn_id: None,
                kind: giskard_core::ThreadKind::Primary,
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(ModelRef {
                    provider: "openai".into(),
                    model: "gpt-5.5".into(),
                    reasoning_effort: None,
                }),
                context_window: 128_000,
                model_context_windows: Default::default(),
                permission_preset: PermissionPreset::AskFirst,
                model_efforts: Default::default(),
                tokens: Default::default(),
                created_at: now,
                updated_at: now,
                archived: false,
                git_workspace: None,
            },
        )
        .await
        .unwrap();

    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let saved_thread = state.store.load_thread(pid, tid).await.unwrap().unwrap();
    assert_eq!(
        saved_thread.current_model.as_known().unwrap().provider,
        "proxy"
    );
    assert_eq!(saved_thread.context_window, 262_144);

    state
        .store
        .update_thread(pid, tid, |thread| thread.context_window = 64_000)
        .await
        .unwrap();
    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let saved_thread = state.store.load_thread(pid, tid).await.unwrap().unwrap();
    assert_eq!(
        saved_thread.context_window, 262_144,
        "opening an unchanged model should repair stale descriptor metadata"
    );
}

#[tokio::test]
async fn open_thread_normalization_reuses_live_handle() {
    let extra_config = r#"
[providers.proxy]

  [[providers.proxy.models]]
  id = "gpt-5.5"
  display_name = "GPT-5.5"
  context_window = 262144
  supports_reasoning_effort = true
"#;
    let harness = FakeHarness::new(CountingScript::default());
    let server = start_custom_server_with_extra_config_on_available_port(
        fake::factory(harness.clone()),
        extra_config,
    )
    .await;
    let state = &server.state;
    let base = server.base.clone();
    let client = server.client.clone();
    let cookie = auth::login(&client, &base).await;

    let stale_model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };
    let pid = ProjectId::new();
    state
        .store
        .create_project(pid, "test-project", "/tmp/test", "codex")
        .await
        .unwrap();
    let tid = ThreadId::new();
    let now = chrono::Utc::now();
    state
        .store
        .save_thread(
            pid,
            &giskard_persist::store::ThreadFile {
                revision: 0,
                version: 1,
                id: tid,
                project_id: pid,
                title: "Live stale thread".into(),
                harness_thread_id: "th_live".into(),
                harness: "codex".into(),
                parent_thread_id: None,
                spawned_by_turn_id: None,
                kind: giskard_core::ThreadKind::Primary,
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                current_model: giskard_core::turn::TurnModel::Known(stale_model.clone()),
                context_window: 128_000,
                model_context_windows: Default::default(),
                permission_preset: PermissionPreset::AskFirst,
                model_efforts: Default::default(),
                tokens: Default::default(),
                created_at: now,
                updated_at: now,
                archived: false,
                git_workspace: None,
            },
        )
        .await
        .unwrap();

    let project_config = state.store.load_project(pid).await.unwrap().unwrap();
    state
        .registry
        .open_thread(
            &project_config,
            "codex",
            "/tmp/test",
            tid,
            Some("th_live".into()),
            stale_model,
        )
        .await
        .unwrap();
    assert_eq!(open_calls(&harness.core), 1);

    let resp = client
        .post(format!("{base}/api/projects/{pid}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.json::<serde_json::Value>().await.unwrap();
    assert_eq!(body["harness_thread_id"], "th_live");
    assert_eq!(
        open_calls(&harness.core),
        1,
        "HTTP reopen must reuse the live registry handle"
    );

    let saved_thread = state.store.load_thread(pid, tid).await.unwrap().unwrap();
    assert_eq!(
        saved_thread.current_model.as_known().unwrap().provider,
        "proxy"
    );
    assert_eq!(saved_thread.context_window, 262_144);
}

#[tokio::test]
async fn concurrent_cold_opens_install_one_native_owner() {
    let harness = FakeHarness::new(CountingScript::default());
    let server =
        start_custom_server_with_extra_config_on_available_port(fake::factory(harness.clone()), "")
            .await;
    let state = &server.state;
    let project_id = ProjectId::new();
    state
        .store
        .create_project(project_id, "test-project", "/tmp/test", "codex")
        .await
        .unwrap();
    let config = state.store.load_project(project_id).await.unwrap().unwrap();
    let thread_id = ThreadId::new();
    let model = fake_native_model();

    let first = state.registry.open_thread(
        &config,
        "codex",
        "/tmp/test",
        thread_id,
        Some("native-thread".into()),
        model.clone(),
    );
    let second = state.registry.open_thread(
        &config,
        "codex",
        "/tmp/test",
        thread_id,
        Some("native-thread".into()),
        model,
    );
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap().handle().harness_thread_id, "native-thread");
    assert_eq!(second.unwrap().handle().harness_thread_id, "native-thread");
    assert_eq!(
        open_calls(&harness.core),
        1,
        "the cold-open lock must cover the native open, not only owner publication"
    );
}

#[tokio::test]
async fn concurrent_subagent_cold_opens_install_one_native_owner() {
    let harness = FakeHarness::new(CountingScript::default());
    let server =
        start_custom_server_with_extra_config_on_available_port(fake::factory(harness.clone()), "")
            .await;
    let state = &server.state;
    let project_id = ProjectId::new();
    state
        .store
        .create_project(project_id, "test-project", "/tmp/test", "codex")
        .await
        .unwrap();
    let config = state.store.load_project(project_id).await.unwrap().unwrap();
    let parent_id = ThreadId::new();
    let thread_id = ThreadId::new();
    let now = chrono::Utc::now();
    let base_thread =
        |id, native: &str, kind, parent_thread_id| giskard_persist::store::ThreadFile {
            revision: 0,
            version: giskard_persist::store::THREAD_METADATA_VERSION,
            id,
            project_id,
            title: native.into(),
            harness_thread_id: native.into(),
            harness: "codex".into(),
            parent_thread_id,
            spawned_by_turn_id: parent_thread_id.map(|_| TurnId::new()),
            kind,
            mode: giskard_core::turn::TurnMode::Known(Mode::Build),
            current_model: giskard_core::turn::TurnModel::Unknown,
            context_window: 0,
            model_context_windows: HashMap::new(),
            permission_preset: PermissionPreset::AskFirst,
            model_efforts: Default::default(),
            tokens: Default::default(),
            created_at: now,
            updated_at: now,
            archived: false,
            git_workspace: None,
        };
    state
        .store
        .save_thread(
            project_id,
            &base_thread(
                parent_id,
                "native-parent",
                giskard_core::ThreadKind::Primary,
                None,
            ),
        )
        .await
        .unwrap();
    let child = base_thread(
        thread_id,
        "native-child",
        giskard_core::ThreadKind::Subagent,
        Some(parent_id),
    );
    state.store.save_thread(project_id, &child).await.unwrap();

    let first = state.registry.attach_subagent_thread(&config, &child);
    let second = state.registry.attach_subagent_thread(&config, &child);
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap().handle().harness_thread_id, "native-child");
    assert_eq!(second.unwrap().handle().harness_thread_id, "native-child");
    assert_eq!(open_calls(&harness.core), 0);
    assert_eq!(harness.script.new_claims.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn removed_resume_field_is_rejected_before_harness_io() {
    let harness = FakeHarness::new(CountingScript::default());
    let server =
        start_custom_server_with_extra_config_on_available_port(fake::factory(harness.clone()), "")
            .await;
    let base = server.base.clone();
    let client = server.client.clone();
    let cookie = auth::login(&client, &base).await;
    let pid = create_project_only(&client, &base, &cookie).await;

    let resp = client
        .post(format!("{base}/api/projects/{pid}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"resume": null}))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    let body = resp.text().await.unwrap();
    assert!(body.contains("resume"));
    assert_eq!(open_calls(&harness.core), 0);
}

#[tokio::test]
async fn start_thread_with_initial_message_uses_selected_provider_and_starts_turn() {
    let extra_config = r#"
[providers.openai]

  [[providers.openai.models]]
  id = "gpt-5.5"
  display_name = "GPT-5.5"
  context_window = 262144
  supports_reasoning_effort = true

[providers.proxy]

  [[providers.proxy.models]]
  id = "glm-5.2-workers-ai"
  display_name = "GLM Workers"
  context_window = 131072
  supports_reasoning_effort = false
"#;
    let harness = FakeHarness::new(CountingScript::default());
    let server = start_custom_server_with_extra_config_on_available_port(
        fake::factory(harness.clone()),
        extra_config,
    )
    .await;
    let state = &server.state;
    let base = server.base.clone();
    let client = server.client.clone();
    let cookie = auth::login(&client, &base).await;
    let pid = create_project_only(&client, &base, &cookie).await;

    let proxy_model = ModelRef {
        provider: "proxy".into(),
        model: "glm-5.2-workers-ai".into(),
        reasoning_effort: None,
    };
    let resp = client
        .post(format!("{base}/api/projects/{pid}/threads/start"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "text": "Hello",
            "model_ref": proxy_model,
            "mode": "plan",
            "permission_preset": "ask_first",
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body = resp.json::<serde_json::Value>().await.unwrap();
    let tid: ThreadId = body["thread_id"].as_str().unwrap().parse().unwrap();

    assert_eq!(open_calls(&harness.core), 1);
    assert_eq!(start_calls(&harness.core), 1);
    let opened = opened_models(&harness.core);
    let opened_first = &opened[0];
    assert_eq!(opened_first.provider, "proxy");
    assert_eq!(opened_first.model, "glm-5.2-workers-ai");
    let started_models = started_models(&harness.core);
    assert_eq!(started_models[0], Some(opened_first.clone()));
    assert_eq!(started_inputs(&harness.core), vec!["Hello".to_string()]);

    let saved_thread = state.store.load_thread(pid, tid).await.unwrap().unwrap();
    assert_eq!(
        saved_thread.current_model.as_known().unwrap().provider,
        "proxy"
    );
    assert_eq!(
        saved_thread.current_model.as_known().unwrap().model,
        "glm-5.2-workers-ai"
    );
    assert_eq!(saved_thread.mode.as_known().unwrap(), Mode::Plan);
    assert_eq!(saved_thread.permission_preset, PermissionPreset::AskFirst);
    assert_eq!(
        saved_thread.harness_thread_id,
        body["harness_thread_id"].as_str().unwrap()
    );
}

#[tokio::test]
async fn start_thread_turn_rejection_cleans_up_new_thread() {
    let harness = FakeHarness::new(CountingScript::default());
    harness
        .script
        .fail_start_with(HarnessError::Unsupported(
            "turns are not supported by this harness".into(),
        ))
        .await;
    let server =
        start_custom_server_with_extra_config_on_available_port(fake::factory(harness.clone()), "")
            .await;
    let state = &server.state;
    let base = server.base.clone();
    let client = server.client.clone();
    let cookie = auth::login(&client, &base).await;
    let pid = create_project_only(&client, &base, &cookie).await;

    let resp = client
        .post(format!("{base}/api/projects/{pid}/threads/start"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "text": "Hello",
            "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
            "mode": "build",
            "permission_preset": "ask_first",
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
    let body = resp.text().await.unwrap();
    assert!(body.contains("turns are not supported"));
    assert_eq!(open_calls(&harness.core), 1);
    assert_eq!(start_calls(&harness.core), 1);
    assert_eq!(delete_calls(&harness.core), 1);
    assert!(state.store.list_threads(pid).await.unwrap().is_empty());
}

#[tokio::test]
async fn select_model_rejects_provider_change_on_non_empty_thread() {
    let extra_config = r#"
[providers.openai]

  [[providers.openai.models]]
  id = "gpt-5.5"
  display_name = "GPT-5.5"
  context_window = 262144
  supports_reasoning_effort = true

[providers.proxy]

  [[providers.proxy.models]]
  id = "glm-5.2-workers-ai"
  display_name = "GLM Workers"
  context_window = 131072
  supports_reasoning_effort = false
"#;
    let harness = FakeHarness::new(CountingScript::default());
    let server = start_custom_server_with_extra_config_on_available_port(
        fake::factory(harness.clone()),
        extra_config,
    )
    .await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = server.client.clone();
    let cookie = auth::login(&client, &base).await;
    let (pid, tid) = create_project_and_thread(state, &client, &base, &cookie).await;
    let now = chrono::Utc::now();
    let openai_model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };
    state
        .store
        .append_turn(
            pid,
            tid,
            &giskard_core::turn::Turn {
                id: TurnId::new(),
                user_input: UserInput::text("previous"),
                items: vec![],
                model: giskard_core::turn::TurnModel::Known(openai_model),
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
                usage: TokenUsage::default(),
                diffs: vec![],
                started_at: now,
                completed_at: Some(now),
                skipped_records: 0,
            },
        )
        .await
        .unwrap();

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    let proxy_model = ModelRef {
        provider: "proxy".into(),
        model: "glm-5.2-workers-ai".into(),
        reasoning_effort: None,
    };
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SelectModel {
            thread_id: tid,
            request_id: "select-model".into(),
            model_ref: proxy_model,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let error = wait_for_ws_error(&mut ws, "select_model", "thread_provider_locked").await;
    assert!(
        error
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("native provider: openai; selected provider: proxy")
    );
    assert_eq!(open_calls(&harness.core), 1);
    let saved_thread = state.store.load_thread(pid, tid).await.unwrap().unwrap();
    assert_eq!(
        saved_thread.current_model.as_known().unwrap().provider,
        "openai"
    );
}

#[tokio::test]
async fn send_input_rejects_persisted_provider_mismatch_on_non_empty_thread() {
    let extra_config = r#"
[providers.openai]

  [[providers.openai.models]]
  id = "gpt-5.5"
  display_name = "GPT-5.5"
  context_window = 262144
  supports_reasoning_effort = true

[providers.proxy]

  [[providers.proxy.models]]
  id = "glm-5.2-workers-ai"
  display_name = "GLM Workers"
  context_window = 131072
  supports_reasoning_effort = false
"#;
    let harness = FakeHarness::new(CountingScript::default());
    let server = start_custom_server_with_extra_config_on_available_port(
        fake::factory(harness.clone()),
        extra_config,
    )
    .await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();
    let client = server.client.clone();
    let cookie = auth::login(&client, &base).await;
    let (pid, tid) = create_project_and_thread(state, &client, &base, &cookie).await;
    let now = chrono::Utc::now();
    let openai_model = ModelRef {
        provider: "openai".into(),
        model: "gpt-5.5".into(),
        reasoning_effort: None,
    };
    state
        .store
        .append_turn(
            pid,
            tid,
            &giskard_core::turn::Turn {
                id: TurnId::new(),
                user_input: UserInput::text("previous"),
                items: vec![],
                model: giskard_core::turn::TurnModel::Known(openai_model),
                mode: giskard_core::turn::TurnMode::Known(Mode::Build),
                status: TurnStatus {
                    kind: TurnStatusKind::Completed,
                    message: None,
                },
                usage: TokenUsage::default(),
                diffs: vec![],
                started_at: now,
                completed_at: Some(now),
                skipped_records: 0,
            },
        )
        .await
        .unwrap();
    state
        .store
        .update_thread(pid, tid, |thread| {
            thread.current_model = giskard_core::turn::TurnModel::Known(ModelRef {
                provider: "proxy".into(),
                model: "glm-5.2-workers-ai".into(),
                reasoning_effort: None,
            });
        })
        .await
        .unwrap()
        .into_current()
        .unwrap();

    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie).await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&ClientMessage::SendInput {
            thread_id: tid,
            text: "Hello".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let error = wait_for_ws_error(&mut ws, "send_input", "thread_provider_locked").await;
    assert!(
        error
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("native provider: openai; selected provider: proxy")
    );
    assert_eq!(open_calls(&harness.core), 1);
}

#[tokio::test]
async fn login_project_thread_message() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let state = &server.state;
    let port = server.addr.port();
    let base = server.base.clone();

    let client = server.client.clone();

    // 1. Login
    let resp = client
        .post(format!("{base}/api/login"))
        .json(&serde_json::json!({"password": "testpass"}))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());

    // Extract session cookie before consuming the body
    let cookie_val = resp
        .headers()
        .get("set-cookie")
        .expect("login must set a session cookie")
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_string();

    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], true);

    // 2. Create project
    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie_val)
        .json(&serde_json::json!({
            "name": "test-project",
            "dir": "/tmp/test",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let project_resp: serde_json::Value = resp.json().await.unwrap();
    let project_id = project_resp["id"].as_str().unwrap().to_string();

    // 3. List projects
    let resp = client
        .get(format!("{base}/api/projects"))
        .header("cookie", &cookie_val)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let list: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(list["projects"].as_array().unwrap().len(), 1);

    let pid: ProjectId = project_id.parse().unwrap();
    let seeded_thread = fixtures::persist_primary_thread(
        &state.store,
        pid,
        ThreadId::new(),
        "th_test",
        fake_native_model(),
    )
    .await;
    // 4. Open the persisted thread to trigger the replay fixture.
    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie_val)
        .json(&serde_json::json!({"thread_id": seeded_thread}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let thread_resp: serde_json::Value = resp.json().await.unwrap();
    let thread_id = thread_resp["thread_id"].as_str().unwrap().to_string();

    // 5. WebSocket: subscribe + send input + receive events
    let mut ws = ws::connect(([127, 0, 0, 1], port).into(), &cookie_val).await;

    // Subscribe
    let subscribe = serde_json::to_string(&ClientMessage::Subscribe {
        thread_id: thread_id.parse().unwrap(),
        since: None,
    })
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        subscribe.into(),
    ))
    .await
    .unwrap();

    // Wait for ThreadState snapshot
    let mut got_thread_state = false;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !got_thread_state && tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(2), ws.next()).await {
            Ok(Some(Ok(msg))) => {
                if let tokio_tungstenite::tungstenite::Message::Text(t) = msg {
                    let server_msg: ServerMessage = serde_json::from_str(&t).unwrap();
                    if matches!(server_msg, ServerMessage::ThreadState(_)) {
                        got_thread_state = true;
                    }
                }
            }
            _ => break,
        }
    }
    assert!(got_thread_state, "should receive ThreadState");

    // Send input
    let send_input = serde_json::to_string(&ClientMessage::SendInput {
        thread_id: thread_id.parse().unwrap(),
        text: "Hello".into(),
        attachments: Vec::new(),
        request_id: "send".into(),
    })
    .unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        send_input.into(),
    ))
    .await
    .unwrap();

    // Collect events until TurnCompleted
    let mut events = Vec::new();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(msg))) => {
                if let tokio_tungstenite::tungstenite::Message::Text(t) = msg {
                    let server_msg: ServerMessage = serde_json::from_str(&t).unwrap();
                    if let ServerMessage::Event { agent_event, .. } = server_msg {
                        let is_done = matches!(*agent_event, WireAgentEvent::TurnCompleted { .. });
                        events.push(agent_event);
                        if is_done {
                            break;
                        }
                    }
                }
            }
            _ => break,
        }
    }

    assert!(!events.is_empty(), "should receive at least one event");
    assert!(
        events
            .iter()
            .any(|e| matches!(e.as_ref(), WireAgentEvent::TurnCompleted { .. })),
        "should receive TurnCompleted"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e.as_ref(), WireAgentEvent::ItemDelta { .. })),
        "should receive ItemDelta"
    );
}

#[tokio::test]
async fn auth_rejected_without_cookie() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let base = server.base.clone();

    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{base}/api/projects"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
}

#[tokio::test]
async fn login_rejected_wrong_password() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let base = server.base.clone();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{base}/api/login"))
        .json(&serde_json::json!({"password": "wrongpass"}))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["ok"], false);
}

/// The directory picker's "New folder" endpoint creates a directory under the given parent and
/// rejects path-segment escapes (`..`, separators).
#[tokio::test]
async fn browse_mkdir_creates_directory_and_rejects_escapes() {
    let server = start_server_with_extra_config_on_available_port("").await;
    let base = server.base.clone();

    let client = server.client.clone();

    let cookie = server.cookie.clone();

    let parent = tempfile::TempDir::new().unwrap();
    let parent_path = parent.path().to_string_lossy().to_string();

    // Happy path: a new folder is created and its path returned.
    let resp = client
        .post(format!("{base}/api/browse/mkdir"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"parent": parent_path, "name": "my-project"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let created = resp.json::<serde_json::Value>().await.unwrap()["path"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(created.ends_with("my-project"));
    assert!(parent.path().join("my-project").is_dir());

    // Escape attempts are rejected without touching the filesystem.
    for bad in ["../evil", "a/b", "..", "."] {
        let resp = client
            .post(format!("{base}/api/browse/mkdir"))
            .header("cookie", &cookie)
            .json(&serde_json::json!({"parent": parent_path, "name": bad}))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "name {bad:?} should be rejected");
    }
    assert!(!parent.path().parent().unwrap().join("evil").exists());
}

// ---- Background thread deletion ----

/// A harness whose thread delete waits at a gate, so a test can hold a cascade mid-way.
struct GatedDeleteScript {
    gate: Gate,
}

#[async_trait::async_trait]
impl Script for GatedDeleteScript {
    async fn delete_thread(
        &self,
        core: &FakeCore,
        thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        self.gate.pass().await;
        core.remove_log(thread.thread);
        Ok(())
    }
}

async fn start_gated_delete_server() -> (
    TestServer,
    Arc<FakeHarness<GatedDeleteScript>>,
    reqwest::Client,
    String,
) {
    let harness = FakeHarness::new(GatedDeleteScript { gate: Gate::held() });
    let server = start_custom_server_on_available_port(fake::factory(harness.clone())).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    (server, harness, client, cookie)
}

async fn deletion_progress(
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
    project_id: ProjectId,
    thread_id: ThreadId,
) -> reqwest::Response {
    client
        .get(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/deletion"
        ))
        .header("cookie", cookie)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn thread_delete_runs_in_the_background_and_fences_the_subtree_meanwhile() {
    let (server, harness, client, cookie) = start_gated_delete_server().await;
    let state = &server.state;
    let base = server.base.clone();
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let child = fixtures::persist_subagent_thread(
        &state.store,
        project_id,
        thread_id,
        ThreadId::new(),
        "native-child",
    )
    .await;
    let mut ws = ws::connect(server.addr, &cookie).await;

    let accepted = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 202);
    let body: serde_json::Value = accepted.json().await.unwrap();
    assert_eq!(body["thread_id"], serde_json::json!(thread_id));
    assert_eq!(body["total"], 2);
    // The cascade is parked on the first (leaf) native delete.
    harness.script.gate.wait_blocked().await;

    let running: ThreadDeletionProgress =
        deletion_progress(&client, &base, &cookie, project_id, thread_id)
            .await
            .json()
            .await
            .unwrap();
    assert_eq!(running.state, ThreadDeletionState::Running);
    assert_eq!((running.deleted, running.total), (0, 2));
    assert!(
        state
            .registry
            .loaded_thread_binding(thread_id)
            .await
            .is_none(),
        "the preflight retires the subtree before the cascade starts"
    );

    // The catalog carries the same record, so a tab that missed the messages shows the same bar.
    let listed: serde_json::Value = client
        .get(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let root_row = listed["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == serde_json::json!(thread_id))
        .expect("the root stays listed until the cascade reaches it");
    assert_eq!(root_row["deletion"]["state"], "running");
    assert_eq!(root_row["deletion"]["total"], 2);

    // Nothing may touch the subtree while it is being torn down.
    let reopen = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": thread_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(reopen.status(), 409);
    let rename = client
        .patch(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/title"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"title": "too late"}))
        .send()
        .await
        .unwrap();
    assert_eq!(rename.status(), 409);
    let archive = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/archive"
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"archived": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(archive.status(), 409);
    let again = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), 409);
    let remove_project = client
        .delete(format!("{base}/api/projects/{project_id}"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(remove_project.status(), 409);
    let dismiss_running = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/deletion"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(
        dismiss_running.status(),
        409,
        "a running deletion is cancelled, not dismissed"
    );
    ws::send(
        &mut ws,
        &ClientMessage::Subscribe {
            thread_id: child,
            since: None,
        },
    )
    .await;
    let refused = ws::expect_error_for(&mut ws, "subscribe", "thread_deleting").await;
    assert_eq!(refused.thread_id, Some(child));

    harness.script.gate.release();
    let done = ws::recv_until(&mut ws, |message| match message {
        ServerMessage::ThreadDeletionProgress(progress)
            if progress.thread_id == thread_id && progress.state == ThreadDeletionState::Done =>
        {
            Some(progress)
        }
        _ => None,
    })
    .await
    .expect("the cascade reports its completion over the WebSocket");
    assert_eq!((done.deleted, done.total), (2, 2));
    assert_eq!(
        deletion_progress(&client, &base, &cookie, project_id, thread_id)
            .await
            .status(),
        404,
        "a finished deletion leaves no record: the thread is gone"
    );
    assert!(
        state
            .store
            .list_threads(project_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        deleted_harness_thread_ids(&harness.core),
        vec!["native-child".to_string(), "th_test".to_string()],
        "leaf first"
    );
}

#[tokio::test]
async fn thread_delete_cancel_stops_between_threads_and_a_retry_finishes_the_job() {
    let (server, harness, client, cookie) = start_gated_delete_server().await;
    let state = &server.state;
    let base = server.base.clone();
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    for native in ["native-child-a", "native-child-b"] {
        fixtures::persist_subagent_thread(
            &state.store,
            project_id,
            thread_id,
            ThreadId::new(),
            native,
        )
        .await;
    }

    let accepted = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 202);
    harness.script.gate.wait_blocked().await;

    let cancel = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/deletion/cancel"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(cancel.status(), 204);
    harness.script.gate.release();

    let cancelled = wait_for_thread_deletion(&client, &base, &cookie, project_id, thread_id)
        .await
        .expect("a cancelled deletion keeps its record");
    assert_eq!(cancelled.state, ThreadDeletionState::Cancelled);
    assert_eq!(
        (cancelled.deleted, cancelled.total),
        (1, 3),
        "the thread in flight finishes; the cascade stops before the next one"
    );
    let remaining = state.store.list_threads(project_id).await.unwrap();
    assert_eq!(remaining.len(), 2);
    assert!(
        remaining.contains(&thread_id),
        "the root is never deleted before its children"
    );
    // The record stays for the list to show, until it is dismissed.
    let listed: serde_json::Value = client
        .get(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let root_row = listed["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == serde_json::json!(thread_id))
        .unwrap();
    assert_eq!(root_row["deletion"]["state"], "cancelled");
    // A cancel landing after the cascade stopped must not erase why it stopped.
    let late_cancel = client
        .post(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/deletion/cancel"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(late_cancel.status(), 409);
    assert_eq!(
        deletion_progress(&client, &base, &cookie, project_id, thread_id)
            .await
            .status(),
        200,
        "the record survives a late cancel"
    );
    let dismiss = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}/deletion"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(dismiss.status(), 204);
    assert_eq!(
        deletion_progress(&client, &base, &cookie, project_id, thread_id)
            .await
            .status(),
        404
    );

    // Retrying deletes what is left.
    assert_eq!(
        server.delete_thread_and_wait(project_id, thread_id).await,
        None
    );
    assert!(
        state
            .store
            .list_threads(project_id)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn thread_delete_step_timeout_fails_the_cascade_and_releases_the_project() {
    let (server, harness, client, cookie) = start_gated_delete_server().await;
    let state = &server.state;
    let base = server.base.clone();
    state
        .thread_deletions
        .set_step_timeout(std::time::Duration::from_millis(100));
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;

    let accepted = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 202);

    let failed = wait_for_thread_deletion(&client, &base, &cookie, project_id, thread_id)
        .await
        .expect("a stuck step must fail the deletion rather than hold it open");
    assert_eq!(failed.state, ThreadDeletionState::Failed);
    assert_eq!((failed.deleted, failed.total), (0, 1));
    let message = failed.error.clone().unwrap_or_default();
    assert!(
        message.contains("stuck on thread") && message.contains(&thread_id.to_string()),
        "the failure names the thread it stuck on: {message}"
    );
    assert!(
        state
            .store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .is_some(),
        "the thread is kept so the deletion can be retried"
    );

    // The lifecycle lock went with the failed cascade: a retry is accepted immediately rather
    // than timing out behind it, and with the harness unblocked it finishes.
    harness.script.gate.release();
    assert_eq!(
        server.delete_thread_and_wait(project_id, thread_id).await,
        None
    );
    assert!(
        state
            .store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn thread_delete_batches_catalog_invalidations_across_the_cascade() {
    let (server, harness, client, cookie) = start_gated_delete_server().await;
    harness.script.gate.release();
    let state = &server.state;
    let base = server.base.clone();
    let (project_id, thread_id) = create_project_and_thread(state, &client, &base, &cookie).await;
    let children = 10;
    for n in 0..children {
        fixtures::persist_subagent_thread(
            &state.store,
            project_id,
            thread_id,
            ThreadId::new(),
            format!("native-child-{n}"),
        )
        .await;
    }
    let mut ws = ws::connect(server.addr, &cookie).await;

    let accepted = client
        .delete(format!(
            "{base}/api/projects/{project_id}/threads/{thread_id}"
        ))
        .header("cookie", &cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 202);

    // Count catalog invalidations until the cascade reports done, then for a short grace period
    // so the final one after `finish` is counted too.
    let mut invalidations = 0usize;
    let done = ws::recv_until(&mut ws, |message| match message {
        ServerMessage::ThreadCatalogChanged => {
            invalidations += 1;
            None
        }
        ServerMessage::ThreadDeletionProgress(progress)
            if progress.thread_id == thread_id && progress.state == ThreadDeletionState::Done =>
        {
            Some(progress)
        }
        _ => None,
    })
    .await
    .expect("the cascade reports completion");
    assert_eq!(done.total, children + 1);
    let grace = tokio::time::Instant::now() + tokio::time::Duration::from_millis(300);
    while tokio::time::Instant::now() < grace {
        let remaining = grace - tokio::time::Instant::now();
        match tokio::time::timeout(remaining, ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => {
                if let Ok(ServerMessage::ThreadCatalogChanged) =
                    serde_json::from_str::<ServerMessage>(&text)
                {
                    invalidations += 1;
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }
    // The invariant is "not one per thread": the cascade invalidates on a count or time
    // threshold plus once when it stops, so however long the fake harness takes, the count stays
    // below the number of threads deleted.
    assert!(
        invalidations < children + 1,
        "a {}-thread cascade must not invalidate the catalog per thread; saw {invalidations}",
        children + 1
    );
    assert!(
        state
            .store
            .list_threads(project_id)
            .await
            .unwrap()
            .is_empty()
    );
}
