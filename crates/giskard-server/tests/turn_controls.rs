//! Per-turn control integration tests: modes, model selection, permission preset, and plan dump.

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use giskard_core::approval::{ApprovalDecision, ApprovalKind, ApprovalMetadata, ApprovalRequest};
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ApprovalId, ItemId, ProjectId, ThreadId, TurnId};
use giskard_core::item::{Item, ItemKind, ItemPayload, ItemStart};
use giskard_core::model::ModelRef;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Mode, TurnStatus, TurnStatusKind};
use giskard_harness_replay::ReplayFixture;
use giskard_proto::{
    ClientMessage, ErrorSeverity, ServerMessage, WireAgentEvent, WireApprovalMetadata,
};
use giskard_server::AppState;
use giskard_testenv::{TestServer, factory, fixtures, ws};

/// Fixture: an agent plan message + a command-execution approval + turn completion.
fn make_fixture() -> ReplayFixture {
    let thread = ThreadId::new();
    let turn = TurnId::new();
    let item = ItemId::new();
    let now = Utc::now();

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
                id: item,
                harness_item_id: "it_1".into(),
                kind: ItemKind::AgentMessage,
                command: None,
                tool: None,
            },
        },
        AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item,
                harness_item_id: "it_1".into(),
                payload: ItemPayload::AgentMessage {
                    text: "## Plan\n1. Read auth.rs\n2. Refactor token refresh".into(),
                },
                created_at: now,
            },
        },
        AgentEvent::ApprovalRequested {
            thread,
            turn,
            request: ApprovalRequest {
                id: ApprovalId("ap_1".into()),
                kind: ApprovalKind::CommandExecution {
                    command: "cargo test".into(),
                    cwd: "/tmp".into(),
                },
                reason: None,
                metadata: vec![
                    ApprovalMetadata::Text {
                        label: "Environment".into(),
                        value: "env_1".into(),
                    },
                    ApprovalMetadata::Host {
                        label: "Network host".into(),
                        host: "api.example.com".into(),
                        protocol: Some("https".into()),
                        port: Some(443),
                        target: Some("https://api.example.com/v1".into()),
                    },
                    ApprovalMetadata::Path {
                        label: "Read path".into(),
                        path: "/tmp/src/lib.rs".into(),
                        source_link: true,
                    },
                    ApprovalMetadata::Path {
                        label: "Grant root".into(),
                        path: "/tmp".into(),
                        source_link: false,
                    },
                ],
                available: vec![ApprovalDecision::Accept, ApprovalDecision::Decline],
            },
        },
        AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::new(1200, 340),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        },
    ])
}

async fn start_server() -> TestServer {
    TestServer::builder(factory::fixture(make_fixture()))
        .config(
            r#"[plan]
default_dir = "docs"
filename_template = "plan-{slug}-{ts}.md"

[providers.cloudflare-litellm]
model_listing = false
  [[providers.cloudflare-litellm.models]]
  id = "@cf/z-ai/glm-4.7"
  display_name = "GLM-4.7"
  context_window = 131072
  supports_reasoning_effort = false
"#,
        )
        .start()
        .await
}

#[tokio::test]
async fn modes_models_approvals_and_plan_dump() {
    let server = start_server().await;
    let state = &server.state;
    let port = server.addr.port();
    let base = format!("http://127.0.0.1:{port}");

    // A writable project directory (workspace root) so the plan dump can be written.
    let proj_dir = tempfile::TempDir::new().unwrap();
    let proj_dir_path = proj_dir.path().to_string_lossy().to_string();

    let client = &server.client;
    let cookie = server.cookie.clone();

    // Create project pointing at the writable dir.
    let resp = client
        .post(format!("{base}/api/projects"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "name": "proj",
            "dir": proj_dir_path,
        }))
        .send()
        .await
        .unwrap();
    let project_id: String = resp.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let pid: ProjectId = project_id.parse().unwrap();
    let tid = fixtures::persist_primary_thread(
        &state.store,
        pid,
        ThreadId::new(),
        "th_test",
        ModelRef {
            provider: "cloudflare-litellm".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        },
    )
    .await;

    // Open thread.
    let resp = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": tid}))
        .send()
        .await
        .unwrap();
    let thread_id: String = resp.json::<serde_json::Value>().await.unwrap()["thread_id"]
        .as_str()
        .unwrap()
        .to_string();

    let returned_tid: ThreadId = thread_id.parse().unwrap();
    assert_eq!(returned_tid, tid);

    let mut ws = server.ws().await;

    ws.send(ws::text(&ClientMessage::Subscribe {
        thread_id: tid,
        since: None,
    }))
    .await
    .unwrap();

    // --- SwitchMode -> Plan (persisted) ---
    ws.send(ws::text(&ClientMessage::SwitchMode {
        thread_id: tid,
        request_id: "switch-mode".into(),
        mode: Mode::Plan,
    }))
    .await
    .unwrap();
    let tf = poll_thread(state, pid, tid, |tf| {
        tf.mode == giskard_core::turn::TurnMode::Known(Mode::Plan)
    })
    .await;
    assert_eq!(
        tf.mode,
        giskard_core::turn::TurnMode::Known(Mode::Plan),
        "mode switch should persist"
    );

    // --- SelectModel -> glm (context window loaded from the configured descriptor) ---
    ws.send(ws::text(&ClientMessage::SelectModel {
        thread_id: tid,
        request_id: "select-model".into(),
        model_ref: ModelRef {
            provider: "cloudflare-litellm".into(),
            model: "@cf/z-ai/glm-4.7".into(),
            reasoning_effort: None,
        },
    }))
    .await
    .unwrap();
    let tf = poll_thread(state, pid, tid, |tf| {
        tf.current_model
            .as_known()
            .is_some_and(|model| model.model == "@cf/z-ai/glm-4.7")
    })
    .await;
    assert_eq!(
        tf.context_window, 131_072,
        "context window should recompute"
    );

    // --- SendInput -> turn streams and is persisted ---
    ws.send(ws::text(&ClientMessage::SendInput {
        thread_id: tid,
        text: "make a plan".into(),
        attachments: Vec::new(),
        request_id: "send".into(),
    }))
    .await
    .unwrap();

    // Drain WS until TurnCompleted.
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(10);
    let mut saw_completed = false;
    let mut saw_approval_metadata = false;
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(tokio::time::Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(t)))) => {
                if let Ok(ServerMessage::Event { agent_event, .. }) = serde_json::from_str(&t) {
                    if let WireAgentEvent::ApprovalRequested { request, .. } = agent_event.as_ref()
                    {
                        assert!(request.metadata.iter().any(|metadata| {
                            matches!(
                                metadata,
                                WireApprovalMetadata::Text { label, value }
                                    if label == "Environment" && value == "env_1"
                            )
                        }));
                        assert!(request.metadata.iter().any(|metadata| {
                            matches!(
                                metadata,
                                WireApprovalMetadata::Host {
                                    label,
                                    host,
                                    protocol,
                                    port,
                                    target,
                                } if label == "Network host"
                                    && host == "api.example.com"
                                    && protocol.as_deref() == Some("https")
                                    && *port == Some(443)
                                    && target.as_deref() == Some("https://api.example.com/v1")
                            )
                        }));
                        assert!(request.metadata.iter().any(|metadata| {
                            matches!(
                                metadata,
                                WireApprovalMetadata::Path {
                                    label,
                                    path,
                                    source_link,
                                } if label == "Read path"
                                    && path == "/tmp/src/lib.rs"
                                    && *source_link
                            )
                        }));
                        assert!(request.metadata.iter().any(|metadata| {
                            matches!(
                                metadata,
                                WireApprovalMetadata::Path {
                                    label,
                                    path,
                                    source_link,
                                } if label == "Grant root" && path == "/tmp" && !*source_link
                            )
                        }));
                        saw_approval_metadata = true;
                    }
                    if matches!(*agent_event, WireAgentEvent::TurnCompleted { .. }) {
                        saw_completed = true;
                        break;
                    }
                }
            }
            Ok(Some(Ok(_))) => {}
            _ => break,
        }
    }
    assert!(
        saw_approval_metadata,
        "browser protocol should include approval metadata"
    );
    assert!(saw_completed, "should observe TurnCompleted");

    // Turn persisted to the authoritative JSONL history (H1); tokens folded into metadata.
    let tf = poll_thread(state, pid, tid, |tf| tf.tokens.total.total == 1540).await;
    let turns = state.store.load_all_turns(pid, tid).await.unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(
        turns[0].mode,
        giskard_core::turn::TurnMode::Known(Mode::Plan)
    );
    assert!(!turns[0].items.is_empty());
    assert_eq!(
        tf.tokens.total.total, 1540,
        "usage folded into thread ledger"
    );
    // by_model nested under provider (C3).
    assert!(
        tf.tokens
            .by_model
            .get("cloudflare-litellm", "@cf/z-ai/glm-4.7")
            .is_some()
    );

    // --- Approval routing: the streamed approval was indexed; responding routes it (no error). ---
    let routed = state
        .registry
        .respond_approval(tid, ApprovalId("ap_1".into()), ApprovalDecision::Accept)
        .await;
    assert!(
        routed.is_ok(),
        "approval decision should route to the harness"
    );

    // --- Plan dump: writes the latest Plan-mode turn's agent text to markdown. ---
    ws.send(ws::text(&ClientMessage::SavePlan {
        thread_id: tid,
        path: "docs/plan.md".into(),
    }))
    .await
    .unwrap();

    let plan_path = proj_dir.path().join("docs/plan.md");
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !plan_path.exists() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }
    assert!(plan_path.exists(), "plan file should be written");
    let contents = tokio::fs::read_to_string(&plan_path).await.unwrap();
    assert!(
        contents.contains("Refactor token refresh"),
        "plan content written"
    );

    // Failed plan writes return a structured WS error through the normal handler path.
    ws.send(ws::text(&ClientMessage::SavePlan {
        thread_id: tid,
        path: "../escape.md".into(),
    }))
    .await
    .unwrap();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if tokio::time::Instant::now() >= deadline {
            panic!("save_plan failure did not produce a websocket error");
        }
        let text = match tokio::time::timeout(tokio::time::Duration::from_secs(1), ws.next()).await
        {
            Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) => text,
            Ok(_) | Err(_) => continue,
        };
        let server_msg: ServerMessage = serde_json::from_str(&text).unwrap();
        if let ServerMessage::Error { error } = server_msg {
            assert_eq!(error.code, "save_plan_failed");
            assert_eq!(error.severity, ErrorSeverity::Error);
            assert_eq!(error.thread_id, Some(tid));
            assert_eq!(error.action.as_deref(), Some("save_plan"));
            assert!(
                error.detail.unwrap_or_default().contains("workspace root"),
                "error should include the save failure detail"
            );
            break;
        }
    }
}

async fn poll_thread<F>(
    state: &AppState,
    pid: ProjectId,
    tid: ThreadId,
    pred: F,
) -> giskard_persist::store::ThreadFile
where
    F: Fn(&giskard_persist::store::ThreadFile) -> bool,
{
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if let Ok(Some(tf)) = state.store.load_thread(pid, tid).await
            && pred(&tf)
        {
            return tf;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("thread predicate not satisfied in time");
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }
}
