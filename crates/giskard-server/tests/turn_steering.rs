use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_util::{SinkExt, StreamExt};
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{InputId, ItemId, ProjectId, ThreadId, TurnId};
use giskard_core::item::{Item, ItemPayload, SteerFailure, SteerFailureReason};
use giskard_harness::{HarnessCapabilities, ThreadHandle};
use giskard_proto::{ClientMessage, RuntimeTurnState, ServerMessage, WireAgentEvent};
use giskard_server::AppState;
use giskard_testenv::fake::{
    self, Call, FakeCore, FakeHarness, Gate, Script, SteerCall, TurnCall, caps,
};
use giskard_testenv::{TestServer, auth, fixtures, ws};
use tracing_test::traced_test;

type TestWebSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct SteeringScript {
    start: Gate,
    steer: Gate,
    steer_error: tokio::sync::Mutex<Option<HarnessError>>,
    interrupted: AtomicBool,
    /// Accept steers without echoing them, as Codex does with a steer still queued when its
    /// turn ends.
    silent_steers: AtomicBool,
    /// Emit a call's events (for a prompt, `turn_started` and its echo) before waiting on its
    /// gate, so they are on their way while the harness has not answered, as a real adapter's
    /// can be.
    answers_late: bool,
}

impl SteeringScript {
    fn acknowledged() -> Self {
        Self {
            start: Gate::open(),
            steer: Gate::open(),
            steer_error: tokio::sync::Mutex::new(None),
            interrupted: AtomicBool::new(false),
            silent_steers: AtomicBool::new(false),
            answers_late: false,
        }
    }

    /// Events first, then hold each call open until released (`release_start`, `release_steer`).
    fn answering_late() -> Self {
        Self {
            start: Gate::held(),
            steer: Gate::held(),
            answers_late: true,
            ..Self::acknowledged()
        }
    }

    fn unacknowledged() -> Self {
        Self {
            start: Gate::held(),
            ..Self::acknowledged()
        }
    }

    fn release_start(&self) {
        self.start.release();
    }

    fn hold_steer(&self) {
        self.steer.hold();
    }

    fn release_steer(&self) {
        self.steer.release();
    }

    /// Answer `Ok` without a row: the row comes later, as the test sends it.
    fn accept_steers_silently(&self) {
        self.silent_steers.store(true, Ordering::SeqCst);
    }

    async fn fail_steer_with(&self, error: HarnessError) {
        *self.steer_error.lock().await = Some(error);
    }
}

#[async_trait::async_trait]
impl Script for SteeringScript {
    fn capabilities(&self) -> HarnessCapabilities {
        caps::STEERING
    }

    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        if !self.answers_late {
            self.start.pass().await;
        }
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        if self.answers_late {
            call.log.append(AgentEvent::ItemCompleted {
                thread: call.thread,
                turn: call.turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: format!("prompt_{}", call.turn),
                    payload: ItemPayload::UserMessage {
                        text: call.input.as_text().unwrap_or_default().to_owned(),
                        input_id: call.input.input_id(),
                        failure: None,
                    },
                    created_at: chrono::Utc::now(),
                },
            });
            self.start.pass().await;
        }
        Ok(())
    }

    async fn steer_turn(&self, _core: &FakeCore, call: &SteerCall) -> Result<(), HarnessError> {
        // Every steer ends with its outcome row, ahead of the answer (spec SO1–SO2).
        if let Some(error) = self.steer_error.lock().await.clone() {
            call.log.append(failed_row(
                call,
                SteerFailureReason::Refused,
                Some(error.to_string()),
            ));
            return Err(error);
        }
        if !self.answers_late {
            self.steer.pass().await;
        }
        if self.interrupted.load(Ordering::SeqCst) {
            call.log
                .append(failed_row(call, SteerFailureReason::Interrupted, None));
            return Err(HarnessError::Protocol("steering was interrupted".into()));
        }
        if self.silent_steers.load(Ordering::SeqCst) {
            return Ok(());
        }
        call.log.append(AgentEvent::ItemCompleted {
            thread: call.thread,
            turn: call.expected_turn,
            item: Item {
                id: ItemId::new(),
                harness_item_id: format!("steered_{}", call.expected_turn),
                // The steer's echo carries its input id, as a real adapter's does (spec IN4).
                payload: ItemPayload::UserMessage {
                    text: call.text.clone(),
                    input_id: Some(call.input_id),
                    failure: None,
                },
                created_at: chrono::Utc::now(),
            },
        });
        if self.answers_late {
            self.steer.pass().await;
        }
        Ok(())
    }

    async fn interrupt(
        &self,
        _core: &FakeCore,
        _thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        self.interrupted.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// A steer's failed row in the turn it steered (spec SO1).
fn failed_row(call: &SteerCall, reason: SteerFailureReason, detail: Option<String>) -> AgentEvent {
    failed_steer_row(
        call.thread,
        call.expected_turn,
        call.input_id,
        &call.text,
        reason,
        detail,
    )
}

fn failed_steer_row(
    thread: ThreadId,
    turn: TurnId,
    input_id: InputId,
    text: &str,
    reason: SteerFailureReason,
    detail: Option<String>,
) -> AgentEvent {
    AgentEvent::ItemCompleted {
        thread,
        turn,
        item: Item {
            id: ItemId::new(),
            harness_item_id: format!("failed_{input_id}"),
            payload: ItemPayload::UserMessage {
                text: text.to_owned(),
                input_id: Some(input_id),
                failure: Some(SteerFailure::new(reason, detail)),
            },
            created_at: chrono::Utc::now(),
        },
    }
}

struct CompactionSteeringScript {
    compact: Gate,
}

#[async_trait::async_trait]
impl Script for CompactionSteeringScript {
    fn capabilities(&self) -> HarnessCapabilities {
        HarnessCapabilities {
            turn_steering: true,
            ..caps::RESUMABLE_COMPACTION
        }
    }

    async fn compact_thread(
        &self,
        _core: &FakeCore,
        _thread: &ThreadHandle,
    ) -> Result<(), HarnessError> {
        self.compact.pass().await;
        Ok(())
    }
}

async fn start_server<S: Script>(harness: Arc<FakeHarness<S>>) -> TestServer {
    TestServer::builder(fake::factory(harness)).start().await
}

async fn create_project(client: &reqwest::Client, base: &str, cookie: &str) -> ProjectId {
    let response = client
        .post(format!("{base}/api/projects"))
        .header("cookie", cookie)
        .json(&serde_json::json!({
            "name": "turn-steering",
            "dir": "/tmp/turn-steering",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    response.json::<serde_json::Value>().await.unwrap()["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

async fn create_project_and_thread(
    state: &AppState,
    client: &reqwest::Client,
    base: &str,
    cookie: &str,
) -> (ProjectId, ThreadId) {
    let project_id = create_project(client, base, cookie).await;
    let thread_id = fixtures::persist_primary_thread(
        &state.store,
        project_id,
        ThreadId::new(),
        "steering-thread",
        fixtures::fake_native_model(),
    )
    .await;
    let response = client
        .post(format!("{base}/api/projects/{project_id}/threads"))
        .header("cookie", cookie)
        .json(&serde_json::json!({"thread_id": thread_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    (project_id, thread_id)
}

async fn send(socket: &mut TestWebSocket, message: ClientMessage) {
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&message).unwrap().into(),
        ))
        .await
        .unwrap();
}

async fn subscribe(socket: &mut TestWebSocket, thread_id: ThreadId) {
    send(
        socket,
        ClientMessage::Subscribe {
            thread_id,
            since: None,
        },
    )
    .await;
}

async fn wait_for_error(
    socket: &mut TestWebSocket,
    action: &str,
    code: &str,
) -> giskard_proto::ErrorInfo {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) =
            tokio::time::timeout(tokio::time::Duration::from_secs(1), socket.next()).await
            && let Ok(ServerMessage::Error { error }) = serde_json::from_str(&text)
            && error.action.as_deref() == Some(action)
            && error.code == code
        {
            return error;
        }
    }
    panic!("websocket error {code}/{action} was not observed");
}

fn assert_authority_not_steerable(error: &giskard_proto::ErrorInfo) {
    let detail = error
        .detail
        .as_deref()
        .expect("authority rejection should explain why the turn is not steerable");
    assert!(detail.contains("not steerable"));
    assert!(!detail.contains("capability not offered"));
}

async fn wait_for_acknowledged_turn(
    socket: &mut TestWebSocket,
    thread_id: ThreadId,
    turn_id: TurnId,
) {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) =
            tokio::time::timeout(tokio::time::Duration::from_secs(1), socket.next()).await
            && let Ok(ServerMessage::ThreadRuntimeOverview(overview)) = serde_json::from_str(&text)
            && overview.threads.iter().any(|summary| {
                summary.thread_id == thread_id
                    && matches!(
                        summary.turn_state,
                        RuntimeTurnState::Active {
                            turn_id: Some(active_turn)
                        } if active_turn == turn_id
                    )
            })
        {
            return;
        }
    }
    panic!("acknowledged active turn {turn_id} for {thread_id} was not observed");
}

async fn wait_for_turn_completed(socket: &mut TestWebSocket, thread_id: ThreadId) {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) =
            tokio::time::timeout(tokio::time::Duration::from_secs(1), socket.next()).await
            && let Ok(ServerMessage::Event {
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
    panic!("turn completion for {thread_id} was not observed");
}

async fn wait_for_live_snapshot(
    socket: &mut TestWebSocket,
    thread_id: ThreadId,
) -> giskard_proto::LiveTurnSnapshot {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) =
            tokio::time::timeout(tokio::time::Duration::from_secs(1), socket.next()).await
            && let Ok(ServerMessage::LiveTurnSnapshot(snapshot)) = serde_json::from_str(&text)
            && snapshot.thread_id == thread_id
        {
            return snapshot;
        }
    }
    panic!("live turn snapshot for {thread_id} was not observed");
}

async fn wait_for_started_turn(
    harness: &FakeHarness<SteeringScript>,
    thread_id: ThreadId,
) -> TurnId {
    harness
        .core
        .wait_for_call(|call| match call {
            Call::StartTurn { thread, turn, .. } if *thread == thread_id => Some(*turn),
            _ => None,
        })
        .await
}

fn start_calls(core: &FakeCore) -> usize {
    core.count(|call| matches!(call, Call::StartTurn { .. }))
}

fn steer_calls(core: &FakeCore) -> usize {
    core.count(|call| matches!(call, Call::SteerTurn { .. }))
}

#[tokio::test]
async fn steer_input_targets_active_turn_and_persists_same_turn_user_message() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    let server = start_server(harness.clone()).await;
    let state = &server.state;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (project_id, thread_id) =
        create_project_and_thread(state, &client, &server.base, &cookie).await;
    let mut socket = ws::connect(server.addr, &cookie).await;
    subscribe(&mut socket, thread_id).await;
    send(
        &mut socket,
        ClientMessage::SendInput {
            thread_id,
            text: "original prompt".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    )
    .await;
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    wait_for_acknowledged_turn(&mut socket, thread_id, turn_id).await;

    send(
        &mut socket,
        ClientMessage::SteerInput {
            thread_id,
            turn_id: TurnId::new(),
            text: "stale steer".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    let error = wait_for_error(&mut socket, "steer_input", "turn_not_steerable").await;
    assert_eq!(error.thread_id, Some(thread_id));
    assert_authority_not_steerable(&error);
    assert_eq!(steer_calls(&harness.core), 0);

    send(
        &mut socket,
        ClientMessage::SteerInput {
            thread_id,
            turn_id,
            text: "steered follow-up".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    let called = harness
        .core
        .wait_for_call(|call| match call {
            Call::SteerTurn {
                thread,
                expected_turn,
                text,
                ..
            } => Some((*thread, *expected_turn, text.clone())),
            _ => None,
        })
        .await;
    assert_eq!(called, (thread_id, turn_id, "steered follow-up".into()));
    assert_eq!(start_calls(&harness.core), 1);

    harness.core.complete_turn(thread_id, turn_id);
    wait_for_turn_completed(&mut socket, thread_id).await;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let saved = loop {
        if let Some(turn) = state
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap()
            .into_iter()
            .find(|turn| turn.id == turn_id)
        {
            break turn;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    };
    assert_eq!(saved.user_input.as_text(), Some("original prompt"));
    assert!(saved.items.iter().any(|item| matches!(
        &item.payload,
        ItemPayload::UserMessage { text, .. } if text == "steered follow-up"
    )));
}

#[tokio::test]
async fn thread_open_and_start_responses_use_attached_harness_steering_capability() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let project_id = create_project(&client, &server.base, &cookie).await;
    let existing_thread = fixtures::persist_primary_thread(
        &server.state.store,
        project_id,
        ThreadId::new(),
        "steering-capability-existing",
        fixtures::fake_native_model(),
    )
    .await;
    let opened = client
        .post(format!("{}/api/projects/{project_id}/threads", server.base))
        .header("cookie", &cookie)
        .json(&serde_json::json!({"thread_id": existing_thread}))
        .send()
        .await
        .unwrap();
    assert_eq!(opened.status(), reqwest::StatusCode::OK);
    assert_eq!(
        opened.json::<serde_json::Value>().await.unwrap()["turn_steering"],
        true
    );

    let started = client
        .post(format!(
            "{}/api/projects/{project_id}/threads/start",
            server.base
        ))
        .header("cookie", &cookie)
        .json(&serde_json::json!({
            "text": "start with captured steering capability",
            "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
            "mode": "build",
            "permission_preset": "ask_first",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), reqwest::StatusCode::OK);
    let started = started.json::<serde_json::Value>().await.unwrap();
    assert_eq!(started["turn_steering"], true);
    let thread_id = started["thread_id"].as_str().unwrap().parse().unwrap();
    let turn_id = started["turn_id"].as_str().unwrap().parse().unwrap();
    // The response is the first prompt's reply: it names the id the harness was given (IN2).
    let input_id: InputId = started["input_id"].as_str().unwrap().parse().unwrap();
    let submitted = harness
        .core
        .wait_for_call(|call| match call {
            Call::StartTurn { thread, input, .. } if *thread == thread_id => input.input_id(),
            _ => None,
        })
        .await;
    assert_eq!(submitted, input_id);
    harness.core.complete_turn(thread_id, turn_id);
}

#[tokio::test]
async fn steer_input_rejects_turn_before_harness_acknowledgement() {
    let harness = FakeHarness::new(SteeringScript::unacknowledged());
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut start_socket = ws::connect(server.addr, &cookie).await;
    let mut steering_socket = ws::connect(server.addr, &cookie).await;
    subscribe(&mut start_socket, thread_id).await;
    send(
        &mut start_socket,
        ClientMessage::SendInput {
            thread_id,
            text: "not acknowledged yet".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    )
    .await;
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    send(
        &mut steering_socket,
        ClientMessage::SteerInput {
            thread_id,
            turn_id,
            text: "too early".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    let error = wait_for_error(&mut steering_socket, "steer_input", "turn_not_steerable").await;
    assert_eq!(error.thread_id, Some(thread_id));
    assert_authority_not_steerable(&error);
    assert_eq!(steer_calls(&harness.core), 0);
    harness.script.release_start();
    wait_for_acknowledged_turn(&mut start_socket, thread_id, turn_id).await;
    harness.core.complete_turn(thread_id, turn_id);
    wait_for_turn_completed(&mut start_socket, thread_id).await;
}

#[tokio::test]
async fn steer_input_rejects_compaction_owner() {
    let harness = FakeHarness::new(CompactionSteeringScript {
        compact: Gate::held(),
    });
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut compact_socket = ws::connect(server.addr, &cookie).await;
    let mut steering_socket = ws::connect(server.addr, &cookie).await;
    subscribe(&mut compact_socket, thread_id).await;
    send(
        &mut compact_socket,
        ClientMessage::CompactContext { thread_id },
    )
    .await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::CompactThread { .. }), 1)
        .await;
    send(
        &mut steering_socket,
        ClientMessage::SteerInput {
            thread_id,
            turn_id: TurnId::new(),
            text: "do not steer compaction".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    let error = wait_for_error(&mut steering_socket, "steer_input", "turn_not_steerable").await;
    assert_eq!(error.thread_id, Some(thread_id));
    assert_authority_not_steerable(&error);
    assert_eq!(steer_calls(&harness.core), 0);
    harness.script.compact.release();
}

#[tokio::test]
async fn steer_input_failure_keeps_active_turn_owned() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness
        .script
        .fail_steer_with(HarnessError::Protocol("scripted steer failure".into()))
        .await;
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut socket = ws::connect(server.addr, &cookie).await;
    subscribe(&mut socket, thread_id).await;
    send(
        &mut socket,
        ClientMessage::SendInput {
            thread_id,
            text: "keep this turn active".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    )
    .await;
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    wait_for_acknowledged_turn(&mut socket, thread_id, turn_id).await;
    send(
        &mut socket,
        ClientMessage::SteerInput {
            thread_id,
            turn_id,
            text: "this fails".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    assert_eq!(
        wait_for_error(&mut socket, "steer_input", "turn_steer_failed")
            .await
            .thread_id,
        Some(thread_id)
    );
    assert_eq!(steer_calls(&harness.core), 1);
    assert!(
        server
            .state
            .registry
            .thread_has_active_turn(thread_id)
            .await
    );
    harness.core.complete_turn(thread_id, turn_id);
    wait_for_turn_completed(&mut socket, thread_id).await;
}

#[tokio::test]
async fn pending_steer_does_not_block_interrupt_on_same_websocket() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness.script.hold_steer();
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut socket = ws::connect(server.addr, &cookie).await;
    subscribe(&mut socket, thread_id).await;
    send(
        &mut socket,
        ClientMessage::SendInput {
            thread_id,
            text: "interrupt while steering".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    )
    .await;
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    wait_for_acknowledged_turn(&mut socket, thread_id, turn_id).await;
    send(
        &mut socket,
        ClientMessage::SteerInput {
            thread_id,
            turn_id,
            text: "held in the harness".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::SteerTurn { .. }), 1)
        .await;
    send(&mut socket, ClientMessage::Interrupt { thread_id }).await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::Interrupt { .. }), 1)
        .await;
    harness.script.release_steer();
    harness.core.complete_turn(thread_id, turn_id);
    wait_for_turn_completed(&mut socket, thread_id).await;
}

#[tokio::test]
async fn reconnect_snapshot_contains_steered_input() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut first = ws::connect(server.addr, &cookie).await;
    subscribe(&mut first, thread_id).await;
    send(
        &mut first,
        ClientMessage::SendInput {
            thread_id,
            text: "original reconnect prompt".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    )
    .await;
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    wait_for_acknowledged_turn(&mut first, thread_id, turn_id).await;
    send(
        &mut first,
        ClientMessage::SteerInput {
            thread_id,
            turn_id,
            text: "steered before reconnect".into(),
            request_id: "steer".into(),
        },
    )
    .await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::SteerTurn { .. }), 1)
        .await;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        let contains_steer = server
            .state
            .registry
            .thread_runtime(thread_id)
            .await
            .and_then(|runtime| runtime.live_snapshot())
            .is_some_and(|snapshot| has_steered_input(&snapshot));
        if contains_steer {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    drop(first);

    let mut reconnected = ws::connect(server.addr, &cookie).await;
    subscribe(&mut reconnected, thread_id).await;
    let snapshot = wait_for_live_snapshot(&mut reconnected, thread_id).await;
    assert_eq!(snapshot.turn_id, turn_id);
    assert!(has_steered_input(&snapshot));
    harness.core.complete_turn(thread_id, turn_id);
    wait_for_turn_completed(&mut reconnected, thread_id).await;
}

fn has_steered_input(snapshot: &giskard_proto::LiveTurnSnapshot) -> bool {
    snapshot.accumulated.iter().any(|event| {
        matches!(
            event,
            WireAgentEvent::ItemCompleted { item, .. }
                if matches!(
                    &item.payload,
                    giskard_proto::WireItemPayload::UserMessage { text, .. }
                        if text == "steered before reconnect"
                )
        )
    })
}

// ---- Input ids (spec IN1–IN3) ----

/// Read server messages until `stop` matches one, returning all of them in arrival order.
async fn read_until(
    socket: &mut TestWebSocket,
    what: &str,
    mut stop: impl FnMut(&ServerMessage) -> bool,
) -> Vec<ServerMessage> {
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let mut seen = Vec::new();
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(Ok(tokio_tungstenite::tungstenite::Message::Text(text)))) =
            tokio::time::timeout(tokio::time::Duration::from_secs(1), socket.next()).await
            && let Ok(message) = serde_json::from_str::<ServerMessage>(&text)
        {
            let done = stop(&message);
            seen.push(message);
            if done {
                return seen;
            }
        }
    }
    panic!("{what} was not observed");
}

/// [`wait_for_acknowledged_turn`], counting the messages `read_until` already took off the socket:
/// the runtime overview that acknowledges the turn may have been among them.
async fn wait_for_acknowledged_turn_after(
    socket: &mut TestWebSocket,
    seen: &[ServerMessage],
    thread_id: ThreadId,
    turn_id: TurnId,
) {
    let acknowledged = seen.iter().any(|message| {
        matches!(message, ServerMessage::ThreadRuntimeOverview(overview)
        if overview.threads.iter().any(|summary| {
            summary.thread_id == thread_id
                && matches!(
                    summary.turn_state,
                    RuntimeTurnState::Active { turn_id: Some(active) } if active == turn_id
                )
        }))
    });
    if !acknowledged {
        wait_for_acknowledged_turn(socket, thread_id, turn_id).await;
    }
}

fn assigned(messages: &[ServerMessage]) -> Vec<(String, InputId)> {
    messages
        .iter()
        .filter_map(|message| match message {
            ServerMessage::InputAssigned {
                request_id,
                input_id,
                ..
            } => Some((request_id.clone(), *input_id)),
            _ => None,
        })
        .collect()
}

fn position(messages: &[ServerMessage], matches: impl Fn(&ServerMessage) -> bool) -> usize {
    messages
        .iter()
        .position(matches)
        .expect("the message is among those read")
}

fn is_turn_started(message: &ServerMessage) -> bool {
    matches!(message, ServerMessage::Event { agent_event, .. }
        if matches!(**agent_event, WireAgentEvent::TurnStarted { .. }))
}

fn turn_started_input_id(message: &ServerMessage) -> Option<InputId> {
    match message {
        ServerMessage::Event { agent_event, .. } => match &**agent_event {
            WireAgentEvent::TurnStarted { input_id, .. } => *input_id,
            _ => None,
        },
        _ => None,
    }
}

fn echo_of(message: &ServerMessage, text: &str) -> Option<Option<InputId>> {
    match message {
        ServerMessage::Event { agent_event, .. } => match &**agent_event {
            WireAgentEvent::ItemCompleted { item, .. } => match &item.payload {
                giskard_proto::WireItemPayload::UserMessage {
                    text: echoed,
                    input_id,
                    ..
                } if echoed == text => Some(*input_id),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    }
}

/// A send and a steer are each answered, on the sending connection only, with the id the server
/// minted, ahead of every event for that input; the id reaches the harness, the turn's
/// `turn_started`, both echoes, and the persisted turn (spec IN1, IN2). The fake emits each call's
/// events before it answers and holds the call open, so a reply sent after the harness answered
/// would reliably arrive behind them.
#[tokio::test]
async fn sends_and_steers_are_answered_with_their_input_id_ahead_of_their_events() {
    let harness = FakeHarness::new(SteeringScript::answering_late());
    let server = start_server(harness.clone()).await;
    let state = &server.state;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (project_id, thread_id) =
        create_project_and_thread(state, &client, &server.base, &cookie).await;
    let mut sender = ws::connect(server.addr, &cookie).await;
    let mut other = ws::connect(server.addr, &cookie).await;
    subscribe(&mut sender, thread_id).await;
    subscribe(&mut other, thread_id).await;

    send(
        &mut sender,
        ClientMessage::SendInput {
            thread_id,
            request_id: "send-1".into(),
            text: "original prompt".into(),
            attachments: Vec::new(),
        },
    )
    .await;
    // The harness call is still held open: everything below arrived before it answered.
    let seen = read_until(&mut sender, "the prompt's echo", |message| {
        echo_of(message, "original prompt").is_some()
    })
    .await;
    let [(request_id, prompt_id)] = &assigned(&seen)[..] else {
        panic!("expected one input_assigned before the prompt's events, saw {seen:?}");
    };
    let prompt_id = *prompt_id;
    assert_eq!(request_id, "send-1");
    let reply_at = position(&seen, |m| matches!(m, ServerMessage::InputAssigned { .. }));
    let started_at = position(&seen, is_turn_started);
    assert!(
        reply_at < started_at,
        "the reply precedes turn_started: {seen:?}"
    );
    assert_eq!(turn_started_input_id(&seen[started_at]), Some(prompt_id));
    assert_eq!(
        echo_of(seen.last().unwrap(), "original prompt"),
        Some(Some(prompt_id))
    );
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    let submitted = harness
        .core
        .wait_for_call(|call| match call {
            Call::StartTurn { input, .. } => input.input_id(),
            _ => None,
        })
        .await;
    assert_eq!(submitted, prompt_id);
    // Another tab sees the turn and its id, never the reply.
    let elsewhere = read_until(&mut other, "the prompt's echo elsewhere", |message| {
        echo_of(message, "original prompt").is_some()
    })
    .await;
    assert!(assigned(&elsewhere).is_empty(), "{elsewhere:?}");
    harness.script.release_start();
    wait_for_acknowledged_turn_after(&mut sender, &seen, thread_id, turn_id).await;

    send(
        &mut sender,
        ClientMessage::SteerInput {
            thread_id,
            request_id: "steer-1".into(),
            turn_id,
            text: "steered follow-up".into(),
        },
    )
    .await;
    let seen = read_until(&mut sender, "the steer's echo", |message| {
        echo_of(message, "steered follow-up").is_some()
    })
    .await;
    let [(request_id, steer_id)] = &assigned(&seen)[..] else {
        panic!("expected one input_assigned before the steer's echo, saw {seen:?}");
    };
    let steer_id = *steer_id;
    assert_eq!(request_id, "steer-1");
    assert_ne!(steer_id, prompt_id);
    assert_eq!(
        echo_of(seen.last().unwrap(), "steered follow-up"),
        Some(Some(steer_id))
    );
    let steered = harness
        .core
        .wait_for_call(|call| match call {
            Call::SteerTurn { input_id, .. } => Some(*input_id),
            _ => None,
        })
        .await;
    assert_eq!(steered, steer_id);
    // The steer's reply stays off the other tab too.
    let elsewhere = read_until(&mut other, "the steer's echo elsewhere", |message| {
        echo_of(message, "steered follow-up").is_some()
    })
    .await;
    assert!(assigned(&elsewhere).is_empty(), "{elsewhere:?}");
    harness.script.release_steer();

    harness.core.complete_turn(thread_id, turn_id);
    wait_for_turn_completed(&mut sender, thread_id).await;
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let saved = loop {
        if let Some(turn) = state
            .store
            .load_all_turns(project_id, thread_id)
            .await
            .unwrap()
            .into_iter()
            .find(|turn| turn.id == turn_id)
        {
            break turn;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    };
    assert_eq!(saved.user_input.input_id(), Some(prompt_id));
    for (text, input_id) in [
        ("original prompt", prompt_id),
        ("steered follow-up", steer_id),
    ] {
        assert!(
            saved.items.iter().any(|item| item.payload
                == ItemPayload::UserMessage {
                    text: text.into(),
                    input_id: Some(input_id),
                    failure: None,
                }),
            "the stored echo of {text:?} carries its id"
        );
    }
}

/// A send refused before the harness is asked gets an `error` carrying its `request_id` and no
/// `input_assigned`; one refused after it (here, the turn is already running) gets both, under the
/// same token. A token reused across frames gets a fresh id each time (spec IN2, IN3).
#[tokio::test]
async fn refused_sends_carry_their_request_id_and_reused_tokens_get_fresh_ids() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut socket = ws::connect(server.addr, &cookie).await;
    subscribe(&mut socket, thread_id).await;

    send(
        &mut socket,
        ClientMessage::SendInput {
            thread_id,
            request_id: "empty".into(),
            text: "   ".into(),
            attachments: Vec::new(),
        },
    )
    .await;
    let seen = read_until(&mut socket, "the empty send's error", |message| {
        matches!(message, ServerMessage::Error { .. })
    })
    .await;
    assert!(assigned(&seen).is_empty());
    let Some(ServerMessage::Error { error }) = seen.last() else {
        unreachable!()
    };
    assert_eq!(error.code, "empty_input");
    assert_eq!(error.request_id.as_deref(), Some("empty"));

    for _ in 0..2 {
        send(
            &mut socket,
            ClientMessage::SendInput {
                thread_id,
                request_id: "same".into(),
                text: "go".into(),
                attachments: Vec::new(),
            },
        )
        .await;
    }
    let seen = read_until(&mut socket, "the second send's error", |message| {
        matches!(message, ServerMessage::Error { .. })
    })
    .await;
    let ids = assigned(&seen);
    assert_eq!(ids.len(), 2, "{seen:?}");
    assert!(ids.iter().all(|(request_id, _)| request_id == "same"));
    assert_ne!(ids[0].1, ids[1].1);
    let Some(ServerMessage::Error { error }) = seen.last() else {
        unreachable!()
    };
    assert_eq!(error.action.as_deref(), Some("send_input"));
    assert_eq!(error.request_id.as_deref(), Some("same"));
    assert_eq!(start_calls(&harness.core), 1);

    // A steer the harness refuses is answered, then failed under its own token.
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    wait_for_acknowledged_turn_after(&mut socket, &seen, thread_id, turn_id).await;
    harness
        .script
        .fail_steer_with(HarnessError::Protocol("no".into()))
        .await;
    send(
        &mut socket,
        ClientMessage::SteerInput {
            thread_id,
            request_id: "steer-x".into(),
            turn_id,
            text: "refused".into(),
        },
    )
    .await;
    let error = wait_for_error(&mut socket, "steer_input", "turn_steer_failed").await;
    assert_eq!(error.request_id.as_deref(), Some("steer-x"));
    harness.core.complete_turn(thread_id, turn_id);
}

/// A browser reconnecting before the prompt's echo still learns its id: the live snapshot's
/// `turn_started` carries it (spec IN1).
#[tokio::test]
async fn the_live_snapshot_names_the_prompt_input_id() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut first = ws::connect(server.addr, &cookie).await;
    subscribe(&mut first, thread_id).await;
    send(
        &mut first,
        ClientMessage::SendInput {
            thread_id,
            request_id: "send-1".into(),
            text: "original prompt".into(),
            attachments: Vec::new(),
        },
    )
    .await;
    let seen = read_until(&mut first, "turn_started", is_turn_started).await;
    let [(_, prompt_id)] = &assigned(&seen)[..] else {
        panic!("expected one input_assigned, saw {seen:?}");
    };
    let prompt_id = *prompt_id;
    let turn_id = wait_for_started_turn(&harness, thread_id).await;
    drop(first);

    let mut reconnected = ws::connect(server.addr, &cookie).await;
    subscribe(&mut reconnected, thread_id).await;
    let snapshot = wait_for_live_snapshot(&mut reconnected, thread_id).await;
    assert_eq!(snapshot.turn_id, turn_id);
    assert!(matches!(
        snapshot.accumulated.first(),
        Some(WireAgentEvent::TurnStarted { input_id: Some(id), .. }) if *id == prompt_id
    ));
    harness.core.complete_turn(thread_id, turn_id);
}

// ---- Pending steers (spec SP1–SP4) ----

struct SteeredThread {
    server: TestServer,
    cookie: String,
    thread_id: ThreadId,
    turn_id: TurnId,
    sender: TestWebSocket,
    observer: TestWebSocket,
}

/// A thread with an acknowledged turn, watched by the tab that will steer it and by another tab.
async fn steered_thread(harness: &Arc<FakeHarness<SteeringScript>>) -> SteeredThread {
    let server = start_server(harness.clone()).await;
    let client = reqwest::Client::new();
    let cookie = auth::login(&client, &server.base).await;
    let (_, thread_id) =
        create_project_and_thread(&server.state, &client, &server.base, &cookie).await;
    let mut sender = ws::connect(server.addr, &cookie).await;
    subscribe(&mut sender, thread_id).await;
    let mut observer = ws::connect(server.addr, &cookie).await;
    subscribe(&mut observer, thread_id).await;
    send(
        &mut sender,
        ClientMessage::SendInput {
            thread_id,
            text: "a turn to steer".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    )
    .await;
    let turn_id = wait_for_started_turn(harness, thread_id).await;
    wait_for_acknowledged_turn(&mut sender, thread_id, turn_id).await;
    wait_for_acknowledged_turn(&mut observer, thread_id, turn_id).await;
    SteeredThread {
        server,
        cookie,
        thread_id,
        turn_id,
        sender,
        observer,
    }
}

async fn steer(thread: &mut SteeredThread, text: &str, request_id: &str) {
    send(
        &mut thread.sender,
        ClientMessage::SteerInput {
            thread_id: thread.thread_id,
            turn_id: thread.turn_id,
            text: text.into(),
            request_id: request_id.into(),
        },
    )
    .await;
}

async fn wait_for_steer_pending(
    socket: &mut TestWebSocket,
    what: &str,
) -> giskard_proto::PendingSteer {
    let seen = read_until(socket, what, |message| {
        matches!(message, ServerMessage::SteerPending { .. })
    })
    .await;
    match seen.last() {
        Some(ServerMessage::SteerPending { steer, .. }) => steer.clone(),
        _ => unreachable!("read_until stops on the match"),
    }
}

/// A fresh subscribe's pending steers, from its `bootstrap_complete`, checked to follow its
/// history and its live snapshot when there is one (spec SP3, RS3).
async fn bootstrap_pending_steers(thread: &SteeredThread) -> Vec<giskard_proto::PendingSteer> {
    let mut socket = ws::connect(thread.server.addr, &thread.cookie).await;
    subscribe(&mut socket, thread.thread_id).await;
    let seen = read_until(
        &mut socket,
        "the bootstrap's bootstrap_complete",
        |message| matches!(message, ServerMessage::BootstrapComplete { .. }),
    )
    .await;
    let history = position(&seen, |message| {
        matches!(message, ServerMessage::HistoryDelta { .. })
    });
    let listed = seen.len() - 1;
    assert!(history < listed, "bootstrap_complete follows the history");
    if let Some(snapshot) = seen
        .iter()
        .position(|message| matches!(message, ServerMessage::LiveTurnSnapshot(_)))
    {
        assert!(
            snapshot < listed,
            "bootstrap_complete follows the live snapshot"
        );
    }
    match seen.last() {
        Some(ServerMessage::BootstrapComplete {
            thread_id, steers, ..
        }) => {
            assert_eq!(*thread_id, thread.thread_id);
            steers.clone()
        }
        _ => unreachable!("read_until stops on the match"),
    }
}

/// A recorded steer is shown pending in every tab, carrying the sender's token, and listed by a
/// bootstrap until its echo (SP1–SP3).
#[tokio::test]
async fn a_pending_steer_reaches_every_tab_and_is_listed_until_its_echo() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness.script.hold_steer();
    let mut thread = steered_thread(&harness).await;
    steer(&mut thread, "seen everywhere", "steer-token").await;

    let sent = read_until(
        &mut thread.sender,
        "the sender's steer_pending",
        |message| matches!(message, ServerMessage::SteerPending { .. }),
    )
    .await;
    let assigned_at = position(
        &sent,
        |message| matches!(message, ServerMessage::InputAssigned { request_id, .. } if request_id == "steer-token"),
    );
    assert!(
        assigned_at < sent.len() - 1,
        "input_assigned precedes steer_pending"
    );
    let observed =
        wait_for_steer_pending(&mut thread.observer, "the other tab's steer_pending").await;
    assert_eq!(observed.text, "seen everywhere");
    assert_eq!(observed.request_id, "steer-token");
    assert_eq!(observed.turn_id, thread.turn_id);
    assert!(assigned(&sent).contains(&("steer-token".to_owned(), observed.input_id)));

    assert_eq!(
        bootstrap_pending_steers(&thread).await,
        vec![observed.clone()]
    );

    harness.script.release_steer();
    read_until(&mut thread.observer, "the steer's echo", |message| {
        echo_of(message, "seen everywhere") == Some(Some(observed.input_id))
    })
    .await;
    assert!(
        bootstrap_pending_steers(&thread).await.is_empty(),
        "an echoed steer is no longer pending"
    );
    harness.core.complete_turn(thread.thread_id, thread.turn_id);
    wait_for_turn_completed(&mut thread.observer, thread.thread_id).await;
}

/// The failure a steer's row carries, from a live `item_completed`.
fn steer_row_failure(message: &ServerMessage, input_id: InputId) -> Option<Option<SteerFailure>> {
    let ServerMessage::Event { agent_event, .. } = message else {
        return None;
    };
    let WireAgentEvent::ItemCompleted { item, .. } = agent_event.as_ref() else {
        return None;
    };
    match &item.payload {
        giskard_proto::WireItemPayload::UserMessage {
            input_id: Some(id),
            failure,
            ..
        } if *id == input_id => Some(failure.clone()),
        _ => None,
    }
}

/// The saved turns a fresh subscribe's history holds.
async fn bootstrap_history(thread: &SteeredThread) -> Vec<giskard_proto::WireTurn> {
    let mut socket = ws::connect(thread.server.addr, &thread.cookie).await;
    subscribe(&mut socket, thread.thread_id).await;
    let seen = read_until(&mut socket, "the bootstrap's history", |message| {
        matches!(message, ServerMessage::HistoryDelta { .. })
    })
    .await;
    match seen.last() {
        Some(ServerMessage::HistoryDelta { turns, .. }) => turns.clone(),
        _ => unreachable!("read_until stops on the match"),
    }
}

/// The failure of the row a saved turn holds for `input_id`, if any row does.
fn saved_steer_row(
    turns: &[giskard_proto::WireTurn],
    input_id: InputId,
) -> Option<Option<SteerFailure>> {
    turns
        .iter()
        .flat_map(|turn| turn.items.iter())
        .find_map(|item| match &item.payload {
            giskard_proto::WireItemPayload::UserMessage {
                input_id: Some(id),
                failure,
                ..
            } if *id == input_id => Some(failure.clone()),
            _ => None,
        })
}

/// A refused steer ends as a refused row of its turn, in every tab and in the saved turn; the
/// sender also gets its error, which says why (spec SO1–SO3).
#[tokio::test]
async fn a_refused_steer_is_a_failed_row_in_every_tab_and_the_saved_turn() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness
        .script
        .fail_steer_with(HarnessError::Protocol("scripted steer refusal".into()))
        .await;
    let mut thread = steered_thread(&harness).await;
    steer(&mut thread, "refused", "refused-token").await;

    let observed = wait_for_steer_pending(&mut thread.observer, "steer_pending").await;
    let seen = read_until(
        &mut thread.observer,
        "the other tab's failed row",
        |message| steer_row_failure(message, observed.input_id).is_some(),
    )
    .await;
    let failure = steer_row_failure(seen.last().unwrap(), observed.input_id)
        .unwrap()
        .expect("a refused steer's row is failed");
    assert_eq!(failure.reason, SteerFailureReason::Refused);
    assert!(
        failure
            .detail
            .is_some_and(|detail| detail.contains("scripted steer refusal"))
    );
    // The reply reaches the sender directly, the row through the thread's forwarder: either may
    // come first.
    let sent = read_until(&mut thread.sender, "the sender's failed row", |message| {
        steer_row_failure(message, observed.input_id).is_some()
    })
    .await;
    let error = match sent.iter().find_map(|message| match message {
        ServerMessage::Error { error } if error.action.as_deref() == Some("steer_input") => {
            Some(error.clone())
        }
        _ => None,
    }) {
        Some(error) => error,
        None => wait_for_error(&mut thread.sender, "steer_input", "turn_steer_failed").await,
    };
    assert_eq!(error.code, "turn_steer_failed");
    assert_eq!(error.request_id.as_deref(), Some("refused-token"));
    assert!(bootstrap_pending_steers(&thread).await.is_empty());

    harness.core.complete_turn(thread.thread_id, thread.turn_id);
    wait_for_turn_completed(&mut thread.observer, thread.thread_id).await;
    let saved = bootstrap_history(&thread).await;
    let failure = saved_steer_row(&saved, observed.input_id)
        .expect("the saved turn holds the steer's row")
        .expect("failed");
    assert_eq!(failure.reason, SteerFailureReason::Refused);
}

/// The server decides no outcome (spec SO3): a steer the harness answered `Ok` stays listed across
/// its turn's end until its row arrives; a row for a turn already saved amends that turn.
#[tokio::test]
#[traced_test]
async fn a_steer_stays_listed_until_its_row_even_after_its_turn_ends() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness.script.accept_steers_silently();
    let mut thread = steered_thread(&harness).await;
    steer(&mut thread, "dropped by the turn", "silent-token").await;
    let observed = wait_for_steer_pending(&mut thread.observer, "steer_pending").await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::SteerTurn { .. }), 1)
        .await;

    harness.core.complete_turn(thread.thread_id, thread.turn_id);
    wait_for_turn_completed(&mut thread.observer, thread.thread_id).await;
    assert_eq!(
        bootstrap_pending_steers(&thread).await,
        vec![observed.clone()],
        "neither its answer nor its turn's end settles a steer"
    );

    harness.core.append(
        thread.thread_id,
        failed_steer_row(
            thread.thread_id,
            thread.turn_id,
            observed.input_id,
            "dropped by the turn",
            SteerFailureReason::NotTakenIn,
            None,
        ),
    );
    let seen = read_until(&mut thread.observer, "the late failed row", |message| {
        steer_row_failure(message, observed.input_id).is_some()
    })
    .await;
    assert!(
        matches!(
            seen.last(),
            Some(ServerMessage::Event { sequence: None, .. })
        ),
        "no snapshot holds a late row: it goes unnumbered"
    );
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !bootstrap_pending_steers(&thread).await.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the row takes it off the list"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
    let saved = bootstrap_history(&thread).await;
    let failure = saved_steer_row(&saved, observed.input_id)
        .expect("the saved turn was amended with the row")
        .expect("failed");
    assert_eq!(failure.reason, SteerFailureReason::NotTakenIn);
    assert!(logs_contain(
        "amended a persisted turn with a steer's outcome"
    ));
}

/// A row an adapter emits as the steered turn ends, as Codex's does, is an item of that turn: every
/// tab gets it before `turn_completed`, numbered, and the saved turn holds it (spec SO1–SO2).
#[tokio::test]
#[traced_test]
async fn a_row_emitted_at_the_turns_end_is_saved_with_the_turn() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness.script.accept_steers_silently();
    let mut thread = steered_thread(&harness).await;
    steer(&mut thread, "ended without it", "end-token").await;
    let observed = wait_for_steer_pending(&mut thread.observer, "steer_pending").await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::SteerTurn { .. }), 1)
        .await;

    harness.core.append(
        thread.thread_id,
        failed_steer_row(
            thread.thread_id,
            thread.turn_id,
            observed.input_id,
            "ended without it",
            SteerFailureReason::NotTakenIn,
            None,
        ),
    );
    harness.core.complete_turn(thread.thread_id, thread.turn_id);
    let seen = read_until(&mut thread.observer, "the turn's completion", |message| {
        matches!(message, ServerMessage::Event { agent_event, .. }
            if matches!(agent_event.as_ref(), WireAgentEvent::TurnCompleted { .. }))
    })
    .await;
    let row_at = seen
        .iter()
        .position(|message| steer_row_failure(message, observed.input_id).is_some())
        .expect("the row reaches the tab");
    assert!(row_at < seen.len() - 1, "the row precedes turn_completed");
    assert!(
        matches!(
            &seen[row_at],
            ServerMessage::Event {
                sequence: Some(_),
                ..
            }
        ),
        "an item of the live turn is numbered"
    );
    let saved = bootstrap_history(&thread).await;
    let failure = saved_steer_row(&saved, observed.input_id)
        .expect("the saved turn holds the row")
        .expect("failed");
    assert_eq!(failure.reason, SteerFailureReason::NotTakenIn);
    assert!(bootstrap_pending_steers(&thread).await.is_empty());
    assert!(
        !logs_contain("amended a persisted turn with a steer's outcome"),
        "saved with the turn, not amended into it"
    );
}

/// A steer the harness has not answered outlives the end of its turn: Claude Code runs one that
/// missed its turn as the next (SP1).
#[tokio::test]
async fn an_unanswered_steer_stays_pending_after_its_turn_ends() {
    let harness = FakeHarness::new(SteeringScript::acknowledged());
    harness.script.hold_steer();
    let mut thread = steered_thread(&harness).await;
    steer(&mut thread, "not answered yet", "held-token").await;
    let observed = wait_for_steer_pending(&mut thread.observer, "steer_pending").await;
    harness
        .core
        .wait_for_calls(|call| matches!(call, Call::SteerTurn { .. }), 1)
        .await;

    harness.core.complete_turn(thread.thread_id, thread.turn_id);
    wait_for_turn_completed(&mut thread.observer, thread.thread_id).await;
    assert_eq!(bootstrap_pending_steers(&thread).await, vec![observed]);

    // Accepted once its turn has ended, and with no echo in that turn: it was dropped.
    harness.script.release_steer();
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !bootstrap_pending_steers(&thread).await.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a steer accepted after its turn ended stays pending"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
}
