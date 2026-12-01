//! A subscribe bootstrap against the live stream (spec RS1–RS3): every live event carries the
//! sequence the runtime gave it, and a bootstrap closes with `bootstrap_complete { through }`, which
//! covers every event its snapshot holds and none that reach the socket after it.

use async_trait::async_trait;
use giskard_core::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ItemId, ThreadId, TurnId};
use giskard_core::item::{Item, ItemPayload};
use giskard_proto::{ClientMessage, ServerMessage, WireAgentEvent};
use giskard_testenv::fake::{self, FakeCore, FakeHarness, Script, TurnCall};
use giskard_testenv::ws::TestWs;
use giskard_testenv::{TestServer, ws};

/// Starts a turn with one agent message and leaves it open.
struct OpenTurn;

#[async_trait]
impl Script for OpenTurn {
    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        call.log.append(message(call.thread, call.turn, "started"));
        Ok(())
    }
}

fn message(thread: ThreadId, turn: TurnId, text: &str) -> AgentEvent {
    let id = ItemId::new();
    AgentEvent::ItemCompleted {
        thread,
        turn,
        item: Item {
            id,
            harness_item_id: format!("h_{id}"),
            payload: ItemPayload::AgentMessage { text: text.into() },
            created_at: chrono::Utc::now(),
        },
    }
}

async fn subscribe(server: &TestServer, thread_id: ThreadId) -> TestWs {
    let mut socket = server.ws().await;
    ws::send(
        &mut socket,
        &ClientMessage::Subscribe {
            thread_id,
            since: None,
        },
    )
    .await;
    socket
}

/// The sequence of the next live event `pick` matches.
async fn live_event(
    socket: &mut TestWs,
    what: &str,
    pick: impl Fn(&WireAgentEvent) -> bool,
) -> u64 {
    ws::recv_until(socket, |message| match message {
        ServerMessage::Event {
            sequence,
            agent_event,
            ..
        } if pick(&agent_event) => {
            Some(sequence.unwrap_or_else(|| panic!("{what} carries no sequence")))
        }
        _ => None,
    })
    .await
    .unwrap_or_else(|| panic!("{what} was not observed"))
}

/// The bootstrap's messages up to its running tasks, checked to close in order: history, the live
/// snapshot when there is one, `bootstrap_complete`, running tasks. Returns `through` and whether
/// a snapshot was sent.
async fn bootstrap(socket: &mut TestWs) -> (u64, bool) {
    let mut kinds = Vec::new();
    let mut through = None;
    ws::recv_until(socket, |message| {
        match &message {
            ServerMessage::HistoryDelta { .. } => kinds.push("history"),
            ServerMessage::LiveTurnSnapshot(_) => kinds.push("snapshot"),
            ServerMessage::BootstrapComplete { through: at, .. } => {
                kinds.push("complete");
                through = Some(*at);
            }
            ServerMessage::RunningTasks { .. } if through.is_some() => {
                kinds.push("tasks");
                return Some(());
            }
            _ => {}
        }
        None
    })
    .await
    .expect("the bootstrap finishes");
    let snapshot = kinds.contains(&"snapshot");
    let expected: &[&str] = if snapshot {
        &["history", "snapshot", "complete", "tasks"]
    } else {
        &["history", "complete", "tasks"]
    };
    assert_eq!(kinds, expected, "bootstrap message order");
    (through.expect("bootstrap_complete"), snapshot)
}

#[tokio::test]
async fn a_bootstrap_closes_at_the_sequence_its_snapshot_reaches() {
    let harness = FakeHarness::new(OpenTurn);
    let server = TestServer::spawn(fake::factory(harness.clone())).await;
    let project = server.create_project("bootstrap").await;
    let thread_id = server.register_thread(project.id, "bootstrap").await;

    let mut first = subscribe(&server, thread_id).await;
    bootstrap(&mut first).await;
    ws::send(
        &mut first,
        &ClientMessage::SendInput {
            thread_id,
            request_id: "send".into(),
            text: "go".into(),
            attachments: Vec::new(),
        },
    )
    .await;
    let started = live_event(&mut first, "turn_started", |event| {
        matches!(event, WireAgentEvent::TurnStarted { .. })
    })
    .await;
    let message_seen = live_event(&mut first, "the first message", |event| {
        matches!(event, WireAgentEvent::ItemCompleted { .. })
    })
    .await;
    assert!(started < message_seen, "sequences increase");
    let turn = harness
        .core
        .wait_for_call(|call| match call {
            fake::Call::StartTurn { turn, .. } => Some(*turn),
            _ => None,
        })
        .await;

    // A tab joining now gets the running turn as a snapshot, closed at or after what it holds.
    let mut second = subscribe(&server, thread_id).await;
    let (through, snapshot) = bootstrap(&mut second).await;
    assert!(snapshot, "the open turn is sent live");
    assert!(
        through >= message_seen,
        "the snapshot holds the first message"
    );

    // What happens after it is numbered above it, in every tab.
    harness
        .core
        .append(thread_id, message(thread_id, turn, "after the bootstrap"));
    let after = live_event(&mut second, "the later message", |event| {
        matches!(event, WireAgentEvent::ItemCompleted { .. })
    })
    .await;
    assert!(
        after > through,
        "a later event is numbered above the bootstrap's through"
    );
    assert_eq!(
        live_event(&mut first, "the later message", |event| {
            matches!(event, WireAgentEvent::ItemCompleted { .. })
        })
        .await,
        after,
        "every tab gets the same number"
    );

    harness.core.complete_turn(thread_id, turn);
    let completed = live_event(&mut first, "turn_completed", |event| {
        matches!(event, WireAgentEvent::TurnCompleted { .. })
    })
    .await;
    assert!(completed > after);

    // Once the turn is committed, a tab joining gets it as history and a through that covers its
    // completion, so a late copy of that completion would be dropped.
    let mut third = subscribe(&server, thread_id).await;
    let (through, snapshot) = bootstrap(&mut third).await;
    assert!(!snapshot, "the committed turn is history");
    assert!(through >= completed);
}
