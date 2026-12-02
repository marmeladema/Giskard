//! Turn steering through the real Claude Code adapter, end to end through the server: a Claude
//! thread runs `tests/fake-claude.sh` from the adapter's crate, which replays a recorded steering
//! scenario (`FAKE_CLAUDE_STEER_FIXTURE`), holding each recorded frame back until the adapter has
//! written the input that frame first names. Plan step 5 of
//! `specs/claude-code-harness-plan/turn-steering-plan.md`.

use std::path::PathBuf;
use std::sync::Arc;

use futures_util::{SinkExt, StreamExt};
use giskard_core::ids::{InputId, ProjectId, ThreadId, TurnId};
use giskard_core::item::{ItemPayload, SteerFailureReason};
use giskard_core::model::ModelRef;
use giskard_core::turn::TurnStatusKind;
use giskard_harness::{AgentHarness, EnvOverlay, HarnessBootstrap};
use giskard_harness_claude::{ANTHROPIC_PROVIDER_ID, ClaudeHarness, ClaudeLaunchOptions};
use giskard_proto::wire::WireItemPayload;
use giskard_proto::{ClientMessage, RuntimeTurnState, ServerMessage, WireAgentEvent};
use giskard_testenv::{TestServer, auth, factory, fixtures, ws};
use tokio::time::{Duration, Instant};
use tracing_test::traced_test;

type TestWebSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// The prompt and steer Giskard sends. The fake replays the recording whatever the text, and the
/// adapter's rows carry what Giskard sent; these are `steer-folded`'s.
const PROMPT: &str = "Run this exact Bash command: `sleep 6 && echo slept`, then reply DONE.";
const STEER: &str = "Also say the word KIWI.";
/// The Claude session the thread resumes; the fake accepts any with `FAKE_CLAUDE_RESUME_OK`.
const SESSION: &str = "0f6c2a4e-6b1d-4c3e-9a57-2f8e1d3c4b5a";

fn fake_claude() -> PathBuf {
    PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../giskard-harness-claude/tests/fake-claude.sh"
    ))
}

/// A server whose one harness is the Claude Code adapter over the fake, replaying `scenario`,
/// with a subscribed socket on an opened Claude thread.
struct ClaudeThread {
    server: TestServer,
    project_id: ProjectId,
    thread_id: ThreadId,
    socket: TestWebSocket,
    /// Set once the test stops the turn: from then on the steer's refusal is the expected answer.
    stopped: bool,
    _workspace: tempfile::TempDir,
}

impl ClaudeThread {
    async fn open(scenario: &str) -> Self {
        let workspace = tempfile::tempdir().unwrap();
        let harness: Arc<dyn AgentHarness> = ClaudeHarness::new(
            workspace.path().to_path_buf(),
            ClaudeLaunchOptions {
                command: Some(fake_claude()),
                env: EnvOverlay::new([
                    ("FAKE_CLAUDE_RESUME_OK".to_owned(), "1".to_owned()),
                    ("FAKE_CLAUDE_STEER_FIXTURE".to_owned(), scenario.to_owned()),
                ]),
                ..ClaudeLaunchOptions::default()
            },
            &HarnessBootstrap::default(),
        );
        let server = TestServer::builder(factory::shared(harness)).start().await;
        let client = reqwest::Client::new();
        let cookie = auth::login(&client, &server.base).await;
        let response = client
            .post(format!("{}/api/projects", server.base))
            .header("cookie", &cookie)
            .json(&serde_json::json!({
                "name": "claude-steering",
                "dir": workspace.path(),
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let project_id: ProjectId = response.json::<serde_json::Value>().await.unwrap()["id"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let thread_id = fixtures::persist_primary_thread(
            &server.state.store,
            project_id,
            ThreadId::new(),
            SESSION,
            ModelRef {
                provider: ANTHROPIC_PROVIDER_ID.into(),
                model: "sonnet".into(),
                reasoning_effort: None,
            },
        )
        .await;
        let response = client
            .post(format!("{}/api/projects/{project_id}/threads", server.base))
            .header("cookie", &cookie)
            .json(&serde_json::json!({"thread_id": thread_id}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let mut socket = ws::connect(server.addr, &cookie).await;
        send(
            &mut socket,
            ClientMessage::Subscribe {
                thread_id,
                since: None,
            },
        )
        .await;
        Self {
            server,
            project_id,
            thread_id,
            socket,
            stopped: false,
            _workspace: workspace,
        }
    }

    /// Send the prompt and return its turn once it may be steered: the server holds it as the
    /// active acknowledged turn, and Claude Code has taken its prompt in (the prompt's echo, at the
    /// turn's `system/init`), before which the adapter refuses a steer.
    async fn start(&mut self) -> TurnId {
        let thread_id = self.thread_id;
        send(
            &mut self.socket,
            ClientMessage::SendInput {
                thread_id,
                request_id: "send".into(),
                text: PROMPT.into(),
                attachments: Vec::new(),
            },
        )
        .await;
        let mut prompt = None;
        let mut active = None;
        let mut echoed = None;
        self.read_until(|message| {
            match message {
                ServerMessage::InputAssigned {
                    request_id,
                    input_id,
                    ..
                } if request_id == "send" => prompt = Some(*input_id),
                ServerMessage::ThreadRuntimeOverview(overview) => {
                    if let Some(turn) =
                        overview
                            .threads
                            .iter()
                            .find_map(|summary| match summary.turn_state {
                                RuntimeTurnState::Active {
                                    turn_id: Some(turn),
                                } if summary.thread_id == thread_id => Some(turn),
                                _ => None,
                            })
                    {
                        active = Some(turn);
                    }
                }
                ServerMessage::Event { agent_event, .. } => {
                    if let WireAgentEvent::ItemCompleted { turn, item, .. } = &**agent_event
                        && let WireItemPayload::UserMessage {
                            input_id: Some(id), ..
                        } = &item.payload
                        && Some(*id) == prompt
                    {
                        echoed = Some(*turn);
                    }
                }
                _ => {}
            }
            active.is_some() && active == echoed
        })
        .await;
        active.unwrap()
    }

    /// Steer `turn` and return the steer's input id, which the server assigns before the harness
    /// is called (spec IN2).
    async fn steer(&mut self, turn: TurnId) -> InputId {
        let thread_id = self.thread_id;
        send(
            &mut self.socket,
            ClientMessage::SteerInput {
                thread_id,
                turn_id: turn,
                text: STEER.into(),
                request_id: "steer".into(),
            },
        )
        .await;
        let mut input = None;
        self.read_until(|message| {
            if let ServerMessage::InputAssigned {
                request_id,
                input_id,
                ..
            } = message
                && request_id == "steer"
            {
                input = Some(*input_id);
            }
            input.is_some()
        })
        .await;
        input.unwrap()
    }

    /// The thread's agent events read until `done` holds for one, that one included.
    async fn events_until(
        &mut self,
        mut done: impl FnMut(&WireAgentEvent) -> bool,
    ) -> Vec<WireAgentEvent> {
        let thread_id = self.thread_id;
        let mut events = Vec::new();
        self.read_until(|message| match message {
            ServerMessage::Event {
                thread_id: event_thread,
                agent_event,
                ..
            } if *event_thread == thread_id => {
                events.push((**agent_event).clone());
                done(agent_event)
            }
            _ => false,
        })
        .await;
        events
    }

    async fn read_until(&mut self, mut done: impl FnMut(&ServerMessage) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "the awaited server message never came"
            );
            let frame = match tokio::time::timeout(remaining, self.socket.next()).await {
                Err(_) => continue,
                Ok(None) => panic!("the server closed the socket"),
                Ok(Some(frame)) => frame.expect("the socket failed"),
            };
            let tokio_tungstenite::tungstenite::Message::Text(text) = frame else {
                continue;
            };
            let message: ServerMessage = serde_json::from_str(&text)
                .unwrap_or_else(|error| panic!("undecodable server message ({error}): {text}"));
            // Before a Stop, a refused steer would leave the fake waiting for it: say so at once.
            if !self.stopped
                && let ServerMessage::Error { error } = &message
            {
                assert_ne!(
                    error.request_id.as_deref(),
                    Some("steer"),
                    "the steer was refused: {error:?}"
                );
            }
            if done(&message) {
                return;
            }
        }
    }

    /// The thread's persisted turns, once `count` of them are saved.
    async fn saved_turns(&self, count: usize) -> Vec<giskard_core::turn::Turn> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let turns = self
                .server
                .state
                .store
                .load_all_turns(self.project_id, self.thread_id)
                .await
                .unwrap();
            if turns.len() >= count {
                return turns;
            }
            assert!(Instant::now() < deadline, "{count} saved turns never came");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn send(socket: &mut TestWebSocket, message: ClientMessage) {
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&message).unwrap().into(),
        ))
        .await
        .unwrap();
}

fn completed(event: &WireAgentEvent) -> Option<(TurnId, TurnStatusKind)> {
    match event {
        WireAgentEvent::TurnCompleted { turn, status, .. } => Some((*turn, status.kind)),
        _ => None,
    }
}

/// The `UserMessage` rows carrying `input`: their turn and failure reason, if any.
fn steer_rows(
    events: &[WireAgentEvent],
    input: InputId,
) -> Vec<(TurnId, Option<SteerFailureReason>)> {
    events
        .iter()
        .filter_map(|event| match event {
            WireAgentEvent::ItemCompleted { turn, item, .. } => match &item.payload {
                WireItemPayload::UserMessage {
                    input_id: Some(id),
                    failure,
                    text,
                } if *id == input => {
                    assert_eq!(text, STEER);
                    Some((*turn, failure.as_ref().map(|failure| failure.reason)))
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn saved_steer(turn: &giskard_core::turn::Turn, input: InputId) -> bool {
    turn.items.iter().any(|item| {
        matches!(
            &item.payload,
            ItemPayload::UserMessage { input_id: Some(id), failure: None, text }
                if *id == input && text == STEER
        )
    })
}

/// Recorded in `steer-folded`: the steer is written during a `Bash` call and taken in at its
/// tool boundary, so its echo is a row of the steered turn, live and saved.
#[tokio::test]
async fn a_steer_taken_in_is_a_row_of_the_steered_turn() {
    let mut thread = ClaudeThread::open("steer-folded").await;
    let turn = thread.start().await;
    let input = thread.steer(turn).await;

    let events = thread
        .events_until(|event| completed(event).is_some())
        .await;
    assert_eq!(
        events.iter().filter_map(completed).collect::<Vec<_>>(),
        [(turn, TurnStatusKind::Completed)]
    );
    assert_eq!(steer_rows(&events, input), [(turn, None)]);

    let saved = thread.saved_turns(1).await;
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].id, turn);
    assert!(saved_steer(&saved[0], input));
}

/// Recorded in `steer-next-turn`: the steer is written while a turn with no tool call writes its
/// answer, so the turn ends without it and the CLI runs it as the next turn. The steered turn
/// completes without a row for it; the next turn, one Giskard did not start, carries its echo,
/// live and saved.
#[tokio::test]
async fn a_steer_that_misses_its_turn_is_the_next_turns_row() {
    let mut thread = ClaudeThread::open("steer-next-turn").await;
    let turn = thread.start().await;
    let input = thread.steer(turn).await;

    let events = thread
        .events_until(|event| completed(event).is_some_and(|(done, _)| done != turn))
        .await;
    let completions: Vec<_> = events.iter().filter_map(completed).collect();
    assert_eq!(completions.len(), 2, "{completions:?}");
    assert_eq!(completions[0], (turn, TurnStatusKind::Completed));
    let next = completions[1].0;
    assert_eq!(completions[1].1, TurnStatusKind::Completed);
    assert_eq!(steer_rows(&events, input), [(next, None)]);

    let saved = thread.saved_turns(2).await;
    let steered = saved.iter().find(|saved| saved.id == turn).unwrap();
    assert!(!saved_steer(steered, input));
    let next = saved.iter().find(|saved| saved.id == next).unwrap();
    assert!(saved_steer(next, input));
}

/// Recorded in `steer-withdrawn-interrupt`: Stop while the steer waits for a tool boundary. The
/// adapter withdraws it before interrupting, so the steered turn ends interrupted with a failed
/// row for the steer, and nothing runs afterwards.
#[tokio::test]
#[traced_test]
async fn a_steer_withdrawn_by_stop_is_a_failed_row_and_nothing_runs() {
    let mut thread = ClaudeThread::open("steer-withdrawn-interrupt").await;
    let turn = thread.start().await;
    let input = thread.steer(turn).await;
    // Stop only once the adapter has written the steer: a Stop ahead of it would refuse the
    // steer instead, which is another scenario.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !logs_contain("steering input written") {
        assert!(Instant::now() < deadline, "the steer was never written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let thread_id = thread.thread_id;
    thread.stopped = true;
    send(&mut thread.socket, ClientMessage::Interrupt { thread_id }).await;

    let events = thread
        .events_until(|event| completed(event).is_some())
        .await;
    assert_eq!(
        events.iter().filter_map(completed).collect::<Vec<_>>(),
        [(turn, TurnStatusKind::Interrupted)]
    );
    assert_eq!(
        steer_rows(&events, input),
        [(turn, Some(SteerFailureReason::Interrupted))]
    );

    // Nothing runs afterwards: no other turn starts.
    let quiet = tokio::time::timeout(
        Duration::from_millis(500),
        thread.events_until(|event| matches!(event, WireAgentEvent::TurnStarted { .. })),
    )
    .await;
    assert!(quiet.is_err(), "a turn started after the Stop: {quiet:?}");
    let saved = thread.saved_turns(1).await;
    assert_eq!(saved.len(), 1);
}
