//! A turn the process died inside survives in its live turn file (spec LF1–LF6).
//!
//! Each test writes the files a crash leaves, a `live.jsonl` that no running writer owns, into a
//! saved thread of a real server that nothing has opened yet, then drives the browser's paths:
//! history and item reads, which show the turn without writing, and a subscribe, which opens
//! the thread and so commits the crashed turn.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{Duration, Utc};
use futures_util::SinkExt;
use giskard_core::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ItemId, ProjectId, ThreadId, TurnId};
use giskard_core::item::{FileChangeEntry, FileChangeKind, Item, ItemPayload};
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Mode, TurnMode, TurnModel, TurnStatus, TurnStatusKind};
use giskard_core::user_input::UserInput;
use giskard_persist::history;
use giskard_proto::ClientMessage;
use giskard_testenv::fake::{self, Call, FakeCore, FakeHarness, Gate, Script, TurnCall};
use giskard_testenv::fixtures::fake_native_model;
use giskard_testenv::ws::TestWs;
use giskard_testenv::{TestProject, TestServer, ws};
use tracing_test::traced_test;

const DIFF_BODY: &str = "@@ -1 +1 @@\n-before\n+after\n";

/// One reply per turn; the turn completes once `gate` lets it.
struct ReplyScript {
    gate: Arc<Gate>,
}

#[async_trait]
impl Script for ReplyScript {
    fn native_thread_id(&self, _thread: ThreadId) -> String {
        "live_turn_harness".into()
    }

    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        call.log.append(AgentEvent::ItemCompleted {
            thread: call.thread,
            turn: call.turn,
            item: message("the new turn's reply", Utc::now()),
        });
        let gate = self.gate.clone();
        let log = call.log.clone();
        let (thread, turn) = (call.thread, call.turn);
        tokio::spawn(async move {
            gate.pass().await;
            log.append(AgentEvent::TurnCompleted {
                thread,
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

struct Fixture {
    server: TestServer,
    project: TestProject,
    harness: Arc<FakeHarness<ReplyScript>>,
    thread_id: ThreadId,
}

impl Fixture {
    async fn start(gate: Gate) -> Self {
        let harness = FakeHarness::new(ReplyScript {
            gate: Arc::new(gate),
        });
        let server = TestServer::spawn(fake::factory(harness.clone())).await;
        let project = server.create_project("live-turn").await;
        // Saved but not opened, as every thread is after a restart: the tests put on disk what a
        // crash leaves, and the thread's first subscriber then opens it.
        let thread_id = ThreadId::new();
        giskard_testenv::fixtures::persist_primary_thread(
            &server.state.store,
            project.id,
            thread_id,
            "live_turn_harness",
            giskard_testenv::fixtures::fake_native_model(),
        )
        .await;
        Self {
            server,
            project,
            harness,
            thread_id,
        }
    }

    fn pid(&self) -> ProjectId {
        self.project.id
    }

    fn thread_dir(&self) -> std::path::PathBuf {
        self.server
            .state
            .store
            .data_dir()
            .join("projects")
            .join(self.pid().to_string())
            .join("threads")
            .join(self.thread_id.to_string())
    }

    fn live_path(&self) -> std::path::PathBuf {
        self.thread_dir().join("live.jsonl")
    }

    fn payload_path(&self, turn: TurnId) -> std::path::PathBuf {
        self.thread_dir()
            .join("turns")
            .join(format!("{turn}.jsonl"))
    }

    fn url(&self, suffix: &str) -> String {
        format!(
            "http://127.0.0.1:{}/api/projects/{}/threads/{}{suffix}",
            self.server.addr.port(),
            self.pid(),
            self.thread_id
        )
    }

    async fn get_json(&self, suffix: &str) -> serde_json::Value {
        let response = reqwest::Client::new()
            .get(self.url(suffix))
            .header("cookie", &self.server.cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "GET {suffix}");
        response.json().await.unwrap()
    }

    /// Subscribe, which opens the thread: its forwarder starts and recovers a crashed turn.
    async fn subscribe(&self) -> TestWs {
        let mut socket = self.server.ws().await;
        socket
            .send(ws::text(&ClientMessage::Subscribe {
                thread_id: self.thread_id,
                since: None,
            }))
            .await
            .unwrap();
        socket
    }

    async fn send(&self, socket: &mut TestWs) {
        socket
            .send(ws::text(&ClientMessage::SendInput {
                thread_id: self.thread_id,
                text: "carry on".into(),
                attachments: Vec::new(),
                request_id: "send".into(),
            }))
            .await
            .unwrap();
    }

    fn turns_started(&self) -> usize {
        self.harness
            .core
            .count(|call| matches!(call, Call::StartTurn { .. }))
    }

    async fn records(&self) -> Vec<giskard_persist::history::TurnRecord> {
        self.server
            .state
            .store
            .load_turn_records(self.pid(), self.thread_id)
            .await
            .unwrap()
    }

    /// Wait until the thread has no live file left and the index names `count` turns.
    ///
    /// The file is checked first. `load_turn_records` also counts a live file with no writer, so
    /// only once the file is gone does the count come from the index alone; and a commit removes
    /// the file after its index record, so a file that is gone was committed.
    async fn wait_for_indexed(&self, count: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if !self.live_path().exists()
                    && self
                        .server
                        .state
                        .store
                        .load_turn_records(self.pid(), self.thread_id)
                        .await
                        .unwrap()
                        .len()
                        >= count
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no live file and {count} indexed turns"));
    }

    /// Wait until the thread's own token total reaches `total`: it is written after the index
    /// record, so a turn that is indexed may not be counted yet.
    async fn wait_for_thread_tokens(&self, total: u64) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let thread = self
                    .server
                    .state
                    .store
                    .load_thread(self.pid(), self.thread_id)
                    .await
                    .unwrap()
                    .unwrap();
                if thread.tokens.total.total == total {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the thread's tokens reach {total}"));
    }
}

fn message(text: &str, created_at: chrono::DateTime<Utc>) -> Item {
    Item {
        id: ItemId::new(),
        harness_item_id: format!("msg-{text}"),
        payload: ItemPayload::AgentMessage { text: text.into() },
        created_at,
    }
}

/// What a crash mid-turn leaves: a prologue, a command still running, a file change with its body
/// inline, a reply, two usage updates, and the torn start of one more record.
fn crashed_file(turn: TurnId) -> String {
    let started = Utc::now() - Duration::hours(3);
    let at = |minutes| started + Duration::minutes(minutes);
    let mut data = String::from_utf8(
        history::live_turn_prologue(
            turn,
            &UserInput::text("before the crash"),
            &TurnModel::Known(fake_native_model()),
            TurnMode::Known(Mode::Build),
            started,
        )
        .unwrap(),
    )
    .unwrap();
    let running = Item {
        id: ItemId::new(),
        harness_item_id: "cmd-running".into(),
        payload: ItemPayload::CommandExecution {
            description: None,
            command: "cargo build".into(),
            cwd: ".".into(),
            output: String::new(),
            output_truncated: false,
            output_original_bytes: None,
            output_original_lines: None,
            exit_code: None,
            status: Some("in_progress".into()),
            process_id: Some("proc-1".into()),
            duration_ms: None,
        },
        created_at: at(1),
    };
    let edit = Item {
        id: ItemId::new(),
        harness_item_id: "edit-1".into(),
        payload: ItemPayload::FileChange {
            path: "src/lib.rs".into(),
            change: FileChangeKind::Modified,
            changes: vec![FileChangeEntry {
                path: "src/lib.rs".into(),
                change: FileChangeKind::Modified,
                diff: Some(DIFF_BODY.into()),
                captured_diff: None,
            }],
            status: Some("completed".into()),
        },
        created_at: at(2),
    };
    data.push_str(&history::payload_item_line_indexed(0, &running).unwrap());
    data.push_str(
        &history::payload_usage_line(&TokenUsage::new(20, 2), Some(&fake_native_model())).unwrap(),
    );
    data.push_str(&history::payload_item_line_indexed(1, &edit).unwrap());
    data.push_str(&history::payload_item_line_indexed(2, &message("halfway", at(3))).unwrap());
    data.push_str(
        &history::payload_usage_line(&TokenUsage::new(40, 4), Some(&fake_native_model())).unwrap(),
    );
    let torn = history::payload_item_line_indexed(3, &message("never finished", at(4))).unwrap();
    data.push_str(&torn[..torn.len() / 2]);
    data
}

/// Until its thread is opened, the crashed turn reads everywhere a browser reads, as interrupted,
/// and nothing is written. Opening the thread commits it and credits its usage, with no prompt;
/// the next prompt then runs after it.
#[tokio::test]
async fn a_crashed_turn_reads_until_opening_its_thread_commits_and_credits_it() {
    let fixture = Fixture::start(Gate::open()).await;
    let crashed = TurnId::new();
    let file = crashed_file(crashed);
    std::fs::write(fixture.live_path(), &file).unwrap();

    let page = fixture.get_json("/history").await;
    let turns = page["turns"].as_array().expect("turns");
    assert_eq!(turns.len(), 1);
    let turn = &turns[0];
    assert_eq!(turn["id"], serde_json::json!(crashed));
    assert_eq!(turn["status"]["kind"], "interrupted");
    assert_eq!(turn["skipped_records"], 1);
    assert_eq!(turn["usage"]["total"], 44);
    assert_eq!(turn["items"].as_array().unwrap().len(), 3);
    let diff_id = turn["items"][1]["payload"]["changes"][0]["diff"]["id"]
        .as_str()
        .expect("the file change's diff is addressable")
        .to_owned();

    let items = fixture.get_json(&format!("/turns/{crashed}/items")).await;
    assert_eq!(items["items"].as_array().unwrap().len(), 3);
    let diff = fixture
        .get_json(&format!("/turns/{crashed}/diffs/{diff_id}"))
        .await;
    assert!(diff.to_string().contains("+after"), "diff: {diff}");

    assert_eq!(std::fs::read_to_string(fixture.live_path()).unwrap(), file);
    let index = std::fs::read_to_string(fixture.thread_dir().join("history.jsonl")).unwrap();
    assert!(
        !index.contains(&crashed.to_string()),
        "shown, but not committed"
    );
    let thread = fixture
        .server
        .state
        .store
        .load_thread(fixture.pid(), fixture.thread_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(thread.tokens.total.total, 0, "credited only once committed");

    let mut socket = fixture.subscribe().await;
    fixture.wait_for_indexed(1).await;
    assert_eq!(
        fixture.turns_started(),
        0,
        "committed by the open, not by a prompt"
    );
    let records = fixture.records().await;
    assert_eq!(records[0].turn_id, crashed);
    assert_eq!(records[0].status.kind, TurnStatusKind::Interrupted);
    assert!(fixture.payload_path(crashed).exists());

    fixture.wait_for_thread_tokens(44).await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(Some(ledger)) = fixture
                .server
                .state
                .store
                .load_project_tokens(fixture.pid())
                .await
                && ledger.total.total >= 44
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the project ledger is credited with the recovered usage");

    fixture.send(&mut socket).await;
    fixture.wait_for_indexed(2).await;
    let records = fixture.records().await;
    assert_eq!(records[0].turn_id, crashed);
    assert_ne!(records[1].turn_id, crashed);
}

/// A live file whose turn the index already names is a leftover: opening the thread deletes it
/// and the turn stays indexed once.
#[tokio::test]
#[traced_test]
async fn a_leftover_live_file_is_deleted_when_its_thread_is_opened() {
    let fixture = Fixture::start(Gate::open()).await;
    let turn = TurnId::new();
    let file = crashed_file(turn);
    std::fs::write(fixture.live_path(), &file).unwrap();
    // Commit it once, through the store, as a whole-file write the live file failed to follow:
    // with the diff bodies a whole-file commit gets from the runtime.
    let payload = history::parse_turn_payload(&fixture.live_path(), &file).unwrap();
    let captured: Vec<giskard_core::CapturedDiffRecord> = payload
        .diff_contents
        .iter()
        .map(|(id, content)| giskard_core::CapturedDiffRecord {
            id: id.clone(),
            content: content.clone(),
        })
        .collect();
    let committed = history::turn_from_live_file(payload, &fixture.live_path()).unwrap();
    std::fs::remove_file(fixture.live_path()).unwrap();
    fixture
        .server
        .state
        .store
        .append_turn_with_diffs(fixture.pid(), fixture.thread_id, &committed, &captured)
        .await
        .unwrap();
    std::fs::write(fixture.live_path(), &file).unwrap();

    let mut socket = fixture.subscribe().await;
    fixture.wait_for_indexed(1).await;
    assert!(logs_contain("deleting the leftover"));
    assert_eq!(fixture.records().await.len(), 1);

    fixture.send(&mut socket).await;
    fixture.wait_for_indexed(2).await;
    let records = fixture.records().await;
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].turn_id, turn);
}

/// A crashed turn that cannot be committed when its thread is opened refuses the next prompt
/// before it reaches the harness, and keeps reading. Each prompt tries again, so the one after
/// the obstruction is gone commits the turn and runs normally.
#[tokio::test]
async fn a_prompt_is_refused_until_the_crashed_turn_can_be_committed() {
    let fixture = Fixture::start(Gate::open()).await;
    let crashed = TurnId::new();
    std::fs::write(fixture.live_path(), crashed_file(crashed)).unwrap();
    // Something that is not a payload where the crashed turn's payload must go.
    std::fs::create_dir_all(fixture.payload_path(crashed)).unwrap();

    // Opening the thread tries, fails, and says so. Waiting for that first keeps the two errors
    // apart: both carry the same code, and the prompt's refusal is the one that proves the prompt
    // was handled while the obstruction was still there.
    let mut socket = fixture.subscribe().await;
    ws::expect_error_for(&mut socket, "recover_live_turn", "turn_persistence_blocked").await;
    fixture.send(&mut socket).await;
    ws::expect_error_for(&mut socket, "send_input", "turn_persistence_blocked").await;
    assert_eq!(fixture.turns_started(), 0);
    assert!(fixture.live_path().exists());
    let page = fixture.get_json("/history").await;
    assert_eq!(page["turns"][0]["id"], serde_json::json!(crashed));

    std::fs::remove_dir(fixture.payload_path(crashed)).unwrap();
    fixture.send(&mut socket).await;
    fixture.wait_for_indexed(2).await;
    assert_eq!(fixture.turns_started(), 1);
    assert_eq!(fixture.records().await[0].turn_id, crashed);
}

/// While a turn runs, its live file holds what has completed; once the turn commits the file has
/// become its payload.
#[tokio::test]
async fn a_running_turn_has_a_live_file_until_it_commits() {
    let gate = Gate::held();
    let fixture = Fixture::start(gate).await;
    let mut socket = fixture.subscribe().await;
    fixture.send(&mut socket).await;

    let live = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(data) = std::fs::read_to_string(fixture.live_path())
                && data.lines().count() >= 3
            {
                return data;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the running turn's reply lands in its live file");
    assert!(live.contains("the new turn's reply"));
    let page = fixture.get_json("/history").await;
    assert!(
        page["turns"].as_array().unwrap().is_empty(),
        "a running turn's file is not read as a crash"
    );

    fixture.harness.script.gate.release();
    fixture.wait_for_indexed(1).await;
    let turn = fixture.records().await[0].turn_id;
    assert!(fixture.payload_path(turn).exists());
}
