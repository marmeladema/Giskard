//! Workspace sizes in the thread list: every worktree and project checkout is measured in the
//! background, each worktree's size rides on the summary of the thread that holds it, the checkout's
//! on the list itself, and a change is announced with the existing catalog invalidation.

use std::time::Duration;

use futures::StreamExt;
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ProjectId, ThreadId};
use giskard_core::thread::ThreadKind;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{TurnStatus, TurnStatusKind};
use giskard_proto::ServerMessage;
use giskard_testenv::fake::{self, FakeCore, FakeHarness, Script, TurnCall};
use giskard_testenv::{TestProject, TestServer, git};
use serde_json::Value;

/// Short enough that a new thread's worktree is catalogued within the test's patience.
const TICK: Duration = Duration::from_millis(100);

/// Completes every turn at once, so threads are idle.
struct Completes;

#[async_trait::async_trait]
impl Script for Completes {
    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        call.log.append(AgentEvent::TurnCompleted {
            thread: call.thread,
            turn: call.turn,
            usage: TokenUsage::new(0, 0),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        });
        Ok(())
    }
}

async fn list(server: &TestServer, project: ProjectId) -> Value {
    server
        .client
        .get(server.url(&format!("/api/projects/{project}/threads")))
        .header("cookie", &server.cookie)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_for_list(
    server: &TestServer,
    project: ProjectId,
    what: &str,
    done: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let listed = list(server, project).await;
        if done(&listed) {
            return listed;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} never happened: {listed:#}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The listed summary of `thread`.
fn summary(listed: &Value, thread: ThreadId) -> &Value {
    listed["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|summary| summary["id"] == thread.to_string())
        .unwrap_or_else(|| panic!("{thread} is listed: {listed:#}"))
}

fn measured(size: &Value) -> bool {
    size["bytes"].is_u64()
}

async fn post(server: &TestServer, path: &str) -> reqwest::StatusCode {
    server
        .client
        .post(server.url(path))
        .header("cookie", &server.cookie)
        .send()
        .await
        .unwrap()
        .status()
}

async fn refresh_thread(
    server: &TestServer,
    project: ProjectId,
    thread: ThreadId,
) -> reqwest::StatusCode {
    post(
        server,
        &format!("/api/projects/{project}/threads/{thread}/workspace-size/refresh"),
    )
    .await
}

async fn refresh_checkout(server: &TestServer, project: ProjectId) -> reqwest::StatusCode {
    post(
        server,
        &format!("/api/projects/{project}/workspace-size/refresh"),
    )
    .await
}

async fn start_thread(server: &TestServer, project: ProjectId, worktree: bool) -> ThreadId {
    let response = server
        .client
        .post(server.url(&format!("/api/projects/{project}/threads/start")))
        .header("cookie", &server.cookie)
        .json(&serde_json::json!({
            "text": "work",
            "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
            "mode": "build",
            "permission_preset": "ask_first",
            "git_strategy": if worktree { "worktree" } else { "shared" },
        }))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let body: Value = response.json().await.unwrap();
    assert_eq!(status, 200, "start failed: {body}");
    let thread_id = body["thread_id"].as_str().unwrap().parse().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while server
        .state
        .registry
        .thread_has_active_turn(thread_id)
        .await
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the turn never ended"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    thread_id
}

/// A thread record copied from `from` under a new id, of another kind and with no worktree.
async fn derived_thread(
    server: &TestServer,
    project: ProjectId,
    from: ThreadId,
    kind: ThreadKind,
    parent: Option<ThreadId>,
) -> ThreadId {
    let store = server.store();
    let mut file = store.load_thread(project, from).await.unwrap().unwrap();
    let id = ThreadId::new();
    file.id = id;
    file.harness_thread_id = format!("native-{id}");
    file.parent_thread_id = parent;
    file.kind = kind;
    file.git_workspace = None;
    store.save_thread(project, &file).await.unwrap();
    id
}

/// The directory Git created for `thread`'s worktree.
async fn worktree_dir(server: &TestServer, project: ProjectId, thread: ThreadId) -> String {
    let file = server
        .store()
        .load_thread(project, thread)
        .await
        .unwrap()
        .unwrap();
    file.git_workspace
        .as_ref()
        .and_then(|workspace| workspace.as_worktree())
        .unwrap()
        .path
        .clone()
}

async fn monitored_repository(tick: Duration) -> (TestServer, TestProject) {
    let server = TestServer::builder(fake::factory(FakeHarness::new(Completes)))
        .workspace_sizes(tick)
        .start()
        .await;
    let project = server.create_project("sizes").await;
    git::init_repo_with_commit(project.dir.path());
    (server, project)
}

#[tokio::test]
async fn both_refresh_routes_need_a_session() {
    let server = TestServer::spawn(fake::factory(FakeHarness::new(()))).await;
    let project = ProjectId::new();
    for path in [
        format!(
            "/api/projects/{project}/threads/{}/workspace-size/refresh",
            ThreadId::new()
        ),
        format!("/api/projects/{project}/workspace-size/refresh"),
    ] {
        let response = server.client.post(server.url(&path)).send().await.unwrap();
        assert_eq!(response.status(), 401, "{path}");
    }
}

/// Test servers do not run background monitors unless asked: lists carry no sizes, and nothing
/// can be re-measured.
#[tokio::test]
async fn a_server_without_the_monitor_lists_no_sizes() {
    let server = TestServer::spawn(fake::factory(FakeHarness::new(Completes))).await;
    let project = server.create_project("unmonitored").await;
    git::init_repo_with_commit(project.dir.path());
    let owner = start_thread(&server, project.id, true).await;
    let listed = list(&server, project.id).await;
    assert!(listed.get("checkout_size").is_none(), "{listed:#}");
    assert!(summary(&listed, owner).get("worktree_size").is_none());
    assert_eq!(refresh_thread(&server, project.id, owner).await, 503);
    assert_eq!(refresh_checkout(&server, project.id).await, 503);
}

#[tokio::test]
async fn sizes_ride_on_the_thread_list() {
    let (server, project) = monitored_repository(TICK).await;
    let shared = start_thread(&server, project.id, false).await;
    let owner = start_thread(&server, project.id, true).await;
    let archived = start_thread(&server, project.id, true).await;
    // A sub-agent works in its owner's worktree and has no size of its own.
    let helper = derived_thread(
        &server,
        project.id,
        owner,
        ThreadKind::Subagent,
        Some(owner),
    )
    .await;
    let store = server.store();
    let mut file = store
        .load_thread(project.id, archived)
        .await
        .unwrap()
        .unwrap();
    file.archived = true;
    store.save_thread(project.id, &file).await.unwrap();
    let listed = wait_for_list(&server, project.id, "every workspace measured", |listed| {
        measured(&listed["checkout_size"])
            && [owner, archived]
                .iter()
                .all(|thread| measured(&summary(listed, *thread)["worktree_size"]))
    })
    .await;
    let checkout = &listed["checkout_size"];
    let top_level = std::fs::canonicalize(project.dir.path()).unwrap();
    assert_eq!(checkout["path"], top_level.to_str().unwrap());
    assert!(checkout["bytes"].as_u64().unwrap() > 0);
    assert!(checkout["error"].is_null());
    assert!(checkout["measured_at"].is_string());
    assert_eq!(checkout["measured_at"], checkout["attempted_at"]);
    for thread in [shared, helper] {
        assert!(
            summary(&listed, thread).get("worktree_size").is_none(),
            "{thread} works in a workspace it does not hold"
        );
    }
    for thread in [owner, archived] {
        let size = &summary(&listed, thread)["worktree_size"];
        assert_eq!(
            size["path"],
            worktree_dir(&server, project.id, thread).await
        );
        assert!(size["bytes"].as_u64().unwrap() > 0);
    }
    assert!(summary(&listed, archived)["archived"].as_bool().unwrap());

    // An archived worktree keeps its space and is measured again on request (R5).
    let before = summary(&listed, archived)["worktree_size"].clone();
    let dir = worktree_dir(&server, project.id, archived).await;
    std::fs::write(
        std::path::Path::new(&dir).join("grown.bin"),
        vec![7u8; 1 << 20],
    )
    .unwrap();
    assert_eq!(refresh_thread(&server, project.id, archived).await, 202);
    let listed = wait_for_list(
        &server,
        project.id,
        "the archived worktree grew",
        |listed| {
            let size = &summary(listed, archived)["worktree_size"];
            size["bytes"].as_u64() > before["bytes"].as_u64()
        },
    )
    .await;
    let after = &summary(&listed, archived)["worktree_size"];
    assert!(after["bytes"].as_u64().unwrap() >= before["bytes"].as_u64().unwrap() + (1 << 20));
    assert_ne!(after["measured_at"], before["measured_at"]);
}

#[tokio::test]
async fn remeasure_requests_resolve_entities_and_refuse_the_rest() {
    let (server, project) = monitored_repository(TICK).await;
    let shared = start_thread(&server, project.id, false).await;
    let owner = start_thread(&server, project.id, true).await;
    let helper = derived_thread(
        &server,
        project.id,
        owner,
        ThreadKind::Subagent,
        Some(owner),
    )
    .await;
    let orphan = derived_thread(&server, project.id, owner, ThreadKind::Orphan, None).await;
    let other = server.create_project("other").await;
    // A repository of its own, so its checkout walk does not climb to whatever encloses `TMPDIR`.
    git::init_repo_with_commit(other.dir.path());
    // Listed as "not measured yet" before the monitor catalogues it; measured, it certainly is.
    wait_for_list(&server, project.id, "the worktree measured", |listed| {
        measured(&summary(listed, owner)["worktree_size"])
    })
    .await;
    let checkout_measured = |listed: &Value| measured(&listed["checkout_size"]);
    wait_for_list(
        &server,
        other.id,
        "the other checkout measured",
        checkout_measured,
    )
    .await;

    // Each request re-measures the workspace the thread works in, and only that one: a requested
    // walk always moves its `attempted_at`, and nothing else moves it here.
    let attempts = |listed: &Value| {
        (
            summary(listed, owner)["worktree_size"]["attempted_at"].clone(),
            listed["checkout_size"]["attempted_at"].clone(),
        )
    };
    for (thread, worktree_moves) in [(helper, true), (shared, false), (owner, true)] {
        let (worktree, checkout) = attempts(&list(&server, project.id).await);
        assert_eq!(
            refresh_thread(&server, project.id, thread).await,
            202,
            "{thread}"
        );
        let listed = wait_for_list(&server, project.id, "the request answered", |listed| {
            attempts(listed) != (worktree.clone(), checkout.clone())
        })
        .await;
        let (worktree_after, checkout_after) = attempts(&listed);
        assert_eq!(worktree_after != worktree, worktree_moves, "{thread}");
        assert_eq!(checkout_after != checkout, !worktree_moves, "{thread}");
    }
    assert_eq!(refresh_checkout(&server, project.id).await, 202);

    assert_eq!(refresh_checkout(&server, ProjectId::new()).await, 404);
    assert_eq!(refresh_thread(&server, ProjectId::new(), owner).await, 404);
    assert_eq!(
        refresh_thread(&server, project.id, ThreadId::new()).await,
        404
    );
    assert_eq!(refresh_thread(&server, other.id, owner).await, 404);
    assert_eq!(refresh_thread(&server, project.id, orphan).await, 404);
}

/// The monitor catalogues threads on its tick; until then a new worktree cannot be re-measured,
/// and the list shows it as not measured yet.
#[tokio::test]
async fn a_worktree_not_catalogued_yet_cannot_be_remeasured() {
    let (server, project) = monitored_repository(Duration::from_secs(3600)).await;
    // The only tick ran when the server started, long before this thread's worktree was added.
    let owner = start_thread(&server, project.id, true).await;
    let listed = list(&server, project.id).await;
    let size = &summary(&listed, owner)["worktree_size"];
    assert!(
        size["bytes"].is_null() && size["measured_at"].is_null(),
        "{size:#}"
    );
    assert_eq!(refresh_thread(&server, project.id, owner).await, 404);
}

#[tokio::test]
async fn a_websocket_client_hears_when_a_size_is_published() {
    let (server, project) = monitored_repository(TICK).await;
    let before = wait_for_list(&server, project.id, "the checkout measured", |listed| {
        measured(&listed["checkout_size"])
    })
    .await["checkout_size"]
        .clone();
    // One root, one walk: its invalidation went out with its table, so nothing is pending and what
    // arrives now was caused by the request below.
    let mut ws = server.ws().await;
    assert_eq!(refresh_checkout(&server, project.id).await, 202);
    let heard = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(Ok(message)) = ws.next().await {
            if let tokio_tungstenite::tungstenite::Message::Text(text) = message
                && let Ok(ServerMessage::ThreadCatalogChanged) = serde_json::from_str(&text)
            {
                return true;
            }
        }
        false
    })
    .await;
    assert_eq!(heard, Ok(true), "the invalidation arrives");
    // A requested walk publishes even an unchanged size, with the time of its attempt.
    let after = list(&server, project.id).await["checkout_size"].clone();
    assert_ne!(after["attempted_at"], before["attempted_at"]);
}

#[tokio::test]
async fn a_refresh_during_shutdown_is_unavailable() {
    let (server, project) = monitored_repository(TICK).await;
    wait_for_list(&server, project.id, "the checkout measured", |listed| {
        measured(&listed["checkout_size"])
    })
    .await;
    assert_eq!(refresh_checkout(&server, project.id).await, 202);

    server.state.shutdown.trigger();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let status = refresh_checkout(&server, project.id).await;
        if status == 503 {
            break;
        }
        // Accepted until the monitor task has stopped.
        assert_eq!(status, 202);
        assert!(
            tokio::time::Instant::now() < deadline,
            "the monitor never stopped"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
