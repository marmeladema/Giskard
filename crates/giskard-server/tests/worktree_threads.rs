//! Starting a thread in its own Git worktree, end to end over HTTP.
//!
//! The unit of interest is where the harness is opened: a thread created with the `worktree` Git
//! strategy must be opened against the worktree rather than the project's checkout, and must still
//! be after a restart. Everything here therefore records the workspace root the harness was handed.

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ItemId, ProjectId, ThreadId, TurnId};
use giskard_core::item::{
    FileChangeEntry, FileChangeKind, Item, ItemPayload, SubagentAction, SubagentLink,
};
use giskard_core::token::TokenUsage;
use giskard_core::turn::{TurnStatus, TurnStatusKind};
use giskard_persist::store::ThreadGitWorkspace;
use giskard_proto::{ClientMessage, ServerMessage};
use giskard_testenv::driver::DriverProbe;
use giskard_testenv::fake::{self, Call, FakeCore, FakeHarness, Script, TurnCall, caps};
use giskard_testenv::server::wait_for_thread_deletion;
use giskard_testenv::{TestProject, TestServer, git, ws};
use tokio::sync::Mutex;

/// Saving a plan writes a file into the workspace and then offers it back as a link. For an
/// isolated thread that has to be the worktree: writing to the project's checkout would put the
/// plan outside the tree the agent works in, and the link offered afterwards would read a file that
/// is not there.
#[tokio::test]
async fn a_plan_saved_from_an_isolated_thread_lands_in_its_worktree() {
    let server = start(/*git_repo*/ true).await;
    server
        .harness
        .script
        .agent_says
        .lock()
        .await
        .replace("## Step one\n\nRefactor the auth module.".to_string());
    let (_, body) = server
        .start_thread_in_mode("Plan the work", true, "plan")
        .await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap()
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .unwrap();
    server.wait_until_idle(thread_id).await;

    let mut ws = server.server.ws().await;
    use futures_util::SinkExt;
    for message in [
        giskard_proto::ClientMessage::Subscribe {
            thread_id,
            since: None,
        },
        giskard_proto::ClientMessage::SavePlan {
            thread_id,
            path: "docs/plan.md".into(),
        },
    ] {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&message).unwrap().into(),
        ))
        .await
        .unwrap();
    }

    let in_worktree = Path::new(&worktree.path).join("docs/plan.md");
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while !in_worktree.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the plan was never written into the thread's worktree"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
    assert!(
        std::fs::read_to_string(&in_worktree)
            .unwrap()
            .contains("Refactor the auth module"),
        "the worktree's copy must hold the plan"
    );
    assert!(
        !server.project.dir.path().join("docs/plan.md").exists(),
        "nothing may be written into the project's checkout"
    );
}

/// The file endpoints already name their thread; isolation is what makes that answer differ. A
/// worktree holds the same paths as the project's checkout with different contents in them, so a
/// read resolved against the wrong one succeeds and returns the wrong file — the `200` that looks
/// like it worked.
#[tokio::test]
async fn file_reads_come_from_the_threads_own_worktree() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap()
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .unwrap();

    // The same path in both trees, holding different text.
    std::fs::write(
        Path::new(&worktree.path).join("shared.rs"),
        "fn agent() {}\n",
    )
    .unwrap();
    std::fs::write(
        server.project.dir.path().join("shared.rs"),
        "fn user() {}\n",
    )
    .unwrap();
    // And a file that exists only in the worktree, which must be readable rather than a 404.
    std::fs::write(
        Path::new(&worktree.path).join("agent-only.rs"),
        "fn only_here() {}\n",
    )
    .unwrap();

    let shared = server.file_response("raw", thread_id, "shared.rs").await;
    assert!(shared.status().is_success());
    assert_eq!(
        shared.text().await.unwrap(),
        "fn agent() {}\n",
        "the thread's own copy, not the project's"
    );

    let only = server
        .file_response("raw", thread_id, "agent-only.rs")
        .await;
    assert!(only.status().is_success());
    assert_eq!(only.text().await.unwrap(), "fn only_here() {}\n");

    // A path that exists only in the worktree is also linkifiable, which it cannot be when
    // existence is checked against the project.
    let links: serde_json::Value = server
        .server
        .client
        .post(format!(
            "{}/api/projects/{}/threads/{thread_id}/linkify",
            server.server.base, server.project_id
        ))
        .header("cookie", &server.server.cookie)
        .json(&serde_json::json!({ "text": "see agent-only.rs for the fix" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let paths: Vec<String> = links["links"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|l| l["path"].as_str().map(str::to_string))
        .collect();
    assert!(
        paths.contains(&"agent-only.rs".to_string()),
        "a file that exists only in the worktree must still linkify: {paths:?}"
    );
}

/// The point of an enum over a flag: a strategy this server does not implement is refused, not
/// quietly downgraded to the shared checkout. A thread started in the project's own tree when the
/// client asked for an isolated one looks like it worked, which is the failure mode worth paying an
/// error for. Omitting the field entirely is the other half — that is an ordinary thread, unchanged.
#[tokio::test]
async fn an_unknown_git_strategy_is_refused_and_an_absent_one_is_an_ordinary_thread() {
    let server = start(/*git_repo*/ true).await;

    let refused = server
        .start_thread_with_git_strategy("Isolate this work", serde_json::json!("git_isolate"))
        .await;
    assert!(
        refused.0.is_client_error(),
        "an unimplemented strategy must be refused, got {}: {}",
        refused.0,
        refused.1
    );

    let (status, body) = server
        .start_thread_with_git_strategy("Just work here", serde_json::Value::Null)
        .await;
    assert!(
        status.is_success(),
        "an absent strategy is the default: {body}"
    );
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    assert!(
        server
            .server
            .state
            .store
            .load_thread(server.project_id, thread_id)
            .await
            .unwrap()
            .unwrap()
            .git_workspace
            .and_then(|ws| ws.as_worktree().cloned())
            .is_none(),
        "no worktree is created for a thread that did not ask for one"
    );
}

/// Records the workspace root every thread is opened against, which is the whole point of the
/// feature: the cwd the agent works in.
#[derive(Default)]
struct RecordingScript {
    /// When set, the next turn reports having spawned a sub-agent with this native id, which is what
    /// drives the registry to materialize a linked thread the way Codex does.
    spawns_subagent: Mutex<Option<String>>,
    /// When set, every turn emits this as agent text. Plan extraction reads the persisted history,
    /// so a turn that streams nothing leaves nothing to save.
    agent_says: Mutex<Option<String>>,
}

#[async_trait::async_trait]
impl Script for RecordingScript {
    fn capabilities(&self) -> giskard_harness::HarnessCapabilities {
        caps::RESUMABLE
    }

    fn native_thread_id(&self, thread: ThreadId) -> String {
        format!("native-{thread}")
    }

    async fn start_turn(&self, _core: &FakeCore, call: &TurnCall) -> Result<(), HarnessError> {
        // Complete the turn immediately. A turn that never ends holds the thread's turn gate, and
        // every lifecycle operation these tests drive — delete above all — refuses a live thread.
        // Cloned out and the guard dropped before the awaits below: a `std` mutex must not be held
        // across one, and a `Sender` clone is all this needs.
        call.log.append(AgentEvent::TurnStarted {
            thread: call.thread,
            turn: call.turn,
        });
        if let Some(text) = self.agent_says.lock().await.clone() {
            call.log.append(AgentEvent::ItemCompleted {
                thread: call.thread,
                turn: call.turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: format!("say_{}", call.turn),
                    payload: ItemPayload::AgentMessage { text },
                    created_at: chrono::Utc::now(),
                },
            });
        }
        if let Some(child) = self.spawns_subagent.lock().await.take() {
            call.log.append(AgentEvent::ItemCompleted {
                thread: call.thread,
                turn: call.turn,
                item: Item {
                    id: ItemId::new(),
                    harness_item_id: format!("spawn_{}", call.turn),
                    payload: ItemPayload::ToolCall {
                        description: None,
                        name: "spawn_subagent".into(),
                        input: serde_json::json!({}),
                        output: None,
                        server: None,
                        status: Some("completed".into()),
                        metadata: None,
                        subagent: Some(SubagentLink {
                            harness_thread_id: child,
                            path: Some("reviewer".into()),
                            initial_prompt: Some("review the change".into()),
                            action: SubagentAction::Spawned,
                            // Pending, not completed: a child that is still running is the one
                            // the monitor attaches to, which is the route being covered.
                            status: Some(giskard_core::item::SubagentStatus::Pending),
                            message: None,
                        }),
                        error: None,
                        duration_ms: None,
                    },
                    created_at: chrono::Utc::now(),
                },
            });
        }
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

struct Harnessed {
    server: TestServer,
    project: TestProject,
    harness: Arc<FakeHarness<RecordingScript>>,
    probe: DriverProbe,
    project_id: ProjectId,
}

/// A server whose single project is a real Git repository with one commit.
async fn start(git_repo: bool) -> Harnessed {
    let harness = FakeHarness::new(RecordingScript::default());
    let (sink, probe) = giskard_testenv::driver::probe();
    let server = TestServer::builder(fake::factory(harness.clone()))
        .driver_events(sink)
        .start()
        .await;
    let project = server.create_project("worktree-test").await;
    if git_repo {
        git::init_repo_with_commit(project.dir.path());
    }
    let project_id = project.id;

    Harnessed {
        server,
        project,
        harness,
        probe,
        project_id,
    }
}

impl Harnessed {
    /// Send whatever the caller wants as `git_strategy`, including a value the server should
    /// reject. `Null` omits the field, which is how an ordinary client starts an ordinary thread.
    async fn start_thread_with_git_strategy(
        &self,
        text: &str,
        git_strategy: serde_json::Value,
    ) -> (reqwest::StatusCode, String) {
        let mut body = serde_json::json!({
            "text": text,
            "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
            "mode": "build",
            "permission_preset": "ask_first",
        });
        if !git_strategy.is_null() {
            body["git_strategy"] = git_strategy;
        }
        let response = self
            .server
            .client
            .post(format!(
                "{}/api/projects/{}/threads/start",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.text().await.unwrap_or_default())
    }

    async fn start_thread_in_mode(
        &self,
        text: &str,
        worktree: bool,
        mode: &str,
    ) -> (reqwest::StatusCode, String) {
        let response = self
            .server
            .client
            .post(format!(
                "{}/api/projects/{}/threads/start",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .json(&serde_json::json!({
                "text": text,
                "model_ref": {"provider": "openai", "model": "gpt-5.5", "reasoning_effort": null},
                "mode": mode,
                "permission_preset": "ask_first",
                "git_strategy": if worktree { "worktree" } else { "shared" },
            }))
            .send()
            .await
            .unwrap();
        let status = response.status();
        (status, response.text().await.unwrap_or_default())
    }

    async fn start_thread(&self, text: &str, worktree: bool) -> (reqwest::StatusCode, String) {
        self.start_thread_in_mode(text, worktree, "build").await
    }
    async fn file_response(
        &self,
        kind: &str,
        thread_id: ThreadId,
        path: &str,
    ) -> reqwest::Response {
        self.server
            .client
            .get(format!(
                "{}/api/projects/{}/threads/{thread_id}/{kind}?path={path}",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .send()
            .await
            .unwrap()
    }

    async fn workspace_roots(&self) -> Vec<String> {
        self.harness
            .core
            .calls()
            .iter()
            .filter_map(|call| match call {
                Call::Open { workspace_root, .. } | Call::Claim { workspace_root, .. } => {
                    Some(workspace_root.to_string_lossy().into_owned())
                }
                _ => None,
            })
            .collect()
    }

    async fn thread_summaries(&self) -> serde_json::Value {
        self.server
            .client
            .get(format!(
                "{}/api/projects/{}/threads",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    /// Persist a sub-agent under `parent`, the way the registry materializes one from linked
    /// activity: same project and model, no worktree record of its own.
    async fn persist_subagent(&self, parent: ThreadId) -> ThreadId {
        let mut file = self
            .server
            .state
            .store
            .load_thread(self.project_id, parent)
            .await
            .unwrap()
            .unwrap();
        let id = ThreadId::new();
        file.id = id;
        file.title = format!("Sub-agent of {parent}");
        file.harness_thread_id = format!("scripted_{id}");
        file.parent_thread_id = Some(parent);
        file.kind = giskard_core::thread::ThreadKind::Subagent;
        file.git_workspace = None;
        self.server
            .state
            .store
            .save_thread(self.project_id, &file)
            .await
            .unwrap();
        id
    }

    /// Wait for the turn started with the thread to finish, since every lifecycle operation
    /// refuses a live thread.
    async fn wait_until_idle(&self, thread_id: ThreadId) {
        let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
        while self
            .server
            .state
            .registry
            .thread_has_active_turn(thread_id)
            .await
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the thread's first turn never completed"
            );
            tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
        }
    }

    /// Rewrite the persisted worktree record, which is how these tests put Git in a state it cannot
    /// answer for without breaking the whole fixture.
    async fn repoint_worktree(&self, thread_id: ThreadId, path: &str, repo_root: &str) {
        let mut file = self
            .server
            .state
            .store
            .load_thread(self.project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        let mut worktree = file
            .git_workspace
            .as_ref()
            .and_then(|ws| ws.as_worktree().cloned())
            .expect("the thread records a worktree");
        worktree.path = path.to_string();
        worktree.repo_root = repo_root.to_string();
        file.git_workspace = Some(ThreadGitWorkspace::Worktree(worktree));
        self.server
            .state
            .store
            .save_thread(self.project_id, &file)
            .await
            .unwrap();
    }

    async fn worktree_of(&self, thread_id: ThreadId) -> giskard_persist::store::ThreadWorktree {
        self.server
            .state
            .store
            .load_thread(self.project_id, thread_id)
            .await
            .unwrap()
            .unwrap()
            .git_workspace
            .and_then(|ws| ws.as_worktree().cloned())
            .expect("the thread records its worktree")
    }

    /// `DELETE` and wait for the background cascade: `None` once the thread is gone, `Some` with
    /// the record a failed or cancelled deletion left behind.
    async fn delete_thread_and_wait(
        &self,
        thread_id: ThreadId,
        force: bool,
    ) -> Option<giskard_proto::ThreadDeletionProgress> {
        let response = self.delete_thread(thread_id, force).await;
        assert_eq!(response.status(), 202);
        wait_for_thread_deletion(
            &self.server.client,
            &self.server.base,
            &self.server.cookie,
            self.project_id,
            thread_id,
        )
        .await
    }

    async fn delete_thread(&self, thread_id: ThreadId, force: bool) -> reqwest::Response {
        let query = if force { "?force=true" } else { "" };
        self.server
            .client
            .delete(format!(
                "{}/api/projects/{}/threads/{thread_id}{query}",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .send()
            .await
            .unwrap()
    }

    async fn git_status_response(&self, thread_id: ThreadId) -> reqwest::Response {
        self.server
            .client
            .get(format!(
                "{}/api/projects/{}/git/status?thread_id={thread_id}",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .send()
            .await
            .unwrap()
    }

    async fn git_status(&self, thread_id: Option<ThreadId>) -> serde_json::Value {
        let scope = thread_id
            .map(|id| format!("?thread_id={id}"))
            .unwrap_or_default();
        self.server
            .client
            .get(format!(
                "{}/api/projects/{}/git/status{scope}",
                self.server.base, self.project_id
            ))
            .header("cookie", &self.server.cookie)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
}

/// The sub-agent the registry materialized under `parent`, once it lands on disk.
async fn children_of(server: &Harnessed, parent: ThreadId) -> Vec<ThreadId> {
    let mut children = Vec::new();
    for thread_id in server
        .server
        .state
        .store
        .list_threads(server.project_id)
        .await
        .unwrap()
    {
        let Some(thread) = server
            .server
            .state
            .store
            .load_thread(server.project_id, thread_id)
            .await
            .unwrap()
        else {
            continue;
        };
        if thread.parent_thread_id == Some(parent) {
            children.push(thread_id);
        }
    }
    children
}

fn branch_exists(repo: &Path, branch: &str) -> bool {
    !String::from_utf8_lossy(
        &Command::new("git")
            .current_dir(repo)
            .args(["branch", "--list", branch])
            .output()
            .expect("run git")
            .stdout,
    )
    .trim()
    .is_empty()
}

fn paths_in(status: &serde_json::Value) -> Vec<String> {
    status["files"]
        .as_array()
        .map(|files| {
            files
                .iter()
                .filter_map(|f| f["path"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The commits the Git line lists are resolved against a *ref*, on every read, and this is the
/// reason why. The obvious alternative is the commit a thread branched from, which the worktree
/// record already stores — and a rebase onto a newer base leaves it behind. Because it stays an
/// ancestor of the rewritten HEAD the range does not fail, it silently grows: measured here, the
/// stored-commit range reports five commits for a branch that wrote two, and lists the three the
/// base gained as the branch's own work.
///
/// Driven against a real repository through the route, because the failure is entirely in what Git
/// reports for a rewritten history; a mock would only assert the assumption back.
#[tokio::test]
async fn branch_commits_survive_a_rebase_onto_a_newer_base() {
    let server = start(true).await;
    let repo = server.project.dir.path();

    // A base with a remote-tracking ref, as a cloned repository would have. `git init` writes no
    // such ref, so without it the branch below would be its own base.
    git::run(repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
    let branched_from = stdout_of(&git::run(repo, &["rev-parse", "HEAD"]));

    git::run(repo, &["checkout", "-q", "-b", "feature"]);
    for name in ["one", "two"] {
        std::fs::write(repo.join(format!("feature-{name}.txt")), "work\n").unwrap();
        git::run(repo, &["add", "."]);
        git::run(repo, &["commit", "-qm", &format!("Feature work {name}")]);
    }

    let before = server.git_status(None).await;
    assert_eq!(before["base"].as_str(), Some("origin/main"));
    assert_eq!(before["commit_count"].as_u64(), Some(2));

    // The base moves on, the way `main` does while a branch is open, and the branch is rebased onto
    // it — which rewrites both of its commits.
    git::run(repo, &["checkout", "-q", "main"]);
    for step in ["one", "two", "three"] {
        std::fs::write(repo.join(format!("base-{step}.txt")), "base\n").unwrap();
        git::run(repo, &["add", "."]);
        git::run(repo, &["commit", "-qm", &format!("Base work {step}")]);
    }
    git::run(repo, &["update-ref", "refs/remotes/origin/main", "main"]);
    git::run(repo, &["checkout", "-q", "feature"]);
    git::run(repo, &["rebase", "-q", "origin/main"]);

    // What the stored branch point would now claim, and why it is not used.
    let stale = stdout_of(&git::run(
        repo,
        &["rev-list", "--count", &format!("{branched_from}..HEAD")],
    ));
    assert_eq!(
        stale, "5",
        "the branch point should have gone stale, or this test proves nothing"
    );

    let after = server.git_status(None).await;
    assert_eq!(after["base"].as_str(), Some("origin/main"));
    assert_eq!(
        after["commit_count"].as_u64(),
        Some(2),
        "the branch wrote two commits; the base's three are not its work"
    );
    let titles: Vec<&str> = after["commits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|commit| commit["title"].as_str().unwrap())
        .collect();
    assert_eq!(titles, vec!["Feature work two", "Feature work one"]);
}

/// The fork-distance ranking decides between the remote and local forms of *one* name, never
/// between different names. Ranking across names lets a long-diverged `develop` beat `main` on a
/// repository that has both, and report the branch as hundreds of commits deep on a base it never
/// sat on.
#[tokio::test]
async fn a_diverged_branch_of_another_name_does_not_become_the_base() {
    let server = start(true).await;
    let repo = server.project.dir.path();
    git::run(repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);

    // `develop` leaves early and goes its own way, so it forks further from HEAD than `main` does.
    git::run(repo, &["branch", "develop"]);
    git::run(repo, &["checkout", "-q", "develop"]);
    std::fs::write(repo.join("develop-only.txt"), "elsewhere\n").unwrap();
    git::run(repo, &["add", "."]);
    git::run(repo, &["commit", "-qm", "Work only on develop"]);
    git::run(repo, &["checkout", "-q", "main"]);

    std::fs::write(repo.join("feature.txt"), "work\n").unwrap();
    git::run(repo, &["add", "."]);
    git::run(repo, &["commit", "-qm", "Work on main"]);

    let status = server.git_status(None).await;
    assert_eq!(
        status["base"].as_str(),
        Some("origin/main"),
        "a diverged branch of another name must not win the ranking: {status}"
    );
    assert_eq!(status["commit_count"].as_u64(), Some(1));
}

/// A repository whose default branch is not one of the conventional names still gets a base. The
/// candidate patterns cannot ask for a name nobody knows yet, so the remote's own default — which
/// `refs/remotes/origin/HEAD` names — has to be admitted after the fact. Without that the whole
/// section is silently absent on such a repository, which is the worst shape a failure can take.
#[tokio::test]
async fn the_remotes_own_default_is_honoured_whatever_it_is_called() {
    let server = start(true).await;
    let repo = server.project.dir.path();

    // `dev` is the default here, and it is deliberately none of main/master/develop/trunk.
    git::run(repo, &["branch", "-m", "dev"]);
    git::run(repo, &["update-ref", "refs/remotes/origin/dev", "HEAD"]);
    git::run(
        repo,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/dev",
        ],
    );

    git::run(repo, &["checkout", "-q", "-b", "feature"]);
    std::fs::write(repo.join("feature.txt"), "work\n").unwrap();
    git::run(repo, &["add", "."]);
    git::run(repo, &["commit", "-qm", "Feature work"]);

    let status = server.git_status(None).await;
    assert_eq!(
        status["base"].as_str(),
        Some("origin/dev"),
        "the remote's own default was not honoured: {status}"
    );
    assert_eq!(status["commit_count"].as_u64(), Some(1));
}

/// On the base branch itself there is nothing on top of the base, so the section is absent rather
/// than empty — and the rest of the status is unaffected.
#[tokio::test]
async fn a_branch_with_nothing_above_its_base_lists_no_commits() {
    let server = start(true).await;
    let repo = server.project.dir.path();
    git::run(repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);

    let status = server.git_status(None).await;
    assert!(status["is_repository"].as_bool().unwrap());
    assert!(
        status.get("commits").is_none(),
        "commits should be absent, not empty: {status}"
    );
    assert!(status.get("commit_count").is_none());
    assert!(status.get("base").is_none());
}

fn stdout_of(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

#[tokio::test]
async fn a_thread_started_with_worktree_runs_in_it() {
    let server = start(/*git_repo*/ true).await;

    let (status, body) = server.start_thread("Isolate this work", true).await;
    assert_eq!(status, 200, "start failed: {body}");
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();

    let thread = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap();
    let worktree = thread
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .expect("the thread records its worktree");
    assert_eq!(
        worktree.branch,
        giskard_server::worktree::branch_name(thread_id)
    );
    assert!(Path::new(&worktree.path).join("README.md").is_file());

    // The whole point: the harness works in the worktree, not the project's checkout.
    assert_eq!(server.workspace_roots().await, vec![worktree.path.clone()]);
    let listed = server.thread_summaries().await;
    let thread_id_string = thread_id.to_string();
    let summary = listed["threads"]
        .as_array()
        .unwrap()
        .iter()
        .find(|thread| thread["id"].as_str() == Some(thread_id_string.as_str()))
        .expect("started thread appears in list");
    assert_eq!(
        summary["workspace_root"].as_str(),
        Some(worktree.path.as_str()),
        "thread summaries must expose the workspace root the browser strips from file-change paths"
    );
    assert!(
        !worktree
            .path
            .starts_with(&server.project.dir.path().to_string_lossy().to_string()),
        "the worktree must not be a sibling of the project directory"
    );
}

#[tokio::test]
async fn a_thread_started_without_the_flag_is_unchanged() {
    let server = start(/*git_repo*/ true).await;

    let (status, body) = server.start_thread("Ordinary thread", false).await;
    assert_eq!(status, 200, "start failed: {body}");
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();

    let thread = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap();
    assert!(thread.git_workspace.is_none());
    assert_eq!(
        server.workspace_roots().await,
        vec![server.project.dir.path().to_string_lossy().to_string()]
    );
}

/// Isolation that quietly does not happen is worse than an error: the UI would show a worktree
/// thread that is editing the user's checkout.
#[tokio::test]
async fn a_project_that_is_not_a_repository_fails_instead_of_falling_back() {
    let server = start(/*git_repo*/ false).await;

    let (status, body) = server.start_thread("Isolate this work", true).await;

    assert_eq!(status, 400, "expected a refusal, got {status}: {body}");
    assert!(
        body.contains("not a Git repository"),
        "the error must explain why isolation was impossible, got {body}"
    );
    assert!(
        server.workspace_roots().await.is_empty(),
        "no thread may be opened when its worktree could not be created"
    );
    assert_eq!(
        server
            .server
            .state
            .store
            .list_threads(server.project_id)
            .await
            .unwrap()
            .len(),
        0,
        "a failed start must leave no thread behind"
    );
}

/// Resume is the path that matters after a restart: reading the project's workspace here would
/// silently drop the thread back into the user's checkout, with nothing in the UI to say so.
#[tokio::test]
async fn reopening_an_isolated_thread_returns_to_its_worktree() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree_path = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap()
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .unwrap()
        .path;

    // A second server over the same data directory: the restart, with nothing in memory.
    let (restarted, base, cookie, _probe) = restart(&server).await;
    let response = server
        .server
        .client
        .post(format!("{base}/api/projects/{}/threads", server.project_id))
        .header("cookie", &cookie)
        .json(&serde_json::json!({ "thread_id": thread_id }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    assert_eq!(
        workspace_roots(&restarted),
        vec![worktree_path],
        "the reopen must land in the thread's worktree, not the project's checkout"
    );
}

/// Deleting a thread takes its worktree and the branch it started on with it — that branch is
/// Giskard's own scaffolding, and leaving it would strand a ref nothing points to any more.
#[tokio::test]
async fn deleting_a_thread_removes_its_worktree_and_branch() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(thread_id).await;
    server.wait_until_idle(thread_id).await;

    assert_eq!(
        server
            .delete_thread_and_wait(thread_id, /*force*/ false)
            .await,
        None
    );

    assert!(!Path::new(&worktree.path).exists());
    assert!(
        !branch_exists(server.project.dir.path(), &worktree.branch),
        "the thread's branch outlived the thread that owned it"
    );
}

/// A worktree the user removed by hand is still registered with Git, and a registered worktree
/// holds its branch. Deleting the thread has to finish the job rather than leave a branch nothing
/// can remove — which means still asking Git to remove a checkout that is already gone.
#[tokio::test]
async fn deleting_a_thread_whose_worktree_vanished_still_clears_its_branch() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(thread_id).await;
    server.wait_until_idle(thread_id).await;
    std::fs::remove_dir_all(&worktree.path).unwrap();

    assert_eq!(
        server
            .delete_thread_and_wait(thread_id, /*force*/ false)
            .await,
        None
    );

    assert!(
        !branch_exists(server.project.dir.path(), &worktree.branch),
        "the branch survived a worktree that was already gone"
    );
}

/// A worktree holding work that exists nowhere else is not deleted on a plain request: the
/// confirmation has to happen first, and the refusal names what is at stake.
#[tokio::test]
async fn deleting_a_thread_refuses_to_discard_work_without_confirmation() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(thread_id).await;
    server.wait_until_idle(thread_id).await;
    std::fs::write(
        Path::new(&worktree.path).join("in-progress.txt"),
        "not committed anywhere\n",
    )
    .unwrap();

    let refusal = server.delete_thread(thread_id, /*force*/ false).await;
    assert_eq!(refusal.status(), 409);
    let message = refusal.text().await.unwrap();
    assert!(
        message.contains("1 uncommitted change") && message.contains(&worktree.branch),
        "the refusal must name what would be destroyed, got: {message}"
    );
    assert!(
        Path::new(&worktree.path).exists(),
        "a refused deletion must leave the worktree alone"
    );

    // The card shows the same facts before asking, then confirms.
    let impact: serde_json::Value = server
        .server
        .client
        .get(format!(
            "{}/api/projects/{}/threads/{thread_id}/deletion-impact",
            server.server.base, server.project_id
        ))
        .header("cookie", &server.server.cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(impact["worktrees"][0]["uncommitted_changes"], 1);
    assert!(
        impact["worktrees"][0]["summary"]
            .as_str()
            .unwrap()
            .contains("uncommitted change")
    );

    assert_eq!(
        server
            .delete_thread_and_wait(thread_id, /*force*/ true)
            .await,
        None
    );
    assert!(!Path::new(&worktree.path).exists());
}

/// Commits are the other way work is lost, and they are invisible in the working tree: the branch
/// looks clean while holding the only copy of an afternoon.
#[tokio::test]
async fn deleting_a_thread_refuses_to_discard_commits_on_no_other_branch() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(thread_id).await;
    server.wait_until_idle(thread_id).await;
    let path = Path::new(&worktree.path);
    std::fs::write(path.join("committed.txt"), "work\n").unwrap();
    git::run(path, &["add", "committed.txt"]);
    git::run(path, &["commit", "-qm", "thread work"]);

    let refusal = server.delete_thread(thread_id, /*force*/ false).await;

    assert_eq!(refusal.status(), 409);
    let message = refusal.text().await.unwrap();
    assert!(
        message.contains("1 commit on no other ref"),
        "the refusal must name the commits at stake, got: {message}"
    );

    // Parked on a branch of the agent's own, the same commit is no longer at risk — and that branch
    // survives the deletion, because it is the user's now.
    git::run(path, &["branch", "agent/keep-this"]);
    assert_eq!(
        server
            .delete_thread_and_wait(thread_id, /*force*/ false)
            .await,
        None
    );
    assert!(branch_exists(server.project.dir.path(), "agent/keep-this"));
    assert!(!branch_exists(server.project.dir.path(), &worktree.branch));
}

/// Deleting a project is a project-scope decision the user has already confirmed, so it sweeps the
/// worktrees rather than refusing over one thread's unfinished work.
#[tokio::test]
async fn deleting_a_project_sweeps_its_worktrees() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(thread_id).await;
    server.wait_until_idle(thread_id).await;
    std::fs::write(
        Path::new(&worktree.path).join("in-progress.txt"),
        "not committed anywhere\n",
    )
    .unwrap();

    let response = server
        .server
        .client
        .delete(format!(
            "{}/api/projects/{}",
            server.server.base, server.project_id
        ))
        .header("cookie", &server.server.cookie)
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 204);
    assert!(!Path::new(&worktree.path).exists());
    assert!(!branch_exists(server.project.dir.path(), &worktree.branch));
}

/// The registry materializes a sub-agent the moment the parent's turn reports spawning one, and it
/// opens the child against a workspace of its own choosing. That has to be the parent's worktree:
/// the harness is already running the child there.
#[tokio::test]
async fn materializing_a_subagent_opens_it_in_its_parents_worktree() {
    let mut server = start(/*git_repo*/ true).await;
    server
        .harness
        .script
        .spawns_subagent
        .lock()
        .await
        .replace("native-child".to_string());
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(parent_id).await;

    server.probe.expect_child_of(parent_id).await;

    // The child's thread file lands before the harness open that records its workspace root, so
    // comparing straight away races the second open.
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    while server.workspace_roots().await.len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the sub-agent was never opened"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        server.workspace_roots().await,
        vec![worktree.path.clone(), worktree.path],
        "the parent and the sub-agent it spawned must be opened in the same worktree"
    );
}

/// After a restart nothing is attached, so the next report of activity on a sub-agent has to reopen
/// it — the other registry route into a child's workspace, and a cold one, where the cwd Giskard
/// sends is the cwd the harness uses.
#[tokio::test]
async fn reattaching_a_subagent_after_a_restart_uses_its_parents_worktree() {
    let mut server = start(/*git_repo*/ true).await;
    server
        .harness
        .script
        .spawns_subagent
        .lock()
        .await
        .replace("native-child".to_string());
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(parent_id).await;
    let child = server.probe.expect_child_of(parent_id).await;

    // A second server over the same data directory: the child is persisted but nothing is attached.
    let (restarted, base, cookie, mut probe) = restart(&server).await;
    restarted
        .script
        .spawns_subagent
        .lock()
        .await
        .replace("native-child".to_string());
    let addr = base.trim_start_matches("http://").parse().unwrap();
    let mut ws = ws::connect(addr, &cookie).await;
    use futures_util::SinkExt;
    for message in [
        giskard_proto::ClientMessage::Subscribe {
            thread_id: parent_id,
            since: None,
        },
        giskard_proto::ClientMessage::SendInput {
            thread_id: parent_id,
            text: "Ask the reviewer again".into(),
            attachments: Vec::new(),
            request_id: "send".into(),
        },
    ] {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&message).unwrap().into(),
        ))
        .await
        .unwrap();
    }

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        // Two opens: the parent on subscribe, then the child when its activity is reported.
        if restarted
            .core
            .count(|call| matches!(call, Call::Open { .. } | Call::Claim { .. }))
            >= 2
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the sub-agent was never reattached"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        workspace_roots(&restarted),
        vec![worktree.path.clone(), worktree.path],
        "reattaching a sub-agent must use the worktree it works in"
    );
    // The reattach must not have invented a second child.
    probe.expect_child_of(parent_id).await;
    assert_eq!(children_of(&server, parent_id).await, vec![child]);
}

/// Opening a sub-agent is the cold path — the one where the harness stops ignoring the cwd Giskard
/// sends and applies it. It is the moment the child would silently move out of the worktree its own
/// earlier work is in.
#[tokio::test]
async fn opening_a_subagent_attaches_in_its_parents_worktree() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(parent_id).await;
    server.wait_until_idle(parent_id).await;
    let child = server.persist_subagent(parent_id).await;
    // Drop the parent's own open, so what is asserted below is the sub-agent's.
    server.harness.core.clear_calls();

    let response = server
        .server
        .client
        .post(format!(
            "{}/api/projects/{}/threads",
            server.server.base, server.project_id
        ))
        .header("cookie", &server.server.cookie)
        .json(&serde_json::json!({ "thread_id": child }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);

    assert_eq!(
        server.workspace_roots().await,
        vec![worktree.path],
        "opening a sub-agent must attach in the worktree it works in"
    );
}

/// A sub-agent inherits its parent's worktree and cannot be deleted independently. Rejecting that
/// operation must leave both the child record and the parent's checkout and branch untouched.
#[tokio::test]
async fn deleting_a_subagent_is_rejected_without_touching_its_parents_worktree() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(parent_id).await;
    server.wait_until_idle(parent_id).await;
    let child = server.persist_subagent(parent_id).await;

    let response = server.delete_thread(child, /*force*/ false).await;
    assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
    assert!(
        server
            .server
            .state
            .store
            .load_thread(server.project_id, child)
            .await
            .unwrap()
            .is_some(),
        "rejected deletion removed the sub-agent record"
    );

    assert!(
        Path::new(&worktree.path).exists(),
        "the parent's checkout was removed with its sub-agent"
    );
    assert!(
        branch_exists(server.project.dir.path(), &worktree.branch),
        "the parent's branch was deleted with its sub-agent"
    );
}

/// The row above the composer has to describe the tree the agent is working in. Reading the
/// project's checkout for an isolated thread would report a branch and a change list belonging to
/// someone else, and would never move as the agent works.
#[tokio::test]
async fn git_status_reads_the_threads_own_workspace() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap()
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .unwrap();

    // Two workspaces, two different sets of changes.
    std::fs::write(
        Path::new(&worktree.path).join("agent-edit.txt"),
        "written by the agent\n",
    )
    .unwrap();
    std::fs::write(
        server.project.dir.path().join("user-edit.txt"),
        "written by the user\n",
    )
    .unwrap();

    let scoped = server.git_status(Some(thread_id)).await;
    assert_eq!(scoped["branch"].as_str(), Some(worktree.branch.as_str()));
    let scoped_paths = paths_in(&scoped);
    assert!(
        scoped_paths.contains(&"agent-edit.txt".to_string()),
        "the thread's own change is missing: {scoped_paths:?}"
    );
    assert!(
        !scoped_paths.contains(&"user-edit.txt".to_string()),
        "the project's change must not appear in the thread's status: {scoped_paths:?}"
    );

    // Without a thread the project's own workspace still answers, which is what a draft reads.
    let project = server.git_status(None).await;
    assert_eq!(project["branch"].as_str(), Some("main"));
    assert!(paths_in(&project).contains(&"user-edit.txt".to_string()));
}

/// A probe that cannot run must not read as "nothing would be lost". Deletion is forced and takes
/// the branch with it, so that answer is the one that authorises destroying work — and the thread's
/// own guard is the last thing standing between a broken Git and an unrecoverable delete.
///
/// Both probes are broken separately, because either one alone answering `0` on failure is enough
/// to wave a deletion through: the checkout is asked about uncommitted files, the repository about
/// commits reachable from no other ref.
#[tokio::test]
async fn deleting_a_thread_refuses_when_git_cannot_report_what_would_be_lost() {
    for break_the in ["checkout", "repository"] {
        let server = start(/*git_repo*/ true).await;
        let (_, body) = server.start_thread("Isolate this work", true).await;
        let started: serde_json::Value = serde_json::from_str(&body).unwrap();
        let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
        let worktree = server.worktree_of(thread_id).await;
        server.wait_until_idle(thread_id).await;

        // A directory that exists but is not a repository: Git runs and refuses, rather than the
        // path simply being absent, which is a definite "no work here" and not a failure.
        let elsewhere = tempfile::TempDir::new().unwrap();
        let elsewhere = elsewhere.path().to_string_lossy().into_owned();
        let (path, repo_root) = match break_the {
            "checkout" => (elsewhere.clone(), worktree.repo_root.clone()),
            _ => (worktree.path.clone(), elsewhere.clone()),
        };
        server.repoint_worktree(thread_id, &path, &repo_root).await;

        let impact = server
            .server
            .client
            .get(format!(
                "{}/api/projects/{}/threads/{thread_id}/deletion-impact",
                server.server.base, server.project_id
            ))
            .header("cookie", &server.server.cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(
            impact.status(),
            503,
            "with the {break_the} unreadable the card must be told the question could not be \
             answered, not told there is no risk"
        );

        let refused = server.delete_thread(thread_id, /*force*/ false).await;
        assert_eq!(refused.status(), 409, "broken {break_the}");
        let message = refused.text().await.unwrap();
        assert!(
            message.contains("could not check"),
            "the refusal must say why it refused: {message}"
        );
        assert!(
            server
                .server
                .state
                .store
                .load_thread(server.project_id, thread_id)
                .await
                .unwrap()
                .is_some(),
            "a refused deletion must leave the thread intact"
        );

        // The user can still say "delete it anyway", which is the whole point of keeping this a
        // refusal rather than a hard error.
        assert_eq!(
            server
                .delete_thread_and_wait(thread_id, /*force*/ true)
                .await,
            None,
            "forced delete, broken {break_the}"
        );
    }
}

/// Cleanup runs before the thread file does, because that file is the only record of where the
/// checkout and branch are. A cleanup that fails after it was deleted would strand both with
/// nothing left to find them by, so the deletion is refused and the thread kept for a retry.
#[tokio::test]
async fn a_thread_whose_worktree_cannot_be_removed_is_kept_so_the_delete_can_be_retried() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server.worktree_of(thread_id).await;
    server.wait_until_idle(thread_id).await;

    // Points at the project's own checkout: still a repository, so the impact probes answer
    // normally, but `git worktree remove` refuses a main working tree.
    let project_root = server.project.dir.path().to_string_lossy().into_owned();
    server
        .repoint_worktree(thread_id, &project_root, &worktree.repo_root)
        .await;

    // The preflight passes (the probes can read the checkout), so the request is accepted and
    // the failure arrives as the cascade's record rather than as the response.
    let failed = server
        .delete_thread_and_wait(thread_id, /*force*/ false)
        .await
        .expect("a worktree that will not come down must fail the deletion, not finish it");
    assert_eq!(failed.state, giskard_proto::ThreadDeletionState::Failed);
    assert_eq!(failed.deleted, 0);
    let message = failed.error.clone().unwrap_or_default();
    assert!(
        message.contains(&worktree.branch),
        "the refusal must name what was left behind: {message}"
    );
    assert!(
        server
            .server
            .state
            .store
            .load_thread(server.project_id, thread_id)
            .await
            .unwrap()
            .is_some(),
        "the thread must survive so the deletion can be retried"
    );
    assert!(
        Path::new(&project_root).exists(),
        "the refusal must not have removed anything"
    );

    assert_eq!(
        server
            .delete_thread_and_wait(thread_id, /*force*/ true)
            .await,
        None,
        "force must still get rid of a thread whose worktree will not come down"
    );
    assert!(
        server
            .server
            .state
            .store
            .load_thread(server.project_id, thread_id)
            .await
            .unwrap()
            .is_none()
    );
}

/// A sub-agent records no worktree of its own: the harness spawns it inside its parent's turn, so
/// it works in the parent's checkout. The row above the composer has to agree with that, or it
/// describes a tree the sub-agent never touched.
#[tokio::test]
async fn a_subagent_reads_the_worktree_of_the_thread_that_owns_it() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree = server
        .server
        .state
        .store
        .load_thread(server.project_id, parent_id)
        .await
        .unwrap()
        .unwrap()
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .unwrap();

    // A child and a grandchild, so the lookup has to walk the chain rather than peek at the
    // immediate parent.
    let child = server.persist_subagent(parent_id).await;
    let grandchild = server.persist_subagent(child).await;

    std::fs::write(
        Path::new(&worktree.path).join("agent-edit.txt"),
        "written in the worktree\n",
    )
    .unwrap();
    std::fs::write(
        server.project.dir.path().join("user-edit.txt"),
        "written by the user\n",
    )
    .unwrap();

    for descendant in [child, grandchild] {
        let status = server.git_status(Some(descendant)).await;
        assert_eq!(
            status["branch"].as_str(),
            Some(worktree.branch.as_str()),
            "a sub-agent must report the branch of the worktree it works in"
        );
        assert_eq!(
            status["worktree_thread_id"],
            parent_id.to_string(),
            "a sub-agent's status must name its workspace by the thread that owns the worktree"
        );
        let paths = paths_in(&status);
        assert!(
            paths.contains(&"agent-edit.txt".to_string()),
            "the worktree's change is missing for a sub-agent: {paths:?}"
        );
        assert!(
            !paths.contains(&"user-edit.txt".to_string()),
            "the project's change must not appear for a sub-agent: {paths:?}"
        );
    }
}

/// A sub-agent of an ordinary thread has no worktree anywhere in its chain, and must read the
/// project rather than inheriting someone else's.
#[tokio::test]
async fn a_subagent_of_an_ordinary_thread_reads_the_project() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Ordinary thread", false).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let child = server.persist_subagent(parent_id).await;

    std::fs::write(
        server.project.dir.path().join("user-edit.txt"),
        "written by the user\n",
    )
    .unwrap();

    let status = server.git_status(Some(child)).await;
    assert_eq!(status["branch"].as_str(), Some("main"));
    assert!(paths_in(&status).contains(&"user-edit.txt".to_string()));
    assert!(
        status.get("worktree_thread_id").is_none(),
        "the project's checkout belongs to no thread"
    );
}

fn completed(harness_item_id: &str, payload: ItemPayload) -> Item {
    Item {
        id: ItemId::new(),
        harness_item_id: harness_item_id.into(),
        payload,
        created_at: chrono::Utc::now(),
    }
}

fn shell_command(status: &str) -> ItemPayload {
    ItemPayload::CommandExecution {
        description: None,
        command: "sed -i s/a/b/ file.txt".into(),
        cwd: ".".into(),
        output: String::new(),
        output_truncated: false,
        output_original_bytes: None,
        output_original_lines: None,
        exit_code: (status == "completed").then_some(0),
        status: Some(status.into()),
        process_id: None,
        duration_ms: None,
    }
}

/// The next workspace change announced to this browser: the thread owning the worktree, or `None`
/// for the project's checkout.
async fn next_workspace_change(socket: &mut ws::TestWs, project: ProjectId) -> Option<ThreadId> {
    ws::recv_until(socket, |message| match message {
        ServerMessage::GitWorkspaceChanged {
            project_id,
            worktree_thread_id,
        } => {
            assert_eq!(project_id, project);
            Some(worktree_thread_id)
        }
        _ => None,
    })
    .await
    .expect("a workspace change is announced")
}

/// Assert that nothing is announced for a while: what was already announced has been read, and
/// what just happened announced nothing.
async fn no_workspace_change(socket: &mut ws::TestWs, project: ProjectId) {
    let quiet = tokio::time::Duration::from_millis(300);
    let announced = tokio::time::timeout(quiet, next_workspace_change(socket, project)).await;
    assert!(announced.is_err(), "unexpected change: {announced:?}");
}

/// The Git line of the thread on screen follows what its sub-agents do. A browser showing the
/// parent is subscribed to the parent alone, so every announcement here comes from the child's own
/// events, and names the workspace they share (spec GW1).
#[tokio::test]
async fn a_subagents_work_announces_its_parents_worktree() {
    let mut server = start(/*git_repo*/ true).await;
    server
        .harness
        .script
        .spawns_subagent
        .lock()
        .await
        .replace("native-child".to_string());
    let project = server.project_id;
    let mut socket = server.server.ws().await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let parent: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let child = server.probe.expect_child_of(parent).await;
    server.harness.core.wait_for_readers(child, 1).await;
    // The parent's own turn end, the only announcement that is not the child's.
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(parent)
    );
    ws::send(
        &mut socket,
        &ClientMessage::Subscribe {
            thread_id: parent,
            since: None,
        },
    )
    .await;
    no_workspace_change(&mut socket, project).await;

    let turn = TurnId::new();
    let emit = |item: Item| {
        server.harness.core.append(
            child,
            AgentEvent::ItemCompleted {
                thread: child,
                turn,
                item,
            },
        );
    };
    let file_change = || ItemPayload::FileChange {
        path: "file.txt".into(),
        change: FileChangeKind::Modified,
        changes: vec![FileChangeEntry {
            path: "file.txt".into(),
            change: FileChangeKind::Modified,
            diff: None,
            captured_diff: None,
        }],
        status: Some("completed".into()),
    };
    server.harness.core.append(
        child,
        AgentEvent::TurnStarted {
            thread: child,
            turn,
        },
    );

    // Neither talk nor a command still running has changed anything yet.
    emit(completed(
        "say",
        ItemPayload::AgentMessage {
            text: "working".into(),
        },
    ));
    emit(completed("command", shell_command("in_progress")));
    no_workspace_change(&mut socket, project).await;

    emit(completed("edit", file_change()));
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(parent)
    );
    emit(completed("failing", shell_command("failed")));
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(parent),
        "a command that failed may have changed files first"
    );
    assert!(
        server
            .server
            .state
            .registry
            .thread_has_active_turn(child)
            .await,
        "the changes so far were announced during the sub-agent's turn"
    );

    server.harness.core.complete_turn(child, turn);
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(parent)
    );

    // The turn is saved and its transcript closed, but what arrives late still changed the tree.
    emit(completed("late_edit", file_change()));
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(parent)
    );
    emit(completed("late_command", shell_command("completed")));
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(parent)
    );
}

/// A harness whose event stream is lost mid-turn sends no turn end. The server ends the turn
/// itself, and what the agent did until then still has to show.
#[tokio::test]
async fn a_turn_cut_short_by_a_lost_stream_announces_its_workspace() {
    let server = start(/*git_repo*/ true).await;
    let project = server.project_id;
    let mut socket = server.server.ws().await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(thread)
    );

    server.harness.core.append(
        thread,
        AgentEvent::TurnStarted {
            thread,
            turn: TurnId::new(),
        },
    );
    no_workspace_change(&mut socket, project).await;
    server.harness.core.log(thread).close();
    assert_eq!(
        next_workspace_change(&mut socket, project).await,
        Some(thread)
    );
}

/// A thread without a worktree works in the project's checkout, which is announced as no thread's.
#[tokio::test]
async fn an_ordinary_threads_turn_announces_the_projects_checkout() {
    let server = start(/*git_repo*/ true).await;
    let mut socket = server.server.ws().await;
    let (status, _) = server.start_thread("Ordinary thread", false).await;
    assert!(status.is_success());
    assert_eq!(
        next_workspace_change(&mut socket, server.project_id).await,
        None
    );
}

/// An unknown thread is answered with an error, never with the project's workspace: handing back a
/// different tree under the name of the one that was asked for is the confusion isolation exists to
/// prevent.
#[tokio::test]
async fn git_status_refuses_a_thread_it_cannot_resolve() {
    let server = start(/*git_repo*/ true).await;

    let response = server.git_status_response(ThreadId::new()).await;

    assert_eq!(response.status(), 404);
}

/// `load_thread` is scoped to its project, so a thread from another project is unknown here — which
/// also stops this project's endpoints reading files out of that project's workspace.
#[tokio::test]
async fn git_status_refuses_a_thread_from_another_project() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();

    let other_project = ProjectId::new();
    server
        .server
        .state
        .store
        .create_project(
            other_project,
            "other",
            &server.project.dir.path().to_string_lossy(),
            "codex",
        )
        .await
        .unwrap();

    let response = server
        .server
        .client
        .get(format!(
            "{}/api/projects/{other_project}/git/status?thread_id={thread_id}",
            server.server.base
        ))
        .header("cookie", &server.server.cookie)
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 404);
}

/// The other way back into a thread after a restart: the browser subscribes over the WebSocket
/// without opening the thread over HTTP first, so `ensure_thread_open` attaches the harness. Reading
/// the project's workspace there would silently un-isolate the thread, with nothing in the UI to
/// say so.
#[tokio::test]
async fn subscribing_after_a_restart_attaches_in_the_worktree() {
    let server = start(/*git_repo*/ true).await;
    let (_, body) = server.start_thread("Isolate this work", true).await;
    let started: serde_json::Value = serde_json::from_str(&body).unwrap();
    let thread_id: ThreadId = started["thread_id"].as_str().unwrap().parse().unwrap();
    let worktree_path = server
        .server
        .state
        .store
        .load_thread(server.project_id, thread_id)
        .await
        .unwrap()
        .unwrap()
        .git_workspace
        .and_then(|ws| ws.as_worktree().cloned())
        .unwrap()
        .path;

    let (restarted, base, cookie, _probe) = restart(&server).await;
    let addr = base.trim_start_matches("http://").parse().unwrap();
    let mut ws = ws::connect(addr, &cookie).await;
    use futures_util::SinkExt;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        serde_json::to_string(&giskard_proto::ClientMessage::Subscribe {
            thread_id,
            since: None,
        })
        .unwrap()
        .into(),
    ))
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    loop {
        if !workspace_roots(&restarted).is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the subscribe never attached the harness"
        );
        tokio::time::sleep(tokio::time::Duration::from_millis(20)).await;
    }
    assert_eq!(
        workspace_roots(&restarted),
        vec![worktree_path],
        "attaching on subscribe must use the thread's worktree"
    );
}

/// Build a second server over the same data directory, as a restart would leave it: the persisted
/// thread is all there is to go on.
async fn restart(
    server: &Harnessed,
) -> (
    Arc<FakeHarness<RecordingScript>>,
    String,
    String,
    DriverProbe,
) {
    let harness = FakeHarness::new(RecordingScript::default());
    let (sink, probe) = giskard_testenv::driver::probe();
    let restarted = TestServer::builder(fake::factory(harness.clone()))
        .driver_events(sink)
        .data_dir(server.server.data_dir())
        .start()
        .await;
    (
        harness,
        restarted.base.clone(),
        restarted.cookie.clone(),
        probe,
    )
}

fn workspace_roots(harness: &FakeHarness<RecordingScript>) -> Vec<String> {
    harness
        .core
        .calls()
        .iter()
        .filter_map(|call| match call {
            Call::Open { workspace_root, .. } | Call::Claim { workspace_root, .. } => {
                Some(workspace_root.to_string_lossy().into_owned())
            }
            _ => None,
        })
        .collect()
}
