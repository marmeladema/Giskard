//! Reopening a Claude thread after a restart, end to end through the server: the adapter runs
//! `tests/fake-claude.sh` from its crate, which writes on a resume what a recorded one wrote ahead
//! of its prompt (`FAKE_CLAUDE_RESUME_FIXTURE`).

use std::path::PathBuf;
use std::sync::Arc;

use giskard_core::ids::{ProjectId, ThreadId};
use giskard_core::model::ModelRef;
use giskard_harness::{AgentHarness, EnvOverlay, HarnessBootstrap};
use giskard_harness_claude::{ANTHROPIC_PROVIDER_ID, ClaudeHarness, ClaudeLaunchOptions};
use giskard_testenv::{TestServer, factory, fixtures};

/// The Claude session the thread resumes; the fake accepts any with `FAKE_CLAUDE_RESUME_OK`.
const SESSION: &str = "0f6c2a4e-6b1d-4c3e-9a57-2f8e1d3c4b5a";

/// Recorded in `resume-unfinished-killed`: the earlier process died while a background sub-agent
/// ran. The browser opens a thread over HTTP before it subscribes, so the answer has to carry the
/// notice: an event sent meanwhile would reach nobody. The CLI's empty result adds no turn.
#[tokio::test]
async fn opening_a_thread_tells_of_background_work_the_last_process_left_unfinished() {
    let workspace = tempfile::tempdir().unwrap();
    let harness: Arc<dyn AgentHarness> = ClaudeHarness::new(
        workspace.path().to_path_buf(),
        ClaudeLaunchOptions {
            command: Some(PathBuf::from(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../giskard-harness-claude/tests/fake-claude.sh"
            ))),
            env: EnvOverlay::new([
                ("FAKE_CLAUDE_RESUME_OK".to_owned(), "1".to_owned()),
                (
                    "FAKE_CLAUDE_RESUME_FIXTURE".to_owned(),
                    "resume-unfinished-killed".to_owned(),
                ),
            ]),
            ..ClaudeLaunchOptions::default()
        },
        &HarnessBootstrap::default(),
    );
    let project_id = ProjectId::new();
    let path = workspace.path().to_string_lossy().to_string();
    let server = TestServer::builder(factory::shared(harness))
        .seed(move |store| async move {
            store
                .create_project(project_id, "claude-resume", &path, "claude-code")
                .await
                .unwrap();
        })
        .start()
        .await;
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

    let response = server
        .client
        .post(server.url(&format!("/api/projects/{project_id}/threads")))
        .header("cookie", &server.cookie)
        .json(&serde_json::json!({"thread_id": thread_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let open: serde_json::Value = response.json().await.unwrap();
    assert_eq!(open["warning"]["code"], "claude_tasks_unfinished", "{open}");
    assert_eq!(open["warning"]["severity"], "warning");
    assert_eq!(
        open["warning"]["message"],
        "Background agent \"Run countdown loop command\" didn't finish before the previous \
         session ended."
    );
    let turns = server
        .state
        .store
        .load_all_turns(project_id, thread_id)
        .await
        .unwrap();
    assert!(turns.is_empty(), "{turns:?}");
}
