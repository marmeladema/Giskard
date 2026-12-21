//! Every integration test of the server, in one binary: see `autotests` in `Cargo.toml`.
//!
//! Each file beside this one is a module listed here. A file left out is not compiled at all,
//! which `every_test_file_is_a_module` catches.
//!
//! The modules share one process. Anything process-wide belongs to all of them: the environment is
//! only ever read, and the one global tracing subscriber is `tracing-test`'s, installed by the
//! first `#[traced_test]` to run. Installing another would make whichever comes second fail.

mod approval_reconnect;
mod background_subagent;
mod claude_resume;
mod claude_steering;
mod code_overlay;
mod diff_accumulation;
mod disk_usage;
mod e2e_smoke;
mod format1_threads;
mod history_sync;
mod interrupt;
mod item_endpoint;
mod late_item_completion;
mod live_snapshot_shape;
mod live_turn_paging;
mod live_turn_recovery;
mod model_refresh;
mod override_propagation;
mod project_models;
mod provider_switch;
mod read_only_thread;
mod running_tasks;
mod security;
mod server_requests;
mod subscribe_bootstrap;
mod subscribe_cancellation;
mod thread_lifecycle;
mod token_ledgers;
mod turn_controls;
mod turn_steering;
mod ui;
mod workspace_sizes;
mod worktree;
mod worktree_threads;
mod ws_keepalive;

/// A file in `tests/` that is not declared above would silently never build or run.
#[test]
fn every_test_file_is_a_module() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let root = std::fs::read_to_string(dir.join("integration.rs")).unwrap();
    let mut missing = Vec::new();
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|ext| ext != "rs") {
            continue;
        }
        let name = path.file_stem().unwrap().to_str().unwrap();
        if name != "integration" && !root.contains(&format!("\nmod {name};\n")) {
            missing.push(name.to_owned());
        }
    }
    assert!(
        missing.is_empty(),
        "declare these in tests/integration.rs: {missing:?}"
    );
}
