use std::collections::HashMap;
use std::path::Path;

use chrono::Utc;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{ItemId, ThreadId, TurnId};
use giskard_core::item::{ItemPayload, command_status_is_running};
use giskard_proto::{RunningTask, TaskKind};

type TaskKey = (TurnId, ItemId);

#[derive(Default)]
pub struct RunningTaskState {
    tasks: HashMap<TaskKey, RunningTask>,
    revision: u64,
}
impl RunningTaskState {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::default()
    }

    /// The clock the running-task projection is published under: it advances exactly when one of
    /// the three mutators below reports a change.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn apply_event(&mut self, event: &AgentEvent) -> bool {
        let changed = self.apply_event_inner(event);
        if changed {
            self.revision = self.revision.saturating_add(1);
        }
        changed
    }

    fn apply_event_inner(&mut self, event: &AgentEvent) -> bool {
        match event {
            AgentEvent::ItemStarted { thread, turn, item } => {
                let task = if let Some(command) = &item.command {
                    let status = command
                        .status
                        .clone()
                        .unwrap_or_else(|| "in_progress".into());
                    if !command_status_is_running(&status) {
                        return false;
                    }
                    RunningTask {
                        kind: TaskKind::Command,
                        thread_id: *thread,
                        turn_id: *turn,
                        item_id: item.id,
                        harness_item_id: item.harness_item_id.clone(),
                        command: command.command.clone(),
                        description: command.description.clone(),
                        cwd: command.cwd.clone(),
                        server: None,
                        status,
                        process_id: command.process_id.clone(),
                        started_at_ms: command.started_at_ms,
                        after_turn: false,
                        terminating: false,
                    }
                } else if let Some(tool) = &item.tool {
                    let status = tool.status.clone().unwrap_or_else(|| "in_progress".into());
                    if !command_status_is_running(&status) {
                        return false;
                    }
                    RunningTask {
                        kind: TaskKind::Tool,
                        thread_id: *thread,
                        turn_id: *turn,
                        item_id: item.id,
                        harness_item_id: item.harness_item_id.clone(),
                        command: tool.name.clone(),
                        description: tool.description.clone(),
                        cwd: String::new(),
                        server: tool.server.clone(),
                        status,
                        // Tool calls have no OS process; a stop request interrupts the owning turn.
                        process_id: None,
                        started_at_ms: tool.started_at_ms,
                        after_turn: false,
                        terminating: false,
                    }
                } else {
                    return false;
                };
                self.tasks.insert((*turn, item.id), task.clone()) != Some(task)
            }
            AgentEvent::ItemCompleted { thread, turn, item } => {
                let completed = match &item.payload {
                    ItemPayload::CommandExecution {
                        command,
                        description,
                        cwd,
                        status,
                        process_id,
                        ..
                    } => CompletedTask {
                        kind: TaskKind::Command,
                        command: command.clone(),
                        description: description.clone(),
                        cwd: path_to_display(cwd),
                        server: None,
                        status: status.clone(),
                        process_id: process_id.clone(),
                    },
                    ItemPayload::ToolCall {
                        name,
                        description,
                        server,
                        status,
                        ..
                    } => CompletedTask {
                        kind: TaskKind::Tool,
                        command: name.clone(),
                        description: description.clone(),
                        cwd: String::new(),
                        server: server.clone(),
                        status: status.clone(),
                        process_id: None,
                    },
                    _ => return false,
                };

                let key = (*turn, item.id);
                let Some(status) = completed.status.as_deref() else {
                    return self.tasks.remove(&key).is_some();
                };

                if !command_status_is_running(status) {
                    return self.tasks.remove(&key).is_some();
                }

                let after_turn = self
                    .tasks
                    .get(&key)
                    .map(|task| task.after_turn)
                    .unwrap_or(false);
                let started_at_ms = self
                    .tasks
                    .get(&key)
                    .map(|task| task.started_at_ms)
                    .unwrap_or_else(now_ms);
                let terminating = self
                    .tasks
                    .get(&key)
                    .map(|task| task.terminating)
                    .unwrap_or(false);
                let description = completed.description.or_else(|| {
                    self.tasks
                        .get(&key)
                        .and_then(|task| task.description.clone())
                });
                let task = RunningTask {
                    description,
                    kind: completed.kind,
                    thread_id: *thread,
                    turn_id: *turn,
                    item_id: item.id,
                    harness_item_id: item.harness_item_id.clone(),
                    command: completed.command,
                    cwd: completed.cwd,
                    server: completed.server,
                    status: status.to_string(),
                    process_id: completed.process_id,
                    started_at_ms,
                    after_turn,
                    terminating,
                };
                self.tasks.insert(key, task.clone()) != Some(task)
            }
            AgentEvent::TurnCompleted { thread, turn, .. } => {
                let mut changed = false;
                // Tool calls do not outlive their turn (they are synchronous requests): drop any
                // still-running tool when the turn ends, e.g. an interrupted turn.
                self.tasks.retain(|_, task| {
                    let drop = task.thread_id == *thread
                        && task.turn_id == *turn
                        && task.kind == TaskKind::Tool
                        && command_status_is_running(&task.status);
                    if drop {
                        changed = true;
                    }
                    !drop
                });
                // A process id enables per-command control, but its absence does not prove that
                // execution ended. Keep every running command until its terminal item arrives.
                for task in self.tasks.values_mut() {
                    if task.thread_id == *thread
                        && task.turn_id == *turn
                        && task.kind == TaskKind::Command
                        && command_status_is_running(&task.status)
                        && !task.after_turn
                    {
                        task.after_turn = true;
                        changed = true;
                    }
                }
                changed
            }
            _ => false,
        }
    }

    pub fn set_terminating_by_process(
        &mut self,
        thread_id: ThreadId,
        process_id: &str,
        terminating: bool,
    ) -> bool {
        let mut changed = false;
        for cmd in self.tasks.values_mut() {
            if cmd.thread_id == thread_id
                && cmd.process_id.as_deref() == Some(process_id)
                && cmd.terminating != terminating
            {
                cmd.terminating = terminating;
                changed = true;
            }
        }
        if changed {
            self.revision = self.revision.saturating_add(1);
        }
        changed
    }

    pub fn get_by_process(&self, thread_id: ThreadId, process_id: &str) -> Option<RunningTask> {
        self.tasks
            .values()
            .find(|cmd| cmd.thread_id == thread_id && cmd.process_id.as_deref() == Some(process_id))
            .cloned()
    }

    pub fn get_by_item(
        &self,
        thread_id: ThreadId,
        turn_id: TurnId,
        item_id: ItemId,
    ) -> Option<RunningTask> {
        self.tasks
            .get(&(turn_id, item_id))
            .filter(|task| task.thread_id == thread_id)
            .cloned()
    }

    pub fn remove_by_process(&mut self, thread_id: ThreadId, process_id: &str) -> bool {
        let before = self.tasks.len();
        self.tasks.retain(|_, cmd| {
            cmd.thread_id != thread_id || cmd.process_id.as_deref() != Some(process_id)
        });
        let changed = self.tasks.len() != before;
        if changed {
            self.revision = self.revision.saturating_add(1);
        }
        changed
    }

    pub fn snapshot(&self, thread_id: ThreadId) -> Vec<RunningTask> {
        let mut snapshot = self
            .tasks
            .values()
            .filter(|task| task.thread_id == thread_id)
            .cloned()
            .collect::<Vec<_>>();
        snapshot.sort_by_key(|cmd| (cmd.turn_id.to_string(), cmd.item_id.to_string()));
        snapshot
    }

    pub fn has_running_for_turn(
        &self,
        thread_id: ThreadId,
        turn_id: giskard_core::ids::TurnId,
    ) -> bool {
        self.tasks.values().any(|cmd| {
            cmd.thread_id == thread_id
                && cmd.turn_id == turn_id
                && command_status_is_running(&cmd.status)
        })
    }

    pub fn has_running_for_thread(&self, thread_id: ThreadId) -> bool {
        self.tasks
            .values()
            .any(|cmd| cmd.thread_id == thread_id && command_status_is_running(&cmd.status))
    }

    /// Like [`Self::has_running_for_thread`], counting shell commands only: a tool call cannot
    /// outlive its turn, so only a command keeps a thread with no turn working.
    pub fn has_running_command_for_thread(&self, thread_id: ThreadId) -> bool {
        self.tasks.values().any(|task| {
            task.thread_id == thread_id
                && task.kind == TaskKind::Command
                && command_status_is_running(&task.status)
        })
    }
}

/// Normalized fields extracted from a completed command or tool item before the shared
/// running-vs-terminal bookkeeping.
struct CompletedTask {
    kind: TaskKind,
    command: String,
    description: Option<String>,
    cwd: String,
    server: Option<String>,
    status: Option<String>,
    process_id: Option<String>,
}

fn path_to_display(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use giskard_core::ids::{ItemId, ThreadId, TurnId};
    use giskard_core::item::{CommandExecutionStart, Item, ItemDelta, ItemKind, ItemStart};
    use giskard_core::token::TokenUsage;
    use giskard_core::turn::{TurnStatus, TurnStatusKind};

    use super::*;

    fn command_start(
        thread: ThreadId,
        turn: TurnId,
        item_id: ItemId,
        process_id: &str,
        status: &str,
    ) -> AgentEvent {
        AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: format!("harness_{process_id}"),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: format!("sleep {process_id}"),
                    cwd: "/tmp/project".into(),
                    status: Some(status.into()),
                    process_id: Some(process_id.into()),
                    started_at_ms: 1_785_000_000_000,
                }),
                tool: None,
            },
        }
    }

    fn command_completed(
        thread: ThreadId,
        turn: TurnId,
        item_id: ItemId,
        process_id: &str,
        status: Option<&str>,
    ) -> AgentEvent {
        AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item_id,
                harness_item_id: format!("harness_{process_id}"),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: format!("sleep {process_id}"),
                    cwd: "/tmp/project".into(),
                    output: "finished".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(1),
                    status: status.map(Into::into),
                    process_id: Some(process_id.into()),
                    duration_ms: Some(1_000),
                },
                created_at: Utc::now(),
            },
        }
    }

    fn tool_start(thread: ThreadId, turn: TurnId, item_id: ItemId, name: &str) -> AgentEvent {
        use giskard_core::item::ToolCallStart;
        AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: format!("tool_{name}"),
                kind: ItemKind::ToolCall,
                command: None,
                tool: Some(ToolCallStart {
                    description: None,
                    name: name.into(),
                    input: serde_json::json!({ "q": name }),
                    server: Some("wiki".into()),
                    status: Some("in_progress".into()),
                    metadata: None,
                    subagent: None,
                    started_at_ms: 1_785_000_000_000,
                }),
            },
        }
    }

    fn tool_completed(
        thread: ThreadId,
        turn: TurnId,
        item_id: ItemId,
        name: &str,
        status: Option<&str>,
    ) -> AgentEvent {
        AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item_id,
                harness_item_id: format!("tool_{name}"),
                payload: ItemPayload::ToolCall {
                    description: None,
                    name: name.into(),
                    input: serde_json::json!({ "q": name }),
                    output: Some(serde_json::json!("a big result")),
                    server: Some("wiki".into()),
                    status: status.map(Into::into),
                    metadata: None,
                    subagent: None,
                    error: None,
                    duration_ms: None,
                },
                created_at: Utc::now(),
            },
        }
    }

    #[tokio::test]
    async fn tool_call_is_tracked_like_a_command_and_removed_on_completion() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        assert!(store.apply_event(&tool_start(thread, turn, item_id, "search")));
        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].kind, TaskKind::Tool);
        assert_eq!(snapshot[0].command, "search");
        assert_eq!(snapshot[0].server.as_deref(), Some("wiki"));
        assert_eq!(snapshot[0].process_id, None);
        assert_eq!(snapshot[0].started_at_ms, 1_785_000_000_000);

        // Tool progress arrives as a Text delta.
        assert!(!store.apply_event(&AgentEvent::ItemDelta {
            thread,
            turn,
            item_id,
            delta: ItemDelta::Text {
                text: "searching…".into(),
            },
        }));
        assert_eq!(store.snapshot(thread), snapshot);

        // A terminal completion removes it from the running set.
        assert!(store.apply_event(&tool_completed(
            thread,
            turn,
            item_id,
            "search",
            Some("completed")
        )));
        assert!(store.snapshot(thread).is_empty());
    }

    #[tokio::test]
    async fn running_tool_is_dropped_when_its_turn_ends() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let tool_item = ItemId::new();
        let cmd_item = ItemId::new();

        store.apply_event(&tool_start(thread, turn, tool_item, "search"));
        store.apply_event(&command_start(
            thread,
            turn,
            cmd_item,
            "proc_1",
            "in_progress",
        ));

        // Interrupting the turn: the tool is abandoned (dropped), the command outlives it.
        assert!(store.apply_event(&AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Interrupted,
                message: None,
            },
        }));
        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].kind, TaskKind::Command);
        assert!(snapshot[0].after_turn);
    }

    #[tokio::test]
    async fn running_command_snapshot_ignores_output_and_tracks_after_turn() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        assert!(store.apply_event(&AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: "cmd1".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 60".into(),
                    cwd: "/tmp/project".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_1".into()),
                    started_at_ms: 1_785_000_000_000,
                }),
                tool: None,
            },
        }));

        assert!(!store.apply_event(&AgentEvent::ItemDelta {
            thread,
            turn,
            item_id,
            delta: ItemDelta::CommandOutput {
                chunk: "started".into(),
            },
        }));
        assert!(store.apply_event(&AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Interrupted,
                message: Some("interrupted".into()),
            },
        }));

        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].command, "sleep 60");
        assert_eq!(snapshot[0].started_at_ms, 1_785_000_000_000);
        assert!(snapshot[0].after_turn);
    }

    #[tokio::test]
    async fn running_command_without_process_id_is_kept_when_turn_ends() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        assert!(store.apply_event(&AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: "cmd_without_process".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "<command included NUL byte>".into(),
                    cwd: "/tmp/project".into(),
                    status: Some("in_progress".into()),
                    process_id: None,
                    started_at_ms: 1_785_000_000_000,
                }),
                tool: None,
            },
        }));

        assert!(store.apply_event(&AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }));

        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert!(snapshot[0].after_turn);
        assert!(snapshot[0].process_id.is_none());
    }

    #[tokio::test]
    async fn unknown_command_output_is_ignored() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        assert!(!store.apply_event(&AgentEvent::ItemDelta {
            thread,
            turn,
            item_id,
            delta: ItemDelta::CommandOutput {
                chunk: "orphan output".into(),
            },
        }));
        assert!(store.snapshot(thread).is_empty());
    }

    #[tokio::test]
    async fn terminal_item_start_is_not_tracked() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();

        assert!(!store.apply_event(&command_start(
            thread,
            turn,
            ItemId::new(),
            "proc_1",
            "completed"
        )));
        assert!(store.snapshot(thread).is_empty());
    }

    #[tokio::test]
    async fn in_progress_completed_item_stays_visible() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        assert!(store.apply_event(&AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item_id,
                harness_item_id: "cmd1".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "sleep 60".into(),
                    cwd: "/tmp/project".into(),
                    output: "still sleeping".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: None,
                    status: Some("in_progress".into()),
                    process_id: Some("proc_1".into()),
                    duration_ms: None,
                },
                created_at: Utc::now(),
            },
        }));

        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].process_id.as_deref(), Some("proc_1"));
    }

    #[tokio::test]
    async fn terminal_completed_item_removes_command() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        store.apply_event(&AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: "cmd1".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "cargo test".into(),
                    cwd: "/tmp/project".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_1".into()),
                    started_at_ms: 1_785_000_000_123,
                }),
                tool: None,
            },
        });

        assert!(store.apply_event(&AgentEvent::ItemCompleted {
            thread,
            turn,
            item: Item {
                id: item_id,
                harness_item_id: "cmd1".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "cargo test".into(),
                    cwd: "/tmp/project".into(),
                    output: "ok".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(0),
                    status: Some("completed".into()),
                    process_id: Some("proc_1".into()),
                    duration_ms: Some(1_250),
                },
                created_at: Utc::now(),
            },
        }));

        assert!(store.snapshot(thread).is_empty());
    }

    #[tokio::test]
    async fn running_tasks_with_same_item_id_in_different_turns_are_tracked_separately() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let first_turn = TurnId::new();
        let second_turn = TurnId::new();
        let shared_item_id = ItemId::new();

        // First turn starts a long-running command with the shared item id.
        store.apply_event(&AgentEvent::ItemStarted {
            thread,
            turn: first_turn,
            item: ItemStart {
                id: shared_item_id,
                harness_item_id: "cmd".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 1".into(),
                    cwd: "/tmp".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_1".into()),
                    started_at_ms: 1,
                }),
                tool: None,
            },
        });

        // Second turn starts another command with the same item id.
        store.apply_event(&AgentEvent::ItemStarted {
            thread,
            turn: second_turn,
            item: ItemStart {
                id: shared_item_id,
                harness_item_id: "cmd".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 2".into(),
                    cwd: "/tmp".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_2".into()),
                    started_at_ms: 2,
                }),
                tool: None,
            },
        });

        let tasks = store.snapshot(thread);
        assert_eq!(
            tasks.len(),
            2,
            "same item id in different turns must create separate running tasks"
        );
        assert!(
            tasks
                .iter()
                .any(|t| t.turn_id == first_turn && t.process_id.as_deref() == Some("proc_1"))
        );
        assert!(
            tasks
                .iter()
                .any(|t| t.turn_id == second_turn && t.process_id.as_deref() == Some("proc_2"))
        );
    }

    #[tokio::test]
    async fn terminal_failed_and_declined_items_remove_commands() {
        for status in ["failed", "declined"] {
            let mut store = RunningTaskState::new();
            let thread = ThreadId::new();
            let turn = TurnId::new();
            let item_id = ItemId::new();

            assert!(store.apply_event(&command_start(
                thread,
                turn,
                item_id,
                "proc_1",
                "in_progress"
            )));
            assert!(store.apply_event(&command_completed(
                thread,
                turn,
                item_id,
                "proc_1",
                Some(status)
            )));
            assert!(
                store.snapshot(thread).is_empty(),
                "{status} should remove the command"
            );
        }
    }

    #[tokio::test]
    async fn remove_by_process_clears_terminated_command() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        store.apply_event(&AgentEvent::ItemStarted {
            thread,
            turn,
            item: ItemStart {
                id: item_id,
                harness_item_id: "cmd1".into(),
                kind: ItemKind::CommandExecution,
                command: Some(CommandExecutionStart {
                    description: None,
                    command: "sleep 60".into(),
                    cwd: "/tmp/project".into(),
                    status: Some("in_progress".into()),
                    process_id: Some("proc_1".into()),
                    started_at_ms: 1_785_000_000_456,
                }),
                tool: None,
            },
        });

        assert!(store.remove_by_process(thread, "proc_1"));
        assert!(store.snapshot(thread).is_empty());
        assert!(!store.remove_by_process(thread, "proc_1"));
    }

    #[tokio::test]
    async fn remove_by_process_preserves_unrelated_commands() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let first = ItemId::new();
        let second = ItemId::new();

        store.apply_event(&command_start(thread, turn, first, "proc_1", "in_progress"));
        store.apply_event(&command_start(
            thread,
            turn,
            second,
            "proc_2",
            "in_progress",
        ));

        assert!(store.remove_by_process(thread, "proc_1"));
        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].process_id.as_deref(), Some("proc_2"));
    }

    #[tokio::test]
    async fn set_terminating_by_process_updates_matching_command() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        store.apply_event(&command_start(
            thread,
            turn,
            item_id,
            "proc_1",
            "in_progress",
        ));

        assert!(store.set_terminating_by_process(thread, "proc_1", true));
        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert!(snapshot[0].terminating);

        assert!(!store.set_terminating_by_process(thread, "proc_1", true));
        assert!(store.set_terminating_by_process(thread, "proc_1", false));
        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert!(!snapshot[0].terminating);
    }

    #[tokio::test]
    async fn get_by_item_returns_matching_command() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        store.apply_event(&command_start(
            thread,
            turn,
            item_id,
            "proc_1",
            "in_progress",
        ));

        let command = store
            .get_by_item(thread, turn, item_id)
            .expect("running command should be indexed by item id");
        assert_eq!(command.process_id.as_deref(), Some("proc_1"));
        assert!(
            store
                .get_by_item(thread, TurnId::new(), ItemId::new())
                .is_none()
        );
    }

    #[tokio::test]
    async fn has_running_for_turn_only_matches_active_commands_for_that_turn() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let first_turn = TurnId::new();
        let second_turn = TurnId::new();
        let first = ItemId::new();
        let second = ItemId::new();

        store.apply_event(&command_start(
            thread,
            first_turn,
            first,
            "proc_1",
            "in_progress",
        ));
        store.apply_event(&command_start(
            thread,
            second_turn,
            second,
            "proc_2",
            "in_progress",
        ));

        assert!(store.has_running_for_turn(thread, first_turn));
        assert!(store.has_running_for_turn(thread, second_turn));

        store.apply_event(&command_completed(
            thread,
            first_turn,
            first,
            "proc_1",
            Some("completed"),
        ));

        assert!(!store.has_running_for_turn(thread, first_turn));
        assert!(store.has_running_for_turn(thread, second_turn));
        assert!(!store.has_running_for_turn(ThreadId::new(), second_turn));
    }

    #[tokio::test]
    async fn running_status_completion_preserves_terminating_flag() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();

        store.apply_event(&command_start(
            thread,
            turn,
            item_id,
            "proc_1",
            "in_progress",
        ));
        assert!(store.set_terminating_by_process(thread, "proc_1", true));
        assert!(!store.apply_event(&command_completed(
            thread,
            turn,
            item_id,
            "proc_1",
            Some("in_progress"),
        )));

        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert!(snapshot[0].terminating);
    }

    #[tokio::test]
    async fn command_output_does_not_change_running_task_state() {
        let mut store = RunningTaskState::new();
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let item_id = ItemId::new();
        store.apply_event(&command_start(
            thread,
            turn,
            item_id,
            "proc_1",
            "in_progress",
        ));
        let before = store.snapshot(thread);
        assert!(!store.apply_event(&AgentEvent::ItemDelta {
            thread,
            turn,
            item_id,
            delta: ItemDelta::CommandOutput {
                chunk: "é and arbitrarily large output".repeat(100_000),
            },
        }));

        let snapshot = store.snapshot(thread);
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot, before);
    }
}
