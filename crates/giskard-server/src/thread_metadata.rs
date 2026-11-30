use std::sync::Arc;

use chrono::{DateTime, Utc};
use tracing::debug;

use giskard_core::CapturedDiffRecord;
use giskard_core::ids::{ProjectId, ThreadId, TurnId};
use giskard_core::thread::ThreadKind;
use giskard_core::turn::{Turn, TurnMode, TurnModel};
use giskard_persist::PersistError;
use giskard_persist::store::{
    AmendOutcome, LiveTurnOutcome, PersistStore, RecoveredTurn, ThreadFile, ThreadGitWorkspace,
    ThreadMutation, ThreadRecency, TurnCommitOutcome,
};
use giskard_proto::{ThreadMetadata, ThreadState};

use crate::hub::{Hub, Outbound};

/// Owns committed thread-metadata mutation, browser projection, and publication.
///
/// Persistence stays independent of WebSockets. Callers cannot publish a candidate which has not
/// committed because the service derives every message from [`ThreadMutation`].
pub(crate) struct ThreadMetadataService {
    store: Arc<PersistStore>,
    hub: Arc<Hub>,
}

/// The authoritative relationship metadata a classified parent supplies to a hidden orphan.
///
/// The child's native model is deliberately absent: a parent proves ownership, mode, and
/// permission inheritance, but Codex role configuration may put the child on another model, so
/// `current_model` stays whatever native metadata reported (spec: orphan classification).
#[derive(Debug, Clone)]
pub(crate) struct OrphanClassification {
    pub(crate) parent_thread_id: ThreadId,
    pub(crate) spawned_by_turn_id: TurnId,
    pub(crate) title: String,
    pub(crate) mode: TurnMode,
    pub(crate) permission_preset: giskard_core::turn::PermissionPreset,
}

impl ThreadMetadataService {
    pub(crate) fn new(store: Arc<PersistStore>, hub: Arc<Hub>) -> Self {
        Self { store, hub }
    }

    pub(crate) async fn mutate<F>(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        f: F,
    ) -> Result<ThreadMutation, PersistError>
    where
        F: FnOnce(&mut ThreadFile),
    {
        self.mutate_with_recency(project_id, thread_id, ThreadRecency::Preserve, f)
            .await
    }

    pub(crate) async fn mutate_with_recency<F>(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        recency: ThreadRecency,
        f: F,
    ) -> Result<ThreadMutation, PersistError>
    where
        F: FnOnce(&mut ThreadFile),
    {
        let mutation = self
            .store
            .update_thread_with_recency(project_id, thread_id, recency, f)
            .await?;
        self.publish(project_id, &mutation).await;
        Ok(mutation)
    }

    pub(crate) async fn recompute_aggregates(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
    ) -> Result<ThreadMutation, PersistError> {
        let mutation = self
            .store
            .recompute_aggregates(project_id, thread_id)
            .await?;
        self.publish(project_id, &mutation).await;
        Ok(mutation)
    }

    pub(crate) async fn append_turn_with_diffs(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: &Turn,
        captured: &[CapturedDiffRecord],
    ) -> Result<TurnCommitOutcome, PersistError> {
        let outcome = self
            .store
            .append_turn_with_diffs_and_update_aggregates(project_id, thread_id, turn, captured)
            .await?;
        if let TurnCommitOutcome::MetadataMutation(mutation) = &outcome {
            self.publish(project_id, mutation).await;
        }
        Ok(outcome)
    }

    /// Commit the thread's crashed live turn, if it has one, before a new turn starts (spec LF6).
    /// The committed metadata is published like any turn commit's; the caller credits the
    /// ledgers with the returned usage.
    pub(crate) async fn recover_live_turn(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
    ) -> Result<Option<RecoveredTurn>, PersistError> {
        let recovered = self.store.recover_live_turn(project_id, thread_id).await?;
        if let Some(RecoveredTurn {
            commit: TurnCommitOutcome::MetadataMutation(mutation),
            ..
        }) = &recovered
        {
            self.publish(project_id, mutation).await;
        }
        Ok(recovered)
    }

    /// Let go of a turn's live file without committing it, for a forwarder that is stopping.
    /// Nothing is published: the file's turn was not committed, so no aggregate changed.
    pub(crate) async fn abandon_live_turn(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: TurnId,
    ) {
        self.store
            .abandon_live_turn(project_id, thread_id, turn)
            .await;
    }

    /// Begin the turn's live file. Nothing is published: a live file changes no aggregate the
    /// catalog shows until its turn commits.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn begin_live_turn(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: TurnId,
        user_input: &giskard_core::user_input::UserInput,
        model: &TurnModel,
        mode: TurnMode,
        started_at: DateTime<Utc>,
    ) -> LiveTurnOutcome {
        self.store
            .begin_live_turn(
                project_id, thread_id, turn, user_input, model, mode, started_at,
            )
            .await
    }

    /// Append a completed item to the turn's live file, its diff bodies inline.
    pub(crate) async fn append_live_item(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: TurnId,
        index: usize,
        item: &giskard_core::item::Item,
        captured: &[CapturedDiffRecord],
    ) {
        self.store
            .append_live_item(project_id, thread_id, turn, index, item, captured)
            .await;
    }

    /// Append the turn's latest usage, credited to the model the turn has resolved to.
    pub(crate) async fn append_live_usage(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: TurnId,
        usage: &giskard_core::token::TokenUsage,
        model: Option<&giskard_core::model::ModelRef>,
    ) {
        self.store
            .append_live_usage(project_id, thread_id, turn, usage, model)
            .await;
    }

    /// Record an item that settled after its turn was persisted.
    ///
    /// No mutation is published: an item settling changes no aggregate the catalog shows — not the
    /// token ledger, not the turn's status, not the thread's recency — so there is nothing for a
    /// thread-list projection to learn from it.
    pub(crate) async fn amend_turn_item(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        turn: TurnId,
        item: &giskard_core::item::Item,
    ) -> Result<AmendOutcome, PersistError> {
        self.store
            .amend_turn_item(project_id, thread_id, turn, item)
            .await
    }

    pub(crate) async fn create(
        &self,
        project_id: ProjectId,
        thread: ThreadFile,
    ) -> Result<ThreadFile, PersistError> {
        self.store.create_thread(project_id, thread).await
    }

    /// Classify a hidden native identity exactly once. The revision and kind checks execute under
    /// the store's per-thread lock, so racing parent claims cannot both commit.
    pub(crate) async fn classify_orphan(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        expected_revision: u64,
        classification: OrphanClassification,
    ) -> Result<ThreadMutation, PersistError> {
        self.mutate(project_id, thread_id, move |thread| {
            if thread.revision != expected_revision || thread.kind != ThreadKind::Orphan {
                return;
            }
            thread.kind = ThreadKind::Subagent;
            thread.parent_thread_id = Some(classification.parent_thread_id);
            thread.spawned_by_turn_id = Some(classification.spawned_by_turn_id);
            thread.title = classification.title.clone();
            thread.mode = classification.mode;
            thread.permission_preset = classification.permission_preset;
        })
        .await
    }

    /// Publish a creation only after its surrounding native/worktree setup has committed.
    pub(crate) async fn publish_created(&self, project_id: ProjectId, thread: &ThreadFile) {
        self.invalidate_thread_catalog(project_id, thread.id, thread.revision)
            .await;
    }

    pub(crate) fn thread_state(thread: &ThreadFile, active_turn: Option<bool>) -> ThreadState {
        ThreadState {
            metadata: Self::metadata(thread),
            active_turn,
        }
    }

    pub(crate) fn metadata(thread: &ThreadFile) -> ThreadMetadata {
        ThreadMetadata {
            thread_id: thread.id,
            revision: thread.revision,
            title: thread.title.clone(),
            mode: thread.mode,
            current_model: thread.current_model.clone(),
            context_window: thread.context_window,
            permission_preset: thread.permission_preset,
            tokens: thread.tokens.clone(),
        }
    }

    async fn publish(&self, project_id: ProjectId, mutation: &ThreadMutation) {
        let ThreadMutation::Changed { before, after } = mutation else {
            return;
        };
        if after.kind == ThreadKind::Orphan {
            return;
        }

        if ThreadDetailProjection::from(before.as_ref())
            != ThreadDetailProjection::from(after.as_ref())
        {
            debug!(
                %project_id,
                thread_id = %after.id,
                metadata_revision = after.revision,
                action = "publish_thread_metadata",
                "publishing committed thread metadata"
            );
            self.hub
                .publish(
                    after.id,
                    Outbound::Metadata(Self::thread_state(after, None)),
                )
                .await;
        }

        // `updated_at` is part of this projection, so every completed turn invalidates the
        // catalog and each connected browser refetches the project's full thread list. We accept
        // that local-first scaling tradeoff until measurement shows it is material; removing
        // `updated_at` would break sidebar recency. The two intended escalation paths are to
        // debounce catalog refetches in the browser, or cache the projected catalog on the server.
        if ThreadCatalogProjection::from(before.as_ref())
            != ThreadCatalogProjection::from(after.as_ref())
        {
            self.invalidate_thread_catalog(project_id, after.id, after.revision)
                .await;
        }
    }

    async fn invalidate_thread_catalog(
        &self,
        project_id: ProjectId,
        thread_id: ThreadId,
        metadata_revision: u64,
    ) {
        debug!(
            %project_id,
            %thread_id,
            metadata_revision,
            action = "invalidate_thread_catalog",
            "publishing thread-catalog invalidation"
        );
        self.hub.invalidate_thread_catalog(project_id).await;
    }
}

#[derive(PartialEq, Eq)]
struct ThreadDetailProjection {
    // `title` and `mode` are deliberately the complete intersection with
    // `ThreadCatalogProjection`. The browser compares that same common set when projections with
    // one revision arrive over different transports. Keep both definitions and the browser
    // reconciliation invariant synchronized when adding a browser-visible field.
    title: String,
    mode: TurnMode,
    current_model: TurnModel,
    context_window: u32,
    permission_preset: giskard_core::turn::PermissionPreset,
    tokens: giskard_core::token::TokenLedger,
}

impl From<&ThreadFile> for ThreadDetailProjection {
    fn from(thread: &ThreadFile) -> Self {
        Self {
            title: thread.title.clone(),
            mode: thread.mode,
            current_model: thread.current_model.clone(),
            context_window: thread.context_window,
            permission_preset: thread.permission_preset,
            tokens: thread.tokens.clone(),
        }
    }
}

#[derive(PartialEq, Eq)]
struct ThreadCatalogProjection {
    // See `ThreadDetailProjection`: `title` and `mode` are the only fields common to both browser
    // projections and form the cross-transport same-revision consistency check.
    title: String,
    parent_thread_id: Option<ThreadId>,
    spawned_by_turn_id: Option<TurnId>,
    kind: ThreadKind,
    mode: TurnMode,
    archived: bool,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    git_workspace: Option<ThreadGitWorkspace>,
}

impl From<&ThreadFile> for ThreadCatalogProjection {
    fn from(thread: &ThreadFile) -> Self {
        Self {
            title: thread.title.clone(),
            parent_thread_id: thread.parent_thread_id,
            spawned_by_turn_id: thread.spawned_by_turn_id,
            kind: thread.kind,
            mode: thread.mode,
            archived: thread.archived,
            created_at: thread.created_at,
            updated_at: thread.updated_at,
            git_workspace: thread.git_workspace.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::Utc;
    use giskard_core::model::ModelRef;
    use giskard_core::token::TokenLedger;
    use giskard_core::turn::{Mode, PermissionPreset, TurnMode, TurnModel};
    use giskard_proto::ServerMessage;
    use tempfile::TempDir;
    use tokio::sync::mpsc;
    use tokio::time::{Duration, timeout};

    use super::*;

    fn thread(project_id: ProjectId, thread_id: ThreadId) -> ThreadFile {
        let now = Utc::now();
        ThreadFile {
            revision: 0,
            version: 1,
            id: thread_id,
            project_id,
            title: "Thread".into(),
            harness_thread_id: "native".into(),
            harness: "codex".into(),
            parent_thread_id: None,
            spawned_by_turn_id: None,
            kind: ThreadKind::Primary,
            mode: TurnMode::Known(Mode::Build),
            current_model: TurnModel::Known(ModelRef {
                provider: "openai".into(),
                model: "gpt-5.5".into(),
                reasoning_effort: None,
            }),
            context_window: 128_000,
            model_context_windows: HashMap::new(),
            permission_preset: PermissionPreset::AskFirst,
            model_efforts: HashMap::new(),
            tokens: TokenLedger::default(),
            created_at: now,
            updated_at: now,
            archived: false,
            git_workspace: None,
        }
    }

    #[tokio::test]
    async fn publishes_only_changed_browser_projections() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(temp.path().to_path_buf()));
        let hub = Arc::new(Hub::new());
        let service = ThreadMetadataService::new(store, hub.clone());
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        service
            .create(project_id, thread(project_id, thread_id))
            .await
            .unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let replacements = hub.register_client(1, tx.clone()).await;
        assert!(hub.subscribe(thread_id, 1).await);

        let other_model = ModelRef {
            provider: "proxy".into(),
            model: "other".into(),
            reasoning_effort: None,
        };
        service
            .mutate(project_id, thread_id, |thread| {
                thread.record_model_context_window(&other_model, 64_000);
            })
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(20), replacements.recv())
                .await
                .is_err()
        );

        service
            .mutate(project_id, thread_id, |thread| {
                let selected = thread.current_model.as_known().cloned().unwrap();
                thread.record_model_context_window(&selected, 258_400);
            })
            .await
            .unwrap();
        let message = timeout(Duration::from_secs(1), replacements.recv())
            .await
            .unwrap();
        match message {
            ServerMessage::ThreadState(state) => {
                assert_eq!(state.metadata.revision, 3);
                assert_eq!(state.metadata.context_window, 258_400);
                assert_eq!(state.active_turn, None);
            }
            other => panic!("expected thread state, got {other:?}"),
        }
        assert!(
            timeout(Duration::from_millis(20), replacements.recv())
                .await
                .is_err()
        );

        service
            .mutate_with_recency(
                project_id,
                thread_id,
                ThreadRecency::TouchIfChanged,
                |thread| thread.title = "Renamed".into(),
            )
            .await
            .unwrap();
        assert!(matches!(
            replacements.recv().await,
            ServerMessage::ThreadState(_)
        ));
        assert!(matches!(
            replacements.recv().await,
            ServerMessage::ThreadCatalogChanged
        ));
    }

    #[tokio::test]
    async fn orphan_classification_is_revision_checked_and_cannot_reparent() {
        let temp = TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(temp.path().to_path_buf()));
        let service = ThreadMetadataService::new(store.clone(), Arc::new(Hub::new()));
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let mut orphan = thread(project_id, thread_id);
        orphan.kind = ThreadKind::Orphan;
        orphan.current_model = TurnModel::Unknown;
        orphan.mode = TurnMode::Unknown;
        let orphan = service.create(project_id, orphan).await.unwrap();
        let parent = ThreadId::new();
        let spawned_by = TurnId::new();
        let classify = |parent_thread_id| OrphanClassification {
            parent_thread_id,
            spawned_by_turn_id: spawned_by,
            title: "Sub-agent".into(),
            mode: TurnMode::Known(Mode::Plan),
            permission_preset: PermissionPreset::AskFirst,
        };

        assert!(matches!(
            service
                .classify_orphan(project_id, thread_id, orphan.revision + 1, classify(parent),)
                .await
                .unwrap(),
            ThreadMutation::Unchanged { .. }
        ));
        let changed = service
            .classify_orphan(project_id, thread_id, orphan.revision, classify(parent))
            .await
            .unwrap();
        assert!(matches!(changed, ThreadMutation::Changed { .. }));
        let classified = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(classified.kind, ThreadKind::Subagent);
        assert_eq!(classified.parent_thread_id, Some(parent));
        assert!(classified.current_model.as_known().is_none());

        assert!(matches!(
            service
                .classify_orphan(
                    project_id,
                    thread_id,
                    classified.revision,
                    classify(ThreadId::new()),
                )
                .await
                .unwrap(),
            ThreadMutation::Unchanged { .. }
        ));
        assert_eq!(
            store
                .load_thread(project_id, thread_id)
                .await
                .unwrap()
                .unwrap()
                .parent_thread_id,
            Some(parent)
        );
    }

    /// Committing a crashed live turn changes the thread's tokens and restores its recency to the
    /// turn's own time, so it is published like any turn commit: subscribers get the committed
    /// metadata and the catalog is told to refresh.
    #[tokio::test]
    async fn recovering_a_crashed_turn_publishes_committed_metadata() {
        use giskard_core::ids::TurnId;
        use giskard_core::token::TokenUsage;
        use giskard_core::user_input::UserInput;
        use giskard_persist::history;

        let temp = TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(temp.path().to_path_buf()));
        let hub = Arc::new(Hub::new());
        let service = ThreadMetadataService::new(store.clone(), hub.clone());
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        // Last touched before the turn that crashed, as a thread is when its turn starts.
        let crashed_at = Utc::now() - chrono::Duration::hours(1);
        let mut thread_file = thread(project_id, thread_id);
        thread_file.updated_at = crashed_at - chrono::Duration::days(2);
        let model = thread_file.current_model.clone();
        service.create(project_id, thread_file).await.unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let replacements = hub.register_client(1, tx.clone()).await;
        assert!(hub.subscribe(thread_id, 1).await);

        // What a process dying mid-turn leaves: a prologue and one usage update, no writer.
        let crashed = TurnId::new();
        let mut live = String::from_utf8(
            history::live_turn_prologue(
                crashed,
                &UserInput::text("before the crash"),
                &model,
                TurnMode::Known(Mode::Build),
                crashed_at,
            )
            .unwrap(),
        )
        .unwrap();
        live.push_str(
            &history::payload_usage_line(&TokenUsage::new(40, 4), model.as_known()).unwrap(),
        );
        let live_path = store
            .data_dir()
            .join("projects")
            .join(project_id.to_string())
            .join("threads")
            .join(thread_id.to_string())
            .join("live.jsonl");
        tokio::fs::write(&live_path, live).await.unwrap();

        let recovered = service
            .recover_live_turn(project_id, thread_id)
            .await
            .unwrap()
            .expect("the crashed turn is committed");
        assert_eq!(recovered.turn_id, crashed);
        let ServerMessage::ThreadState(committed) =
            timeout(Duration::from_secs(2), replacements.recv())
                .await
                .expect("recovery should publish thread metadata")
        else {
            panic!("recovery should publish thread metadata first");
        };
        assert_eq!(committed.metadata.tokens.total.total, 44);
        assert!(matches!(
            timeout(Duration::from_secs(2), replacements.recv())
                .await
                .expect("recovery should refresh the catalog"),
            ServerMessage::ThreadCatalogChanged
        ));
        assert!(!live_path.exists());
        let saved = store
            .load_thread(project_id, thread_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            saved.updated_at, recovered.completed_at,
            "the crashed turn's time, not the recovery's"
        );
    }

    #[tokio::test]
    async fn turn_commit_and_crash_repair_publish_committed_metadata() {
        use giskard_core::ids::TurnId;
        use giskard_core::token::TokenUsage;
        use giskard_core::turn::{TurnStatus, TurnStatusKind};
        use giskard_core::user_input::UserInput;

        let temp = TempDir::new().unwrap();
        let store = Arc::new(PersistStore::new(temp.path().to_path_buf()));
        let hub = Arc::new(Hub::new());
        let service = ThreadMetadataService::new(store.clone(), hub.clone());
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        service
            .create(project_id, thread(project_id, thread_id))
            .await
            .unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let replacements = hub.register_client(1, tx.clone()).await;
        assert!(hub.subscribe(thread_id, 1).await);

        let turn = Turn {
            id: TurnId::new(),
            user_input: UserInput::text("hello"),
            items: vec![],
            model: TurnModel::Known(ModelRef {
                provider: "openai".into(),
                model: "gpt-5.5".into(),
                reasoning_effort: None,
            }),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::new(100, 10),
            diffs: vec![],
            started_at: Utc::now(),
            completed_at: Some(Utc::now()),
            skipped_records: 0,
        };
        assert!(matches!(
            service
                .append_turn_with_diffs(project_id, thread_id, &turn, &[])
                .await
                .unwrap(),
            TurnCommitOutcome::MetadataMutation(ThreadMutation::Changed { .. })
        ));
        let ServerMessage::ThreadState(committed) = replacements.recv().await else {
            panic!("turn commit should publish thread metadata");
        };
        assert_eq!(committed.metadata.tokens.total.total, 110);
        assert!(matches!(
            replacements.recv().await,
            ServerMessage::ThreadCatalogChanged
        ));

        store
            .update_thread(project_id, thread_id, |thread| {
                thread.tokens = TokenLedger::default();
            })
            .await
            .unwrap();
        assert!(matches!(
            service
                .recompute_aggregates(project_id, thread_id)
                .await
                .unwrap(),
            ThreadMutation::Changed { .. }
        ));
        let ServerMessage::ThreadState(repaired) = replacements.recv().await else {
            panic!("aggregate repair should publish thread metadata");
        };
        assert_eq!(repaired.metadata.tokens.total.total, 110);
    }
}
