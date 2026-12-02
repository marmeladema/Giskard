//! Format 1 → current layout migration, one thread at a time, idempotently.
//!
//! The server reads no format 1 turns and refuses a thread that still has them, so this is the
//! only code that reads them. It runs under the data-directory lock `giskard-admin` takes, which
//! keeps the server and any other admin run out; that is why nothing here takes a per-thread lock.
//!
//! Migration touches transcript history, the part of a user's data nothing else can reconstruct.
//! So it never deletes: it stages a rebuild, verifies it before committing, commits with one
//! rename, and *relocates* the originals under `legacy/`. Removing them is a separate, explicit
//! step, [`prune_legacy_data`].

use std::collections::HashSet;
use std::path::Path;

use chrono::{DateTime, Utc};
use tokio::fs;

use giskard_core::PersistError;
use giskard_core::ids::ThreadId;
use giskard_core::turn::Turn;

use giskard_persist::atomic::atomic_write;
use giskard_persist::history::{
    HistoryHeader, TurnRecord, parse_history_index, parse_turn_payload, payload_file_bytes,
};
use giskard_persist::layout::ThreadPaths;

/// What a migration did, for operator-facing output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationOutcome {
    /// Nothing on disk for this thread.
    Absent,
    /// Already in the current layout, with no format 1 originals left beside it.
    AlreadyCurrent,
    /// A previous run committed the directory but had not yet relocated the originals.
    FinishedLegacyMove,
    /// A format 1 thread was rebuilt as a format 2 directory.
    Migrated,
}

/// What [`migrate_thread`] will do, decided from the files on disk alone.
///
/// Shared with it rather than mirrored, so a dry run and the real thing cannot disagree about what
/// a thread needs. The one thing a plan cannot know is whether the work will *succeed*:
/// `Migrated` here means "will be attempted", and a migration that aborts on an unparseable format
/// 1 history still plans as `Migrated`. Deciding otherwise would mean doing the whole staged
/// rebuild and throwing it away, which is not what a dry run is for.
pub async fn planned_outcome(threads_dir: &Path, thread: ThreadId) -> MigrationOutcome {
    let paths = ThreadPaths::new(threads_dir.to_path_buf(), thread);
    let has_originals = exists(&paths.flat_metadata()).await || exists(&paths.flat_history()).await;
    match (is_dir(&paths.dir()).await, has_originals) {
        // Both shapes on disk: a crash between the commit rename and the relocation. The rebuild
        // is already committed, so what remains is finishing the move.
        (true, true) => MigrationOutcome::FinishedLegacyMove,
        (true, false) => MigrationOutcome::AlreadyCurrent,
        (false, true) => MigrationOutcome::Migrated,
        (false, false) => MigrationOutcome::Absent,
    }
}

async fn exists(path: &Path) -> bool {
    fs::metadata(path).await.is_ok()
}

async fn is_dir(path: &Path) -> bool {
    matches!(fs::metadata(path).await, Ok(meta) if meta.is_dir())
}

/// fsync a directory so its entries survive a power loss, not just its files' contents.
async fn sync_dir(path: &Path) -> Result<(), PersistError> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::File::open(&path)?.sync_all())
        .await
        .map_err(|e| PersistError::Io(e.to_string()))?
        .map_err(|e| PersistError::Io(e.to_string()))
}

/// Migrate one thread if it needs it. Safe to run again on any thread.
///
/// Every step is re-runnable: a crash before the commit rename leaves a `.migrating` directory the
/// next run discards and rebuilds, and a crash between the rename and the legacy move leaves both a
/// top-level `<id>.json` and an `<id>/` directory — readers prefer the directory and this call
/// finishes the move.
pub async fn migrate_thread(
    threads_dir: &Path,
    thread: ThreadId,
) -> Result<MigrationOutcome, PersistError> {
    let paths = ThreadPaths::new(threads_dir.to_path_buf(), thread);
    let flat_metadata = paths.flat_metadata();
    let flat_history = paths.flat_history();

    match planned_outcome(threads_dir, thread).await {
        MigrationOutcome::AlreadyCurrent => return Ok(MigrationOutcome::AlreadyCurrent),
        MigrationOutcome::Absent => return Ok(MigrationOutcome::Absent),
        MigrationOutcome::FinishedLegacyMove => {
            move_originals_to_legacy(&paths).await?;
            return Ok(MigrationOutcome::FinishedLegacyMove);
        }
        // The one case with work to do; everything below is that work.
        MigrationOutcome::Migrated => {}
    }

    // 1. Read the format 1 originals. A history that will not parse aborts the migration: the
    //    thread stays format 1, refused by the server but intact, which is strictly better than
    //    rebuilding it minus the turns that were lost.
    let source_turns = read_flat_history(&flat_history).await?;
    let created_at = read_flat_created_at(&flat_metadata).await;

    // 2. Stage the rebuild beside the original, never over it.
    let staging = paths.migrating_dir();
    if exists(&staging).await {
        fs::remove_dir_all(&staging)
            .await
            .map_err(|e| PersistError::Io(e.to_string()))?;
    }
    // The staged tree is built at `<id>.migrating/`, so its paths are built by hand: `paths` names
    // the committed location the rename will produce.
    let staged_turns = staging.join("turns");
    fs::create_dir_all(&staged_turns)
        .await
        .map_err(|e| PersistError::Io(e.to_string()))?;

    if exists(&flat_metadata).await {
        // Copied byte-for-byte rather than reserialized: an unreadable or older-shaped metadata
        // record must migrate to exactly what it was, and be quarantined by the ordinary read path
        // if it is bad — not silently rewritten by the migration.
        let metadata = fs::read(&flat_metadata)
            .await
            .map_err(|e| PersistError::Io(e.to_string()))?;
        atomic_write(&staging.join("thread.json"), &metadata).await?;
    }

    // Every staged file is written through `atomic_write`, which fsyncs *contents* before its
    // rename. A plain write would leave the commit rename below publishing a directory of files
    // whose bytes are still only in the page cache — and the verification step would read those
    // same cached bytes and happily pass. The directory fsyncs that follow make the entries
    // durable; these make what the entries point at durable.
    let mut index = HistoryHeader::new(thread, created_at).line()?;
    for turn in &source_turns {
        atomic_write(
            &staged_turns.join(format!("{}.jsonl", turn.id)),
            &payload_file_bytes(turn)?,
        )
        .await?;
        index.push_str(&TurnRecord::from_turn(turn).line()?);
    }
    let staged_index = staging.join("history.jsonl");
    atomic_write(&staged_index, index.as_bytes()).await?;

    // 3. Verify the rebuild by reading it back, and abort without committing on any mismatch.
    verify_staged(&staging, &staged_index, &source_turns).await?;

    // 4. Commit: fsync the staged tree, then one rename.
    sync_dir(&staged_turns).await?;
    sync_dir(&staging).await?;
    fs::rename(&staging, paths.dir())
        .await
        .map_err(|e| PersistError::Io(e.to_string()))?;
    sync_dir(threads_dir).await?;

    // 5. Relocate — never delete — the originals.
    move_originals_to_legacy(&paths).await?;
    Ok(MigrationOutcome::Migrated)
}

/// Parse the format 1 history, treating an absent file as an empty one — a thread can have
/// metadata and no turns. A file that will not parse is an error, which aborts the migration.
async fn read_flat_history(flat_history: &Path) -> Result<Vec<Turn>, PersistError> {
    match fs::read_to_string(flat_history).await {
        Ok(data) => parse_turn_history(flat_history, &data),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(vec![]),
        Err(e) => Err(PersistError::Io(e.to_string())),
    }
}

/// The thread's creation time, for the history header. Falls back to now for a metadata record that
/// is missing or unreadable — the header timestamp is descriptive, and refusing to migrate over it
/// would strand the thread on a format the server no longer reads.
async fn read_flat_created_at(flat_metadata: &Path) -> DateTime<Utc> {
    let Ok(data) = fs::read(flat_metadata).await else {
        return Utc::now();
    };
    serde_json::from_slice::<serde_json::Value>(&data)
        .ok()
        .and_then(|value| {
            value
                .get("created_at")?
                .as_str()?
                .parse::<DateTime<Utc>>()
                .ok()
        })
        .unwrap_or_else(Utc::now)
}

/// Re-read the staged directory and compare turn ids, order, and count against the source.
async fn verify_staged(
    staging: &Path,
    staged_index: &Path,
    source_turns: &[Turn],
) -> Result<(), PersistError> {
    let data = fs::read_to_string(staged_index)
        .await
        .map_err(|e| PersistError::Io(e.to_string()))?;
    let records = parse_history_index(staged_index, &data)?;
    let staged_ids: Vec<_> = records.iter().map(|record| record.turn_id).collect();
    let source_ids: Vec<_> = source_turns.iter().map(|turn| turn.id).collect();
    if staged_ids != source_ids {
        return Err(PersistError::Invalid(format!(
            "{}: staged history index does not match the source ({} of {} turns matched in order)",
            staging.display(),
            staged_ids
                .iter()
                .zip(&source_ids)
                .take_while(|(a, b)| a == b)
                .count(),
            source_ids.len()
        )));
    }
    for record in &records {
        let payload_path = staging
            .join("turns")
            .join(format!("{}.jsonl", record.turn_id));
        let data = fs::read_to_string(&payload_path)
            .await
            .map_err(|e| PersistError::Io(e.to_string()))?;
        parse_turn_payload(&payload_path, &data)?;
    }
    Ok(())
}

/// Move the format 1 originals under `legacy/`. Idempotent, and the step a crash may leave undone.
async fn move_originals_to_legacy(paths: &ThreadPaths) -> Result<(), PersistError> {
    let flat_metadata = paths.flat_metadata();
    let flat_history = paths.flat_history();
    if !exists(&flat_metadata).await && !exists(&flat_history).await {
        return Ok(());
    }
    let legacy = paths.legacy_dir();
    fs::create_dir_all(&legacy)
        .await
        .map_err(|e| PersistError::Io(e.to_string()))?;
    for (from, to) in [
        (flat_history, legacy.join("history.jsonl")),
        (flat_metadata, legacy.join("thread.json")),
    ] {
        if exists(&from).await {
            fs::rename(&from, &to)
                .await
                .map_err(|e| PersistError::Io(e.to_string()))?;
        }
    }
    Ok(())
}

/// Parse a format 1 history: one whole `Turn` per line.
///
/// A repeated turn id keeps its first line, as the format 1 reader always did. A torn *final* line
/// is the crash this format tolerated by design and is skipped; any other line that will not parse
/// is corruption and fails the whole history.
pub fn parse_turn_history(path: &Path, data: &str) -> Result<Vec<Turn>, PersistError> {
    let lines: Vec<&str> = data.lines().filter(|l| !l.trim().is_empty()).collect();
    let mut turns = Vec::with_capacity(lines.len());
    let mut seen_turn_ids = HashSet::new();
    let last = lines.len().saturating_sub(1);
    for (i, line) in lines.iter().enumerate() {
        match serde_json::from_str::<Turn>(line) {
            Ok(turn) => {
                if seen_turn_ids.insert(turn.id) {
                    turns.push(turn);
                }
            }
            Err(_) if i == last => {}
            Err(e) => {
                return Err(PersistError::Corrupt(format!(
                    "{}: line {}: {}",
                    path.display(),
                    i + 1,
                    e
                )));
            }
        }
    }
    Ok(turns)
}

/// Whether this thread still holds pre-migration originals under `legacy/`.
pub async fn has_legacy_data(threads_dir: &Path, thread: ThreadId) -> bool {
    is_dir(&ThreadPaths::new(threads_dir.to_path_buf(), thread).legacy_dir()).await
}

/// Delete one thread's retained format 1 originals. Returns whether anything was removed.
///
/// Separate and explicit because it is the only step of the migration that can destroy
/// transcript history — the part of a user's data nothing else can reconstruct.
pub async fn prune_legacy_data(threads_dir: &Path, thread: ThreadId) -> Result<bool, PersistError> {
    let legacy = ThreadPaths::new(threads_dir.to_path_buf(), thread).legacy_dir();
    if !is_dir(&legacy).await {
        return Ok(false);
    }
    fs::remove_dir_all(&legacy)
        .await
        .map_err(|e| PersistError::Io(e.to_string()))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use chrono::Utc;
    use giskard_core::ids::{ItemId, ProjectId, TurnId};
    use giskard_core::item::{Item, ItemPayload};
    use giskard_core::model::ModelRef;
    use giskard_core::thread::ThreadKind;
    use giskard_core::token::{TokenLedger, TokenUsage};
    use giskard_core::turn::{
        Mode, PermissionPreset, TurnMode, TurnModel, TurnStatus, TurnStatusKind,
    };
    use giskard_core::user_input::UserInput;
    use giskard_persist::PersistStore;
    use giskard_persist::store::ThreadFile;
    use tempfile::TempDir;

    use super::*;

    fn make_store() -> (TempDir, PersistStore) {
        let tmp = TempDir::new().unwrap();
        let store = PersistStore::new(tmp.path().to_path_buf());
        (tmp, store)
    }

    fn test_model() -> ModelRef {
        ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        }
    }

    fn test_thread(project_id: ProjectId, thread_id: ThreadId) -> ThreadFile {
        let now = Utc::now();
        ThreadFile {
            revision: 0,
            version: 1,
            id: thread_id,
            project_id,
            title: "Thread".into(),
            harness_thread_id: "native-thread".into(),
            harness: "codex".into(),
            parent_thread_id: None,
            spawned_by_turn_id: None,
            kind: ThreadKind::Primary,
            mode: TurnMode::Known(Mode::Build),
            current_model: TurnModel::Known(test_model()),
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

    fn item(text: &str) -> Item {
        Item {
            id: ItemId::new(),
            harness_item_id: format!("native-{text}"),
            payload: ItemPayload::AgentMessage { text: text.into() },
            created_at: Utc::now(),
        }
    }

    fn turn_with_items(prompt: &str, items: Vec<Item>) -> Turn {
        Turn {
            id: TurnId::new(),
            user_input: UserInput::text(prompt),
            items,
            model: TurnModel::Known(test_model()),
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
        }
    }

    /// Lay a thread out the way the store did before the per-turn payload split: a flat
    /// `threads/<id>.json` beside a flat `threads/<id>.jsonl` holding one whole `Turn` per line.
    async fn write_format1_thread(
        store: &PersistStore,
        project: ProjectId,
        thread: &ThreadFile,
        turns: &[Turn],
    ) {
        let threads_dir = store.threads_dir(project);
        fs::create_dir_all(&threads_dir).await.unwrap();
        fs::write(
            threads_dir.join(format!("{}.json", thread.id)),
            serde_json::to_vec_pretty(thread).unwrap(),
        )
        .await
        .unwrap();
        let mut history = String::new();
        for turn in turns {
            history.push_str(&serde_json::to_string(turn).unwrap());
            history.push('\n');
        }
        fs::write(
            threads_dir.join(format!("{}.jsonl", thread.id)),
            history.as_bytes(),
        )
        .await
        .unwrap();
    }

    fn needs_migration<T>(result: Result<T, PersistError>) -> bool {
        matches!(result, Err(PersistError::NeedsMigration { .. }))
    }

    #[tokio::test]
    async fn a_format1_thread_migrates_turn_for_turn_and_re_running_is_a_no_op() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let tid = ThreadId::new();
        let threads_dir = store.threads_dir(pid);
        let source: Vec<Turn> = (0..3)
            .map(|i| turn_with_items(&format!("prompt {i}"), vec![item(&format!("item {i}"))]))
            .collect();
        let metadata = test_thread(pid, tid);
        write_format1_thread(&store, pid, &metadata, &source).await;

        // The store refuses the turns until the migration has run.
        assert!(needs_migration(store.load_all_turns(pid, tid).await));
        assert_eq!(
            migrate_thread(&threads_dir, tid).await.unwrap(),
            MigrationOutcome::Migrated
        );
        let loaded = store.load_all_turns(pid, tid).await.unwrap();
        assert_eq!(
            loaded.iter().map(|turn| turn.id).collect::<Vec<_>>(),
            source.iter().map(|turn| turn.id).collect::<Vec<_>>()
        );
        assert_eq!(loaded[1].items, source[1].items);
        assert_eq!(loaded[2].user_input, source[2].user_input);

        // Metadata survives byte-for-byte, and the originals are relocated, never deleted.
        let paths = ThreadPaths::new(threads_dir.clone(), tid);
        assert_eq!(
            store.load_thread(pid, tid).await.unwrap().unwrap(),
            metadata
        );
        assert!(!paths.flat_metadata().exists());
        assert!(!paths.flat_history().exists());
        assert!(paths.legacy_dir().join("thread.json").exists());
        assert!(paths.legacy_dir().join("history.jsonl").exists());
        assert!(has_legacy_data(&threads_dir, tid).await);

        // Re-running changes nothing.
        let committed = fs::read_to_string(paths.history()).await.unwrap();
        assert_eq!(
            migrate_thread(&threads_dir, tid).await.unwrap(),
            MigrationOutcome::AlreadyCurrent
        );
        assert_eq!(
            fs::read_to_string(paths.history()).await.unwrap(),
            committed
        );

        // Pruning is separate and explicit, because it is the step that destroys transcript data.
        assert!(prune_legacy_data(&threads_dir, tid).await.unwrap());
        assert!(!has_legacy_data(&threads_dir, tid).await);
        assert!(!prune_legacy_data(&threads_dir, tid).await.unwrap());
        assert_eq!(store.load_all_turns(pid, tid).await.unwrap().len(), 3);
    }

    /// A dry run previews through the migration's own classifier, so it names every case the real
    /// run acts on — including the thread caught between the commit rename and the legacy move,
    /// which a bare format check reports as having nothing to do.
    #[tokio::test]
    async fn a_planned_migration_names_every_case_the_real_one_acts_on() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let threads_dir = store.threads_dir(pid);

        let absent = ThreadId::new();
        assert_eq!(
            planned_outcome(&threads_dir, absent).await,
            MigrationOutcome::Absent
        );

        let current = ThreadId::new();
        store
            .create_thread(pid, test_thread(pid, current))
            .await
            .unwrap();
        assert_eq!(
            planned_outcome(&threads_dir, current).await,
            MigrationOutcome::AlreadyCurrent
        );

        let flat = ThreadId::new();
        write_format1_thread(&store, pid, &test_thread(pid, flat), &[]).await;
        assert_eq!(
            planned_outcome(&threads_dir, flat).await,
            MigrationOutcome::Migrated
        );

        // Both shapes on disk: the rebuild is committed, the relocation is not.
        let interrupted = ThreadId::new();
        let paths = ThreadPaths::new(threads_dir.clone(), interrupted);
        fs::create_dir_all(paths.dir()).await.unwrap();
        fs::write(paths.flat_metadata(), b"{}").await.unwrap();
        assert_eq!(
            planned_outcome(&threads_dir, interrupted).await,
            MigrationOutcome::FinishedLegacyMove
        );

        // Every plan matches what the run actually does.
        for thread in [absent, current, flat, interrupted] {
            let planned = planned_outcome(&threads_dir, thread).await;
            assert_eq!(
                migrate_thread(&threads_dir, thread).await.unwrap(),
                planned,
                "the plan and the act disagreed about {thread}"
            );
        }
    }

    /// The one thing a plan cannot know is whether the work will succeed.
    #[tokio::test]
    async fn a_plan_cannot_predict_a_migration_that_will_fail() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let tid = ThreadId::new();
        let threads_dir = store.threads_dir(pid);
        write_format1_thread(&store, pid, &test_thread(pid, tid), &[]).await;
        let good = serde_json::to_string(&turn_with_items("good", vec![])).unwrap();
        fs::write(
            ThreadPaths::new(threads_dir.clone(), tid).flat_history(),
            format!("torn interior line\n{good}\n"),
        )
        .await
        .unwrap();

        assert_eq!(
            planned_outcome(&threads_dir, tid).await,
            MigrationOutcome::Migrated,
            "the plan reads the layout, not the history"
        );
        assert!(migrate_thread(&threads_dir, tid).await.is_err());
    }

    /// A crash between the commit rename and the legacy move leaves both shapes on disk. The store
    /// refuses the thread's turns until the next run finishes the move.
    #[tokio::test]
    async fn a_migration_interrupted_after_the_commit_rename_is_finished_by_the_next_run() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let tid = ThreadId::new();
        let threads_dir = store.threads_dir(pid);
        let source = vec![turn_with_items("prompt", vec![item("output")])];
        write_format1_thread(&store, pid, &test_thread(pid, tid), &source).await;

        // Migrate, then put the originals back where the crash would have left them.
        let paths = ThreadPaths::new(threads_dir.clone(), tid);
        migrate_thread(&threads_dir, tid).await.unwrap();
        for (from, to) in [
            (
                paths.legacy_dir().join("thread.json"),
                paths.flat_metadata(),
            ),
            (
                paths.legacy_dir().join("history.jsonl"),
                paths.flat_history(),
            ),
        ] {
            fs::rename(from, to).await.unwrap();
        }
        fs::remove_dir_all(paths.legacy_dir()).await.unwrap();
        assert!(paths.flat_metadata().exists() && paths.dir().exists());
        assert!(needs_migration(store.load_all_turns(pid, tid).await));

        assert_eq!(
            migrate_thread(&threads_dir, tid).await.unwrap(),
            MigrationOutcome::FinishedLegacyMove
        );
        assert!(!paths.flat_metadata().exists());
        assert!(!paths.flat_history().exists());
        assert!(paths.legacy_dir().join("history.jsonl").exists());
        let loaded = store.load_all_turns(pid, tid).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, source[0].id);
    }

    /// A staged migration that never committed is discarded and rebuilt, not adopted.
    #[tokio::test]
    async fn a_staged_migration_left_by_a_crash_is_discarded_and_rebuilt() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let tid = ThreadId::new();
        let threads_dir = store.threads_dir(pid);
        let source = vec![turn_with_items("prompt", vec![item("output")])];
        write_format1_thread(&store, pid, &test_thread(pid, tid), &source).await;

        let paths = ThreadPaths::new(threads_dir.clone(), tid);
        fs::create_dir_all(paths.migrating_dir().join("turns"))
            .await
            .unwrap();
        fs::write(paths.migrating_dir().join("history.jsonl"), b"garbage\n")
            .await
            .unwrap();

        assert_eq!(
            migrate_thread(&threads_dir, tid).await.unwrap(),
            MigrationOutcome::Migrated
        );
        assert!(!paths.migrating_dir().exists());
        assert_eq!(
            store
                .load_all_turns(pid, tid)
                .await
                .unwrap()
                .iter()
                .map(|turn| turn.id)
                .collect::<Vec<_>>(),
            vec![source[0].id]
        );
    }

    /// A format 1 history with a bad interior line cannot be rebuilt without losing turns, so the
    /// migration aborts and the thread stays as it was: refused, with its record intact.
    #[tokio::test]
    async fn an_unmigratable_history_leaves_the_thread_on_format_1_rather_than_losing_turns() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let tid = ThreadId::new();
        let threads_dir = store.threads_dir(pid);
        write_format1_thread(&store, pid, &test_thread(pid, tid), &[]).await;
        let flat_history = ThreadPaths::new(threads_dir.clone(), tid).flat_history();
        let good = serde_json::to_string(&turn_with_items("good", vec![])).unwrap();
        fs::write(&flat_history, format!("torn interior line\n{good}\n"))
            .await
            .unwrap();

        assert!(matches!(
            migrate_thread(&threads_dir, tid).await.unwrap_err(),
            PersistError::Corrupt(_)
        ));
        assert!(!ThreadPaths::new(threads_dir.clone(), tid).dir().exists());
        assert!(needs_migration(store.load_all_turns(pid, tid).await));
        assert!(store.load_thread(pid, tid).await.unwrap().is_some());

        // Repairing the file and running again migrates it.
        fs::write(&flat_history, format!("{good}\n")).await.unwrap();
        assert_eq!(
            migrate_thread(&threads_dir, tid).await.unwrap(),
            MigrationOutcome::Migrated
        );
        assert_eq!(store.load_all_turns(pid, tid).await.unwrap().len(), 1);
    }

    /// A format 1 thread holding a command marked truncated without its original sizes migrates
    /// like any other: the sizes are optional (spec BR1).
    #[tokio::test]
    async fn a_flat_thread_with_a_command_without_its_sizes_migrates() {
        let (_tmp, store) = make_store();
        let pid = ProjectId::new();
        let tid = ThreadId::new();
        let threads_dir = store.threads_dir(pid);
        let command = Item {
            id: ItemId::new(),
            harness_item_id: "native-command".into(),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: "cargo test".into(),
                cwd: "/tmp/project".into(),
                output: "all tests passed".into(),
                output_truncated: true,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: Some(0),
                status: Some("completed".into()),
                process_id: Some("pid-1".into()),
                duration_ms: Some(4200),
            },
            created_at: Utc::now(),
        };
        let turn = turn_with_items("go", vec![command.clone()]);
        write_format1_thread(
            &store,
            pid,
            &test_thread(pid, tid),
            std::slice::from_ref(&turn),
        )
        .await;

        let flat = ThreadPaths::new(threads_dir.clone(), tid).flat_history();
        let read = parse_turn_history(&flat, &std::fs::read_to_string(&flat).unwrap()).unwrap();
        assert_eq!(read[0].items, vec![command.clone()]);

        migrate_thread(&threads_dir, tid).await.unwrap();
        let turns = store.load_all_turns(pid, tid).await.unwrap();
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].items, vec![command.clone()]);
        let output = store
            .load_command_output(pid, tid, turn.id, command.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.output, "all tests passed");
        assert!(output.output_truncated);
        assert_eq!(
            output.original_bytes,
            "all tests passed".len() as u64,
            "the size of what was kept"
        );
    }
}
