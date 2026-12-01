//! The live turn file: `threads/<thread_id>/live.jsonl`, the in-flight turn's payload.
//!
//! While a turn runs, its payload accumulates here in the payload format, so a crash can no longer
//! lose the prompt or a completed item (spec §5.4, LF1–LF8):
//!
//! - **Birth** registers the thread's entry, then creates the file only if none exists and writes
//!   the prologue, the `turn_header` and the prompt, in one write and one fsync.
//! - **Extension** appends one `item` record per completion and one `usage` record per usage
//!   update, each in one `write_all` with no fsync, exactly like a payload amendment.
//! - **Commit** appends what the file still lacks (any item an append missed, the status and diff
//!   records), fsyncs and renames the file into `turns/`; the index record follows as for any
//!   commit, and then the entry goes.
//! - A live file whose thread has **no entry** is a turn its writer stopped inside: the process
//!   died, or the forwarder stopped without committing and let go of the file. Reads show it as
//!   an `Interrupted` turn without writing anything, and opening the thread commits it.
//!
//! **A file that holds a turn is never deleted**, and never replaced by a whole write: it is the
//! one copy already on disk. A failed append leaves the file as it is and the commit completes
//! it. A commit that cannot finish or move the file fails and leaves it in place, and one whose
//! index record cannot be appended moves the payload back; either way a restart finds a crashed
//! turn to recover. The whole-file write is only for a turn that has no live file of its own (a
//! flat-layout thread, a failed birth). Recovering a crashed file is required: a new live file
//! cannot be born over it, so a failed recovery refuses the turn (the caller's decision).

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Utc};

use giskard_core::diff::CapturedDiffRecord;
use giskard_core::ids::{ItemId, ProjectId, ThreadId, TurnId};
use giskard_core::item::Item;
use giskard_core::model::ModelRef;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Turn, TurnMode, TurnModel, TurnStatus};
use giskard_core::user_input::UserInput;

use super::{PayloadSource, PersistStore, ThreadRecency, TurnCommitOutcome, path_exists};
use crate::PersistError;
use crate::history::{self, TurnPayload, TurnRecord};
use crate::layout::{ThreadLayout, ThreadPaths};

/// One thread's live turn file, as its writer holds it.
///
/// The entry's existence is the ownership claim readers check. `file` is the handle the entry
/// opened at birth. An entry without one has no file of its own to write: its birth failed, or
/// its commit took the handle to finish the file.
///
/// The writer never deletes a file that holds a turn. A failed append leaves the file as it is,
/// and the commit completes it in place or fails and leaves it for recovery.
#[derive(Debug)]
pub(super) struct LiveTurnEntry {
    turn_id: TurnId,
    /// Shared with the blocking task of an append in progress, so the entry never gives it up
    /// between two appends.
    file: Option<Arc<std::fs::File>>,
    /// The item each display index was last written with: what the file holds, so the commit
    /// appends exactly the items it lacks. A failed append clears its slot.
    appended: Vec<Option<ItemId>>,
    /// A write failed and may have left part of a record at the end of the file. The next write
    /// starts on a new line, so the torn one stays its own line, which a reader skips and counts.
    torn: bool,
    /// An append already failed for this turn and was logged at `warn`: the next ones, on a disk
    /// that stays full or a runtime that keeps missing bodies, log at `debug`.
    append_failed: bool,
}

/// What finishing a turn's live file did, for the commit to act on.
pub(super) enum LiveFinish {
    /// This turn has no live file of its own to finish: write the payload whole, or keep the one
    /// already durable in `turns/`.
    NotLive,
    /// The live file now also has its committed name in `turns/`. It keeps its live name, and
    /// the entry stays registered, until the index record follows.
    Linked,
    /// The live file could not be finished or moved into `turns/`. It stays where it is, with its
    /// entry, and the commit fails: the file is the turn's durable copy, never to be replaced.
    Blocked(PersistError),
}

/// What [`PersistStore::begin_live_turn`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiveTurnOutcome {
    /// The live file exists and holds the prologue; appends and commit go through it.
    Begun,
    /// A flat-layout thread has no per-turn files, so it gets no live file (as LA4 for
    /// amendments). The turn commits whole, as before.
    Unsupported,
    /// The file could not be created or written, already logged. The turn commits whole.
    Failed,
}

/// A crashed turn [`PersistStore::recover_live_turn`] committed, for the caller to credit the
/// ledgers with and to publish.
#[derive(Debug)]
pub struct RecoveredTurn {
    pub turn_id: TurnId,
    pub model: TurnModel,
    pub usage: TokenUsage,
    pub completed_at: DateTime<Utc>,
    pub items: usize,
    pub commit: TurnCommitOutcome,
}

/// One live turn file on disk, as `giskard-admin validate` reports it (D8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveTurnFileReport {
    pub path: PathBuf,
    /// The turn the file's header names, when the header is readable.
    pub turn_id: Option<TurnId>,
    pub items: usize,
    /// Why the file could not be read, when it could not.
    pub error: Option<String>,
}

impl PersistStore {
    /// Begin a live turn file for `turn_id` (D2).
    ///
    /// Under the thread lock: registers the thread's entry first, so a reader never mistakes the
    /// file being born for a crashed one, then creates `live.jsonl` only if none exists and writes
    /// and fsyncs the prologue. A file already at the path is never touched: a forwarder
    /// recovers when it starts, before any birth, so it is a bug, logged at `error`. Every failure leaves an entry without a
    /// handle, which turns the later appends into no-ops and makes the commit write the payload
    /// whole.
    #[allow(clippy::too_many_arguments)]
    pub async fn begin_live_turn(
        &self,
        project: ProjectId,
        thread: ThreadId,
        turn_id: TurnId,
        user_input: &UserInput,
        model: &TurnModel,
        mode: TurnMode,
        started_at: DateTime<Utc>,
    ) -> LiveTurnOutcome {
        self.ensure_migrated(project, thread).await;
        let lock = self.thread_lock(thread).await;
        let _guard = lock.lock().await;
        let paths = self.thread_paths(project, thread).await;
        if paths.layout() == ThreadLayout::Flat {
            tracing::debug!(
                %project,
                %thread,
                %turn_id,
                action = "begin_live_turn",
                "flat-layout thread has no per-turn files; no live turn file"
            );
            return LiveTurnOutcome::Unsupported;
        }

        let key = (project, thread);
        let replaced = self.live_turns.lock().await.insert(
            key,
            LiveTurnEntry {
                turn_id,
                file: None,
                appended: Vec::new(),
                torn: false,
                append_failed: false,
            },
        );
        if let Some(existing) = replaced {
            // A forwarder recovers when it starts, before it can attach any turn, and that
            // removes the thread's entry; so one still here is a bug. Replacing it closes its handle and never deletes its file: `create_new`
            // below then refuses that file, this turn commits whole, and the file is left for the
            // next recovery, which commits it or finds its turn already indexed.
            tracing::error!(
                %project,
                %thread,
                %turn_id,
                existing_turn_id = %existing.turn_id,
                action = "begin_live_turn",
                "a live entry was still registered at birth; releasing it and keeping its file"
            );
        }

        let prologue = history::live_turn_prologue(turn_id, user_input, model, mode, started_at);
        let path = paths.live_turn();
        let created = match prologue {
            Ok(bytes) => {
                let path = path.clone();
                tokio::task::spawn_blocking(move || create_live_file(&path, &bytes))
                    .await
                    .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())))
            }
            Err(e) => Err(std::io::Error::other(e.to_string())),
        };

        let mut registry = self.live_turns.lock().await;
        let Some(entry) = registry.get_mut(&key) else {
            // Only project deletion removes an entry without the thread lock, and it removes the
            // project's directory, file included, with it.
            tracing::warn!(
                %project,
                %thread,
                %turn_id,
                action = "begin_live_turn",
                "the live turn entry was removed during birth; the project is being deleted"
            );
            return LiveTurnOutcome::Failed;
        };
        match created {
            Ok(file) => {
                entry.file = Some(Arc::new(file));
                LiveTurnOutcome::Begun
            }
            Err(error) => {
                if error.kind() == std::io::ErrorKind::AlreadyExists {
                    tracing::error!(
                        %project,
                        %thread,
                        %turn_id,
                        path = %path.display(),
                        action = "begin_live_turn",
                        "a live turn file is already in place; leaving it and committing this turn whole"
                    );
                } else {
                    tracing::warn!(
                        %project,
                        %thread,
                        %turn_id,
                        path = %path.display(),
                        %error,
                        action = "begin_live_turn",
                        "could not begin the live turn file; this turn will be committed whole"
                    );
                }
                LiveTurnOutcome::Failed
            }
        }
    }

    /// Append one completed item at display position `index` (D3). `captured` must hold the diff
    /// bodies of the item's file-change descriptors: the record carries them inline, since a
    /// descriptor on disk resolves to nothing once the runtime holding the body is gone. Best
    /// effort: a failure is logged and leaves the file as it is, later appends carry on, and the
    /// commit writes the item again (D6).
    pub async fn append_live_item(
        &self,
        project: ProjectId,
        thread: ThreadId,
        turn_id: TurnId,
        index: usize,
        item: &Item,
        captured: &[CapturedDiffRecord],
    ) {
        let line = history::item_with_inline_diffs(item, captured)
            .and_then(|item| history::payload_item_line_indexed(index, &item));
        self.append_live_line(
            project,
            thread,
            turn_id,
            "append_live_item",
            line,
            Some((index, item.id)),
        )
        .await;
    }

    /// Append one `usage` record (D3). `model` is the model the turn has resolved to, after the
    /// forwarder's adoption rules, which is what the index record would have carried.
    pub async fn append_live_usage(
        &self,
        project: ProjectId,
        thread: ThreadId,
        turn_id: TurnId,
        usage: &TokenUsage,
        model: Option<&ModelRef>,
    ) {
        let line = history::payload_usage_line(usage, model);
        self.append_live_line(project, thread, turn_id, "append_live_usage", line, None)
            .await;
    }

    async fn append_live_line(
        &self,
        project: ProjectId,
        thread: ThreadId,
        turn_id: TurnId,
        action: &'static str,
        line: Result<String, PersistError>,
        slot: Option<(usize, ItemId)>,
    ) {
        self.ensure_migrated(project, thread).await;
        let lock = self.thread_lock(thread).await;
        let _guard = lock.lock().await;
        let key = (project, thread);
        let (file, torn) = {
            let registry = self.live_turns.lock().await;
            let Some(entry) = registry.get(&key) else {
                // No live file for this turn: a flat-layout thread, or a project being deleted.
                return;
            };
            if entry.turn_id != turn_id {
                tracing::warn!(
                    %project,
                    %thread,
                    %turn_id,
                    registered_turn_id = %entry.turn_id,
                    action,
                    "live turn append names another turn than the registered one; ignoring it"
                );
                return;
            }
            // A failed birth, already logged: there is no file to append to.
            let Some(file) = entry.file.clone() else {
                return;
            };
            (file, entry.torn)
        };

        // The entry keeps its own handle and stays registered during the blocking write, so
        // readers still see the file as owned; the thread lock keeps every other writer out.
        // `Err` carries whether the file may have been written to.
        let written: Result<(), (String, bool)> = match line {
            Ok(line) => {
                let record = if torn { format!("\n{line}") } else { line };
                tokio::task::spawn_blocking(move || (&*file).write_all(record.as_bytes()))
                    .await
                    .map_err(|e| e.to_string())
                    .and_then(|written| written.map_err(|e| e.to_string()))
                    .map_err(|error| (error, true))
            }
            Err(e) => Err((e.to_string(), false)),
        };
        let mut registry = self.live_turns.lock().await;
        let Some(entry) = registry.get_mut(&key) else {
            return;
        };
        match written {
            Ok(()) => {
                entry.torn = false;
                if let Some((index, item)) = slot {
                    if entry.appended.len() <= index {
                        entry.appended.resize(index + 1, None);
                    }
                    entry.appended[index] = Some(item);
                }
            }
            // Best effort: the file keeps everything it already holds, and the commit appends
            // what it lacks. Whatever this record replaced is no longer the item's last word,
            // so its slot is cleared and the commit writes it again.
            Err((error, wrote)) => {
                if let Some((index, _)) = slot
                    && let Some(recorded) = entry.appended.get_mut(index)
                {
                    *recorded = None;
                }
                let repeated = std::mem::replace(&mut entry.append_failed, true);
                entry.torn |= wrote;
                drop(registry);
                if repeated {
                    tracing::debug!(%project, %thread, %turn_id, action, %error,
                        "live turn file append failed again");
                } else {
                    tracing::warn!(
                        %project,
                        %thread,
                        %turn_id,
                        action,
                        %error,
                        "live turn file append failed; the file is kept, and the commit will \
                         append what it is missing"
                    );
                }
            }
        }
    }

    /// Finish the committing turn's live file in place (D5), under the thread lock the commit
    /// holds.
    ///
    /// Appends what the file still lacks (any item an append missed, then the status and diff
    /// records), fsyncs, and gives the file its committed name in `turns/`. The live name and the
    /// entry stay until the commit has appended the index record
    /// ([`Self::drop_live_name`]), so a reader never sees an unowned file for a turn that is
    /// committing.
    ///
    /// The file is never deleted and never replaced by a whole write. If it cannot be finished
    /// or moved, it stays where it is with its entry and the commit fails
    /// ([`LiveFinish::Blocked`]): after a restart it is recovered as a crashed turn. The rename
    /// never replaces what is already at the target either. This turn's own payload there is
    /// kept, as on a retry, and the live file is set aside beside it.
    ///
    /// [`LiveFinish::NotLive`] is a turn with no live file of its own: no entry, an entry whose
    /// birth failed, or another turn's entry. The commit then writes the payload whole.
    pub(super) async fn finish_live_turn_unlocked(
        &self,
        project: ProjectId,
        thread: ThreadId,
        paths: &ThreadPaths,
        turn: &Turn,
        captured: &[CapturedDiffRecord],
    ) -> LiveFinish {
        let key = (project, thread);
        let (file, appended, torn) = {
            let mut registry = self.live_turns.lock().await;
            let Some(entry) = registry.get_mut(&key) else {
                return LiveFinish::NotLive;
            };
            if entry.turn_id != turn.id {
                tracing::warn!(
                    %project,
                    %thread,
                    turn_id = %turn.id,
                    registered_turn_id = %entry.turn_id,
                    action = "finish_live_turn",
                    "another turn's live entry is registered; leaving it and its file for \
                     recovery, and committing this turn whole"
                );
                return LiveFinish::NotLive;
            }
            // The commit takes the handle: from here the entry only marks the file as owned.
            let Some(file) = entry.file.take() else {
                // A failed birth, already logged: this entry never had a file of its own.
                registry.remove(&key);
                return LiveFinish::NotLive;
            };
            (file, std::mem::take(&mut entry.appended), entry.torn)
        };
        let live_path = paths.live_turn();
        let committed = paths.turn_payload(turn.id);

        let blocked = |error: String| {
            tracing::error!(
                %project,
                %thread,
                turn_id = %turn.id,
                path = %live_path.display(),
                %error,
                action = "finish_live_turn",
                "could not finish the live turn file; keeping it and failing the commit"
            );
            // The entry stays registered, without its handle, so readers keep treating the file
            // as owned while the turn stays blocked in memory.
            LiveFinish::Blocked(PersistError::Io(format!(
                "{}: {error}; the live turn file was kept",
                live_path.display()
            )))
        };

        let (tail, completed) = match commit_tail(turn, captured, &appended, torn) {
            Ok(tail) => tail,
            Err(error) => return blocked(error.to_string()),
        };
        if completed > 0 {
            tracing::warn!(
                %project,
                %thread,
                turn_id = %turn.id,
                items = completed,
                action = "finish_live_turn",
                "the live turn file was missing items an append failed to write; appended them"
            );
        }
        let finished = {
            let (live_path, turns_dir, committed) =
                (live_path.clone(), paths.turns_dir(), committed.clone());
            tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                (&*file).write_all(tail.as_bytes())?;
                file.sync_all()?;
                // The last handle: no append is in flight under the thread lock.
                drop(file);
                std::fs::create_dir_all(&turns_dir)?;
                link_noreplace(&live_path, &committed)
            })
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e.to_string())))
        };
        match finished {
            Ok(()) => LiveFinish::Linked,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                // Only this turn's own readable payload at the target is a commit already made.
                match read_payload_strict(&committed).await {
                    Ok(Some(payload))
                        if payload.header.as_ref().map(|header| header.turn_id)
                            == Some(turn.id) => {}
                    Ok(_) => {
                        return blocked(format!(
                            "{} is occupied by a payload of another turn",
                            committed.display()
                        ));
                    }
                    Err(error) => {
                        return blocked(format!("{} is occupied: {error}", committed.display()));
                    }
                }
                // The durable payload is kept, as the commit keeps one on a retry, and it warns
                // that it did. The live file is a second copy at a path the next turn needs.
                match set_live_file_aside(&live_path, "superseded").await {
                    Ok(aside) => {
                        tracing::warn!(
                            %project,
                            %thread,
                            turn_id = %turn.id,
                            aside_path = %aside.display(),
                            action = "finish_live_turn",
                            "this turn's payload is already committed; set the live file aside"
                        );
                        self.live_turns.lock().await.remove(&key);
                        LiveFinish::NotLive
                    }
                    Err(error) => blocked(error.to_string()),
                }
            }
            Err(error) => blocked(error.to_string()),
        }
    }

    /// The second half of the move into `turns/`, once the index names the turn: remove the live
    /// name and release the writer entry. The file is the payload under its committed name.
    ///
    /// The live name goes last so that a turn is never in neither place. Recovery commits a file
    /// with no writer, which every history read shows; unlinking it before the index record
    /// existed would hide the turn from a read in between, and recovery runs as a thread is
    /// opened, which is when its history is first read.
    pub(super) async fn drop_live_name(
        &self,
        project: ProjectId,
        thread: ThreadId,
        paths: &ThreadPaths,
        turn_id: TurnId,
    ) {
        let live = paths.live_turn();
        if let Err(error) = remove_file_strict(&live).await {
            // The turn is committed either way. The name left behind is a leftover of an indexed
            // turn, which reads ignore and the next recovery deletes.
            tracing::warn!(
                %project,
                %thread,
                %turn_id,
                path = %live.display(),
                %error,
                action = "drop_live_name",
                "could not remove the live name of a committed turn; the next recovery will"
            );
        }
        self.live_turns.lock().await.remove(&(project, thread));
    }

    /// Undo the first half of the move, because the turn's index record could not be appended:
    /// remove the committed name. Unreferenced in `turns/` it would be invisible; the file keeps
    /// its live name, where the thread's next recovery commits it. A committing writer's entry
    /// stays registered, so the file reads as owned while the turn is blocked in memory.
    pub(super) async fn drop_committed_name(
        &self,
        project: ProjectId,
        thread: ThreadId,
        paths: &ThreadPaths,
        turn_id: TurnId,
    ) {
        let (committed, live) = (paths.turn_payload(turn_id), paths.live_turn());
        // Only ever the second name of the live file: never a payload that is the one copy.
        let removed = if same_file(&live, &committed) {
            tokio::fs::remove_file(&committed)
                .await
                .map_err(|e| e.to_string())
        } else {
            Err("it is not the live file's second name".to_owned())
        };
        match removed {
            Ok(()) => tracing::warn!(
                %project,
                %thread,
                %turn_id,
                path = %live.display(),
                action = "drop_committed_name",
                "the turn's index record could not be appended; its payload stays at the live \
                 path for the next recovery to commit"
            ),
            Err(error) => tracing::error!(
                %project,
                %thread,
                %turn_id,
                path = %committed.display(),
                %error,
                action = "drop_committed_name",
                "could not withdraw the payload after its index append failed; it is left \
                 unreferenced"
            ),
        }
    }

    /// The turn a crashed `live.jsonl` holds, for reads to show (D7): the thread has no entry, the
    /// file exists, and its prologue is complete.
    ///
    /// The lookup and the `open` are one step under the registry's mutex, which birth and commit
    /// also take to change the entry, so the answer holds for the file read. Birth registers
    /// before it creates the file and refuses an existing one; commit renames before it removes the
    /// entry. Reading itself happens after the mutex is released. Never writes, never quarantines:
    /// a file this cannot read is skipped and left for recovery.
    pub(super) async fn crashed_live_turn(
        &self,
        project: ProjectId,
        thread: ThreadId,
    ) -> Option<Turn> {
        let paths = self.thread_paths(project, thread).await;
        if paths.layout() == ThreadLayout::Flat {
            return None;
        }
        let path = paths.live_turn();
        let file = {
            let registry = self.live_turns.lock().await;
            if registry.contains_key(&(project, thread)) {
                return None;
            }
            match tokio::fs::File::open(&path).await {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
                Err(error) => {
                    tracing::debug!(path = %path.display(), %error, "cannot open live turn file");
                    return None;
                }
            }
        };
        let mut file = file;
        let mut data = String::new();
        if let Err(error) = tokio::io::AsyncReadExt::read_to_string(&mut file, &mut data).await {
            tracing::debug!(path = %path.display(), %error, "cannot read live turn file");
            return None;
        }
        match crashed_turn_of(&path, &data).await {
            Ok(crashed) => crashed.map(|crashed| crashed.turn),
            Err(error) => {
                tracing::debug!(
                    path = %path.display(),
                    %error,
                    "live turn file is not a readable turn; leaving it for recovery"
                );
                None
            }
        }
    }

    /// Let go of a turn's live file without committing it: the forwarder that was writing it is
    /// stopping, detached or without its runtime state, and will never finish the turn.
    ///
    /// Only the claim goes. The file stays, and with no writer it is exactly what a process
    /// crash leaves: reads show its turn as interrupted, and the thread's next recovery commits
    /// it. So there is one kind of leftover live file, however its writer stopped.
    pub async fn abandon_live_turn(&self, project: ProjectId, thread: ThreadId, turn_id: TurnId) {
        let lock = self.thread_lock(thread).await;
        let _guard = lock.lock().await;
        let mut registry = self.live_turns.lock().await;
        if registry
            .get(&(project, thread))
            .is_some_and(|entry| entry.turn_id == turn_id)
        {
            registry.remove(&(project, thread));
            drop(registry);
            tracing::warn!(
                %project,
                %thread,
                %turn_id,
                action = "abandon_live_turn",
                "the turn's writer stopped without committing it; its live file is left to be \
                 recovered as an interrupted turn"
            );
        }
    }

    /// Commit the thread's crashed live turn (D7).
    ///
    /// Called only by the thread's one forwarder, when it starts and while it owns no turn. A forwarder that stops
    /// without committing lets go of its file ([`Self::abandon_live_turn`]), so the file found
    /// here normally has no writer. A claim still registered is one whose forwarder died without
    /// saying so: it is released and its file recovered like any other.
    ///
    /// The file is read best effort, like any payload: a record that cannot be read costs that
    /// record, and a prompt that cannot be read is replaced by a placeholder, written into the
    /// file before it is committed.
    ///
    /// `Ok(None)` when there is nothing to commit: no file, a file whose prologue never completed
    /// (a birth the process died inside, deleted), a leftover whose turn the index already names
    /// (deleted), and a file past its prologue with no readable header, which cannot name its
    /// turn and is set aside as `live.jsonl.corrupt-<ts>`. `Err` when the file cannot be
    /// recovered or moved, a newer format included: it is left in place and the caller refuses
    /// the turn, so a new live file is never born over it.
    pub async fn recover_live_turn(
        &self,
        project: ProjectId,
        thread: ThreadId,
    ) -> Result<Option<RecoveredTurn>, PersistError> {
        self.ensure_migrated(project, thread).await;
        let lock = self.thread_lock(thread).await;
        let _guard = lock.lock().await;
        let paths = self.thread_paths(project, thread).await;
        if paths.layout() == ThreadLayout::Flat {
            return Ok(None);
        }
        let path = paths.live_turn();

        if let Some(stale) = self.live_turns.lock().await.remove(&(project, thread)) {
            tracing::warn!(
                %project,
                %thread,
                turn_id = %stale.turn_id,
                action = "recover_live_turn",
                "a live turn was still claimed by a writer that is gone; recovering its file"
            );
        }
        let data = match tokio::fs::read_to_string(&path).await {
            Ok(data) => Some(data),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(PersistError::Io(format!("{}: {e}", path.display()))),
        };

        let Some(data) = data else {
            return Ok(None);
        };
        let CrashedTurn {
            turn,
            recorded_status,
            prompt_missing,
        } = match crashed_turn_of(&path, &data).await {
            Ok(Some(crashed)) => crashed,
            // The process died during birth: nothing of the turn was saved.
            Ok(None) => {
                tracing::warn!(
                    %project,
                    %thread,
                    path = %path.display(),
                    action = "recover_live_turn",
                    "live turn file never completed its prologue; deleting it"
                );
                remove_file_strict(&path).await?;
                return Ok(None);
            }
            // `Corrupt` is a file past its prologue with no readable header, the one damage that
            // cannot be read around: nothing names the turn. Its records are set aside, never
            // deleted, and the thread's next turn may start.
            Err(PersistError::Corrupt(reason)) => {
                let quarantined = set_live_file_aside(&path, "corrupt").await?;
                tracing::error!(
                    %project,
                    %thread,
                    path = %path.display(),
                    quarantine_path = %quarantined.display(),
                    %reason,
                    action = "recover_live_turn",
                    "live turn file cannot name its turn; set aside, and its turn is not recovered"
                );
                return Ok(None);
            }
            Err(error) => {
                tracing::warn!(
                    %project,
                    %thread,
                    path = %path.display(),
                    %error,
                    action = "recover_live_turn",
                    "cannot recover the live turn file; leaving it in place"
                );
                return Err(error);
            }
        };
        // A prompt the file does not readably hold is written into it as the placeholder the
        // read view showed, before the file becomes a committed payload: that reader fails a
        // payload without a prompt, where this one stood in for it.
        let prompt_repair = if prompt_missing {
            Some(history::payload_user_input_line(&turn.user_input)?)
        } else {
            None
        };

        let committed = paths.turn_payload(turn.id);
        // Committed means indexed. Something at `turns/<turn_id>.jsonl` alone proves nothing: an
        // unreferenced payload, or anything else in the way, must make the rename below fail and
        // the recovery with it, never cost the crashed turn its only copy.
        let indexed = self
            .load_index_records_unlocked(project, thread)
            .await?
            .iter()
            .any(|record| record.turn_id == turn.id);
        if indexed {
            match read_payload_strict(&committed).await {
                Ok(Some(_)) => {
                    tracing::warn!(
                        %project,
                        %thread,
                        turn_id = %turn.id,
                        path = %path.display(),
                        action = "recover_live_turn",
                        "live turn file's turn is already committed; deleting the leftover"
                    );
                    remove_file_strict(&path).await?;
                }
                // Indexed, but its payload never landed: the live file is the only copy, so it
                // becomes the payload. The index record already describes the turn.
                Ok(None) => {
                    tracing::warn!(
                        %project,
                        %thread,
                        turn_id = %turn.id,
                        path = %path.display(),
                        action = "recover_live_turn",
                        "an indexed turn's payload is missing; moving its live file into place"
                    );
                    let (live, turns_dir, target) =
                        (path.clone(), paths.turns_dir(), committed.clone());
                    tokio::task::spawn_blocking(move || {
                        finish_crashed_file(&live, prompt_repair.as_deref(), &turns_dir, &target)?;
                        // The index names the turn already, so the live name can go at once.
                        std::fs::remove_file(&live)
                    })
                    .await
                    .map_err(|e| PersistError::Io(e.to_string()))?
                    .map_err(|e| PersistError::Io(format!("{}: {e}", path.display())))?;
                    self.invalidate_history_cache(project, thread).await;
                }
                Err(error) => {
                    tracing::warn!(
                        %project,
                        %thread,
                        turn_id = %turn.id,
                        path = %committed.display(),
                        %error,
                        action = "recover_live_turn",
                        "an indexed turn's payload is unreadable; keeping its live file"
                    );
                    return Err(error);
                }
            }
            return Ok(None);
        }

        // The status record is written once. An attempt that failed past this point, on the
        // rename or on the index append, already left it as the file's last status record, and
        // writing it again on every retry would pile up duplicates in the committed payload.
        let status = if recorded_status.as_ref() == Some(&turn.status) {
            None
        } else {
            Some(history::payload_status_line(&turn.status)?)
        };
        let tail = match (prompt_repair, status) {
            (None, None) => None,
            (prompt, status) => Some(prompt.unwrap_or_default() + &status.unwrap_or_default()),
        };
        {
            let live = path.clone();
            let turns_dir = paths.turns_dir();
            let committed = committed.clone();
            tokio::task::spawn_blocking(move || {
                finish_crashed_file(&live, tail.as_deref(), &turns_dir, &committed)
            })
            .await
            .map_err(|e| PersistError::Io(e.to_string()))?
            .map_err(|e| PersistError::Io(format!("{}: {e}", path.display())))?;
        }

        let completed_at = turn.completed_at.unwrap_or(turn.started_at);
        let commit = match self
            .append_turn_with_diffs_and_update_aggregates_unlocked(
                project,
                thread,
                &turn,
                &[],
                ThreadRecency::RestoreActivity(completed_at),
                PayloadSource::InPlace,
            )
            .await
        {
            Ok(commit) => commit,
            // The commit moved the file back to the live path when its index append failed, so
            // the next attempt finds it there.
            Err(error) => return Err(error),
        };
        tracing::warn!(
            %project,
            %thread,
            turn_id = %turn.id,
            items = turn.items.len(),
            skipped_records = turn.skipped_records,
            action = "recover_live_turn",
            "recovered a turn its writer stopped inside as interrupted"
        );
        Ok(Some(RecoveredTurn {
            turn_id: turn.id,
            model: turn.model,
            usage: turn.usage,
            completed_at,
            items: turn.items.len(),
            commit,
        }))
    }

    /// Every live turn file on disk, for `giskard-admin validate` to list as information (D8).
    /// Reads through the same non-migrating paths `validate_report` uses and writes nothing.
    pub async fn live_turn_files(&self) -> Vec<LiveTurnFileReport> {
        let Ok(index) = self.load_project_index().await else {
            return Vec::new();
        };
        let mut reports = Vec::new();
        for project in &index.projects {
            let Ok(threads) = self.list_threads(project.id).await else {
                continue;
            };
            for thread in threads {
                let paths = self.thread_paths(project.id, thread).await;
                if paths.layout() == ThreadLayout::Flat {
                    continue;
                }
                let path = paths.live_turn();
                let data = match tokio::fs::read_to_string(&path).await {
                    Ok(data) => data,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => {
                        reports.push(LiveTurnFileReport {
                            path,
                            turn_id: None,
                            items: 0,
                            error: Some(e.to_string()),
                        });
                        continue;
                    }
                };
                let report = match live_payload_of(&path, &data) {
                    Ok(Some(payload)) => LiveTurnFileReport {
                        turn_id: payload.header.as_ref().map(|header| header.turn_id),
                        items: payload.items.len(),
                        error: None,
                        path,
                    },
                    Ok(None) => LiveTurnFileReport {
                        path,
                        turn_id: None,
                        items: 0,
                        error: Some("its prologue never completed".into()),
                    },
                    Err(e) => LiveTurnFileReport {
                        path,
                        turn_id: None,
                        items: 0,
                        error: Some(e.to_string()),
                    },
                };
                reports.push(report);
            }
        }
        reports
    }
}

/// Read a turn's payload wherever it is: its committed file in `turns/`, else a crashed live file
/// whose header names it. A committed file goes through [`history::read_turn_payload`] and its
/// quarantine rule; a live file is only read, never moved, since recovery owns it.
///
/// A committed path that is missing *or* unreadable falls back to the live file, so a crashed
/// turn whose `turns/` path is occupied still reads. A live payload's `status` record, if the
/// process died between writing it and the commit's rename, is dropped: the turn was not
/// committed, so it reads with the `Interrupted` status its record carries.
pub(super) async fn read_turn_payload_of(
    paths: &ThreadPaths,
    turn: TurnId,
) -> Result<Option<(PathBuf, TurnPayload)>, PersistError> {
    let committed = paths.turn_payload(turn);
    let committed_error = match history::read_turn_payload(&committed).await {
        Ok(Some(payload)) => return Ok(Some((committed, payload))),
        Ok(None) => None,
        Err(error) => Some(error),
    };
    let live = paths.live_turn();
    let from_live = match tokio::fs::read_to_string(&live).await {
        Ok(data) => match live_payload_of(&live, &data) {
            Ok(Some(mut payload))
                if payload.header.as_ref().map(|header| header.turn_id) == Some(turn) =>
            {
                payload.status = None;
                Some(payload)
            }
            _ => None,
        },
        Err(_) => None,
    };
    match (from_live, committed_error) {
        (Some(payload), _) => Ok(Some((live, payload))),
        (None, Some(error)) => Err(error),
        (None, None) => Ok(None),
    }
}

/// Read and parse a committed payload without quarantining it: recovery and the commit decide
/// what to do about a damaged one. `Ok(None)` when nothing is there.
async fn read_payload_strict(path: &Path) -> Result<Option<TurnPayload>, PersistError> {
    match tokio::fs::read_to_string(path).await {
        Ok(data) => history::parse_turn_payload(path, &data).map(Some),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(PersistError::Io(format!("{}: {e}", path.display()))),
    }
}

/// The file an amendment for `turn` goes to: its committed payload, else a crashed live file
/// whose header names it. Falls back to the committed path, whose absence the amendment reports.
pub(super) async fn payload_path_of(paths: &ThreadPaths, turn: TurnId) -> PathBuf {
    let committed = paths.turn_payload(turn);
    if path_exists(&committed).await {
        return committed;
    }
    let live = paths.live_turn();
    if file_header_turn_id(&live).await == Some(turn) {
        live
    } else {
        committed
    }
}

/// The turn id a payload file's first record names, read without reading the rest of the file.
async fn file_header_turn_id(path: &Path) -> Option<TurnId> {
    use tokio::io::AsyncBufReadExt;
    let file = tokio::fs::File::open(path).await.ok()?;
    let mut first = String::new();
    tokio::io::BufReader::new(file)
        .read_line(&mut first)
        .await
        .ok()?;
    header_line_turn_id(&first)
}

/// The turn id in a payload file's first line, when that line is a readable `turn_header`.
fn header_line_turn_id(line: &str) -> Option<TurnId> {
    let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
    if value.get("kind")?.as_str()? != "turn_header" {
        return None;
    }
    value.get("turn_id")?.as_str()?.parse().ok()
}

/// What `validate` reports when a committed payload's recovery inputs (D10) disagree with its
/// index record: an effective model that names a different known model, or a header mode that
/// names a different known mode. The writer cannot produce either, so it means a hand edit or a
/// bug. `Unknown` on either side is never a disagreement, and usage and `started_at` are never
/// compared: the `usage` records are interim, and the two start times come from different
/// clocks.
pub(super) fn recovery_inputs_disagree(
    record: &TurnRecord,
    payload: &TurnPayload,
) -> Option<String> {
    if let (Some(recorded), Some(effective)) = (
        record.model.as_known(),
        history::effective_model(payload).as_known().cloned(),
    ) && (recorded.provider != effective.provider || recorded.model != effective.model)
    {
        return Some(format!(
            "turn {} payload names model {}/{} but its index record names {}/{}",
            record.turn_id, effective.provider, effective.model, recorded.provider, recorded.model
        ));
    }
    let header_mode = payload.header.as_ref().and_then(|header| header.mode);
    if let (Some(recorded), Some(header)) = (
        record.mode.as_known(),
        header_mode.and_then(|mode| mode.as_known()),
    ) && recorded != header
    {
        return Some(format!(
            "turn {} payload names mode {header:?} but its index record names {recorded:?}",
            record.turn_id
        ));
    }
    None
}

/// Create the live file, refusing an existing one, and write and fsync the prologue. A file this
/// created but could not fill is deleted, since only its creator knows it is not a crashed turn.
fn create_live_file(path: &Path, prologue: &[u8]) -> std::io::Result<std::fs::File> {
    create_live_file_with(path, |file| {
        let mut writer = file;
        writer.write_all(prologue)?;
        file.sync_all()
    })
}

/// [`create_live_file`] with the write step as a parameter, so a test can make it fail.
fn create_live_file_with(
    path: &Path,
    fill: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::OpenOptions::new()
        .append(true)
        .create_new(true)
        .open(path)?;
    let written = fill(&file);
    if let Err(error) = written {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(error);
    }
    Ok(file)
}

/// Finish a crashed file into a committed payload: append `tail`, fsync, and give it its
/// committed name in `turns/`. It keeps its live name too, which the caller removes once the
/// index names the turn. `tail` is what recovery still has to write, if anything: the placeholder prompt of a
/// file that lost its own, and the recovered turn's `status` record unless the file already ends
/// its status records with that one. A crash mid-append can have torn the last line, so the tail
/// starts on a new line when it would otherwise merge with it; the torn line is left as evidence,
/// as an amendment does.
fn finish_crashed_file(
    path: &Path,
    tail: Option<&str>,
    turns_dir: &Path,
    committed: &Path,
) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open(path)?;
    if let Some(tail) = tail {
        let len = file.metadata()?.len();
        let mut buffer = Vec::with_capacity(tail.len() + 1);
        if len > 0 {
            file.seek(SeekFrom::End(-1))?;
            let mut last = [0u8; 1];
            file.read_exact(&mut last)?;
            if last[0] != b'\n' {
                buffer.push(b'\n');
            }
        }
        buffer.extend_from_slice(tail.as_bytes());
        file.write_all(&buffer)?;
    }
    // Always, even with nothing to write: the attempt that wrote the tail may be the one whose
    // fsync failed.
    file.sync_all()?;
    drop(file);
    std::fs::create_dir_all(turns_dir)?;
    link_noreplace(path, committed)
}

/// Give the file at `from` the name `to` as well, failing with `AlreadyExists` instead of
/// replacing a file at `to`: a plain rename would silently replace a committed payload, and a
/// live file must never do that. Hard links are all it asks of the filesystem.
///
/// This is the first half of the move into `turns/`. The second, removing the live name, comes
/// only after the index record, so a crash or a failure in between leaves both names on one
/// file. That is finished the next time the move is attempted: a target that already is the
/// same file is this link, already made.
fn link_noreplace(from: &Path, to: &Path) -> std::io::Result<()> {
    match std::fs::hard_link(from, to) {
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && same_file(from, to) => {
            Ok(())
        }
        linked => linked,
    }
}

/// Whether two paths name one file, as the two ends of a move a crash interrupted do.
fn same_file(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(a), Ok(b)) => a.dev() == b.dev() && a.ino() == b.ino(),
        _ => false,
    }
}

/// What a crashed live file holds, as the read view shows it and recovery commits it.
struct CrashedTurn {
    turn: Turn,
    /// The file's last `status` record, which the turn never takes its status from: recovery
    /// needs it to know whether its own is already written.
    recorded_status: Option<TurnStatus>,
    /// The turn's prompt is the placeholder, which recovery has to write into the file.
    prompt_missing: bool,
}

/// Whether a live file holds its whole prologue. Birth writes the `turn_header` and the prompt as
/// two complete lines in one write, before anything else, so a file with fewer is a birth the
/// process died inside: nothing of the turn was saved. Judged by shape, never by whether the two
/// records parse: a file past its prologue is a turn, however damaged its first lines are.
fn prologue_is_complete(data: &str) -> bool {
    data.bytes().filter(|byte| *byte == b'\n').count() >= 2
}

/// Parse a live file's bytes, best effort. `Ok(None)` for a birth that never finished.
fn live_payload_of(path: &Path, data: &str) -> Result<Option<TurnPayload>, PersistError> {
    if prologue_is_complete(data) {
        return history::parse_live_turn_payload(path, data).map(Some);
    }
    // The two-line prologue is this format's shape. A header declaring a newer format belongs to
    // a build whose births may look different, so it is still left alone. Only the first line is
    // looked at: an unfinished birth is not a payload to parse, or to warn about on every read.
    let format = data
        .lines()
        .next()
        .and_then(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|header| header.get("kind").and_then(|kind| kind.as_str()) == Some("turn_header"))
        .and_then(|header| header.get("format")?.as_u64());
    match format {
        Some(format) if format > u64::from(crate::layout::TURN_PAYLOAD_FORMAT) => {
            Err(PersistError::Invalid(format!(
                "{}: turn payload format {format} is newer than this build understands ({})",
                path.display(),
                crate::layout::TURN_PAYLOAD_FORMAT
            )))
        }
        _ => Ok(None),
    }
}

/// The `Interrupted` turn a crashed live file's bytes hold: one function for the read view and
/// for recovery, so the two cannot disagree. `Ok(None)` for a birth that never finished, and
/// `Corrupt` for a file past its prologue that cannot name its turn.
async fn crashed_turn_of(path: &Path, data: &str) -> Result<Option<CrashedTurn>, PersistError> {
    let Some(mut payload) = live_payload_of(path, data)? else {
        return Ok(None);
    };
    if let Some(header) = payload.header.as_mut()
        && header.started_at.is_none()
    {
        let earliest = payload.items.iter().map(|item| item.created_at).min();
        header.started_at = Some(start_from_file(path, earliest).await?);
    }
    let recorded_status = payload.status.clone();
    let prompt_missing = payload.prompt_missing;
    Ok(Some(CrashedTurn {
        turn: history::turn_from_live_file(payload, path)?,
        recorded_status,
        prompt_missing,
    }))
}

/// The start of a turn whose header lost its `started_at`, which birth always writes: the file's
/// birth time, since the file is created when the turn is attached and the header's time stamped
/// then, or its modification time where the filesystem records no birth. A copied or restored
/// file is born after its turn ran, so the result is never later than the earliest item.
///
/// The one stat a crashed turn can cost, and only for such a header. By path, while a reader's
/// bytes came from a handle: the two differ only for a read racing the recovery that moves the
/// file, and such a read may already miss the turn once.
async fn start_from_file(
    path: &Path,
    earliest_item: Option<DateTime<Utc>>,
) -> Result<DateTime<Utc>, PersistError> {
    let born = tokio::fs::metadata(path)
        .await
        .and_then(|meta| meta.created().or_else(|_| meta.modified()))
        .map(DateTime::<Utc>::from)
        .map_err(|e| PersistError::Io(format!("{}: {e}", path.display())))?;
    Ok(earliest_item.map_or(born, |earliest| earliest.min(born)))
}

/// What the commit still has to append to finish a live file: any item the file does not hold as
/// the turn has it, at its display index and with its diff bodies inline, then the turn's final
/// usage, its status and its diff records. With it, how many items that was. Records fold by item
/// id and sort by index, so an item appended here reads exactly where an on-time append would
/// have put it.
///
/// The `usage` record is for a commit that fails after this is written: the file then stays, or
/// returns, at the live path, and recovery credits its last `usage` record. Without this one that
/// would be the last interim update, not what the completed turn reported.
fn commit_tail(
    turn: &Turn,
    captured: &[CapturedDiffRecord],
    appended: &[Option<ItemId>],
    torn: bool,
) -> Result<(String, usize), PersistError> {
    let mut tail = String::new();
    if torn {
        tail.push('\n');
    }
    let mut completed = 0;
    for (index, item) in turn.items.iter().enumerate() {
        if appended.get(index).copied().flatten() != Some(item.id) {
            let item = history::item_with_inline_diffs(item, captured)?;
            tail.push_str(&history::payload_item_line_indexed(index, &item)?);
            completed += 1;
        }
    }
    tail.push_str(&history::payload_usage_line(
        &turn.usage,
        turn.model.as_known(),
    )?);
    tail.push_str(&history::payload_status_line(&turn.status)?);
    tail.push_str(&history::payload_diff_lines(turn, captured)?);
    Ok((tail, completed))
}

/// Set a live file aside as `live.jsonl.<reason>-<ts>`, as an unreadable committed payload is set
/// aside as `.corrupt-<ts>`: the bytes stay on disk and the path is free for the thread's next
/// turn.
async fn set_live_file_aside(path: &Path, reason: &str) -> Result<PathBuf, PersistError> {
    let ts = Utc::now().format("%Y%m%dT%H%M%S");
    let quarantined = PathBuf::from(format!("{}.{reason}-{ts}", path.display()));
    tokio::fs::rename(path, &quarantined)
        .await
        .map_err(|e| PersistError::Io(format!("{}: {e}", path.display())))?;
    Ok(quarantined)
}

async fn remove_file_strict(path: &Path) -> Result<(), PersistError> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(PersistError::Io(format!("{}: {e}", path.display()))),
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{test_model, test_thread, write_format1_thread};
    use super::*;
    use giskard_core::diff::CapturedDiffContent;
    use giskard_core::ids::{InputId, ItemId};
    use giskard_core::item::FileChangeKind;
    use giskard_core::item::{FileChangeEntry, ItemPayload};
    use giskard_core::turn::{Mode, TurnStatus, TurnStatusKind};
    use tempfile::TempDir;
    use tracing_test::traced_test;

    struct Fixture {
        _tmp: TempDir,
        store: PersistStore,
        project: ProjectId,
        thread: ThreadId,
    }

    impl Fixture {
        async fn new() -> Self {
            let tmp = TempDir::new().unwrap();
            let store = PersistStore::new(tmp.path().to_path_buf());
            let project = ProjectId::new();
            let thread = ThreadId::new();
            store
                .create_thread(project, test_thread(project, thread))
                .await
                .unwrap();
            Self {
                _tmp: tmp,
                store,
                project,
                thread,
            }
        }

        async fn paths(&self) -> ThreadPaths {
            self.store.thread_paths(self.project, self.thread).await
        }

        async fn begin(&self, turn: &Turn) -> LiveTurnOutcome {
            self.store
                .begin_live_turn(
                    self.project,
                    self.thread,
                    turn.id,
                    &turn.user_input,
                    &turn.model,
                    turn.mode,
                    turn.started_at,
                )
                .await
        }

        async fn append(
            &self,
            turn: TurnId,
            index: usize,
            item: &Item,
            captured: &[CapturedDiffRecord],
        ) {
            self.store
                .append_live_item(self.project, self.thread, turn, index, item, captured)
                .await;
        }

        async fn usage(&self, turn: TurnId, usage: TokenUsage, model: Option<&ModelRef>) {
            self.store
                .append_live_usage(self.project, self.thread, turn, &usage, model)
                .await;
        }

        async fn commit(&self, turn: &Turn, captured: &[CapturedDiffRecord]) -> TurnCommitOutcome {
            self.store
                .append_turn_with_diffs_and_update_aggregates(
                    self.project,
                    self.thread,
                    turn,
                    captured,
                )
                .await
                .unwrap()
        }

        /// What the process dying mid-turn leaves: the file, and no writer for it.
        async fn crash(&self) {
            self.store
                .live_turns
                .lock()
                .await
                .remove(&(self.project, self.thread));
        }

        async fn registered(&self) -> bool {
            self.store
                .live_turns
                .lock()
                .await
                .contains_key(&(self.project, self.thread))
        }

        async fn live_bytes(&self) -> Option<String> {
            tokio::fs::read_to_string(self.paths().await.live_turn())
                .await
                .ok()
        }

        async fn recover(&self) -> Result<Option<RecoveredTurn>, PersistError> {
            self.store
                .recover_live_turn(self.project, self.thread)
                .await
        }
    }

    /// Whether a committed payload was finished from its live file: only that path leaves the
    /// header's live fields in it, the whole-file write has none.
    async fn committed_by_rename(fixture: &Fixture, turn: TurnId) -> bool {
        let committed = fixture.paths().await.turn_payload(turn);
        let data = tokio::fs::read_to_string(&committed).await.unwrap();
        history::parse_turn_payload(&committed, &data)
            .unwrap()
            .header
            .is_some_and(|header| header.started_at.is_some())
    }

    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn at(rfc3339: &str) -> DateTime<Utc> {
        rfc3339.parse().unwrap()
    }

    fn other_model() -> ModelRef {
        ModelRef {
            provider: "anthropic".into(),
            model: "claude-haiku-5-5".into(),
            reasoning_effort: None,
        }
    }

    fn message(text: &str, created_at: DateTime<Utc>) -> Item {
        Item {
            id: ItemId::new(),
            harness_item_id: format!("native-{text}"),
            payload: ItemPayload::AgentMessage { text: text.into() },
            created_at,
        }
    }

    fn file_change(created_at: DateTime<Utc>) -> (Item, CapturedDiffRecord) {
        let id = ItemId::new();
        let (descriptor, record) = giskard_core::capture_unified_diff(
            "src/lib.rs".into(),
            FileChangeKind::Modified,
            Some(id),
            "@@ -1 +1 @@\n-old\n+new\n".into(),
        );
        let item = Item {
            id,
            harness_item_id: format!("native-{id}"),
            payload: ItemPayload::FileChange {
                path: "src/lib.rs".into(),
                change: FileChangeKind::Modified,
                changes: vec![FileChangeEntry {
                    path: "src/lib.rs".into(),
                    change: FileChangeKind::Modified,
                    diff: None,
                    captured_diff: Some(descriptor),
                }],
                status: Some("completed".into()),
            },
            created_at,
        };
        (item, record)
    }

    fn turn(items: Vec<Item>) -> Turn {
        let started = at("2026-10-19T09:00:00Z");
        Turn {
            id: TurnId::new(),
            user_input: UserInput::text("fix the bug"),
            items,
            model: TurnModel::Known(test_model()),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::new(30, 3),
            diffs: Vec::new(),
            started_at: started,
            completed_at: Some(at("2026-10-19T09:05:00Z")),
            skipped_records: 0,
        }
    }

    /// A turn the process died inside, two items in, with two usage updates, the last of which
    /// names a model other than the one the turn was attached with.
    async fn crashed(fixture: &Fixture) -> Turn {
        let first = message("one", at("2026-10-19T09:01:00Z"));
        let second = message("two", at("2026-10-19T09:02:00Z"));
        let turn = turn(vec![first.clone(), second.clone()]);
        assert_eq!(fixture.begin(&turn).await, LiveTurnOutcome::Begun);
        fixture.append(turn.id, 0, &first, &[]).await;
        fixture
            .usage(turn.id, TokenUsage::new(10, 1), Some(&test_model()))
            .await;
        fixture.append(turn.id, 1, &second, &[]).await;
        fixture
            .usage(turn.id, TokenUsage::new(20, 2), Some(&other_model()))
            .await;
        fixture.crash().await;
        turn
    }

    // ---- Birth and extension ----

    #[tokio::test]
    async fn birth_registers_and_writes_a_prologue_the_appends_extend() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let turn = turn(vec![first.clone()]);
        assert_eq!(fixture.begin(&turn).await, LiveTurnOutcome::Begun);
        assert!(fixture.registered().await);

        let born = fixture.live_bytes().await.unwrap();
        assert_eq!(born.lines().count(), 2);
        let payload = history::parse_turn_payload(Path::new("live.jsonl"), &born).unwrap();
        assert_eq!(payload.user_input, turn.user_input);
        assert_eq!(payload.header.unwrap().started_at, Some(turn.started_at));

        fixture.append(turn.id, 0, &first, &[]).await;
        let mut settled = first.clone();
        settled.payload = ItemPayload::AgentMessage {
            text: "one, revised".into(),
        };
        fixture.append(turn.id, 0, &settled, &[]).await;
        fixture.usage(turn.id, TokenUsage::new(1, 1), None).await;
        fixture
            .usage(turn.id, TokenUsage::new(4, 2), Some(&test_model()))
            .await;

        let payload = history::parse_turn_payload(
            Path::new("live.jsonl"),
            &fixture.live_bytes().await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload.items,
            vec![settled],
            "a repeat completion folds into its slot"
        );
        assert_eq!(payload.usage.unwrap().usage, TokenUsage::new(4, 2));
    }

    /// A file already at the path is never overwritten: birth fails, leaves it alone, and the turn
    /// commits whole without the failed entry deleting a file it did not create.
    #[tokio::test]
    #[traced_test]
    async fn birth_over_an_existing_file_fails_and_leaves_it_alone() {
        let fixture = Fixture::new().await;
        let earlier = crashed(&fixture).await;
        let before = fixture.live_bytes().await.unwrap();

        let next = turn(vec![message("three", Utc::now())]);
        assert_eq!(fixture.begin(&next).await, LiveTurnOutcome::Failed);
        assert!(logs_contain("a live turn file is already in place"));
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));

        fixture.commit(&next, &[]).await;
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));
        assert!(fixture.paths().await.turn_payload(next.id).exists());
        assert!(!fixture.paths().await.turn_payload(earlier.id).exists());
    }

    /// An entry another turn's writer left registered is released, not deleted: its file stays,
    /// reads show it as crashed, and the next recovery commits it. The new turn, finding the path
    /// taken, commits whole.
    #[tokio::test]
    #[traced_test]
    async fn birth_releases_an_entry_another_turn_left_and_keeps_its_file() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let abandoned = turn(vec![first.clone()]);
        fixture.begin(&abandoned).await;
        fixture.append(abandoned.id, 0, &first, &[]).await;
        let before = fixture.live_bytes().await.unwrap();

        let next = turn(vec![message("two", Utc::now())]);
        assert_eq!(fixture.begin(&next).await, LiveTurnOutcome::Failed);
        assert!(logs_contain("releasing it"));
        fixture.commit(&next, &[]).await;
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));
        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(
            shown.iter().map(|turn| turn.id).collect::<Vec<_>>(),
            vec![next.id, abandoned.id]
        );

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, abandoned.id);
    }

    /// A second birth of the same turn is the same bug: the first writer's entry is released, its
    /// file is kept, the turn commits whole, and the next recovery deletes the file as a leftover.
    #[tokio::test]
    #[traced_test]
    async fn a_second_birth_of_a_turn_releases_the_first_and_commits_whole() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let turn = turn(vec![first.clone()]);
        assert_eq!(fixture.begin(&turn).await, LiveTurnOutcome::Begun);
        let before = fixture.live_bytes().await.unwrap();

        assert_eq!(fixture.begin(&turn).await, LiveTurnOutcome::Failed);
        assert!(logs_contain("a live entry was still registered at birth"));
        fixture.append(turn.id, 0, &first, &[]).await;
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));

        fixture.commit(&turn, &[]).await;
        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1, "the leftover is not a second turn");
        assert_eq!(shown[0].items, vec![first]);
        assert!(fixture.recover().await.unwrap().is_none());
        assert!(fixture.live_bytes().await.is_none());
    }

    /// A birth that created the file but could not fill it deletes it: only its creator knows it
    /// is not a crashed turn.
    #[test]
    fn a_birth_that_cannot_write_deletes_the_file_it_created() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("live.jsonl");
        let error =
            create_live_file_with(&path, |_| Err(std::io::Error::other("disk full"))).unwrap_err();
        assert_eq!(error.to_string(), "disk full");
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn a_flat_layout_thread_gets_no_live_file() {
        let tmp = TempDir::new().unwrap();
        let store = PersistStore::new(tmp.path().to_path_buf());
        let (project, thread) = (ProjectId::new(), ThreadId::new());
        write_format1_thread(&store, project, &test_thread(project, thread), &[]).await;
        store.unmigratable.write().await.insert((project, thread));
        let turn = turn(vec![]);
        let outcome = store
            .begin_live_turn(
                project,
                thread,
                turn.id,
                &turn.user_input,
                &turn.model,
                turn.mode,
                turn.started_at,
            )
            .await;
        assert_eq!(outcome, LiveTurnOutcome::Unsupported);
        assert!(store.live_turns.lock().await.is_empty());
    }

    // ---- Commit ----

    /// The rename commit: status and diffs appended, the file moved into `turns/`, the entry gone,
    /// and the result reading exactly as a whole write of the same turn would, recovery inputs
    /// aside. A normal commit logs no "payload already exists" warning.
    #[tokio::test]
    #[traced_test]
    async fn a_live_turn_commits_by_rename_and_reads_as_the_whole_write() {
        let fixture = Fixture::new().await;
        let (change, body) = file_change(at("2026-10-19T09:01:00Z"));
        let reply = message("done", at("2026-10-19T09:02:00Z"));
        // The turn's own diff, as Codex reports it: a descriptor in the turn, its body captured.
        // It is never appended while the turn runs, so only the commit's tail can carry it.
        let (turn_diff, turn_diff_body) =
            giskard_core::capture_structured_diff(giskard_core::FileDiff {
                path: PathBuf::new(),
                change: FileChangeKind::Modified,
                old_text: None,
                new_text: Some("@@ -1 +1 @@\n-old\n+new\n".into()),
                hunks: vec![],
                binary: false,
                captured: None,
            });
        let mut turn = turn(vec![change.clone(), reply.clone()]);
        turn.diffs = vec![turn_diff];
        let captured = vec![body.clone(), turn_diff_body];
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &change, &[body]).await;
        fixture
            .usage(turn.id, TokenUsage::new(5, 1), Some(&test_model()))
            .await;
        fixture.append(turn.id, 1, &reply, &[]).await;

        fixture.commit(&turn, &captured).await;
        let paths = fixture.paths().await;
        assert!(fixture.live_bytes().await.is_none());
        assert!(!fixture.registered().await);
        assert!(!logs_contain("payload already exists"));

        let committed = paths.turn_payload(turn.id);
        let mut renamed = history::parse_turn_payload(
            &committed,
            &tokio::fs::read_to_string(&committed).await.unwrap(),
        )
        .unwrap();
        let whole = history::parse_turn_payload(
            &committed,
            &String::from_utf8(history::payload_file_bytes_with_diffs(&turn, &captured).unwrap())
                .unwrap(),
        )
        .unwrap();
        renamed.header = whole.header.clone();
        renamed.usage = None;
        assert_eq!(renamed, whole);
        assert_eq!(
            renamed.diffs.len(),
            1,
            "the commit appended the turn's diff"
        );

        let all = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].items.len(), 2);
        assert_eq!(
            all[0].usage, turn.usage,
            "the index record, not the usage records"
        );
    }

    fn user_message(text: &str, input_id: InputId, created_at: DateTime<Utc>) -> Item {
        Item {
            id: ItemId::new(),
            harness_item_id: format!("user-{text}"),
            payload: ItemPayload::UserMessage {
                text: text.into(),
                input_id: Some(input_id),
                failure: None,
            },
            created_at,
        }
    }

    /// Input ids ride in the payload only: the prompt's on the prologue's `user_input` record, a
    /// steer's on its `user_message` item. Both read back from the live file and, after the commit
    /// renames it into `turns/`, from the committed payload (spec IN1).
    #[tokio::test]
    async fn input_ids_ride_the_live_file_into_the_committed_payload() {
        let fixture = Fixture::new().await;
        let (prompt_id, steer_id) = (InputId::new(), InputId::new());
        let echo = user_message("fix the bug", prompt_id, at("2026-10-19T09:01:00Z"));
        let steer = user_message("and the test", steer_id, at("2026-10-19T09:02:00Z"));
        let mut turn = turn(vec![echo.clone(), steer.clone()]);
        turn.user_input = UserInput::text("fix the bug").with_input_id(prompt_id);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &echo, &[]).await;
        fixture.append(turn.id, 1, &steer, &[]).await;

        let live = fixture.live_bytes().await.unwrap();
        let payload = history::parse_turn_payload(Path::new("live.jsonl"), &live).unwrap();
        assert_eq!(payload.user_input.input_id(), Some(prompt_id));
        assert_eq!(payload.items, vec![echo.clone(), steer.clone()]);

        fixture.commit(&turn, &[]).await;
        assert!(committed_by_rename(&fixture, turn.id).await);
        let restarted = PersistStore::new(fixture._tmp.path().to_path_buf());
        let committed = restarted
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(committed[0].user_input.input_id(), Some(prompt_id));
        assert_eq!(committed[0].items, vec![echo, steer]);
    }

    /// An input id that does not parse costs only itself: its `user_input` and `item` records
    /// still read, with the id as `None` (spec 1.108, BR1–BR2).
    #[tokio::test]
    #[traced_test]
    async fn an_input_id_that_does_not_parse_reads_as_none_and_keeps_its_record() {
        let fixture = Fixture::new().await;
        let (prompt_id, steer_id) = (InputId::new(), InputId::new());
        let steer = user_message("and the test", steer_id, at("2026-10-19T09:02:00Z"));
        let mut turn = turn(vec![steer.clone()]);
        turn.user_input = UserInput::text("fix the bug").with_input_id(prompt_id);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &steer, &[]).await;
        fixture.crash().await;
        let damaged = fixture
            .live_bytes()
            .await
            .unwrap()
            .replace(&prompt_id.to_string(), "NOT-AN-ID")
            .replace(&steer_id.to_string(), "{}");
        tokio::fs::write(fixture.paths().await.live_turn(), damaged)
            .await
            .unwrap();

        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown[0].user_input.as_text(), Some("fix the bug"));
        assert_eq!(shown[0].user_input.input_id(), None);
        assert_eq!(shown[0].skipped_records, 0);
        let [item] = shown[0].items.as_slice() else {
            panic!("expected the steer's item, got {:?}", shown[0].items);
        };
        assert_eq!(
            item.payload,
            ItemPayload::UserMessage {
                text: "and the test".into(),
                input_id: None,
                failure: None,
            }
        );
        assert!(logs_contain("dropping an input id"));
    }

    /// A failed append never costs the file: it keeps what it holds, later appends carry on, and
    /// the commit appends the record that is missing and still commits by rename. An item whose
    /// diff body is not at hand is such a failure.
    #[tokio::test]
    #[traced_test]
    async fn a_failed_append_keeps_the_file_and_the_commit_completes_it() {
        let fixture = Fixture::new().await;
        let (change, body) = file_change(Utc::now());
        let reply = message("done", Utc::now());
        let turn = turn(vec![change.clone(), reply.clone()]);
        fixture.begin(&turn).await;
        let prologue = fixture.live_bytes().await.unwrap();
        fixture.append(turn.id, 0, &change, &[]).await;
        assert!(logs_contain("live turn file append failed"));
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(prologue.as_str()),
            "nothing was written, and nothing was deleted"
        );
        fixture.append(turn.id, 1, &reply, &[]).await;
        assert_eq!(fixture.live_bytes().await.unwrap().lines().count(), 3);

        fixture.commit(&turn, &[body]).await;
        assert!(logs_contain("was missing items an append failed to write"));
        assert!(committed_by_rename(&fixture, turn.id).await);
        assert!(fixture.live_bytes().await.is_none());
        assert!(!fixture.registered().await);
        let all = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(
            all[0].items.iter().map(|item| item.id).collect::<Vec<_>>(),
            vec![change.id, reply.id],
            "the late record reads at its display index, not at the end"
        );
        assert_eq!(all[0].skipped_records, 0);
        assert!(
            fixture
                .store
                .load_captured_diff(
                    fixture.project,
                    fixture.thread,
                    turn.id,
                    match &all[0].items[0].payload {
                        ItemPayload::FileChange { changes, .. } =>
                            &changes[0].captured_diff.as_ref().unwrap().id,
                        other => panic!("{other:?}"),
                    }
                )
                .await
                .unwrap()
                .is_some(),
            "with its diff body"
        );
    }

    /// A write that fails may leave part of a record behind. The file is kept, the next write
    /// starts on a line of its own so the torn one costs nothing else, and the commit writes
    /// again whatever the failed write carried: a repeat completion that never landed must not
    /// leave its stale first record as the item's last word.
    #[tokio::test]
    #[traced_test]
    async fn a_failed_write_keeps_the_file_and_the_commit_rewrites_the_record() {
        let fixture = Fixture::new().await;
        let key = (fixture.project, fixture.thread);
        let mut first = message("running", Utc::now());
        let second = message("two", Utc::now());
        let third = message("three", Utc::now());
        let mut turn = self::turn(vec![]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &first, &[]).await;
        let path = fixture.paths().await.live_turn();

        // A write that fails partway: the handle refuses the write, and the bytes a real partial
        // write would have left are put at the end of the file.
        let fail_next_append = async |fixture: &Fixture, index: usize, item: &Item| {
            let good = fixture
                .store
                .live_turns
                .lock()
                .await
                .get_mut(&key)
                .unwrap()
                .file
                .replace(Arc::new(std::fs::File::open(&path).unwrap()));
            fixture.append(turn.id, index, item, &[]).await;
            fixture
                .store
                .live_turns
                .lock()
                .await
                .get_mut(&key)
                .unwrap()
                .file = good;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(br#"{"kind":"item","index":0,"item":{"id":"#)
                .unwrap();
        };

        // The repeat completion of the first item is torn, then the second item lands.
        first.payload = ItemPayload::AgentMessage {
            text: "settled".into(),
        };
        fail_next_append(&fixture, 0, &first).await;
        assert!(logs_contain("live turn file append failed"));
        fixture.append(turn.id, 1, &second, &[]).await;
        // The last append before the commit is torn too.
        fail_next_append(&fixture, 2, &third).await;

        turn.items = vec![first.clone(), second.clone(), third.clone()];
        fixture.commit(&turn, &[]).await;
        assert!(committed_by_rename(&fixture, turn.id).await);
        let all = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(all[0].items, vec![first, second, third]);
        assert_eq!(
            all[0].skipped_records, 2,
            "the two torn lines, and nothing they touched"
        );
        assert_eq!(all[0].status.kind, TurnStatusKind::Completed);
        // Two appends failed: one warning for the turn, the repeat at debug.
        logs_assert(|lines: &[&str]| {
            let warned = lines
                .iter()
                .filter(|line| line.contains("live turn file append failed; the file is kept"))
                .count();
            let repeated = lines
                .iter()
                .filter(|line| line.contains("live turn file append failed again"))
                .count();
            match (warned, repeated) {
                (1, 1) => Ok(()),
                other => Err(format!("warned and repeated: {other:?}")),
            }
        });
    }

    /// The commit never replaces a payload already in `turns/`: the durable one stays, as on a
    /// retry, and the live file is set aside beside it.
    #[tokio::test]
    #[traced_test]
    async fn a_commit_keeps_a_payload_already_in_place() {
        let fixture = Fixture::new().await;
        let reply = message("done", Utc::now());
        let turn = turn(vec![reply.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &reply, &[]).await;
        let paths = fixture.paths().await;
        tokio::fs::create_dir_all(paths.turns_dir()).await.unwrap();
        let durable = String::from_utf8(history::payload_file_bytes(&turn).unwrap()).unwrap();
        tokio::fs::write(paths.turn_payload(turn.id), &durable)
            .await
            .unwrap();

        fixture.commit(&turn, &[]).await;
        // One warning, the commit's own for a payload it found durable, as on a retry.
        assert!(logs_contain(
            "turn payload already exists; keeping the durable one"
        ));
        assert_eq!(
            tokio::fs::read_to_string(paths.turn_payload(turn.id))
                .await
                .unwrap(),
            durable
        );
        assert!(fixture.live_bytes().await.is_none());
        assert!(!fixture.registered().await);
        // The live file is a second copy: set aside, never deleted.
        let aside = std::fs::read_dir(paths.dir())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("live.jsonl.superseded-"))
            .count();
        assert_eq!(aside, 1);
    }

    /// A commit that finds another turn's entry registered touches neither it nor its file: it
    /// is not this turn's to finish. The turn commits whole.
    #[tokio::test]
    #[traced_test]
    async fn a_commit_of_another_turn_leaves_the_registered_file_alone() {
        let fixture = Fixture::new().await;
        let live = turn(vec![]);
        fixture.begin(&live).await;
        let before = fixture.live_bytes().await.unwrap();
        let other = turn(vec![message("x", Utc::now())]);
        fixture.commit(&other, &[]).await;
        assert!(logs_contain("another turn's live entry is registered"));
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));
        assert!(fixture.registered().await);
        assert!(fixture.paths().await.turn_payload(other.id).exists());
        assert!(!committed_by_rename(&fixture, other.id).await);
    }

    /// Anything at `turns/<turn_id>.jsonl` that is not this turn's payload makes the commit fail
    /// and keeps the live file, instead of indexing a turn no reader can open.
    #[tokio::test]
    #[traced_test]
    async fn a_commit_onto_an_occupied_path_fails_and_keeps_the_live_file() {
        let fixture = Fixture::new().await;
        let reply = message("done", Utc::now());
        let turn = turn(vec![reply.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &reply, &[]).await;
        tokio::fs::create_dir_all(fixture.paths().await.turn_payload(turn.id))
            .await
            .unwrap();

        let result = fixture
            .store
            .append_turn_with_diffs_and_update_aggregates(
                fixture.project,
                fixture.thread,
                &turn,
                &[],
            )
            .await;
        assert!(result.is_err());
        assert!(logs_contain("could not finish the live turn file"));
        assert!(fixture.live_bytes().await.is_some());
        assert!(
            fixture.registered().await,
            "still owned while the turn stays blocked"
        );
        assert!(
            fixture
                .store
                .load_index_records_unlocked(fixture.project, fixture.thread)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// An entry without its handle writes nothing and deletes nothing: only the writer holding the
    /// handle may remove the file. The turn commits whole, and the file is left for recovery.
    #[tokio::test]
    async fn an_entry_without_its_handle_neither_appends_nor_deletes() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let turn = turn(vec![first.clone()]);
        fixture.begin(&turn).await;
        let prologue = fixture.live_bytes().await.unwrap();
        fixture
            .store
            .live_turns
            .lock()
            .await
            .get_mut(&(fixture.project, fixture.thread))
            .unwrap()
            .file = None;

        fixture.append(turn.id, 0, &first, &[]).await;
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(prologue.as_str())
        );
        fixture.commit(&turn, &[]).await;
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(prologue.as_str())
        );
        assert!(!fixture.registered().await);
        let items = fixture
            .store
            .load_turn_items(fixture.project, fixture.thread, turn.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(items, vec![first]);
    }

    /// A live file missing an item of the committing turn is completed, not replaced: the commit
    /// appends the item and still finishes the file by rename.
    #[tokio::test]
    #[traced_test]
    async fn a_live_file_missing_an_item_is_completed_at_commit() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let second = message("two", Utc::now());
        let turn = turn(vec![first.clone(), second.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 1, &second, &[]).await;

        fixture.commit(&turn, &[]).await;
        assert!(logs_contain("was missing items an append failed to write"));
        assert!(committed_by_rename(&fixture, turn.id).await);
        assert!(fixture.live_bytes().await.is_none());
        let items = fixture
            .store
            .load_turn_items(fixture.project, fixture.thread, turn.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(items, vec![first, second]);
    }

    /// A commit that cannot move its live file into `turns/` fails and leaves the file where it
    /// is, with everything the turn recorded. Nothing is deleted and nothing is written whole in
    /// its place. After a restart the turn reads as interrupted and is recovered.
    #[tokio::test]
    #[traced_test]
    async fn a_commit_that_cannot_move_its_file_fails_and_keeps_it() {
        let fixture = Fixture::new().await;
        let reply = message("done", Utc::now());
        let turn = turn(vec![reply.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &reply, &[]).await;
        let paths = fixture.paths().await;
        tokio::fs::create_dir_all(paths.turns_dir()).await.unwrap();
        set_mode(&paths.turns_dir(), 0o555);
        if std::fs::write(paths.turns_dir().join("probe"), "").is_ok() {
            // Running as root: permissions cannot make the rename fail here.
            set_mode(&paths.turns_dir(), 0o755);
            return;
        }

        let result = fixture
            .store
            .append_turn_with_diffs_and_update_aggregates(
                fixture.project,
                fixture.thread,
                &turn,
                &[],
            )
            .await;
        set_mode(&paths.turns_dir(), 0o755);
        assert!(result.is_err());
        assert!(logs_contain("could not finish the live turn file"));
        assert!(fixture.live_bytes().await.is_some());
        assert!(!paths.turn_payload(turn.id).exists());
        assert!(
            fixture.registered().await,
            "still owned while the turn stays blocked in memory"
        );
        assert!(
            fixture
                .store
                .load_all_turns(fixture.project, fixture.thread)
                .await
                .unwrap()
                .is_empty(),
            "an owned file is not shown as a crash"
        );

        let restarted = PersistStore::new(fixture._tmp.path().to_path_buf());
        let shown = restarted
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].id, turn.id);
        assert_eq!(shown[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(shown[0].items, vec![reply]);
        let recovered = restarted
            .recover_live_turn(fixture.project, fixture.thread)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert_eq!(
            recovered.usage, turn.usage,
            "what the completed turn reported, written with the commit's tail"
        );
    }

    /// If the index record cannot be appended after the rename, the payload goes back to the live
    /// path. Left in `turns/` nothing would name it; at the live path a restart shows the turn
    /// and opening its thread commits it.
    #[tokio::test]
    #[traced_test]
    async fn a_commit_whose_index_append_fails_puts_the_payload_back() {
        let fixture = Fixture::new().await;
        let reply = message("done", Utc::now());
        let turn = turn(vec![reply.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &reply, &[]).await;
        let paths = fixture.paths().await;
        set_mode(&paths.history(), 0o444);
        if std::fs::OpenOptions::new()
            .append(true)
            .open(paths.history())
            .is_ok()
        {
            // Running as root: permissions cannot make the append fail here.
            set_mode(&paths.history(), 0o644);
            return;
        }

        let result = fixture
            .store
            .append_turn_with_diffs_and_update_aggregates(
                fixture.project,
                fixture.thread,
                &turn,
                &[],
            )
            .await;
        set_mode(&paths.history(), 0o644);
        assert!(result.is_err());
        assert!(logs_contain("its payload stays at the live path"));
        assert!(paths.turns_dir().exists(), "the rename had happened");
        assert!(!paths.turn_payload(turn.id).exists());
        assert!(fixture.live_bytes().await.is_some());
        assert!(fixture.registered().await);

        let restarted = PersistStore::new(fixture._tmp.path().to_path_buf());
        let shown = restarted
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(shown[0].items, vec![reply]);
        let recovered = restarted
            .recover_live_turn(fixture.project, fixture.thread)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert_eq!(recovered.usage, turn.usage);
        assert_eq!(
            restarted
                .load_turn_records(fixture.project, fixture.thread)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    /// The move into `turns/` is a link and then an unlink. A crash between the two leaves both
    /// names on one file, and the next attempt finishes the move instead of refusing a target
    /// that is taken: by the commit's own half-done step.
    #[tokio::test]
    async fn a_move_interrupted_between_its_two_steps_is_finished() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        tokio::fs::create_dir_all(paths.turns_dir()).await.unwrap();
        std::fs::hard_link(paths.live_turn(), paths.turn_payload(turn.id)).unwrap();

        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].status.kind, TurnStatusKind::Interrupted);

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert!(fixture.live_bytes().await.is_none());
        assert!(paths.turn_payload(turn.id).exists());
        let all = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].items.len(), 2);

        // A different file at the target is still never replaced.
        let other = crashed(&fixture).await;
        tokio::fs::write(paths.turn_payload(other.id), "unrelated")
            .await
            .unwrap();
        assert!(fixture.recover().await.is_err());
        assert_eq!(
            tokio::fs::read_to_string(paths.turn_payload(other.id))
                .await
                .unwrap(),
            "unrelated"
        );
    }

    // ---- Read view ----

    /// Until its thread is opened, every history read shows a crashed turn as `Interrupted`, and
    /// nothing is written: the file stays, the index does not name it, and the thread's tokens do
    /// not count it.
    #[tokio::test]
    async fn every_history_read_shows_a_crashed_turn_without_writing() {
        let fixture = Fixture::new().await;
        let (change, body) = file_change(at("2026-10-19T09:03:00Z"));
        let turn = turn(vec![change.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &change, &[body]).await;
        fixture.crash().await;
        let before = fixture.live_bytes().await.unwrap();
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);

        let (page, _) = store.load_history(project, thread, None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].id, turn.id);
        assert_eq!(page[0].status.kind, TurnStatusKind::Interrupted);
        let all = store.load_all_turns(project, thread).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(
            store
                .load_turn_records(project, thread)
                .await
                .unwrap()
                .len(),
            1
        );
        let items = store
            .load_turn_items(project, thread, turn.id)
            .await
            .unwrap()
            .unwrap();
        let ItemPayload::FileChange { changes, .. } = &items[0].payload else {
            panic!("expected the file change");
        };
        let diff_id = changes[0].captured_diff.as_ref().unwrap().id.clone();
        assert!(matches!(
            store
                .load_captured_diff(project, thread, turn.id, &diff_id)
                .await
                .unwrap(),
            Some(CapturedDiffContent::Unified { .. })
        ));

        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));
        assert!(
            store
                .load_index_records_unlocked(project, thread)
                .await
                .unwrap()
                .is_empty()
        );
        store.recompute_aggregates(project, thread).await.unwrap();
        let tokens = store
            .load_thread(project, thread)
            .await
            .unwrap()
            .unwrap()
            .tokens;
        assert_eq!(
            tokens.total.total, 0,
            "a crashed turn's usage counts once it is committed"
        );
        let sweep = store
            .sweep_orphan_payloads(project, thread, true)
            .await
            .unwrap();
        assert!(sweep.payloads.is_empty());
    }

    /// A file a running turn owns is never read as a crash, including one born after the reader
    /// would have looked and one mid-commit between closing its handle and its rename.
    #[tokio::test]
    #[traced_test]
    async fn an_owned_or_unfinished_file_is_never_shown() {
        let fixture = Fixture::new().await;
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);
        let running = turn(vec![]);
        fixture.begin(&running).await;
        assert!(
            store
                .load_all_turns(project, thread)
                .await
                .unwrap()
                .is_empty()
        );

        // Mid-commit: the entry holds no handle any more, but still owns the file.
        store
            .live_turns
            .lock()
            .await
            .get_mut(&(project, thread))
            .unwrap()
            .file = None;
        assert!(
            store
                .load_all_turns(project, thread)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(store.crashed_live_turn(project, thread).await.is_none());

        // A birth the process died inside: a header and no prompt, and no writer.
        fixture.crash().await;
        let path = fixture.paths().await.live_turn();
        let header = fixture.live_bytes().await.unwrap();
        let mut lines = header.lines();
        let (header_line, prompt_line) = (lines.next().unwrap(), lines.next().unwrap());
        // The same birth cut at each point: inside the header, and inside the prompt.
        for unfinished in [
            header_line.to_owned(),
            format!("{header_line}\n{}", &prompt_line[..20]),
        ] {
            tokio::fs::write(&path, unfinished).await.unwrap();
            assert!(
                store
                    .load_all_turns(project, thread)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(path.exists(), "a read never deletes");
        }
        // An unfinished birth is not parsed at all, so no read warns about what it lacks.
        assert!(!logs_contain("placeholder prompt"));
        assert!(!logs_contain("skipping unreadable record"));
    }

    /// The lookup and the open are one step under the registry's mutex: while a reader holds it, a
    /// birth cannot register, so the reader either sees no file or the crashed one, never a file
    /// that a turn starting meanwhile is writing.
    #[tokio::test]
    async fn a_birth_waits_for_a_reader_between_lookup_and_open() {
        let fixture = Fixture::new().await;
        let registry = fixture.store.live_turns.lock().await;
        let next = turn(vec![]);
        let birth = fixture.begin(&next);
        tokio::pin!(birth);
        let started = tokio::time::timeout(std::time::Duration::from_millis(50), &mut birth).await;
        assert!(started.is_err(), "birth registers under the same mutex");
        assert!(fixture.live_bytes().await.is_none());
        drop(registry);
        assert_eq!(birth.await, LiveTurnOutcome::Begun);
    }

    /// The reader's half of the same rule: it opens the file while still holding the mutex its
    /// lookup took. A named pipe at the live path makes the open block, so the reader is held
    /// exactly between its lookup and the end of its open, and a birth must be waiting behind it.
    /// A reader that released the mutex before opening would let the birth through.
    #[tokio::test]
    async fn a_reader_holds_the_registry_from_its_lookup_through_its_open() {
        let fixture = Fixture::new().await;
        let path = fixture.paths().await.live_turn();
        rustix::fs::mknodat(
            rustix::fs::CWD,
            &path,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_raw_mode(0o600),
            0,
        )
        .unwrap();

        let reader = fixture
            .store
            .crashed_live_turn(fixture.project, fixture.thread);
        tokio::pin!(reader);
        let reading = tokio::time::timeout(std::time::Duration::from_millis(50), &mut reader).await;
        let next = turn(vec![]);
        let birth = fixture.begin(&next);
        tokio::pin!(birth);
        let born = tokio::time::timeout(std::time::Duration::from_millis(100), &mut birth).await;

        // Let the open finish before asserting anything: a blocked open cannot be cancelled, and
        // would hold the test's runtime open. Opening the pipe's other end and closing it gives
        // the reader an empty file.
        let other_end = path.clone();
        tokio::task::spawn_blocking(move || {
            std::fs::OpenOptions::new().write(true).open(other_end)
        })
        .await
        .unwrap()
        .unwrap();

        assert!(reading.is_err(), "the reader is inside its open");
        assert!(
            born.is_err(),
            "a birth cannot register while a reader is between its lookup and its open"
        );
        assert!(reader.await.is_none(), "an empty file is not a turn");
        // Released, the birth runs, and refuses the path the pipe still occupies.
        assert_eq!(birth.await, LiveTurnOutcome::Failed);
    }

    #[tokio::test]
    async fn a_late_completion_amends_the_crashed_file() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let mut settled = turn.items[0].clone();
        settled.payload = ItemPayload::AgentMessage {
            text: "one, settled".into(),
        };
        let outcome = fixture
            .store
            .amend_turn_item(fixture.project, fixture.thread, turn.id, &settled)
            .await
            .unwrap();
        assert_eq!(outcome, crate::store::AmendOutcome::Amended);
        let items = fixture
            .store
            .load_turn_items(fixture.project, fixture.thread, turn.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(items[0], settled);
        assert_eq!(items.len(), 2);
    }

    /// A crashed turn whose `turns/` path is occupied still reads in full from its live file.
    #[tokio::test]
    async fn a_crashed_turn_reads_past_an_occupied_payload_path() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        tokio::fs::create_dir_all(fixture.paths().await.turn_payload(turn.id))
            .await
            .unwrap();
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);
        let (page, _) = store.load_history(project, thread, None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].items.len(), 2);
        let items = store
            .load_turn_items(project, thread, turn.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(items.len(), 2);
    }

    /// A process that died after the commit wrote `Completed` but before its rename leaves a turn
    /// that was never committed: every read shows it as interrupted.
    #[tokio::test]
    async fn a_status_record_in_a_crashed_file_does_not_override_interrupted() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let mut bytes = fixture.live_bytes().await.unwrap();
        bytes.push_str(&history::payload_status_line(&turn.status).unwrap());
        tokio::fs::write(fixture.paths().await.live_turn(), &bytes)
            .await
            .unwrap();
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);
        let (page, _) = store.load_history(project, thread, None, 10).await.unwrap();
        assert_eq!(page[0].status.kind, TurnStatusKind::Interrupted);
        let all = store.load_all_turns(project, thread).await.unwrap();
        assert_eq!(all[0].status.kind, TurnStatusKind::Interrupted);
    }

    // ---- Recovery ----

    /// The crashed turn is committed as the read view showed it: interrupted, every recorded item,
    /// the last usage credited to the effective model, and a timeline from the file. The thread
    /// does not move up the list for it.
    #[tokio::test]
    async fn recovery_commits_the_turn_the_read_view_showed() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        let updated_before = fixture
            .store
            .load_thread(fixture.project, fixture.thread)
            .await
            .unwrap()
            .unwrap()
            .updated_at;

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert_eq!(recovered.items, 2);
        assert_eq!(recovered.usage, TokenUsage::new(20, 2));
        assert_eq!(recovered.model, TurnModel::Known(other_model()));
        assert_eq!(recovered.completed_at, at("2026-10-19T09:02:00Z"));
        assert!(matches!(
            recovered.commit,
            TurnCommitOutcome::MetadataMutation(_)
        ));

        assert!(fixture.live_bytes().await.is_none());
        let committed = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(
            committed, shown,
            "committing changes nothing a reader already saw"
        );
        let thread = fixture
            .store
            .load_thread(fixture.project, fixture.thread)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(thread.tokens.total.total, 22);
        assert_eq!(thread.tokens.by_model.len(), 1);
        let credited = thread
            .tokens
            .by_model
            .get(&other_model().provider, &other_model().model)
            .expect("credited to the model the turn last reported");
        assert_eq!(credited.total, 22);
        assert_eq!(
            thread.updated_at, updated_before,
            "an older crash does not touch recency"
        );
        assert!(
            fixture.recover().await.unwrap().is_none(),
            "nothing left to recover"
        );
    }

    #[tokio::test]
    async fn a_torn_tail_costs_one_record() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let path = fixture.paths().await.live_turn();
        let bytes = fixture.live_bytes().await.unwrap();
        tokio::fs::write(&path, &bytes[..bytes.len() - 15])
            .await
            .unwrap();

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        let all = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(all[0].skipped_records, 1);
        assert_eq!(
            recovered.usage,
            TokenUsage::new(10, 1),
            "the torn record was the last usage"
        );

        // The status record starts on a line of its own, so it is not lost to the torn one: the
        // payload carries the recovered status itself, not only the index's capped copy.
        let committed = fixture.paths().await.turn_payload(turn.id);
        let payload = history::parse_turn_payload(
            &committed,
            &tokio::fs::read_to_string(&committed).await.unwrap(),
        )
        .unwrap();
        assert_eq!(
            payload.status.map(|status| status.kind),
            Some(TurnStatusKind::Interrupted)
        );
        assert_eq!(payload.skipped_records, 1);
    }

    #[tokio::test]
    #[traced_test]
    async fn a_leftover_and_an_unfinished_birth_are_deleted() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        let bytes = fixture.live_bytes().await.unwrap();
        // The turn committed whole (its writer gone), but the live file stayed behind.
        fixture
            .store
            .append_turn(fixture.project, fixture.thread, &turn)
            .await
            .unwrap();
        tokio::fs::write(paths.live_turn(), &bytes).await.unwrap();
        assert!(fixture.recover().await.unwrap().is_none());
        assert!(logs_contain("already committed; deleting the leftover"));
        assert!(fixture.live_bytes().await.is_none());

        tokio::fs::write(paths.live_turn(), bytes.lines().next().unwrap())
            .await
            .unwrap();
        assert!(fixture.recover().await.unwrap().is_none());
        assert!(logs_contain("never completed its prologue"));
        assert!(fixture.live_bytes().await.is_none());

        // A whole header and a prompt cut short is the same unfinished birth: the prologue is one
        // write, and nothing after it exists yet. It is deleted, not set aside.
        let mut lines = bytes.lines();
        let torn = format!(
            "{}\n{}",
            lines.next().unwrap(),
            &lines.next().unwrap()[..20]
        );
        tokio::fs::write(paths.live_turn(), torn).await.unwrap();
        assert!(fixture.recover().await.unwrap().is_none());
        assert!(fixture.live_bytes().await.is_none());
        assert!(std::fs::read_dir(paths.dir()).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .contains("corrupt")
        }));
    }

    /// A file past its prologue whose header cannot be read cannot name its turn, so nothing can
    /// show it. Recovery sets it aside with every byte, never deletes it, and the thread's next
    /// turn starts.
    #[tokio::test]
    #[traced_test]
    async fn a_file_that_lost_its_header_is_set_aside_not_deleted() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        let damaged =
            fixture
                .live_bytes()
                .await
                .unwrap()
                .replacen(&turn.id.to_string(), "not-a-turn-id", 1);
        tokio::fs::write(paths.live_turn(), &damaged).await.unwrap();

        assert!(
            fixture
                .store
                .load_all_turns(fixture.project, fixture.thread)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(damaged.as_str())
        );

        assert!(fixture.recover().await.unwrap().is_none());
        assert!(logs_contain("live turn file cannot name its turn"));
        assert!(fixture.live_bytes().await.is_none());
        let aside: Vec<_> = std::fs::read_dir(paths.dir())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("live.jsonl.corrupt-")
            })
            .collect();
        assert_eq!(aside.len(), 1);
        assert_eq!(std::fs::read_to_string(&aside[0]).unwrap(), damaged);

        let next = self::turn(vec![]);
        assert_eq!(fixture.begin(&next).await, LiveTurnOutcome::Begun);
    }

    /// A file whose prompt record cannot be read still shows its turn, under a placeholder
    /// prompt, and commits as shown: recovery writes the placeholder into the file, since a
    /// committed payload without a prompt fails to read.
    #[tokio::test]
    #[traced_test]
    async fn a_file_that_lost_its_prompt_is_shown_and_committed_with_a_placeholder() {
        let fixture = Fixture::new().await;
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        let mut lines: Vec<String> = fixture
            .live_bytes()
            .await
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        lines[1] = r#"{"kind":"user_input","user_input":{"a_later_shape":true}}"#.into();
        tokio::fs::write(paths.live_turn(), lines.join("\n") + "\n")
            .await
            .unwrap();
        let placeholder = UserInput::text(history::UNREADABLE_PROMPT);

        let shown = store.load_all_turns(project, thread).await.unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].id, turn.id);
        assert_eq!(shown[0].user_input, placeholder);
        assert_eq!(shown[0].items, turn.items);
        assert_eq!(shown[0].skipped_records, 1);
        let (page, _) = store.load_history(project, thread, None, 10).await.unwrap();
        assert_eq!(page[0].user_input, placeholder);
        assert_eq!(page[0].items.len(), 2);

        // A refused attempt writes the placeholder once, like the status record.
        tokio::fs::create_dir_all(paths.turn_payload(turn.id))
            .await
            .unwrap();
        assert!(fixture.recover().await.is_err());
        let after_first = fixture.live_bytes().await.unwrap();
        assert!(fixture.recover().await.is_err());
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(after_first.as_str())
        );
        tokio::fs::remove_dir(paths.turn_payload(turn.id))
            .await
            .unwrap();

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert_eq!(recovered.items, 2);
        // A fresh store reads the committed payload from disk, through the strict reader.
        let restarted = PersistStore::new(fixture._tmp.path().to_path_buf());
        let committed = restarted.load_all_turns(project, thread).await.unwrap();
        assert_eq!(committed.len(), 1);
        assert_eq!(committed[0].user_input, placeholder);
        assert_eq!(committed[0].items, turn.items);
        assert_eq!(committed[0].status, shown[0].status);
        assert!(paths.turn_payload(turn.id).exists(), "not quarantined");
    }

    /// A header that lost its `started_at` takes the file's birth time, stable from one read to
    /// the next and the same in the committed record, and never later than the earliest item.
    #[tokio::test]
    async fn a_header_without_a_start_time_starts_at_the_files_birth() {
        let fixture = Fixture::new().await;
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);
        let paths = fixture.paths().await;
        let turn_id = TurnId::new();
        let prologue = format!(
            "{}\n{}",
            serde_json::json!({ "kind": "turn_header", "format": 1, "turn_id": turn_id }),
            history::payload_user_input_line(&UserInput::text("go")).unwrap()
        );
        let before = Utc::now() - chrono::Duration::seconds(5);
        tokio::fs::write(paths.live_turn(), &prologue)
            .await
            .unwrap();

        let first = store.load_all_turns(project, thread).await.unwrap();
        assert_eq!(first[0].id, turn_id);
        assert!(first[0].started_at >= before && first[0].started_at <= Utc::now());
        // An append moves the file's modification time, not its birth.
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let old = message("long ago", at("2026-10-19T09:01:00Z"));
        let mut grown = prologue.clone();
        grown.push_str(&history::payload_usage_line(&TokenUsage::new(1, 1), None).unwrap());
        tokio::fs::write(paths.live_turn(), &grown).await.unwrap();
        let second = store.load_all_turns(project, thread).await.unwrap();
        if std::fs::metadata(paths.live_turn())
            .unwrap()
            .created()
            .is_ok()
        {
            assert_eq!(second[0].started_at, first[0].started_at);
        }

        // With an item older than the file, as after a restore, the item bounds the start.
        grown.push_str(&history::payload_item_line_indexed(0, &old).unwrap());
        tokio::fs::write(paths.live_turn(), &grown).await.unwrap();
        let third = store.load_all_turns(project, thread).await.unwrap();
        assert_eq!(third[0].started_at, old.created_at);

        fixture.recover().await.unwrap().unwrap();
        let records = store.load_turn_records(project, thread).await.unwrap();
        assert_eq!(records[0].started_at, old.created_at);
    }

    /// A newer format, or a disk that will not take the rename, fails the recovery and leaves the
    /// file where it was and still readable; the caller refuses the turn.
    #[tokio::test]
    async fn an_unrecoverable_file_fails_and_stays_in_place() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        tokio::fs::create_dir_all(paths.turn_payload(turn.id))
            .await
            .unwrap();
        assert!(fixture.recover().await.is_err());
        assert!(fixture.live_bytes().await.is_some());
        tokio::fs::remove_dir(paths.turn_payload(turn.id))
            .await
            .unwrap();

        // An unindexed payload already at the target: kept, and the recovery fails.
        tokio::fs::write(paths.turn_payload(turn.id), "unrelated")
            .await
            .unwrap();
        assert!(fixture.recover().await.is_err());
        assert!(fixture.live_bytes().await.is_some());
        assert_eq!(
            tokio::fs::read_to_string(paths.turn_payload(turn.id))
                .await
                .unwrap(),
            "unrelated"
        );
        tokio::fs::remove_file(paths.turn_payload(turn.id))
            .await
            .unwrap();

        let bytes = fixture.live_bytes().await.unwrap();
        tokio::fs::write(
            paths.live_turn(),
            bytes.replacen(r#""format":1"#, r#""format":2"#, 1),
        )
        .await
        .unwrap();
        assert!(matches!(
            fixture.recover().await,
            Err(PersistError::Invalid(_))
        ));
        assert!(
            fixture
                .live_bytes()
                .await
                .unwrap()
                .contains(r#""format":2"#)
        );

        // Even a newer-format file of one line, which in this format would be an unfinished
        // birth to delete: a later build's prologue may be shaped differently.
        let header_only = format!(
            "{}\n",
            bytes
                .replacen(r#""format":1"#, r#""format":2"#, 1)
                .lines()
                .next()
                .unwrap()
        );
        tokio::fs::write(paths.live_turn(), &header_only)
            .await
            .unwrap();
        assert!(matches!(
            fixture.recover().await,
            Err(PersistError::Invalid(_))
        ));
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(header_only.as_str())
        );
    }

    /// A recovery refused past the status write leaves the record in the file. Retries find it
    /// there and write nothing, so the file stops changing and the payload finally committed
    /// carries the status once.
    #[tokio::test]
    #[traced_test]
    async fn a_refused_recovery_writes_its_status_record_once() {
        let statuses = |data: &str| {
            data.lines()
                .filter(|line| line.contains(r#""kind":"status""#))
                .count()
        };
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        // Something in the way of the rename, which comes after the status write.
        tokio::fs::create_dir_all(paths.turn_payload(turn.id))
            .await
            .unwrap();

        assert!(fixture.recover().await.is_err());
        let after_first = fixture.live_bytes().await.unwrap();
        assert_eq!(statuses(&after_first), 1);
        for _ in 0..3 {
            assert!(fixture.recover().await.is_err());
        }
        assert_eq!(
            fixture.live_bytes().await.as_deref(),
            Some(after_first.as_str()),
            "a retry changes nothing"
        );

        tokio::fs::remove_dir(paths.turn_payload(turn.id))
            .await
            .unwrap();
        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        let committed = tokio::fs::read_to_string(paths.turn_payload(turn.id))
            .await
            .unwrap();
        assert_eq!(statuses(&committed), 1);
        let all = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(all[0].status.kind, TurnStatusKind::Interrupted);
        assert!(!logs_contain("duplicate singleton record"));
    }

    /// If the index append fails after the rename, the file goes back to the live path so the
    /// next attempt finds it. The index is readable but cannot be appended to, so recovery gets
    /// past its leftover check and the rename before it fails.
    #[tokio::test]
    #[traced_test]
    async fn an_index_failure_puts_the_file_back() {
        use std::os::unix::fs::PermissionsExt;
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        let index = paths.history();
        std::fs::set_permissions(&index, std::fs::Permissions::from_mode(0o444)).unwrap();
        if std::fs::OpenOptions::new()
            .append(true)
            .open(&index)
            .is_ok()
        {
            // Running as root: permissions cannot make the append fail here.
            std::fs::set_permissions(&index, std::fs::Permissions::from_mode(0o644)).unwrap();
            return;
        }

        let failed = fixture.recover().await;
        std::fs::set_permissions(&index, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(failed.is_err());
        assert!(
            paths.turns_dir().exists(),
            "the failure came after the rename, not before it"
        );
        assert!(!paths.turn_payload(turn.id).exists());
        assert!(logs_contain("its payload stays at the live path"));
        assert!(!logs_contain("could not withdraw the payload"));
        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1, "still read from the live file");
        assert_eq!(shown[0].id, turn.id);

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert!(fixture.live_bytes().await.is_none());
        assert!(paths.turn_payload(turn.id).exists());
    }

    /// A forwarder that stops without committing its turn lets go of the file. The claim goes,
    /// the file stays untouched, and with no writer it is an ordinary crashed turn: shown as
    /// interrupted at once, and committed by the next recovery.
    #[tokio::test]
    #[traced_test]
    async fn an_abandoned_turn_is_left_as_a_crashed_turn() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let abandoned = turn(vec![first.clone()]);
        fixture.begin(&abandoned).await;
        fixture.append(abandoned.id, 0, &first, &[]).await;
        let bytes = fixture.live_bytes().await.unwrap();
        assert!(
            fixture
                .store
                .load_all_turns(fixture.project, fixture.thread)
                .await
                .unwrap()
                .is_empty(),
            "owned, so not shown"
        );

        // Naming another turn lets go of nothing.
        fixture
            .store
            .abandon_live_turn(fixture.project, fixture.thread, TurnId::new())
            .await;
        assert!(fixture.registered().await);

        fixture
            .store
            .abandon_live_turn(fixture.project, fixture.thread, abandoned.id)
            .await;
        assert!(logs_contain("stopped without committing it"));
        assert!(!fixture.registered().await);
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(bytes.as_str()));
        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].id, abandoned.id);
        assert_eq!(shown[0].status.kind, TurnStatusKind::Interrupted);
        assert_eq!(shown[0].items, vec![first]);

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, abandoned.id);
        assert!(fixture.live_bytes().await.is_none());
    }

    /// A claim whose forwarder died without letting go is stale by the time recovery runs: the
    /// thread's one forwarder calls it while it owns no turn. The claim is released and the file
    /// recovered like any other.
    #[tokio::test]
    #[traced_test]
    async fn a_claim_left_by_a_writer_that_is_gone_is_recovered() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let abandoned = turn(vec![first.clone()]);
        fixture.begin(&abandoned).await;
        fixture.append(abandoned.id, 0, &first, &[]).await;

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert!(logs_contain("still claimed by a writer that is gone"));
        assert_eq!(recovered.turn_id, abandoned.id);
        assert_eq!(recovered.items, 1);
        assert!(!fixture.registered().await);
        assert!(fixture.live_bytes().await.is_none());
    }

    /// An indexed turn whose payload never landed takes its live file as the payload; one whose
    /// payload is unreadable keeps its live file and fails the recovery.
    #[tokio::test]
    async fn an_indexed_turn_without_a_readable_payload_keeps_its_live_file() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let paths = fixture.paths().await;
        let bytes = fixture.live_bytes().await.unwrap();
        fixture
            .store
            .append_turn(fixture.project, fixture.thread, &turn)
            .await
            .unwrap();

        tokio::fs::write(paths.turn_payload(turn.id), "not a payload")
            .await
            .unwrap();
        tokio::fs::write(paths.live_turn(), &bytes).await.unwrap();
        assert!(fixture.recover().await.is_err());
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(bytes.as_str()));

        tokio::fs::remove_file(paths.turn_payload(turn.id))
            .await
            .unwrap();
        assert!(fixture.recover().await.unwrap().is_none());
        assert!(fixture.live_bytes().await.is_none());
        let items = fixture
            .store
            .load_turn_items(fixture.project, fixture.thread, turn.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(items.len(), 2, "the live file became the payload");
    }

    /// A live file left beside its committed turn is not a second turn: every read deduplicates
    /// it against the index until the next recovery deletes it.
    #[tokio::test]
    async fn a_leftover_live_file_is_not_a_second_turn_in_any_read() {
        let fixture = Fixture::new().await;
        let (store, project, thread) = (&fixture.store, fixture.project, fixture.thread);
        let turn = crashed(&fixture).await;
        store.append_turn(project, thread, &turn).await.unwrap();
        assert!(fixture.live_bytes().await.is_some());

        let records = store.load_turn_records(project, thread).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(
            records[0].status.kind,
            TurnStatusKind::Completed,
            "the index record, not the live file's interrupted view"
        );
        let (page, _) = store.load_history(project, thread, None, 10).await.unwrap();
        assert_eq!(page.len(), 1);
        let all = store.load_all_turns(project, thread).await.unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].status.kind, TurnStatusKind::Completed);
    }

    /// An append that names another turn than the registered one is a caller bug: it is logged
    /// and nothing is written, so the registered turn's file stays exactly its own.
    #[tokio::test]
    #[traced_test]
    async fn an_append_for_another_turn_is_ignored() {
        let fixture = Fixture::new().await;
        let turn = turn(vec![]);
        fixture.begin(&turn).await;
        let before = fixture.live_bytes().await.unwrap();

        let stray = message("stray", Utc::now());
        fixture.append(TurnId::new(), 0, &stray, &[]).await;
        fixture
            .usage(TurnId::new(), TokenUsage::new(1, 1), None)
            .await;
        assert!(logs_contain(
            "live turn append names another turn than the registered one"
        ));
        assert_eq!(fixture.live_bytes().await.as_deref(), Some(before.as_str()));
        // The stray item was not recorded as written either: the commit still finishes the file.
        fixture.commit(&turn, &[]).await;
        assert!(fixture.live_bytes().await.is_none());
        assert!(!logs_contain("was missing items"));
    }

    /// A readable payload of *another* turn at `turns/<turn_id>.jsonl` is not this turn's durable
    /// copy: the commit fails and keeps the live file, as for anything else in the way.
    #[tokio::test]
    #[traced_test]
    async fn a_commit_onto_another_turns_payload_fails_and_keeps_the_live_file() {
        let fixture = Fixture::new().await;
        let reply = message("done", Utc::now());
        let turn = turn(vec![reply.clone()]);
        fixture.begin(&turn).await;
        fixture.append(turn.id, 0, &reply, &[]).await;
        let paths = fixture.paths().await;
        let other = self::turn(vec![message("someone else's", Utc::now())]);
        let foreign = history::payload_file_bytes(&other).unwrap();
        tokio::fs::create_dir_all(paths.turns_dir()).await.unwrap();
        tokio::fs::write(paths.turn_payload(turn.id), &foreign)
            .await
            .unwrap();

        let result = fixture
            .store
            .append_turn_with_diffs_and_update_aggregates(
                fixture.project,
                fixture.thread,
                &turn,
                &[],
            )
            .await;
        assert!(result.is_err());
        assert!(logs_contain("a payload of another turn"));
        assert!(fixture.live_bytes().await.is_some());
        assert!(fixture.registered().await);
        assert_eq!(
            tokio::fs::read(paths.turn_payload(turn.id)).await.unwrap(),
            foreign,
            "never replaced"
        );
        assert!(
            fixture
                .store
                .load_index_records_unlocked(fixture.project, fixture.thread)
                .await
                .unwrap()
                .is_empty()
        );
    }

    // ---- Operator surface and deletion ----

    #[tokio::test]
    async fn live_files_are_listed_and_do_not_fail_validation() {
        let fixture = Fixture::new().await;
        let index = crate::store::ProjectIndex {
            version: super::super::SCHEMA_VERSION,
            projects: vec![crate::store::ProjectEntry {
                id: fixture.project,
                name: "p".into(),
                dir: "/tmp/p".into(),
                created_at: Utc::now(),
                order: 0,
            }],
        };
        fixture.store.save_project_index(&index).await.unwrap();
        let turn = crashed(&fixture).await;
        let reports = fixture.store.live_turn_files().await;
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].turn_id, Some(turn.id));
        assert_eq!(reports[0].items, 2);
        assert!(
            fixture
                .store
                .history_validation_report(fixture.project, fixture.thread)
                .await
                .errors
                .is_empty()
        );
    }

    /// D10: a committed payload whose effective model names another known model than its record
    /// is reported; a header guess replaced by a usage record's model, or an unknown header, is
    /// not.
    #[test]
    fn validation_compares_the_effective_model_with_the_record() {
        let turn = turn(vec![]);
        let record = TurnRecord::from_turn(&turn);
        let payload_with = |header_model: &TurnModel, usage_model: Option<&ModelRef>| {
            let mut data = String::from_utf8(
                history::live_turn_prologue(
                    turn.id,
                    &turn.user_input,
                    header_model,
                    turn.mode,
                    turn.started_at,
                )
                .unwrap(),
            )
            .unwrap();
            if let Some(model) = usage_model {
                data.push_str(
                    &history::payload_usage_line(&TokenUsage::new(1, 1), Some(model)).unwrap(),
                );
            }
            history::parse_turn_payload(Path::new("x"), &data).unwrap()
        };

        let agrees = payload_with(&TurnModel::Known(other_model()), Some(&test_model()));
        assert_eq!(recovery_inputs_disagree(&record, &agrees), None);
        let unknown = payload_with(&TurnModel::Unknown, None);
        assert_eq!(recovery_inputs_disagree(&record, &unknown), None);
        let differs = payload_with(&TurnModel::Known(other_model()), None);
        assert!(recovery_inputs_disagree(&record, &differs).is_some());

        // The header's mode is compared the same way: a different known mode is damage, an
        // unknown one on either side is not.
        let with_mode = |mode: TurnMode| {
            let data = history::live_turn_prologue(
                turn.id,
                &turn.user_input,
                &turn.model,
                mode,
                turn.started_at,
            )
            .unwrap();
            history::parse_turn_payload(Path::new("x"), &String::from_utf8(data).unwrap()).unwrap()
        };
        assert_eq!(record.mode, TurnMode::Known(Mode::Build));
        let planned = with_mode(TurnMode::Known(Mode::Plan));
        let reported = recovery_inputs_disagree(&record, &planned).unwrap();
        assert!(reported.contains("mode"), "{reported}");
        assert_eq!(
            recovery_inputs_disagree(&record, &with_mode(TurnMode::Unknown)),
            None
        );
        let mut unknown_record = record.clone();
        unknown_record.mode = TurnMode::Unknown;
        assert_eq!(recovery_inputs_disagree(&unknown_record, &planned), None);
    }

    fn command_without_sizes(created_at: DateTime<Utc>) -> Item {
        Item {
            id: ItemId::new(),
            harness_item_id: "native-bad".into(),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: "true".into(),
                cwd: "/tmp".into(),
                output: "kept".into(),
                // Truncated, without saying from what: the sizes are optional.
                output_truncated: true,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: Some(0),
                status: Some("completed".into()),
                process_id: None,
                duration_ms: Some(1),
            },
            created_at,
        }
    }

    /// `validate` tells a torn line from damage. A torn line is what a crash mid-append leaves,
    /// tolerated and left in place: a note. A record that is whole but unreadable, and a diff
    /// whose body is missing, are damage no crash explains: errors, named by line or item.
    #[tokio::test]
    async fn validation_reports_damage_as_errors_and_a_torn_line_as_a_note() {
        let fixture = Fixture::new().await;
        let turn = turn(vec![message("done", Utc::now())]);
        fixture.commit(&turn, &[]).await;
        let payload = fixture.paths().await.turn_payload(turn.id);
        let report = fixture
            .store
            .history_validation_report(fixture.project, fixture.thread)
            .await;
        assert_eq!(report, crate::store::ValidationReport::default());

        let mut bytes = tokio::fs::read_to_string(&payload).await.unwrap();
        bytes.push_str(r#"{"kind":"item","item":{"id":"#);
        tokio::fs::write(&payload, &bytes).await.unwrap();
        let report = fixture
            .store
            .history_validation_report(fixture.project, fixture.thread)
            .await;
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(report.notes.len(), 1);
        assert_eq!(report.notes[0].0, payload);
        assert!(report.notes[0].1.starts_with("1 torn line skipped"));

        // A whole record of a shape this build cannot read, and a file change written with its
        // descriptor but without the body every writer inlines.
        let (change, _) = file_change(Utc::now());
        bytes.push('\n');
        bytes.push_str(r#"{"kind":"item","item":{"a_later_shape":true}}"#);
        bytes.push('\n');
        bytes.push_str(&history::payload_item_line(&change).unwrap());
        tokio::fs::write(&payload, &bytes).await.unwrap();
        let report = fixture
            .store
            .history_validation_report(fixture.project, fixture.thread)
            .await;
        assert_eq!(report.notes.len(), 1, "the torn line is still only a note");
        assert_eq!(report.errors.len(), 2, "{:?}", report.errors);
        assert!(report.errors.iter().all(|(path, _)| path == &payload));
        assert!(report.errors[0].1.contains("unreadable item record"));
        assert!(
            report.errors[1]
                .1
                .starts_with(&format!("item {}: diff descriptor", change.id)),
            "{}",
            report.errors[1].1
        );

        // The turn itself still reads: without the unreadable record, and with the file change,
        // its diff marked unavailable. Only what was skipped is counted for the browser.
        let restarted = PersistStore::new(fixture._tmp.path().to_path_buf());
        let all = restarted
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].items.len(), 2);
        assert_eq!(all[0].skipped_records, 2);
        let ItemPayload::FileChange { changes, .. } = &all[0].items[1].payload else {
            panic!("{:?}", all[0].items[1].payload);
        };
        assert!(!changes[0].captured_diff.as_ref().unwrap().available);
    }

    /// A crashed live file holding a command marked truncated without its original sizes is an
    /// ordinary turn: the item is shown and recovered as written. It used to fail the whole file,
    /// which hid the turn and refused every turn after it.
    #[tokio::test]
    async fn a_crashed_file_with_a_command_without_its_sizes_is_shown_and_recovered() {
        let fixture = Fixture::new().await;
        let turn = crashed(&fixture).await;
        let path = fixture.paths().await.live_turn();
        let command = command_without_sizes(at("2026-10-19T09:03:00Z"));
        let mut bytes = fixture.live_bytes().await.unwrap();
        bytes.push_str(&history::payload_item_line_indexed(2, &command).unwrap());
        tokio::fs::write(&path, &bytes).await.unwrap();
        let mut expected = turn.items.clone();
        expected.push(command.clone());

        let shown = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].items, expected);
        assert_eq!(shown[0].skipped_records, 0);

        let recovered = fixture.recover().await.unwrap().unwrap();
        assert_eq!(recovered.turn_id, turn.id);
        assert_eq!(recovered.items, 3);
        let committed = fixture
            .store
            .load_all_turns(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert_eq!(committed[0].items, expected);
        // Its output is served, sized by what was kept.
        let output = fixture
            .store
            .load_command_output(fixture.project, fixture.thread, turn.id, command.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.output, "kept");
        assert!(output.output_truncated);
        assert_eq!(output.original_bytes, 4);
        assert!(
            fixture
                .store
                .history_validation_report(fixture.project, fixture.thread)
                .await
                .errors
                .is_empty()
        );
    }

    #[tokio::test]
    async fn deleting_the_thread_drops_its_entry() {
        let fixture = Fixture::new().await;
        fixture.begin(&turn(vec![])).await;
        fixture
            .store
            .delete_thread(fixture.project, fixture.thread)
            .await
            .unwrap();
        assert!(!fixture.registered().await);
    }

    /// Deleting the project drops the writers of all its threads with its directory, so a later
    /// project or thread reusing an id does not inherit a claim on a live file.
    #[tokio::test]
    async fn deleting_the_project_drops_its_entries() {
        let fixture = Fixture::new().await;
        let turn = turn(vec![]);
        fixture.begin(&turn).await;
        assert!(fixture.registered().await);

        fixture.store.delete_project(fixture.project).await.unwrap();
        assert!(!fixture.registered().await);
        assert!(fixture.live_bytes().await.is_none());
    }

    /// A delete that fails before the thread directory moves leaves the running turn's writer as
    /// it was: still registered, still appending.
    #[tokio::test]
    async fn a_failed_delete_keeps_the_writer() {
        let fixture = Fixture::new().await;
        let first = message("one", Utc::now());
        let turn = turn(vec![first.clone()]);
        fixture.begin(&turn).await;
        let pending = fixture.paths().await.deleting_dir();
        tokio::fs::write(&pending, "in the way").await.unwrap();

        assert!(
            fixture
                .store
                .delete_thread(fixture.project, fixture.thread)
                .await
                .is_err()
        );
        assert!(fixture.registered().await);
        fixture.append(turn.id, 0, &first, &[]).await;
        assert_eq!(fixture.live_bytes().await.unwrap().lines().count(), 3);
    }
}
