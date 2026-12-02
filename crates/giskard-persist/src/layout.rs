//! Where a thread's files live.
//!
//! A thread is the `threads/<id>/` directory. A thread written before that layout existed is a
//! `threads/<id>.json` record beside a `threads/<id>.jsonl` holding whole turns (format 1). This
//! build reads no format 1 turns: `giskard-admin migrate-storage` moves them into the directory.
//! The format 1 file names are still named here, because the store has to find such a thread's
//! record, refuse its turns, and delete it.

use std::path::{Path, PathBuf};

use giskard_core::ids::{ThreadId, TurnId};

/// The directory layout and index schema this build writes (`history.jsonl` header `format`).
///
/// Governs the *layout*, not the metadata record (`ThreadFile.version`) and not a turn's payload
/// (`turns/<id>.jsonl` header `format`). The three evolve independently and each marker says only
/// what it governs.
pub const HISTORY_FORMAT: u32 = 3;

/// The per-turn payload schema this build writes (`turns/<id>.jsonl` header `format`).
///
/// Per-file rather than per-directory so a turn can be migrated on its own: a directory holding a
/// mix of old and new payload files is legal, which is what makes lazy per-turn migration possible.
pub const TURN_PAYLOAD_FORMAT: u32 = 1;

/// Suffix of a staged, not-yet-committed migration. Never enumerated as a thread.
pub const MIGRATING_SUFFIX: &str = ".migrating";

/// Suffix of a thread directory renamed out of enumeration by `delete_thread`, pending removal.
pub const DELETING_SUFFIX: &str = ".deleting";

/// Paths for one thread.
#[derive(Debug, Clone)]
pub struct ThreadPaths {
    threads_dir: PathBuf,
    thread: ThreadId,
}

impl ThreadPaths {
    pub fn new(threads_dir: PathBuf, thread: ThreadId) -> Self {
        Self {
            threads_dir,
            thread,
        }
    }

    pub fn threads_dir(&self) -> &Path {
        &self.threads_dir
    }

    /// `threads/<id>/` — the thread directory.
    pub fn dir(&self) -> PathBuf {
        self.threads_dir.join(self.thread.to_string())
    }

    /// The staging directory a migration builds before committing it with one rename.
    pub fn migrating_dir(&self) -> PathBuf {
        self.threads_dir
            .join(format!("{}{MIGRATING_SUFFIX}", self.thread))
    }

    /// Where `delete_thread` renames the directory to drop it out of enumeration atomically.
    pub fn deleting_dir(&self) -> PathBuf {
        self.threads_dir
            .join(format!("{}{DELETING_SUFFIX}", self.thread))
    }

    /// Pre-migration originals, retained rather than deleted.
    pub fn legacy_dir(&self) -> PathBuf {
        self.dir().join("legacy")
    }

    /// The thread metadata record (`ThreadFile`) inside the directory. A thread whose turns were
    /// never migrated keeps its record at [`Self::flat_metadata`] instead.
    pub fn metadata(&self) -> PathBuf {
        self.dir().join("thread.json")
    }

    /// The turn history index: bounded records, one per turn.
    pub fn history(&self) -> PathBuf {
        self.dir().join("history.jsonl")
    }

    pub fn turns_dir(&self) -> PathBuf {
        self.dir().join("turns")
    }

    /// One turn's payload — everything whose size depends on what the agent did.
    pub fn turn_payload(&self, turn: TurnId) -> PathBuf {
        self.turns_dir().join(format!("{turn}.jsonl"))
    }

    /// The in-flight turn's payload, extended while the turn runs and renamed to
    /// [`Self::turn_payload`] when it commits.
    ///
    /// One fixed path, not one per turn: the turn gate admits a single live turn per thread, and the
    /// file names its own turn in its header. Outside `turns/` so that directory only ever holds
    /// committed payloads.
    pub fn live_turn(&self) -> PathBuf {
        self.dir().join("live.jsonl")
    }

    /// `threads/<id>.json`, the record of a thread whose turns are still format 1: the store reads
    /// it, migration moves it, deletion removes it.
    pub fn flat_metadata(&self) -> PathBuf {
        self.threads_dir.join(format!("{}.json", self.thread))
    }

    /// `threads/<id>.jsonl`, the format 1 turns. Only migration reads it; the store only checks that
    /// it exists, and deletion removes it.
    pub fn flat_history(&self) -> PathBuf {
        self.threads_dir.join(format!("{}.jsonl", self.thread))
    }
}
