use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::ThreadId;

/// Errors from the harness layer (spec §4.5).
#[derive(Debug, Clone, Error, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HarnessError {
    #[error("failed to start/locate harness binary: {0}")]
    Spawn(String),
    #[error("harness used before handshake completed")]
    NotInitialized,
    #[error("harness reports missing/invalid credentials")]
    Unauthenticated,
    #[error("transport error: {0}")]
    Transport(String),
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("harness overloaded after retries exhausted")]
    Overloaded,
    #[error("capability not offered: {0}")]
    Unsupported(String),
    #[error("thread not found: {0}")]
    ThreadNotFound(ThreadId),
    #[error("thread already has an active turn: {thread}")]
    ThreadBusy { thread: ThreadId },
    #[error("thread is read-only: {thread}")]
    ThreadReadOnly { thread: ThreadId },
    #[error("operation timed out: {0}")]
    Timeout(String),
    /// A turn was refused before reaching the harness because the thread's crashed live turn
    /// could not be committed first: a new live file cannot be born over it.
    #[error(
        "thread {thread} cannot start a turn until its interrupted turn is recovered: {detail}"
    )]
    TurnRecoveryBlocked { thread: ThreadId, detail: String },
}

/// Errors from the persistence layer (spec §5).
#[derive(Debug, Clone, Error, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PersistError {
    #[error("I/O error: {0}")]
    Io(String),
    #[error("serialization error: {0}")]
    Serialize(String),
    #[error("deserialization error: {0}")]
    Deserialize(String),
    #[error("file not found: {0}")]
    NotFound(String),
    #[error("corrupt file quarantined: {0}")]
    Corrupt(String),
    #[error("invalid data: {0}")]
    Invalid(String),
    /// The thread's turns are still in the format 1 flat layout, which this build no longer reads
    /// or writes. Its record stays readable; only `giskard-admin` can migrate its turns.
    #[error(
        "thread {thread} stores its turns in the old flat format. Stop giskard-server, run \
         `giskard-admin migrate-storage`, then start it again."
    )]
    NeedsMigration { thread: ThreadId },
}

/// Top-level error type for the application.
#[derive(Debug, Clone, Error)]
pub enum GiskardError {
    #[error(transparent)]
    Harness(#[from] HarnessError),

    #[error(transparent)]
    Persist(#[from] PersistError),

    #[error("{0}")]
    Other(String),
}
