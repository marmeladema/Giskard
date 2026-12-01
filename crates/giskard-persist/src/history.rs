//! The records of a format 2 thread directory.
//!
//! The split this file encodes: `history.jsonl` holds one **bounded** record per turn, and
//! `turns/<turn_id>.jsonl` holds everything whose size is a function of what the agent did. The
//! index is therefore strictly bounded per row except for the prompt preview and attachment
//! descriptors, which are human-scaled — never agent-driven. That is the property the split exists
//! to create, so nothing agent-driven may be added to a turn record later.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::fs;

use giskard_core::PersistError;
use giskard_core::diff::{CapturedDiffContent, CapturedDiffRecord, FileDiff};
use giskard_core::ids::{DiffId, ItemId, ThreadId, TurnId};
use giskard_core::item::{Item, ItemPayload};
use giskard_core::model::ModelRef;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{Turn, TurnMode, TurnModel, TurnStatus, TurnStatusKind};
use giskard_core::user_input::{AttachmentKind, UserInput};

use crate::layout::{HISTORY_FORMAT, TURN_PAYLOAD_FORMAT};
use crate::preview::{PROMPT_PREVIEW_MAX_BYTES, STATUS_MESSAGE_MAX_BYTES, bounded_preview};

// ---- history.jsonl ----

/// First line of `history.jsonl`, written once and never touched again.
///
/// "Once" means at thread creation, with one fallback: a thread that reaches its first append
/// without having gone through `create_thread` gets the header prepended to that append. So a
/// format 2 directory can briefly exist with no index at all — between a first turn's payload write
/// and its index append — which is a state layout detection and the orphan sweep both have to
/// reason about, and neither may read as "this thread has no turns".
///
/// The layout version lives here rather than in `thread.json` because `thread.json` is rewritten on
/// every metadata mutation: a marker there would be rewritten hundreds of times per thread and
/// would have to stay consistent with the history file across a crash. A file that carries its own
/// format claim has no cross-file consistency to maintain.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryHeader {
    pub format: u32,
    pub thread_id: ThreadId,
    pub created_at: DateTime<Utc>,
}

/// An attachment as the index records it: strictly bounded per attachment, human-scaled in count.
///
/// Attachment *bytes* have never been written to the history — `UserInput`'s persisted form drops
/// `data_base64` — so this is a descriptor of something materialised elsewhere, not a truncation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedAttachment {
    pub name: String,
    pub mime_type: String,
    pub size: u64,
    pub kind: AttachmentKind,
}

/// One bounded row of the history index.
///
/// Everything here is either strictly bounded (scalars, ids, timestamps) or human-scaled (the
/// capped preview, the attachment descriptors). No full prompt text, no `items`, no `diffs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnRecord {
    pub turn_id: TurnId,
    pub model: TurnModel,
    pub mode: TurnMode,
    /// The turn's outcome. `kind` is strictly bounded and authoritative — the ledger folds it, so
    /// aggregate repair must never have to open a payload file to learn it. `message` is **not**
    /// bounded at the source: it is composed from provider error text, which has no ceiling, so the
    /// copy here is capped to [`STATUS_MESSAGE_MAX_BYTES`] and is a display hint in the same
    /// category as [`Self::prompt_preview`]. The payload file holds what the harness reported.
    pub status: TurnStatus,
    pub usage: TokenUsage,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    /// The item count **as of this record** — a display hint, never a cross-file invariant.
    ///
    /// Nothing in this format appends to a payload file after its turn commits, so today the count
    /// cannot go stale. The semantics are pinned now so the scheduled amendment work inherits a
    /// field that already means something: a superseding turn record carries the current count, and
    /// no payload append is forced to touch the index just to keep a counter honest.
    ///
    /// Two rules keep it from becoming a consistency trap: never validate against it (a mismatch is
    /// logged and the payload file wins), and never let corruption detection depend on it.
    #[serde(default)]
    pub item_count: usize,
    /// A capped, derived, never-authoritative rendering of the prompt. The payload file holds the
    /// record. Never used for search, comparison, or validation.
    #[serde(default)]
    pub prompt_preview: String,
    /// Whether [`Self::prompt_preview`] dropped anything — what a renderer needs to decide whether
    /// to offer expansion.
    #[serde(default, skip_serializing_if = "is_false")]
    pub prompt_truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<PersistedAttachment>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// A line of `history.jsonl`, tagged so an unknown `kind` can be skipped instead of being fatal.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum HistoryLine<'a> {
    HistoryHeader(&'a HistoryHeader),
    Turn(&'a TurnRecord),
    TurnV3(&'a TurnRecord),
}

/// A line of `turns/<turn_id>.jsonl`.
///
/// `index` is **display order**, not identity, and it is carried explicitly because file order is
/// *write* order: the two diverge the moment anything is appended after the turn committed. A
/// command that settles late is necessarily appended at the end of the file, and folding by file
/// order would move it to the bottom of the turn; folding by `index` keeps it where it happened.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PayloadLine<'a> {
    TurnHeader {
        format: u32,
        turn_id: TurnId,
        /// The three fields below are written only into a live turn file, where they stand in for
        /// the index record a crash may prevent (see [`PayloadHeader`]). `skip_serializing_if`
        /// keeps every header the whole-file writer produces byte-identical to before they existed.
        #[serde(skip_serializing_if = "Option::is_none")]
        model: Option<&'a TurnModel>,
        #[serde(skip_serializing_if = "Option::is_none")]
        mode: Option<TurnMode>,
        #[serde(skip_serializing_if = "Option::is_none")]
        started_at: Option<DateTime<Utc>>,
    },
    UserInput {
        user_input: &'a UserInput,
    },
    Status {
        status: &'a TurnStatus,
    },
    Item {
        /// Absent on an amendment line, so the reader keeps the slot the item's first record
        /// established. `skip_serializing_if` keeps every line the whole-file writer produces
        /// byte-identical to what it wrote before amendments existed.
        #[serde(skip_serializing_if = "Option::is_none")]
        index: Option<usize>,
        item: &'a Item,
    },
    Diff {
        index: usize,
        diff: &'a FileDiff,
    },
    /// Only ever written into a live turn file, once per usage update; see [`PayloadUsage`].
    Usage {
        usage: &'a TokenUsage,
        #[serde(skip_serializing_if = "Option::is_none")]
        model: Option<&'a ModelRef>,
    },
}

#[derive(Debug, Clone, Deserialize)]
struct PayloadTurnHeader {
    format: u32,
    turn_id: TurnId,
    /// The live-only fields are read as raw JSON and parsed one by one in [`parse_turn_payload`],
    /// so a value this build cannot read costs that field and never the record. Losing the record
    /// would also lose the format check and the turn id, the two things every reader needs from it.
    /// `TurnMode` and `TurnModel` are closed shapes a later build may extend.
    #[serde(default)]
    model: Option<serde_json::Value>,
    #[serde(default)]
    mode: Option<serde_json::Value>,
    #[serde(default)]
    started_at: Option<serde_json::Value>,
}

/// What a payload's `turn_header` record says about its turn beyond its format.
///
/// A **recovery input**, never an authority. A committed payload is described by its index
/// record, which is the sole source of `model`, `mode` and `started_at` for a turn the index
/// references: [`TurnRecord::into_turn`] must never read this. The three optional fields are
/// written only into a live turn file, so that a turn the process died inside can be reassembled
/// without the index record a crash prevented ([`turn_from_live_file`]). A header that survives
/// into a committed file through the commit's rename is redundant and ignored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayloadHeader {
    pub turn_id: TurnId,
    pub model: Option<TurnModel>,
    pub mode: Option<TurnMode>,
    pub started_at: Option<DateTime<Utc>>,
}

/// The last `usage` record of a live turn file: the turn's token usage so far.
///
/// A **recovery input**, like [`PayloadHeader`], and interim by nature: a committed turn's usage
/// is the completion event's, carried by its index record, so nothing reads this once one exists.
/// `model` is the model the forwarder had *resolved* for the turn when it wrote the record, after
/// its adoption rules ran, not the one the usage event named. That makes the last record's model
/// exactly what the index record would have carried.
///
/// # Superseded records stay in committed payloads, by design
///
/// A live file gets one `usage` record per usage update, roughly one per model request, and only
/// the last is ever read. The commit finishes the live file by renaming it into `turns/` rather
/// than rewriting it, so every earlier `usage` record remains in the committed payload: about 100
/// bytes of dead weight per model request, read by nothing once the index record exists. A build
/// that predates this kind logs one "skipping unknown record kind" warning per such line when it
/// reads the turn. Both are accepted: dropping them would mean a rewrite at commit, which is
/// exactly what the rename exists to avoid.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PayloadUsage {
    pub usage: TokenUsage,
    #[serde(default)]
    pub model: Option<ModelRef>,
}

#[derive(Debug, Clone, Deserialize)]
struct PayloadUserInput {
    user_input: UserInput,
}

#[derive(Debug, Clone, Deserialize)]
struct PayloadStatus {
    status: TurnStatus,
}

/// `index` is optional on the read side so "absent" stays distinguishable from "0": a replacement
/// record carrying no index of its own keeps the slot its first record established, instead of
/// defaulting to zero and jumping to the top of the turn.
#[derive(Debug, Clone, Deserialize)]
struct PayloadItem {
    #[serde(default)]
    index: Option<usize>,
    item: Item,
}

#[derive(Debug, Clone, Deserialize)]
struct PayloadDiff {
    #[serde(default)]
    index: Option<usize>,
    diff: FileDiff,
}

/// The agent-driven half of a turn, as folded from one payload file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnPayload {
    /// Not optional: a payload without it is incomplete, and reassembling the turn with an empty
    /// prompt would be indistinguishable from a turn where the user genuinely submitted nothing.
    /// The parser rejects such a file, so this field cannot be absent by the time anyone holds one.
    pub user_input: UserInput,
    /// The status the harness reported, message and all. Absent from a payload written before the
    /// status moved here, in which case the index's capped copy is all there is.
    pub status: Option<TurnStatus>,
    pub items: Vec<Item>,
    pub diffs: Vec<FileDiff>,
    pub diff_contents: HashMap<DiffId, CapturedDiffContent>,
    /// How many records of this file could not be read and were skipped. A count, not the reasons:
    /// each one is logged with its line and error, and this is what a reader can carry to a
    /// browser without letting an error string of unbounded length onto the wire.
    pub skipped_records: u32,
    /// The file's last readable `turn_header`, if any. A recovery input: see [`PayloadHeader`].
    pub header: Option<PayloadHeader>,
    /// The file's last readable `usage` record, if any. Only a live turn file has one. A recovery
    /// input: see [`PayloadUsage`].
    pub usage: Option<PayloadUsage>,
    /// How many lines of this file were not JSON at all, each counted in `skipped_records` too.
    /// That is what a crash mid-append leaves: tolerated damage, kept in place as evidence.
    pub torn_lines: u32,
    /// What was wrong with records that were well-formed JSON, one description each, with its
    /// line or its item: a record of a known kind whose shape could not be read (skipped, and
    /// counted in `skipped_records`), and a diff whose body is not in the file (kept, and marked
    /// unavailable). A crash cannot produce either, so `giskard-admin validate` reports these as
    /// damage where it only notes a torn line.
    pub damaged_records: Vec<String>,
    /// Whether [`UNREADABLE_PROMPT`] stands in for a prompt the file does not readably hold. Only
    /// [`parse_live_turn_payload`] can set it: [`parse_turn_payload`] fails such a file.
    pub prompt_missing: bool,
}

/// What a crashed live turn shows as its prompt when its file has no readable `user_input`
/// record. Text no user would be taken to have typed, so the turn cannot read as one submitted
/// blank; recovery writes it into the file, so the committed payload reads the same way.
pub const UNREADABLE_PROMPT: &str = "[This turn's prompt could not be read]";

/// What a payload file without a readable `user_input` record parses to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MissingPrompt {
    /// A committed payload: the turn fails, `Corrupt`.
    Fail,
    /// A live turn file: [`UNREADABLE_PROMPT`] stands in, so the items still show.
    Substitute,
}

impl HistoryHeader {
    pub fn new(thread_id: ThreadId, created_at: DateTime<Utc>) -> Self {
        Self {
            format: HISTORY_FORMAT,
            thread_id,
            created_at,
        }
    }

    /// The header line, newline included.
    pub fn line(&self) -> Result<String, PersistError> {
        line_of(&HistoryLine::HistoryHeader(self))
    }
}

impl TurnRecord {
    /// The bounded projection of a completed turn.
    pub fn from_turn(turn: &Turn) -> Self {
        let (prompt_preview, prompt_truncated) = turn
            .user_input
            .as_text()
            .map(|text| bounded_preview(text, PROMPT_PREVIEW_MAX_BYTES))
            .unwrap_or_default();
        Self {
            turn_id: turn.id,
            model: turn.model.clone(),
            mode: turn.mode,
            status: TurnStatus {
                kind: turn.status.kind,
                message: turn
                    .status
                    .message
                    .as_deref()
                    .map(|message| bounded_preview(message, STATUS_MESSAGE_MAX_BYTES).0),
            },
            usage: turn.usage,
            started_at: turn.started_at,
            completed_at: turn.completed_at,
            item_count: turn.items.len(),
            prompt_preview,
            prompt_truncated,
            attachments: turn
                .user_input
                .attachments()
                .iter()
                .map(|attachment| PersistedAttachment {
                    name: attachment.name.clone(),
                    mime_type: attachment.mime_type.clone(),
                    size: attachment.size,
                    kind: attachment.kind.clone(),
                })
                .collect(),
        }
    }

    /// The record line, newline included.
    pub fn line(&self) -> Result<String, PersistError> {
        if self.model.as_known().is_none() || self.mode.as_known().is_none() {
            line_of(&HistoryLine::TurnV3(self))
        } else {
            line_of(&HistoryLine::Turn(self))
        }
    }

    /// Reassemble the whole `Turn` this record indexes from its payload file.
    pub fn into_turn(self, payload: TurnPayload, payload_path: &Path) -> Turn {
        // Only one direction means anything is wrong. More items in the payload than the record
        // counted is an amendment: a late item appended after the commit, which writes nothing
        // here, so the count is expected to read low. Fewer means records were lost — and even
        // then, a skipped record has already been warned about with its line and error, so saying
        // it twice would only make the quieter message harder to find.
        if payload.items.len() < self.item_count && payload.skipped_records == 0 {
            // A hint, never an invariant: the payload file wins and the turn is still returned.
            // Still a warning, because by construction the two cannot disagree unless something
            // was lost.
            tracing::warn!(
                path = %payload_path.display(),
                turn_id = %self.turn_id,
                recorded = self.item_count,
                actual = payload.items.len(),
                "turn record item_count differs from its payload; using the payload"
            );
        }
        Turn {
            id: self.turn_id,
            user_input: payload.user_input,
            items: payload.items,
            model: self.model,
            mode: self.mode,
            // The payload holds what the harness reported; the record's copy is capped.
            status: payload.status.unwrap_or(self.status),
            usage: self.usage,
            diffs: payload.diffs,
            started_at: self.started_at,
            completed_at: self.completed_at,
            skipped_records: payload.skipped_records,
        }
    }
}

fn line_of<T: Serialize>(value: &T) -> Result<String, PersistError> {
    let mut line =
        serde_json::to_string(value).map_err(|e| PersistError::Serialize(e.to_string()))?;
    line.push('\n');
    Ok(line)
}

/// Serialize a turn's whole payload file, header first.
///
/// Written with temp file + fsync + rename, so the file a commit produces is complete or absent.
/// Afterwards the file is only ever *extended*, by one appended record per late item completion,
/// and a crash during such an append can leave a torn final line. The reader skips a record it
/// cannot parse and counts it rather than failing the turn, so a torn tail costs that one record.
pub fn payload_file_bytes(turn: &Turn) -> Result<Vec<u8>, PersistError> {
    payload_file_bytes_with_diffs(turn, &[])
}

pub fn payload_file_bytes_with_diffs(
    turn: &Turn,
    captured: &[CapturedDiffRecord],
) -> Result<Vec<u8>, PersistError> {
    let projected = turn_with_inline_diffs(turn, captured)?;
    let turn = &projected;
    let mut out = header_line(turn.id, None)?;
    out.push_str(&payload_user_input_line(&turn.user_input)?);
    out.push_str(&payload_status_line(&turn.status)?);
    for (index, item) in turn.items.iter().enumerate() {
        out.push_str(&payload_item_line_indexed(index, item)?);
    }
    out.push_str(&diff_lines(&turn.diffs)?);
    Ok(out.into_bytes())
}

/// The first two records of a live turn file: a `turn_header` carrying the turn's model, mode and
/// start time, and the prompt.
///
/// Written in one `write_all` and fsynced when the forwarder attaches to the turn, into a file
/// created for it and only if none exists. From then on the file is only extended, one record at a
/// time, exactly like an amended payload. A crash before the prologue is complete leaves a file
/// that is not a turn yet: readers ignore it and recovery deletes it. The header's extra fields are recovery inputs (see
/// [`PayloadHeader`]), present because a crash can leave a live file with no index record to
/// carry them.
pub fn live_turn_prologue(
    turn_id: TurnId,
    user_input: &UserInput,
    model: &TurnModel,
    mode: TurnMode,
    started_at: DateTime<Utc>,
) -> Result<Vec<u8>, PersistError> {
    let mut out = header_line(turn_id, Some((model, mode, started_at)))?;
    out.push_str(&payload_user_input_line(user_input)?);
    Ok(out.into_bytes())
}

fn header_line(
    turn_id: TurnId,
    live: Option<(&TurnModel, TurnMode, DateTime<Utc>)>,
) -> Result<String, PersistError> {
    line_of(&PayloadLine::TurnHeader {
        format: TURN_PAYLOAD_FORMAT,
        turn_id,
        model: live.map(|(model, _, _)| model),
        mode: live.map(|(_, mode, _)| mode),
        started_at: live.map(|(_, _, started_at)| started_at),
    })
}

/// One `user_input` record: the prompt. Second in every payload file, and appended by live turn
/// recovery when it has to put [`UNREADABLE_PROMPT`] where the prompt cannot be read.
pub fn payload_user_input_line(user_input: &UserInput) -> Result<String, PersistError> {
    line_of(&PayloadLine::UserInput { user_input })
}

/// One `status` record. The whole-file writer puts it third; a live turn file gets it appended
/// when the turn commits, since only then is the outcome known.
pub fn payload_status_line(status: &TurnStatus) -> Result<String, PersistError> {
    line_of(&PayloadLine::Status { status })
}

/// One `item` record at display position `index`: what the whole-file writer emits per item, and
/// what a live turn file appends per completion. A repeat completion carries the same index and
/// folds into its slot.
///
/// The item must already carry its diff bodies inline (see [`item_with_inline_diffs`]): a
/// descriptor written to disk resolves to nothing once the runtime that held its body is gone.
pub fn payload_item_line_indexed(index: usize, item: &Item) -> Result<String, PersistError> {
    line_of(&PayloadLine::Item {
        index: Some(index),
        item,
    })
}

/// One `item` record for appending to a payload file that already exists.
///
/// No `index`: the amendment refreshes an item the file already carries, and the slot its first
/// record established is the one that keeps display order right. A settled command is appended at
/// the end of the file, so folding it by file order would drop it to the bottom of the turn.
pub fn payload_item_line(item: &Item) -> Result<String, PersistError> {
    line_of(&PayloadLine::Item { index: None, item })
}

/// One `usage` record for a live turn file. `model` is the model the turn has resolved to, not the
/// one the usage event named; see [`PayloadUsage`].
pub fn payload_usage_line(
    usage: &TokenUsage,
    model: Option<&ModelRef>,
) -> Result<String, PersistError> {
    line_of(&PayloadLine::Usage { usage, model })
}

/// The `diff` records of a turn, bodies inline, as the whole-file writer emits them: what a live
/// turn file gets appended when the turn commits.
pub fn payload_diff_lines(
    turn: &Turn,
    captured: &[CapturedDiffRecord],
) -> Result<String, PersistError> {
    let contents = contents_by_id(captured);
    let mut diffs = turn.diffs.clone();
    for diff in &mut diffs {
        inline_turn_diff(diff, &contents)?;
    }
    diff_lines(&diffs)
}

fn diff_lines(diffs: &[FileDiff]) -> Result<String, PersistError> {
    let mut out = String::new();
    for (index, diff) in diffs.iter().enumerate() {
        out.push_str(&line_of(&PayloadLine::Diff { index, diff })?);
    }
    Ok(out)
}

/// Reconstruct the unchanged format-1 representation from a bounded runtime projection.
///
/// Both supported storage layouts persist full diff bodies inline. Keeping the reconstruction in
/// one place prevents the degraded flat-layout append path from accidentally persisting only the
/// descriptors that are meant for runtime and browser delivery.
pub(crate) fn turn_with_inline_diffs(
    turn: &Turn,
    captured: &[CapturedDiffRecord],
) -> Result<Turn, PersistError> {
    let mut projected = turn.clone();
    let contents = contents_by_id(captured);
    for item in &mut projected.items {
        inline_item_diffs(item, &contents)?;
    }
    for diff in &mut projected.diffs {
        inline_turn_diff(diff, &contents)?;
    }
    Ok(projected)
}

/// One item with its file-change diff bodies put back inline: the projection
/// `turn_with_inline_diffs` applies to every item at commit, for a live turn file that writes
/// each item as it completes. `captured` needs to hold only this item's records.
pub fn item_with_inline_diffs(
    item: &Item,
    captured: &[CapturedDiffRecord],
) -> Result<Item, PersistError> {
    let mut item = item.clone();
    inline_item_diffs(&mut item, &contents_by_id(captured))?;
    Ok(item)
}

fn contents_by_id(captured: &[CapturedDiffRecord]) -> HashMap<&DiffId, &CapturedDiffContent> {
    captured
        .iter()
        .map(|record| (&record.id, &record.content))
        .collect()
}

fn inline_item_diffs(
    item: &mut Item,
    contents: &HashMap<&DiffId, &CapturedDiffContent>,
) -> Result<(), PersistError> {
    if let ItemPayload::FileChange { changes, .. } = &mut item.payload {
        for change in changes {
            if let Some(descriptor) = change.captured_diff.take() {
                let Some(CapturedDiffContent::Unified { text }) = contents.get(&descriptor.id)
                else {
                    return Err(PersistError::Invalid(format!(
                        "diff descriptor {} has no unified content",
                        descriptor.id
                    )));
                };
                change.diff = Some(text.clone());
            }
        }
    }
    Ok(())
}

fn inline_turn_diff(
    diff: &mut FileDiff,
    contents: &HashMap<&DiffId, &CapturedDiffContent>,
) -> Result<(), PersistError> {
    if let Some(descriptor) = diff.captured.take() {
        let Some(CapturedDiffContent::Structured { diff: content }) = contents.get(&descriptor.id)
        else {
            return Err(PersistError::Invalid(format!(
                "diff descriptor {} has no structured content",
                descriptor.id
            )));
        };
        *diff = content.clone();
    }
    Ok(())
}

/// Derive lazy content records from a format-1 turn whose full bodies are inline.
pub(crate) fn captured_diff_contents(turn: &Turn) -> HashMap<DiffId, CapturedDiffContent> {
    let mut contents = HashMap::new();
    for item in &turn.items {
        if let ItemPayload::FileChange { changes, .. } = &item.payload {
            for change in changes {
                let Some(text) = &change.diff else {
                    continue;
                };
                let (_, record) = giskard_core::capture_unified_diff(
                    change.path.clone(),
                    change.change,
                    Some(item.id),
                    text.clone(),
                );
                contents.entry(record.id).or_insert(record.content);
            }
        }
    }
    for diff in &turn.diffs {
        if diff.captured.is_none() {
            let (_, record) = giskard_core::capture_structured_diff(diff.clone());
            contents.entry(record.id).or_insert(record.content);
        }
    }
    contents
}

/// The `kind` of a JSONL record, or `None` when the line is not a tagged object.
fn record_kind(value: &serde_json::Value) -> Option<&str> {
    value.get("kind")?.as_str()
}

/// Parse the bounded history index.
///
/// Turn records fold by turn id, **first-wins**: a repeated id is a turn that is already durable,
/// and the first durable record stays authoritative. It is also the only case that occurs — an
/// amendment appends to the turn's *payload* and writes nothing here, so a repeated id is
/// [`crate::store::PersistStore`]'s retry case, where a second attempt re-appends an identical
/// record. The same first-wins rule is what the format 1 reader applies.
pub fn parse_history_index(path: &Path, data: &str) -> Result<Vec<TurnRecord>, PersistError> {
    let lines: Vec<&str> = data.lines().filter(|l| !l.trim().is_empty()).collect();
    let last = lines.len().saturating_sub(1);
    let mut records: Vec<TurnRecord> = Vec::with_capacity(lines.len());
    let mut seen: std::collections::HashSet<TurnId> = std::collections::HashSet::new();
    let mut header_seen = false;

    for (i, line) in lines.iter().enumerate() {
        let value: serde_json::Value = match serde_json::from_str(line) {
            Ok(value) => value,
            // Turn records are strictly bounded, so the index keeps the cheap `O_APPEND` write and
            // with it the tolerance for a single torn *final* line. A bad interior line is real
            // corruption.
            Err(e) if i == last => {
                tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "skipping torn final line in history index"
                );
                continue;
            }
            Err(e) => {
                return Err(PersistError::Corrupt(format!(
                    "{}: line {}: {}",
                    path.display(),
                    i + 1,
                    e
                )));
            }
        };

        match record_kind(&value) {
            Some("history_header") => {
                let header: HistoryHeader = serde_json::from_value(value).map_err(|e| {
                    PersistError::Corrupt(format!("{}: line {}: {}", path.display(), i + 1, e))
                })?;
                // Without the index there is nothing to partially recover, so a newer layout fails
                // the whole thread rather than silently reading it as something it is not.
                if header.format > HISTORY_FORMAT {
                    return Err(PersistError::Invalid(format!(
                        "{}: history format {} is newer than this build understands ({HISTORY_FORMAT})",
                        path.display(),
                        header.format
                    )));
                }
                header_seen = true;
            }
            Some("turn" | "turn_v3") => {
                let record: TurnRecord = match serde_json::from_value(value) {
                    Ok(record) => record,
                    Err(e) if i == last => {
                        tracing::warn!(
                            path = %path.display(),
                            error = %e,
                            "skipping torn final turn record in history index"
                        );
                        continue;
                    }
                    Err(e) => {
                        return Err(PersistError::Corrupt(format!(
                            "{}: line {}: {}",
                            path.display(),
                            i + 1,
                            e
                        )));
                    }
                };
                if !seen.insert(record.turn_id) {
                    tracing::warn!(
                        path = %path.display(),
                        turn_id = %record.turn_id,
                        line = i + 1,
                        "skipping duplicate turn id in history index"
                    );
                    continue;
                }
                records.push(record);
            }
            // A future downgrade must be non-destructive, so an unrecognised record is skipped
            // rather than failing a thread this build could otherwise read.
            other => {
                tracing::warn!(
                    path = %path.display(),
                    line = i + 1,
                    kind = other.unwrap_or("<untagged>"),
                    "skipping unknown record kind in history index"
                );
            }
        }
    }

    if !header_seen && !lines.is_empty() {
        tracing::warn!(
            path = %path.display(),
            "history index has no header; reading it as the current format"
        );
    }
    Ok(records)
}

/// Fold one payload file into the agent-driven half of a turn.
///
/// A payload file holds two classes of record, and each needs its own stated rule:
///
/// - **Collections** — `item` and `diff` — fold by **identity, last-wins**: `ItemId` for an item,
///   path for a diff. `index` answers a different question, "where does it render", and is not
///   identity: keying a collection by position would let two records at one index collide while the
///   same subject at two indices survived twice.
/// - **Singletons** — `turn_header`, `user_input`, `status` — fold **last-wins, with a warning**.
///   Last-wins because a late `status` is the amendment case this format is meant to absorb; the
///   warning because nothing today writes a payload file twice, so a duplicate is a corruption
///   signal and must not vanish silently.
/// - **`usage`** folds last-wins **silently**. Only a live turn file carries it, one record per
///   usage update, so repetition is how it is written. Like the header's live-only fields it is a
///   recovery input, surfaced in [`TurnPayload::usage`] and never part of a committed turn.
///
/// The history index folds turn records *last*-wins, which answers a different question — which
/// record describes the bytes now on disk after an amendment — and does not arise inside a payload
/// file, where identity already decides.
///
/// Reading is **best-effort**. A line that is not JSON, and a record of a known kind that does not
/// deserialize, are logged with their line and error, counted in [`TurnPayload::skipped_records`],
/// and skipped; the turn loads from what remains. That is what makes an *appended* payload safe:
/// the file is extended one record at a time by a late item completion, so a crash mid-append
/// leaves a torn final line, and a whole turn's transcript is far too much to lose over the last
/// line of it. It also means damage anywhere in the file costs only the records it touched.
///
/// A record that parses is never dropped for what it says. A command item that marks its output
/// truncated without the original sizes is read as it is: the sizes are optional, and whoever
/// needs them falls back to those of the output that was kept. A diff descriptor whose body is
/// not in the file keeps its item and is marked unavailable. That one, and the records of a
/// known kind that could not be read, are listed in [`TurnPayload::damaged_records`], which is
/// how `validate` tells damage from a torn line ([`TurnPayload::torn_lines`]).
///
/// Two failures stay fatal, because nothing can be shown without them: a `turn_header` claiming a
/// format this build does not understand (`Invalid`, and the file is left alone for a later build),
/// and a missing `user_input` record (`Corrupt`). Neither can be produced by an amendment — a
/// commit writes the header and the prompt atomically, before any amendment line can exist — so
/// reaching them means the file lost its prologue.
pub fn parse_turn_payload(path: &Path, data: &str) -> Result<TurnPayload, PersistError> {
    parse_payload(path, data, MissingPrompt::Fail)
}

/// [`parse_turn_payload`] for a live turn file, which is read to show whatever a crash left.
///
/// The one difference: a file with no readable `user_input` record still parses, with
/// [`UNREADABLE_PROMPT`] as its prompt and [`TurnPayload::prompt_missing`] set. A committed
/// payload fails there because its turn has an index record to say so against; a crashed turn
/// has nothing else, and its items are worth more than the rule. A newer format still fails.
pub fn parse_live_turn_payload(path: &Path, data: &str) -> Result<TurnPayload, PersistError> {
    parse_payload(path, data, MissingPrompt::Substitute)
}

fn parse_payload(
    path: &Path,
    data: &str,
    missing_prompt: MissingPrompt,
) -> Result<TurnPayload, PersistError> {
    let mut skipped_records: u32 = 0;
    let mut user_input = None;
    let mut status = None;
    // Insertion order is preserved so a replacement that carries no index of its own keeps the slot
    // its first record established — "a late item that replaces one already present keeps its
    // original index", read from the other side.
    let mut items: Vec<(usize, Item)> = Vec::new();
    let mut item_slots: HashMap<ItemId, usize> = HashMap::new();
    let mut diffs: Vec<(usize, FileDiff)> = Vec::new();
    let mut diff_slots: HashMap<PathBuf, usize> = HashMap::new();
    let mut header: Option<PayloadHeader> = None;
    let mut usage: Option<PayloadUsage> = None;
    let mut diff_contents = HashMap::new();
    let mut torn_lines: u32 = 0;
    let mut damaged_records: Vec<String> = Vec::new();

    /// Deserialize one record of a known kind, or skip it: a record whose shape this build cannot
    /// read costs that record, never the turn.
    macro_rules! record_or_skip {
        ($ty:ty, $value:expr, $kind:expr, $line:expr) => {
            match serde_json::from_value::<$ty>($value) {
                Ok(record) => record,
                Err(e) => {
                    tracing::warn!(
                        path = %path.display(),
                        line = $line,
                        kind = $kind,
                        error = %e,
                        "skipping unreadable record in turn payload"
                    );
                    skipped_records += 1;
                    damaged_records.push(format!("line {}: unreadable {} record: {e}", $line, $kind));
                    continue;
                }
            }
        };
    }

    /// Replace a singleton record, warning if one was already there.
    macro_rules! set_singleton {
        ($slot:ident, $value:expr, $line:expr) => {{
            if $slot.is_some() {
                tracing::warn!(
                    path = %path.display(),
                    line = $line,
                    record = stringify!($slot),
                    "duplicate singleton record in turn payload; the last one wins"
                );
            }
            $slot = Some($value);
        }};
    }

    for (i, line) in data.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value = match serde_json::from_str(line) {
            Ok(value) => value,
            Err(e) => {
                tracing::warn!(
                    path = %path.display(),
                    line = i + 1,
                    error = %e,
                    "skipping unreadable record in turn payload"
                );
                skipped_records += 1;
                torn_lines += 1;
                continue;
            }
        };

        match record_kind(&value) {
            Some("turn_header") => {
                let record: PayloadTurnHeader =
                    record_or_skip!(PayloadTurnHeader, value, "turn_header", i + 1);
                // A payload newer than this build understands fails **that one turn**; the index
                // and every other turn stay readable. That containment is the point of per-file
                // headers.
                if header.is_some() {
                    tracing::warn!(
                        path = %path.display(),
                        line = i + 1,
                        record = "turn_header",
                        "duplicate singleton record in turn payload; the last one wins"
                    );
                }
                if record.format > TURN_PAYLOAD_FORMAT {
                    return Err(PersistError::Invalid(format!(
                        "{}: turn payload format {} is newer than this build understands ({TURN_PAYLOAD_FORMAT})",
                        path.display(),
                        record.format
                    )));
                }
                /// Parse one optional header field, or drop it with a warning.
                fn lenient<T: serde::de::DeserializeOwned>(
                    path: &Path,
                    line: usize,
                    field: &'static str,
                    value: Option<serde_json::Value>,
                ) -> Option<T> {
                    match serde_json::from_value(value?) {
                        Ok(parsed) => Some(parsed),
                        Err(e) => {
                            tracing::warn!(
                                path = %path.display(),
                                line,
                                field,
                                error = %e,
                                "ignoring unreadable turn_header field"
                            );
                            None
                        }
                    }
                }
                header = Some(PayloadHeader {
                    turn_id: record.turn_id,
                    model: lenient(path, i + 1, "model", record.model),
                    mode: lenient(path, i + 1, "mode", record.mode),
                    started_at: lenient(path, i + 1, "started_at", record.started_at),
                });
            }
            Some("user_input") => {
                let record: PayloadUserInput =
                    record_or_skip!(PayloadUserInput, value, "user_input", i + 1);
                set_singleton!(user_input, record.user_input, i + 1);
            }
            Some("status") => {
                let record: PayloadStatus = record_or_skip!(PayloadStatus, value, "status", i + 1);
                set_singleton!(status, record.status, i + 1);
            }
            // Last-wins like the singletons, but silently: a live turn file appends one per usage
            // update, so a repeat is the normal case rather than a corruption signal.
            Some("usage") => {
                let record: PayloadUsage = record_or_skip!(PayloadUsage, value, "usage", i + 1);
                usage = Some(record);
            }
            Some("item") => {
                let record: PayloadItem = record_or_skip!(PayloadItem, value, "item", i + 1);
                match item_slots.get(&record.item.id) {
                    Some(&slot) => {
                        if let Some(index) = record.index {
                            items[slot].0 = index;
                        }
                        items[slot].1 = record.item;
                    }
                    None => {
                        let index = record.index.unwrap_or(items.len());
                        item_slots.insert(record.item.id, items.len());
                        items.push((index, record.item));
                    }
                }
            }
            Some("diff") => {
                let record: PayloadDiff = record_or_skip!(PayloadDiff, value, "diff", i + 1);
                // Keyed by path, the only identity a `FileDiff` has. The same reasoning as items:
                // `index` is where it renders, not which diff it is.
                match diff_slots.get(&record.diff.path) {
                    Some(&slot) => {
                        if let Some(index) = record.index {
                            diffs[slot].0 = index;
                        }
                        diffs[slot].1 = record.diff;
                    }
                    None => {
                        let index = record.index.unwrap_or(diffs.len());
                        diff_slots.insert(record.diff.path.clone(), diffs.len());
                        diffs.push((index, record.diff));
                    }
                }
            }
            other => {
                tracing::warn!(
                    path = %path.display(),
                    line = i + 1,
                    kind = other.unwrap_or("<untagged>"),
                    "skipping unknown record kind in turn payload"
                );
            }
        }
    }

    if header.is_none() {
        tracing::warn!(
            path = %path.display(),
            "turn payload has no header; reading it as the current format"
        );
    }

    items.sort_by_key(|(index, _)| *index);
    // After folding by item id the indices must be contiguous from 0. A gap means a record was
    // lost, and saying so beats silently rendering a shorter turn.
    for (position, (index, _)) in items.iter().enumerate() {
        if *index != position {
            tracing::warn!(
                path = %path.display(),
                expected = position,
                found = *index,
                "gap in turn payload item indices; a record appears to be missing"
            );
            break;
        }
    }

    diffs.sort_by_key(|(index, _)| *index);

    // A file missing its prompt is still incomplete, and failing the turn keeps it in the same
    // class as a payload that never landed: substituting an empty prompt would manufacture a turn
    // that reads as one the user submitted blank. `Corrupt`, so the caller quarantines it: a
    // commit writes the prompt before anything can be appended, so a file that reaches here has
    // lost records it was written with, and the bytes are worth keeping aside for inspection.
    //
    // A live turn file is the exception: it is read to show what a crash left, and nothing else
    // on disk describes its turn, so a labelled stand-in keeps its items visible.
    let prompt_missing = user_input.is_none();
    let user_input = match (user_input, missing_prompt) {
        (Some(user_input), _) => user_input,
        (None, MissingPrompt::Substitute) => {
            tracing::warn!(
                path = %path.display(),
                "live turn file has no readable user_input record; showing a placeholder prompt"
            );
            UserInput::text(UNREADABLE_PROMPT)
        }
        (None, MissingPrompt::Fail) => {
            return Err(PersistError::Corrupt(format!(
                "{}: turn payload has no user_input record",
                path.display()
            )));
        }
    };

    for (_, item) in &mut items {
        if crate::command_output::missing_command_output_sizes(&item.payload) {
            tracing::warn!(
                path = %path.display(),
                item_id = %item.id,
                "truncated command output has no original size; using the size of what was kept"
            );
        }
        let (ignored_bytes, ignored_lines) =
            crate::command_output::ignored_command_output_metadata(&item.payload);
        if ignored_bytes {
            tracing::warn!(
                path = %path.display(),
                item_id = %item.id,
                field = "output_original_bytes",
                "ignoring command-output metadata field because output is not truncated"
            );
        }
        if ignored_lines {
            tracing::warn!(
                path = %path.display(),
                item_id = %item.id,
                field = "output_original_lines",
                "ignoring command-output metadata field because output is not truncated"
            );
        }
        if let ItemPayload::FileChange { changes, .. } = &mut item.payload {
            for change in changes {
                let Some(text) = change.diff.take() else {
                    continue;
                };
                let (descriptor, record) = giskard_core::capture_unified_diff(
                    change.path.clone(),
                    change.change,
                    Some(item.id),
                    text,
                );
                change.captured_diff = Some(descriptor);
                diff_contents.entry(record.id).or_insert(record.content);
            }
        }
    }
    for (_, diff) in &mut diffs {
        if diff.captured.is_none() {
            let (projected, record) = giskard_core::capture_structured_diff(diff.clone());
            *diff = projected;
            diff_contents.entry(record.id).or_insert(record.content);
        }
    }

    // A descriptor that claims a body the file does not hold. The item or diff is kept and its
    // descriptor says what is true, that the body is unavailable, so the change still shows and
    // the browser says the diff cannot be opened. Nothing was skipped, so nothing is counted.
    let mut without_body = |descriptor: &mut giskard_core::CapturedDiffDescriptor,
                            owner: String| {
        if descriptor.available && !diff_contents.contains_key(&descriptor.id) {
            tracing::warn!(
                path = %path.display(),
                diff_id = %descriptor.id,
                owner,
                "diff descriptor has no content record; marking the diff unavailable"
            );
            descriptor.available = false;
            damaged_records.push(format!(
                "{owner}: diff descriptor {} has no content record",
                descriptor.id
            ));
        }
    };
    for (_, item) in &mut items {
        if let ItemPayload::FileChange { changes, .. } = &mut item.payload {
            for descriptor in changes
                .iter_mut()
                .filter_map(|change| change.captured_diff.as_mut())
            {
                without_body(descriptor, format!("item {}", item.id));
            }
        }
    }
    for (_, diff) in &mut diffs {
        let owner = format!("turn diff {}", diff.path.display());
        if let Some(descriptor) = diff.captured.as_mut() {
            without_body(descriptor, owner);
        }
    }

    Ok(TurnPayload {
        user_input,
        status,
        items: items.into_iter().map(|(_, item)| item).collect(),
        diffs: diffs.into_iter().map(|(_, diff)| diff).collect(),
        diff_contents,
        skipped_records,
        header,
        usage,
        torn_lines,
        damaged_records,
        prompt_missing,
    })
}

/// Read one turn's payload file.
///
/// `Ok(None)` means the file is absent — a turn record whose payload never landed, or was removed.
/// A file that will not parse is quarantined to `<path>.corrupt-<ts>` exactly as unreadable JSON is
/// elsewhere, which leaves the bad bytes on disk for inspection and fails that one turn.
pub async fn read_turn_payload(path: &Path) -> Result<Option<TurnPayload>, PersistError> {
    let data = match fs::read_to_string(path).await {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(PersistError::Io(e.to_string())),
    };

    match parse_turn_payload(path, &data) {
        Ok(payload) => Ok(Some(payload)),
        // A newer format is not damage: leave the file alone so a later build can read it.
        Err(e @ PersistError::Invalid(_)) => Err(e),
        Err(e) => {
            tracing::warn!(path = %path.display(), error = %e, "corrupt turn payload, quarantining");
            let ts = chrono::Utc::now().format("%Y%m%dT%H%M%S");
            let corrupt_path = PathBuf::from(format!("{}.corrupt-{ts}", path.display()));
            if let Err(rename_error) = fs::rename(path, &corrupt_path).await {
                tracing::warn!(
                    path = %path.display(),
                    quarantine_path = %corrupt_path.display(),
                    error = %rename_error,
                    "failed to quarantine corrupt turn payload"
                );
            }
            Err(e)
        }
    }
}

// ---- live.jsonl ----

/// The model a live turn file says its turn ran on: the last `usage` record's model, else the
/// header's, else `Unknown`.
///
/// The last `usage` record wins because each one carries the model the forwarder had resolved by
/// then, after its adoption rules ran. An external turn legitimately replaces the model it was
/// attached with, so the header's model is only the starting guess.
pub fn effective_model(payload: &TurnPayload) -> TurnModel {
    if let Some(model) = payload.usage.as_ref().and_then(|usage| usage.model.clone()) {
        return TurnModel::Known(model);
    }
    payload
        .header
        .as_ref()
        .and_then(|header| header.model.clone())
        .unwrap_or(TurnModel::Unknown)
}

/// The `Interrupted` turn a live turn file holds when no running writer owns it: a turn the
/// process died inside.
///
/// One pure function serves both the read view, which shows the turn before anything is written,
/// and recovery, which commits it. Committing therefore changes nothing a client has already seen.
/// It never reads the clock, so neither does the turn's timeline:
///
/// - `started_at` comes from the header, which every live file is born with.
/// - `completed_at` is the latest `created_at` among the items, never earlier than `started_at`.
///   The harness adapters stamp `created_at` when they build the completed item, so this is close
///   to the last completion the file recorded. The wall clock at recovery would instead make a
///   thread that died days ago look recent.
///
/// Usage is the last `usage` record's, else zero; the model is [`effective_model`]. A file with no
/// readable header cannot name its turn and is `Corrupt`: nothing can address a turn without an
/// id, so this is the one damage that cannot be shown around. A header without a readable
/// `started_at` is `Invalid`: nothing in the payload says when the turn started, and this function
/// reads no file. The store fills such a header from the file's birth time before calling.
pub fn turn_from_live_file(payload: TurnPayload, path: &Path) -> Result<Turn, PersistError> {
    let Some(header) = payload.header.clone() else {
        return Err(PersistError::Corrupt(format!(
            "{}: live turn file has no turn_header record",
            path.display()
        )));
    };
    let Some(started_at) = header.started_at else {
        return Err(PersistError::Invalid(format!(
            "{}: live turn file's header has no readable started_at",
            path.display()
        )));
    };
    let model = effective_model(&payload);
    let completed_at = payload
        .items
        .iter()
        .map(|item| item.created_at)
        .max()
        .map_or(started_at, |latest| latest.max(started_at));
    let recovered = payload.items.len();
    Ok(Turn {
        id: header.turn_id,
        user_input: payload.user_input,
        items: payload.items,
        model,
        mode: header.mode.unwrap_or(TurnMode::Unknown),
        status: TurnStatus {
            kind: TurnStatusKind::Interrupted,
            message: Some(format!(
                "Giskard stopped before this turn completed; {recovered} {} recovered",
                if recovered == 1 { "item" } else { "items" }
            )),
        },
        usage: payload.usage.map(|usage| usage.usage).unwrap_or_default(),
        diffs: payload.diffs,
        started_at,
        completed_at: Some(completed_at),
        skipped_records: payload.skipped_records,
    })
}

#[cfg(test)]
mod lazy_diff_tests {
    use super::*;
    use giskard_core::item::FileChangeEntry;
    use giskard_core::{
        FileChangeKind, Item, ItemId, ItemPayload, Mode, ModelRef, TokenUsage, TurnId, TurnStatus,
        TurnStatusKind, UserInput,
    };

    #[test]
    fn unknown_turn_metadata_uses_the_skippable_v3_record_kind() {
        let now = Utc::now();
        let record = TurnRecord {
            turn_id: TurnId::new(),
            model: TurnModel::Unknown,
            mode: TurnMode::Unknown,
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::new(1, 2),
            started_at: now,
            completed_at: Some(now),
            item_count: 0,
            prompt_preview: String::new(),
            prompt_truncated: false,
            attachments: Vec::new(),
        };
        let value: serde_json::Value = serde_json::from_str(record.line().unwrap().trim()).unwrap();
        assert_eq!(value["kind"], "turn_v3");
        assert_eq!(value["model"], "unknown");
        assert_eq!(value["mode"], "unknown");

        let mut known = record;
        known.model = TurnModel::Known(ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: None,
        });
        known.mode = TurnMode::Known(Mode::Build);
        let value: serde_json::Value = serde_json::from_str(known.line().unwrap().trim()).unwrap();
        assert_eq!(value["kind"], "turn");
    }

    /// A command item that says its output was truncated without both original sizes is read as
    /// it is: the sizes are optional. It used to fail the whole turn.
    #[test]
    fn payload_load_accepts_a_command_item_without_its_original_sizes() {
        let now = chrono::Utc::now();
        let turn = Turn {
            id: TurnId::new(),
            user_input: UserInput::text("show output"),
            items: vec![Item {
                id: ItemId::new(),
                harness_item_id: "malformed-command".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "printf output".into(),
                    cwd: ".".into(),
                    output:
                        "first\nsecond\n[… 20 bytes omitted from durable command output …]\nlast\n"
                            .into(),
                    output_truncated: true,
                    output_original_bytes: Some(1),
                    output_original_lines: None,
                    exit_code: Some(0),
                    status: Some("completed".into()),
                    process_id: None,
                    duration_ms: Some(1),
                },
                created_at: now,
            }],
            model: TurnModel::Known(ModelRef {
                provider: "test".into(),
                model: "test".into(),
                reasoning_effort: None,
            }),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::default(),
            diffs: Vec::new(),
            started_at: now,
            completed_at: Some(now),
            skipped_records: 0,
        };

        let serialized = String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap();
        let payload = parse_turn_payload(Path::new("turn.jsonl"), &serialized).unwrap();
        assert_eq!(payload.user_input, UserInput::text("show output"));
        assert_eq!(payload.items, turn.items, "exactly as written");
        assert_eq!(payload.skipped_records, 0);
        assert!(payload.damaged_records.is_empty());
    }

    #[test]
    fn legacy_diff_id_is_deterministic_and_content_sensitive() {
        let unified = |text: &str| CapturedDiffContent::Unified { text: text.into() };
        let path = Path::new("src/main.rs");
        assert_eq!(
            giskard_core::captured_diff_id(path, FileChangeKind::Modified, &unified("same")),
            giskard_core::captured_diff_id(path, FileChangeKind::Modified, &unified("same"))
        );
        assert_ne!(
            giskard_core::captured_diff_id(path, FileChangeKind::Modified, &unified("same")),
            giskard_core::captured_diff_id(path, FileChangeKind::Modified, &unified("changed"))
        );
        assert_ne!(
            giskard_core::captured_diff_id(path, FileChangeKind::Modified, &unified("same")),
            giskard_core::captured_diff_id(
                Path::new("src/other.rs"),
                FileChangeKind::Modified,
                &unified("same")
            )
        );

        let diff = FileDiff {
            path: "src/main.rs".into(),
            change: FileChangeKind::Modified,
            old_text: Some("old".into()),
            new_text: Some("new".into()),
            hunks: Vec::new(),
            binary: false,
            captured: None,
        };
        let structured = |diff: FileDiff| CapturedDiffContent::Structured { diff };
        assert_eq!(
            giskard_core::captured_diff_id(&diff.path, diff.change, &structured(diff.clone())),
            giskard_core::captured_diff_id(&diff.path, diff.change, &structured(diff.clone()))
        );
        let mut changed = diff.clone();
        changed.new_text = Some("newer".into());
        assert_ne!(
            giskard_core::captured_diff_id(&diff.path, diff.change, &structured(diff.clone())),
            giskard_core::captured_diff_id(
                &changed.path,
                changed.change,
                &structured(changed.clone())
            )
        );
    }

    #[test]
    fn empty_inline_diff_roundtrips_through_format_one_payload() {
        let item_id = ItemId::new();
        let (descriptor, record) = giskard_core::capture_unified_diff(
            "src/empty.rs".into(),
            FileChangeKind::Modified,
            Some(item_id),
            String::new(),
        );
        let now = chrono::Utc::now();
        let turn = Turn {
            id: TurnId::new(),
            user_input: UserInput::text("empty diff"),
            items: vec![Item {
                id: item_id,
                harness_item_id: "empty-diff-item".into(),
                payload: ItemPayload::FileChange {
                    path: "src/empty.rs".into(),
                    change: FileChangeKind::Modified,
                    changes: vec![FileChangeEntry {
                        path: "src/empty.rs".into(),
                        change: FileChangeKind::Modified,
                        diff: None,
                        captured_diff: Some(descriptor.clone()),
                    }],
                    status: None,
                },
                created_at: now,
            }],
            model: TurnModel::Known(ModelRef {
                provider: "test".into(),
                model: "test".into(),
                reasoning_effort: None,
            }),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::default(),
            diffs: Vec::new(),
            started_at: now,
            completed_at: Some(now),
            skipped_records: 0,
        };

        let bytes = payload_file_bytes_with_diffs(&turn, &[record]).unwrap();
        let serialized = String::from_utf8(bytes).unwrap();
        assert!(serialized.contains(r#""diff":"""#));
        let payload = parse_turn_payload(Path::new("turn.jsonl"), &serialized).unwrap();
        let change = match &payload.items[0].payload {
            ItemPayload::FileChange { changes, .. } => &changes[0],
            _ => panic!("expected file-change payload"),
        };
        assert_eq!(change.captured_diff.as_ref().unwrap().id, descriptor.id);
        assert!(matches!(
            payload.diff_contents.get(&descriptor.id),
            Some(CapturedDiffContent::Unified { text }) if text.is_empty()
        ));
    }
}

#[cfg(test)]
mod amendment_tests {
    use super::*;
    use giskard_core::ids::ItemId;
    use giskard_core::{
        Item, ItemPayload, Mode, ModelRef, TokenUsage, TurnStatus, TurnStatusKind, UserInput,
    };

    fn command_item(id: ItemId, status: &str) -> Item {
        Item {
            id,
            harness_item_id: format!("harness-{id}"),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: "cargo test".into(),
                cwd: "/tmp/project".into(),
                output: if status == "completed" {
                    "all passed".into()
                } else {
                    String::new()
                },
                output_truncated: false,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: (status == "completed").then_some(0),
                status: Some(status.into()),
                process_id: Some("pid-1".into()),
                duration_ms: None,
            },
            created_at: Utc::now(),
        }
    }

    fn turn_with(items: Vec<Item>) -> Turn {
        let now = Utc::now();
        Turn {
            id: TurnId::new(),
            user_input: UserInput::text("run it"),
            items,
            model: TurnModel::Known(ModelRef {
                provider: "test".into(),
                model: "test".into(),
                reasoning_effort: None,
            }),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::new(1, 1),
            diffs: Vec::new(),
            started_at: now,
            completed_at: Some(now),
            skipped_records: 0,
        }
    }

    /// The whole-file writer still emits an explicit index, so an amendment is the only line in a
    /// payload that carries none.
    #[test]
    fn the_whole_file_writer_still_carries_an_explicit_index() {
        let turn = turn_with(vec![command_item(ItemId::new(), "running")]);
        let bytes = payload_file_bytes(&turn).unwrap();
        let serialized = String::from_utf8(bytes).unwrap();
        let item_line = serialized
            .lines()
            .find(|line| line.contains(r#""kind":"item""#))
            .expect("an item line");
        let value: serde_json::Value = serde_json::from_str(item_line).unwrap();
        assert_eq!(value["index"], 0);

        let amendment: serde_json::Value =
            serde_json::from_str(payload_item_line(&turn.items[0]).unwrap().trim()).unwrap();
        assert_eq!(amendment["kind"], "item");
        assert!(amendment.get("index").is_none());
    }

    /// An `item` record appended after the file committed replaces the item in the slot its first
    /// record established, rather than moving to the bottom of the turn.
    #[test]
    fn an_appended_item_record_folds_into_its_original_slot() {
        let first = ItemId::new();
        let second = ItemId::new();
        let turn = turn_with(vec![
            command_item(first, "running"),
            command_item(second, "completed"),
        ]);
        let mut serialized = String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap();
        serialized.push_str(&payload_item_line(&command_item(first, "completed")).unwrap());

        let payload = parse_turn_payload(Path::new("turn.jsonl"), &serialized).unwrap();
        assert_eq!(payload.items.len(), 2);
        assert_eq!(
            payload.items[0].id, first,
            "the amended item keeps its slot"
        );
        assert_eq!(payload.items[1].id, second);
        assert!(matches!(
            &payload.items[0].payload,
            ItemPayload::CommandExecution { status, exit_code, output, .. }
                if status.as_deref() == Some("completed")
                    && *exit_code == Some(0)
                    && output == "all passed"
        ));
    }

    /// A payload whose last line was torn by a crash mid-append loses that record and nothing else.
    #[test]
    fn a_torn_final_line_costs_one_record_not_the_turn() {
        let first = ItemId::new();
        let second = ItemId::new();
        let turn = turn_with(vec![
            command_item(first, "completed"),
            command_item(second, "completed"),
        ]);
        let whole = String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap();
        let torn = &whole[..whole.len() - 20];

        let payload = parse_turn_payload(Path::new("turn.jsonl"), torn).unwrap();
        assert_eq!(payload.skipped_records, 1);
        assert_eq!(payload.items.len(), 1, "the readable records still load");
        assert_eq!(payload.items[0].id, first);
        assert_eq!(payload.user_input, turn.user_input);
    }

    /// Damage in the middle of the file costs the records it touched, not the ones after it.
    #[test]
    fn a_bad_interior_record_is_skipped_and_counted() {
        let first = ItemId::new();
        let second = ItemId::new();
        let turn = turn_with(vec![
            command_item(first, "completed"),
            command_item(second, "completed"),
        ]);
        let whole = String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap();
        let mut lines: Vec<String> = whole.lines().map(str::to_owned).collect();

        // Not JSON at all, and an `item` record whose shape this build cannot read: both are
        // skipped, and the records after them still load.
        lines.insert(2, "{ not json at all".into());
        lines.insert(3, r#"{"kind":"item","item":{"id":"nonsense"}}"#.into());
        let damaged: String = lines.iter().map(|line| format!("{line}\n")).collect();

        let payload = parse_turn_payload(Path::new("turn.jsonl"), &damaged).unwrap();
        assert_eq!(payload.skipped_records, 2);
        assert_eq!(
            payload.items.iter().map(|item| item.id).collect::<Vec<_>>(),
            vec![first, second]
        );
    }

    /// The amend path's own shape: a torn tail, then an appended amendment preceded by a newline.
    /// The tail is skipped, the amendment is read, and the two never merge into one line.
    #[test]
    fn an_amendment_after_a_torn_tail_is_read_and_the_tail_is_counted() {
        let running = ItemId::new();
        let turn = turn_with(vec![command_item(running, "running")]);
        let whole = String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap();
        let mut damaged = whole[..whole.len() - 20].to_string();
        assert!(!damaged.ends_with('\n'), "the tail is torn");

        damaged.push('\n');
        damaged.push_str(&payload_item_line(&command_item(running, "completed")).unwrap());

        let payload = parse_turn_payload(Path::new("turn.jsonl"), &damaged).unwrap();
        assert_eq!(payload.skipped_records, 1);
        assert_eq!(payload.items.len(), 1);
        assert!(matches!(
            &payload.items[0].payload,
            ItemPayload::CommandExecution { status, .. } if status.as_deref() == Some("completed")
        ));
    }

    /// The prompt is the one record nothing can be shown without.
    #[test]
    fn a_payload_with_no_user_input_is_still_corrupt() {
        let turn = turn_with(vec![]);
        let whole = String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap();
        let stripped: String = whole
            .lines()
            .filter(|line| !line.contains(r#""kind":"user_input""#))
            .map(|line| format!("{line}\n"))
            .collect();

        assert!(matches!(
            parse_turn_payload(Path::new("turn.jsonl"), &stripped),
            Err(PersistError::Corrupt(_))
        ));
    }
}

#[cfg(test)]
mod live_turn_tests {
    use super::*;
    use giskard_core::item::FileChangeEntry;
    use giskard_core::item::FileChangeKind;
    use giskard_core::turn::Mode;
    use tracing_test::traced_test;

    fn at(rfc3339: &str) -> DateTime<Utc> {
        rfc3339.parse().unwrap()
    }

    fn model(name: &str) -> ModelRef {
        ModelRef {
            provider: "openai".into(),
            model: name.into(),
            reasoning_effort: None,
        }
    }

    fn message(id: ItemId, text: &str, created_at: DateTime<Utc>) -> Item {
        Item {
            id,
            harness_item_id: format!("harness-{id}"),
            payload: ItemPayload::AgentMessage { text: text.into() },
            created_at,
        }
    }

    fn command(id: ItemId, status: &str, created_at: DateTime<Utc>) -> Item {
        let completed = status == "completed";
        Item {
            id,
            harness_item_id: format!("harness-{id}"),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: "cargo test".into(),
                cwd: "/tmp/project".into(),
                output: if completed {
                    "all passed".into()
                } else {
                    String::new()
                },
                output_truncated: false,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: completed.then_some(0),
                status: Some(status.into()),
                process_id: None,
                duration_ms: completed.then_some(5),
            },
            created_at,
        }
    }

    /// A file change as the forwarder holds it: the body already moved into runtime storage, the
    /// item carrying only its descriptor.
    fn captured_file_change(id: ItemId, created_at: DateTime<Utc>) -> (Item, CapturedDiffRecord) {
        let (descriptor, record) = giskard_core::capture_unified_diff(
            "src/lib.rs".into(),
            FileChangeKind::Modified,
            Some(id),
            "@@ -1 +1 @@\n-old\n+new\n".into(),
        );
        let item = Item {
            id,
            harness_item_id: format!("harness-{id}"),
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

    fn parse(data: &str) -> TurnPayload {
        parse_turn_payload(Path::new("live.jsonl"), data).unwrap()
    }

    /// The whole-file writer was rebuilt over the shared line helpers; its bytes must not move. The
    /// literal was captured from the writer before that change.
    #[test]
    fn the_whole_file_writer_is_byte_identical_to_before() {
        let started = at("2026-10-19T09:14:02Z");
        let turn = Turn {
            id: "01KAAAAAAAAAAAAAAAAAAAAAAA".parse().unwrap(),
            user_input: UserInput::text("run it"),
            items: vec![Item {
                id: "01KBBBBBBBBBBBBBBBBBBBBBBB".parse().unwrap(),
                harness_item_id: "harness-1".into(),
                payload: ItemPayload::AgentMessage {
                    text: "done".into(),
                },
                created_at: started,
            }],
            model: TurnModel::Known(model("gpt-5.5")),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: Some("ok".into()),
            },
            usage: TokenUsage::new(1, 2),
            diffs: vec![FileDiff {
                path: "".into(),
                change: FileChangeKind::Modified,
                old_text: None,
                new_text: Some("@@ -1 +1 @@\n-a\n+b\n".into()),
                hunks: vec![],
                binary: false,
                captured: None,
            }],
            started_at: started,
            completed_at: Some(started),
            skipped_records: 0,
        };
        let expected = concat!(
            r#"{"kind":"turn_header","format":1,"turn_id":"01KAAAAAAAAAAAAAAAAAAAAAAA"}"#,
            "\n",
            r#"{"kind":"user_input","user_input":{"type":"text","text":"run it"}}"#,
            "\n",
            r#"{"kind":"status","status":{"kind":"completed","message":"ok"}}"#,
            "\n",
            r#"{"kind":"item","index":0,"item":{"id":"01KBBBBBBBBBBBBBBBBBBBBBBB","harness_item_id":"harness-1","payload":{"kind":"agent_message","text":"done"},"created_at":"2026-10-19T09:14:02Z"}}"#,
            "\n",
            r#"{"kind":"diff","index":0,"diff":{"path":"","change":"modified","new_text":"@@ -1 +1 @@\n-a\n+b\n","hunks":[],"binary":false}}"#,
            "\n",
        );
        assert_eq!(
            String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap(),
            expected
        );
    }

    /// A payload written before input ids existed (spec 1.110) has none on its prompt or on its
    /// user message: it reads as written, with both ids `None` (IN1).
    #[test]
    fn a_payload_from_before_input_ids_reads_with_none() {
        let data = concat!(
            r#"{"kind":"turn_header","format":1,"turn_id":"01KAAAAAAAAAAAAAAAAAAAAAAA"}"#,
            "\n",
            r#"{"kind":"user_input","user_input":{"type":"text","text":"run it"}}"#,
            "\n",
            r#"{"kind":"status","status":{"kind":"completed","message":"ok"}}"#,
            "\n",
            r#"{"kind":"item","index":0,"item":{"id":"01KBBBBBBBBBBBBBBBBBBBBBBB","harness_item_id":"user-1","payload":{"kind":"user_message","text":"run it"},"created_at":"2026-10-19T09:14:02Z"}}"#,
            "\n",
        );
        let payload = parse_turn_payload(Path::new("turn.jsonl"), data).unwrap();
        assert_eq!(payload.user_input.as_text(), Some("run it"));
        assert_eq!(payload.user_input.input_id(), None);
        let [item] = payload.items.as_slice() else {
            panic!("expected the one item, got {:?}", payload.items);
        };
        assert_eq!(
            item.payload,
            ItemPayload::UserMessage {
                text: "run it".into(),
                input_id: None,
                failure: None,
            }
        );
    }

    /// The property the milestone rests on: a live turn file built one record at a time and
    /// finished with its status and diffs reads back as the same payload the whole-file writer
    /// produces for the turn, so no reader needs to know which path wrote a file. Only the
    /// recovery inputs differ, and only the live file has them.
    #[test]
    fn a_live_file_folds_to_the_payload_the_whole_writer_produces() {
        let started = at("2026-10-19T09:14:02Z");
        let running = ItemId::new();
        let changed = ItemId::new();
        let replied = ItemId::new();
        let (file_change, file_change_body) =
            captured_file_change(changed, at("2026-10-19T09:15:00Z"));
        let (turn_diff, turn_diff_body) = giskard_core::capture_structured_diff(FileDiff {
            path: PathBuf::new(),
            change: FileChangeKind::Modified,
            old_text: None,
            new_text: Some("@@ -1 +1 @@\n-old\n+new\n".into()),
            hunks: vec![],
            binary: false,
            captured: None,
        });
        let turn = Turn {
            id: TurnId::new(),
            user_input: UserInput::text("fix the bug"),
            items: vec![
                command(running, "completed", at("2026-10-19T09:14:10Z")),
                file_change.clone(),
                message(replied, "fixed", at("2026-10-19T09:16:00Z")),
            ],
            model: TurnModel::Known(model("gpt-5.5")),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::new(30, 3),
            diffs: vec![turn_diff],
            started_at: started,
            completed_at: Some(at("2026-10-19T09:16:05Z")),
            skipped_records: 0,
        };
        let captured = vec![file_change_body.clone(), turn_diff_body];

        let mut live = String::from_utf8(
            live_turn_prologue(turn.id, &turn.user_input, &turn.model, turn.mode, started).unwrap(),
        )
        .unwrap();
        live.push_str(
            &payload_item_line_indexed(0, &command(running, "running", at("2026-10-19T09:14:10Z")))
                .unwrap(),
        );
        live.push_str(
            &payload_usage_line(&TokenUsage::new(10, 1), Some(&model("gpt-5.5"))).unwrap(),
        );
        live.push_str(
            &payload_item_line_indexed(
                1,
                &item_with_inline_diffs(&file_change, &[file_change_body]).unwrap(),
            )
            .unwrap(),
        );
        // The running command settles: a repeat completion at its original index.
        live.push_str(&payload_item_line_indexed(0, &turn.items[0]).unwrap());
        live.push_str(&payload_item_line_indexed(2, &turn.items[2]).unwrap());
        live.push_str(
            &payload_usage_line(&TokenUsage::new(30, 3), Some(&model("gpt-5.5"))).unwrap(),
        );
        live.push_str(&payload_status_line(&turn.status).unwrap());
        live.push_str(&payload_diff_lines(&turn, &captured).unwrap());

        let whole = parse(
            &String::from_utf8(payload_file_bytes_with_diffs(&turn, &captured).unwrap()).unwrap(),
        );
        let mut from_live = parse(&live);
        assert_eq!(
            from_live.usage,
            Some(PayloadUsage {
                usage: TokenUsage::new(30, 3),
                model: Some(model("gpt-5.5")),
            })
        );
        assert_eq!(
            from_live.header.as_ref().and_then(|h| h.started_at),
            Some(started)
        );
        from_live.header = whole.header.clone();
        from_live.usage = None;
        assert_eq!(from_live, whole);

        // The file change's body travelled with the item: the descriptor the reader rebuilds
        // resolves, exactly as it does for the whole write.
        let ItemPayload::FileChange { changes, .. } = &whole.items[1].payload else {
            panic!("expected the file change in its slot");
        };
        let descriptor = changes[0].captured_diff.as_ref().unwrap();
        assert!(whole.diff_contents.contains_key(&descriptor.id));
    }

    /// An item whose descriptor has no body in hand cannot be written: the record would point at
    /// nothing once the runtime is gone. The caller treats this as a failed append.
    #[test]
    fn an_item_without_its_diff_body_cannot_be_inlined() {
        let (file_change, _) = captured_file_change(ItemId::new(), Utc::now());
        assert!(matches!(
            item_with_inline_diffs(&file_change, &[]),
            Err(PersistError::Invalid(_))
        ));
    }

    /// `usage` repeats on every model call, so it folds last-wins without the warning a repeated
    /// singleton gets. A record without a model is read too.
    #[test]
    #[traced_test]
    fn usage_records_fold_last_wins_without_a_warning() {
        let mut live = String::from_utf8(
            live_turn_prologue(
                TurnId::new(),
                &UserInput::text("go"),
                &TurnModel::Unknown,
                TurnMode::Unknown,
                Utc::now(),
            )
            .unwrap(),
        )
        .unwrap();
        live.push_str(&payload_usage_line(&TokenUsage::new(1, 1), Some(&model("a"))).unwrap());
        live.push_str(&payload_usage_line(&TokenUsage::new(5, 2), None).unwrap());

        let payload = parse(&live);
        assert_eq!(
            payload.usage,
            Some(PayloadUsage {
                usage: TokenUsage::new(5, 2),
                model: None,
            })
        );
        assert!(!logs_contain("duplicate singleton record"));
    }

    /// The live header carries the three recovery fields; the whole-file writer's header does not,
    /// and reads back with all three absent.
    #[test]
    fn the_live_header_round_trips_and_the_whole_header_has_no_extras() {
        let turn_id = TurnId::new();
        let started = at("2026-10-19T09:14:02Z");
        let live = parse(
            &String::from_utf8(
                live_turn_prologue(
                    turn_id,
                    &UserInput::text("go"),
                    &TurnModel::Known(model("gpt-5.5")),
                    TurnMode::Known(Mode::Plan),
                    started,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        assert_eq!(
            live.header,
            Some(PayloadHeader {
                turn_id,
                model: Some(TurnModel::Known(model("gpt-5.5"))),
                mode: Some(TurnMode::Known(Mode::Plan)),
                started_at: Some(started),
            })
        );
        assert_eq!(
            live.status, None,
            "a live file has no status until it commits"
        );
        assert!(live.items.is_empty());

        let mut turn = turn_from_live_file(live, Path::new("live.jsonl")).unwrap();
        turn.status = TurnStatus {
            kind: TurnStatusKind::Completed,
            message: None,
        };
        let whole = parse(&String::from_utf8(payload_file_bytes(&turn).unwrap()).unwrap());
        assert_eq!(
            whole.header,
            Some(PayloadHeader {
                turn_id,
                model: None,
                mode: None,
                started_at: None,
            })
        );
        assert_eq!(whole.usage, None);
    }

    /// For a turn the index references, the record is the sole authority for what the live file
    /// duplicates: a header and a `usage` record that disagree with it change nothing.
    #[test]
    fn into_turn_reads_the_record_never_the_recovery_inputs() {
        let turn_id = TurnId::new();
        let started = at("2026-10-19T09:14:02Z");
        let mut live = String::from_utf8(
            live_turn_prologue(
                turn_id,
                &UserInput::text("go"),
                &TurnModel::Known(model("header-model")),
                TurnMode::Known(Mode::Plan),
                at("2026-10-19T08:00:00Z"),
            )
            .unwrap(),
        )
        .unwrap();
        live.push_str(
            &payload_usage_line(&TokenUsage::new(999, 999), Some(&model("usage-model"))).unwrap(),
        );
        let payload = parse(&live);

        let record = TurnRecord {
            turn_id,
            model: TurnModel::Known(model("record-model")),
            mode: TurnMode::Known(Mode::Build),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
            usage: TokenUsage::new(3, 4),
            started_at: started,
            completed_at: Some(started),
            item_count: 0,
            prompt_preview: "go".into(),
            prompt_truncated: false,
            attachments: Vec::new(),
        };
        let turn = record.into_turn(payload, Path::new("turns/x.jsonl"));
        assert_eq!(turn.model, TurnModel::Known(model("record-model")));
        assert_eq!(turn.mode, TurnMode::Known(Mode::Build));
        assert_eq!(turn.usage, TokenUsage::new(3, 4));
        assert_eq!(turn.started_at, started);
    }

    /// A crashed turn's reassembly: the resolved model from the last `usage` record over the
    /// header's guess, the last usage, and a timeline taken from the file and never the clock.
    #[test]
    fn a_crashed_turn_is_interrupted_with_its_recorded_model_usage_and_times() {
        let started = at("2026-10-19T09:14:02Z");
        let mut live = String::from_utf8(
            live_turn_prologue(
                TurnId::new(),
                &UserInput::text("go"),
                &TurnModel::Known(model("thread-guess")),
                TurnMode::Known(Mode::Build),
                started,
            )
            .unwrap(),
        )
        .unwrap();
        // The latest-starting item is not the last one written: a long command started late and
        // a reply completed after it.
        live.push_str(
            &payload_item_line_indexed(0, &message(ItemId::new(), "a", at("2026-10-19T09:20:00Z")))
                .unwrap(),
        );
        live.push_str(
            &payload_item_line_indexed(1, &message(ItemId::new(), "b", at("2026-10-19T09:18:00Z")))
                .unwrap(),
        );
        live.push_str(
            &payload_usage_line(&TokenUsage::new(1, 1), Some(&model("thread-guess"))).unwrap(),
        );
        live.push_str(
            &payload_usage_line(&TokenUsage::new(40, 4), Some(&model("reported"))).unwrap(),
        );

        let turn = turn_from_live_file(parse(&live), Path::new("live.jsonl")).unwrap();
        assert_eq!(turn.status.kind, TurnStatusKind::Interrupted);
        assert_eq!(
            turn.status.message.as_deref(),
            Some("Giskard stopped before this turn completed; 2 items recovered")
        );
        assert_eq!(turn.model, TurnModel::Known(model("reported")));
        assert_eq!(turn.mode, TurnMode::Known(Mode::Build));
        assert_eq!(turn.usage, TokenUsage::new(40, 4));
        assert_eq!(turn.started_at, started);
        assert_eq!(turn.completed_at, Some(at("2026-10-19T09:20:00Z")));
        assert_eq!(turn.items.len(), 2);
    }

    /// Without a model in any `usage` record the header's stands; with neither the turn is
    /// unattributed. With no items the turn ends when it started, and no usage is zero.
    #[test]
    fn a_crashed_turn_falls_back_to_the_header_then_to_unknown() {
        let started = at("2026-10-19T09:14:02Z");
        let prologue = |turn_model: &TurnModel| {
            String::from_utf8(
                live_turn_prologue(
                    TurnId::new(),
                    &UserInput::text("go"),
                    turn_model,
                    TurnMode::Unknown,
                    started,
                )
                .unwrap(),
            )
            .unwrap()
        };

        let mut with_header_model = prologue(&TurnModel::Known(model("header")));
        with_header_model.push_str(&payload_usage_line(&TokenUsage::new(2, 2), None).unwrap());
        let turn = turn_from_live_file(parse(&with_header_model), Path::new("live.jsonl")).unwrap();
        assert_eq!(turn.model, TurnModel::Known(model("header")));
        assert_eq!(turn.usage, TokenUsage::new(2, 2));

        let turn = turn_from_live_file(
            parse(&prologue(&TurnModel::Unknown)),
            Path::new("live.jsonl"),
        )
        .unwrap();
        assert_eq!(turn.model, TurnModel::Unknown);
        assert_eq!(turn.usage, TokenUsage::default());
        assert_eq!(turn.completed_at, Some(started));
        assert_eq!(
            turn.status.message.as_deref(),
            Some("Giskard stopped before this turn completed; 0 items recovered")
        );
    }

    /// An item stamped before the turn's recorded start, as a harness clock or an item carried
    /// over from before the attach can produce, never puts the turn's end before its start.
    #[test]
    fn a_crashed_turn_never_completes_before_it_started() {
        let started = at("2026-10-19T09:14:02Z");
        let mut live = String::from_utf8(
            live_turn_prologue(
                TurnId::new(),
                &UserInput::text("go"),
                &TurnModel::Unknown,
                TurnMode::Known(Mode::Build),
                started,
            )
            .unwrap(),
        )
        .unwrap();
        live.push_str(
            &payload_item_line_indexed(0, &message(ItemId::new(), "a", at("2026-10-19T09:00:00Z")))
                .unwrap(),
        );
        let turn = turn_from_live_file(parse(&live), Path::new("live.jsonl")).unwrap();
        assert_eq!(turn.started_at, started);
        assert_eq!(turn.completed_at, Some(started));
    }

    /// A live file's header always carries `started_at`, and nothing in the payload says when the
    /// turn started: a header without it is `Invalid` here, and the store fills it from the file's
    /// birth before it asks. A missing model or mode only reads as unknown. A file with no header
    /// cannot name its turn.
    #[test]
    fn a_header_without_a_start_time_is_invalid_and_no_header_is_corrupt() {
        let turn_id = TurnId::new();
        let prompt = payload_user_input_line(&UserInput::text("go")).unwrap();
        let started = at("2026-10-20T10:00:00Z");

        let timed = format!(
            "{}\n{prompt}",
            serde_json::json!({
                "kind": "turn_header",
                "format": TURN_PAYLOAD_FORMAT,
                "turn_id": turn_id,
                "started_at": started,
            })
        );
        let turn = turn_from_live_file(parse(&timed), Path::new("live.jsonl")).unwrap();
        assert_eq!(turn.id, turn_id);
        assert_eq!(turn.started_at, started);
        assert_eq!(turn.mode, TurnMode::Unknown);
        assert_eq!(turn.model, TurnModel::Unknown);

        // The header a committed payload is written with: no live fields at all.
        let bare = format!("{}{prompt}", header_line(turn_id, None).unwrap());
        assert!(matches!(
            turn_from_live_file(parse(&bare), Path::new("live.jsonl")),
            Err(PersistError::Invalid(_))
        ));

        assert!(matches!(
            turn_from_live_file(parse(&prompt), Path::new("live.jsonl")),
            Err(PersistError::Corrupt(_))
        ));
    }

    /// The two kinds of skipped record are told apart. A line that is not JSON is what a crash
    /// mid-append leaves. A record that is whole but of a shape this build cannot read is damage
    /// of another kind, named by its line. Both are skipped and counted; the turn loads around
    /// them.
    #[test]
    fn a_torn_line_and_an_unreadable_record_are_counted_apart() {
        let started = at("2026-10-20T10:00:00Z");
        let (first, last) = (ItemId::new(), ItemId::new());
        let data = format!(
            "{}{}{}{}\n{}{}",
            header_line(TurnId::new(), None).unwrap(),
            payload_user_input_line(&UserInput::text("go")).unwrap(),
            payload_item_line_indexed(0, &message(first, "before", started)).unwrap(),
            r#"{"kind":"item","index":1,"item":{"a_later_shape":true}}"#,
            payload_item_line_indexed(2, &message(last, "after", started)).unwrap(),
            r#"{"kind":"item","item":{"id":"#,
        );

        let payload = parse(&data);
        assert_eq!(
            payload.items.iter().map(|item| item.id).collect::<Vec<_>>(),
            vec![first, last]
        );
        assert_eq!(payload.skipped_records, 2);
        assert_eq!(payload.torn_lines, 1);
        assert_eq!(payload.damaged_records.len(), 1);
        assert!(
            payload.damaged_records[0].starts_with("line 4: unreadable item record"),
            "{}",
            payload.damaged_records[0]
        );
    }

    /// A file change whose diff body is not in the file still shows: its descriptor is marked
    /// unavailable, which is the truth, and the loss is described for `validate`. Nothing was
    /// skipped, so nothing is counted. The same for the turn's own diff.
    #[test]
    fn a_diff_without_its_body_is_kept_and_marked_unavailable() {
        let started = at("2026-10-20T10:00:00Z");
        let changed = ItemId::new();
        // Written as the runtime holds them, descriptors without bodies: what a file would hold
        // if a writer skipped the inlining every writer does.
        let (file_change, _) = captured_file_change(changed, started);
        let (turn_diff, _) = giskard_core::capture_structured_diff(FileDiff {
            path: PathBuf::new(),
            change: FileChangeKind::Modified,
            old_text: None,
            new_text: Some("@@ -1 +1 @@\n-old\n+new\n".into()),
            hunks: vec![],
            binary: false,
            captured: None,
        });
        let data = format!(
            "{}{}{}{}",
            header_line(TurnId::new(), None).unwrap(),
            payload_user_input_line(&UserInput::text("go")).unwrap(),
            payload_item_line_indexed(0, &file_change).unwrap(),
            diff_lines(std::slice::from_ref(&turn_diff)).unwrap(),
        );

        let payload = parse(&data);
        assert_eq!(payload.items.len(), 1);
        let ItemPayload::FileChange { changes, .. } = &payload.items[0].payload else {
            panic!("{:?}", payload.items[0].payload);
        };
        let descriptor = changes[0].captured_diff.as_ref().unwrap();
        assert!(!descriptor.available);
        assert_eq!(payload.diffs.len(), 1);
        assert!(!payload.diffs[0].captured.as_ref().unwrap().available);
        assert!(payload.diff_contents.is_empty());
        assert_eq!(payload.skipped_records, 0);
        assert_eq!(payload.torn_lines, 0);
        assert_eq!(payload.damaged_records.len(), 2);
        assert!(
            payload.damaged_records[0].starts_with(&format!("item {changed}: diff descriptor"))
        );
        assert!(payload.damaged_records[1].starts_with("turn diff "));
    }

    /// A live file with no readable prompt still parses, with a placeholder no user typed and the
    /// fact recorded; a committed payload in the same state still fails as corrupt.
    #[test]
    #[traced_test]
    fn a_live_file_without_a_prompt_parses_with_a_placeholder() {
        let turn_id = TurnId::new();
        let started = at("2026-10-20T10:00:00Z");
        let prologue = String::from_utf8(
            live_turn_prologue(
                turn_id,
                &UserInput::text("go"),
                &TurnModel::Unknown,
                TurnMode::Known(Mode::Build),
                started,
            )
            .unwrap(),
        )
        .unwrap();
        let item = payload_item_line_indexed(0, &message(ItemId::new(), "a", started)).unwrap();
        // The prompt record in a shape this build cannot read.
        let damaged = format!(
            "{}{}\n{item}",
            prologue.lines().next().unwrap().to_owned() + "\n",
            r#"{"kind":"user_input","user_input":{"a_later_shape":true}}"#
        );
        let path = Path::new("live.jsonl");

        assert!(matches!(
            parse_turn_payload(path, &damaged),
            Err(PersistError::Corrupt(_))
        ));
        let payload = parse_live_turn_payload(path, &damaged).unwrap();
        assert!(payload.prompt_missing);
        assert_eq!(payload.user_input, UserInput::text(UNREADABLE_PROMPT));
        assert_eq!(payload.items.len(), 1);
        assert_eq!(payload.skipped_records, 1);
        assert!(logs_contain("showing a placeholder prompt"));

        let whole = parse_live_turn_payload(path, &format!("{prologue}{item}")).unwrap();
        assert!(!whole.prompt_missing);
        assert_eq!(whole.user_input, UserInput::text("go"));
    }

    /// A live-only header field this build cannot read, such as a mode a later build added,
    /// costs that field and nothing else: the record still yields its turn id, nothing is counted
    /// as skipped, and the format check still applies.
    #[test]
    #[traced_test]
    fn an_unreadable_header_field_costs_the_field_not_the_record() {
        let turn_id = TurnId::new();
        let prompt = payload_user_input_line(&UserInput::text("go")).unwrap();
        let header = |format: u32| {
            format!(
                r#"{{"kind":"turn_header","format":{format},"turn_id":"{turn_id}","model":{{"provider":7}},"mode":"review","started_at":"not a time"}}"#
            )
        };

        let payload = parse(&format!("{}\n{prompt}", header(1)));
        assert_eq!(payload.skipped_records, 0);
        assert_eq!(
            payload.header,
            Some(PayloadHeader {
                turn_id,
                model: None,
                mode: None,
                started_at: None,
            })
        );
        assert!(logs_contain("ignoring unreadable turn_header field"));

        assert!(matches!(
            parse_turn_payload(Path::new("live.jsonl"), &format!("{}\n{prompt}", header(9))),
            Err(PersistError::Invalid(_))
        ));
    }

    /// A torn or unreadable `usage` record is skipped and counted like any other record, and the
    /// last readable one still stands.
    #[test]
    fn an_unreadable_usage_record_is_skipped_and_counted() {
        let mut live = String::from_utf8(
            live_turn_prologue(
                TurnId::new(),
                &UserInput::text("go"),
                &TurnModel::Unknown,
                TurnMode::Unknown,
                Utc::now(),
            )
            .unwrap(),
        )
        .unwrap();
        live.push_str(&payload_usage_line(&TokenUsage::new(7, 1), Some(&model("a"))).unwrap());
        live.push_str("{\"kind\":\"usage\",\"usage\":\"oops\"}\n");
        let whole = payload_usage_line(&TokenUsage::new(9, 9), None).unwrap();
        live.push_str(&whole[..whole.len() - 10]);

        let payload = parse(&live);
        assert_eq!(payload.skipped_records, 2);
        assert_eq!(
            payload.usage,
            Some(PayloadUsage {
                usage: TokenUsage::new(7, 1),
                model: Some(model("a")),
            })
        );
    }

    /// One recovered item reads as such.
    #[test]
    fn the_recovery_message_counts_one_item_in_the_singular() {
        let mut live = String::from_utf8(
            live_turn_prologue(
                TurnId::new(),
                &UserInput::text("go"),
                &TurnModel::Unknown,
                TurnMode::Unknown,
                Utc::now(),
            )
            .unwrap(),
        )
        .unwrap();
        live.push_str(
            &payload_item_line_indexed(0, &message(ItemId::new(), "a", Utc::now())).unwrap(),
        );
        let turn = turn_from_live_file(parse(&live), Path::new("live.jsonl")).unwrap();
        assert_eq!(
            turn.status.message.as_deref(),
            Some("Giskard stopped before this turn completed; 1 item recovered")
        );
    }
}
