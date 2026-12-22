//! Unified diffs of what Claude Code's `Edit`, `Write` and `NotebookEdit` calls changed.
//!
//! The CLI computes the patch of an `Edit` and of an overwriting `Write` itself
//! (`tool_use_result.structuredPatch`), so nothing here reads a file or runs git. What it leaves
//! out is built from the call's own input: a created file, a notebook cell, and every edit of a
//! sub-agent, whose `tool_result` frames carry no `tool_use_result`. Where such a fragment sits in its
//! file is not known, so its hunk header names no line ranges and the viewer numbers no line.

use serde::Deserialize;
use serde_json::Value;

/// Hunk headers without ranges. A header is needed even so: above the first one, a removed line that
/// starts with `--` reads as a file header.
const FRAGMENT_HEADER: &str = "@@ line numbers not reported @@";
const REPLACE_ALL_HEADER: &str = "@@ every occurrence, line numbers not reported @@";
const NEW_CONTENT_HEADER: &str = "@@ new content, previous content not reported @@";

/// What a file-changing call asked for, kept from its input until its result arrives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FileEdit {
    Edit {
        old: String,
        new: String,
        replace_all: bool,
    },
    Write {
        content: String,
    },
    Notebook {
        source: String,
        mode: NotebookEditMode,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotebookEditMode {
    Replace,
    Insert,
    Delete,
}

/// One hunk of `tool_use_result.structuredPatch`. Its lines carry their `+`, `-` or space marker;
/// the CLI writes each tab in them as two spaces.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PatchHunk {
    old_start: u64,
    old_lines: u64,
    new_start: u64,
    new_lines: u64,
    lines: Vec<String>,
}

impl FileEdit {
    /// The edit a call of `tool` asks for; `None` for a tool that changes no file.
    pub(crate) fn from_input(tool: &str, input: &Value) -> Option<Self> {
        let text = |key: &str| {
            input
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        match tool {
            "Edit" => Some(Self::Edit {
                old: text("old_string"),
                new: text("new_string"),
                replace_all: input.get("replace_all").and_then(Value::as_bool) == Some(true),
            }),
            "Write" => Some(Self::Write {
                content: text("content"),
            }),
            "NotebookEdit" => Some(Self::Notebook {
                source: text("new_source"),
                mode: match input.get("edit_mode").and_then(Value::as_str) {
                    Some("insert") => NotebookEditMode::Insert,
                    Some("delete") => NotebookEditMode::Delete,
                    _ => NotebookEditMode::Replace,
                },
            }),
            _ => None,
        }
    }

    /// Whether a completed call created its file. A sub-agent's result says so only in its text.
    pub(crate) fn created(&self, tool_use_result: Option<&Value>, result_text: &str) -> bool {
        match tool_use_result {
            Some(result) => result.get("type").and_then(Value::as_str) == Some("create"),
            None => {
                matches!(self, Self::Write { .. })
                    && result_text.starts_with("File created successfully")
            }
        }
    }

    /// The diff of a completed call; `None` when it changed nothing, or nothing is known of what
    /// it changed.
    pub(crate) fn diff(&self, created: bool, tool_use_result: Option<&Value>) -> Option<String> {
        if let Some(patch) = tool_use_result.and_then(cli_patch) {
            return Some(patch);
        }
        let lines = match self {
            Self::Edit {
                old,
                new,
                replace_all,
            } => {
                let mut lines = changed_lines(&split_lines(old), &split_lines(new));
                if !lines.is_empty() {
                    let header = if *replace_all {
                        REPLACE_ALL_HEADER
                    } else {
                        FRAGMENT_HEADER
                    };
                    lines.insert(0, header.to_owned());
                }
                lines
            }
            Self::Write { content } if created => created_file(content),
            // The CLI reported on the overwrite and found no difference.
            Self::Write { .. } if tool_use_result.is_some() => Vec::new(),
            Self::Write { content } => new_content(content),
            Self::Notebook { source, mode } => {
                let reported = tool_use_result
                    .and_then(|result| result.get("old_source"))
                    .and_then(Value::as_str);
                match (mode, reported) {
                    (NotebookEditMode::Insert, _) => cell_diff("", source),
                    (NotebookEditMode::Replace, Some(old)) => cell_diff(old, source),
                    (NotebookEditMode::Replace, None) => new_content(source),
                    (NotebookEditMode::Delete, Some(old)) => cell_diff(old, ""),
                    (NotebookEditMode::Delete, None) => Vec::new(),
                }
            }
        };
        (!lines.is_empty()).then(|| join(&lines))
    }
}

/// The CLI's own patch as unified hunks; `None` when it is absent, empty or of another shape.
fn cli_patch(tool_use_result: &Value) -> Option<String> {
    let hunks = Vec::<PatchHunk>::deserialize(tool_use_result.get("structuredPatch")?).ok()?;
    let mut lines = Vec::new();
    for hunk in hunks {
        lines.push(format!(
            "@@ -{},{} +{},{} @@",
            hunk.old_start, hunk.old_lines, hunk.new_start, hunk.new_lines
        ));
        lines.extend(hunk.lines);
    }
    (!lines.is_empty()).then(|| join(&lines))
}

fn created_file(content: &str) -> Vec<String> {
    let added: Vec<String> = content.lines().map(|line| format!("+{line}")).collect();
    if added.is_empty() {
        return added;
    }
    let mut lines = vec![format!("@@ -0,0 +1,{} @@", added.len())];
    lines.extend(added);
    if !content.ends_with('\n') {
        lines.push("\\ No newline at end of file".to_owned());
    }
    lines
}

/// Content whose previous version is unknown: additions under a header that says so, lest they read as
/// a file or a cell that was empty before.
fn new_content(content: &str) -> Vec<String> {
    let mut lines = vec![NEW_CONTENT_HEADER.to_owned()];
    lines.extend(content.lines().map(|line| format!("+{line}")));
    lines
}

/// The diff of a notebook cell, numbered within the cell.
fn cell_diff(old: &str, new: &str) -> Vec<String> {
    let (old, new) = (split_lines(old), split_lines(new));
    let changed = changed_lines(&old, &new);
    if changed.is_empty() {
        return changed;
    }
    let start = |lines: &[&str]| usize::from(!lines.is_empty());
    let mut lines = vec![format!(
        "@@ -{},{} +{},{} @@ notebook cell",
        start(&old),
        old.len(),
        start(&new),
        new.len()
    )];
    lines.extend(changed);
    lines
}

/// `old` replaced by `new`, the lines they begin and end with in common kept as context. Empty
/// when they are equal.
fn changed_lines(old: &[&str], new: &[&str]) -> Vec<String> {
    if old == new {
        return Vec::new();
    }
    let prefix = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let (old_rest, new_rest) = (&old[prefix..], &new[prefix..]);
    let suffix = old_rest
        .iter()
        .rev()
        .zip(new_rest.iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let marked = |marker: char, lines: &[&str]| {
        lines
            .iter()
            .map(move |line| format!("{marker}{line}"))
            .collect::<Vec<_>>()
    };
    [
        marked(' ', &old[..prefix]),
        marked('-', &old_rest[..old_rest.len() - suffix]),
        marked('+', &new_rest[..new_rest.len() - suffix]),
        marked(' ', &old_rest[old_rest.len() - suffix..]),
    ]
    .concat()
}

/// Unlike `str::lines`, keeps the empty line after a final newline, so that an edit which only
/// adds or removes that newline still shows.
fn split_lines(text: &str) -> Vec<&str> {
    if text.is_empty() {
        Vec::new()
    } else {
        text.split('\n').collect()
    }
}

fn join(lines: &[String]) -> String {
    let mut text = lines.join("\n");
    text.push('\n');
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn diff(tool: &str, input: Value, result: Option<Value>, text: &str) -> Option<String> {
        let edit = FileEdit::from_input(tool, &input).unwrap();
        let created = edit.created(result.as_ref(), text);
        edit.diff(created, result.as_ref())
    }

    #[test]
    fn the_cli_patch_is_used_as_it_is() {
        let result = json!({"structuredPatch": [
            {"oldStart": 1, "oldLines": 2, "newStart": 1, "newLines": 2, "lines": [" a", "-b", "+B"]},
            {"oldStart": 9, "oldLines": 1, "newStart": 9, "newLines": 2,
             "lines": [" y", "+z", "\\ No newline at end of file"]},
        ]});
        assert_eq!(
            diff(
                "Edit",
                json!({"old_string": "b", "new_string": "B"}),
                Some(result),
                ""
            )
            .as_deref(),
            Some(
                "@@ -1,2 +1,2 @@\n a\n-b\n+B\n@@ -9,1 +9,2 @@\n y\n+z\n\\ No newline at end of file\n"
            )
        );
    }

    #[test]
    fn an_edit_without_a_patch_shows_its_fragment_unnumbered() {
        let input = json!({"old_string": "fn a() {\n    old();\n}", "new_string": "fn a() {\n    new();\n    more();\n}"});
        assert_eq!(
            diff("Edit", input, None, "").as_deref(),
            Some(
                "@@ line numbers not reported @@\n fn a() {\n-    old();\n+    new();\n+    more();\n }\n"
            )
        );
        let input = json!({"old_string": "x", "new_string": "y", "replace_all": true});
        assert_eq!(
            diff("Edit", input, None, "").as_deref(),
            Some("@@ every occurrence, line numbers not reported @@\n-x\n+y\n")
        );
        // Lines repeated on both sides are never counted as both prefix and suffix.
        let input = json!({"old_string": "a\na", "new_string": "a\na\na"});
        assert_eq!(
            diff("Edit", input, None, "").as_deref(),
            Some("@@ line numbers not reported @@\n a\n a\n+a\n")
        );
        let input = json!({"old_string": "a", "new_string": "a\n"});
        assert_eq!(
            diff("Edit", input, None, "").as_deref(),
            Some("@@ line numbers not reported @@\n a\n+\n")
        );
        let input = json!({"old_string": "a\nb", "new_string": ""});
        assert_eq!(
            diff("Edit", input, None, "").as_deref(),
            Some("@@ line numbers not reported @@\n-a\n-b\n")
        );
    }

    #[test]
    fn a_written_file_is_all_additions_only_when_it_was_created() {
        let created = Some(json!({"type": "create", "structuredPatch": []}));
        let input = json!({"content": "one\ntwo\n"});
        assert_eq!(
            diff("Write", input.clone(), created.clone(), "").as_deref(),
            Some("@@ -0,0 +1,2 @@\n+one\n+two\n")
        );
        assert_eq!(
            diff("Write", json!({"content": "one"}), created.clone(), "").as_deref(),
            Some("@@ -0,0 +1,1 @@\n+one\n\\ No newline at end of file\n")
        );
        assert_eq!(diff("Write", json!({"content": ""}), created, ""), None);

        // A sub-agent's result has only its text.
        assert_eq!(
            diff(
                "Write",
                input.clone(),
                None,
                "File created successfully at: /a"
            )
            .as_deref(),
            Some("@@ -0,0 +1,2 @@\n+one\n+two\n")
        );
        assert_eq!(
            diff(
                "Write",
                input.clone(),
                None,
                "The file /a has been updated successfully."
            )
            .as_deref(),
            Some("@@ new content, previous content not reported @@\n+one\n+two\n")
        );

        let unchanged = Some(json!({"type": "update", "structuredPatch": []}));
        assert_eq!(diff("Write", input, unchanged, ""), None);
    }

    #[test]
    fn a_notebook_edit_is_the_diff_of_its_cell() {
        let result = || Some(json!({"old_source": "import a\nx = 1"}));
        let input = json!({"new_source": "import a\nx = 2"});
        assert_eq!(
            diff("NotebookEdit", input.clone(), result(), "").as_deref(),
            Some("@@ -1,2 +1,2 @@ notebook cell\n import a\n-x = 1\n+x = 2\n")
        );
        assert_eq!(
            diff("NotebookEdit", input, None, "").as_deref(),
            Some("@@ new content, previous content not reported @@\n+import a\n+x = 2\n")
        );
        let input = json!({"new_source": "y", "edit_mode": "insert"});
        assert_eq!(
            diff("NotebookEdit", input, result(), "").as_deref(),
            Some("@@ -0,0 +1,1 @@ notebook cell\n+y\n")
        );
        let input = json!({"new_source": "", "edit_mode": "delete"});
        assert_eq!(
            diff("NotebookEdit", input.clone(), result(), "").as_deref(),
            Some("@@ -1,2 +0,0 @@ notebook cell\n-import a\n-x = 1\n")
        );
        assert_eq!(diff("NotebookEdit", input, None, ""), None);
    }
}
