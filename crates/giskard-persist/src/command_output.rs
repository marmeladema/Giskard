use giskard_core::{CommandOutputDescriptor, NormalizedCommandOutput};

use crate::preview::{
    COMMAND_OUTPUT_PREVIEW_MAX_BYTES, bounded_head_tail, bounded_tail_preview_for_original,
    logical_line_count,
};

/// Normalize provider output once into its durable representation and bounded wire descriptor.
pub fn normalize_command_output(output: String, max_bytes: usize) -> NormalizedCommandOutput {
    let original_bytes = output.len() as u64;
    let original_lines = logical_line_count(&output);
    let (output, output_truncated) = bounded_head_tail(&output, max_bytes);
    let (preview, preview_truncated) = bounded_tail_preview_for_original(
        &output,
        original_bytes,
        COMMAND_OUTPUT_PREVIEW_MAX_BYTES,
    );
    let descriptor = descriptor(
        &output,
        output_truncated,
        original_bytes,
        original_lines,
        preview,
        preview_truncated,
        false,
    );
    NormalizedCommandOutput {
        output,
        output_truncated,
        output_original_bytes: output_truncated.then_some(original_bytes),
        output_original_lines: output_truncated.then_some(original_lines),
        descriptor,
    }
}

/// Build a bounded descriptor from durable fields.
///
/// The original sizes are optional even for truncated output: a record that says its output was
/// truncated without saying from what is read as it is, and the sizes fall back to those of the
/// output that was kept, the most that can still be said. Giskard always writes both.
pub fn command_output_descriptor(
    output: &str,
    output_truncated: bool,
    output_original_bytes: Option<u64>,
    output_original_lines: Option<u64>,
    output_available: bool,
) -> CommandOutputDescriptor {
    let retained_bytes = output.len() as u64;
    let (original_bytes, original_lines) = giskard_core::resolve_command_output_counts(
        output,
        output_truncated,
        output_original_bytes,
        output_original_lines,
    );
    let (preview, preview_truncated) =
        bounded_tail_preview_for_original(output, original_bytes, COMMAND_OUTPUT_PREVIEW_MAX_BYTES);
    descriptor(
        output,
        output_truncated,
        original_bytes,
        original_lines,
        preview,
        preview_truncated || original_bytes > retained_bytes,
        output_available,
    )
}

/// Whether output marked truncated comes without one of its original sizes, so that a reader
/// falls back to the size of what was kept. Giskard never writes that, and whoever reads such a
/// record says so in the log: the size it then reports is a floor, not the original.
pub fn command_output_sizes_missing(
    output_truncated: bool,
    output_original_bytes: Option<u64>,
    output_original_lines: Option<u64>,
) -> bool {
    output_truncated && (output_original_bytes.is_none() || output_original_lines.is_none())
}

/// [`command_output_sizes_missing`] for an item, `false` for anything but a command.
pub(crate) fn missing_command_output_sizes(payload: &giskard_core::ItemPayload) -> bool {
    let giskard_core::ItemPayload::CommandExecution {
        output_truncated,
        output_original_bytes,
        output_original_lines,
        ..
    } = payload
    else {
        return false;
    };
    command_output_sizes_missing(
        *output_truncated,
        *output_original_bytes,
        *output_original_lines,
    )
}

pub(crate) fn ignored_command_output_metadata(payload: &giskard_core::ItemPayload) -> (bool, bool) {
    let giskard_core::ItemPayload::CommandExecution {
        output_truncated,
        output_original_bytes,
        output_original_lines,
        ..
    } = payload
    else {
        return (false, false);
    };
    (
        !*output_truncated && output_original_bytes.is_some(),
        !*output_truncated && output_original_lines.is_some(),
    )
}

fn descriptor(
    output: &str,
    durable_truncated: bool,
    original_bytes: u64,
    original_lines: u64,
    preview: String,
    preview_truncated: bool,
    output_available: bool,
) -> CommandOutputDescriptor {
    let mut descriptor = CommandOutputDescriptor::from_durable(
        output,
        durable_truncated,
        original_bytes,
        original_lines,
        output_available,
    );
    descriptor.preview = preview;
    descriptor.preview_bytes = descriptor.preview.len() as u64;
    descriptor.preview_lines = logical_line_count(&descriptor.preview);
    descriptor.preview_truncated = preview_truncated;
    descriptor
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_and_reloaded_descriptors_are_identical() {
        let original = format!("BEGIN-SENTINEL\n{}\nEND-SENTINEL", "x".repeat(80_000));
        let normalized = normalize_command_output(original, 32_768);
        let reloaded = command_output_descriptor(
            &normalized.output,
            normalized.output_truncated,
            normalized.output_original_bytes,
            normalized.output_original_lines,
            false,
        );
        assert_eq!(normalized.descriptor, reloaded);
        assert!(normalized.output.len() <= 32_768);
        assert!(!normalized.descriptor.preview.contains("BEGIN-SENTINEL"));
        assert!(normalized.descriptor.preview.contains("END-SENTINEL"));
    }

    /// Truncated output whose original size was not recorded is still described: each missing
    /// count falls back to that of the output that was kept.
    #[test]
    fn truncated_output_without_its_original_counts_falls_back_to_what_was_kept() {
        let descriptor = command_output_descriptor("kept\n", true, Some(10), None, true);
        assert!(descriptor.durable_truncated);
        assert_eq!(descriptor.original_bytes, 10);
        assert_eq!(descriptor.original_lines, 1);

        let descriptor = command_output_descriptor("kept\n", true, None, None, true);
        assert!(descriptor.durable_truncated);
        assert_eq!(descriptor.original_bytes, 5);
        assert_eq!(descriptor.original_lines, 1);
    }

    #[test]
    fn untruncated_output_ignores_original_counts() {
        let descriptor = command_output_descriptor("kept\n", false, Some(500), Some(100), true);
        assert_eq!(descriptor.original_bytes, 5);
        assert_eq!(descriptor.original_lines, 1);
    }
}
