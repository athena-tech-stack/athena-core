//! Shared model context-window policy for manifest and API admission.

pub fn validate_model_context_policy(
    context_window_tokens: i64,
    auto_compact_input_tokens: i64,
) -> Result<(), &'static str> {
    if context_window_tokens <= 0
        || auto_compact_input_tokens <= 0
        || auto_compact_input_tokens >= context_window_tokens
    {
        return Err("context policy must be positive with auto_compact_input_tokens below context_window_tokens");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_must_fit_strictly_inside_positive_context_window() {
        for (window, compact) in [(0, 1), (-1, 1), (1, 0), (1, -1), (1, 1), (10, 11)] {
            assert!(validate_model_context_policy(window, compact).is_err());
        }
        for (window, compact) in [(2, 1), (100_000, 80_000), (i64::MAX, i64::MAX - 1)] {
            assert!(validate_model_context_policy(window, compact).is_ok());
        }
    }
}
