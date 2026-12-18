use athena_core_control::run_events::ValidatedRunEventPayload;

/// Validate through the database-free semantic owner before any durable append.
pub(crate) fn validate_known_event_payload(
    event_type: &str,
    payload: &serde_json::Value,
) -> Result<(), String> {
    ValidatedRunEventPayload::parse(event_type, payload).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn service_append_validation_delegates_to_the_canonical_owner() {
        validate_known_event_payload("progress", &serde_json::json!({"current": 1, "total": 2}))
            .expect("canonical progress");

        let error = validate_known_event_payload(
            "progress",
            &serde_json::json!({"completed": 1, "total": 2}),
        )
        .expect_err("the retired Block Worker alias must not persist");
        assert!(error.contains("progress event payload"));
    }
}
