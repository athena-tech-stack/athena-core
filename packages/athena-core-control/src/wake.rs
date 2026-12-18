pub fn engine_wake_directive_summary(payload: &serde_json::Value) -> String {
    let summaries = payload
        .get("events")
        .and_then(serde_json::Value::as_array)
        .map(|events| {
            events
                .iter()
                .filter_map(|event| {
                    let kind = event.get("kind")?.as_str()?.trim();
                    let event_payload = event.get("payload")?;
                    format_engine_event_summary(kind, event_payload)
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    match summaries.as_slice() {
        [] => "System event".to_string(),
        [summary] => summary.clone(),
        [summary, rest @ ..] => format!("{summary} (+{} more)", rest.len()),
    }
}

fn format_engine_event_summary(kind: &str, payload: &serde_json::Value) -> Option<String> {
    match kind {
        "run_wake" => first_payload_text(payload, &["summary", "context", "content"]),
        _ => None,
    }
}

fn first_payload_text(payload: &serde_json::Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        payload.get(key).and_then(|value| match value {
            serde_json::Value::String(raw) => {
                let normalized = raw.trim();
                (!normalized.is_empty()).then(|| normalized.to_string())
            }
            serde_json::Value::Null => None,
            other => {
                let normalized = other.to_string();
                (!normalized.trim().is_empty()).then_some(normalized)
            }
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projects_engine_wake_directive_summary() {
        let payload = serde_json::json!({
            "events": [
                {
                    "kind": "run_wake",
                    "payload": {
                        "context": "Inspect the failed run.",
                        "content": "Inspect the failed run.",
                        "summary": "Inspect the failed run.",
                    },
                }
            ],
        });

        assert_eq!(
            engine_wake_directive_summary(&payload),
            "Inspect the failed run."
        );
    }

    #[test]
    fn projects_multi_engine_wake_directive_summary() {
        let payload = serde_json::json!({
            "events": [
                {
                    "kind": "run_wake",
                    "payload": {
                        "context": "Inspect the failed training step.",
                        "content": "Inspect the failed training step.",
                        "summary": "Inspect the failed training step.",
                    },
                },
                {
                    "kind": "run_wake",
                    "payload": {
                        "context": "Review the completed artifact.",
                        "content": "Review the completed artifact.",
                        "summary": "Review the completed artifact.",
                    },
                },
            ],
        });

        assert_eq!(
            engine_wake_directive_summary(&payload),
            "Inspect the failed training step. (+1 more)"
        );
    }
}
