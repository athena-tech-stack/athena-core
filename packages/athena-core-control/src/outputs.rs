use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use thiserror::Error;

pub const RESOLUTION_ORIGIN_EXECUTED: &str = "executed";
pub const RESOLUTION_ORIGIN_CACHED: &str = "cached";
pub const RESOLUTION_ORIGIN_SEEDED: &str = "seeded";

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ExecutionOutputError {
    #[error("resolution_origin must be executed, cached, or seeded")]
    InvalidResolutionOrigin { value: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionOutputCacheReuseDecision {
    pub is_reusable: bool,
    pub missing_required_output_names: Vec<String>,
}

pub fn normalize_execution_output_resolution_origin(
    value: &str,
) -> Result<&'static str, ExecutionOutputError> {
    match value.trim() {
        RESOLUTION_ORIGIN_EXECUTED => Ok(RESOLUTION_ORIGIN_EXECUTED),
        RESOLUTION_ORIGIN_CACHED => Ok(RESOLUTION_ORIGIN_CACHED),
        RESOLUTION_ORIGIN_SEEDED => Ok(RESOLUTION_ORIGIN_SEEDED),
        other => Err(ExecutionOutputError::InvalidResolutionOrigin {
            value: other.to_string(),
        }),
    }
}

fn normalized_output_names<I, S>(names: I) -> BTreeSet<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    names
        .into_iter()
        .filter_map(|name| {
            let normalized = name.as_ref().trim();
            if normalized.is_empty() {
                None
            } else {
                Some(normalized.to_string())
            }
        })
        .collect()
}

pub fn execution_output_cache_reuse_decision<I, J, S, T>(
    required_output_names: I,
    available_output_names: J,
) -> ExecutionOutputCacheReuseDecision
where
    I: IntoIterator<Item = S>,
    J: IntoIterator<Item = T>,
    S: AsRef<str>,
    T: AsRef<str>,
{
    let required = normalized_output_names(required_output_names);
    let available = normalized_output_names(available_output_names);
    let missing_required_output_names = required
        .difference(&available)
        .cloned()
        .collect::<Vec<String>>();
    ExecutionOutputCacheReuseDecision {
        is_reusable: !available.is_empty() && missing_required_output_names.is_empty(),
        missing_required_output_names,
    }
}

/// Deterministic effective cache key for explicit artifact seeding
/// (`compute_explicit_seeded_effective_cache_key` parity): the synthetic
/// upstream identity of a seeded node from its output-name → artifact-id map.
pub fn compute_explicit_seeded_effective_cache_key(
    node_id: &str,
    artifacts_by_output: &std::collections::BTreeMap<String, String>,
) -> String {
    use sha2::{Digest, Sha256};
    // Explicit canonicalization keeps this byte-for-byte with Python
    // json.dumps(sort_keys=True, separators=(",",":")) even when a linked
    // dependency enables serde_json's insertion-order map feature.
    let normalized: serde_json::Map<String, serde_json::Value> = artifacts_by_output
        .iter()
        .map(|(name, artifact_id)| (name.clone(), serde_json::Value::String(artifact_id.clone())))
        .collect();
    let encoded = crate::canonical_json_string(&serde_json::Value::Object(normalized))
        .unwrap_or_else(|_| "{}".to_string());
    let combined = format!("seed-explicit|{node_id}|{encoded}");
    let digest = Sha256::digest(combined.as_bytes());
    format!("{digest:x}")[..32].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_resolution_origins() {
        assert_eq!(
            normalize_execution_output_resolution_origin(" cached ").unwrap(),
            RESOLUTION_ORIGIN_CACHED
        );
        assert_eq!(
            normalize_execution_output_resolution_origin("skipped"),
            Err(ExecutionOutputError::InvalidResolutionOrigin {
                value: "skipped".to_string()
            })
        );
    }

    #[test]
    fn decides_cache_reuse_from_required_outputs() {
        let incomplete = execution_output_cache_reuse_decision(
            [" result ", "metrics", "", "result"],
            ["result", " "],
        );
        assert_eq!(
            incomplete,
            ExecutionOutputCacheReuseDecision {
                is_reusable: false,
                missing_required_output_names: vec!["metrics".to_string()]
            }
        );

        let complete =
            execution_output_cache_reuse_decision(["result", "metrics"], ["metrics", "result"]);
        assert_eq!(
            complete,
            ExecutionOutputCacheReuseDecision {
                is_reusable: true,
                missing_required_output_names: Vec::new()
            }
        );
    }
}
