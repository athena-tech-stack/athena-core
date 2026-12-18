//! Durable execution retry facts, projected once for browser and tool readers.
use super::*;

pub use athena_json_contracts::run_recovery::AttemptRecoveryProjection;
use athena_json_contracts::run_recovery::{ExecutionRetry, RequiredNullable};
use serde_json::Value;

#[derive(Deserialize)]
struct StoredRetry {
    retry: u32,
    category: ExecutionRetryCategory,
    at: DateTime<Utc>,
    reason: String,
    backend: Option<String>,
    details: Option<serde_json::Value>,
}

impl From<StoredRetry> for ExecutionRetry {
    fn from(entry: StoredRetry) -> Self {
        Self {
            number: entry.retry.into(),
            category: entry.category,
            at: entry
                .at
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            reason: entry.reason,
            backend: RequiredNullable(entry.backend),
            details: entry.details.unwrap_or(serde_json::Value::Null),
        }
    }
}

pub fn project_attempt_recovery(
    system_count: Option<i32>,
    block_count: Option<i32>,
    failures: Option<&serde_json::Value>,
) -> Result<AttemptRecoveryProjection, StoreError> {
    let system_retry_count = u32::try_from(system_count.unwrap_or(0))
        .map_err(|_| StoreError::Conflict("negative system retry count".into()))?;
    let block_retry_count = u32::try_from(block_count.unwrap_or(0))
        .map_err(|_| StoreError::Conflict("negative block retry count".into()))?;
    let retry_count = u64::from(system_retry_count) + u64::from(block_retry_count);
    let mut retries: Vec<ExecutionRetry> = Vec::new();
    let mut retained_system = 0;
    let mut retained_block = 0;
    match failures {
        None | Some(Value::Null) => {}
        Some(Value::Array(failures)) => {
            for failure in failures {
                if !failure.is_object() {
                    return Err(StoreError::Conflict("invalid placement failure".into()));
                }
                if failure.get("retry").is_some_and(|retry| !retry.is_null()) {
                    let entry: StoredRetry =
                        serde_json::from_value(failure.clone()).map_err(|error| {
                            StoreError::Conflict(format!("invalid execution retry: {error}"))
                        })?;
                    if entry.retry == 0
                        || u64::from(entry.retry) > retry_count
                        || retries
                            .last()
                            .is_some_and(|previous| previous.number >= u64::from(entry.retry))
                    {
                        return Err(StoreError::Conflict(
                            "invalid execution retry sequence".into(),
                        ));
                    }
                    match entry.category {
                        ExecutionRetryCategory::System => retained_system += 1,
                        ExecutionRetryCategory::Block => retained_block += 1,
                    }
                    retries.push(entry.into());
                }
            }
        }
        Some(_) => {
            return Err(StoreError::Conflict(
                "placement failures must be an array".into(),
            ))
        }
    }
    if retained_system > system_retry_count || retained_block > block_retry_count {
        return Err(StoreError::Conflict(
            "retry history exceeds its category count".into(),
        ));
    }
    Ok(AttemptRecoveryProjection {
        retry_count,
        system_retry_count: system_retry_count.into(),
        block_retry_count: block_retry_count.into(),
        history_complete: retained_system == system_retry_count
            && retained_block == block_retry_count,
        retries,
    })
}

pub(super) fn retain_placement_history(failures: &mut Vec<serde_json::Value>) {
    // Both captured retry limits are bounded. Keep every execution retry plus
    // twenty recent placement observations, which can otherwise be unbounded.
    let is_retry = |failure: &Value| failure.get("retry").is_some_and(|retry| !retry.is_null());
    let mut observations = failures.iter().filter(|failure| !is_retry(failure)).count();
    failures.retain(|failure| {
        if is_retry(failure) || observations <= 20 {
            true
        } else {
            observations -= 1;
            false
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_redispatch_survives_placement_observation_retention() {
        let mut failures = Vec::new();
        for number in 1..=100 {
            failures.push(json!({"retry":number,"category":"system","at":"2026-10-13T16:28:00Z","reason":"execution resource lost"}));
            failures.push(json!({"reason":"no endpoint available"}));
            retain_placement_history(&mut failures);
        }
        assert_eq!(failures.len(), 120);
        let projected =
            project_attempt_recovery(Some(100), Some(0), Some(&json!(failures))).unwrap();
        assert!(projected.history_complete);
        assert_eq!(projected.retries.len(), 100);
        assert_eq!(projected.retries[0].number, 1);
        assert_eq!(projected.retries[99].number, 100);
        let wire = serde_json::to_value(projected).unwrap();
        assert_eq!(wire["retries"][0]["number"], 1);
    }

    #[test]
    fn stored_history_projects_the_generated_public_contract() {
        use athena_json_contracts::run_recovery::ValidateContract;
        let history = json!([{
            "retry": 1, "category": "system", "at": "2026-10-13T16:28:00Z", "reason": "lost",
            "backend": "process", "details": {"exit_code": 1}
        }]);
        let projection = project_attempt_recovery(Some(1), Some(0), Some(&history)).unwrap();
        projection.validate_contract("recovery").unwrap();
        let wire = serde_json::to_value(&projection).unwrap();
        assert_eq!(
            wire,
            json!({
                "retry_count": 1, "system_retry_count": 1, "block_retry_count": 0, "history_complete": true,
                "retries": [{"number": 1, "category": "system", "at": "2026-10-13T16:28:00Z", "reason": "lost",
                    "backend": "process", "details": {"exit_code": 1}}]
            })
        );
        assert_eq!(
            serde_json::from_value::<AttemptRecoveryProjection>(wire).unwrap(),
            projection
        );
        let empty = project_attempt_recovery(Some(0), Some(0), None).unwrap();
        assert_eq!(empty.retry_count, 0);
        assert!(empty.retries.is_empty());
        assert!(empty.history_complete);
    }

    #[test]
    fn incomplete_history_is_explicit_and_invalid_history_is_rejected() {
        let history =
            json!([{"retry":2,"category":"system","at":"2026-10-13T16:28:00Z","reason":"lost"}]);
        let projection = project_attempt_recovery(Some(2), Some(0), Some(&history)).unwrap();
        assert_eq!(projection.system_retry_count, 2);
        assert!(!projection.history_complete);
        assert!(project_attempt_recovery(Some(1), Some(0), Some(&history)).is_err());
        assert!(project_attempt_recovery(Some(0), Some(2), Some(&history)).is_err());
        assert!(project_attempt_recovery(Some(-1), Some(0), None).is_err());
    }
}
