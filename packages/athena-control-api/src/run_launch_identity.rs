//! Transport-neutral semantic identity for public Run admission.
//!
//! Adapters lower requests into this document before any mutable source,
//! profile, or default resolution. Admission fences are deliberately absent:
//! they protect one admission attempt but do not change caller intent.

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::run_api::ApplicationError;

pub(crate) fn digest(value: Value) -> Result<String, ApplicationError> {
    let canonical = canonical_json(value);
    let bytes = serde_json::to_vec(&canonical).map_err(|error| {
        ApplicationError::known_internal(format!("launch digest failed: {error}"))
    })?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn canonical_json(value: Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.into_iter().map(canonical_json).collect()),
        Value::Object(values) => {
            let mut entries = values.into_iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, canonical_json(value)))
                    .collect(),
            )
        }
        scalar => scalar,
    }
}
