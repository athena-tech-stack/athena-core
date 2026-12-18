// AUTO-GENERATED — do not edit manually.
// Source of truth: schemas/run_recovery_types.json
//
// Regenerate with: make generate-types

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub trait ValidateContract {
    fn validate_contract(&self, path: &str) -> Result<(), String>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct RequiredNullable<T>(pub Option<T>);

impl<T: Serialize> Serialize for RequiredNullable<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for RequiredNullable<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Option::<T>::deserialize(deserializer).map(Self)
    }
}

impl<T: schemars::JsonSchema> schemars::JsonSchema for RequiredNullable<T> {
    fn is_referenceable() -> bool {
        false
    }

    fn schema_name() -> String {
        Option::<T>::schema_name()
    }

    fn json_schema(gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        Option::<T>::json_schema(gen)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttemptRecoveryProjection {
    #[serde(rename = "retry_count")]
    pub retry_count: u64,
    #[serde(rename = "system_retry_count")]
    pub system_retry_count: u64,
    #[serde(rename = "block_retry_count")]
    pub block_retry_count: u64,
    #[serde(rename = "history_complete")]
    pub history_complete: bool,
    #[serde(rename = "retries")]
    pub retries: Vec<ExecutionRetry>,
}

impl ValidateContract for AttemptRecoveryProjection {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.retries;
            for (index, item) in value.iter().enumerate() {
                let field_path = &format!("{}.retries", path);
                item.validate_contract(&format!("{}[{}]", field_path, index))?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum ExecutionRetryCategory {
    #[serde(rename = "system")]
    System,
    #[serde(rename = "block")]
    Block,
}

impl ValidateContract for ExecutionRetryCategory {
    fn validate_contract(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExecutionRetry {
    #[serde(rename = "number")]
    pub number: u64,
    #[serde(rename = "at")]
    pub at: String,
    #[serde(rename = "reason")]
    pub reason: String,
    #[serde(rename = "backend")]
    pub backend: RequiredNullable<String>,
    #[serde(rename = "details")]
    pub details: Value,
    #[serde(rename = "category")]
    pub category: ExecutionRetryCategory,
}

impl ValidateContract for ExecutionRetry {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.number;
            if *value < 1 {
                return Err(format!("{} must be at least 1", &format!("{}.number", path)));
            }
        }
        {
            let value = &self.category;
            value.validate_contract(&format!("{}.category", path))?;
        }
        Ok(())
    }
}
