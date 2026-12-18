// AUTO-GENERATED — do not edit manually.
// Source of truth: schemas/inspector_types.json
//
// Regenerate with: make generate-types

use serde::{Deserialize, Serialize};
#[allow(unused_imports)]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum InspectorRequestPhase {
    #[serde(rename = "handoff")]
    Handoff,
    #[serde(rename = "request")]
    Request,
    #[serde(rename = "authentication")]
    Authentication,
    #[serde(rename = "response_body")]
    ResponseBody,
    #[serde(rename = "unknown")]
    Unknown,
}

impl ValidateContract for InspectorRequestPhase {
    fn validate_contract(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum InspectorDiagnosticFiltersModeValue {
    #[serde(rename = "raw")]
    Raw,
    #[serde(rename = "sampled")]
    Sampled,
}

impl ValidateContract for InspectorDiagnosticFiltersModeValue {
    fn validate_contract(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum InspectorDiagnosticFiltersDirectionValue {
    #[serde(rename = "forward")]
    Forward,
    #[serde(rename = "backward")]
    Backward,
}

impl ValidateContract for InspectorDiagnosticFiltersDirectionValue {
    fn validate_contract(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InspectorDiagnosticFilters {
    #[serde(rename = "node_id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    #[serde(rename = "tags")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(rename = "name_pattern")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name_pattern: Option<String>,
    #[serde(rename = "mime_type")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(rename = "metric_names")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_names: Option<Vec<String>>,
    #[serde(rename = "event_types")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_types: Option<Vec<String>>,
    #[serde(rename = "event_name")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_name: Option<String>,
    #[serde(rename = "mode")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<InspectorDiagnosticFiltersModeValue>,
    #[serde(rename = "direction")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<InspectorDiagnosticFiltersDirectionValue>,
    #[serde(rename = "limit")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    #[serde(rename = "max_points")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_points: Option<u64>,
    #[serde(rename = "has_cursor")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_cursor: Option<bool>,
    #[serde(rename = "truncated")]
    pub truncated: bool,
}

impl ValidateContract for InspectorDiagnosticFilters {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        if let Some(value) = self.node_id.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.node_id", path)));
            }
        }
        if let Some(value) = self.tags.as_ref() {
            if value.len() > 32 {
                return Err(format!("{} must contain at most 32 item(s)", &format!("{}.tags", path)));
            }
            for (index, item) in value.iter().enumerate() {
                let field_path = &format!("{}.tags", path);
                if item.chars().count() > 256 {
                    return Err(format!("{} must contain at most 256 character(s)", &format!("{}[{}]", field_path, index)));
                }
            }
        }
        if let Some(value) = self.name_pattern.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.name_pattern", path)));
            }
        }
        if let Some(value) = self.mime_type.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.mime_type", path)));
            }
        }
        if let Some(value) = self.metric_names.as_ref() {
            if value.len() > 32 {
                return Err(format!("{} must contain at most 32 item(s)", &format!("{}.metric_names", path)));
            }
            for (index, item) in value.iter().enumerate() {
                let field_path = &format!("{}.metric_names", path);
                if item.chars().count() > 256 {
                    return Err(format!("{} must contain at most 256 character(s)", &format!("{}[{}]", field_path, index)));
                }
            }
        }
        if let Some(value) = self.event_types.as_ref() {
            if value.len() > 32 {
                return Err(format!("{} must contain at most 32 item(s)", &format!("{}.event_types", path)));
            }
            for (index, item) in value.iter().enumerate() {
                let field_path = &format!("{}.event_types", path);
                if item.chars().count() > 256 {
                    return Err(format!("{} must contain at most 256 character(s)", &format!("{}[{}]", field_path, index)));
                }
            }
        }
        if let Some(value) = self.event_name.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.event_name", path)));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub enum InspectorRequestContextOperationValue {
    #[serde(rename = "query_events")]
    QueryEvents,
    #[serde(rename = "list_metric_series")]
    ListMetricSeries,
    #[serde(rename = "read_metric_points")]
    ReadMetricPoints,
    #[serde(rename = "search_artifacts")]
    SearchArtifacts,
    #[serde(rename = "get_artifact_meta")]
    GetArtifactMeta,
    #[serde(rename = "fetch_artifact")]
    FetchArtifact,
    #[serde(rename = "get_run_profile")]
    GetRunProfile,
}

impl ValidateContract for InspectorRequestContextOperationValue {
    fn validate_contract(&self, _path: &str) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InspectorRequestContext {
    #[serde(rename = "failure_id")]
    pub failure_id: String,
    #[serde(rename = "operation")]
    pub operation: InspectorRequestContextOperationValue,
    #[serde(rename = "bridge_request_id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bridge_request_id: Option<String>,
    #[serde(rename = "subscription_id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    #[serde(rename = "artifact_id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_id: Option<String>,
    #[serde(rename = "filters")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filters: Option<InspectorDiagnosticFilters>,
    #[serde(rename = "request_id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(rename = "route")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<String>,
    #[serde(rename = "phase")]
    pub phase: InspectorRequestPhase,
    #[serde(rename = "deadline_ms")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
    #[serde(rename = "queue_elapsed_ms")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_elapsed_ms: Option<u64>,
    #[serde(rename = "active_elapsed_ms")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_elapsed_ms: Option<u64>,
    #[serde(rename = "attempt")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u64>,
}

impl ValidateContract for InspectorRequestContext {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.failure_id;
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(format!("{} must be a UUID", &format!("{}.failure_id", path)));
            }
        }
        if let Some(value) = self.bridge_request_id.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.bridge_request_id", path)));
            }
        }
        if let Some(value) = self.subscription_id.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.subscription_id", path)));
            }
        }
        if let Some(value) = self.artifact_id.as_ref() {
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(format!("{} must be a UUID", &format!("{}.artifact_id", path)));
            }
        }
        if let Some(value) = self.filters.as_ref() {
            value.validate_contract(&format!("{}.filters", path))?;
        }
        if let Some(value) = self.request_id.as_ref() {
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(format!("{} must be a UUID", &format!("{}.request_id", path)));
            }
        }
        if let Some(value) = self.route.as_ref() {
            if value.chars().count() > 256 {
                return Err(format!("{} must contain at most 256 character(s)", &format!("{}.route", path)));
            }
        }
        {
            let value = &self.phase;
            value.validate_contract(&format!("{}.phase", path))?;
        }
        if let Some(value) = self.attempt.as_ref() {
            if *value < 1 {
                return Err(format!("{} must be at least 1", &format!("{}.attempt", path)));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InspectorRunContext {
    #[serde(rename = "id")]
    pub id: String,
    #[serde(rename = "run_number")]
    pub run_number: i64,
    #[serde(rename = "name")]
    pub name: String,
    #[serde(rename = "branch")]
    pub branch: RequiredNullable<String>,
    #[serde(rename = "status")]
    pub status: String,
}

impl ValidateContract for InspectorRunContext {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.id;
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(format!("{} must be a UUID", &format!("{}.id", path)));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricSeriesKey {
    #[serde(rename = "run_id")]
    pub run_id: String,
    #[serde(rename = "node_id")]
    pub node_id: RequiredNullable<String>,
    #[serde(rename = "name")]
    pub name: String,
}

impl ValidateContract for MetricSeriesKey {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.run_id;
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(format!("{} must be a UUID", &format!("{}.run_id", path)));
            }
        }
        {
            let value = &self.name;
            if value.chars().count() < 1 {
                return Err(format!("{} must contain at least 1 character(s)", &format!("{}.name", path)));
            }
            if value.chars().count() > 255 {
                return Err(format!("{} must contain at most 255 character(s)", &format!("{}.name", path)));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricPoint {
    #[serde(rename = "event_id")]
    pub event_id: String,
    #[serde(rename = "run_sequence")]
    pub run_sequence: String,
    #[serde(rename = "execution_attempt_id")]
    pub execution_attempt_id: RequiredNullable<String>,
    #[serde(rename = "value")]
    pub value: f64,
    #[serde(rename = "step")]
    pub step: RequiredNullable<f64>,
    #[serde(rename = "created_at")]
    pub created_at: String,
}

impl ValidateContract for MetricPoint {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        if let Some(value) = self.execution_attempt_id.0.as_ref() {
            if uuid::Uuid::parse_str(value).is_err() {
                return Err(format!("{} must be a UUID", &format!("{}.execution_attempt_id", path)));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricSeriesSummary {
    #[serde(rename = "key")]
    pub key: MetricSeriesKey,
    #[serde(rename = "point_count")]
    pub point_count: u64,
    #[serde(rename = "first")]
    pub first: MetricPoint,
    #[serde(rename = "latest")]
    pub latest: MetricPoint,
}

impl ValidateContract for MetricSeriesSummary {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.key;
            value.validate_contract(&format!("{}.key", path))?;
        }
        {
            let value = &self.point_count;
            if *value < 1 {
                return Err(format!("{} must be at least 1", &format!("{}.point_count", path)));
            }
        }
        {
            let value = &self.first;
            value.validate_contract(&format!("{}.first", path))?;
        }
        {
            let value = &self.latest;
            value.validate_contract(&format!("{}.latest", path))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricSeriesListResult {
    #[serde(rename = "series")]
    pub series: Vec<MetricSeriesSummary>,
    #[serde(rename = "next_cursor")]
    pub next_cursor: RequiredNullable<String>,
}

impl ValidateContract for MetricSeriesListResult {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.series;
            for (index, item) in value.iter().enumerate() {
                let field_path = &format!("{}.series", path);
                item.validate_contract(&format!("{}[{}]", field_path, index))?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MetricPointPage {
    #[serde(rename = "series")]
    pub series: MetricSeriesKey,
    #[serde(rename = "points")]
    pub points: Vec<MetricPoint>,
    #[serde(rename = "snapshot_upper_sequence")]
    pub snapshot_upper_sequence: String,
    #[serde(rename = "source_point_count")]
    pub source_point_count: u64,
    #[serde(rename = "sampled")]
    pub sampled: bool,
    #[serde(rename = "has_more")]
    pub has_more: bool,
    #[serde(rename = "next_cursor")]
    pub next_cursor: RequiredNullable<String>,
}

impl ValidateContract for MetricPointPage {
    fn validate_contract(&self, path: &str) -> Result<(), String> {
        let _ = path;
        {
            let value = &self.series;
            value.validate_contract(&format!("{}.series", path))?;
        }
        {
            let value = &self.points;
            for (index, item) in value.iter().enumerate() {
                let field_path = &format!("{}.points", path);
                item.validate_contract(&format!("{}[{}]", field_path, index))?;
            }
        }
        Ok(())
    }
}
