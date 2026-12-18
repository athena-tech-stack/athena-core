//! Transport-neutral logical values used by workflow and discovery semantics.
//!
//! Protobuf owns the cross-process encoding, while this module owns the native
//! representation used by the Rust semantic core. Object fields are stored in
//! authored order and duplicate names are rejected. Integers are retained as
//! canonical, arbitrary-precision decimal text.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineBytes {
    #[serde(with = "base64_bytes")]
    pub data: Vec<u8>,
    pub media_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub blob_id: String,
    pub content_digest: String,
    pub size_bytes: u64,
    pub media_type: Option<String>,
    pub codec: Option<String>,
}

impl BlobRef {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        require_text(&self.blob_id, &format!("{scope}.blob_id"))?;
        require_text(&self.content_digest, &format!("{scope}.content_digest"))?;
        validate_optional_text(self.media_type.as_deref(), &format!("{scope}.media_type"))?;
        validate_optional_text(self.codec.as_deref(), &format!("{scope}.codec"))
    }
}

/// An immutable ordered list stored in bounded pages owned by this output.
/// Identity is retained through ordinary output relationships, including reuse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListRef {
    pub execution_output_id: uuid::Uuid,
    pub item_count: u64,
}

impl ListRef {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        if self.execution_output_id.is_nil() {
            return Err(format!("{scope}.execution_output_id must be non-nil"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub artifact_id: String,
    pub name: Option<String>,
    pub external_uri: Option<String>,
    pub content: Option<BlobRef>,
}

impl ArtifactRef {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        require_text(&self.artifact_id, &format!("{scope}.artifact_id"))?;
        validate_optional_text(self.name.as_deref(), &format!("{scope}.name"))?;
        validate_optional_text(
            self.external_uri.as_deref(),
            &format!("{scope}.external_uri"),
        )?;
        if let Some(content) = &self.content {
            content.validate(&format!("{scope}.content"))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum EncodedValueBody {
    InlineBytes(#[serde(with = "base64_bytes")] Vec<u8>),
    Blob(BlobRef),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncodedValue {
    pub codec: String,
    pub body: EncodedValueBody,
    pub media_type: Option<String>,
    pub schema_uri: Option<String>,
}

impl EncodedValue {
    pub fn validate(&self, scope: &str) -> Result<(), String> {
        require_text(&self.codec, &format!("{scope}.codec"))?;
        validate_optional_text(self.media_type.as_deref(), &format!("{scope}.media_type"))?;
        validate_optional_text(self.schema_uri.as_deref(), &format!("{scope}.schema_uri"))?;
        if let EncodedValueBody::Blob(blob) = &self.body {
            blob.validate(&format!("{scope}.body.blob"))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ObjectField {
    pub name: String,
    pub value: LogicalValue,
}

/// Athena's logical value, independent of every transport and persistence
/// representation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum LogicalValue {
    Null,
    Bool(bool),
    String(String),
    Integer(String),
    Float(f64),
    InlineBytes(InlineBytes),
    BlobRef(BlobRef),
    ArtifactRef(ArtifactRef),
    List(Vec<LogicalValue>),
    ListRef(ListRef),
    Object(Vec<ObjectField>),
    Encoded(EncodedValue),
}

impl LogicalValue {
    /// Whether resolving this value depends on retained storage identities.
    pub fn has_durable_references(&self) -> bool {
        match self {
            Self::ArtifactRef(_) | Self::BlobRef(_) | Self::ListRef(_) => true,
            Self::List(items) => items.iter().any(Self::has_durable_references),
            Self::Object(fields) => fields
                .iter()
                .any(|field| field.value.has_durable_references()),
            Self::Encoded(encoded) => matches!(encoded.body, EncodedValueBody::Blob(_)),
            Self::Null
            | Self::Bool(_)
            | Self::String(_)
            | Self::Integer(_)
            | Self::Float(_)
            | Self::InlineBytes(_) => false,
        }
    }

    pub fn integer(value: impl Into<String>) -> Result<Self, String> {
        let value = value.into();
        validate_integer_decimal(&value, "integer")?;
        Ok(Self::Integer(value))
    }

    pub fn object(fields: Vec<ObjectField>) -> Result<Self, String> {
        validate_named_values(fields.iter().map(|field| field.name.as_str()), "object")?;
        let value = Self::Object(fields);
        value.validate("value")?;
        Ok(value)
    }

    pub fn validate(&self, scope: &str) -> Result<(), String> {
        match self {
            Self::Null | Self::Bool(_) | Self::String(_) => Ok(()),
            Self::Integer(value) => validate_integer_decimal(value, scope),
            Self::Float(value) if value.is_finite() => Ok(()),
            Self::Float(_) => Err(format!("{scope} must be a finite floating-point value")),
            Self::InlineBytes(bytes) => {
                validate_optional_text(bytes.media_type.as_deref(), &format!("{scope}.media_type"))
            }
            Self::BlobRef(reference) => reference.validate(scope),
            Self::ArtifactRef(reference) => reference.validate(scope),
            Self::ListRef(reference) => reference.validate(scope),
            Self::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    item.validate(&format!("{scope}[{index}]"))?;
                }
                Ok(())
            }
            Self::Object(fields) => {
                validate_named_values(fields.iter().map(|field| field.name.as_str()), scope)?;
                for field in fields {
                    field.value.validate(&format!("{scope}.{}", field.name))?;
                }
                Ok(())
            }
            Self::Encoded(encoded) => encoded.validate(scope),
        }
    }

    /// Collect exact retained-output identities without walking stored list pages.
    pub fn collect_execution_output_references(
        &self,
        path: &str,
        sources: &mut std::collections::BTreeMap<String, uuid::Uuid>,
    ) {
        match self {
            Self::ListRef(reference) => {
                sources.insert(path.into(), reference.execution_output_id);
            }
            Self::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    item.collect_execution_output_references(&format!("{path}/{index}"), sources);
                }
            }
            Self::Object(fields) => {
                for field in fields {
                    let segment = field.name.replace('~', "~0").replace('/', "~1");
                    field
                        .value
                        .collect_execution_output_references(&format!("{path}/{segment}"), sources);
                }
            }
            _ => {}
        }
    }

    /// Control values can participate in workflow expressions. Bulk inline
    /// bytes and ecosystem-owned encoded documents are deliberately excluded.
    /// Stored references are hydrated only within the control byte budget.
    pub fn is_control_value(&self) -> bool {
        match self {
            Self::InlineBytes(_) | Self::Encoded(_) => false,
            Self::List(items) => items.iter().all(Self::is_control_value),
            Self::Object(fields) => fields.iter().all(|field| field.value.is_control_value()),
            _ => true,
        }
    }

    /// Whether complete discovery may lower this value into the surviving
    /// executor boundary without private byte/storage state. Artifact identity
    /// is sufficient on its own; attached blob content is not scanner-owned.
    pub fn is_discovery_executor_materializable(&self) -> bool {
        match self {
            Self::Null | Self::Bool(_) | Self::String(_) | Self::Integer(_) | Self::Float(_) => {
                true
            }
            Self::ArtifactRef(reference) => reference.content.is_none(),
            Self::List(items) => items.iter().all(Self::is_discovery_executor_materializable),
            Self::Object(fields) => fields
                .iter()
                .all(|field| field.value.is_discovery_executor_materializable()),
            Self::InlineBytes(_) | Self::BlobRef(_) | Self::ListRef(_) | Self::Encoded(_) => false,
        }
    }

    /// Adaptive Workflow IR may identify an artifact, but attached content is
    /// not independently authorized or preserved by that contract. Callers
    /// must reference the canonical ExecutionOutput for reusable bytes.
    pub fn reject_attached_artifact_content(&self, scope: &str) -> Result<(), String> {
        match self {
            Self::ArtifactRef(reference) if reference.content.is_some() => Err(format!(
                "{scope} ArtifactRef.content is not supported; reference the canonical ExecutionOutput instead"
            )),
            Self::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    item.reject_attached_artifact_content(&format!("{scope}[{index}]"))?;
                }
                Ok(())
            }
            Self::Object(fields) => {
                for field in fields {
                    field
                        .value
                        .reject_attached_artifact_content(&format!("{scope}.{}", field.name))?;
                }
                Ok(())
            }
            Self::Null
            | Self::Bool(_)
            | Self::String(_)
            | Self::Integer(_)
            | Self::Float(_)
            | Self::InlineBytes(_)
            | Self::BlobRef(_)
            | Self::ArtifactRef(_)
            | Self::Encoded(_)
            | Self::ListRef(_) => Ok(()),
        }
    }

    /// Decode an intentionally JSON-native logical value. This is for exact
    /// JSON envelopes, not for workflow/discovery wire messages. Marker
    /// objects are ordinary objects; BlobRef and ArtifactRef must arrive as
    /// their typed variants at the transport boundary.
    pub fn from_exact_json(value: &Value) -> Result<Self, String> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Bool(value) => Ok(Self::Bool(*value)),
            Value::String(value) => Ok(Self::String(value.clone())),
            Value::Number(value) => {
                let text = value.to_string();
                if text.contains(['.', 'e', 'E']) {
                    let value = text
                        .parse::<f64>()
                        .map_err(|_| format!("invalid JSON number '{text}'"))?;
                    if !value.is_finite() {
                        return Err("JSON number must be finite".to_string());
                    }
                    Ok(Self::Float(value))
                } else {
                    validate_integer_decimal(&text, "JSON integer")?;
                    Ok(Self::Integer(text))
                }
            }
            Value::Array(items) => items
                .iter()
                .map(Self::from_exact_json)
                .collect::<Result<Vec<_>, _>>()
                .map(Self::List),
            Value::Object(items) => {
                let fields = items
                    .iter()
                    .map(|(name, value)| {
                        Ok(ObjectField {
                            name: name.clone(),
                            value: Self::from_exact_json(value)?,
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                Self::object(fields)
            }
        }
    }

    /// Encode only values that are exactly representable as JSON. Typed byte,
    /// blob, artifact, and encoded-document variants never become marker
    /// objects.
    pub fn to_exact_json(&self) -> Result<Value, String> {
        match self {
            Self::Null => Ok(Value::Null),
            Self::Bool(value) => Ok(Value::Bool(*value)),
            Self::String(value) => Ok(Value::String(value.clone())),
            Self::Integer(value) => serde_json::from_str(value)
                .map_err(|error| format!("cannot encode integer '{value}' as JSON: {error}")),
            Self::Float(value) => serde_json::Number::from_f64(*value)
                .map(Value::Number)
                .ok_or_else(|| "cannot encode non-finite float as JSON".to_string()),
            Self::List(items) => items
                .iter()
                .map(Self::to_exact_json)
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            Self::Object(fields) => {
                let mut object = serde_json::Map::new();
                for field in fields {
                    object.insert(field.name.clone(), field.value.to_exact_json()?);
                }
                Ok(Value::Object(object))
            }
            Self::InlineBytes(_)
            | Self::BlobRef(_)
            | Self::ArtifactRef(_)
            | Self::ListRef(_)
            | Self::Encoded(_) => {
                Err("typed logical value is not representable as exact JSON".to_string())
            }
        }
    }
}

pub fn validate_integer_decimal(value: &str, scope: &str) -> Result<(), String> {
    let bytes = value.as_bytes();
    if bytes.is_empty() {
        return Err(format!("{scope} integer decimal must not be empty"));
    }
    let digits = if bytes[0] == b'-' {
        if bytes.len() == 1 {
            return Err(format!("{scope} integer decimal must contain digits"));
        }
        &bytes[1..]
    } else {
        bytes
    };
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(format!(
            "{scope} integer decimal must contain only an optional '-' and ASCII digits"
        ));
    }
    if digits.len() > 1 && digits[0] == b'0' {
        return Err(format!(
            "{scope} integer decimal must use canonical spelling without leading zeroes"
        ));
    }
    if bytes[0] == b'-' && digits == b"0" {
        return Err(format!(
            "{scope} integer decimal must use canonical zero spelling"
        ));
    }
    Ok(())
}

fn require_text(value: &str, scope: &str) -> Result<(), String> {
    if value.is_empty() || value.trim() != value || value.contains('\0') {
        Err(format!("{scope} must be non-empty and normalized"))
    } else {
        Ok(())
    }
}

fn validate_optional_text(value: Option<&str>, scope: &str) -> Result<(), String> {
    if value.is_some_and(|value| value.is_empty() || value.trim() != value || value.contains('\0'))
    {
        Err(format!(
            "{scope} must be non-empty and normalized when present"
        ))
    } else {
        Ok(())
    }
}

/// Validate ordered field names shared by logical values and runtime inputs.
pub fn validate_named_values<'a>(
    names: impl Iterator<Item = &'a str>,
    scope: &str,
) -> Result<(), String> {
    let mut seen = BTreeSet::new();
    for name in names {
        require_text(name, &format!("{scope} field name"))?;
        if !seen.insert(name) {
            return Err(format!("{scope} contains duplicate field '{name}'"));
        }
    }
    Ok(())
}

mod base64_bytes {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use serde::{de::Error as _, Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = String::deserialize(deserializer)?;
        STANDARD.decode(encoded).map_err(D::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arbitrary_precision_integers_remain_decimal_text() {
        let text = "12345678901234567890123456789012345678901234567890";
        let json: Value = serde_json::from_str(text).expect("arbitrary precision JSON");
        let value = LogicalValue::from_exact_json(&json).expect("logical integer");
        assert_eq!(value, LogicalValue::Integer(text.to_string()));
        assert_eq!(value.to_exact_json().expect("JSON").to_string(), text);
    }

    #[test]
    fn canonical_integer_spelling_is_strict() {
        for invalid in ["", "+1", "01", "-0", "1.0", " 1"] {
            assert!(
                validate_integer_decimal(invalid, "value").is_err(),
                "{invalid}"
            );
        }
        for valid in ["0", "1", "-1", "999999999999999999999999999"] {
            validate_integer_decimal(valid, "value").expect(valid);
        }
    }

    #[test]
    fn object_order_is_retained_and_duplicates_fail() {
        let value = LogicalValue::object(vec![
            ObjectField {
                name: "z".to_string(),
                value: LogicalValue::Null,
            },
            ObjectField {
                name: "a".to_string(),
                value: LogicalValue::Bool(true),
            },
        ])
        .expect("ordered object");
        let LogicalValue::Object(fields) = value else {
            panic!("expected object");
        };
        assert_eq!(
            fields
                .iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            ["z", "a"]
        );

        assert!(LogicalValue::object(vec![
            ObjectField {
                name: "x".into(),
                value: LogicalValue::Null
            },
            ObjectField {
                name: "x".into(),
                value: LogicalValue::Null
            },
        ])
        .is_err());
    }

    #[test]
    fn typed_references_never_turn_into_json_markers() {
        let reference = LogicalValue::BlobRef(BlobRef {
            blob_id: "blob-1".into(),
            content_digest: "sha256:abc".into(),
            size_bytes: 12,
            media_type: None,
            codec: None,
        });
        assert!(reference.to_exact_json().is_err());
        let marker = serde_json::json!({"__data_ref__": true, "storage_key": "secret"});
        assert!(matches!(
            LogicalValue::from_exact_json(&marker).unwrap(),
            LogicalValue::Object(_)
        ));
    }
}
