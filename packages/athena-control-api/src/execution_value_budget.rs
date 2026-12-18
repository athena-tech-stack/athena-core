//! One server-side inline budget for admission and publication planning.
//! Only reference-free JSON subtrees may spill; typed references retain identity.

use athena_core_control::{
    logical_value::{BlobRef, EncodedValueBody, LogicalValue},
    runtime_input::RuntimeInput,
};
use prost::Message;
use sha2::{Digest, Sha256};

const MAX_INLINE_BYTES: usize = athena_proto::transport::EXECUTION_INLINE_VALUE_BYTES;

fn framed(size: usize) -> usize {
    let mut remaining = size;
    let mut length_bytes = 1;
    while remaining >= 128 {
        remaining >>= 7;
        length_bytes += 1;
    }
    size.saturating_add(length_bytes + 1)
}

fn inline_value_bytes(value: &LogicalValue) -> usize {
    match value {
        LogicalValue::Null | LogicalValue::Bool(_) => 2,
        LogicalValue::String(value) | LogicalValue::Integer(value) => framed(value.len()),
        LogicalValue::Float(_) => 9,
        LogicalValue::InlineBytes(_)
        | LogicalValue::Encoded(athena_core_control::logical_value::EncodedValue {
            body: EncodedValueBody::InlineBytes(_),
            ..
        }) => crate::workflow_contract::encode_logical_value(value).encoded_len(),
        LogicalValue::BlobRef(_)
        | LogicalValue::ArtifactRef(_)
        | LogicalValue::ListRef(_)
        | LogicalValue::Encoded(_) => 0,
        LogicalValue::List(items) => framed(items.iter().fold(0usize, |size, item| {
            size.saturating_add(framed(inline_value_bytes(item)))
        })),
        LogicalValue::Object(fields) => framed(fields.iter().fold(0usize, |size, field| {
            size.saturating_add(framed(
                framed(field.name.len()).saturating_add(framed(inline_value_bytes(&field.value))),
            ))
        })),
    }
}

fn inline_input_bytes(input: &RuntimeInput) -> usize {
    match input {
        RuntimeInput::NewValue(value) => inline_value_bytes(value),
        RuntimeInput::ExistingExecutionOutput(_) => 0,
        RuntimeInput::List(items) => framed(items.iter().fold(0usize, |size, item| {
            size.saturating_add(framed(inline_input_bytes(item)))
        })),
        RuntimeInput::Object(fields) => framed(fields.iter().fold(0usize, |size, (name, item)| {
            size.saturating_add(framed(
                framed(name.len()).saturating_add(framed(inline_input_bytes(item))),
            ))
        })),
    }
}

pub(crate) fn validate<'a>(
    inputs: impl IntoIterator<Item = &'a RuntimeInput>,
) -> Result<(), String> {
    let mut remaining = MAX_INLINE_BYTES;
    for input in inputs {
        let size = inline_input_bytes(input);
        if size > remaining {
            return Err(format!(
                "execution inputs exceed the {MAX_INLINE_BYTES}-byte inline budget"
            ));
        }
        remaining -= size;
    }
    Ok(())
}

/// A JSON subtree selected for managed publication. Path is relative to one
/// output and uses escaped JSON Pointer segments, exactly like ownership rows.
pub(crate) struct JsonSpill {
    pub path: String,
    pub blob: BlobRef,
    pub bytes: Vec<u8>,
}

pub(crate) struct InlineBudget {
    remaining: usize,
}

impl Default for InlineBudget {
    fn default() -> Self {
        Self {
            remaining: MAX_INLINE_BYTES,
        }
    }
}

fn reference_free_json(value: &LogicalValue) -> bool {
    match value {
        LogicalValue::Null
        | LogicalValue::Bool(_)
        | LogicalValue::Integer(_)
        | LogicalValue::Float(_)
        | LogicalValue::String(_) => true,
        LogicalValue::List(items) => items.iter().all(reference_free_json),
        LogicalValue::Object(fields) => {
            fields.iter().all(|field| reference_free_json(&field.value))
        }
        _ => false,
    }
}

impl InlineBudget {
    /// Mutate the planned representation before any network or persistence work.
    /// All inline values in this publication share the same allowance.
    pub(crate) fn plan(&mut self, value: &mut LogicalValue) -> Result<Vec<JsonSpill>, String> {
        value.validate("output")?;
        let mut spills = Vec::new();
        self.select(value, "", &mut spills)?;
        Ok(spills)
    }

    fn select(
        &mut self,
        value: &mut LogicalValue,
        path: &str,
        spills: &mut Vec<JsonSpill>,
    ) -> Result<(), String> {
        let size = inline_value_bytes(value);
        if reference_free_json(value) {
            if size <= self.remaining {
                self.remaining -= size;
            } else {
                let bytes = serde_json::to_vec(&value.to_exact_json()?)
                    .map_err(|error| error.to_string())?;
                let digest = format!("{:x}", Sha256::digest(&bytes));
                let blob = BlobRef {
                    blob_id: format!("sha256:{digest}"),
                    content_digest: digest,
                    size_bytes: bytes.len() as u64,
                    media_type: Some("application/json".into()),
                    codec: Some("json".into()),
                };
                *value = LogicalValue::BlobRef(blob.clone());
                spills.push(JsonSpill {
                    path: path.into(),
                    blob,
                    bytes,
                });
            }
            return Ok(());
        }
        let children_size = match value {
            LogicalValue::List(items) => items.iter().map(inline_value_bytes).sum(),
            LogicalValue::Object(fields) => fields
                .iter()
                .map(|field| inline_value_bytes(&field.value))
                .sum(),
            _ => 0,
        };
        // Container framing and explicit inline payloads cannot be spilled
        // without erasing typed reference identity.
        self.remaining = self
            .remaining
            .checked_sub(size - children_size)
            .ok_or_else(|| {
                "Execution value structure exceeds the inline byte budget".to_string()
            })?;
        match value {
            LogicalValue::List(items) => {
                for (index, item) in items.iter_mut().enumerate() {
                    self.select(item, &format!("{path}/{index}"), spills)?;
                }
            }
            LogicalValue::Object(fields) => {
                for field in fields {
                    let segment = field.name.replace('~', "~0").replace('/', "~1");
                    self.select(&mut field.value, &format!("{path}/{segment}"), spills)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::logical_value::{BlobRef, InlineBytes};

    #[test]
    fn individually_valid_children_spill_as_one_json_aggregate() {
        let child = LogicalValue::String("x".repeat(800 * 1024));
        assert!(validate([&RuntimeInput::NewValue(child.clone())]).is_ok());
        let mut aggregate = LogicalValue::List(vec![child; 6]);
        let expected = aggregate.to_exact_json().unwrap();
        let spills = InlineBudget::default().plan(&mut aggregate).unwrap();
        assert_eq!(spills.len(), 1);
        assert_eq!(spills[0].path, "");
        assert_eq!(aggregate, LogicalValue::BlobRef(spills[0].blob.clone()));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&spills[0].bytes).unwrap(),
            expected
        );
        assert!(crate::workflow_contract::encode_logical_value(&aggregate).encoded_len() < 1024);
    }

    #[test]
    fn planner_shares_the_inline_budget_and_preserves_references() {
        use athena_core_control::logical_value::ObjectField;
        let reference = LogicalValue::BlobRef(BlobRef {
            blob_id: format!("sha256:{}", "ab".repeat(32)),
            content_digest: "ab".repeat(32),
            size_bytes: u64::MAX,
            media_type: None,
            codec: Some("pickle".into()),
        });
        let mut value = LogicalValue::Object(vec![
            ObjectField {
                name: "a/b~c".into(),
                value: LogicalValue::String("x".repeat(MAX_INLINE_BYTES)),
            },
            ObjectField {
                name: "reference".into(),
                value: reference.clone(),
            },
        ]);
        let spills = InlineBudget::default().plan(&mut value).unwrap();
        assert_eq!(spills.len(), 1);
        assert_eq!(spills[0].path, "/a~1b~0c");
        let LogicalValue::Object(fields) = value else {
            panic!("expected object")
        };
        assert_eq!(fields[1].value, reference);

        let mut budget = InlineBudget::default();
        let mut first = LogicalValue::String("x".repeat(700 * 1024));
        let mut second = first.clone();
        assert!(budget.plan(&mut first).unwrap().is_empty());
        assert_eq!(budget.plan(&mut second).unwrap().len(), 1);
    }

    #[test]
    fn inline_budget_is_cumulative_and_references_do_not_spend_payload_bytes() {
        let half = MAX_INLINE_BYTES / 2;
        let bytes = || {
            RuntimeInput::NewValue(LogicalValue::InlineBytes(InlineBytes {
                data: vec![0; half],
                media_type: None,
            }))
        };
        assert!(validate([&bytes()]).is_ok());
        assert!(validate([&bytes(), &bytes()]).is_err());

        let text = RuntimeInput::NewValue(LogicalValue::String("x".repeat(half)));
        assert!(validate([&text, &text]).is_err());

        let reference = RuntimeInput::NewValue(LogicalValue::BlobRef(BlobRef {
            blob_id: "upload".into(),
            content_digest: "a".repeat(64),
            size_bytes: u64::MAX,
            media_type: None,
            codec: Some("bytes".into()),
        }));
        assert!(validate([&reference]).is_ok());
    }
}
