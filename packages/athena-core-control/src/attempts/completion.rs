use super::*;
use crate::logical_value::LogicalValue;
use crate::workflow_model::{WorkflowIr, WorkflowValidationMode};

/// The only two successful outcomes an executing block can publish.
///
/// This is the language-neutral domain form of the generated Block API
/// contract. Bindings may use local handles while the block is running, but
/// only concrete declared outputs or one closed runtime expansion cross this
/// boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlockCompletion {
    Outputs {
        outputs: BTreeMap<String, LogicalValue>,
    },
    Expansion {
        ir: WorkflowIr,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("block completion does not match the canonical contract: {detail}")]
pub struct BlockCompletionError {
    detail: String,
}

impl BlockCompletion {
    pub fn from_value(value: &Value) -> Result<Self, BlockCompletionError> {
        let completion: Self =
            serde_json::from_value(value.clone()).map_err(|error| BlockCompletionError {
                detail: error.to_string(),
            })?;
        completion.validate()?;
        Ok(completion)
    }

    pub fn into_value(self) -> Value {
        serde_json::to_value(self).expect("serializing the canonical block completion cannot fail")
    }

    pub fn validate(&self) -> Result<(), BlockCompletionError> {
        let output_names: Vec<&str> = match self {
            Self::Outputs { outputs } => {
                for (name, value) in outputs {
                    value
                        .validate(&format!("outputs.{name}"))
                        .map_err(|detail| BlockCompletionError { detail })?;
                }
                outputs.keys().map(String::as_str).collect()
            }
            Self::Expansion { ir } => {
                ir.validate(
                    WorkflowValidationMode::AdaptiveComplete,
                    Vec::<String>::new(),
                )
                .map_err(|detail| BlockCompletionError { detail })?;
                ir.try_visit_expressions(&mut |expression| {
                    let crate::workflow_model::ValueExpression::Literal(value) = expression else {
                        return Ok(());
                    };
                    validate_adaptive_literal(value)
                })
                .map_err(|detail| BlockCompletionError { detail })?;
                ir.outputs
                    .iter()
                    .map(|output| output.name.as_str())
                    .collect()
            }
        };
        if output_names.iter().any(|name| name.trim().is_empty()) {
            return Err(BlockCompletionError {
                detail: "output names must be non-empty".to_string(),
            });
        }
        Ok(())
    }

    pub fn outputs(&self) -> Option<&BTreeMap<String, LogicalValue>> {
        match self {
            Self::Outputs { outputs } => Some(outputs),
            Self::Expansion { .. } => None,
        }
    }

    pub fn output_names(&self) -> BTreeSet<String> {
        match self {
            Self::Outputs { outputs } => outputs.keys().cloned().collect(),
            Self::Expansion { ir } => ir
                .outputs
                .iter()
                .map(|output| output.name.clone())
                .collect(),
        }
    }

    pub fn is_expansion(&self) -> bool {
        matches!(self, Self::Expansion { .. })
    }
}

/// Adaptive completion is a durable executor boundary, not a general Value
/// archive. Byte-bearing values must first be published as one immutable
/// execution output so admission can authorize and retain their exact
/// lineage. The resulting BlobRef is atomically rewritten to an
/// ExecutionOutputReference by the callback store before the expansion is
/// persisted.
fn validate_adaptive_literal(value: &crate::logical_value::LogicalValue) -> Result<(), String> {
    match value {
        LogicalValue::InlineBytes(_) | LogicalValue::Encoded(_) | LogicalValue::ListRef(_) => {
            Err("adaptive expansion indirect values must reference a durable output".to_string())
        }
        LogicalValue::List(values) => {
            for value in values {
                validate_adaptive_literal(value)?;
            }
            Ok(())
        }
        LogicalValue::Object(fields) => {
            for field in fields {
                validate_adaptive_literal(&field.value)?;
            }
            Ok(())
        }
        LogicalValue::Null
        | LogicalValue::Bool(_)
        | LogicalValue::String(_)
        | LogicalValue::Integer(_)
        | LogicalValue::Float(_)
        | LogicalValue::BlobRef(_)
        | LogicalValue::ArtifactRef(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        logical_value::{EncodedValue, EncodedValueBody, InlineBytes, ListRef, LogicalValue},
        workflow_model::{NamedValueExpression, ValueExpression, WorkflowIr},
    };
    use serde_json::json;

    #[test]
    fn parses_the_closed_completion_union() {
        assert!(matches!(
            BlockCompletion::from_value(&json!({
                "kind": "outputs",
                "outputs": {"result": {"kind": "bool", "value": true}}
            }))
            .unwrap(),
            BlockCompletion::Outputs { .. }
        ));
        assert!(matches!(
            BlockCompletion::from_value(&json!({
                "kind": "expansion",
                "ir": {"nodes": [], "outputs": []}
            }))
            .unwrap(),
            BlockCompletion::Expansion { .. }
        ));
    }

    #[test]
    fn rejects_mixed_or_open_completion_shapes() {
        for invalid in [
            json!({"kind": "outputs", "outputs": {}, "graph": {"nodes": []}}),
            json!({"kind": "expansion", "ir": {"nodes": [], "outputs": []}, "extra": true}),
            json!({"kind": "expansion", "graph": {"nodes": []}, "outputs": {}}),
            json!({"kind": "other", "outputs": {}}),
        ] {
            assert!(BlockCompletion::from_value(&invalid).is_err());
        }
    }

    #[test]
    fn rejects_indirect_adaptive_literals_at_completion_admission() {
        for value in [
            LogicalValue::InlineBytes(InlineBytes {
                data: vec![1, 2, 3],
                media_type: Some("application/octet-stream".to_string()),
            }),
            LogicalValue::Encoded(EncodedValue {
                codec: "custom".to_string(),
                body: EncodedValueBody::InlineBytes(vec![1, 2, 3]),
                media_type: None,
                schema_uri: None,
            }),
            LogicalValue::ListRef(ListRef {
                execution_output_id: uuid::Uuid::new_v4(),
                item_count: 1,
            }),
        ] {
            let completion = BlockCompletion::Expansion {
                ir: WorkflowIr {
                    nodes: Vec::new(),
                    outputs: vec![NamedValueExpression {
                        name: "result".to_string(),
                        value: ValueExpression::Literal(LogicalValue::List(vec![value])),
                    }],
                },
            };
            assert!(completion
                .validate()
                .unwrap_err()
                .to_string()
                .contains("must reference a durable output"));
        }
    }
}
