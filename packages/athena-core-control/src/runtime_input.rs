//! Recursive execution inputs shared by Run launches and same-Run calls.
//! References carry identity only; admission resolves their server-owned values.

use crate::logical_value::{validate_named_values, LogicalValue};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum RuntimeInput {
    NewValue(LogicalValue),
    ExistingExecutionOutput(Uuid),
    List(Vec<RuntimeInput>),
    Object(Vec<(String, RuntimeInput)>),
}

impl RuntimeInput {
    /// Includes direct artifact/blob/list references nested inside a new value.
    pub fn has_durable_references(&self) -> bool {
        match self {
            Self::ExistingExecutionOutput(_) => true,
            Self::NewValue(value) => value.has_durable_references(),
            Self::List(items) => items.iter().any(Self::has_durable_references),
            Self::Object(fields) => fields
                .iter()
                .any(|(_, value)| value.has_durable_references()),
        }
    }

    pub fn expression(&self) -> crate::workflow_model::ValueExpression {
        use crate::workflow_model::{NamedValueExpression, ValueExpression};
        match self {
            Self::NewValue(value) => ValueExpression::Literal(value.clone()),
            Self::ExistingExecutionOutput(id) => ValueExpression::ExecutionOutputReference(*id),
            Self::List(items) => {
                ValueExpression::List(items.iter().map(Self::expression).collect())
            }
            Self::Object(fields) => ValueExpression::Object(
                fields
                    .iter()
                    .map(|(name, value)| NamedValueExpression {
                        name: name.clone(),
                        value: value.expression(),
                    })
                    .collect(),
            ),
        }
    }

    pub fn validate(&self, scope: &str) -> Result<(), String> {
        match self {
            Self::NewValue(value) => value.validate(scope),
            Self::ExistingExecutionOutput(id) if id.is_nil() => Err(format!(
                "{scope} must not reference the nil execution-output UUID"
            )),
            Self::ExistingExecutionOutput(_) => Ok(()),
            Self::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    item.validate(&format!("{scope}[{index}]"))?;
                }
                Ok(())
            }
            Self::Object(fields) => {
                validate_named_values(fields.iter().map(|(name, _)| name.as_str()), scope)?;
                for (name, value) in fields {
                    value.validate(&format!("{scope}.{name}"))?;
                }
                Ok(())
            }
        }
    }

    pub fn collect_execution_output_references(
        &self,
        path: &str,
        sources: &mut BTreeMap<String, Uuid>,
    ) {
        match self {
            RuntimeInput::ExistingExecutionOutput(id) => {
                sources.insert(path.into(), *id);
            }
            RuntimeInput::List(items) => {
                for (index, item) in items.iter().enumerate() {
                    item.collect_execution_output_references(&format!("{path}/{index}"), sources);
                }
            }
            RuntimeInput::Object(fields) => {
                for (name, item) in fields {
                    let segment = name.replace('~', "~0").replace('/', "~1");
                    item.collect_execution_output_references(&format!("{path}/{segment}"), sources);
                }
            }
            RuntimeInput::NewValue(value) => {
                value.collect_execution_output_references(path, sources)
            }
        }
    }

    pub fn collect_execution_output_ids(&self, output_ids: &mut BTreeSet<Uuid>) {
        match self {
            Self::ExistingExecutionOutput(output_id) => {
                output_ids.insert(*output_id);
            }
            Self::List(values) => {
                for value in values {
                    value.collect_execution_output_ids(output_ids);
                }
            }
            Self::Object(values) => {
                for (_, value) in values {
                    value.collect_execution_output_ids(output_ids);
                }
            }
            Self::NewValue(value) => {
                let mut references = BTreeMap::new();
                value.collect_execution_output_references("", &mut references);
                output_ids.extend(references.into_values());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow_model::ValueExpression;

    #[test]
    fn recursive_inputs_keep_repeated_dependencies_and_authored_field_order() {
        let id = Uuid::new_v4();
        let input = RuntimeInput::Object(vec![
            (
                "z".into(),
                RuntimeInput::List(vec![
                    RuntimeInput::ExistingExecutionOutput(id),
                    RuntimeInput::NewValue(LogicalValue::Bool(true)),
                ]),
            ),
            ("a".into(), RuntimeInput::ExistingExecutionOutput(id)),
        ]);
        input.validate("inputs").unwrap();
        let mut dependencies = BTreeSet::new();
        input.collect_execution_output_ids(&mut dependencies);
        assert_eq!(dependencies, BTreeSet::from([id]));
        let mut references = BTreeMap::new();
        input.collect_execution_output_references("/input", &mut references);
        assert_eq!(
            references,
            BTreeMap::from([("/input/z/0".into(), id), ("/input/a".into(), id),])
        );
        let ValueExpression::Object(fields) = input.expression() else {
            panic!("object")
        };
        assert_eq!(
            fields
                .iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            ["z", "a"]
        );
        assert_eq!(
            fields[1].value,
            ValueExpression::ExecutionOutputReference(id)
        );
        assert_eq!(
            serde_json::from_value::<RuntimeInput>(serde_json::to_value(&input).unwrap()).unwrap(),
            input
        );
    }

    #[test]
    fn object_field_validation_matches_logical_values() {
        use crate::logical_value::ObjectField;

        for names in [
            vec![""],
            vec![" padded"],
            vec!["padded "],
            vec!["a\0b"],
            vec!["duplicate", "duplicate"],
            vec!["z", "a/b~c", "é"],
        ] {
            let input = RuntimeInput::Object(
                names
                    .iter()
                    .map(|name| (name.to_string(), RuntimeInput::NewValue(LogicalValue::Null)))
                    .collect(),
            );
            let logical = LogicalValue::Object(
                names
                    .iter()
                    .map(|name| ObjectField {
                        name: name.to_string(),
                        value: LogicalValue::Null,
                    })
                    .collect(),
            );
            assert_eq!(input.validate("input"), logical.validate("input"));
        }
        assert!(
            RuntimeInput::Object(vec![("a\0b".into(), RuntimeInput::List(vec![]))])
                .validate("input")
                .is_err()
        );
    }

    #[test]
    fn malformed_nested_identities_and_duplicate_names_are_rejected() {
        for invalid in [
            RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(Uuid::nil())]),
            RuntimeInput::Object(vec![
                ("x".into(), RuntimeInput::NewValue(LogicalValue::Null)),
                ("x".into(), RuntimeInput::List(vec![])),
            ]),
            RuntimeInput::Object(vec![(" untrimmed".into(), RuntimeInput::List(vec![]))]),
        ] {
            assert!(invalid.validate("inputs").is_err());
        }
    }
}
