use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub(crate) enum JsonYamlError {
    #[error("failed to encode JSON string while projecting YAML: {0}")]
    Json(#[from] serde_json::Error),
}

fn write_indent(output: &mut String, indent: usize) {
    output.extend(std::iter::repeat_n(' ', indent));
}

fn is_plain_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_alphabetic() && first != '_' {
        return false;
    }
    if !chars
        .all(|character| character.is_ascii_alphanumeric() || character == '_' || character == '-')
    {
        return false;
    }

    !matches!(
        value.to_ascii_lowercase().as_str(),
        "null" | "true" | "false" | "yes" | "no" | "on" | "off" | "y" | "n"
    )
}

fn write_string(value: &str, output: &mut String) -> Result<(), JsonYamlError> {
    if is_plain_identifier(value) {
        output.push_str(value);
    } else {
        output.push_str(&serde_json::to_string(value)?);
    }
    Ok(())
}

fn write_scalar(value: &Value, output: &mut String) -> Result<(), JsonYamlError> {
    match value {
        Value::Null => output.push_str("null"),
        Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        Value::Number(value) => output.push_str(&value.to_string()),
        Value::String(value) => write_string(value, output)?,
        Value::Array(_) | Value::Object(_) => unreachable!("containers are projected recursively"),
    }
    Ok(())
}

fn write_mapping_entry(
    key: &str,
    value: &Value,
    line_indent: usize,
    prefix: &str,
    child_indent: usize,
    output: &mut String,
) -> Result<(), JsonYamlError> {
    write_indent(output, line_indent);
    output.push_str(prefix);
    write_string(key, output)?;
    output.push(':');
    match value {
        Value::Object(values) if values.is_empty() => output.push_str(" {}\n"),
        Value::Array(values) if values.is_empty() => output.push_str(" []\n"),
        Value::Array(_) | Value::Object(_) => {
            output.push('\n');
            write_value(value, child_indent, output)?;
        }
        _ => {
            output.push(' ');
            write_scalar(value, output)?;
            output.push('\n');
        }
    }
    Ok(())
}

fn write_value(value: &Value, indent: usize, output: &mut String) -> Result<(), JsonYamlError> {
    match value {
        Value::Object(values) if values.is_empty() => {
            write_indent(output, indent);
            output.push_str("{}\n");
        }
        Value::Object(values) => {
            for (key, value) in values {
                write_mapping_entry(key, value, indent, "", indent + 2, output)?;
            }
        }
        Value::Array(values) if values.is_empty() => {
            write_indent(output, indent);
            output.push_str("[]\n");
        }
        Value::Array(values) => {
            for value in values {
                match value {
                    Value::Object(values) if values.is_empty() => {
                        write_indent(output, indent);
                        output.push_str("- {}\n");
                    }
                    Value::Object(values) => {
                        let mut entries = values.iter();
                        if let Some((key, value)) = entries.next() {
                            write_mapping_entry(key, value, indent, "- ", indent + 4, output)?;
                        }
                        for (key, value) in entries {
                            write_mapping_entry(key, value, indent + 2, "", indent + 4, output)?;
                        }
                    }
                    Value::Array(values) if values.is_empty() => {
                        write_indent(output, indent);
                        output.push_str("- []\n");
                    }
                    Value::Array(_) => {
                        write_indent(output, indent);
                        output.push_str("-\n");
                        write_value(value, indent + 2, output)?;
                    }
                    _ => {
                        write_indent(output, indent);
                        output.push_str("- ");
                        write_scalar(value, output)?;
                        output.push('\n');
                    }
                }
            }
        }
        _ => {
            write_indent(output, indent);
            write_scalar(value, output)?;
            output.push('\n');
        }
    }
    Ok(())
}

/// Render JSON as conservative YAML without serializing `serde_json::Value`
/// through Serde. Direct cross-format serialization leaks the private
/// arbitrary-precision number sentinel, while reparsing through
/// `serde_yaml::Value` rejects numbers outside its fixed-width range. Plain
/// style is limited to unambiguous identifiers; other strings remain quoted.
pub(crate) fn json_value_to_yaml(value: &Value) -> Result<String, JsonYamlError> {
    let mut output = String::new();
    write_value(value, 0, &mut output)?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::json_value_to_yaml;

    #[test]
    fn projects_json_numbers_as_yaml_scalars_without_serde_private_tags() {
        let yaml = json_value_to_yaml(&json!({
            "max_execution_s": 900,
            "queue_timeout_s": 1800,
            "ratio": 1.25,
        }))
        .expect("JSON should project as YAML");

        assert!(yaml.contains("max_execution_s: 900"));
        assert!(yaml.contains("queue_timeout_s: 1800"));
        assert!(yaml.contains("ratio: 1.25"));
        assert!(!yaml.contains("serde_json::private::Number"));
    }

    #[test]
    fn preserves_arbitrary_precision_numbers_as_unquoted_yaml_scalars() {
        let value: serde_json::Value =
            serde_json::from_str(r#"{"huge":184467440737095516160000000000000000001}"#)
                .expect("arbitrary precision JSON should parse");

        let yaml = json_value_to_yaml(&value).expect("JSON should project as YAML");

        assert!(yaml.contains("huge: 184467440737095516160000000000000000001",));
        assert!(!yaml.contains("serde_json::private::Number"));
    }

    #[test]
    fn projects_nested_profiles_as_compact_idiomatic_yaml() {
        let document = json!({
            "config": { "overrides": [] },
            "gate_policy": {
                "gates": [{
                    "actions": [{
                        "action": "wake",
                        "action_params": {
                            "context": "Inspect the triggering run event.",
                            "agent_mode": "exact"
                        }
                    }],
                    "budget": null,
                    "name": "wake_launch_context"
                }]
            }
        });

        let yaml = json_value_to_yaml(&document).expect("JSON should project as YAML");

        assert_eq!(
            yaml,
            concat!(
                "config:\n",
                "  overrides: []\n",
                "gate_policy:\n",
                "  gates:\n",
                "    - actions:\n",
                "        - action: wake\n",
                "          action_params:\n",
                "            agent_mode: exact\n",
                "            context: \"Inspect the triggering run event.\"\n",
                "      budget: null\n",
                "      name: wake_launch_context\n",
            )
        );
        assert_eq!(
            serde_yaml::from_str::<Value>(&yaml).expect("projected YAML should parse"),
            document
        );
    }

    #[test]
    fn quotes_strings_that_yaml_would_resolve_as_non_strings() {
        let document = json!({
            "enabled": "true",
            "empty": "",
            "mode": "on",
            "safe": "exact",
        });

        let yaml = json_value_to_yaml(&document).expect("JSON should project as YAML");

        assert!(yaml.contains("enabled: \"true\""));
        assert!(yaml.contains("empty: \"\""));
        assert!(yaml.contains("mode: \"on\""));
        assert!(yaml.contains("safe: exact"));
        assert_eq!(
            serde_yaml::from_str::<Value>(&yaml).expect("projected YAML should parse"),
            document
        );
    }
}
