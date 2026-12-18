//! Transport-neutral repository-tool parameter and path semantics.

use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq)]
pub struct MaterializationToolParametersSelection {
    pub tool_name: String,
    pub parameters: Map<String, Value>,
    pub workdir: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MaterializationToolParametersDecision {
    pub parameters: Map<String, Value>,
    pub uses_workdir: bool,
}

pub fn materialization_tool_parameters_decision(
    selection: MaterializationToolParametersSelection,
) -> MaterializationToolParametersDecision {
    let mut parameters = selection.parameters;
    let uses_workdir = materialization_tool_uses_workdir(&selection.tool_name, &parameters);
    if uses_workdir {
        parameters.insert(
            "_athena_workdir".to_owned(),
            Value::String(selection.workdir),
        );
    }
    MaterializationToolParametersDecision {
        parameters,
        uses_workdir,
    }
}

fn materialization_tool_uses_workdir(tool_name: &str, parameters: &Map<String, Value>) -> bool {
    match tool_name {
        "apply_patch" => true,
        "run_command" => parameters
            .get("workdir")
            .map(repo_tool_path_text)
            .is_none_or(|workdir| workdir.is_empty() || !is_absolute_repo_tool_path(workdir)),
        _ => false,
    }
}

fn is_absolute_repo_tool_path(raw_value: &str) -> bool {
    raw_value.trim().replace('\\', "/").starts_with('/')
}

fn repo_tool_path_text(value: &Value) -> &str {
    value.as_str().map(str::trim).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn active_repository_tools_preserve_explicit_workdir_routing() {
        for (tool_name, parameters) in [
            ("apply_patch", Map::new()),
            (
                "run_command",
                Map::from_iter([("workdir".to_owned(), json!("scripts"))]),
            ),
        ] {
            let decision =
                materialization_tool_parameters_decision(MaterializationToolParametersSelection {
                    tool_name: tool_name.to_owned(),
                    parameters,
                    workdir: "packages/core".to_owned(),
                });
            assert!(decision.uses_workdir, "{tool_name}");
            assert_eq!(decision.parameters["_athena_workdir"], "packages/core");
        }
    }
}
