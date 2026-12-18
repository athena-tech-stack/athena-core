use std::collections::BTreeSet;
use std::sync::OnceLock;

use serde::Deserialize;
use serde_json::{json, Value};

use athena_core_control::{ToolSurface, SESSION_SKILL_CATALOG_JSON};

use crate::ApplicationError;
use athena_core_control::FailureKind;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSkillCatalog {
    skills: Vec<SessionSkill>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionSkill {
    skill_id: String,
    name: String,
    description: String,
    when_to_use: String,
    visibility: String,
    capabilities: Vec<String>,
    content: String,
}

fn catalog() -> &'static SessionSkillCatalog {
    static CATALOG: OnceLock<SessionSkillCatalog> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let catalog: SessionSkillCatalog = serde_json::from_str(SESSION_SKILL_CATALOG_JSON)
            .expect("canonical session-skill catalog must be valid JSON");
        assert!(
            !catalog.skills.is_empty(),
            "canonical session-skill catalog must not be empty"
        );
        let mut ids = BTreeSet::new();
        for skill in &catalog.skills {
            let capabilities = skill.capabilities.iter().collect::<BTreeSet<_>>();
            assert!(
                !skill.skill_id.trim().is_empty()
                    && ids.insert(skill.skill_id.as_str())
                    && matches!(skill.visibility.as_str(), "injected" | "discoverable")
                    && !skill.capabilities.is_empty()
                    && capabilities.len() == skill.capabilities.len()
                    && !skill.content.trim().is_empty(),
                "canonical session skill is invalid: {:?}",
                skill.skill_id
            );
        }
        catalog
    })
}

fn available_skills(surface: ToolSurface) -> impl Iterator<Item = &'static SessionSkill> {
    catalog()
        .skills
        .iter()
        .filter(move |skill| surface == ToolSurface::Mcp || skill.visibility == "discoverable")
}

fn skill_metadata(skill: &SessionSkill) -> Value {
    json!({
        "skill_id": skill.skill_id,
        "name": skill.name,
        "description": skill.description,
        "when_to_use": skill.when_to_use,
        "visibility": skill.visibility,
        "capabilities": skill.capabilities,
    })
}

pub(crate) fn list_skills(surface: ToolSurface) -> Value {
    json!({
        "skills": available_skills(surface).map(skill_metadata).collect::<Vec<_>>()
    })
}

pub(crate) fn load_skill(surface: ToolSurface, input: &Value) -> Result<Value, ApplicationError> {
    let skill_id = input
        .get("skill_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim();
    let skill = available_skills(surface)
        .find(|skill| skill.skill_id == skill_id)
        .ok_or_else(|| {
            ApplicationError::known(
                FailureKind::InvalidArgument,
                "unknown_session_skill",
                format!("Unknown session skill: {skill_id}"),
            )
        })?;
    let mut value = skill_metadata(skill);
    value["content"] = json!(skill.content);
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_canonical_catalog_has_unique_stable_ids_and_expected_visibility() {
        let catalog = catalog();
        let ids = catalog
            .skills
            .iter()
            .map(|skill| skill.skill_id.as_str())
            .collect::<BTreeSet<_>>();
        assert_eq!(ids.len(), catalog.skills.len());
        assert!(ids.contains("athena:external-documentation"));
        assert_eq!(
            available_skills(ToolSurface::SessionAgent).count(),
            catalog
                .skills
                .iter()
                .filter(|skill| skill.visibility == "discoverable")
                .count()
        );
        assert_eq!(
            catalog
                .skills
                .iter()
                .filter(|skill| skill.visibility == "injected")
                .count(),
            1
        );
    }

    #[test]
    fn list_and_load_project_the_same_current_generated_catalog_record() {
        let listed = list_skills(ToolSurface::SessionAgent);
        let metadata = listed["skills"]
            .as_array()
            .expect("discoverable skills")
            .iter()
            .find(|skill| skill["skill_id"] == "athena:python-sdk-reference")
            .expect("Python SDK reference metadata");
        assert!(metadata["capabilities"]
            .as_array()
            .is_some_and(|capabilities| !capabilities.is_empty()));

        let loaded = load_skill(
            ToolSurface::SessionAgent,
            &json!({"skill_id": "athena:python-sdk-reference"}),
        )
        .expect("load current generated skill");
        assert_eq!(loaded["skill_id"], metadata["skill_id"]);
        assert_eq!(loaded["capabilities"], metadata["capabilities"]);
        assert!(loaded["content"]
            .as_str()
            .is_some_and(|content| content.contains("# Athena Python SDK Reference")));
    }

    #[test]
    fn packaged_references_are_ordinary_discoverable_skills() {
        // Source-to-generated equality belongs to generate_session_tool_catalog --check.
        // Server products contain the compiled catalog, not the endpoint/SDK sources.
        for skill_id in [
            "athena:python-sdk-reference",
            "athena:inspector-authoring",
            "athena:inspector-visualization",
        ] {
            let packaged = catalog()
                .skills
                .iter()
                .find(|skill| skill.skill_id == skill_id)
                .expect("packaged reference");
            let loaded = load_skill(ToolSurface::SessionAgent, &json!({"skill_id": skill_id}))
                .expect("load packaged reference");
            assert_eq!(loaded["visibility"], "discoverable");
            assert_eq!(loaded["content"], packaged.content);
        }
    }
}
