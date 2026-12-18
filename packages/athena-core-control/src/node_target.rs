//! Canonical authored targets. IDs identify runtime nodes; patterns match them.

use regex::Regex;
use serde::{de::Error as _, Deserialize, Deserializer, Serialize, Serializer};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BlockRef {
    #[serde(deserialize_with = "repository")]
    pub repo_url: String,
    #[serde(deserialize_with = "block_key")]
    pub block_key: String,
}

fn repository<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let value = crate::normalize_repo_identity(&String::deserialize(deserializer)?);
    if value.is_empty() {
        return Err(D::Error::custom("repo_url must be non-empty"));
    }
    Ok(value)
}

fn block_key<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let value = String::deserialize(deserializer)?;
    crate::workflow_model::CallSource::Block(value.clone())
        .validate("block.block_key")
        .map_err(D::Error::custom)?;
    Ok(value)
}

/// Compiled once when an authored or persisted target is admitted.
#[derive(Debug, Clone)]
pub struct NodePattern {
    expression: String,
    regex: Regex,
}

impl NodePattern {
    pub fn new(expression: String) -> Result<Self, String> {
        if expression.is_empty() {
            return Err("node pattern must be non-empty".into());
        }
        let regex = Regex::new(&format!(r"\A(?:{expression})\z"))
            .map_err(|error| format!("invalid full-node regex: {error}"))?;
        Ok(Self { expression, regex })
    }

    pub fn as_str(&self) -> &str {
        &self.expression
    }
}

impl PartialEq for NodePattern {
    fn eq(&self, other: &Self) -> bool {
        self.expression == other.expression
    }
}
impl Eq for NodePattern {}

impl Serialize for NodePattern {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.expression)
    }
}

impl<'de> Deserialize<'de> for NodePattern {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

impl schemars::JsonSchema for NodePattern {
    fn is_referenceable() -> bool {
        false
    }

    fn schema_name() -> String {
        "NodePattern".to_owned()
    }

    fn json_schema(gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        String::json_schema(gen)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NodeTarget {
    Node(NodePattern),
    Block(BlockRef),
}

impl NodeTarget {
    pub fn summary(&self) -> String {
        match self {
            Self::Node(pattern) => format!("nodes matching {}", pattern.as_str()),
            Self::Block(block) => format!("block {}:{}", block.repo_url, block.block_key),
        }
    }

    pub fn matches(&self, node_id: &str, block: Option<(&str, &str)>) -> bool {
        match self {
            Self::Node(pattern) => pattern.regex.is_match(node_id),
            Self::Block(reference) => block.is_some_and(|(repo, key)| {
                reference.repo_url == repo && reference.block_key == key
            }),
        }
    }

    /// Extract the inline target, leaving the consumer's own fields untouched.
    pub fn take_from(
        fields: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, String> {
        let mut target = serde_json::Map::new();
        for field in ["node", "block"] {
            if let Some(value) = fields.remove(field) {
                target.insert(field.into(), value);
            }
        }
        serde_json::from_value(serde_json::Value::Object(target))
            .map_err(|error| format!("supply exactly one node pattern or block reference: {error}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn full_id_patterns_are_independent_of_labels_and_node_roles() {
        let target: NodeTarget =
            serde_json::from_value(json!({"node": r"sweep\[[0-9]+\]/train"})).unwrap();
        for id in ["sweep[3]/train", "sweep[21]/train"] {
            assert!(target.matches(id, None));
        }
        for id in [
            "parent/sweep[3]/train",
            "sweep[3]/train_2",
            "sweep3/train",
            "TrainVAE",
        ] {
            assert!(!target.matches(id, None));
        }
        let literal: NodeTarget =
            serde_json::from_value(json!({"node": r"sweep\[3\]/train"})).unwrap();
        assert!(literal.matches("sweep[3]/train", None));
        assert!(!literal.matches("sweep[4]/train", None));
    }

    #[test]
    fn block_targets_use_canonical_repository_and_complete_key() {
        let target: NodeTarget = serde_json::from_value(json!({"block": {
            "repo_url": "https://github.com/acme/repo.git", "block_key": "src/train.py:train"
        }}))
        .unwrap();
        for id in ["train", "train_2", "sweep[3]/train"] {
            assert!(target.matches(id, Some(("github.com/acme/repo", "src/train.py:train"))));
        }
        assert!(!target.matches("train", None));
        assert!(!target.matches(
            "train",
            Some(("github.com/other/repo", "src/train.py:train"))
        ));
        assert!(!target.matches(
            "train",
            Some(("github.com/acme/repo", "other/train.py:train"))
        ));
    }

    #[test]
    fn target_is_a_closed_choice_and_rejects_invalid_patterns() {
        for value in [
            json!({}),
            json!({"node": "["}),
            json!({"node": ""}),
            json!({"node_id": "train"}),
            json!({"node": "train", "block": {"repo_url": "repo", "block_key": "x.py:train"}}),
        ] {
            assert!(
                serde_json::from_value::<NodeTarget>(value.clone()).is_err(),
                "{value}"
            );
        }
    }
}
