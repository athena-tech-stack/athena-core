//! Immutable, ordered configuration overrides for block invocations.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::node_target::NodeTarget;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ConfigOverrides {
    #[serde(default)]
    pub overrides: Vec<ConfigOverride>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigOverride {
    #[serde(flatten)]
    pub target: NodeTarget,
    pub values: Map<String, Value>,
}

impl ConfigOverrides {
    pub fn compile(value: Option<&Value>) -> Result<Self, String> {
        let empty = serde_json::json!({});
        let value = value.unwrap_or(&empty);
        serde_json::from_value(value.clone()).map_err(|error| format!("invalid config: {error}"))
    }

    pub fn resolve(
        &self,
        node_id: &str,
        block: (&str, &str),
        base: &Map<String, Value>,
    ) -> Map<String, Value> {
        let mut config = base.clone();
        for entry in &self.overrides {
            if entry.target.matches(node_id, Some(block)) {
                merge_values(&mut config, &entry.values);
            }
        }
        config
    }
}

fn merge_values(base: &mut Map<String, Value>, patch: &Map<String, Value>) {
    for (key, value) in patch {
        match (base.get_mut(key), value) {
            (Some(Value::Object(base)), Value::Object(patch)) => merge_values(base, patch),
            _ => {
                base.insert(key.clone(), value.clone());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resolves_each_invocation_in_order_without_parent_inheritance() {
        let overrides = ConfigOverrides::compile(Some(&json!({"overrides": [
            {"block": {"repo_url": "https://github.com/acme/repo.git", "block_key": "train.py:train"},
             "values": {"trainer": {"epochs": 20}, "node": "user config"}},
            {"node": "train", "values": {"trainer": {"epochs": 30}}},
            {"node": r"sweep\[[0-9]+\]/train", "values": {"trainer": {"lr": 0.1}}},
            {"node": r"sweep\[3\]/train", "values": {"trainer": {"epochs": null}, "items": [9]}}
        ]}))).unwrap();
        let base = json!({"trainer": {"epochs": 10, "lr": 0.01}, "items": [1,2]})
            .as_object()
            .unwrap()
            .clone();
        let block = ("github.com/acme/repo", "train.py:train");
        assert_eq!(
            overrides.resolve("train", block, &base)["trainer"]["epochs"],
            30
        );
        assert_eq!(
            overrides.resolve("train_2", block, &base)["trainer"]["epochs"],
            20
        );
        let child = overrides.resolve("sweep[3]/train", block, &base);
        assert_eq!(child["trainer"], json!({"epochs": null, "lr": 0.1}));
        assert_eq!(child["items"], json!([9]));
        assert_eq!(child["node"], "user config");
        assert_eq!(
            overrides.resolve("train/child", block, &base)["trainer"]["epochs"],
            20
        );
        assert_eq!(
            overrides.resolve("train_2", ("other/repo", "train.py:train"), &base),
            base
        );
        let restored: ConfigOverrides =
            serde_json::from_value(serde_json::to_value(&overrides).unwrap()).unwrap();
        assert_eq!(restored.resolve("sweep[3]/train", block, &base), child);
    }

    #[test]
    fn retired_and_ambiguous_shapes_fail() {
        for input in [
            json!({"nodes": {"train": {}}}),
            json!({"overrides": [{"values": {}}]}),
            json!({"overrides": [{"node": "train", "block": {"repo_url": "repo", "block_key": "x.py:x"}, "values": {}}]}),
            json!({"overrides": [{"node": "[", "values": {}}]}),
            json!({"overrides": [{"node": ".*", "values": {}, "extra": true}]}),
        ] {
            assert!(ConfigOverrides::compile(Some(&input)).is_err(), "{input}");
        }
    }
}
