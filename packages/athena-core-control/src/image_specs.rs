//! Canonical image-spec normalization, hashing, and fingerprinting using
//! sorted-key compact JSON, SHA-256, and dockerfile-kind validation.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

pub const IMAGE_KIND_DOCKERFILE: &str = "dockerfile";
pub const FINGERPRINT_CONTEXT_DIGEST: &str = "context_digest";
pub const FINGERPRINT_COMMIT: &str = "commit";

/// Image targets use the same structural source selection as discovery.
/// The target is provenance; it is never part of the image cache key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ImageBuildTarget {
    Scanner {
        source_id: String,
        scanner: String,
    },
    PublishedBlock {
        repo_url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        commit_sha: Option<String>,
        block_key: String,
    },
}

impl ImageBuildTarget {
    pub fn validate(&self) -> Result<(), String> {
        let text =
            |value: &str| !value.is_empty() && value.trim() == value && !value.contains('\0');
        match self {
            Self::Scanner { source_id, scanner } => {
                let attachment_id = source_id
                    .strip_prefix("attachment:")
                    .and_then(|id| uuid::Uuid::parse_str(id).ok());
                if !text(source_id) || attachment_id.is_none_or(|id| id.is_nil()) {
                    return Err("source_id must be attachment:<attachment_id>".to_owned());
                }
                if !text(scanner) {
                    return Err("scanner language must be non-empty and trimmed".to_owned());
                }
            }
            Self::PublishedBlock {
                repo_url,
                branch_name,
                commit_sha,
                block_key,
            } => {
                if !text(repo_url) || !text(block_key) {
                    return Err("repo_url and block_key must be non-empty and trimmed".to_owned());
                }
                if branch_name.is_some() == commit_sha.is_some()
                    || branch_name.as_deref().is_some_and(|value| !text(value))
                    || commit_sha.as_deref().is_some_and(|value| !text(value))
                {
                    return Err(
                        "published block requires exactly one branch_name or commit_sha".to_owned(),
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
pub struct ImageBuildRequest {
    #[serde(flatten)]
    pub target: ImageBuildTarget,
    pub image_uri: String,
    #[serde(default = "default_build_timeout_seconds")]
    pub timeout_seconds: u64,
}

pub const DEFAULT_BUILD_TIMEOUT_SECONDS: u64 = 900;

fn default_build_timeout_seconds() -> u64 {
    DEFAULT_BUILD_TIMEOUT_SECONDS
}

impl ImageBuildRequest {
    pub fn validate(&self) -> Result<(), String> {
        self.target.validate()?;
        if self.image_uri.trim().is_empty()
            || self.image_uri.starts_with('-')
            || self.image_uri.contains('@')
            || self
                .image_uri
                .chars()
                .any(|character| character.is_whitespace() || character.is_control())
        {
            return Err("image_uri must be a taggable Docker registry reference".to_owned());
        }
        if self.timeout_seconds == 0
            || std::time::Instant::now()
                .checked_add(std::time::Duration::from_secs(self.timeout_seconds))
                .is_none()
        {
            return Err("timeout_seconds must be a positive, representable duration".to_owned());
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveImageRequest {
    pub repo_url: String,
    pub image_spec: ImageSpec,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveImageResponse {
    pub image: Option<String>,
}

/// Shared authored contract for block and scanner image declarations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImageSpec {
    pub kind: String,
    pub dockerfile: String,
    pub context: String,
    pub target: Option<String>,
    pub platform: String,
    pub build_args: BTreeMap<String, String>,
    pub fingerprint_mode: String,
    pub context_digest: Option<String>,
}

impl Default for ImageSpec {
    fn default() -> Self {
        Self::from_discovered(&Default::default()).expect("valid canonical image defaults")
    }
}

impl ImageSpec {
    /// Translate a published declaration without compiling a workflow or
    /// interpreting any filesystem inputs on the control plane.
    pub fn from_discovered(
        spec: &crate::discovery_model::DockerfileImageSpec,
    ) -> Result<Self, String> {
        use crate::discovery_model::ImageFingerprintMode;
        let mut build_args = BTreeMap::new();
        for argument in &spec.build_arguments {
            if build_args
                .insert(argument.name.clone(), argument.value.clone())
                .is_some()
            {
                return Err("image_spec build argument names must be unique".to_owned());
            }
        }
        let spec = Self {
            dockerfile: spec.dockerfile.clone(),
            context: spec.context.clone(),
            target: spec.target.clone(),
            platform: spec.platform.clone(),
            build_args,
            fingerprint_mode: match spec.fingerprint_mode {
                ImageFingerprintMode::Commit => FINGERPRINT_COMMIT,
                ImageFingerprintMode::ContextDigest => FINGERPRINT_CONTEXT_DIGEST,
            }
            .to_owned(),
            context_digest: spec.context_digest.clone(),
            kind: IMAGE_KIND_DOCKERFILE.to_owned(),
        };
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.kind != IMAGE_KIND_DOCKERFILE {
            return Err(format!("unsupported image_spec.kind '{}'", self.kind));
        }
        for (field, value) in [
            ("dockerfile", self.dockerfile.as_str()),
            ("context", self.context.as_str()),
            ("platform", self.platform.as_str()),
        ] {
            if value.trim().is_empty() || value.contains('\0') {
                return Err(format!(
                    "image_spec.{field} must be non-empty and contain no NUL"
                ));
            }
        }
        if self
            .target
            .as_deref()
            .is_some_and(|value| value.trim().is_empty() || value.contains('\0'))
            || self
                .context_digest
                .as_deref()
                .is_some_and(|value| value.contains('\0'))
            || self
                .build_args
                .iter()
                .any(|(key, value)| key.is_empty() || key.contains('\0') || value.contains('\0'))
        {
            return Err(
                "image_spec contains an invalid target, digest, or build argument".to_owned(),
            );
        }
        if !matches!(
            self.fingerprint_mode.as_str(),
            FINGERPRINT_CONTEXT_DIGEST | FINGERPRINT_COMMIT
        ) {
            return Err(format!(
                "unsupported image_spec.fingerprint_mode '{}'",
                self.fingerprint_mode
            ));
        }
        Ok(())
    }
}

/// Validate and normalize an authored image specification before hashing or storage.
pub fn normalize_image_spec(value: &Value) -> Result<Map<String, Value>, String> {
    let spec: ImageSpec =
        serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
    spec.validate()?;
    match serde_json::to_value(spec).map_err(|error| error.to_string())? {
        Value::Object(payload) => Ok(payload),
        _ => unreachable!("ImageSpec serializes as an object"),
    }
}

/// Stable content hash over the normalized payload without context_digest.
pub fn image_spec_hash(value: &Value) -> Result<String, String> {
    let mut payload = normalize_image_spec(value)?;
    payload.remove("context_digest");
    let encoded =
        crate::canonical_json_string(&Value::Object(payload)).map_err(|error| error.to_string())?;
    let mut hasher = Sha256::new();
    hasher.update(encoded.as_bytes());
    Ok(format!("{:x}", hasher.finalize()))
}

/// Return `(fingerprint_mode, fingerprint_key)` for a normalized spec.
pub fn image_spec_fingerprint(value: &Value, commit_sha: &str) -> Result<(String, String), String> {
    let payload = normalize_image_spec(value)?;
    let kind = payload
        .get("kind")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    if kind != IMAGE_KIND_DOCKERFILE {
        return Err(format!("Unsupported image_spec.kind '{kind}'"));
    }
    let mode = payload
        .get("fingerprint_mode")
        .and_then(|value| value.as_str())
        .expect("normalized image spec has a fingerprint mode")
        .to_string();
    if mode == FINGERPRINT_CONTEXT_DIGEST {
        let digest = payload
            .get("context_digest")
            .and_then(|value| value.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if digest.is_empty() {
            return Err(
                "ImageSpec fingerprint_mode 'context_digest' requires context_digest".to_string(),
            );
        }
        return Ok((mode, digest));
    }
    if mode == FINGERPRINT_COMMIT {
        let commit = commit_sha.trim();
        if commit.is_empty() {
            return Err("ImageSpec fingerprint_mode 'commit' requires commit_sha".to_string());
        }
        return Ok((mode, commit.to_string()));
    }
    Err(format!("Unsupported image_spec.fingerprint_mode '{mode}'"))
}

/// Runner-facing reference for a registered image version.
pub fn image_version_ref(image_uri: &str, image_digest: &str) -> String {
    format!("{}@{}", image_uri.trim(), image_digest.trim())
}

/// Validate the image declaration stored in a resolved node environment.
pub fn node_image_spec(environment: &Value) -> Result<Option<Map<String, Value>>, String> {
    let Some(raw) = environment.get("image_spec") else {
        return Ok(None);
    };
    if raw.is_null() {
        return Ok(None);
    }
    normalize_image_spec(raw).map(Some)
}

/// Direct-image short circuit shape for the claim path: when the resolved
/// environment already names an image, drop image_spec and use it as-is.
pub fn direct_environment_image(environment: &Value) -> Option<Value> {
    let image = environment
        .get("image")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .unwrap_or("");
    if image.is_empty() {
        return None;
    }
    let mut resolved = environment.clone();
    if let Some(object) = resolved.as_object_mut() {
        object.remove("image_spec");
    }
    Some(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scanner_and_published_block_declarations_share_image_identity() {
        use crate::discovery_model::{DockerfileImageSpec, ImageFingerprintMode, NamedString};
        let scanner = serde_json::json!({
            "kind":"dockerfile", "platform":"linux/amd64", "fingerprint_mode":"context_digest",
            "dockerfile":"containers/Dockerfile", "context":"containers", "target":"sdk",
            "build_args":{"Z":"last", "A":"first"}, "context_digest":"a".repeat(64),
        });
        let block = DockerfileImageSpec {
            dockerfile: "containers/Dockerfile".to_owned(),
            context: "containers".to_owned(),
            target: Some("sdk".to_owned()),
            platform: "linux/amd64".to_owned(),
            build_arguments: vec![
                NamedString {
                    name: "Z".to_owned(),
                    value: "last".to_owned(),
                },
                NamedString {
                    name: "A".to_owned(),
                    value: "first".to_owned(),
                },
            ],
            fingerprint_mode: ImageFingerprintMode::ContextDigest,
            context_digest: Some("a".repeat(64)),
        };
        let normalized = serde_json::to_value(ImageSpec::from_discovered(&block).unwrap()).unwrap();
        assert_eq!(
            image_spec_hash(&scanner).unwrap(),
            image_spec_hash(&normalized).unwrap()
        );
        assert_eq!(
            image_spec_fingerprint(&scanner, "").unwrap(),
            image_spec_fingerprint(&normalized, &"b".repeat(40)).unwrap()
        );
        let mut duplicate = block;
        duplicate
            .build_arguments
            .push(duplicate.build_arguments[0].clone());
        assert!(ImageSpec::from_discovered(&duplicate).is_err());
    }
    use serde_json::json;

    #[test]
    fn build_selectors_accept_only_live_scanners_or_published_blocks() {
        let source = format!("attachment:{}", uuid::Uuid::new_v4());
        for valid in [
            json!({"source_id": source, "scanner": "python"}),
            json!({"repo_url": "github.com/team/repo", "branch_name": "main", "block_key": "blocks.py:train"}),
            json!({"repo_url": "github.com/team/repo", "commit_sha": "a".repeat(40), "block_key": "blocks.py:train"}),
        ] {
            serde_json::from_value::<ImageBuildTarget>(valid)
                .unwrap()
                .validate()
                .unwrap();
        }
        for invalid in [
            json!({"source_id": source, "block_key": "blocks.py:train"}),
            json!({"repo_url": "github.com/team/repo", "branch_name": "main", "scanner": "python"}),
            json!({"source_id": source, "scanner": "python", "workflow_key": "flows.py:main"}),
            json!({"repo_url": "github.com/team/repo", "block_key": "blocks.py:train"}),
            json!({"repo_url": "github.com/team/repo", "branch_name": "main", "commit_sha": "a".repeat(40), "block_key": "blocks.py:train"}),
        ] {
            assert!(serde_json::from_value::<ImageBuildTarget>(invalid)
                .map_err(|error| error.to_string())
                .and_then(|target| target.validate())
                .is_err());
        }
    }

    #[test]
    fn build_invocation_budget_is_validated_without_clamping_or_entering_the_target() {
        let base = json!({"source_id": format!("attachment:{}", uuid::Uuid::new_v4()),
            "scanner": "python", "image_uri": "registry.example/project/scanner:v1"});
        let default: ImageBuildRequest = serde_json::from_value(base.clone()).unwrap();
        default.validate().unwrap();
        assert_eq!(default.timeout_seconds, 900);
        let mut long = base.clone();
        long["timeout_seconds"] = json!(3600);
        let long: ImageBuildRequest = serde_json::from_value(long).unwrap();
        long.validate().unwrap();
        assert_eq!(long.target, default.target);
        assert_eq!(long.timeout_seconds, 3600);
        for invalid in [
            json!(0),
            json!(-1),
            json!(null),
            json!("900"),
            json!(u64::MAX),
        ] {
            let mut request = base.clone();
            request["timeout_seconds"] = invalid;
            assert!(serde_json::from_value::<ImageBuildRequest>(request)
                .map_err(|error| error.to_string())
                .and_then(|request| request.validate())
                .is_err());
        }
        let mut legacy = base;
        legacy["node_id"] = json!("train");
        assert!(serde_json::from_value::<ImageBuildRequest>(legacy).is_err());
    }

    #[test]
    fn normalizes_explicit_spec_and_sorts_build_args() {
        let payload = normalize_image_spec(&json!({
            "kind":"dockerfile", "dockerfile":"Dockerfile", "context":".",
            "platform":"linux/amd64", "fingerprint_mode":"context_digest",
            "build_args": {"B": "2", "A": "1"},
            "context_digest": null,
        }))
        .expect("normalizes");
        assert_eq!(payload["kind"], "dockerfile");
        assert_eq!(payload["dockerfile"], "Dockerfile");
        assert_eq!(payload["context"], ".");
        assert_eq!(payload["platform"], "linux/amd64");
        assert_eq!(payload["target"], Value::Null);
        assert_eq!(payload["context_digest"], Value::Null);
        let args = payload["build_args"].as_object().unwrap();
        let keys: Vec<&String> = args.keys().collect();
        assert_eq!(keys, ["A", "B"]);
        assert_eq!(args["A"], "1");
    }

    #[test]
    fn image_declarations_default_only_omitted_fields() {
        let complete = json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".",
            "platform":"linux/amd64", "fingerprint_mode":"commit"});
        for field in [
            "kind",
            "dockerfile",
            "context",
            "platform",
            "fingerprint_mode",
        ] {
            let mut missing = complete.clone();
            missing.as_object_mut().unwrap().remove(field);
            let resolved = normalize_image_spec(&missing).unwrap();
            let defaults = normalize_image_spec(&json!({})).unwrap();
            assert_eq!(resolved[field], defaults[field], "{field}");
            let mut empty = complete.clone();
            empty[field] = json!("");
            assert!(normalize_image_spec(&empty).is_err(), "{field}");
        }
    }

    #[test]
    fn hash_excludes_context_digest_and_is_stable() {
        let with_digest = image_spec_hash(&json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"context_digest", "context_digest":"abc"})).unwrap();
        let without_digest = image_spec_hash(&json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"context_digest"})).unwrap();
        assert_eq!(with_digest, without_digest);
        assert_eq!(with_digest.len(), 64);
    }

    #[test]
    fn supports_context_and_commit_fingerprints() {
        let ctx = image_spec_fingerprint(&json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"context_digest", "context_digest":"sha:1"}), "").unwrap();
        assert_eq!(ctx, ("context_digest".to_string(), "sha:1".to_string()));
        let commit =
            image_spec_fingerprint(&json!({"kind":"dockerfile", "dockerfile":"Dockerfile", "context":".", "platform":"linux/amd64", "fingerprint_mode":"commit"}), "deadbeef").unwrap();
        assert_eq!(commit, ("commit".to_string(), "deadbeef".to_string()));
        assert!(image_spec_fingerprint(&json!({}), "").is_err());
        assert!(image_spec_fingerprint(&json!({"kind": "nix"}), "x").is_err());
    }

    #[test]
    fn image_ref_qualifies_the_registered_uri() {
        assert_eq!(
            image_version_ref("repo/img:tag", "sha256:99"),
            "repo/img:tag@sha256:99"
        );
    }

    #[test]
    fn direct_image_short_circuits_and_drops_spec() {
        let resolved = direct_environment_image(&json!({
            "image": "repo/img:tag",
            "image_spec": {"kind": "dockerfile"},
        }))
        .unwrap();
        assert_eq!(resolved["image"], "repo/img:tag");
        assert!(resolved.get("image_spec").is_none());
        assert!(direct_environment_image(&json!({"image": "  "})).is_none());
    }
}
