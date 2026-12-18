//! Canonical resource identities, view selections, and public reference URLs.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_REFERENCE_RUNS: usize = 100;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceType {
    Note,
    Session,
    Agent,
    Run,
    Artifact,
    Gate,
    Inspector,
}

impl ReferenceType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Note => "note",
            Self::Session => "session",
            Self::Agent => "agent",
            Self::Run => "run",
            Self::Artifact => "artifact",
            Self::Gate => "gate",
            Self::Inspector => "inspector",
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(deny_unknown_fields)]
pub struct ReferenceTarget {
    #[serde(rename = "type")]
    pub kind: ReferenceType,
    pub id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorReferenceView {
    pub run_ids: Vec<Uuid>,
}

/// Closed view variants; compatibility with the target is checked by normalize.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ReferenceView {
    Inspector(InspectorReferenceView),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceLink {
    pub lab_id: Uuid,
    pub target: ReferenceTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<ReferenceView>,
}

impl ReferenceLink {
    pub fn resource(lab_id: Uuid, target: ReferenceTarget) -> Self {
        Self {
            lab_id,
            target,
            view: None,
        }
    }
    pub fn normalize(mut self) -> Result<Self, String> {
        if self.target.kind == ReferenceType::Inspector && self.view.is_none() {
            return Err("Inspector links require explicit selected Runs".into());
        }
        if let Some(ReferenceView::Inspector(view)) = &mut self.view {
            if self.target.kind != ReferenceType::Inspector {
                return Err("Selected Runs are supported only for Inspector links".into());
            }
            let mut seen = std::collections::BTreeSet::new();
            view.run_ids.retain(|id| seen.insert(*id));
            if view.run_ids.is_empty() || view.run_ids.len() > MAX_REFERENCE_RUNS {
                return Err(format!(
                    "Inspector links require 1–{MAX_REFERENCE_RUNS} selected Runs"
                ));
            }
        }
        Ok(self)
    }
    pub fn run_ids(&self) -> &[Uuid] {
        match &self.view {
            Some(ReferenceView::Inspector(view)) => &view.run_ids,
            None => &[],
        }
    }
}

/// The deployment's public frontend URL, including its configured path prefix.
/// Never derived from the request Host header.
#[derive(Debug, Clone)]
pub struct ReferenceUrls {
    frontend: url::Url,
    path_prefix: String,
}

impl ReferenceUrls {
    pub fn new(frontend_url: &str) -> Result<Self, String> {
        let frontend = url::Url::parse(frontend_url).map_err(|error| error.to_string())?;
        if !matches!(frontend.scheme(), "http" | "https")
            || frontend.host_str().is_none()
            || !frontend.username().is_empty()
            || frontend.password().is_some()
            || frontend.query().is_some()
            || frontend.fragment().is_some()
        {
            return Err("Reference URLs require the configured public frontend URL".into());
        }
        let path_prefix = format!("{}/app/labs/", frontend.path().trim_end_matches('/'));
        Ok(Self {
            frontend,
            path_prefix,
        })
    }
    pub fn resource(&self, lab_id: Uuid, target: ReferenceTarget) -> Result<String, String> {
        self.url(&ReferenceLink::resource(lab_id, target))
    }
    pub fn url(&self, link: &ReferenceLink) -> Result<String, String> {
        let link = link.clone().normalize()?;
        let mut url = self.frontend.clone();
        url.set_path(&format!(
            "{}{}/open/{}/{}",
            self.path_prefix,
            link.lab_id,
            link.target.kind.as_str(),
            link.target.id
        ));
        if !link.run_ids().is_empty() {
            let runs = link
                .run_ids()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",");
            url.query_pairs_mut().append_pair("run_ids", &runs);
        }
        Ok(url.into())
    }
    /// Ordinary web links return None. Invalid reserved references are errors.
    pub fn parse(&self, input: &str) -> Result<Option<ReferenceLink>, String> {
        let invalid = || "Invalid Athena reference URL".to_owned();
        let Ok(url) = url::Url::parse(input) else {
            return Ok(None);
        };
        if url.scheme() == "athena" {
            return Err("Athena references must use the deployment's public HTTPS links".into());
        }
        if url.origin() != self.frontend.origin() {
            return Ok(None);
        }
        let Some(path) = url.path().strip_prefix(&self.path_prefix) else {
            return Ok(None);
        };
        let parts = path.split('/').collect::<Vec<_>>();
        if parts.get(1) != Some(&"open") {
            return Ok(None);
        }
        if parts.len() != 4
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(invalid());
        }
        let lab_id = Uuid::parse_str(parts[0]).map_err(|_| invalid())?;
        let kind =
            serde_json::from_value::<ReferenceType>(serde_json::Value::String(parts[2].into()))
                .map_err(|_| invalid())?;
        let id = Uuid::parse_str(parts[3]).map_err(|_| invalid())?;
        let mut view = None;
        for (key, value) in url.query_pairs() {
            if key != "run_ids" || view.is_some() {
                return Err(invalid());
            }
            let run_ids = value
                .split(',')
                .map(|id| Uuid::parse_str(id).map_err(|_| invalid()))
                .collect::<Result<Vec<_>, _>>()?;
            view = Some(ReferenceView::Inspector(InspectorReferenceView { run_ids }));
        }
        let link = ReferenceLink {
            lab_id,
            target: ReferenceTarget { kind, id },
            view,
        }
        .normalize()?;
        if self.url(&link)? != input {
            return Err(invalid());
        }
        Ok(Some(link))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceStatus {
    Available,
    Deleted,
    Unavailable,
}

/// Authorized navigation context. Unknown identities do not prove deletion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReferenceLocation {
    #[serde(flatten)]
    pub link: ReferenceLink,
    pub url: String,
    pub status: ReferenceStatus,
    pub label: String,
    pub session_id: Option<Uuid>,
    pub run_id: Option<Uuid>,
    pub node_id: Option<String>,
    pub attachment_id: Option<Uuid>,
}

#[cfg(test)]
mod tests;
