use std::collections::BTreeMap;

const ACTIVE_AVAILABILITIES: [&str; 5] = [
    "ready",
    "dirty",
    "unpublished",
    "effective_live",
    "effective_published",
];
const WRITABLE_AVAILABILITIES: [&str; 3] = ["ready", "dirty", "unpublished"];

pub(super) fn availability_label(availability: &str) -> String {
    if availability == "effective_published" {
        return "published snapshot".to_string();
    }
    match availability {
        "dirty" => "dirty",
        "disconnected" => "disconnected",
        "diverged" => "diverged",
        "effective_live" => "live workspace",
        "error" => "error",
        "host_unavailable" => "host unavailable",
        "pending_initialization" => "initializing",
        "ready" => "ready",
        "unpublished" => "unpublished",
        other => return other.replace('_', " "),
    }
    .to_string()
}

pub(super) fn availability_tone(availability: &str) -> &'static str {
    match availability {
        "dirty" | "unpublished" => "attention",
        "diverged" | "error" => "error",
        "effective_live" | "ready" => "active",
        "effective_published" | "pending_initialization" => "waiting",
        _ => "muted",
    }
}

/// The attachment source projection — the session-attachment source row's
/// shape, reusing the availability label/tone tables (which already carry
/// the attachment states). Mirrors _session_source_row's DiscoverySource.
pub(crate) fn attachment_source_projection(
    attachment_id: uuid::Uuid,
    workspace_id: uuid::Uuid,
    workspace_name: Option<&str>,
    repo_url: Option<&str>,
    branch_name: Option<&str>,
    commit_sha: Option<&str>,
    is_dirty: bool,
    availability: &str,
    sdk_versions: Option<&BTreeMap<String, String>>,
) -> serde_json::Value {
    serde_json::json!({
        "source_id": format!("attachment:{attachment_id}"),
        "source_kind": "attachment",
        "workspace_id": workspace_id.to_string(),
        "workspace_name": workspace_name,
        "repo_url": repo_url,
        "attachment_id": attachment_id.to_string(),
        "branch_name": branch_name,
        "commit_sha": commit_sha,
        "is_dirty": is_dirty,
        "availability": availability,
        "availability_label": availability_label(availability),
        "availability_tone": availability_tone(availability),
        "is_active": ACTIVE_AVAILABILITIES.contains(&availability),
        "can_edit_config": WRITABLE_AVAILABILITIES.contains(&availability),
        "sdk_versions": sdk_versions.cloned().unwrap_or_default(),
    })
}

pub(super) fn published_source_projection(
    repo_id: &str,
    branch_name: Option<&str>,
    commit_sha: &str,
    sdk_versions: &BTreeMap<String, String>,
) -> serde_json::Value {
    let availability = "effective_published";
    serde_json::json!({
        // Published refs remain structural input selectors. This opaque value
        // only correlates entries within one inspection response.
        "source_id": format!("published:{repo_id}@{commit_sha}"),
        "source_kind": "published_ref",
        "repo_url": repo_id,
        "branch_name": branch_name,
        "commit_sha": commit_sha,
        "is_dirty": false,
        "availability": availability,
        "availability_label": availability_label(availability),
        "availability_tone": availability_tone(availability),
        "is_active": ACTIVE_AVAILABILITIES.contains(&availability),
        "can_edit_config": false,
        "sdk_versions": sdk_versions,
    })
}
