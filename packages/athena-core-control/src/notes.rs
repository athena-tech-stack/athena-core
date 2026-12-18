//! Canonical notes and query contracts. Search-provider details do not cross this boundary.

#[cfg(test)]
use crate::references::ReferenceType;
use crate::references::{ReferenceLink, ReferenceTarget, ReferenceUrls};
use chrono::{DateTime, Utc};
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const NOTE_PREVIEW_CHARS: usize = 2_000;
// Absolute public URLs must fit when converting full bodies containing many
// repeated references. This is also the limit for subsequent edits.
pub const MAX_NOTE_BODY_CHARS: usize = 1_000_000;
pub const MAX_NOTE_TARGETS: usize = 100;
pub const MAX_NOTE_NAMESPACE_CHARS: usize = 100;

pub const DEFAULT_NOTE_NAMESPACE: &str = "default";

fn normalize_namespace(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_NOTE_NAMESPACE_CHARS {
        return Err(format!(
            "each note namespace must contain 1–{MAX_NOTE_NAMESPACE_CHARS} characters"
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn normalize_memory_namespaces(values: Vec<String>) -> Result<Vec<String>, String> {
    let mut normalized = std::collections::BTreeSet::new();
    for raw in values {
        normalized.insert(normalize_namespace(&raw)?);
    }
    Ok(normalized.into_iter().collect())
}

/// Extract actual Markdown links, never examples in code, images, or raw HTML.
/// Native destinations have one spelling; foreign URLs are ordinary web links.
pub fn markdown_links(body: &str, urls: &ReferenceUrls) -> Result<Vec<ReferenceLink>, String> {
    let mut targets = std::collections::BTreeSet::new();
    let mut links = std::collections::BTreeSet::new();
    for destination in markdown_link_destinations(body) {
        let Some(link) = urls.parse(&destination)? else {
            continue;
        };
        targets.insert(link.target.clone());
        links.insert(link);
        if targets.len() > MAX_NOTE_TARGETS {
            return Err("at most 100 distinct Athena links are allowed".into());
        }
    }
    Ok(links.into_iter().collect())
}

/// History proves which URLs are unchanged; removed text is not new input to validate.
pub fn retained_markdown_links(
    previous: &str,
    current: &str,
    urls: &ReferenceUrls,
) -> Result<Vec<ReferenceLink>, String> {
    let previous = markdown_link_destinations(previous);
    let current = markdown_link_destinations(current);
    let mut retained = std::collections::BTreeSet::new();
    for destination in previous.intersection(&current) {
        if let Some(link) = urls.parse(destination)? {
            retained.insert(link);
        }
    }
    Ok(retained.into_iter().collect())
}

fn markdown_link_destinations(body: &str) -> std::collections::BTreeSet<String> {
    let options = Options::ENABLE_TABLES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_FOOTNOTES
        | Options::ENABLE_MATH;
    let mut links = std::collections::BTreeSet::new();
    let mut image_depth = 0;
    for event in Parser::new_ext(body, options) {
        match event {
            Event::Start(Tag::Image { .. }) => image_depth += 1,
            Event::End(TagEnd::Image) => image_depth -= 1,
            Event::Start(Tag::Link { dest_url, .. }) if image_depth == 0 => {
                links.insert(dest_url.into_string());
            }
            _ => {}
        }
    }
    links
}

pub fn markdown_targets(body: &str, urls: &ReferenceUrls) -> Result<Vec<ReferenceTarget>, String> {
    Ok(markdown_links(body, urls)?
        .into_iter()
        .map(|link| link.target)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect())
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SaveNote {
    pub note_id: Option<Uuid>,
    pub title: String,
    pub body: String,
    #[serde(
        default,
        deserialize_with = "present_namespace",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "String")]
    pub namespace: Option<String>,
}

fn present_namespace<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    String::deserialize(de).map(Some)
}

impl SaveNote {
    pub fn validate(&mut self) -> Result<(), String> {
        self.title = self.title.trim().to_owned();
        if self.title.is_empty() || self.title.chars().count() > 255 {
            return Err("title must contain 1–255 characters".into());
        }
        if self.body.chars().count() > MAX_NOTE_BODY_CHARS {
            return Err(format!(
                "body must contain at most {MAX_NOTE_BODY_CHARS} characters"
            ));
        }
        self.namespace = self
            .namespace
            .as_deref()
            .map(normalize_namespace)
            .transpose()?;
        Ok(())
    }
}

pub fn normalize_targets(targets: &mut Vec<ReferenceTarget>) -> Result<(), String> {
    if targets.len() > MAX_NOTE_TARGETS {
        return Err("at most 100 targets are allowed".into());
    }
    targets.sort();
    targets.dedup();
    Ok(())
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum NoteSortBy {
    #[default]
    Created,
    Updated,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum NoteSortOrder {
    Asc,
    #[default]
    Desc,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoteQuery {
    #[serde(default)]
    pub sort_by: NoteSortBy,
    #[serde(default)]
    pub order: NoteSortOrder,
    /// Filter by the original creator, never the last editor.
    pub principal_user_id: Option<Uuid>,
    pub query: Option<String>,
    #[serde(default)]
    pub namespaces: Vec<String>,
    #[serde(default)]
    pub targets: Vec<ReferenceTarget>,
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

impl NoteQuery {
    pub fn validate(&mut self) -> Result<(), String> {
        self.query = self
            .query
            .take()
            .map(|q| q.trim().to_owned())
            .filter(|q| !q.is_empty());
        if self.query.as_ref().is_some_and(|q| q.chars().count() > 500) {
            return Err("query must contain at most 500 characters".into());
        }
        self.namespaces = normalize_memory_namespaces(std::mem::take(&mut self.namespaces))?;
        if !(1..=100).contains(&self.limit.unwrap_or(10)) {
            return Err("limit must be between 1 and 100".into());
        }
        normalize_targets(&mut self.targets)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Note {
    pub id: Uuid,
    pub lab_id: Uuid,
    pub namespace: String,
    pub title: String,
    pub body: String,
    pub targets: Vec<ReferenceTarget>,
    pub revision: i64,
    pub created_by_user_id: Uuid,
    pub edited_by_user_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NotePreview {
    pub id: Uuid,
    pub namespace: String,
    pub title: String,
    pub body: String,
    pub body_truncated: bool,
    pub targets: Vec<ReferenceTarget>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NotePage {
    pub notes: Vec<NotePreview>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoteRevisionMetadata {
    pub revision: i64,
    pub title: String,
    pub edited_by_user_id: Uuid,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoteHistoryPage {
    /// Current namespace captured under the same lock as the revision metadata.
    /// Only the gRPC revision projection carries this field.
    #[serde(skip)]
    pub namespace: String,
    pub revisions: Vec<NoteRevisionMetadata>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoteGraphNode {
    pub id: Uuid,
    pub namespace: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoteGraphEdge {
    pub source: Uuid,
    pub target: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NoteGraph {
    pub nodes: Vec<NoteGraphNode>,
    pub edges: Vec<NoteGraphEdge>,
    pub partial: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_membership_and_read_filters_have_distinct_contracts() {
        let mut save: SaveNote = serde_json::from_value(serde_json::json!({
            "title":"T", "body":"", "namespace":"  "
        }))
        .unwrap();
        assert!(save.validate().is_err());
        for legacy in [
            serde_json::json!({"namespace":"a"}),
            serde_json::json!({"unnamespaced_only":true}),
        ] {
            assert!(serde_json::from_value::<NoteQuery>(legacy.clone()).is_err());
            assert!(serde_json::from_value::<NoteGraphQuery>(legacy).is_err());
        }
        let mut query: NoteQuery = serde_json::from_value(serde_json::json!({
            "namespaces":["z"," a ","z"]
        }))
        .unwrap();
        query.validate().unwrap();
        assert_eq!(query.namespaces, ["a", "z"]);
    }

    #[test]
    fn sorting_defaults_to_created_desc_and_rejects_unknown_values() {
        let query: NoteQuery = serde_json::from_value(serde_json::json!({})).unwrap();
        assert_eq!(query.sort_by, NoteSortBy::Created);
        assert_eq!(query.order, NoteSortOrder::Desc);
        for sort_by in ["created", "updated"] {
            for order in ["asc", "desc"] {
                assert!(serde_json::from_value::<NoteQuery>(serde_json::json!({
                    "sort_by": sort_by, "order": order
                }))
                .is_ok());
            }
        }
        for value in [
            serde_json::json!({"sort_by": "relevance"}),
            serde_json::json!({"order": "ascending"}),
        ] {
            assert!(serde_json::from_value::<NoteQuery>(value).is_err());
        }
    }

    #[test]
    fn save_rejects_the_removed_targets_input() {
        let mut save: SaveNote =
            serde_json::from_value(serde_json::json!({"title":" T ","body":""})).unwrap();
        save.validate().unwrap();
        assert_eq!(save.title, "T");
        for targets in [serde_json::json!([]), serde_json::Value::Null] {
            assert!(serde_json::from_value::<SaveNote>(
                serde_json::json!({"title":"T", "body":"", "targets":targets})
            )
            .is_err());
        }
    }

    #[test]
    fn markdown_extracts_only_links_and_deduplicates_typed_identities() {
        let id = Uuid::new_v4();
        let run = ReferenceTarget {
            kind: ReferenceType::Run,
            id,
        };
        let note = ReferenceTarget {
            kind: ReferenceType::Note,
            id,
        };
        let urls = ReferenceUrls::new("https://athena.example").unwrap();
        let lab = Uuid::new_v4();
        let url = urls.resource(lab, run.clone()).unwrap();
        let body = format!("[inline]({url}) [reference][r] <{url}> [note]({})\n\n[r]: {url}\n\n| Evidence |\n| --- |\n| [table]({url}) |\n", urls.resource(lab, note.clone()).unwrap());
        assert_eq!(markdown_targets(&body, &urls).unwrap(), vec![note, run]);
        for body in [
            format!("`[example]({url})`"),
            format!("```md\n[example]({url})\n```"),
            format!("    [example]({url})"),
            format!("![image]({url})"),
            format!("![image [nested link]({url})](https://example.test/image.png)"),
            format!("<a href=\"{url}\">HTML</a>"),
            format!("<div>\n[example]({url})\n</div>"),
            format!("$[math]({url})$"),
            format!("[external](https://example.test/{id}) {url}"),
            "[relative](athena)".to_owned(),
            format!("[unused]: {url}"),
        ] {
            assert_eq!(markdown_targets(&body, &urls).unwrap(), vec![], "{body}");
        }
    }

    #[test]
    fn markdown_rejects_noncanonical_native_destinations() {
        let urls = ReferenceUrls::new("https://athena.example").unwrap();
        let lab = Uuid::new_v4();
        let id = Uuid::new_v4();
        let url = urls
            .resource(
                lab,
                ReferenceTarget {
                    kind: ReferenceType::Run,
                    id,
                },
            )
            .unwrap();
        for invalid in [
            format!("{url}?query=x"),
            format!("{url}#fragment"),
            format!("{url}/"),
            format!("athena://run/{id}"),
        ] {
            assert!(markdown_targets(&format!("[link]({invalid})"), &urls).is_err());
        }
        let repeated = format!("[run]({url}) ").repeat(101);
        assert_eq!(markdown_targets(&repeated, &urls).unwrap().len(), 1);
        let distinct = (0..101)
            .map(|_| {
                format!(
                    "[run]({}) ",
                    urls.resource(
                        lab,
                        ReferenceTarget {
                            kind: ReferenceType::Run,
                            id: Uuid::new_v4()
                        }
                    )
                    .unwrap()
                )
            })
            .collect::<String>();
        assert!(markdown_targets(&distinct, &urls).is_err());
    }

    #[test]
    fn retention_compares_authored_urls_without_validating_removed_links() {
        let urls = ReferenceUrls::new("https://athena.example").unwrap();
        let lab = Uuid::new_v4();
        let id = Uuid::new_v4();
        let run = Uuid::new_v4();
        let base = format!("https://athena.example/app/labs/{lab}/open/inspector/{id}");
        let selected = format!("{base}?run_ids={run}");
        let previous = format!("[incomplete]({base}) [comparison]({selected})");
        let current = format!("[comparison][view]\n\n[view]: {selected}");
        assert!(markdown_links(&previous, &urls).is_err());
        assert_eq!(
            retained_markdown_links(&previous, &current, &urls).unwrap(),
            markdown_links(&current, &urls).unwrap(),
        );
        let changed = format!("[comparison]({base}?run_ids={})", Uuid::new_v4());
        assert!(retained_markdown_links(&previous, &changed, &urls)
            .unwrap()
            .is_empty());
        assert!(
            retained_markdown_links(&format!("`[example]({selected})`"), &current, &urls)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn targets_are_exact_typed_identities_and_normalize_for_query_identity() {
        let id = Uuid::new_v4();
        let run = ReferenceTarget {
            kind: ReferenceType::Run,
            id,
        };
        let session = ReferenceTarget {
            kind: ReferenceType::Session,
            id,
        };
        let mut query = NoteQuery {
            query: Some("  attention  ".into()),
            targets: vec![run.clone(), session.clone(), run],
            ..Default::default()
        };
        query.validate().unwrap();
        assert_eq!(query.targets.len(), 2);
        assert_eq!(query.query.as_deref(), Some("attention"));
        assert!(serde_json::from_value::<ReferenceTarget>(
            serde_json::json!({"type":"arbitrary","id":id})
        )
        .is_err());
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NoteGraphQuery {
    pub query: Option<String>,
    pub principal_user_id: Option<Uuid>,
    #[serde(default)]
    pub namespaces: Vec<String>,
    pub limit: Option<u32>,
}
