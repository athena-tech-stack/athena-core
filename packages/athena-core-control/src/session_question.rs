//! Canonical typed session-question validation and response projection.
//!
//! This module is deliberately database- and transport-free. Durable session
//! ingress loads a stored question, deserializes it into these strict types,
//! and calls [`validate_and_project_session_question_response`] while holding
//! the pending-request lock. The resulting model/public strings are two views
//! of the same validated answers; adapters must not reinterpret the answer
//! map independently.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub const REDACTED_SESSION_ANSWER: &str = "[redacted]";

/// One selectable answer advertised by a stored session question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredSessionQuestionOption {
    pub label: String,
    pub description: String,
}

/// One fully materialized durable question. Optional tool-call conveniences
/// such as generated IDs and headers must be resolved before persistence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredSessionQuestionItem {
    pub id: String,
    pub question: String,
    pub header: String,
    pub options: Vec<StoredSessionQuestionOption>,
    pub multi_select: bool,
    pub allow_other: bool,
    /// Mask this single free-text answer in browser/public projections. The
    /// validated value remains model-visible so the conversation can use it;
    /// this is not an end-to-end secret-vault contract.
    pub secret: bool,
}

/// The strict durable payload attached to a pending `session_question`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredSessionQuestionPayload {
    pub request_id: String,
    pub questions: Vec<StoredSessionQuestionItem>,
}

/// The only accepted HTTP/domain answer shapes. Question metadata determines
/// which variant is valid for each question.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SessionQuestionAnswerValue {
    Single(String),
    Multiple(Vec<String>),
}

pub type SessionQuestionAnswers = BTreeMap<String, SessionQuestionAnswerValue>;

/// One validated response with both disclosure projections. Raw answers stay
/// typed so the persistence owner can retain them without parsing model text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalSessionQuestionResponse {
    pub request_id: String,
    pub model_content: String,
    pub public_content: String,
    pub raw_answers: SessionQuestionAnswers,
    /// Stable question-order list used by public persistence/read projections
    /// to remove or mask raw values without re-reading the question payload.
    pub secret_answer_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SessionQuestionResponseError {
    #[error("session question request_id must be non-empty")]
    EmptyRequestId,
    #[error("session question must contain at least one question")]
    EmptyQuestions,
    #[error("session question {index} has an empty id")]
    EmptyQuestionId { index: usize },
    #[error("session question '{question_id}' has empty question text")]
    EmptyQuestionText { question_id: String },
    #[error("session question '{question_id}' has an empty header")]
    EmptyQuestionHeader { question_id: String },
    #[error("session question id '{question_id}' is duplicated")]
    DuplicateQuestionId { question_id: String },
    #[error("session question '{question_id}' has an empty option label at index {index}")]
    EmptyOptionLabel { question_id: String, index: usize },
    #[error("session question '{question_id}' has duplicate option label '{label}'")]
    DuplicateOptionLabel { question_id: String, label: String },
    #[error("secret session question '{question_id}' must not advertise options")]
    SecretQuestionWithOptions { question_id: String },
    #[error("free-text session question '{question_id}' must accept one answer")]
    MultiSelectFreeTextQuestion { question_id: String },
    #[error("answer references unknown session question '{question_id}'")]
    UnknownAnswer { question_id: String },
    #[error("answer is missing for session question '{question_id}'")]
    MissingAnswer { question_id: String },
    #[error("session question '{question_id}' requires one string answer")]
    ExpectedSingleAnswer { question_id: String },
    #[error("session question '{question_id}' requires an array answer")]
    ExpectedMultipleAnswers { question_id: String },
    #[error("session question '{question_id}' requires a non-empty answer")]
    EmptyAnswer { question_id: String },
    #[error("session question '{question_id}' contains a duplicate selection")]
    DuplicateSelection { question_id: String },
    #[error("answer for session question '{question_id}' is not an allowed option")]
    AnswerNotAllowed { question_id: String },
    #[error("session question '{question_id}' accepts at most one custom answer")]
    TooManyOtherAnswers { question_id: String },
    #[error("stored session question response is missing its public content projection")]
    MissingPublicContent,
}

fn is_blank(value: &str) -> bool {
    value.trim().is_empty()
}

/// Validate the durable question independently of the worker that produced it.
pub fn validate_stored_session_question(
    question: &StoredSessionQuestionPayload,
) -> Result<(), SessionQuestionResponseError> {
    if is_blank(&question.request_id) {
        return Err(SessionQuestionResponseError::EmptyRequestId);
    }
    if question.questions.is_empty() {
        return Err(SessionQuestionResponseError::EmptyQuestions);
    }

    let mut question_ids = BTreeSet::new();
    for (question_index, item) in question.questions.iter().enumerate() {
        if is_blank(&item.id) {
            return Err(SessionQuestionResponseError::EmptyQuestionId {
                index: question_index,
            });
        }
        if !question_ids.insert(item.id.as_str()) {
            return Err(SessionQuestionResponseError::DuplicateQuestionId {
                question_id: item.id.clone(),
            });
        }
        if is_blank(&item.question) {
            return Err(SessionQuestionResponseError::EmptyQuestionText {
                question_id: item.id.clone(),
            });
        }
        if is_blank(&item.header) {
            return Err(SessionQuestionResponseError::EmptyQuestionHeader {
                question_id: item.id.clone(),
            });
        }

        let mut option_labels = BTreeSet::new();
        for (option_index, option) in item.options.iter().enumerate() {
            if is_blank(&option.label) {
                return Err(SessionQuestionResponseError::EmptyOptionLabel {
                    question_id: item.id.clone(),
                    index: option_index,
                });
            }
            if !option_labels.insert(option.label.as_str()) {
                return Err(SessionQuestionResponseError::DuplicateOptionLabel {
                    question_id: item.id.clone(),
                    label: option.label.clone(),
                });
            }
        }
        // These are constructibility invariants, not UI fallbacks. The one
        // canonical browser renders secret questions as one masked text input,
        // and renders multi-select only from advertised options.
        if item.secret && !item.options.is_empty() {
            return Err(SessionQuestionResponseError::SecretQuestionWithOptions {
                question_id: item.id.clone(),
            });
        }
        if item.multi_select && item.options.is_empty() {
            return Err(SessionQuestionResponseError::MultiSelectFreeTextQuestion {
                question_id: item.id.clone(),
            });
        }
    }
    Ok(())
}

fn validate_selected_values(
    question: &StoredSessionQuestionItem,
    values: &[String],
) -> Result<(), SessionQuestionResponseError> {
    if values.is_empty() || values.iter().any(|value| is_blank(value)) {
        return Err(SessionQuestionResponseError::EmptyAnswer {
            question_id: question.id.clone(),
        });
    }

    let mut selected = BTreeSet::new();
    if values.iter().any(|value| !selected.insert(value.as_str())) {
        return Err(SessionQuestionResponseError::DuplicateSelection {
            question_id: question.id.clone(),
        });
    }

    // A question without options is explicitly a direct-input question. When
    // options exist, arbitrary values require allow_other=true.
    if !question.options.is_empty() {
        let allowed: BTreeSet<&str> = question
            .options
            .iter()
            .map(|option| option.label.as_str())
            .collect();
        let other_count = values
            .iter()
            .filter(|value| !allowed.contains(value.as_str()))
            .count();
        if !question.allow_other && other_count > 0 {
            return Err(SessionQuestionResponseError::AnswerNotAllowed {
                question_id: question.id.clone(),
            });
        }
        if question.allow_other && other_count > 1 {
            return Err(SessionQuestionResponseError::TooManyOtherAnswers {
                question_id: question.id.clone(),
            });
        }
    }
    Ok(())
}

fn answer_text(answer: &SessionQuestionAnswerValue) -> String {
    match answer {
        SessionQuestionAnswerValue::Single(value) => value.clone(),
        SessionQuestionAnswerValue::Multiple(values) => values.join(", "),
    }
}

/// Validate one complete answer submission and derive the only model/public
/// response projections. The answer map must cover the stored question set
/// exactly; no partial or extraneous submission is accepted.
pub fn validate_and_project_session_question_response(
    question: &StoredSessionQuestionPayload,
    answers: SessionQuestionAnswers,
) -> Result<CanonicalSessionQuestionResponse, SessionQuestionResponseError> {
    validate_stored_session_question(question)?;

    let known_ids: BTreeSet<&str> = question
        .questions
        .iter()
        .map(|item| item.id.as_str())
        .collect();
    if let Some(question_id) = answers.keys().find(|id| !known_ids.contains(id.as_str())) {
        return Err(SessionQuestionResponseError::UnknownAnswer {
            question_id: question_id.clone(),
        });
    }
    if let Some(item) = question
        .questions
        .iter()
        .find(|item| !answers.contains_key(&item.id))
    {
        return Err(SessionQuestionResponseError::MissingAnswer {
            question_id: item.id.clone(),
        });
    }

    let mut model_lines = Vec::with_capacity(question.questions.len());
    let mut public_lines = Vec::with_capacity(question.questions.len());
    let mut secret_answer_ids = Vec::new();
    for item in &question.questions {
        let answer = answers
            .get(&item.id)
            .expect("exact answer-key validation guarantees an answer");
        match (item.multi_select, answer) {
            (false, SessionQuestionAnswerValue::Single(value)) => {
                validate_selected_values(item, std::slice::from_ref(value))?;
            }
            (false, SessionQuestionAnswerValue::Multiple(_)) => {
                return Err(SessionQuestionResponseError::ExpectedSingleAnswer {
                    question_id: item.id.clone(),
                });
            }
            (true, SessionQuestionAnswerValue::Multiple(values)) => {
                validate_selected_values(item, values)?;
            }
            (true, SessionQuestionAnswerValue::Single(_)) => {
                return Err(SessionQuestionResponseError::ExpectedMultipleAnswers {
                    question_id: item.id.clone(),
                });
            }
        }

        model_lines.push(format!("- {}: {}", item.header, answer_text(answer)));
        if item.secret {
            public_lines.push(format!("- {}: {REDACTED_SESSION_ANSWER}", item.header));
            secret_answer_ids.push(item.id.clone());
        } else {
            public_lines.push(format!("- {}: {}", item.header, answer_text(answer)));
        }
    }

    Ok(CanonicalSessionQuestionResponse {
        request_id: question.request_id.clone(),
        model_content: model_lines.join("\n"),
        public_content: public_lines.join("\n"),
        raw_answers: answers,
        secret_answer_ids,
    })
}

/// Project trusted model history to the corresponding public HTTP/SSE/UI
/// payload. Ingress derives and stores both strings once; read adapters only
/// select the public view and never reinterpret question metadata.
pub fn public_session_question_response_payload(
    payload: &Value,
) -> Result<Value, SessionQuestionResponseError> {
    if payload.get("action").and_then(Value::as_str) != Some("session_question_response") {
        return Ok(payload.clone());
    }
    let public_content = payload
        .get("public_content")
        .and_then(Value::as_str)
        .ok_or(SessionQuestionResponseError::MissingPublicContent)?
        .to_string();
    let mut projected = payload.clone();
    let object = projected
        .as_object_mut()
        .ok_or(SessionQuestionResponseError::MissingPublicContent)?;
    object.insert("content".to_string(), Value::String(public_content));
    object.remove("public_content");
    Ok(projected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn option(label: &str) -> StoredSessionQuestionOption {
        StoredSessionQuestionOption {
            label: label.to_string(),
            description: String::new(),
        }
    }

    fn item(
        id: &str,
        header: &str,
        options: &[&str],
        multi_select: bool,
        allow_other: bool,
        secret: bool,
    ) -> StoredSessionQuestionItem {
        StoredSessionQuestionItem {
            id: id.to_string(),
            question: format!("Answer {header}"),
            header: header.to_string(),
            options: options.iter().map(|label| option(label)).collect(),
            multi_select,
            allow_other,
            secret,
        }
    }

    fn payload(questions: Vec<StoredSessionQuestionItem>) -> StoredSessionQuestionPayload {
        StoredSessionQuestionPayload {
            request_id: "request-1".to_string(),
            questions,
        }
    }

    fn single(value: &str) -> SessionQuestionAnswerValue {
        SessionQuestionAnswerValue::Single(value.to_string())
    }

    fn multiple(values: &[&str]) -> SessionQuestionAnswerValue {
        SessionQuestionAnswerValue::Multiple(values.iter().map(|value| value.to_string()).collect())
    }

    #[test]
    fn strict_stored_payload_rejects_unknown_missing_and_wrong_typed_fields() {
        let unknown = serde_json::from_value::<StoredSessionQuestionPayload>(json!({
            "request_id": "request-1",
            "questions": [],
            "legacy_questions": [],
        }));
        assert!(unknown.is_err());

        let missing = serde_json::from_value::<StoredSessionQuestionPayload>(json!({
            "request_id": "request-1",
        }));
        assert!(missing.is_err());

        let wrong_type = serde_json::from_value::<StoredSessionQuestionPayload>(json!({
            "request_id": "request-1",
            "questions": [{
                "id": "target",
                "question": "Choose",
                "header": "Target",
                "options": [],
                "multi_select": "false",
                "allow_other": false,
                "secret": false,
            }],
        }));
        assert!(wrong_type.is_err());
    }

    #[test]
    fn answer_value_deserializes_only_string_or_string_array() {
        assert_eq!(
            serde_json::from_value::<SessionQuestionAnswerValue>(json!("yes")).unwrap(),
            single("yes")
        );
        assert_eq!(
            serde_json::from_value::<SessionQuestionAnswerValue>(json!(["a", "b"])).unwrap(),
            multiple(&["a", "b"])
        );
        for invalid in [
            json!(true),
            json!(1),
            json!(null),
            json!({"value": "yes"}),
            json!([1]),
        ] {
            assert!(serde_json::from_value::<SessionQuestionAnswerValue>(invalid).is_err());
        }
    }

    #[test]
    fn stored_question_requires_nonempty_identity_text_and_questions() {
        let mut question = payload(vec![item("target", "Target", &[], false, false, false)]);
        question.request_id = "  ".to_string();
        assert_eq!(
            validate_stored_session_question(&question),
            Err(SessionQuestionResponseError::EmptyRequestId)
        );

        question.request_id = "request-1".to_string();
        question.questions.clear();
        assert_eq!(
            validate_stored_session_question(&question),
            Err(SessionQuestionResponseError::EmptyQuestions)
        );

        let mut blank_id = item(" ", "Target", &[], false, false, false);
        assert_eq!(
            validate_stored_session_question(&payload(vec![blank_id.clone()])),
            Err(SessionQuestionResponseError::EmptyQuestionId { index: 0 })
        );
        blank_id.id = "target".to_string();
        blank_id.question = "\t".to_string();
        assert_eq!(
            validate_stored_session_question(&payload(vec![blank_id.clone()])),
            Err(SessionQuestionResponseError::EmptyQuestionText {
                question_id: "target".to_string(),
            })
        );
        blank_id.question = "Choose".to_string();
        blank_id.header = "\n".to_string();
        assert_eq!(
            validate_stored_session_question(&payload(vec![blank_id])),
            Err(SessionQuestionResponseError::EmptyQuestionHeader {
                question_id: "target".to_string(),
            })
        );
    }

    #[test]
    fn stored_question_rejects_duplicate_question_ids() {
        let question = payload(vec![
            item("target", "Target", &[], false, false, false),
            item("target", "Other target", &[], false, false, false),
        ]);
        assert_eq!(
            validate_stored_session_question(&question),
            Err(SessionQuestionResponseError::DuplicateQuestionId {
                question_id: "target".to_string(),
            })
        );
    }

    #[test]
    fn stored_question_rejects_empty_and_duplicate_option_labels() {
        let empty = payload(vec![item(
            "target",
            "Target",
            &["Production", " "],
            false,
            false,
            false,
        )]);
        assert_eq!(
            validate_stored_session_question(&empty),
            Err(SessionQuestionResponseError::EmptyOptionLabel {
                question_id: "target".to_string(),
                index: 1,
            })
        );

        let duplicate = payload(vec![item(
            "target",
            "Target",
            &["Production", "Production"],
            false,
            false,
            false,
        )]);
        assert_eq!(
            validate_stored_session_question(&duplicate),
            Err(SessionQuestionResponseError::DuplicateOptionLabel {
                question_id: "target".to_string(),
                label: "Production".to_string(),
            })
        );
    }

    #[test]
    fn exact_answer_key_set_rejects_unknown_then_missing_answers() {
        let question = payload(vec![
            item("target", "Target", &[], false, false, false),
            item("region", "Region", &[], false, false, false),
        ]);
        assert_eq!(
            validate_and_project_session_question_response(
                &question,
                BTreeMap::from([
                    ("target".to_string(), single("Production")),
                    ("unexpected".to_string(), single("value")),
                ]),
            ),
            Err(SessionQuestionResponseError::UnknownAnswer {
                question_id: "unexpected".to_string(),
            })
        );
        assert_eq!(
            validate_and_project_session_question_response(
                &question,
                BTreeMap::from([("target".to_string(), single("Production"))]),
            ),
            Err(SessionQuestionResponseError::MissingAnswer {
                question_id: "region".to_string(),
            })
        );
    }

    #[test]
    fn answer_shape_must_match_single_or_multi_select() {
        let single_question = payload(vec![item("target", "Target", &[], false, false, false)]);
        assert_eq!(
            validate_and_project_session_question_response(
                &single_question,
                BTreeMap::from([("target".to_string(), multiple(&["Production"]))]),
            ),
            Err(SessionQuestionResponseError::ExpectedSingleAnswer {
                question_id: "target".to_string(),
            })
        );

        let multi_question = payload(vec![item(
            "regions",
            "Regions",
            &["us-west"],
            true,
            false,
            false,
        )]);
        assert_eq!(
            validate_and_project_session_question_response(
                &multi_question,
                BTreeMap::from([("regions".to_string(), single("us-west"))]),
            ),
            Err(SessionQuestionResponseError::ExpectedMultipleAnswers {
                question_id: "regions".to_string(),
            })
        );
    }

    #[test]
    fn answers_and_multi_select_values_must_be_nonempty() {
        let single_question = payload(vec![item("target", "Target", &[], false, false, false)]);
        assert_eq!(
            validate_and_project_session_question_response(
                &single_question,
                BTreeMap::from([("target".to_string(), single(" \t"))]),
            ),
            Err(SessionQuestionResponseError::EmptyAnswer {
                question_id: "target".to_string(),
            })
        );

        let multi_question = payload(vec![item(
            "regions",
            "Regions",
            &["us-west"],
            true,
            false,
            false,
        )]);
        for answer in [multiple(&[]), multiple(&["us-west", " "])] {
            assert_eq!(
                validate_and_project_session_question_response(
                    &multi_question,
                    BTreeMap::from([("regions".to_string(), answer)]),
                ),
                Err(SessionQuestionResponseError::EmptyAnswer {
                    question_id: "regions".to_string(),
                })
            );
        }
    }

    #[test]
    fn multi_select_rejects_duplicate_selections() {
        let question = payload(vec![item(
            "regions",
            "Regions",
            &["us-west", "us-east"],
            true,
            false,
            false,
        )]);
        assert_eq!(
            validate_and_project_session_question_response(
                &question,
                BTreeMap::from([("regions".to_string(), multiple(&["us-west", "us-west"]),)]),
            ),
            Err(SessionQuestionResponseError::DuplicateSelection {
                question_id: "regions".to_string(),
            })
        );
    }

    #[test]
    fn configured_options_are_closed_unless_allow_other_is_enabled() {
        let closed = payload(vec![item(
            "target",
            "Target",
            &["Production", "Staging"],
            false,
            false,
            false,
        )]);
        assert_eq!(
            validate_and_project_session_question_response(
                &closed,
                BTreeMap::from([("target".to_string(), single("Development"))]),
            ),
            Err(SessionQuestionResponseError::AnswerNotAllowed {
                question_id: "target".to_string(),
            })
        );

        let open = payload(vec![item(
            "targets",
            "Targets",
            &["Production", "Staging"],
            true,
            true,
            false,
        )]);
        let response = validate_and_project_session_question_response(
            &open,
            BTreeMap::from([(
                "targets".to_string(),
                multiple(&["Production", "Development"]),
            )]),
        )
        .unwrap();
        assert_eq!(response.model_content, "- Targets: Production, Development");
    }

    #[test]
    fn configured_options_allow_at_most_one_custom_multi_select_value() {
        let question = payload(vec![item(
            "targets",
            "Targets",
            &["Production", "Staging"],
            true,
            true,
            false,
        )]);
        assert_eq!(
            validate_and_project_session_question_response(
                &question,
                BTreeMap::from([("targets".to_string(), multiple(&["Development", "Testing"]),)]),
            ),
            Err(SessionQuestionResponseError::TooManyOtherAnswers {
                question_id: "targets".to_string(),
            })
        );

        let response = validate_and_project_session_question_response(
            &question,
            BTreeMap::from([(
                "targets".to_string(),
                multiple(&["Production", "Development"]),
            )]),
        )
        .unwrap();
        assert_eq!(response.model_content, "- Targets: Production, Development");
    }

    #[test]
    fn no_options_means_one_direct_input_even_when_allow_other_is_false() {
        let question = payload(vec![item("note", "Note", &[], false, false, false)]);
        let response = validate_and_project_session_question_response(
            &question,
            BTreeMap::from([("note".to_string(), single("free-form text"))]),
        )
        .unwrap();
        assert_eq!(response.model_content, "- Note: free-form text");
    }

    #[test]
    fn stored_question_rejects_shapes_the_browser_cannot_answer() {
        let secret_options = payload(vec![item(
            "token",
            "Token",
            &["hidden-choice"],
            false,
            false,
            true,
        )]);
        assert_eq!(
            validate_stored_session_question(&secret_options),
            Err(SessionQuestionResponseError::SecretQuestionWithOptions {
                question_id: "token".to_string(),
            })
        );

        let free_text_multi = payload(vec![item("tags", "Tags", &[], true, false, false)]);
        assert_eq!(
            validate_stored_session_question(&free_text_multi),
            Err(SessionQuestionResponseError::MultiSelectFreeTextQuestion {
                question_id: "tags".to_string(),
            })
        );
    }

    #[test]
    fn canonical_projection_follows_question_order_and_redacts_only_public_secrets() {
        let question = payload(vec![
            item(
                "target",
                "Target",
                &["Production", "Staging"],
                false,
                false,
                false,
            ),
            item("token", "API token", &[], false, false, true),
            item(
                "regions",
                "Regions",
                &["us-west", "us-east"],
                true,
                false,
                false,
            ),
        ]);
        // BTreeMap key order intentionally differs from question order.
        let answers = BTreeMap::from([
            ("regions".to_string(), multiple(&["us-west", "us-east"])),
            ("target".to_string(), single("Production")),
            ("token".to_string(), single("  top secret  ")),
        ]);
        let response =
            validate_and_project_session_question_response(&question, answers.clone()).unwrap();

        assert_eq!(response.request_id, "request-1");
        assert_eq!(response.raw_answers, answers);
        assert_eq!(response.secret_answer_ids, vec!["token"]);
        assert_eq!(
            response.model_content,
            "- Target: Production\n- API token:   top secret  \n- Regions: us-west, us-east"
        );
        assert_eq!(
            response.public_content,
            "- Target: Production\n- API token: [redacted]\n- Regions: us-west, us-east"
        );
        assert!(!response.public_content.contains("top secret"));
    }

    #[test]
    fn public_payload_projection_replaces_model_content_and_fails_closed() {
        let payload = json!({
            "action": "session_question_response",
            "content": "- API token: top secret",
            "public_content": "- API token: [redacted]",
            "answers": {},
            "secret_answer_ids": ["token"],
        });
        let projected = public_session_question_response_payload(&payload).unwrap();
        assert_eq!(projected["content"], "- API token: [redacted]");
        assert!(projected.get("public_content").is_none());
        assert!(!projected.to_string().contains("top secret"));

        assert_eq!(
            public_session_question_response_payload(&json!({
                "action": "session_question_response",
                "content": "top secret",
            })),
            Err(SessionQuestionResponseError::MissingPublicContent)
        );
        let unrelated = json!({"action": "permission_request_response", "content": "ok"});
        assert_eq!(
            public_session_question_response_payload(&unrelated).unwrap(),
            unrelated
        );
    }
}
