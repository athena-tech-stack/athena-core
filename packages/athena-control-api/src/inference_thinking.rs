//! Conversion at the Agent and worker transport boundaries.

use athena_core_control::inference::ThinkingChoice;
use athena_proto::common::v1::{self as pb, thinking_choice::Control};

pub(crate) fn from_wire(
    value: pb::ThinkingChoice,
) -> Result<ThinkingChoice, crate::ApplicationError> {
    match value.control {
        Some(Control::Effort(name)) => Ok(ThinkingChoice::Effort(name)),
        Some(Control::BudgetTokens(tokens)) => Ok(ThinkingChoice::BudgetTokens(tokens)),
        None => Err(crate::ApplicationError::known_invalid(
            "invalid_thinking",
            "thinking",
            "thinking must contain a control",
        )),
    }
}

pub(crate) fn to_wire(value: ThinkingChoice) -> pb::ThinkingChoice {
    pb::ThinkingChoice {
        control: Some(match value {
            ThinkingChoice::Effort(name) => Control::Effort(name),
            ThinkingChoice::BudgetTokens(tokens) => Control::BudgetTokens(tokens),
        }),
    }
}

pub(crate) fn from_storage(
    value: Option<serde_json::Value>,
) -> Result<Option<ThinkingChoice>, crate::ApplicationError> {
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| crate::ApplicationError::known_internal("invalid stored thinking choice"))
}
