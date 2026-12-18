use crate::ApplicationError;

use athena_core_control_service::{gate_wire::gate_create_from_input, store::GateCreate};
use serde_json::json;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{errors::bad_request_error, types::SetGateBudgetRequest};

pub(crate) fn gate_create_from_request(
    run_id: Uuid,
    user_id: Uuid,
    request: athena_proto::run::v1::GateDefinition,
) -> Result<GateCreate, ApplicationError> {
    let value = crate::run_api::decode_gate(request, "gate")?;
    let request = serde_json::from_value(value)
        .map_err(|error| bad_request_error(format!("invalid gate: {error}")))?;
    gate_create_from_input(run_id, Some(user_id), request).map_err(bad_request_error)
}

pub(crate) fn gate_request_digest(gate: &GateCreate) -> Result<String, ApplicationError> {
    let mut request = json!({
        "created_by": gate.created_by,
        "name": gate.name,
        "description": gate.description,
        "predicate": gate.predicate.to_value(),
        "actions": gate.actions.iter().map(|action| action.replay_identity_value()).collect::<Vec<_>>(),
        "budget": gate.budget,
    });
    if let Some(schema) = gate.input_schema.as_ref() {
        request["input_schema"] = schema.clone();
    }
    let encoded = athena_core_control::canonical_json_bytes(&request)
        .map_err(|error| bad_request_error(format!("gate request digest failed: {error}")))?;
    Ok(format!("{:x}", Sha256::digest(encoded)))
}

pub(crate) fn validate_idempotency_key(value: &str) -> Result<(), ApplicationError> {
    if value.is_empty()
        || value.trim() != value
        || value.len() > 255
        || value.as_bytes().contains(&0)
    {
        return Err(bad_request_error(
            "idempotency_key must be non-empty, trimmed, NUL-free, and at most 255 bytes",
        ));
    }
    Ok(())
}

pub(super) fn gate_budget_from_request(
    request: SetGateBudgetRequest,
) -> Result<Option<i64>, ApplicationError> {
    decode_gate_budget(request.budget)
}

pub(crate) fn decode_gate_budget(
    budget: athena_proto::run::v1::GateBudget,
) -> Result<Option<i64>, ApplicationError> {
    use athena_proto::run::v1::gate_budget::Budget;
    match budget.budget {
        Some(Budget::Unlimited(_)) => Ok(None),
        Some(Budget::Remaining(value)) => i64::try_from(value)
            .map(Some)
            .map_err(|_| bad_request_error("gate budget exceeds the supported range")),
        None => Err(bad_request_error(
            "budget must select remaining or unlimited",
        )),
    }
}

pub(super) fn parse_uuid(value: &str, field: &'static str) -> Result<Uuid, ApplicationError> {
    Uuid::parse_str(value).map_err(|_| bad_request_error(format!("{field} must be a UUID")))
}

pub(crate) fn gate_firing_page(
    before_sequence: Option<i64>,
    limit: Option<i64>,
) -> Result<(Option<i64>, i64), ApplicationError> {
    if before_sequence.is_some_and(|value| value < 1) {
        return Err(bad_request_error(
            "before_sequence must be a positive integer",
        ));
    }
    let limit = limit.unwrap_or(25);
    if !(1..=100).contains(&limit) {
        return Err(bad_request_error("limit must be between 1 and 100"));
    }
    Ok((before_sequence, limit))
}
