use crate::ApplicationError;

use uuid::Uuid;

use super::errors::bad_request_error;

pub(super) fn parse_uuid(value: &str, field: &'static str) -> Result<Uuid, ApplicationError> {
    Uuid::parse_str(value).map_err(|_| bad_request_error(format!("{field} must be a UUID")))
}

pub(super) fn parse_uuid_list(
    values: &[String],
    field: &'static str,
) -> Result<Vec<Uuid>, ApplicationError> {
    values
        .iter()
        .map(|value| parse_uuid(value, field))
        .collect()
}

pub(super) fn clean_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}
