#[cfg(test)]
use athena_core_control::FailureKind;
use uuid::Uuid;

use crate::endpoint_runtime::EndpointApplicationError;

use super::ATHENA_WORKSPACE_ENV;

pub(super) fn worker_command(
    language: &str,
    prefix: &[String],
) -> Result<(String, Vec<String>), EndpointApplicationError> {
    if prefix.is_empty()
        || prefix
            .iter()
            .any(|part| part.is_empty() || part.trim() != part || part.contains('\0'))
    {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            "process executable argv must be explicit and normalized",
        ));
    }
    if !athena_proto::block_worker::supports_language(language) {
        return Err(EndpointApplicationError::known_failed_precondition(
            "block_worker_unavailable",
            format!("no typed {language} BlockWorker runtime is available"),
        ));
    }
    let mut arguments = prefix.iter().skip(1).cloned().collect::<Vec<_>>();
    arguments.extend(["-m".to_owned(), "athena.harness".to_owned()]);
    Ok((prefix[0].clone(), arguments))
}

pub(super) fn validate_environment_name(name: &str) -> Result<(), EndpointApplicationError> {
    if name.is_empty()
        || name.trim() != name
        || name.contains('=')
        || name.contains('\0')
        || name.starts_with("ATHENA_BLOCK_WORKER_")
        || matches!(
            name,
            "ATHENA_CONTROL_ENDPOINT" | "ATHENA_API_URL" | ATHENA_WORKSPACE_ENV
        )
    {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_environment",
            format!("environment variable name {name:?} is invalid or reserved"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workers_reject_local_and_credential_bearing_endpoints() {
        for endpoint in [
            "unix:///tmp/worker.sock",
            "http://localhost:8000",
            "https://user:password@host",
            "https://host/path",
            "https://host?token=secret",
        ] {
            assert_eq!(
                require_worker_endpoint(endpoint).unwrap_err().code,
                "invalid_worker_endpoint"
            );
        }
        require_worker_endpoint("https://host:8443").unwrap();
    }

    #[test]
    fn workspace_environment_is_runtime_owned() {
        let error = validate_environment_name(ATHENA_WORKSPACE_ENV)
            .expect_err("workspace path must come from the selected execution backend");
        assert_eq!(error.code, "invalid_environment");
        assert_eq!(error.kind, FailureKind::InvalidArgument);
    }

    #[test]
    fn assignment_validation_owns_its_failure_kind() {
        let error = require_uuid("not-a-uuid", "execution_attempt_id")
            .expect_err("invalid assignment identity must be rejected");

        assert_eq!(error.kind, FailureKind::InvalidArgument);
        assert!(!error.retryable);
    }
}

pub(super) fn require_uuid(value: &str, field: &str) -> Result<(), EndpointApplicationError> {
    let parsed = Uuid::parse_str(value).map_err(|_| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            format!("{field} must be a UUID"),
        )
    })?;
    if parsed.to_string() != value {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            format!("{field} must use canonical UUID spelling"),
        ));
    }
    Ok(())
}

pub(super) fn require_text(value: &str, field: &str) -> Result<(), EndpointApplicationError> {
    if value.is_empty() || value.trim() != value {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_assignment",
            format!("{field} must be non-empty and normalized"),
        ));
    }
    Ok(())
}

/// Every backend connects to the same public worker service.
pub(super) fn require_worker_endpoint(endpoint: &str) -> Result<(), EndpointApplicationError> {
    let url = url::Url::parse(endpoint).map_err(|error| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_worker_endpoint",
            format!("Block worker endpoint is invalid: {error}"),
        )
    })?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_worker_endpoint",
            "Block workers require an HTTPS origin without credentials, path, query, or fragment",
        ));
    }
    Ok(())
}
