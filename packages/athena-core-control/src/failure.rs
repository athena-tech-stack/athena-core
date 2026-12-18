use serde::{Deserialize, Serialize};

/// Stable classification shared by every externally visible Athena failure.
/// Domain errors stay local until their owning application boundary projects
/// them into this contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    InvalidArgument,
    Unauthenticated,
    PermissionDenied,
    NotFound,
    Conflict,
    FailedPrecondition,
    ResourceExhausted,
    Unavailable,
    Internal,
}

/// Whether Athena knows that a failed mutation did not take effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FailureCertainty {
    Known,
    Unknown,
}

/// One small, transport-neutral failure value for external and durable
/// boundaries. `retryable` is a producer-owned fact, not a retry policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Failure {
    pub kind: FailureKind,
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub certainty: FailureCertainty,
}

impl Failure {
    pub fn known(kind: FailureKind, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind,
            code: code.into(),
            message: message.into(),
            retryable: false,
            certainty: FailureCertainty::Known,
        }
    }

    pub fn outcome_unknown(
        kind: FailureKind,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            certainty: FailureCertainty::Unknown,
            ..Self::known(kind, code, message)
        }
    }

    pub fn retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.code.is_empty() || self.code.trim() != self.code {
            return Err("failure code must be non-empty normalized text");
        }
        if self.message.is_empty() || self.message.trim() != self.message {
            return Err("failure message must be non-empty normalized text");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_has_one_exact_json_shape() {
        let failure = Failure::outcome_unknown(
            FailureKind::Unavailable,
            "daemon_unavailable",
            "The selected daemon is unavailable",
        )
        .retryable(true);

        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({
                "kind": "unavailable",
                "code": "daemon_unavailable",
                "message": "The selected daemon is unavailable",
                "retryable": true,
                "certainty": "unknown",
            })
        );
    }

    #[test]
    fn constructors_require_and_preserve_explicit_outcome_certainty() {
        let known = Failure::known(FailureKind::Internal, "failed", "failed");
        let unknown = Failure::outcome_unknown(FailureKind::Internal, "failed", "failed");

        assert_eq!(known.certainty, FailureCertainty::Known);
        assert_eq!(unknown.certainty, FailureCertainty::Unknown);
        assert_eq!(known.retryable, unknown.retryable);
    }

    #[test]
    fn failure_rejects_empty_or_unnormalized_identity_text() {
        assert!(Failure::known(FailureKind::Internal, "", "message")
            .validate()
            .is_err());
        assert!(Failure::known(FailureKind::Internal, " code", "message")
            .validate()
            .is_err());
        assert!(Failure::known(FailureKind::Internal, "code", "message ")
            .validate()
            .is_err());
    }
}
