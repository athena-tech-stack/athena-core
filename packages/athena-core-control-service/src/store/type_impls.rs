use super::{ActionAttemptCapability, ExecutionOutputOwner};

impl std::fmt::Debug for ActionAttemptCapability {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ActionAttemptCapability([REDACTED])")
    }
}

impl ExecutionOutputOwner {
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Attempt(_) => "attempt",
            Self::Run => "run",
        }
    }

    pub const fn execution_attempt_id(self) -> Option<uuid::Uuid> {
        match self {
            Self::Attempt(execution_attempt_id) => Some(execution_attempt_id),
            Self::Run => None,
        }
    }
}
