use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const RUNTIME_CALL_KEY_MAX_BYTES: usize = 255;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeCallState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Killed,
}

impl RuntimeCallState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Killed => "killed",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Killed)
    }

    pub fn parse(value: &str) -> Result<Self, RuntimeCallDecisionError> {
        match value {
            "pending" => Ok(Self::Pending),
            "running" => Ok(Self::Running),
            "succeeded" => Ok(Self::Succeeded),
            "failed" => Ok(Self::Failed),
            "killed" => Ok(Self::Killed),
            other => Err(RuntimeCallDecisionError::InvalidState {
                value: other.to_string(),
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeCallTransition {
    pub from: RuntimeCallState,
    pub to: RuntimeCallState,
    pub changed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeCallReplayDecision {
    Create,
    Replay,
    Conflict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeCallConsumeDecision {
    Wait,
    Consume,
    Replay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeCallCancelDecision {
    /// A pending call has no admitted child and can be killed immediately.
    KillPending,
    /// A running call retains its state while its child cancellation is driven.
    RequestChildCancellation,
    /// The same request was already recorded.
    Replay,
    /// Terminal calls are immutable and need no cancellation work.
    Terminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeCallParentCompletionDecision {
    Complete,
    RejectUnfinished,
    RejectUnconsumed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeCallParentCompletionFact {
    pub state: RuntimeCallState,
    pub result_consumed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RuntimeCallDecisionError {
    #[error("runtime call state {value:?} is invalid")]
    InvalidState { value: String },
    #[error("runtime call transition from {from:?} to {to:?} is not allowed")]
    InvalidTransition {
        from: RuntimeCallState,
        to: RuntimeCallState,
    },
    #[error("runtime call key must be non-empty, trimmed, and at most 255 bytes")]
    InvalidCallKey,
    #[error("runtime call request hash must be a lowercase sha256 hex digest")]
    InvalidRequestHash,
}

pub fn validate_runtime_call_key(call_key: &str) -> Result<(), RuntimeCallDecisionError> {
    if call_key.is_empty()
        || call_key.trim() != call_key
        || call_key.len() > RUNTIME_CALL_KEY_MAX_BYTES
    {
        return Err(RuntimeCallDecisionError::InvalidCallKey);
    }
    Ok(())
}

pub fn validate_runtime_call_request_hash(
    request_hash: &str,
) -> Result<(), RuntimeCallDecisionError> {
    if request_hash.len() != 64
        || !request_hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(RuntimeCallDecisionError::InvalidRequestHash);
    }
    Ok(())
}

/// Hash an authored request after recursively sorting every object key.
///
/// The caller supplies the server-owned authored source, selector, and durable
/// input lineage. Exact target resolution is deliberately excluded so retrying
/// one authored call remains stable after branch movement.
pub fn canonical_runtime_call_request_hash(request: &Value) -> String {
    let encoded = crate::canonical_json_bytes(request)
        .expect("serializing canonical runtime-call JSON cannot fail");
    format!("{:x}", Sha256::digest(encoded))
}

pub fn runtime_call_replay_decision(
    existing_request_hash: Option<&str>,
    requested_request_hash: &str,
) -> Result<RuntimeCallReplayDecision, RuntimeCallDecisionError> {
    validate_runtime_call_request_hash(requested_request_hash)?;
    let Some(existing_request_hash) = existing_request_hash else {
        return Ok(RuntimeCallReplayDecision::Create);
    };
    validate_runtime_call_request_hash(existing_request_hash)?;
    Ok(if existing_request_hash == requested_request_hash {
        RuntimeCallReplayDecision::Replay
    } else {
        RuntimeCallReplayDecision::Conflict
    })
}

pub fn transition_runtime_call_state(
    from: RuntimeCallState,
    to: RuntimeCallState,
) -> Result<RuntimeCallTransition, RuntimeCallDecisionError> {
    if from == to {
        return Ok(RuntimeCallTransition {
            from,
            to,
            changed: false,
        });
    }
    let allowed = matches!(
        (from, to),
        (
            RuntimeCallState::Pending,
            RuntimeCallState::Running
                | RuntimeCallState::Succeeded
                | RuntimeCallState::Failed
                | RuntimeCallState::Killed
        ) | (
            RuntimeCallState::Running,
            RuntimeCallState::Succeeded | RuntimeCallState::Failed | RuntimeCallState::Killed
        )
    );
    if !allowed {
        return Err(RuntimeCallDecisionError::InvalidTransition { from, to });
    }
    Ok(RuntimeCallTransition {
        from,
        to,
        changed: true,
    })
}

pub const fn runtime_call_consume_decision(
    state: RuntimeCallState,
    result_consumed: bool,
) -> RuntimeCallConsumeDecision {
    if !state.is_terminal() {
        RuntimeCallConsumeDecision::Wait
    } else if result_consumed {
        RuntimeCallConsumeDecision::Replay
    } else {
        RuntimeCallConsumeDecision::Consume
    }
}

pub const fn runtime_call_cancel_decision(
    state: RuntimeCallState,
    cancel_requested: bool,
) -> RuntimeCallCancelDecision {
    if state.is_terminal() {
        RuntimeCallCancelDecision::Terminal
    } else if cancel_requested {
        RuntimeCallCancelDecision::Replay
    } else if matches!(state, RuntimeCallState::Pending) {
        RuntimeCallCancelDecision::KillPending
    } else {
        RuntimeCallCancelDecision::RequestChildCancellation
    }
}

pub fn runtime_call_parent_completion_decision(
    calls: &[RuntimeCallParentCompletionFact],
) -> RuntimeCallParentCompletionDecision {
    if calls.iter().any(|call| !call.state.is_terminal()) {
        RuntimeCallParentCompletionDecision::RejectUnfinished
    } else if calls.iter().any(|call| !call.result_consumed) {
        RuntimeCallParentCompletionDecision::RejectUnconsumed
    } else {
        RuntimeCallParentCompletionDecision::Complete
    }
}

/// A failed driver-owned child is handled only when its terminal result was
/// observed and its parent subsequently completed successfully.
pub const fn runtime_call_child_failure_is_handled(
    parent_succeeded: bool,
    call_state: RuntimeCallState,
    result_consumed: bool,
) -> bool {
    parent_succeeded
        && result_consumed
        && matches!(
            call_state,
            RuntimeCallState::Failed | RuntimeCallState::Killed
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_hash_is_independent_of_object_insertion_order() {
        let left = json!({
            "source": {"kind": "block", "block_key": "score"},
            "inputs": {"b": 2, "a": {"z": 3, "x": 1}}
        });
        let right = json!({
            "inputs": {"a": {"x": 1, "z": 3}, "b": 2},
            "source": {"block_key": "score", "kind": "block"}
        });
        assert_eq!(
            canonical_runtime_call_request_hash(&left),
            canonical_runtime_call_request_hash(&right)
        );
    }

    #[test]
    fn replay_requires_the_same_canonical_request_hash() {
        let hash = canonical_runtime_call_request_hash(&json!({"call": 1}));
        let changed = canonical_runtime_call_request_hash(&json!({"call": 2}));
        assert_eq!(
            runtime_call_replay_decision(None, &hash).unwrap(),
            RuntimeCallReplayDecision::Create
        );
        assert_eq!(
            runtime_call_replay_decision(Some(&hash), &hash).unwrap(),
            RuntimeCallReplayDecision::Replay
        );
        assert_eq!(
            runtime_call_replay_decision(Some(&hash), &changed).unwrap(),
            RuntimeCallReplayDecision::Conflict
        );
    }

    #[test]
    fn state_transitions_are_monotonic() {
        assert!(
            transition_runtime_call_state(RuntimeCallState::Pending, RuntimeCallState::Running)
                .unwrap()
                .changed
        );
        assert!(transition_runtime_call_state(
            RuntimeCallState::Pending,
            RuntimeCallState::Succeeded
        )
        .is_ok());
        assert!(
            transition_runtime_call_state(RuntimeCallState::Running, RuntimeCallState::Failed)
                .is_ok()
        );
        assert!(
            transition_runtime_call_state(RuntimeCallState::Failed, RuntimeCallState::Running)
                .is_err()
        );
    }

    #[test]
    fn pending_cancel_kills_without_waiting_for_a_child() {
        assert_eq!(
            runtime_call_cancel_decision(RuntimeCallState::Pending, false),
            RuntimeCallCancelDecision::KillPending
        );
        assert_eq!(
            runtime_call_cancel_decision(RuntimeCallState::Running, false),
            RuntimeCallCancelDecision::RequestChildCancellation
        );
        assert_eq!(
            runtime_call_cancel_decision(RuntimeCallState::Running, true),
            RuntimeCallCancelDecision::Replay
        );
        assert_eq!(
            runtime_call_cancel_decision(RuntimeCallState::Succeeded, false),
            RuntimeCallCancelDecision::Terminal
        );
    }

    #[test]
    fn parent_completion_requires_terminal_consumed_calls() {
        assert_eq!(
            runtime_call_parent_completion_decision(&[RuntimeCallParentCompletionFact {
                state: RuntimeCallState::Running,
                result_consumed: false,
            }]),
            RuntimeCallParentCompletionDecision::RejectUnfinished
        );
        assert_eq!(
            runtime_call_parent_completion_decision(&[RuntimeCallParentCompletionFact {
                state: RuntimeCallState::Failed,
                result_consumed: false,
            }]),
            RuntimeCallParentCompletionDecision::RejectUnconsumed
        );
        assert_eq!(
            runtime_call_parent_completion_decision(&[RuntimeCallParentCompletionFact {
                state: RuntimeCallState::Failed,
                result_consumed: true,
            }]),
            RuntimeCallParentCompletionDecision::Complete
        );
        assert!(runtime_call_child_failure_is_handled(
            true,
            RuntimeCallState::Failed,
            true
        ));
    }
}
