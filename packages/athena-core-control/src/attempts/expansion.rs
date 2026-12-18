use super::*;
use crate::workflow_model::executable::{stored_expressions, ExpressionBindings};

/// The durable expansion state stored on an expander attempt.
///
/// This is an internal persistence contract, not an open-ended metadata bag.
/// Keeping it typed makes the expansion writer, store admission, dependency
/// projection, and closeout reader agree on one exact shape.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AttemptExpansionState {
    Branch {
        child_node_ids: Vec<String>,
        #[serde(with = "stored_expressions")]
        output_exprs: ExpressionBindings,
    },
    Call {
        child_node_ids: Vec<String>,
        #[serde(with = "stored_expressions")]
        output_exprs: ExpressionBindings,
    },
    Map {
        next_index: u64,
        source_byte_offset: u64,
        generation_complete: bool,
    },
    Loop {
        iteration: u64,
        child_node_ids: Vec<String>,
        #[serde(with = "stored_expressions")]
        output_exprs: ExpressionBindings,
        #[serde(with = "stored_expressions")]
        next_state: ExpressionBindings,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptMapExpansionItem {
    pub index: u64,
    pub child_node_ids: Vec<String>,
    #[serde(with = "stored_expressions")]
    pub outputs: ExpressionBindings,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("attempt expansion state does not match the canonical contract: {detail}")]
pub struct AttemptExpansionStateError {
    detail: String,
}

impl AttemptExpansionState {
    pub fn from_value(value: &Value) -> Result<Self, AttemptExpansionStateError> {
        serde_json::from_value(value.clone()).map_err(|error| AttemptExpansionStateError {
            detail: error.to_string(),
        })
    }

    pub fn into_value(self) -> Value {
        serde_json::to_value(self)
            .expect("serializing the canonical attempt expansion state cannot fail")
    }

    /// Whether this state can be the first committed expansion for an
    /// attempt. Structural and call expanders are single-write. Loops must
    /// begin at iteration zero before using the successor rule below.
    pub fn is_valid_initial(&self) -> bool {
        !matches!(self, Self::Loop { iteration, .. } if *iteration != 0)
    }

    pub fn child_node_ids(&self) -> &[String] {
        match self {
            Self::Branch { child_node_ids, .. }
            | Self::Call { child_node_ids, .. }
            | Self::Loop { child_node_ids, .. } => child_node_ids,
            Self::Map { .. } => &[],
        }
    }

    /// Whether `next` is the one legal successor to an already-committed
    /// expansion. Branch and call expansions are single-write. A loop
    /// may advance exactly one iteration at a time under the parent's row
    /// lock; same-generation competitors and skipped generations fail closed.
    pub fn permits_successor(&self, next: &Self) -> bool {
        if let (
            Self::Map {
                next_index: current,
                source_byte_offset: offset,
                generation_complete: false,
            },
            Self::Map {
                next_index: requested,
                source_byte_offset: next_offset,
                generation_complete,
            },
        ) = (self, next)
        {
            return requested >= current
                && next_offset >= offset
                && (requested > current || *generation_complete);
        }
        matches!(
            (self, next),
            (
                Self::Loop {
                    iteration: current,
                    ..
                },
                Self::Loop {
                    iteration: requested,
                    ..
                }
            ) if current.checked_add(1) == Some(*requested)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loop_state(iteration: u64) -> AttemptExpansionState {
        AttemptExpansionState::Loop {
            iteration,
            child_node_ids: vec![format!("loop/iter_{iteration}/child")],
            output_exprs: Default::default(),
            next_state: Default::default(),
        }
    }

    #[test]
    fn only_the_next_loop_iteration_can_succeed_a_committed_expansion() {
        assert!(loop_state(0).is_valid_initial());
        assert!(!loop_state(1).is_valid_initial());
        assert!(AttemptExpansionState::Call {
            child_node_ids: Vec::new(),
            output_exprs: Default::default(),
        }
        .is_valid_initial());
        assert_eq!(
            loop_state(0).child_node_ids(),
            ["loop/iter_0/child".to_string()]
        );
        assert!(loop_state(0).permits_successor(&loop_state(1)));
        assert!(!loop_state(0).permits_successor(&loop_state(0)));
        assert!(!loop_state(0).permits_successor(&loop_state(2)));
        assert!(!loop_state(u64::MAX).permits_successor(&loop_state(0)));
        assert!(!AttemptExpansionState::Call {
            child_node_ids: Vec::new(),
            output_exprs: Default::default(),
        }
        .permits_successor(&AttemptExpansionState::Call {
            child_node_ids: Vec::new(),
            output_exprs: Default::default(),
        }));
    }
}
