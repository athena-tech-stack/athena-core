//! Relationship grants for authenticated managed Agents. Lab permissions and
//! resource lifecycle are checked independently at admission.

pub const MAX_AGENT_DEPTH: usize = 4;
pub const MAX_OPEN_DESCENDANTS: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Relationship {
    Caller,
    Parent,
    Sibling,
    Child,
    Unrelated,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AgentOperation {
    Inspect,
    ReadHistory,
    Send,
    Wake,
    Supervise,
    Respond,
}

impl Relationship {
    pub fn permits(self, operation: AgentOperation) -> bool {
        use AgentOperation::*;
        use Relationship::*;
        match operation {
            Inspect => !matches!(self, Unrelated),
            ReadHistory => matches!(self, Caller | Child),
            Send => matches!(self, Parent | Sibling | Child),
            Wake => matches!(self, Caller | Parent | Sibling | Child),
            Supervise => self == Child,
            Respond => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use AgentOperation::*;
    use Relationship::*;

    #[test]
    fn managed_grants_are_operation_specific() {
        for (relation, expected) in [
            (Caller, [true, true, false, true, false, false]),
            (Parent, [true, false, true, true, false, false]),
            (Sibling, [true, false, true, true, false, false]),
            (Child, [true, true, true, true, true, false]),
            (Unrelated, [false; 6]),
        ] {
            assert_eq!(
                [Inspect, ReadHistory, Send, Wake, Supervise, Respond]
                    .map(|op| relation.permits(op)),
                expected,
                "{relation:?}"
            );
        }
    }
}
