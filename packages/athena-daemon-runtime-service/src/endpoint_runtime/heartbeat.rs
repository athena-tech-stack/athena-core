use athena_proto::runtime::endpoint::v1::{EndpointDrainState, EndpointHeartbeat};

use super::EndpointRuntimeSnapshot;

pub(super) fn heartbeat_frame(
    fence: &athena_proto::runtime::endpoint::v1::SessionFence,
    snapshot: &EndpointRuntimeSnapshot,
    draining: bool,
) -> EndpointHeartbeat {
    EndpointHeartbeat {
        fence: Some(fence.clone()),
        drain_state: if draining {
            EndpointDrainState::Draining
        } else {
            EndpointDrainState::Active
        }
        .into(),
        repositories: snapshot.repositories.clone(),
        command_queue_depth: snapshot.command_queue_depth,
        callback_queue_depth: snapshot.callback_queue_depth,
        authoring_contexts: snapshot.authoring_contexts.clone(),
    }
}
