use std::time::{Duration, SystemTime, UNIX_EPOCH};

use athena_proto::runtime::endpoint::v1::{
    endpoint_session_response, AttemptEventAck, CommandAcceptedAck, CommandResultAck,
    EndpointCommand, EndpointSessionRequest, EndpointSessionResponse, HelloAck, ReconcileActivated,
    ReconcilePlan, WorkAssignments,
};
use tokio::sync::mpsc;
use tonic::{Status, Streaming};

pub(super) const ENDPOINT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

pub(super) fn credential_lifetime(expires_unix_ms: u64) -> Duration {
    let now_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let remaining_ms = u128::from(expires_unix_ms).saturating_sub(now_unix_ms);
    Duration::from_millis(u64::try_from(remaining_ms).unwrap_or(u64::MAX))
}

pub(super) async fn receive_with_timeout(
    inbound: &mut Streaming<EndpointSessionRequest>,
    expected: &str,
) -> Result<EndpointSessionRequest, Status> {
    tokio::time::timeout(ENDPOINT_HANDSHAKE_TIMEOUT, inbound.message())
        .await
        .map_err(|_| Status::deadline_exceeded(format!("timed out waiting for {expected}")))?
        .map_err(|error| Status::unavailable(error.to_string()))?
        .ok_or_else(|| Status::failed_precondition(format!("stream closed before {expected}")))
}

pub(super) trait IntoEndpointResponse {
    fn into_body(self) -> endpoint_session_response::Body;
}

macro_rules! endpoint_response_variant {
    ($type:ty, $variant:ident) => {
        impl IntoEndpointResponse for $type {
            fn into_body(self) -> endpoint_session_response::Body {
                endpoint_session_response::Body::$variant(self)
            }
        }
    };
}

endpoint_response_variant!(HelloAck, HelloAck);
endpoint_response_variant!(ReconcilePlan, ReconcilePlan);
endpoint_response_variant!(ReconcileActivated, ReconcileActivated);
endpoint_response_variant!(EndpointCommand, Command);
endpoint_response_variant!(CommandAcceptedAck, CommandAcceptedAck);
endpoint_response_variant!(CommandResultAck, CommandResultAck);
endpoint_response_variant!(AttemptEventAck, AttemptEventAck);
endpoint_response_variant!(
    athena_proto::runtime::endpoint::v1::WorkAvailable,
    WorkAvailable
);
endpoint_response_variant!(WorkAssignments, WorkAssignments);
endpoint_response_variant!(
    athena_proto::runtime::endpoint::v1::SupervisorReleased,
    SupervisorReleased
);

pub(super) fn response(value: impl IntoEndpointResponse) -> EndpointSessionResponse {
    EndpointSessionResponse {
        body: Some(value.into_body()),
    }
}

pub(super) async fn send_response(
    control_tx: &mpsc::Sender<Result<EndpointSessionResponse, Status>>,
    value: impl IntoEndpointResponse,
) -> Result<(), Status> {
    tokio::time::timeout(
        ENDPOINT_HANDSHAKE_TIMEOUT,
        control_tx.send(Ok(response(value))),
    )
    .await
    .map_err(|_| Status::deadline_exceeded("endpoint response stream is not being consumed"))?
    .map_err(|_| Status::unavailable("endpoint response stream closed"))
}
