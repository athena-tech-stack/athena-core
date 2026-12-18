use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tracing::warn;
use uuid::Uuid;

use crate::{
    control_client::ControlClientError, endpoint_runtime::EndpointRuntimeError,
    endpoint_transport::EndpointTransportError,
};

use super::TerminalUi;

pub(super) const RECONNECT_STABLE_AFTER: Duration = Duration::from_secs(30);
const RECONNECT_BASE: Duration = Duration::from_millis(250);
pub(super) const RECONNECT_CAP: Duration = Duration::from_secs(20);

pub(super) fn retryable_control_error(error: &ControlClientError) -> bool {
    match error {
        ControlClientError::Transport(_) => true,
        ControlClientError::Http { status, .. } => {
            *status == 408 || *status == 429 || *status >= 500
        }
        ControlClientError::Credential(_)
        | ControlClientError::Contract(_)
        | ControlClientError::Authentication(_)
        | ControlClientError::Cancelled => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReconnectAction {
    Refresh,
    Retry,
    Fatal,
}

pub(super) fn reconnect_action(error: &EndpointRuntimeError) -> ReconnectAction {
    match error {
        EndpointRuntimeError::CredentialRefreshRequired { .. } => ReconnectAction::Refresh,
        EndpointRuntimeError::Transport(EndpointTransportError::Rpc(status))
            if status.code() == Code::Unauthenticated =>
        {
            ReconnectAction::Refresh
        }
        EndpointRuntimeError::Transport(EndpointTransportError::Rpc(status))
            if matches!(
                status.code(),
                Code::Cancelled
                    | Code::Unknown
                    | Code::DeadlineExceeded
                    | Code::ResourceExhausted
                    | Code::Unavailable
            ) =>
        {
            ReconnectAction::Retry
        }
        EndpointRuntimeError::Transport(
            EndpointTransportError::Transport(_)
            | EndpointTransportError::HandshakeTimeout(_)
            | EndpointTransportError::Backpressure
            | EndpointTransportError::OutboundClosed
            | EndpointTransportError::InboundClosed
            | EndpointTransportError::Stream(_),
        ) => ReconnectAction::Retry,
        EndpointRuntimeError::Transport(
            EndpointTransportError::InvalidRequest(_)
            | EndpointTransportError::Protocol(_)
            | EndpointTransportError::ReconciliationPending
            | EndpointTransportError::AlreadyActive,
        )
        | EndpointRuntimeError::Transport(EndpointTransportError::Rpc(_))
        | EndpointRuntimeError::Journal(_)
        | EndpointRuntimeError::Lifecycle(_)
        | EndpointRuntimeError::Recovery(_)
        | EndpointRuntimeError::Application(_)
        | EndpointRuntimeError::Protocol(_)
        | EndpointRuntimeError::ShutdownRequested
        | EndpointRuntimeError::DrainIncomplete(_) => ReconnectAction::Fatal,
    }
}

pub(super) fn reconnect_delay(failures: u32, boot_id: Uuid) -> Duration {
    let exponent = failures.saturating_sub(1).min(6);
    let base_millis = u64::try_from(RECONNECT_BASE.as_millis())
        .unwrap_or(250)
        .saturating_mul(1_u64 << exponent)
        .min(u64::try_from(RECONNECT_CAP.as_millis()).unwrap_or(20_000));
    let mut entropy = Vec::with_capacity(20);
    entropy.extend_from_slice(boot_id.as_bytes());
    entropy.extend_from_slice(&failures.to_le_bytes());
    let digest = Sha256::digest(entropy);
    let sample = u64::from_le_bytes(digest[..8].try_into().expect("SHA-256 has eight bytes"));
    // A deterministic per-process 75%-125% jitter avoids reconnect herds
    // without adding a global random-number dependency.
    let jitter_per_mille = 750 + (sample % 501);
    Duration::from_millis(
        base_millis
            .saturating_mul(jitter_per_mille)
            .saturating_div(1000)
            .min(u64::try_from(RECONNECT_CAP.as_millis()).unwrap_or(20_000)),
    )
}

pub(super) async fn wait_or_shutdown(delay: Duration, shutdown: &CancellationToken) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => false,
        _ = shutdown.cancelled() => true,
    }
}

pub(in crate::cli) fn shutdown_token(ui: Option<TerminalUi>) -> CancellationToken {
    let shutdown = CancellationToken::new();
    let signal_token = shutdown.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let mut terminate =
                match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    Ok(signal) => signal,
                    Err(error) => {
                        warn!(%error, "could not install SIGTERM handler");
                        let _ = tokio::signal::ctrl_c().await;
                        if let Some(ui) = ui {
                            ui.shutting_down();
                        }
                        signal_token.cancel();
                        return;
                    }
                };
            tokio::select! {
                result = tokio::signal::ctrl_c() => {
                    if let Err(error) = result {
                        warn!(%error, "Ctrl+C handler failed");
                    }
                }
                _ = terminate.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        if let Some(ui) = ui {
            ui.shutting_down();
        }
        signal_token.cancel();
    });
    shutdown
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconnect_backoff_is_bounded_and_jittered() {
        let boot = Uuid::new_v4();
        let delays = (1..20)
            .map(|failure| reconnect_delay(failure, boot))
            .collect::<Vec<_>>();
        assert!(delays.iter().all(|delay| *delay <= RECONNECT_CAP));
        assert!(delays.iter().all(|delay| !delay.is_zero()));
        assert_ne!(delays[0], delays[1]);
    }

    #[test]
    fn storage_unavailability_reconnects_but_fencing_and_validation_are_terminal() {
        for (code, expected) in [
            (Code::Unavailable, ReconnectAction::Retry),
            (Code::Aborted, ReconnectAction::Fatal),
            (Code::FailedPrecondition, ReconnectAction::Fatal),
            (Code::InvalidArgument, ReconnectAction::Fatal),
            (Code::Internal, ReconnectAction::Fatal),
        ] {
            let error = EndpointRuntimeError::Transport(EndpointTransportError::Rpc(
                tonic::Status::new(code, "opaque server diagnostic"),
            ));
            assert_eq!(reconnect_action(&error), expected, "{code:?}");
        }
    }

    #[test]
    fn only_transport_stream_errors_retry_when_rpc_internal_is_fatal() {
        let transport_error = EndpointRuntimeError::Transport(EndpointTransportError::Stream(
            tonic::Status::internal("h2 protocol error: error reading a body from connection"),
        ));
        assert_eq!(reconnect_action(&transport_error), ReconnectAction::Retry);

        let rpc_error = EndpointRuntimeError::Transport(EndpointTransportError::Rpc(
            tonic::Status::internal("durable reconciliation failed"),
        ));
        assert_eq!(reconnect_action(&rpc_error), ReconnectAction::Fatal);
    }

    #[test]
    fn connection_setup_timeouts_retry_but_shutdown_does_not() {
        for stage in ["TCP/TLS connection", "EndpointSession response headers"] {
            let error =
                EndpointRuntimeError::Transport(EndpointTransportError::HandshakeTimeout(stage));
            assert_eq!(reconnect_action(&error), ReconnectAction::Retry);
        }
        assert_eq!(
            reconnect_action(&EndpointRuntimeError::ShutdownRequested),
            ReconnectAction::Fatal,
        );
    }
}
