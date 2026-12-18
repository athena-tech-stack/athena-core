use std::{error::Error, io::ErrorKind};

pub(crate) fn is_transient_status(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504)
}

/// Preserve typed transport reasons. TLS/configuration and malformed HTTP
/// failures are not made retryable merely because a request failed.
pub(crate) fn is_transient_transport(error: &reqwest::Error) -> bool {
    let mut transient = error.is_timeout();
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(http) = cause.downcast_ref::<hyper::Error>() {
            transient |= http.is_incomplete_message() || http.is_closed();
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            transient |= matches!(
                io.kind(),
                ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::NotConnected
                    | ErrorKind::BrokenPipe
                    | ErrorKind::TimedOut
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::NetworkUnreachable
                    | ErrorKind::HostUnreachable
            );
        }
        source = cause.source();
    }
    transient
}
