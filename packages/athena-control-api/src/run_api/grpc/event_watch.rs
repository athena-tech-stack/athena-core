//! Admission and wire helpers for durable Run-event watches.

use std::{future::Future, sync::Arc};

use athena_proto::run::v1 as pb;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tonic::Status;

use super::super::{ApplicationError, EventWatchStart};
use super::{application_status, EVENT_WATCH_MAX_DURATION};

pub(super) async fn run_event_watch_with_lifetime(
    stream: impl Future<Output = ()>,
    sender: &mpsc::Sender<Result<pb::WatchRunEventsResponse, Status>>,
) {
    if tokio::time::timeout(EVENT_WATCH_MAX_DURATION, stream)
        .await
        .is_err()
    {
        let _ = sender.try_send(Err(application_status(
            ApplicationError::known_unavailable(
                "watch_run_events_lifetime_exceeded",
                "WatchRunEvents reached its maximum stream lifetime",
            ),
        )));
    }
}

pub(super) fn acquire_watch_run_events_permit(
    permits: &Arc<Semaphore>,
) -> Result<OwnedSemaphorePermit, ApplicationError> {
    permits.clone().try_acquire_owned().map_err(|_| {
        ApplicationError::known_resource_exhausted(
            "watch_run_events_capacity_exceeded",
            "The server has reached its concurrent WatchRunEvents stream limit",
        )
        .retryable(true)
    })
}

pub(super) fn event_watch_start(
    raw_start: i32,
    resume_token: Option<String>,
) -> Result<EventWatchStart, ApplicationError> {
    let start = pb::RunEventWatchStart::try_from(raw_start).map_err(|_| {
        ApplicationError::known_invalid(
            "invalid_enum",
            "start",
            "start contains an unsupported RunEventWatchStart value",
        )
    })?;
    match (start, resume_token) {
        (pb::RunEventWatchStart::Unspecified, Some(token)) => {
            if token.is_empty() || token.trim() != token {
                Err(ApplicationError::known_invalid(
                    "invalid_resume_token",
                    "resume_token",
                    "resume_token must be non-empty and trimmed",
                ))
            } else {
                Ok(EventWatchStart::Resume(token))
            }
        }
        (pb::RunEventWatchStart::Latest, None) => Ok(EventWatchStart::Latest),
        (pb::RunEventWatchStart::Beginning, None) => Ok(EventWatchStart::Beginning),
        (pb::RunEventWatchStart::Unspecified, None) => Err(ApplicationError::known_invalid(
            "required",
            "start",
            "start must be latest or beginning when resume_token is absent",
        )),
        (_, Some(_)) => Err(ApplicationError::known_invalid(
            "mutually_exclusive",
            "start",
            "start must be unspecified when resume_token is present",
        )),
    }
}

pub(super) fn run_event_watch_response(
    event: Option<pb::RunEvent>,
    resume_token: String,
) -> pb::WatchRunEventsResponse {
    pb::WatchRunEventsResponse {
        event,
        resume_token,
    }
}
