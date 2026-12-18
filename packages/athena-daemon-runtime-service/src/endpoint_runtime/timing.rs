use std::time::Duration;

use super::DrainWindow;

const CREDENTIAL_REFRESH_MARGIN: Duration = Duration::from_secs(60);

pub(super) fn unix_time_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

pub(super) fn credential_refresh_deadline(expires_unix_ms: u64) -> tokio::time::Instant {
    let refresh_margin_ms =
        u64::try_from(CREDENTIAL_REFRESH_MARGIN.as_millis()).unwrap_or(u64::MAX);
    let delay_ms = expires_unix_ms
        .saturating_sub(unix_time_millis())
        .saturating_sub(refresh_margin_ms);
    tokio::time::Instant::now() + Duration::from_millis(delay_ms)
}

pub(super) fn merge_drain_window(
    drain: &mut Option<DrainWindow>,
    grace: Duration,
    application_pending: bool,
) {
    let deadline = tokio::time::Instant::now() + grace;
    match drain {
        Some(active) => {
            active.deadline = active.deadline.min(deadline);
            active.application_pending |= application_pending;
        }
        None => {
            *drain = Some(DrainWindow {
                deadline,
                application_pending,
            });
        }
    }
}

pub(super) fn application_drain_grace(grace: Duration) -> Duration {
    // Preserve a bounded tail for persisting and ACKing terminal callbacks.
    let reserve = (grace / 4).min(Duration::from_secs(5));
    grace.saturating_sub(reserve)
}
