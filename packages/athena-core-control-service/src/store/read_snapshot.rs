//! Bounded retries for complete database snapshots, never individual statements.

use std::{future::Future, time::Duration};

/// The operation owns a fresh transaction on every invocation and must finish
/// (or drop) it before returning. Only database work that can be repeated belongs
/// here: authorization and projection are rerun together; no external effects or
/// response publication may occur inside the operation.
pub async fn retry_read_snapshot<T, E, F, Fut>(
    mut read: F,
    is_retryable: impl Fn(&E) -> bool,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    const MAX_ATTEMPTS: u32 = 8;
    for attempt in 0..MAX_ATTEMPTS {
        match read().await {
            Err(error) if is_retryable(&error) => {
                if attempt + 1 == MAX_ATTEMPTS {
                    tracing::debug!(attempts = MAX_ATTEMPTS, "read snapshot retries exhausted");
                    return Err(error);
                }
                tokio::time::sleep(Duration::from_millis((5 << attempt).min(50))).await;
            }
            result => {
                if result.is_ok() && attempt > 0 {
                    tracing::debug!(
                        attempts = attempt + 1,
                        "read snapshot recovered after conflict"
                    );
                }
                return result;
            }
        }
    }
    unreachable!("the final snapshot attempt always returns")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[tokio::test]
    async fn snapshot_retry_is_bounded_and_does_not_retry_permanent_errors() {
        let calls = Cell::new(0);
        let result: Result<(), bool> = retry_read_snapshot(
            || {
                calls.set(calls.get() + 1);
                std::future::ready(Err(true))
            },
            |transient| *transient,
        )
        .await;
        assert_eq!(result, Err(true));
        assert_eq!(calls.get(), 8);

        calls.set(0);
        let result: Result<(), bool> = retry_read_snapshot(
            || {
                calls.set(calls.get() + 1);
                std::future::ready(Err(false))
            },
            |transient| *transient,
        )
        .await;
        assert_eq!(result, Err(false));
        assert_eq!(calls.get(), 1);
    }
}
