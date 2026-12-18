//! Deployment-wide PostgreSQL-backed admission for realtime browser surfaces.
//!
//! Connection leases are cluster-visible, renewable, and crash-expiring. Team,
//! user, surface, and resource identifiers are retained only as diagnostic
//! metadata; admission is governed by one deployment-wide capacity.

#[cfg(test)]
use axum::http::StatusCode;
use axum::{
    http::{header::RETRY_AFTER, HeaderValue},
    response::Response,
};
use serde::Serialize;
use sqlx::{PgPool, Postgres, Transaction};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const CONNECTION_LEASE_TTL_SECONDS: i64 = 90;
pub const CONNECTION_LEASE_RENEW_INTERVAL_SECONDS: u64 = 30;
pub const CAPACITY_RETRY_AFTER_SECONDS: u64 = 1;

/// Independent renewal ownership for one admitted connection.
///
/// The heartbeat must not run inside an stream body poll:
/// it can be backpressured by the peer. Keeping renewal in its
/// own task means a live, stalled transport remains counted until its owner
/// deliberately closes it. A failed or fenced renewal cancels `lease_lost`,
/// which transport pumps use to terminate promptly.
pub(crate) struct ConnectionLeaseHeartbeat {
    shutdown: CancellationToken,
    lease_lost: CancellationToken,
    task: Option<JoinHandle<()>>,
}

/// Drop-safe ownership for a non-streaming long-lived RPC admitted through
/// the same deployment-wide realtime capacity ledger as interactive watch streams.
pub(crate) struct InteractiveConnectionGuard {
    pool: PgPool,
    lease_id: Uuid,
    heartbeat: ConnectionLeaseHeartbeat,
    handle: Handle,
    closed: bool,
}

impl InteractiveConnectionGuard {
    pub(crate) fn new(pool: PgPool, lease_id: Uuid, owner_process_id: Uuid) -> Self {
        Self {
            heartbeat: ConnectionLeaseHeartbeat::spawn(pool.clone(), lease_id, owner_process_id),
            pool,
            lease_id,
            handle: Handle::current(),
            closed: false,
        }
    }

    pub(crate) fn lease_lost(&self) -> CancellationToken {
        self.heartbeat.lease_lost()
    }

    pub(crate) async fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.heartbeat.stop().await;
        if let Err(error) = release_connection(&self.pool, self.lease_id).await {
            tracing::warn!(
                %error,
                lease_id = %self.lease_id,
                "interactive connection lease release failed"
            );
        }
    }
}

impl Drop for InteractiveConnectionGuard {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        let pool = self.pool.clone();
        let lease_id = self.lease_id;
        self.handle.spawn(async move {
            if let Err(error) = release_connection(&pool, lease_id).await {
                tracing::warn!(
                    %error,
                    %lease_id,
                    "dropped interactive connection lease release failed"
                );
            }
        });
    }
}

impl ConnectionLeaseHeartbeat {
    pub(crate) fn spawn(pool: PgPool, lease_id: Uuid, owner_process_id: Uuid) -> Self {
        let shutdown = CancellationToken::new();
        let lease_lost = CancellationToken::new();
        let task_shutdown = shutdown.clone();
        let task_lease_lost = lease_lost.clone();
        let task = tokio::spawn(async move {
            let interval = std::time::Duration::from_secs(CONNECTION_LEASE_RENEW_INTERVAL_SECONDS);
            let mut renew =
                tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
            renew.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = task_shutdown.cancelled() => break,
                    _ = renew.tick() => {
                        match renew_connection(&pool, lease_id, owner_process_id).await {
                            Ok(true) => {}
                            Ok(false) => {
                                tracing::warn!(%lease_id, "interactive connection lease was fenced or expired");
                                task_lease_lost.cancel();
                                break;
                            }
                            Err(error) => {
                                tracing::warn!(%error, %lease_id, "interactive connection lease renewal failed");
                                task_lease_lost.cancel();
                                break;
                            }
                        }
                    }
                }
            }
        });
        Self {
            shutdown,
            lease_lost,
            task: Some(task),
        }
    }

    pub(crate) fn lease_lost(&self) -> CancellationToken {
        self.lease_lost.clone()
    }

    pub(crate) async fn stop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for ConnectionLeaseHeartbeat {
    fn drop(&mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionAdmission {
    pub lease_id: Option<Uuid>,
    pub active_count: u32,
}

pub fn capacity_unavailable_response() -> Response {
    #[derive(Serialize)]
    struct RetryDetails {
        retry_after_seconds: u64,
    }

    let mut response = crate::ApplicationError::known_unavailable(
        "interactive_capacity_full",
        "Interactive connection capacity is temporarily full",
    )
    .into_response_with(RetryDetails {
        retry_after_seconds: CAPACITY_RETRY_AFTER_SECONDS,
    });
    response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

async fn lock_admission(transaction: &mut Transaction<'_, Postgres>) -> Result<(), sqlx::Error> {
    sqlx::query!("SELECT pg_advisory_xact_lock(hashtextextended('interactive-connections', 0))")
        .execute(&mut **transaction)
        .await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn acquire_connection(
    pool: &PgPool,
    owner_process_id: Uuid,
    team_id: Uuid,
    user_id: Uuid,
    surface: &str,
    resource_key: &str,
    capacity: u32,
) -> Result<ConnectionAdmission, sqlx::Error> {
    let mut transaction = pool.begin().await?;
    lock_admission(&mut transaction).await?;
    sqlx::query!("DELETE FROM interactive_connection_leases WHERE expires_at <= now()")
        .execute(&mut *transaction)
        .await?;
    let active_count: i64 = sqlx::query_scalar!(
        "SELECT count(*)::bigint AS \"value!\" FROM interactive_connection_leases WHERE expires_at > now()"
    )
    .fetch_one(&mut *transaction)
    .await?;
    let active_count = u32::try_from(active_count).unwrap_or(u32::MAX);
    if active_count >= capacity {
        transaction.commit().await?;
        crate::edge::middleware::metrics::record_realtime_capacity_rejection();
        return Ok(ConnectionAdmission {
            lease_id: None,
            active_count,
        });
    }

    let lease_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO interactive_connection_leases \
             (lease_id, team_id, user_id, surface, resource_key, owner_process_id, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, now() + ($7::bigint * interval '1 second'))",
        lease_id,
        team_id,
        user_id,
        surface,
        resource_key,
        owner_process_id,
        CONNECTION_LEASE_TTL_SECONDS
    )
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await?;
    Ok(ConnectionAdmission {
        lease_id: Some(lease_id),
        active_count: active_count.saturating_add(1),
    })
}

pub async fn renew_connection(
    pool: &PgPool,
    lease_id: Uuid,
    owner_process_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query!(
        "UPDATE interactive_connection_leases \
         SET expires_at = now() + ($3::bigint * interval '1 second'), updated_at = now() \
         WHERE lease_id = $1 AND owner_process_id = $2 AND expires_at > now()",
        lease_id,
        owner_process_id,
        CONNECTION_LEASE_TTL_SECONDS
    )
    .execute(pool)
    .await?;
    Ok(result.rows_affected() == 1)
}

pub async fn release_connection(pool: &PgPool, lease_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query!(
        "DELETE FROM interactive_connection_leases WHERE lease_id = $1",
        lease_id
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn cleanup_expired(pool: &PgPool) -> Result<u64, sqlx::Error> {
    Ok(
        sqlx::query!("DELETE FROM interactive_connection_leases WHERE expires_at <= now()")
            .execute(pool)
            .await?
            .rows_affected(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_response_is_retryable_service_unavailable() {
        let response = capacity_unavailable_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(RETRY_AFTER).unwrap(), "1");
    }
}
