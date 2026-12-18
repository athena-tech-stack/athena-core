//! Exact lifecycle ownership for PostgreSQL-admitted interactive streams.
//!
//! A response body can disappear without polling its stream to completion.
//! This guard therefore owns both the local fanout subscription and the
//! durable admission lease. Normal completion awaits cleanup; `Drop` performs
//! the local unsubscribe synchronously and schedules the same idempotent lease
//! release on the runtime captured when the response was built.

use athena_core_control_service::store::PgCoreControlStore;
use athena_runtime_plane_service::state::RuntimePlaneState;
use tokio::runtime::Handle;
use uuid::Uuid;

enum Subscription {
    Event {
        scope: String,
        subscriber_id: Uuid,
    },
    Session {
        transcript_id: Uuid,
        subscriber_id: Uuid,
    },
}

pub(crate) struct StreamConnectionGuard {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    lease_id: Uuid,
    heartbeat: crate::interactive_guard::ConnectionLeaseHeartbeat,
    handle: Handle,
    subscription: Option<Subscription>,
    closed: bool,
}

impl StreamConnectionGuard {
    pub(crate) fn new(
        store: PgCoreControlStore,
        runtime: RuntimePlaneState,
        lease_id: Uuid,
    ) -> Self {
        let heartbeat = crate::interactive_guard::ConnectionLeaseHeartbeat::spawn(
            store.pool().clone(),
            lease_id,
            runtime.process_id,
        );
        Self {
            store,
            runtime,
            lease_id,
            heartbeat,
            handle: Handle::current(),
            subscription: None,
            closed: false,
        }
    }

    pub(crate) fn lease_lost(&self) -> tokio_util::sync::CancellationToken {
        self.heartbeat.lease_lost()
    }

    pub(crate) fn bind_event(&mut self, scope: impl Into<String>, subscriber_id: Uuid) {
        debug_assert!(self.subscription.is_none());
        self.subscription = Some(Subscription::Event {
            scope: scope.into(),
            subscriber_id,
        });
    }

    pub(crate) fn bind_session(&mut self, transcript_id: Uuid, subscriber_id: Uuid) {
        debug_assert!(self.subscription.is_none());
        self.subscription = Some(Subscription::Session {
            transcript_id,
            subscriber_id,
        });
    }

    fn unsubscribe(&mut self) {
        let Some(subscription) = self.subscription.take() else {
            return;
        };
        match subscription {
            Subscription::Event {
                scope,
                subscriber_id,
            } => {
                self.runtime.live_events.unsubscribe(&scope, subscriber_id);
            }
            Subscription::Session {
                transcript_id,
                subscriber_id,
            } => {
                self.runtime
                    .session_streams
                    .unsubscribe(transcript_id, subscriber_id);
            }
        }
    }

    pub(crate) async fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.unsubscribe();
        self.heartbeat.stop().await;
        if let Err(error) =
            crate::interactive_guard::release_connection(self.store.pool(), self.lease_id).await
        {
            tracing::warn!(
                %error,
                lease_id = %self.lease_id,
                "Stream connection lease release failed"
            );
        }
    }
}

impl Drop for StreamConnectionGuard {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.unsubscribe();
        let pool = self.store.pool().clone();
        let lease_id = self.lease_id;
        self.handle.spawn(async move {
            if let Err(error) = crate::interactive_guard::release_connection(&pool, lease_id).await
            {
                tracing::warn!(%error, %lease_id, "dropped stream lease release failed");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    fn store() -> PgCoreControlStore {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://postgres:postgres@127.0.0.1:1/athena")
            .expect("lazy test pool");
        PgCoreControlStore::new(pool)
    }

    #[tokio::test]
    async fn drop_unsubscribes_event_fanout_immediately() {
        let runtime = RuntimePlaneState::default();
        let scope = "lab-notifications";
        let key = Uuid::new_v4();
        let subscriber_id = Uuid::new_v4();
        runtime
            .live_events
            .subscribe(scope, [key], subscriber_id)
            .unwrap();

        let mut guard = StreamConnectionGuard::new(store(), runtime.clone(), Uuid::new_v4());
        guard.bind_event(scope, subscriber_id);
        drop(guard);

        assert_eq!(runtime.live_events.subscriber_count(scope, key), 0);
    }

    #[tokio::test]
    async fn drop_unsubscribes_session_fanout_immediately() {
        let runtime = RuntimePlaneState::default();
        let transcript_id = Uuid::new_v4();
        let subscriber_id = Uuid::new_v4();
        runtime
            .session_streams
            .ensure_hub(transcript_id, 0)
            .unwrap();
        runtime
            .session_streams
            .subscribe(transcript_id, subscriber_id, None)
            .unwrap();

        let mut guard = StreamConnectionGuard::new(store(), runtime.clone(), Uuid::new_v4());
        guard.bind_session(transcript_id, subscriber_id);
        drop(guard);

        assert_eq!(runtime.session_streams.subscriber_count(transcript_id), 0);
    }
}
