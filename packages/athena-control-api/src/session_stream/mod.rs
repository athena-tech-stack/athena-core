//! Authorized Agent presentation streams over the existing durable session fanout.
//! ListAgentItems owns history; this adapter preserves replay, caller-bound cursors,
//! periodic authorization, and PostgreSQL connection admission.

use std::{pin::Pin, time::Duration};

use athena_core_control_service::store::{
    session_api_authority::{self, SessionApiPrincipal},
    PgCoreControlStore, StoreError,
};
use athena_proto::session::v1 as pb;
use athena_runtime_plane::{is_terminal_session_stream_payload, SessionStreamEnvelope};
use athena_runtime_plane_service::state::RuntimePlaneState;
use futures_util::Stream;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::{
    auth::AuthConfig,
    run_api::grpc_support::{application_status, authenticate_human_caller, parse_uuid},
    stream_connection_guard::StreamConnectionGuard,
    ApplicationError,
};

const HEARTBEAT: Duration = Duration::from_secs(15);
const MAX_DURATION: Duration = Duration::from_secs(4 * 60 * 60);

pub type AgentWatch = Pin<Box<dyn Stream<Item = Result<pb::WatchAgentResponse, Status>> + Send>>;

#[derive(Clone)]
pub struct AgentStream {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    auth: AuthConfig,
    capacity: u32,
    fanout: Option<crate::session_fanout::SessionStreamFanout>,
}

impl AgentStream {
    pub fn new(
        store: PgCoreControlStore,
        runtime: RuntimePlaneState,
        auth: AuthConfig,
        capacity: u32,
        fanout: Option<crate::session_fanout::SessionStreamFanout>,
    ) -> Self {
        Self {
            store,
            runtime,
            auth,
            capacity,
            fanout,
        }
    }

    pub async fn watch(
        &self,
        request: Request<pb::WatchAgentRequest>,
    ) -> Result<Response<AgentWatch>, Status> {
        let user_id = authenticate_human_caller(self.store.pool(), &self.auth, &request).await?;
        let request = request.into_inner();
        let transcript_id =
            parse_uuid(&request.agent_id, "agent_id").map_err(application_status)?;
        let authorized = authorize(&self.store, transcript_id, user_id).await?;
        let lab_id = authorized.authority.lab_id;
        let stream_start = match request.resume_token {
            Some(cursor) => crate::session_stream_cursor::decode(
                cursor.trim(),
                &self.auth.secret_key,
                transcript_id,
                user_id,
            )
            .map(crate::session_fanout::SessionStreamStart::Resume)
            .unwrap_or(crate::session_fanout::SessionStreamStart::Invalid),
            None => crate::session_fanout::SessionStreamStart::Latest,
        };
        let team_id: Uuid = sqlx::query_scalar!("SELECT team_id FROM labs WHERE id = $1", lab_id)
            .fetch_optional(self.store.pool())
            .await
            .map_err(|error| {
                application_status(ApplicationError::known_from_store_error(StoreError::from(
                    error,
                )))
            })?
            .ok_or_else(|| application_status(ApplicationError::known_not_found("lab", lab_id)))?;
        let admission = crate::interactive_guard::acquire_connection(
            self.store.pool(),
            self.runtime.process_id,
            team_id,
            user_id,
            "agent_watch",
            &format!("session_transcript:{transcript_id}"),
            self.capacity,
        )
        .await
        .map_err(|error| {
            application_status(ApplicationError::known_from_store_error(StoreError::from(
                error,
            )))
        })?;
        let lease_id = admission.lease_id.ok_or_else(|| {
            application_status(ApplicationError::known_unavailable(
                "interactive_capacity_full",
                "Interactive connection capacity is temporarily full",
            ))
        })?;
        let mut guard =
            StreamConnectionGuard::new(self.store.clone(), self.runtime.clone(), lease_id);

        // Subscribe and read the durable head atomically before replay or snapshot recovery.
        let subscriber_id = Uuid::new_v4();
        let subscription = self
            .fanout
            .as_ref()
            .ok_or_else(|| {
                application_status(ApplicationError::known_unavailable(
                    "agent_stream_unavailable",
                    "Agent stream durable fanout is unavailable",
                ))
            })?
            .subscribe_durable(transcript_id, subscriber_id, stream_start)
            .await
            .map_err(|error| {
                application_status(ApplicationError::known_unavailable(
                    "agent_stream_unavailable",
                    error.to_string(),
                ))
            })?;
        guard.bind_session(transcript_id, subscriber_id);
        let replay = subscription
            .resync_required
            .iter()
            .chain(subscription.replay.iter())
            .chain(std::iter::once(&subscription.connected))
            .cloned()
            .collect::<Vec<_>>()
            .into_iter();
        let now = tokio::time::Instant::now();
        let pump = StreamPump {
            store: self.store.clone(),
            runtime: self.runtime.clone(),
            transcript_id,
            subscriber_id,
            replay,
            started: now,
            last_emit: now,
            next_authorization_check: now + HEARTBEAT,
            guard,
            cursor_secret: self.auth.secret_key.clone(),
            user_id,
            done: false,
        };
        Ok(Response::new(Box::pin(futures_util::stream::unfold(
            pump, pump_next,
        ))))
    }
}

async fn authorize(
    store: &PgCoreControlStore,
    transcript_id: Uuid,
    user_id: Uuid,
) -> Result<session_api_authority::AuthorizedAgent, Status> {
    session_api_authority::authorize_agent_read(
        store.pool(),
        store.authorization(),
        &SessionApiPrincipal::Human { user_id },
        transcript_id,
    )
    .await
    .map_err(|error| match error {
        StoreError::NotFound { .. } | StoreError::Forbidden(_) => {
            application_status(ApplicationError::known_not_found("agent", transcript_id))
        }
        error => application_status(ApplicationError::known_from_store_error(error)),
    })
}

struct StreamPump {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    transcript_id: Uuid,
    subscriber_id: Uuid,
    replay: std::vec::IntoIter<SessionStreamEnvelope>,
    started: tokio::time::Instant,
    last_emit: tokio::time::Instant,
    next_authorization_check: tokio::time::Instant,
    guard: StreamConnectionGuard,
    cursor_secret: String,
    user_id: Uuid,
    done: bool,
}

impl StreamPump {
    fn event(&mut self, envelope: SessionStreamEnvelope) -> pb::WatchAgentResponse {
        self.last_emit = tokio::time::Instant::now();
        self.done |= is_terminal_session_stream_payload(&envelope.payload);
        pb::WatchAgentResponse {
            resume_token: crate::session_stream_cursor::encode(
                &self.cursor_secret,
                self.transcript_id,
                self.user_id,
                envelope.event_id,
            ),
            event: Some(envelope.payload),
        }
    }

    fn unavailable(&mut self, code: &str, message: &str) -> Result<pb::WatchAgentResponse, Status> {
        self.done = true;
        Err(application_status(ApplicationError::known_unavailable(
            code, message,
        )))
    }
}

async fn pump_next(
    mut pump: StreamPump,
) -> Option<(Result<pb::WatchAgentResponse, Status>, StreamPump)> {
    if pump.done {
        pump.guard.close().await;
        return None;
    }
    loop {
        if pump.guard.lease_lost().is_cancelled() {
            return Some((
                pump.unavailable("stream_lease_unavailable", "Stream lease unavailable"),
                pump,
            ));
        }
        // Traffic must not defer revocation checks, including during queued replay.
        if tokio::time::Instant::now() >= pump.next_authorization_check {
            if let Err(error) = authorize(&pump.store, pump.transcript_id, pump.user_id).await {
                pump.done = true;
                let error = if error.code() == tonic::Code::NotFound {
                    error
                } else {
                    application_status(ApplicationError::known_unavailable(
                        "stream_authorization_unavailable",
                        "Agent stream authorization unavailable",
                    ))
                };
                return Some((Err(error), pump));
            }
            pump.next_authorization_check = tokio::time::Instant::now() + HEARTBEAT;
        }
        if pump.started.elapsed() >= MAX_DURATION {
            return Some((
                pump.unavailable(
                    "agent_watch_lifetime_exceeded",
                    "Agent watch reached its maximum stream lifetime",
                ),
                pump,
            ));
        }
        if let Some(envelope) = pump.replay.next() {
            return Some((Ok(pump.event(envelope)), pump));
        }
        let Some(next) = pump
            .runtime
            .session_streams
            .next(pump.transcript_id, pump.subscriber_id)
        else {
            return Some((
                pump.unavailable(
                    "agent_subscription_unavailable",
                    "Agent subscription unavailable",
                ),
                pump,
            ));
        };
        if !next.active {
            return Some((
                pump.unavailable(
                    "agent_subscription_unavailable",
                    "Agent subscription unavailable",
                ),
                pump,
            ));
        }
        if let Some(envelope) = next.envelope {
            pump.done |= next.terminal;
            return Some((Ok(pump.event(envelope)), pump));
        }
        if pump.last_emit.elapsed() >= HEARTBEAT {
            pump.last_emit = tokio::time::Instant::now();
            return Some((Ok(pb::WatchAgentResponse::default()), pump));
        }
        let lease_lost = pump.guard.lease_lost();
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(next.idle_sleep_ms.max(1))) => {}
            _ = tokio::time::sleep_until(pump.next_authorization_check) => {}
            _ = lease_lost.cancelled() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn authorization_failure_blocks_queued_replay() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap();
        pool.close().await;
        let store = PgCoreControlStore::new(pool);
        let runtime = RuntimePlaneState::default();
        let now = tokio::time::Instant::now();
        let pump = StreamPump {
            store: store.clone(),
            runtime: runtime.clone(),
            transcript_id: Uuid::new_v4(),
            subscriber_id: Uuid::new_v4(),
            replay: vec![SessionStreamEnvelope {
                event_id: 1,
                payload: athena_runtime_plane::session_assistant_text_delta_stream_payload(
                    Uuid::new_v4(),
                    "replay",
                    "must not disclose",
                )
                .unwrap(),
            }]
            .into_iter(),
            started: now,
            last_emit: now,
            next_authorization_check: now,
            guard: StreamConnectionGuard::new(store, runtime, Uuid::new_v4()),
            cursor_secret: "test".to_string(),
            user_id: Uuid::new_v4(),
            done: false,
        };
        let (frame, pump) = pump_next(pump).await.expect("authorization failure");
        assert_eq!(frame.unwrap_err().code(), tonic::Code::Unavailable);
        assert!(pump_next(pump).await.is_none());
    }
}
