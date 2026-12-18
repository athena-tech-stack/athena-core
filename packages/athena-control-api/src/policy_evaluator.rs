//! Durable run-policy evaluation workers.
//!
//! Event ingress only appends to the per-run journal. These workers claim one
//! run at a time through the store's `FOR UPDATE SKIP LOCKED` boundary, evaluate
//! a bounded sequence batch atomically, and publish only post-commit effects.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use athena_core_control::{gates::parse_webhook_url, public_endpoint::is_public_address};
use athena_core_control_service::{
    crypto::CredentialCipher,
    store::{
        credentials::resolve_secret_values, GateWebhookDispatch, PgCoreControlStore,
        PolicyEvaluationBatchOutcome, StoreError,
    },
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use chrono::{DateTime, Utc};
use hmac::{Hmac, Mac};
use reqwest::Url;
use sha2::Sha256;
use tokio::task::JoinHandle;
use tracing::{info, warn};

const POLICY_EVALUATOR_WORKERS: usize = 4;
const POLICY_EVALUATION_BATCH_SIZE: i64 = 512;
const CONTENTION_RETRY_MIN: Duration = Duration::from_millis(10);
const CONTENTION_RETRY_MAX: Duration = Duration::from_millis(250);
const POLICY_ERROR_RETRY_INTERVAL: Duration = Duration::from_millis(250);
const WEBHOOK_DISPATCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Durable claims retain the cross-replica fence; local workers compete for wake hints.
pub(crate) fn spawn_policy_evaluators(
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    cipher: Option<Arc<CredentialCipher>>,
) -> Vec<JoinHandle<()>> {
    let mut workers = Vec::new();
    for worker_index in 0..POLICY_EVALUATOR_WORKERS {
        for kind in [
            PolicyWork::Evaluation,
            PolicyWork::Delivery,
            PolicyWork::WebhookDelivery,
        ] {
            let store = store.clone();
            let runtime = runtime.clone();
            let cipher = cipher.clone();
            workers.push(tokio::spawn(run_worker(
                store,
                runtime,
                cipher,
                kind,
                worker_index,
            )));
        }
    }
    workers
}

#[derive(Debug, Clone, Copy)]
enum PolicyWork {
    Evaluation,
    Delivery,
    WebhookDelivery,
}

impl PolicyWork {
    async fn apply_next(
        self,
        store: &PgCoreControlStore,
        runtime: &RuntimePlaneState,
        cipher: Option<&Arc<CredentialCipher>>,
    ) -> Result<bool, StoreError> {
        match self {
            Self::Evaluation => match store
                .evaluate_next_policy_batch(POLICY_EVALUATION_BATCH_SIZE)
                .await?
            {
                Some(outcome) => {
                    publish_batch_effects(runtime, &outcome);
                    Ok(true)
                }
                None => Ok(false),
            },
            Self::Delivery => match store.deliver_next_gate_run_action().await? {
                Some(outcome) => {
                    crate::run_notifications::publish_run_notification(
                        runtime,
                        outcome.notification.as_ref(),
                    );
                    crate::run_engine::wake_scheduler(runtime);
                    Ok(true)
                }
                None => Ok(false),
            },
            Self::WebhookDelivery => match store.claim_next_pending_webhook_delivery().await? {
                Some(dispatch) => {
                    dispatch_gate_webhook(store, cipher.map(Arc::as_ref), &dispatch).await?;
                    Ok(true)
                }
                None => Ok(false),
            },
        }
    }

    async fn next_ready_at(
        self,
        store: &PgCoreControlStore,
    ) -> Result<Option<DateTime<Utc>>, StoreError> {
        match self {
            Self::Evaluation => store.next_policy_evaluation_at().await,
            Self::Delivery => store.next_gate_run_delivery_at().await,
            Self::WebhookDelivery => store.next_pending_webhook_delivery_at().await,
        }
    }
}

async fn run_worker(
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    cipher: Option<Arc<CredentialCipher>>,
    kind: PolicyWork,
    worker_index: usize,
) {
    let wake = match kind {
        PolicyWork::Evaluation => &runtime.control_wakeups.policy_evaluation,
        PolicyWork::Delivery => &runtime.control_wakeups.gate_deliveries,
        PolicyWork::WebhookDelivery => &runtime.control_wakeups.webhook_deliveries,
    };
    let mut retry = CONTENTION_RETRY_MIN;
    loop {
        let result = async {
            while kind.apply_next(&store, &runtime, cipher.as_ref()).await? {
                retry = CONTENTION_RETRY_MIN;
                // Scale local concurrency only after a successful claim found work.
                wake.wake();
            }
            kind.next_ready_at(&store).await
        };
        let result = tokio::select! {
            biased;
            _ = runtime.shutdown.cancelled() => break,
            result = result => result,
        };
        match result {
            Ok(ready_at) => {
                // A due row after an empty claim may still be locked. Recheck
                // without spinning or depending on a notification at unlock.
                let delay = ready_at
                    .map(|at| (at - Utc::now()).to_std().unwrap_or_default())
                    .unwrap_or(crate::control_notifications::RECONCILE_INTERVAL)
                    .min(crate::control_notifications::RECONCILE_INTERVAL);
                let delay = if delay.is_zero() {
                    let current = retry;
                    retry = (retry * 2).min(CONTENTION_RETRY_MAX);
                    current
                } else {
                    retry = CONTENTION_RETRY_MIN;
                    delay
                };
                tokio::select! {
                    biased;
                    _ = runtime.shutdown.cancelled() => break,
                    _ = wake.notified() => {}
                    _ = tokio::time::sleep(delay) => {}
                }
            }
            Err(error) => {
                warn!(worker_index, ?kind, %error, "durable policy work failed");
                // A failing store must not hot-loop on notifications from other workers.
                tokio::select! {
                    _ = runtime.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(POLICY_ERROR_RETRY_INTERVAL) => {}
                }
            }
        }
    }
    info!(worker_index, ?kind, "policy worker stopped");
}

fn publish_batch_effects(runtime: &RuntimePlaneState, outcome: &PolicyEvaluationBatchOutcome) {
    let mut control_state_changed = false;
    let mut webhook_pending = false;

    for evaluation in &outcome.evaluations {
        for firing in &evaluation.fired_gates {
            crate::run_notifications::publish_run_notification(
                runtime,
                firing.notification.as_ref(),
            );
            control_state_changed |= firing
                .actions
                .iter()
                .any(|action| action.action.is_control() && action.status == "succeeded");
            webhook_pending |= firing.actions.iter().any(|action| {
                action.action == athena_core_control::GateActionKind::Webhook
                    && action.status == "pending"
            });
        }
    }

    // Advancing the applied cursor may release the run-engine/dispatch policy
    // barrier even when no gate matched. A control action also changes the
    // projection the next tick must observe.
    crate::run_engine::wake_scheduler(runtime);
    if webhook_pending {
        runtime.control_wakeups.webhook_deliveries.wake();
    }

    if control_state_changed {
        tracing::debug!(run_id = %outcome.run_id, "gate control action changed run state");
    }
}

fn validate_public_webhook_addresses(resolved: Vec<SocketAddr>) -> Result<Vec<SocketAddr>, String> {
    if resolved.is_empty() {
        return Err("webhook host did not resolve to any address".to_string());
    }
    for addr in &resolved {
        if !is_public_address(addr.ip()) {
            return Err(
                "webhook url resolved to a private, local, link-local, or metadata address"
                    .to_string(),
            );
        }
    }
    Ok(resolved)
}

async fn resolve_public_webhook_destination(
    raw_url: &str,
) -> Result<(Url, String, Vec<SocketAddr>), String> {
    let url = parse_webhook_url(raw_url)?;
    let host = match url.host().expect("validated HTTPS URL") {
        url::Host::Domain(domain) => domain.to_owned(),
        url::Host::Ipv4(address) => address.to_string(),
        url::Host::Ipv6(address) => address.to_string(),
    };
    let port = url.port_or_known_default().expect("validated HTTPS URL");
    let resolved: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|error| format!("webhook host resolution failed: {error}"))?
        .collect();
    let validated = validate_public_webhook_addresses(resolved)?;
    Ok((url, host, validated))
}

pub(crate) fn build_gate_webhook_envelope(dispatch: &GateWebhookDispatch) -> serde_json::Value {
    serde_json::json!({
        "event": "gate.fired",
        "lab_id": dispatch.lab_id.to_string(),
        "run_id": dispatch.run_id.to_string(),
        "gate_id": dispatch.gate_id.to_string(),
        "gate_name": dispatch.gate_name,
        "gate_firing_id": dispatch.gate_firing_id.to_string(),
        "trigger_event": dispatch.trigger_event,
        "input_schema": dispatch.input_schema,
    })
}

pub(crate) fn sign_gate_webhook_body(secret: &str, timestamp: i64, body: &[u8]) -> String {
    type HmacSha256 = Hmac<Sha256>;
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC-SHA256 accepts any key size");
    mac.update(format!("{timestamp}.").as_bytes());
    mac.update(body);
    let sig_hex: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("t={timestamp},v1={sig_hex}")
}

async fn send_gate_webhook(
    store: &PgCoreControlStore,
    cipher: Option<&CredentialCipher>,
    dispatch: &GateWebhookDispatch,
) -> Result<reqwest::StatusCode, String> {
    let (url, host, addresses) = resolve_public_webhook_destination(&dispatch.url).await?;
    let body = serde_json::to_vec(&build_gate_webhook_envelope(dispatch))
        .map_err(|error| format!("webhook serialization failed: {error}"))?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs(&host, &addresses)
        .build()
        .map_err(|error| format!("webhook HTTP client error: {error}"))?;
    let delivery_id = format!("{}:{}", dispatch.gate_firing_id, dispatch.action_index);
    let mut request = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header("X-Athena-Delivery", delivery_id);
    if let Some(name) = &dispatch.secret_ref {
        let cipher = cipher.ok_or("credential cipher unavailable for webhook secret_ref")?;
        let secrets = resolve_secret_values(
            store.pool(),
            cipher,
            dispatch.lab_id,
            std::slice::from_ref(name),
        )
        .await
        .map_err(|error| format!("failed to resolve webhook secret_ref: {error}"))?;
        let secret = secrets
            .iter()
            .find(|(key, _)| key == name)
            .and_then(|(_, value)| value.as_deref())
            .ok_or_else(|| format!("webhook secret_ref '{name}' not found"))?;
        request = request.header(
            "X-Athena-Signature",
            sign_gate_webhook_body(secret, Utc::now().timestamp(), &body),
        );
    }
    request
        .body(body)
        .send()
        .await
        .map(|response| response.status())
        .map_err(|error| format!("webhook delivery failed: {error}"))
}

async fn dispatch_gate_webhook(
    store: &PgCoreControlStore,
    cipher: Option<&CredentialCipher>,
    dispatch: &GateWebhookDispatch,
) -> Result<(), StoreError> {
    let sent = tokio::time::timeout(
        WEBHOOK_DISPATCH_TIMEOUT,
        send_gate_webhook(store, cipher, dispatch),
    )
    .await
    .unwrap_or_else(|_| Err("webhook delivery timed out".into()));
    let (status, result) = match sent {
        Ok(code) if code.is_success() => (
            "succeeded",
            serde_json::json!({
                "outcome": "webhook_dispatched", "url": dispatch.url, "http_status": code.as_u16(),
            }),
        ),
        Ok(code) => (
            "failed",
            serde_json::json!({
                "reason": format!("webhook returned HTTP {}", code.as_u16()),
                "url": dispatch.url, "http_status": code.as_u16(),
            }),
        ),
        Err(reason) => (
            "failed",
            serde_json::json!({"reason": reason, "url": dispatch.url}),
        ),
    };
    store
        .settle_webhook_delivery(
            dispatch.gate_firing_id,
            dispatch.action_index,
            dispatch.claim_token,
            status,
            result,
        )
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests;
