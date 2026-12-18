use athena_core_control_service::store::ActionAttemptCapability;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;

pub(super) const RECOVERY_CAPABILITY_PREFIX: &str = "athena-recovery-v1";
type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy)]
pub(super) struct RecoveryCapabilityClaims<'a> {
    pub(super) execution_attempt_id: Uuid,
    pub(super) dispatch_id: &'a str,
    pub(super) compute_endpoint_id: Uuid,
    pub(super) compute_endpoint_backend_id: Uuid,
    pub(super) connection_generation: i64,
}

fn update_recovery_mac_field(mac: &mut HmacSha256, value: &[u8]) {
    mac.update(&(value.len() as u64).to_be_bytes());
    mac.update(value);
}

fn recovery_capability_mac(
    capability: &ActionAttemptCapability,
    claims: RecoveryCapabilityClaims<'_>,
    nonce: Uuid,
) -> HmacSha256 {
    let mut mac = HmacSha256::new_from_slice(capability.expose().as_bytes())
        .expect("HMAC accepts any non-empty dispatch capability");
    for field in [
        RECOVERY_CAPABILITY_PREFIX.as_bytes(),
        claims.execution_attempt_id.as_bytes(),
        claims.dispatch_id.as_bytes(),
        claims.compute_endpoint_id.as_bytes(),
        claims.compute_endpoint_backend_id.as_bytes(),
        &claims.connection_generation.to_be_bytes(),
        nonce.as_bytes(),
    ] {
        update_recovery_mac_field(&mut mac, field);
    }
    mac
}

pub(super) fn mint_recovery_capability(
    capability: &ActionAttemptCapability,
    claims: RecoveryCapabilityClaims<'_>,
) -> String {
    let nonce = Uuid::new_v4();
    let signature = recovery_capability_mac(capability, claims, nonce)
        .finalize()
        .into_bytes();
    format!(
        "{RECOVERY_CAPABILITY_PREFIX}.{}.{}",
        nonce.simple(),
        hex::encode(signature)
    )
}

pub(super) fn is_recovery_capability(value: &str) -> bool {
    value
        .strip_prefix(RECOVERY_CAPABILITY_PREFIX)
        .is_some_and(|suffix| suffix.starts_with('.'))
}

pub(super) fn verify_recovery_capability(
    presented: &str,
    capability: &ActionAttemptCapability,
    claims: RecoveryCapabilityClaims<'_>,
) -> bool {
    let mut parts = presented.split('.');
    if parts.next() != Some(RECOVERY_CAPABILITY_PREFIX) {
        return false;
    }
    let Some(nonce) = parts.next().and_then(|value| Uuid::parse_str(value).ok()) else {
        return false;
    };
    let Some(signature) = parts.next().and_then(|value| hex::decode(value).ok()) else {
        return false;
    };
    if parts.next().is_some() || signature.len() != 32 {
        return false;
    }
    recovery_capability_mac(capability, claims, nonce)
        .verify_slice(&signature)
        .is_ok()
}
