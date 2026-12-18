use std::collections::{BTreeMap, BTreeSet};

use athena_core_control_service::store::{EventProjectionRow, MetricStepRange, RunEventHighWater};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const CURSOR_VERSION: &str = "re1";
const CURSOR_KEY_LABEL: &[u8] = b"athena:run-event-cursor:re1";
const MAX_CURSOR_BYTES: usize = 64 * 1024;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CursorMode {
    Forward,
    Backward,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CursorPosition {
    pub(super) run_id: Uuid,
    pub(super) position: i64,
    pub(super) snapshot_upper: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CursorDecodeError {
    Invalid,
    ScopeMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CursorStateError {
    Invalid,
    RetentionGap,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    mode: CursorMode,
    scope_digest: String,
    positions: Vec<CursorPositionWire>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPositionWire {
    run_id: String,
    position: String,
    snapshot_upper: String,
}

#[derive(Debug, Serialize)]
struct CursorScope {
    surface: &'static str,
    run_ids: Vec<String>,
    event_types: Vec<String>,
    event_name: Option<String>,
    node_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metric_step: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metric_range: Option<[Option<f64>; 2]>,
}

pub(super) fn scope_digest(
    surface: &'static str,
    run_ids: &[Uuid],
    event_types: &[String],
    event_name: Option<&str>,
    node_id: Option<&str>,
    steps: MetricStepRange,
) -> String {
    let mut run_ids = run_ids.iter().map(Uuid::to_string).collect::<Vec<_>>();
    run_ids.sort();
    run_ids.dedup();
    let mut event_types = event_types.to_vec();
    event_types.sort();
    event_types.dedup();
    // Keep exact-step cursors stable, including signed zero. Open ranges must
    // never share a scope with equality at their lower bound.
    let normalize = |step: f64| if step == 0.0 { 0.0 } else { step };
    let min = steps.min.map(normalize);
    let max = steps.max.map(normalize);
    let canonical = serde_json::to_vec(&CursorScope {
        surface,
        run_ids,
        event_types,
        event_name: event_name.map(str::to_owned),
        node_id: node_id.map(str::to_owned),
        metric_step: min.filter(|_| min == max),
        metric_range: (min != max).then_some([min, max]),
    })
    .expect("cursor scope is serializable");
    URL_SAFE_NO_PAD.encode(Sha256::digest(canonical))
}

pub(super) fn encode_cursor(
    secret: &str,
    mode: CursorMode,
    scope: &str,
    positions: &[CursorPosition],
) -> String {
    let mut positions = positions.to_vec();
    positions.sort_by_key(|position| position.run_id);
    let payload = CursorPayload {
        mode,
        scope_digest: scope.to_owned(),
        positions: positions
            .into_iter()
            .map(|position| CursorPositionWire {
                run_id: position.run_id.to_string(),
                position: position.position.to_string(),
                snapshot_upper: position.snapshot_upper.to_string(),
            })
            .collect(),
    };
    let payload_bytes = serde_json::to_vec(&payload).expect("cursor payload is serializable");
    let encoded_payload = URL_SAFE_NO_PAD.encode(payload_bytes);
    let signing_input = format!("{CURSOR_VERSION}.{encoded_payload}");
    let signature = cursor_mac(secret, signing_input.as_bytes());
    format!(
        "{signing_input}.{}",
        URL_SAFE_NO_PAD.encode(signature.finalize().into_bytes())
    )
}

pub(super) fn decode_cursor(
    token: &str,
    secret: &str,
    expected_mode: CursorMode,
    expected_scope: &str,
) -> Result<Vec<CursorPosition>, CursorDecodeError> {
    if token.is_empty() || token.len() > MAX_CURSOR_BYTES {
        return Err(CursorDecodeError::Invalid);
    }
    let mut parts = token.split('.');
    let version = parts.next().ok_or(CursorDecodeError::Invalid)?;
    let encoded_payload = parts.next().ok_or(CursorDecodeError::Invalid)?;
    let encoded_signature = parts.next().ok_or(CursorDecodeError::Invalid)?;
    if parts.next().is_some()
        || version != CURSOR_VERSION
        || encoded_payload.is_empty()
        || encoded_signature.is_empty()
    {
        return Err(CursorDecodeError::Invalid);
    }

    let signature = URL_SAFE_NO_PAD
        .decode(encoded_signature)
        .map_err(|_| CursorDecodeError::Invalid)?;
    let signing_input = format!("{CURSOR_VERSION}.{encoded_payload}");
    cursor_mac(secret, signing_input.as_bytes())
        .verify_slice(&signature)
        .map_err(|_| CursorDecodeError::Invalid)?;

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(encoded_payload)
        .map_err(|_| CursorDecodeError::Invalid)?;
    let payload: CursorPayload =
        serde_json::from_slice(&payload_bytes).map_err(|_| CursorDecodeError::Invalid)?;
    let canonical = serde_json::to_vec(&payload).map_err(|_| CursorDecodeError::Invalid)?;
    if canonical != payload_bytes {
        return Err(CursorDecodeError::Invalid);
    }
    if payload.mode != expected_mode || payload.scope_digest != expected_scope {
        return Err(CursorDecodeError::ScopeMismatch);
    }

    let mut positions = Vec::with_capacity(payload.positions.len());
    let mut previous_run_id = None;
    for position in payload.positions {
        let run_id = Uuid::parse_str(&position.run_id).map_err(|_| CursorDecodeError::Invalid)?;
        if run_id.to_string() != position.run_id {
            return Err(CursorDecodeError::Invalid);
        }
        if previous_run_id.is_some_and(|previous| previous >= run_id) {
            return Err(CursorDecodeError::Invalid);
        }
        previous_run_id = Some(run_id);
        let parsed_position = parse_canonical_i64(&position.position)?;
        let snapshot_upper = parse_canonical_i64(&position.snapshot_upper)?;
        positions.push(CursorPosition {
            run_id,
            position: parsed_position,
            snapshot_upper,
        });
    }
    Ok(positions)
}

pub(super) fn initial_positions(
    high_waters: &[RunEventHighWater],
    mode: CursorMode,
) -> Result<Vec<CursorPosition>, CursorStateError> {
    let mut positions = Vec::with_capacity(high_waters.len());
    for high_water in high_waters {
        let position = match mode {
            CursorMode::Forward => high_water
                .retained_from_sequence
                .checked_sub(1)
                .ok_or(CursorStateError::Invalid)?,
            CursorMode::Backward => high_water
                .available_sequence
                .checked_add(1)
                .ok_or(CursorStateError::Invalid)?,
        };
        positions.push(CursorPosition {
            run_id: high_water.run_id,
            position,
            snapshot_upper: high_water.available_sequence,
        });
    }
    positions.sort_by_key(|position| position.run_id);
    Ok(positions)
}

pub(super) fn latest_positions(high_waters: &[RunEventHighWater]) -> Vec<CursorPosition> {
    let mut positions = high_waters
        .iter()
        .map(|high_water| CursorPosition {
            run_id: high_water.run_id,
            position: high_water.available_sequence,
            snapshot_upper: high_water.available_sequence,
        })
        .collect::<Vec<_>>();
    positions.sort_by_key(|position| position.run_id);
    positions
}

pub(super) fn validate_cursor_state(
    positions: &[CursorPosition],
    high_waters: &[RunEventHighWater],
    mode: CursorMode,
) -> Result<(), CursorStateError> {
    if positions.len() != high_waters.len() {
        return Err(CursorStateError::Invalid);
    }
    let high_waters = high_waters
        .iter()
        .map(|high_water| (high_water.run_id, high_water))
        .collect::<BTreeMap<_, _>>();
    let mut seen = BTreeSet::new();
    for position in positions {
        if !seen.insert(position.run_id) {
            return Err(CursorStateError::Invalid);
        }
        let high_water = high_waters
            .get(&position.run_id)
            .ok_or(CursorStateError::Invalid)?;
        if position.position < 0
            || position.snapshot_upper < 0
            || position.snapshot_upper > high_water.available_sequence
        {
            return Err(CursorStateError::Invalid);
        }
        let retained_predecessor = high_water
            .retained_from_sequence
            .checked_sub(1)
            .ok_or(CursorStateError::Invalid)?;
        if position.snapshot_upper < retained_predecessor {
            return Err(CursorStateError::RetentionGap);
        }
        match mode {
            CursorMode::Forward => {
                if position.position < retained_predecessor {
                    return Err(CursorStateError::RetentionGap);
                }
                if position.position > position.snapshot_upper {
                    return Err(CursorStateError::Invalid);
                }
            }
            CursorMode::Backward => {
                if position.snapshot_upper >= high_water.retained_from_sequence
                    && position.position < high_water.retained_from_sequence
                {
                    return Err(CursorStateError::RetentionGap);
                }
                let initial_position = position
                    .snapshot_upper
                    .checked_add(1)
                    .ok_or(CursorStateError::Invalid)?;
                if position.position > initial_position {
                    return Err(CursorStateError::Invalid);
                }
            }
        }
    }
    Ok(())
}

pub(super) fn set_snapshot_uppers(
    positions: &mut [CursorPosition],
    high_waters: &[RunEventHighWater],
) -> Result<(), CursorStateError> {
    let high_waters = high_waters
        .iter()
        .map(|high_water| (high_water.run_id, high_water.available_sequence))
        .collect::<BTreeMap<_, _>>();
    for position in positions {
        position.snapshot_upper = *high_waters
            .get(&position.run_id)
            .ok_or(CursorStateError::Invalid)?;
    }
    Ok(())
}

pub(super) fn advance_positions(
    positions: &mut [CursorPosition],
    events: &[EventProjectionRow],
    mode: CursorMode,
) -> Result<(), CursorStateError> {
    let indexes = positions
        .iter()
        .enumerate()
        .map(|(index, position)| (position.run_id, index))
        .collect::<BTreeMap<_, _>>();
    for event in events {
        let index = *indexes
            .get(&event.run_id)
            .ok_or(CursorStateError::Invalid)?;
        match mode {
            CursorMode::Forward => {
                positions[index].position = positions[index].position.max(event.run_sequence);
            }
            CursorMode::Backward => {
                positions[index].position = positions[index].position.min(event.run_sequence);
            }
        }
    }
    Ok(())
}

fn parse_canonical_i64(value: &str) -> Result<i64, CursorDecodeError> {
    let parsed = value
        .parse::<i64>()
        .map_err(|_| CursorDecodeError::Invalid)?;
    if parsed.to_string() != value {
        return Err(CursorDecodeError::Invalid);
    }
    Ok(parsed)
}

fn cursor_mac(secret: &str, signing_input: &[u8]) -> HmacSha256 {
    let mut derivation =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    derivation.update(CURSOR_KEY_LABEL);
    let key = derivation.finalize().into_bytes();
    let mut mac = HmacSha256::new_from_slice(&key).expect("HMAC output is a valid key");
    mac.update(signing_input);
    mac
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_id(value: &str) -> Uuid {
        Uuid::parse_str(value).expect("uuid")
    }

    #[test]
    fn signed_cursor_round_trips_canonical_sorted_vector() {
        let first = run_id("11111111-2222-3333-4444-555555555555");
        let second = run_id("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        let token = encode_cursor(
            "secret",
            CursorMode::Forward,
            "scope",
            &[
                CursorPosition {
                    run_id: second,
                    position: 9,
                    snapshot_upper: 12,
                },
                CursorPosition {
                    run_id: first,
                    position: 4,
                    snapshot_upper: 8,
                },
            ],
        );
        assert!(token.starts_with("re1."));
        assert_eq!(
            decode_cursor(&token, "secret", CursorMode::Forward, "scope").unwrap(),
            vec![
                CursorPosition {
                    run_id: first,
                    position: 4,
                    snapshot_upper: 8,
                },
                CursorPosition {
                    run_id: second,
                    position: 9,
                    snapshot_upper: 12,
                },
            ]
        );
    }

    #[test]
    fn signed_cursor_rejects_tampering_and_scope_reuse() {
        let token = encode_cursor(
            "secret",
            CursorMode::Forward,
            "scope",
            &[CursorPosition {
                run_id: Uuid::nil(),
                position: 0,
                snapshot_upper: 1,
            }],
        );
        let mut tampered = token.clone().into_bytes();
        let last = tampered.last_mut().expect("token byte");
        *last = if *last == b'A' { b'B' } else { b'A' };
        let tampered = String::from_utf8(tampered).unwrap();
        assert_eq!(
            decode_cursor(&tampered, "secret", CursorMode::Forward, "scope"),
            Err(CursorDecodeError::Invalid)
        );
        assert_eq!(
            decode_cursor(
                &token.replacen("re1.", "re2.", 1),
                "secret",
                CursorMode::Forward,
                "scope"
            ),
            Err(CursorDecodeError::Invalid)
        );
        assert_eq!(
            decode_cursor(&token, "secret", CursorMode::Forward, "other"),
            Err(CursorDecodeError::ScopeMismatch)
        );
        assert_eq!(
            decode_cursor(&token, "secret", CursorMode::Backward, "scope"),
            Err(CursorDecodeError::ScopeMismatch)
        );
        assert_eq!(
            decode_cursor(&token, "different-secret", CursorMode::Forward, "scope"),
            Err(CursorDecodeError::Invalid)
        );
    }

    #[test]
    fn beginning_is_immediately_before_each_retention_floor() {
        let run_id = Uuid::new_v4();
        let positions = initial_positions(
            &[RunEventHighWater {
                run_id,
                available_sequence: 100,
                retained_from_sequence: 37,
            }],
            CursorMode::Forward,
        )
        .unwrap();
        assert_eq!(positions[0].position, 36);
        assert_eq!(positions[0].snapshot_upper, 100);
    }

    #[test]
    fn latest_is_exactly_each_captured_high_water() {
        let run_id = Uuid::new_v4();
        let positions = latest_positions(&[RunEventHighWater {
            run_id,
            available_sequence: 100,
            retained_from_sequence: 37,
        }]);
        assert_eq!(positions[0].position, 100);
        assert_eq!(positions[0].snapshot_upper, 100);
    }

    #[test]
    fn scope_digest_binds_numeric_step_and_normalizes_signed_zero() {
        let scope = |min, max| {
            scope_digest(
                "query-exact-node",
                &[Uuid::nil()],
                &["metric".into()],
                Some("loss"),
                Some("train"),
                MetricStepRange { min, max },
            )
        };
        let exact = |step| scope(Some(step), Some(step));
        assert_eq!(exact(-0.0), exact(0.0));
        assert_ne!(scope(None, None), exact(0.0));
        assert_ne!(exact(1000.0), exact(1000.25));
        assert_ne!(exact(1.0), scope(Some(1.0), None));
        assert_ne!(scope(Some(1.0), None), scope(None, Some(1.0)));
        assert_ne!(scope(Some(1.0), Some(2.0)), scope(Some(1.0), Some(3.0)));
    }

    #[test]
    fn scope_digest_is_independent_of_input_order() {
        let first = run_id("11111111-2222-3333-4444-555555555555");
        let second = run_id("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
        assert_eq!(
            scope_digest(
                "query",
                &[second, first],
                &["metric".to_string(), "log".to_string()],
                Some("loss"),
                None,
                Default::default(),
            ),
            scope_digest(
                "query",
                &[first, second],
                &["log".to_string(), "metric".to_string()],
                Some("loss"),
                None,
                Default::default(),
            )
        );
    }
}
