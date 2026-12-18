//! Pure ranking for genuinely new authoring-context materializations.
//!
//! Callers must resolve candidate eligibility and exhaust preferred-endpoint and
//! existing-binding reuse before invoking this module. The persistence
//! integration loads counts for all already-eligible endpoint IDs with one
//! grouped, compile-time-checked SQLx query and supplies an explicit zero count
//! for every eligible endpoint missing from the grouped result.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};
use uuid::Uuid;

const AUTHORING_PLACEMENT_TIE_BREAK_DOMAIN: &[u8] = b"athena-authoring-placement-tiebreak-v1\0";

/// One user's durable authoring-placement policy for one shared session.
///
/// `selected_compute_pool_id = None` is the complete `AnyVisible` policy. A
/// missing durable `session_user_states` row is represented as version zero;
/// persisted rows use monotonically increasing positive versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthoringPlacementScope {
    pub selected_compute_pool_id: Option<Uuid>,
    pub version: i32,
}

impl AuthoringPlacementScope {
    pub const ABSENT_ANY_VISIBLE: Self = Self {
        selected_compute_pool_id: None,
        version: 0,
    };

    pub fn new(
        selected_compute_pool_id: Option<Uuid>,
        version: i32,
    ) -> Result<Self, AuthoringPlacementScopeError> {
        if version < 0 {
            return Err(AuthoringPlacementScopeError::NegativeVersion(version));
        }
        if version == 0 && selected_compute_pool_id.is_some() {
            return Err(AuthoringPlacementScopeError::PoolWithoutDurableState);
        }
        Ok(Self {
            selected_compute_pool_id,
            version,
        })
    }

    pub const fn is_any_visible(self) -> bool {
        self.selected_compute_pool_id.is_none()
    }

    pub fn allows_pool(self, compute_pool_id: Uuid) -> bool {
        match self.selected_compute_pool_id {
            Some(selected_pool_id) => selected_pool_id == compute_pool_id,
            None => true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthoringPlacementScopeError {
    #[error("authoring pool version cannot be negative: {0}")]
    NegativeVersion(i32),
    #[error("authoring pool version zero cannot select a compute pool")]
    PoolWithoutDurableState,
}

/// An already-eligible endpoint and its precomputed managed-worktree load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthoringPlacementCandidate {
    pub compute_endpoint_id: Uuid,
    pub active_managed_worktree_binding_count: u64,
}

/// Chooses a target for a genuinely new managed-worktree binding.
///
/// Binding count is the primary rank. Endpoints tied at the minimum count are
/// ranked by a stable hash of the authoring context and endpoint IDs.
pub fn choose_new_authoring_target(
    authoring_context_id: Uuid,
    candidates: &[AuthoringPlacementCandidate],
) -> Option<Uuid> {
    let mut counts_by_endpoint = BTreeMap::new();
    for candidate in candidates {
        counts_by_endpoint
            .entry(candidate.compute_endpoint_id)
            .and_modify(|count: &mut u64| {
                *count = (*count).min(candidate.active_managed_worktree_binding_count);
            })
            .or_insert(candidate.active_managed_worktree_binding_count);
    }

    let minimum_count = counts_by_endpoint.values().copied().min()?;

    counts_by_endpoint
        .into_iter()
        .filter(|(_, count)| *count == minimum_count)
        .max_by_key(|(compute_endpoint_id, _)| {
            (
                tie_break_digest(authoring_context_id, *compute_endpoint_id),
                *compute_endpoint_id.as_bytes(),
            )
        })
        .map(|(compute_endpoint_id, _)| compute_endpoint_id)
}

fn tie_break_digest(authoring_context_id: Uuid, compute_endpoint_id: Uuid) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(AUTHORING_PLACEMENT_TIE_BREAK_DOMAIN);
    hasher.update(authoring_context_id.as_bytes());
    hasher.update(compute_endpoint_id.as_bytes());
    hasher.finalize().into()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn candidate(endpoint: u128, count: u64) -> AuthoringPlacementCandidate {
        AuthoringPlacementCandidate {
            compute_endpoint_id: Uuid::from_u128(endpoint),
            active_managed_worktree_binding_count: count,
        }
    }

    #[test]
    fn absent_scope_is_canonical_any_visible_version_zero() {
        assert!(AuthoringPlacementScope::ABSENT_ANY_VISIBLE.is_any_visible());
        assert_eq!(AuthoringPlacementScope::ABSENT_ANY_VISIBLE.version, 0);
        assert_eq!(
            AuthoringPlacementScope::ABSENT_ANY_VISIBLE.selected_compute_pool_id,
            None
        );
    }

    #[test]
    fn exact_scope_allows_only_its_selected_pool() {
        let selected = Uuid::from_u128(1);
        let scope = AuthoringPlacementScope::new(Some(selected), 3).unwrap();

        assert!(scope.allows_pool(selected));
        assert!(!scope.allows_pool(Uuid::from_u128(2)));
    }

    #[test]
    fn version_zero_cannot_select_a_pool() {
        assert_eq!(
            AuthoringPlacementScope::new(Some(Uuid::from_u128(1)), 0),
            Err(AuthoringPlacementScopeError::PoolWithoutDurableState)
        );
    }

    #[test]
    fn negative_versions_are_rejected() {
        assert_eq!(
            AuthoringPlacementScope::new(None, -1),
            Err(AuthoringPlacementScopeError::NegativeVersion(-1))
        );
    }

    fn digest_hex(authoring_context: Uuid, endpoint: Uuid) -> String {
        tie_break_digest(authoring_context, endpoint)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect()
    }

    #[test]
    fn empty_candidates_have_no_target() {
        assert_eq!(choose_new_authoring_target(Uuid::from_u128(1), &[]), None);
    }

    #[test]
    fn singleton_candidate_wins() {
        let endpoint = candidate(7, 42);

        assert_eq!(
            choose_new_authoring_target(Uuid::from_u128(1), &[endpoint]),
            Some(endpoint.compute_endpoint_id)
        );
    }

    #[test]
    fn lower_binding_count_precedes_hash_rank() {
        let candidates = [candidate(1, 2), candidate(2, 2), candidate(3, 1)];

        assert_eq!(
            choose_new_authoring_target(Uuid::from_u128(1), &candidates),
            Some(Uuid::from_u128(3))
        );
    }

    #[test]
    fn equal_counts_use_golden_winners() {
        let candidates = [candidate(1, 0), candidate(2, 0), candidate(3, 0)];
        let cases = [(0, 2), (1, 1), (2, 3)];

        for (authoring_context, expected_endpoint) in cases {
            assert_eq!(
                choose_new_authoring_target(Uuid::from_u128(authoring_context), &candidates),
                Some(Uuid::from_u128(expected_endpoint))
            );
        }
    }

    #[test]
    fn digest_matches_golden_byte_contract() {
        let cases = [
            (
                0,
                1,
                "27fb39ee644ec5e407e42c1c9f472846ea0e63cee6b0ceab80c1d2ccadc9bffb",
            ),
            (
                0,
                2,
                "b627bf6dc4434c49577d239090c25b2722dacc698e8c97c10a587355c06317ad",
            ),
            (
                0,
                3,
                "55b191a133db898ee36a5330c5f40172dfe9dbb4752dbb7c3971f75636cf6ad6",
            ),
            (
                1,
                1,
                "eabda3d9c1515b1d0c257f14786506f95ffe3805ad4db62301ff1fb637b9a683",
            ),
            (
                1,
                2,
                "867df0b2e56a8ff54b328c42deaeb0f52e29f8bb1deb9b34d62442c9e0b9fe09",
            ),
            (
                1,
                3,
                "356e93fdc195d09b35ed95fc8cfa327d1c7aa32ae8443f7a9208de7ecf08ce11",
            ),
            (
                2,
                1,
                "53c82c70831b51c5ce67f8ee3ef2506841d354a27b77f32dd986726a4148bcbe",
            ),
            (
                2,
                2,
                "46ee6cf094fa0fbe4c6e15c80ccbe85bf9b5854cf4cbf056c221483daa48aedb",
            ),
            (
                2,
                3,
                "f28b4a9c186ebce722eee64826754d0882b176c4d8818091e095765808383667",
            ),
        ];

        for (authoring_context, endpoint, expected_digest) in cases {
            assert_eq!(
                digest_hex(
                    Uuid::from_u128(authoring_context),
                    Uuid::from_u128(endpoint)
                ),
                expected_digest
            );
        }

        let authoring_context = Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
        let endpoint = Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap();
        assert_eq!(
            digest_hex(authoring_context, endpoint),
            "e60350c6275a6e9c1f04b758c226443ffa898a9533280988ec613fd8c30e73a7"
        );
    }

    #[test]
    fn input_order_does_not_change_the_winner() {
        let one = candidate(1, 0);
        let two = candidate(2, 0);
        let three = candidate(3, 0);
        let permutations = [
            [one, two, three],
            [one, three, two],
            [two, one, three],
            [two, three, one],
            [three, one, two],
            [three, two, one],
        ];

        for candidates in permutations {
            assert_eq!(
                choose_new_authoring_target(Uuid::from_u128(1), &candidates),
                Some(Uuid::from_u128(1))
            );
        }
    }

    #[test]
    fn duplicate_rows_do_not_change_the_winner() {
        let baseline = [candidate(1, 0), candidate(2, 0), candidate(3, 0)];
        let with_duplicates = [
            candidate(2, 0),
            candidate(1, 0),
            candidate(2, 0),
            candidate(3, 0),
            candidate(1, 0),
        ];

        assert_eq!(
            choose_new_authoring_target(Uuid::from_u128(0), &with_duplicates),
            choose_new_authoring_target(Uuid::from_u128(0), &baseline)
        );
    }

    #[test]
    fn conflicting_duplicate_counts_use_the_minimum_in_any_order() {
        let forward = [candidate(1, 9), candidate(2, 1), candidate(1, 0)];
        let reverse = [candidate(1, 0), candidate(2, 1), candidate(1, 9)];

        assert_eq!(
            choose_new_authoring_target(Uuid::from_u128(0), &forward),
            Some(Uuid::from_u128(1))
        );
        assert_eq!(
            choose_new_authoring_target(Uuid::from_u128(0), &reverse),
            Some(Uuid::from_u128(1))
        );
    }

    #[test]
    fn repeated_evaluation_is_deterministic() {
        let candidates = [candidate(1, 0), candidate(2, 0), candidate(3, 0)];
        let expected = choose_new_authoring_target(Uuid::from_u128(42), &candidates);

        for _ in 0..1_000 {
            assert_eq!(
                choose_new_authoring_target(Uuid::from_u128(42), &candidates),
                expected
            );
        }
    }

    #[test]
    fn fixed_equal_count_corpus_reaches_every_endpoint() {
        let candidates = [candidate(1, 0), candidate(2, 0), candidate(3, 0)];
        let winners: BTreeSet<_> = (0..=255)
            .map(|authoring_context| {
                choose_new_authoring_target(Uuid::from_u128(authoring_context), &candidates)
                    .unwrap()
            })
            .collect();
        let expected: BTreeSet<_> = [1, 2, 3].map(Uuid::from_u128).into_iter().collect();

        assert_eq!(winners, expected);
    }

    #[test]
    fn adding_a_tied_endpoint_only_preserves_or_selects_the_new_endpoint() {
        let original = [candidate(1, 0), candidate(2, 0), candidate(3, 0)];
        let expanded = [
            candidate(1, 0),
            candidate(2, 0),
            candidate(3, 0),
            candidate(4, 0),
        ];
        let new_endpoint = Uuid::from_u128(4);
        let mut moved_to_new_endpoint = false;

        for authoring_context in 0..=255 {
            let authoring_context = Uuid::from_u128(authoring_context);
            let original_winner =
                choose_new_authoring_target(authoring_context, &original).unwrap();
            let expanded_winner =
                choose_new_authoring_target(authoring_context, &expanded).unwrap();

            assert!(expanded_winner == original_winner || expanded_winner == new_endpoint);
            moved_to_new_endpoint |= expanded_winner == new_endpoint;
        }

        assert!(moved_to_new_endpoint);
    }

    #[test]
    fn removing_a_tied_endpoint_only_moves_its_previous_winners() {
        let endpoints = [1, 2, 3, 4];
        let original: Vec<_> = endpoints
            .map(|endpoint| candidate(endpoint, 0))
            .into_iter()
            .collect();

        for removed_endpoint in endpoints {
            let removed_endpoint = Uuid::from_u128(removed_endpoint);
            let remaining: Vec<_> = original
                .iter()
                .copied()
                .filter(|candidate| candidate.compute_endpoint_id != removed_endpoint)
                .collect();
            let mut removed_endpoint_had_winner = false;

            for authoring_context in 0..=255 {
                let authoring_context = Uuid::from_u128(authoring_context);
                let original_winner =
                    choose_new_authoring_target(authoring_context, &original).unwrap();
                let remaining_winner =
                    choose_new_authoring_target(authoring_context, &remaining).unwrap();

                if original_winner == removed_endpoint {
                    removed_endpoint_had_winner = true;
                } else {
                    assert_eq!(remaining_winner, original_winner);
                }
            }

            assert!(removed_endpoint_had_winner);
        }
    }
}
