use athena_proto::runtime::endpoint::v1::{AttemptLeaseRenewal, WorkClaim};

use super::EndpointRuntimeSnapshot;

// Keep a single capacity offer outstanding until the gateway replies. A
// hint arriving during dispatch requires one fresh snapshot after admission.
#[derive(Default)]
pub(super) struct WorkClaims {
    pub(super) work_due: bool,
    pub(super) heartbeat_due: bool,
    pub(super) in_flight: bool,
}

impl WorkClaims {
    pub(super) fn offer(
        &mut self,
        snapshot: impl FnOnce() -> EndpointRuntimeSnapshot,
        external_orchestrator: bool,
    ) -> Option<WorkClaim> {
        if self.in_flight || !(self.work_due || self.heartbeat_due) {
            return None;
        }
        let snapshot = snapshot();
        let periodic = std::mem::take(&mut self.heartbeat_due);
        self.work_due = false;
        // Only periodic claims renew leases and reconcile at zero credit.
        // Extra capacity offers must not rewrite every running lease.
        if snapshot.available_slots == 0
            && !(periodic && (external_orchestrator || !snapshot.active_attempts.is_empty()))
        {
            return None;
        }
        self.in_flight = true;
        Some(WorkClaim {
            available_slots: snapshot.available_slots,
            lease_renewals: if periodic {
                snapshot
                    .active_attempts
                    .into_iter()
                    .map(|attempt| AttemptLeaseRenewal {
                        execution_attempt_id: attempt.execution_attempt_id,
                        dispatch_id: attempt.dispatch_id,
                    })
                    .collect()
            } else {
                Vec::new()
            },
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::runtime::endpoint::v1::ActiveAttempt;

    #[test]
    fn work_hints_require_credit_but_periodic_claims_renew_at_capacity() {
        let mut claims = WorkClaims {
            work_due: true,
            ..Default::default()
        };
        let mut snapshot = EndpointRuntimeSnapshot::default();
        assert!(claims.offer(|| snapshot.clone(), false).is_none());
        snapshot.active_attempts.push(ActiveAttempt::default());
        claims.work_due = true;
        assert!(claims.offer(|| snapshot.clone(), false).is_none());
        claims.heartbeat_due = true;
        let renewal = claims.offer(|| snapshot.clone(), false).unwrap();
        assert_eq!(renewal.available_slots, 0);
        assert_eq!(renewal.lease_renewals.len(), 1);
        claims.work_due = true;
        assert!(claims
            .offer(|| panic!("claim still in flight"), false)
            .is_none());
        claims.in_flight = false;
        snapshot.available_slots = 1;
        let extra = claims.offer(|| snapshot.clone(), false).unwrap();
        assert_eq!(extra.available_slots, 1);
        assert!(extra.lease_renewals.is_empty());
        claims.in_flight = false;
        assert!(claims.offer(|| panic!("already consumed"), false).is_none());
        claims.heartbeat_due = true;
        assert!(claims
            .offer(EndpointRuntimeSnapshot::default, true)
            .is_some());
    }
}
