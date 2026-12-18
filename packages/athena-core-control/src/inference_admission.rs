//! Equal-weight virtual-finish ordering and rolling-window inference admission.
//!
//! This module owns no clock, I/O, tasks, or provider policy. A coordinator
//! supplies live waiting requests and reservations, then atomically persists
//! the decision and this small pool-scoped state. Scheduling a request does not
//! admit it: the selected request retains its place until quota permits it.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub const WINDOW_MS: i64 = 60_000;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub requests_per_minute: i64,
    pub tokens_per_minute: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct Request {
    pub id: Uuid,
    pub user_id: Uuid,
    pub tokens: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct Reservation {
    pub admitted_at_ms: i64,
    pub tokens: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RankedRequest {
    request_id: Uuid,
    user_id: Uuid,
    finish: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduler {
    requests: Vec<RankedRequest>,
    virtual_time: i64,
    selected: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Empty,
    InvalidCost { request_id: Uuid },
    Selected { request_id: Uuid, ready_at_ms: i64 },
}

impl Scheduler {
    /// `waiting` is FIFO by arrival, across all live driver claims in the pool.
    pub fn select(
        &mut self,
        now_ms: i64,
        limits: Limits,
        waiting: &[Request],
        reservations: &[Reservation],
    ) -> Decision {
        assert!(limits.requests_per_minute > 0 && limits.tokens_per_minute > 0);
        if waiting.is_empty() {
            *self = Self::default();
            return Decision::Empty;
        }
        let live: HashSet<_> = waiting.iter().map(|request| request.id).collect();
        self.requests
            .retain(|request| live.contains(&request.request_id));
        let known: HashSet<_> = self
            .requests
            .iter()
            .map(|request| request.request_id)
            .collect();
        let mut user_finishes = HashMap::<Uuid, i64>::new();
        for request in &self.requests {
            let finish = user_finishes
                .entry(request.user_id)
                .or_insert(self.virtual_time);
            *finish = (*finish).max(request.finish);
        }
        // Assign each arrival one self-clocked virtual finish tag. Requests
        // from the same user follow its queued tail; an idle/new user joins
        // at the pool's current virtual time rather than accumulating credit.
        for request in waiting {
            if !known.contains(&request.id) {
                if request.tokens <= 0 || request.tokens > limits.tokens_per_minute {
                    return Decision::InvalidCost {
                        request_id: request.id,
                    };
                }
                let finish = user_finishes
                    .entry(request.user_id)
                    .or_insert(self.virtual_time);
                *finish = (*finish)
                    .max(self.virtual_time)
                    .saturating_add(request.tokens);
                self.requests.push(RankedRequest {
                    request_id: request.id,
                    user_id: request.user_id,
                    finish: *finish,
                });
            }
        }
        if let Some(request) = self
            .selected
            .and_then(|id| waiting.iter().find(|request| request.id == id))
        {
            return decision(now_ms, limits, request, reservations);
        }
        let finishes: HashMap<_, _> = self
            .requests
            .iter()
            .map(|request| (request.request_id, request.finish))
            .collect();
        // `waiting` is in durable arrival order, which also breaks equal tags
        // deterministically and preserves each user's FIFO order.
        let request = waiting
            .iter()
            .min_by_key(|request| finishes[&request.id])
            .expect("the queue is nonempty");
        self.selected = Some(request.id);
        decision(now_ms, limits, request, reservations)
    }

    /// Call only in the same transaction that reserves quota for this request.
    pub fn admitted(&mut self, request: Request) {
        assert_eq!(self.selected, Some(request.id));
        let index = self
            .requests
            .iter()
            .position(|ranked| ranked.request_id == request.id)
            .expect("selected request has a finish tag");
        let ranked = self.requests.remove(index);
        assert_eq!(ranked.user_id, request.user_id);
        self.virtual_time = self.virtual_time.max(ranked.finish);
        self.selected = None;
    }
}

fn decision(
    now_ms: i64,
    limits: Limits,
    request: &Request,
    reservations: &[Reservation],
) -> Decision {
    if request.tokens <= 0 || request.tokens > limits.tokens_per_minute {
        return Decision::InvalidCost {
            request_id: request.id,
        };
    }
    let mut recent: Vec<_> = reservations
        .iter()
        .filter(|reservation| reservation.admitted_at_ms > now_ms.saturating_sub(WINDOW_MS))
        .collect();
    recent.sort_by_key(|reservation| reservation.admitted_at_ms);
    let mut ready_at_ms = now_ms;
    let mut requests = recent.len() as i64;
    let mut tokens = recent.iter().fold(0_i64, |sum, reservation| {
        sum.saturating_add(reservation.tokens)
    });
    for reservation in recent {
        if requests < limits.requests_per_minute
            && tokens.saturating_add(request.tokens) <= limits.tokens_per_minute
        {
            break;
        }
        ready_at_ms = ready_at_ms.max(reservation.admitted_at_ms.saturating_add(WINDOW_MS));
        requests -= 1;
        tokens -= reservation.tokens;
    }
    Decision::Selected {
        request_id: request.id,
        ready_at_ms,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(user: u128, sequence: u128, tokens: i64) -> Request {
        Request {
            id: Uuid::from_u128(sequence + 1000),
            user_id: Uuid::from_u128(user),
            tokens,
        }
    }

    const LIMITS: Limits = Limits {
        requests_per_minute: 1000,
        tokens_per_minute: 1_000_000,
    };

    #[test]
    fn mixed_sizes_get_equal_token_service_and_all_windows_respect_budget() {
        let mut scheduler = Scheduler::default();
        let mut waiting: Vec<_> = (0..10)
            .map(|i| request(i + 1, i, if i < 5 { 400_000 } else { 50_000 }))
            .collect();
        let mut reservations = Vec::new();
        let mut counts = [0_i64; 10];
        let mut queued_since = [0_i64; 10];
        let mut first_admission = [None; 10];
        let mut waits = Vec::new();
        let mut now = 0;
        for sequence in 10..910 {
            let Decision::Selected {
                request_id,
                ready_at_ms,
            } = scheduler.select(now, LIMITS, &waiting, &reservations)
            else {
                panic!("expected selection")
            };
            now = ready_at_ms;
            let position = waiting
                .iter()
                .position(|request| request.id == request_id)
                .unwrap();
            let selected = waiting.remove(position);
            scheduler.admitted(selected);
            reservations.push(Reservation {
                admitted_at_ms: now,
                tokens: selected.tokens,
            });
            let recent: Vec<_> = reservations
                .iter()
                .filter(|r| r.admitted_at_ms > now - WINDOW_MS)
                .collect();
            assert!(recent.iter().map(|r| r.tokens).sum::<i64>() <= LIMITS.tokens_per_minute);
            assert!(recent.len() as i64 <= LIMITS.requests_per_minute);
            let user = (selected.user_id.as_u128() - 1) as usize;
            waits.push(now - queued_since[user]);
            queued_since[user] = now;
            first_admission[user].get_or_insert(now);
            counts[user] += selected.tokens;
            assert!(
                counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 400_000,
                "bounded packet-size fairness: {counts:?}"
            );
            waiting.push(request(
                selected.user_id.as_u128(),
                sequence,
                selected.tokens,
            ));
        }
        assert!(counts.iter().all(|tokens| *tokens > 0));
        assert!(
            counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 400_000,
            "{counts:?}"
        );
        waits.sort_unstable();
        println!("Fair queue study: 900 admissions, elapsed_ms={now}, tokens_per_user={counts:?}, first_admission_ms={first_admission:?}, wait_ms[p50,p95,max]={:?}, every rolling window <= 1M reserved tokens", [waits[450], waits[855], *waits.last().unwrap()]);
    }

    #[test]
    fn waiting_for_quota_does_not_change_ranks_or_let_small_calls_bypass() {
        let mut scheduler = Scheduler::default();
        let large = request(1, 1, 400_000);
        let small = request(2, 2, 50_000);
        let reservations = [Reservation {
            admitted_at_ms: 0,
            tokens: 800_000,
        }];
        assert_eq!(
            scheduler.select(1000, LIMITS, &[large], &reservations),
            Decision::Selected {
                request_id: large.id,
                ready_at_ms: 60_000
            }
        );
        scheduler.select(1000, LIMITS, &[large, small], &reservations);
        let state = scheduler.clone();
        for _ in 0..100 {
            assert_eq!(
                scheduler.select(1000, LIMITS, &[large, small], &reservations),
                Decision::Selected {
                    request_id: large.id,
                    ready_at_ms: 60_000
                }
            );
            assert_eq!(scheduler, state);
        }
    }

    #[test]
    fn finish_tags_use_request_sizes_preserve_fifo_and_survive_serialization() {
        let mut scheduler = Scheduler::default();
        let a1 = request(1, 1, 49_999);
        let a2 = request(1, 2, 1);
        let b1 = request(2, 3, 25_001);
        let mut waiting = vec![a1, a2, b1];
        // These sizes formerly fit in one 50K visit. Direct finish tags rank
        // B first, but A's tiny second request cannot bypass its own first.
        for expected in [b1, a1, a2] {
            let Decision::Selected { request_id, .. } = scheduler.select(0, LIMITS, &waiting, &[])
            else {
                panic!("selection")
            };
            assert_eq!(request_id, expected.id);
            scheduler = serde_json::from_value(serde_json::to_value(&scheduler).unwrap()).unwrap();
            scheduler.admitted(expected);
            waiting.retain(|request| request.id != expected.id);
        }
    }

    #[test]
    fn new_users_join_current_virtual_time_without_idle_credit() {
        let mut scheduler = Scheduler::default();
        let a1 = request(1, 1, 400_000);
        scheduler.select(0, LIMITS, &[a1], &[]);
        scheduler.admitted(a1);
        let a2 = request(1, 2, 50_000);
        let b = request(2, 3, 50_000);
        assert!(matches!(scheduler.select(0, LIMITS, &[a2, b], &[]),
            Decision::Selected { request_id, .. } if request_id == a2.id));
        assert!(scheduler
            .requests
            .iter()
            .all(|request| request.finish == 450_000));
    }

    #[test]
    fn rolling_rpm_allows_remaining_capacity_and_waits_at_the_limit() {
        let limits = Limits {
            requests_per_minute: 2,
            tokens_per_minute: 1_000_000,
        };
        let next = request(1, 1, 1);
        let spent = [Reservation {
            admitted_at_ms: 0,
            tokens: 1,
        }];
        assert_eq!(
            decision(0, limits, &next, &spent),
            Decision::Selected {
                request_id: next.id,
                ready_at_ms: 0
            }
        );
        let spent = [
            spent[0],
            Reservation {
                admitted_at_ms: 30_000,
                tokens: 1,
            },
        ];
        assert_eq!(
            decision(40_000, limits, &next, &spent),
            Decision::Selected {
                request_id: next.id,
                ready_at_ms: 60_000
            }
        );
    }

    #[test]
    fn configured_rpm_has_no_timestamp_resolution_ceiling() {
        let next = request(1, 1, 1);
        let spent = [Reservation {
            admitted_at_ms: 1_000,
            tokens: 1,
        }];
        for requests_per_minute in [60_000, 60_001, 120_000, i64::MAX] {
            assert_eq!(
                decision(
                    1_000,
                    Limits {
                        requests_per_minute,
                        tokens_per_minute: 1_000_000,
                    },
                    &next,
                    &spent,
                ),
                Decision::Selected {
                    request_id: next.id,
                    ready_at_ms: 1_000
                }
            );
        }
    }

    #[test]
    fn cancelled_selected_user_is_removed_and_new_users_join_without_idle_credit() {
        let mut scheduler = Scheduler::default();
        let a = request(1, 1, 400_000);
        let b = request(2, 2, 50_000);
        scheduler.select(0, LIMITS, &[a], &[]);
        assert_eq!(
            scheduler.select(0, LIMITS, &[b], &[]),
            Decision::Selected {
                request_id: b.id,
                ready_at_ms: 0
            }
        );
        scheduler.admitted(b);
        assert_eq!(scheduler.select(0, LIMITS, &[], &[]), Decision::Empty);
        assert_eq!(scheduler, Scheduler::default());
        assert_eq!(
            scheduler.select(0, LIMITS, &[a, b], &[]),
            Decision::Selected {
                request_id: b.id,
                ready_at_ms: 0
            }
        );
    }

    #[test]
    fn many_agents_share_one_user_allocation_and_preserve_fifo() {
        let mut scheduler = Scheduler::default();
        let a1 = request(1, 1, 50_000);
        let a2 = request(1, 2, 50_000);
        let b = request(2, 3, 50_000);
        assert_eq!(
            scheduler.select(0, LIMITS, &[a1, a2, b], &[]),
            Decision::Selected {
                request_id: a1.id,
                ready_at_ms: 0
            }
        );
        scheduler.admitted(a1);
        assert_eq!(
            scheduler.select(0, LIMITS, &[a2, b], &[]),
            Decision::Selected {
                request_id: b.id,
                ready_at_ms: 0
            }
        );
    }

    #[test]
    fn oversized_request_is_explicit_and_window_boundary_is_exact() {
        let mut scheduler = Scheduler::default();
        let big = request(1, 1, 1_000_001);
        assert_eq!(
            scheduler.select(0, LIMITS, &[big], &[]),
            Decision::InvalidCost { request_id: big.id }
        );
        let small = request(1, 2, 50_000);
        let reservations = [Reservation {
            admitted_at_ms: 0,
            tokens: 1_000_000,
        }];
        assert_eq!(
            scheduler.select(59_999, LIMITS, &[small], &reservations),
            Decision::Selected {
                request_id: small.id,
                ready_at_ms: 60_000
            }
        );
        assert_eq!(
            scheduler.select(60_000, LIMITS, &[small], &reservations),
            Decision::Selected {
                request_id: small.id,
                ready_at_ms: 60_000
            }
        );
    }
}
