//! Private credential permissions, independent of compute-pool placement.

use serde::Serialize;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ComputeIdentityPermissions {
    pub can_rotate_token: bool,
    pub can_revoke: bool,
}

impl ComputeIdentityPermissions {
    pub fn for_user(owner: Uuid, actor: Uuid, can_manage_compute: bool, active: bool) -> Self {
        let allowed = owner == actor && can_manage_compute && active;
        Self {
            can_rotate_token: allowed,
            can_revoke: allowed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_require_the_active_owner_with_compute_access() {
        let owner = Uuid::new_v4();
        let peer = Uuid::new_v4();
        for (actor, manage, active, allowed) in [
            (owner, true, true, true),
            (peer, true, true, false),
            (owner, false, true, false),
            (owner, true, false, false),
        ] {
            assert_eq!(
                ComputeIdentityPermissions::for_user(owner, actor, manage, active),
                ComputeIdentityPermissions {
                    can_rotate_token: allowed,
                    can_revoke: allowed
                }
            );
        }
    }
}
