//! Edition-owned service availability, composed after role and resource authority.

use std::{fmt::Debug, future::Future, pin::Pin};

use athena_core_control::ScopeAction;
use sqlx::PgConnection;
use uuid::Uuid;

use crate::store::StoreError;

pub trait TeamAccessPolicy: Debug + Send + Sync {
    fn check<'a>(
        &'a self,
        connection: &'a mut PgConnection,
        team_id: Uuid,
        action: ScopeAction,
    ) -> Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send + 'a>>;
}

#[derive(Debug)]
pub struct UnrestrictedTeamAccess;

impl TeamAccessPolicy for UnrestrictedTeamAccess {
    fn check<'a>(
        &'a self,
        _connection: &'a mut PgConnection,
        _team_id: Uuid,
        _action: ScopeAction,
    ) -> Pin<Box<dyn Future<Output = Result<(), StoreError>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}
