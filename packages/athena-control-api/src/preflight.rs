//! Native startup preflight — the boot gates the edge runs before serving.
//! The edge must refuse to start against a schema that has not been migrated.
//! Catalog reconciliation and validation follow this schema gate, before any
//! listener binds.
//!
//! Migrations are owned by the embedded sqlx migrator and applied by a separate
//! `migrate` subcommand before boot (apply is separate from serve). This gate
//! does not run migrations — it verifies they ran, by checking sqlx's own
//! `_sqlx_migrations` ledger.

use sqlx::migrate::Migrate;
use sqlx::PgPool;
use tracing::info;

/// A failed boot gate. Propagating this out of `run_with_edition` aborts startup
/// with an actionable message.
#[derive(Debug)]
pub struct PreflightError(pub String);

impl std::fmt::Display for PreflightError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "startup preflight failed: {}", self.0)
    }
}

impl std::error::Error for PreflightError {}

fn err(message: impl Into<String>) -> PreflightError {
    PreflightError(message.into())
}

/// The boot gate: the schema is at the binary's embedded migration head. Runs
/// on the edge before any listener binds. The
/// `migrator` must be the one this binary embeds (`sqlx::migrate!("./migrations")`
/// from its own `main.rs`) so the check is edition-correct — the core and
/// hosted binaries each embed their own complete migration series.
pub async fn run_startup_preflight(
    pool: &PgPool,
    migrator: &sqlx::migrate::Migrator,
) -> Result<(), PreflightError> {
    verify_schema_at_head(pool, migrator).await?;
    Ok(())
}

/// Verify that the DB is at the exact embedded migration head, not merely that
/// some migration ran. The `_sqlx_migrations` ledger must contain every version
/// and checksum embedded by this binary and no unknown versions. Comparing the
/// checksum is what prevents a core `0001` baseline from satisfying the hosted
/// binary's distinct `0001` contract. The hosted binary runs this gate before
/// it starts the billing scheduler.
pub async fn verify_schema_at_head(
    pool: &PgPool,
    migrator: &sqlx::migrate::Migrator,
) -> Result<(), PreflightError> {
    let state = inspect_migrations(pool, migrator).await?;
    if !state.pending_versions.is_empty() {
        return Err(err(format!(
            "schema is behind the embedded head: migration(s) {:?} not applied; _sqlx_migrations is absent or incomplete; run the `migrate` step before starting",
            state.pending_versions
        )));
    }
    info!(
        applied = migrator.iter().count(),
        "startup preflight: schema at embedded head"
    );
    Ok(())
}

/// Read-only deployment decision from the candidate's embedded migration history.
/// Invalid history is an error, never a request to run migrations.
#[derive(Debug, serde::Serialize, PartialEq, Eq)]
pub struct MigrationState {
    pub pending_versions: Vec<i64>,
}

pub async fn inspect_migrations(
    pool: &PgPool,
    migrator: &sqlx::migrate::Migrator,
) -> Result<MigrationState, PreflightError> {
    let table_oid: Option<String> =
        sqlx::query_scalar!("SELECT to_regclass('public._sqlx_migrations')::text")
            .fetch_one(pool)
            .await
            .map_err(|error| err(format!("querying _sqlx_migrations: {error}")))?;
    if table_oid.is_none() {
        return Ok(MigrationState {
            pending_versions: migrator.iter().map(|migration| migration.version).collect(),
        });
    }
    // The ledger is SQLx-owned and intentionally absent from the schema-only
    // check database. Read it through SQLx's public migrator API rather than
    // adding a production runtime query exception.
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| err(format!("acquiring migration connection: {error}")))?;
    if let Some(version) = connection
        .dirty_version()
        .await
        .map_err(|error| err(format!("checking migration ledger state: {error}")))?
    {
        return Err(err(format!(
            "database has a failed migration at version {version}; repair it before starting"
        )));
    }
    let applied: std::collections::HashMap<i64, Vec<u8>> = connection
        .list_applied_migrations()
        .await
        .map_err(|error| err(format!("reading _sqlx_migrations: {error}")))?
        .into_iter()
        .map(|migration| (migration.version, migration.checksum.into_owned()))
        .collect();
    let embedded: std::collections::HashMap<i64, Vec<u8>> = migrator
        .iter()
        .map(|migration| (migration.version, migration.checksum.as_ref().to_vec()))
        .collect();
    let applied_versions: std::collections::HashSet<i64> = applied.keys().copied().collect();
    let embedded_versions: std::collections::HashSet<i64> = embedded.keys().copied().collect();

    let mut ahead: Vec<i64> = applied_versions
        .difference(&embedded_versions)
        .copied()
        .collect();
    if !ahead.is_empty() {
        ahead.sort_unstable();
        return Err(err(format!(
            "database has migration(s) {ahead:?} this binary does not embed; the DB is ahead of this build"
        )));
    }
    let mut mismatched: Vec<i64> = embedded
        .iter()
        .filter_map(|(version, checksum)| {
            applied
                .get(version)
                .is_some_and(|actual| actual != checksum)
                .then_some(*version)
        })
        .collect();
    if !mismatched.is_empty() {
        mismatched.sort_unstable();
        return Err(err(format!(
            "database migration checksum does not match the embedded edition history for migration(s) {mismatched:?}; use a build with the exact applied migration history"
        )));
    }
    let mut pending_versions: Vec<i64> = embedded_versions
        .difference(&applied_versions)
        .copied()
        .collect();
    pending_versions.sort_unstable();
    if let (Some(first_pending), Some(last_applied)) =
        (pending_versions.first(), applied_versions.iter().max())
    {
        if first_pending < last_applied {
            return Err(err(
                "database migration history has a gap; repair it before deploying",
            ));
        }
    }
    Ok(MigrationState { pending_versions })
}
