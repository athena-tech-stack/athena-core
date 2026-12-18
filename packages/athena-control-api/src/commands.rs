//! Process-level commands shared by the core and hosted binaries.

use athena_core_control_service::credential_rotation::rotate_credential_values;
use sqlx::{migrate::Migrator, PgPool};

type CommandError = Box<dyn std::error::Error + Send + Sync>;

/// Stack available to each Tokio worker thread in the control-plane process.
///
/// Async tasks share these worker stacks; this is not allocated once per task
/// or agent. Run launch can synchronously poll through the model loop, tool
/// execution, source resolution, and live discovery before yielding, so the
/// Tokio default of 2 MiB does not provide sufficient process headroom.
pub const PROCESS_WORKER_STACK_SIZE_BYTES: usize = 8 * 1024 * 1024;

/// Build the one process runtime used by both Core and Hosted control planes.
pub fn build_process_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(PROCESS_WORKER_STACK_SIZE_BYTES)
        .build()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessCommand {
    Serve,
    ValidateConfig,
    Migrate,
    InspectMigrations,
    RotateCredentials,
    Help,
}

fn parse_command(args: impl IntoIterator<Item = String>) -> Result<ProcessCommand, CommandError> {
    let mut args = args.into_iter();
    let command = match args.next().as_deref() {
        None => ProcessCommand::Serve,
        Some("validate-config") => ProcessCommand::ValidateConfig,
        Some("migrate") => ProcessCommand::Migrate,
        Some("inspect-migrations") => ProcessCommand::InspectMigrations,
        Some("rotate-credentials") => ProcessCommand::RotateCredentials,
        Some("help" | "--help" | "-h") => ProcessCommand::Help,
        Some(command) => return Err(format!("unknown command '{command}'").into()),
    };
    if let Some(argument) = args.next() {
        return Err(format!("unexpected argument '{argument}'").into());
    }
    Ok(command)
}

pub fn requested_command() -> Result<ProcessCommand, CommandError> {
    parse_command(std::env::args().skip(1))
}

/// Run a requested command that needs only bootstrap configuration. Returns
/// `true` when the process should exit before building the edition config.
pub async fn run_bootstrap_command(
    command: ProcessCommand,
    migrator: &Migrator,
    config: &crate::config::BootstrapConfig,
) -> Result<bool, CommandError> {
    match command {
        ProcessCommand::Serve | ProcessCommand::ValidateConfig => Ok(false),
        ProcessCommand::InspectMigrations => {
            let pool = connect_database(config).await?;
            let state = crate::preflight::inspect_migrations(&pool, migrator).await?;
            println!("{}", serde_json::to_string(&state)?);
            Ok(true)
        }
        ProcessCommand::Migrate => {
            let pool = connect_database(config).await?;
            migrator.run(&pool).await?;
            tracing::info!("schema migrations applied");
            Ok(true)
        }
        ProcessCommand::RotateCredentials => {
            if config.environment != crate::config::Environment::Production {
                return Err("rotate-credentials requires ENVIRONMENT=production".into());
            }
            let pool = connect_database(config).await?;
            let cipher = config.credential_cipher()?;
            let summary = rotate_credential_values(&pool, &cipher).await?;
            println!(
                "Credential rotation complete: {} rotated, {} already current, {} total.",
                summary.rotated_values,
                summary.already_current_values(),
                summary.total_values(),
            );
            println!("ATHENA_CREDENTIAL_KEY_PREVIOUS can now be removed.");
            Ok(true)
        }
        ProcessCommand::Help => {
            println!(
                "Usage: athena-control-api [validate-config|inspect-migrations|migrate|rotate-credentials]\n\n\
                 With no command, the HTTP edge is started."
            );
            Ok(true)
        }
    }
}

async fn connect_database(config: &crate::config::BootstrapConfig) -> Result<PgPool, CommandError> {
    let url = config
        .database_url
        .as_deref()
        .ok_or("DATABASE_URL or POSTGRES_* configuration must be set")?;
    Ok(athena_core_control_service::store::pg_pool_options()
        .max_connections(2)
        .connect(url)
        .await?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_runtime_uses_the_shared_worker_stack_contract() {
        assert_eq!(PROCESS_WORKER_STACK_SIZE_BYTES, 8 * 1024 * 1024);
        let runtime = build_process_runtime().expect("process runtime");
        let result = runtime.block_on(async { tokio::spawn(async { 42 }).await.expect("worker") });
        assert_eq!(result, 42);
    }

    #[test]
    fn command_parser_accepts_the_complete_process_surface() {
        assert_eq!(parse_command(Vec::new()).unwrap(), ProcessCommand::Serve);
        assert_eq!(
            parse_command(["validate-config".to_string()]).unwrap(),
            ProcessCommand::ValidateConfig
        );
        assert_eq!(
            parse_command(["inspect-migrations".to_string()]).unwrap(),
            ProcessCommand::InspectMigrations
        );
        assert_eq!(
            parse_command(["migrate".to_string()]).unwrap(),
            ProcessCommand::Migrate
        );
        assert_eq!(
            parse_command(["rotate-credentials".to_string()]).unwrap(),
            ProcessCommand::RotateCredentials
        );
        assert_eq!(
            parse_command(["--help".to_string()]).unwrap(),
            ProcessCommand::Help
        );
    }

    #[test]
    fn command_parser_rejects_unknown_or_extra_arguments() {
        assert!(parse_command(["unknown".to_string()]).is_err());
        assert!(parse_command(["migrate".to_string(), "extra".to_string()]).is_err());
    }
}
