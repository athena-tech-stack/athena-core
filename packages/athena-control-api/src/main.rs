//! The core edition's binary: neutral defaults over the shared runner.
//!
//! One-shot operational commands are kept separate from serving; the container
//! entrypoint runs `migrate` before starting the edge.

/// The core edition's single complete prelaunch baseline. Shared by the
/// `migrate` subcommand and boot gate so preflight can prove the DB is at
/// exactly this edition's schema.
static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    athena_control_api::commands::build_process_runtime()?.block_on(async_main())
}

async fn async_main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    athena_control_api::config::load_selected_env_file()?;
    let values = athena_control_api::config::environment_snapshot();
    let command = athena_control_api::commands::requested_command()?;
    let bootstrap = athena_control_api::config::BootstrapConfig::from_values(
        &values,
        athena_control_api::config::InferenceEndpointPolicy::PublicHttpOrHttps,
    )?;
    // Inspection stdout is a single machine-readable report, not a log stream.
    if command != athena_control_api::commands::ProcessCommand::InspectMigrations {
        athena_control_api::logging::init(&bootstrap.logging)?;
    }
    if athena_control_api::commands::run_bootstrap_command(command, &MIGRATOR, &bootstrap).await? {
        return Ok(());
    }
    let config = std::sync::Arc::new(athena_control_api::config::CoreConfig::from_startup_values(
        &values, bootstrap,
    )?);
    let edition =
        athena_control_api::edition::CoreEditionConfig::from_values(&values, config.environment)?;
    if command == athena_control_api::commands::ProcessCommand::ValidateConfig {
        println!("Core configuration is valid.");
        return Ok(());
    }
    athena_control_api::runner::run_with_edition(
        config,
        move |_, _, _| athena_control_api::edition::core_edition_with_config(edition),
        &MIGRATOR,
    )
    .await
}
