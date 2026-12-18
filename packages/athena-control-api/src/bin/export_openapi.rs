//! Export Athena's canonical OpenAPI JSON specification to stdout.

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rendered = athena_control_api::openapi::render_openapi_json()?;
    print!("{rendered}");
    Ok(())
}
