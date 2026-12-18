use std::path::PathBuf;

const PROTO_FILES: &[&str] = &[
    "athena/common/v1/errors.proto",
    "athena/common/v1/inference.proto",
    "athena/common/v1/pagination.proto",
    "athena/common/v1/permissions.proto",
    "athena/value/v1/artifact.proto",
    "athena/value/v1/value.proto",
    "athena/discovery/v1/discovery.proto",
    "athena/workflow/v1/workflow.proto",
    "athena/execution/v1/attempt.proto",
    "athena/execution/v1/output.proto",
    "athena/run/v1/run.proto",
    "athena/run/v1/event.proto",
    "athena/run/v1/profile.proto",
    "athena/run/v1/gate.proto",
    "athena/run/v1/run_service.proto",
    "athena/session/v1/repo.proto",
    "athena/session/v1/agent.proto",
    "athena/session/v1/message.proto",
    "athena/session/v1/stream.proto",
    "athena/notification/v1/notification.proto",
    "athena/session/v1/session.proto",
    "athena/session/v1/session_service.proto",
    "athena/runtime/block/v1/block_worker.proto",
    "athena/runtime/endpoint/v1/endpoint_gateway.proto",
    "athena/runtime/scanner/v1/scanner.proto",
    "athena/runtime/worker/v1/runtime_worker.proto",
    "google/rpc/error_details.proto",
    "google/rpc/status.proto",
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc);

    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR")
        .ok_or("Cargo did not provide CARGO_MANIFEST_DIR to the Proto build script")?;
    let proto_root = PathBuf::from(manifest_dir).join("../../proto");
    let proto_files = PROTO_FILES
        .iter()
        .map(|path| proto_root.join(path))
        .collect::<Vec<_>>();
    let descriptor_path = PathBuf::from(
        std::env::var_os("OUT_DIR")
            .ok_or("Cargo did not provide OUT_DIR to the Proto build script")?,
    )
    .join("athena_descriptor.bin");

    for path in &proto_files {
        println!("cargo:rerun-if-changed={}", path.display());
    }

    let mut prost_config = prost_build::Config::new();
    prost_config.enable_type_names();
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .codec_path("crate::profile_codec::ProfileCodec")
        .file_descriptor_set_path(descriptor_path)
        .compile_protos_with_config(prost_config, &proto_files, &[proto_root])?;
    Ok(())
}
