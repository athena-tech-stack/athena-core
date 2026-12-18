use std::{env, fs, path::PathBuf};

use sha2::{Digest, Sha256};

fn main() {
    let catalog_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").expect("manifest directory"))
        .join("catalog");
    let manifest = catalog_dir.join("session_tool_catalog.json");
    let output_schemas = catalog_dir.join("session_tool_output_schemas.json");
    let context_pressure = catalog_dir.join("session_context_pressure.json");
    println!("cargo:rerun-if-changed={}", manifest.display());
    println!("cargo:rerun-if-changed={}", output_schemas.display());
    println!("cargo:rerun-if-changed={}", context_pressure.display());
    let mut digest = Sha256::new();
    digest.update(fs::read(&manifest).expect("read canonical session-tool catalog"));
    digest.update([0]);
    digest.update(fs::read(&output_schemas).expect("read generated session-tool output schemas"));
    digest.update([0]);
    digest.update(fs::read(&context_pressure).expect("read generated session context pressure"));
    println!(
        "cargo:rustc-env=ATHENA_SESSION_TOOL_CATALOG_SHA256={:x}",
        digest.finalize()
    );
}
