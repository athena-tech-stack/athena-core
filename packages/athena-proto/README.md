# Athena Proto

This crate compiles Athena's repository-root Protobuf source tree into Rust types at build time.
The source tree is canonical; this crate is only a language projection.

- Source: `../../proto/athena/`
- Rust generation: `build.rs` through Cargo and vendored `protoc`
- Checked-in Python SDK and browser TypeScript generation: `make generate-proto-bindings`
- Governance: `make check-proto check-proto-bindings`

SDK wire bindings live under `athena._proto.*`, so generated package modules cannot overwrite
ergonomic SDK exports such as `athena.workflow`.

Generated messages stop at cross-process adapters. Native Rust domain types own policy, validation,
and state transitions. Database rows own persistence mechanics, SDK wrappers own ergonomic APIs,
and browser models own presentation.

The current source/output/consumer map is the
[runtime contract registry](../../knowledge-base/current/architecture/runtime-contract-registry.md).
