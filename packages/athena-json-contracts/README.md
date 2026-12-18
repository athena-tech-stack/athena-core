# Athena JSON contracts (Rust)

This dependency-leaf crate contains the Rust projection of closed canonical
JSON schemas. The files under `src/generated/` are produced by
`make generate-types`; edit the repository-root schemas instead.

Generated serde types cover inspector and run-recovery JSON contracts. Session-stream
payloads use [`athena.session.v1`](../../proto/athena/session/v1/stream.proto) Protobuf
messages from `athena-proto`. Open provider/tool payloads remain `serde_json::Value`.

Run recovery projections come from `schemas/run_recovery_types.json` and are
exported through the `run_recovery` module. The store assembles each attempt's
system redispatch count and history once; API and browser consumers share that
contract. `history_complete` records whether retained entries cover every retry,
so consumers do not invent reasons for missing history.
