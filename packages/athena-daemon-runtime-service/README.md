# Athena endpoint runtime

`athena-daemon-runtime-service` builds the single Rust `athena` executable used on endpoint
machines.

The executable owns CLI bootstrap, enrollment and credential refresh, the reconnectable server
transport, workspace/Git/discovery/materialization, inspector serving, execution supervision, and
process/Docker/Kubernetes orchestration.

Process execution is supervised through a child-start gate and parent-death handling so a child
cannot begin user work after its daemon has exited. The launch wrapper closes the inherited gate
descriptor immediately after approval, so user code cannot retain or probe the daemon's control
channel after handoff. The descriptor is an internal lifecycle detail, not part of the command's
user-visible environment.

Terminal attempt events are committed to the durable endpoint outbox before notification. The
bounded notification channel is only a coalesced wake-up edge, so a full channel cannot block the
next durable terminal event.

Reconciliation continues a live attempt by its attempt, dispatch, and backend identity. It keeps
the running worker's assignment credential and remote session unchanged; a recovery capability
for replaying durable terminal events does not replace that worker credential. A discarded or
different attempt cannot regain authority through this continuation path.

Image-build cancellation targets the connected endpoint generation and retains a stable cancellation
command identity across retries. A queued build can be cancelled before command capacity becomes
available; only terminal settlement releases its authoring-context mutation ownership.

Each local process dispatch owns a fresh detached worktree at its assigned commit. The
enrolled checkout supplies repository access while remaining independent from execution.

Kubernetes attempts receive the exact materializer image from their control-plane assignment.
Runner enrollment configures compute backends and capabilities; it does not select platform
infrastructure images.

Python remains only at explicit disposable boundaries:

- the Python Workspace SDK scanner, launched from the repository's real Python environment;
- the BlockWorker process used to execute user Python over its private Unix-domain gRPC socket; and
- the separate server-side `athena-runtime-worker`, which performs model/provider work and is not
  part of this endpoint package.

Scanner admission checks the exact protocol revision in the typed `ScannerHello` frame,
independently of the SDK package version. Docker qualification constructs this frame from
the canonical protobuf and revision constant before exercising timeout cleanup.

Build and run the endpoint locally:

```bash
cargo build --locked -p athena-daemon-runtime-service --bin athena
target/debug/athena --help
target/debug/athena sync /path/to/workspace
```

Released binaries are named `athena-darwin-arm64`, `athena-linux-arm64`, and
`athena-linux-x64`.
An installer-managed binary checks the selected server's `/health/endpoint-release` descriptor
before `sync` or `runner start`; a newer production-signed release is atomically installed and
re-executed before endpoint state is acquired. Source-built binaries do not mutate release slots.

See
[`knowledge-base/current/architecture/daemon.md`](../../knowledge-base/current/architecture/daemon.md)
and
[`knowledge-base/current/architecture/daemon-lifecycle.md`](../../knowledge-base/current/architecture/daemon-lifecycle.md)
for the endpoint topology and lifecycle contract.
