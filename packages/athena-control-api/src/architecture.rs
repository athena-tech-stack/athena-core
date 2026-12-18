#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaneKind {
    ControlApi,
    RuntimeGateway,
    RustEndpointRuntime,
    PythonWorker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Plane {
    pub kind: PlaneKind,
    pub name: &'static str,
    pub owns: &'static [&'static str],
    pub must_not_own: &'static [&'static str],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TargetTopology {
    pub planes: &'static [Plane],
    pub durable_truth: &'static str,
    pub live_flow: &'static str,
    pub large_payloads: &'static str,
    pub internal_contracts: &'static [&'static str],
}

pub fn target_topology() -> TargetTopology {
    TargetTopology {
        planes: TARGET_PLANES,
        durable_truth: "Postgres",
        live_flow: "Rust runtime/gateway plane, NATS-ready",
        large_payloads: "object storage references, not live bus payloads",
        internal_contracts: athena_proto::PACKAGES,
    }
}

pub const TARGET_PLANES: &[Plane] = &[
    Plane {
        kind: PlaneKind::ControlApi,
        name: "Rust control/API backend",
        owns: &[
            "auth",
            "teams/labs/users",
            "sessions/agents/directives",
            "runs/attempts/outputs/gates",
            "workflows/launch policy/workflow policy",
            "artifacts/code bundles/images/workspaces",
            "permissions and agent action policy",
            "API validation and generated client contracts",
            "Postgres writes and durable event sequencing",
        ],
        must_not_own: &[
            "provider SDK calls",
            "workspace-local subprocess execution",
            "live socket backpressure",
        ],
    },
    Plane {
        kind: PlaneKind::RuntimeGateway,
        name: "Rust runtime/gateway plane",
        owns: &[
            "endpoint connectivity",
            "browser/session streams",
            "session and endpoint transport ownership",
            "routing, queues, leases, reconnect, fencing",
            "request/result correlation",
            "wake delivery",
            "bounded queues and backpressure",
        ],
        must_not_own: &["durable Postgres truth", "large artifact payload storage"],
    },
    Plane {
        kind: PlaneKind::RustEndpointRuntime,
        name: "Rust endpoint runtime",
        owns: &[
            "CLI lifecycle and local configuration",
            "credential enrollment and refresh",
            "outbound gRPC lifecycle, reconnect, and message dispatch",
            "deterministic workspace-materialization decisions",
            "filesystem, git, and subprocess adapters",
            "SDK discovery and inspector/Block API hosting",
            "local worker and process/container lifecycle",
            "runner and BlockWorker protocol interpretation",
            "artifact publication validation",
        ],
        must_not_own: &[
            "durable run lifecycle truth",
            "session lifecycle truth",
            "durable callback or run policy",
            "provider SDK calls",
            "private database-backed run or session truth",
        ],
    },
    Plane {
        kind: PlaneKind::PythonWorker,
        name: "Python runtime workers",
        owns: &[
            "LLM provider SDK calls",
            "provider tool-schema projection",
            "provider-context projection",
            "compaction helpers",
        ],
        must_not_own: &[
            "run lifecycle truth",
            "session lifecycle truth",
            "turn phase truth",
            "gate state",
            "permission state",
            "endpoint routing",
            "event sequencing",
            "session tool execution",
            "workflow execution lifecycle",
        ],
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topology_has_single_rust_backend_owner_for_control_api() {
        let topology = target_topology();
        assert!(topology
            .planes
            .iter()
            .any(|plane| plane.kind == PlaneKind::ControlApi
                && plane.owns.contains(&"runs/attempts/outputs/gates")));
        assert_eq!(topology.durable_truth, "Postgres");
    }

    #[test]
    fn python_worker_is_not_a_semantic_owner() {
        let python = TARGET_PLANES
            .iter()
            .find(|plane| plane.kind == PlaneKind::PythonWorker)
            .expect("python worker plane exists");
        assert!(python.owns.contains(&"LLM provider SDK calls"));
        assert!(python.must_not_own.contains(&"run lifecycle truth"));
        assert!(python.must_not_own.contains(&"endpoint routing"));
    }

    #[test]
    fn local_endpoint_is_projected_as_one_rust_plane() {
        assert!(TARGET_PLANES
            .iter()
            .any(|plane| plane.kind == PlaneKind::RustEndpointRuntime));
        assert!(!TARGET_PLANES
            .iter()
            .any(|plane| plane.name.contains("Python daemon")));
    }
}
