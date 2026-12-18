//! Generated Rust bindings for Athena's canonical cross-process contracts.
//!
//! Generated messages stop at transport adapters. Rust domain types continue to
//! own validation, policy, persistence decisions, and state transitions.

mod endpoint_materialization;
pub mod json;
mod profile_codec;

use prost::{Message, Name};
use prost_reflect::{DescriptorPool, MessageDescriptor};
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

/// Canonical `EncodedValue` codecs shared by both sides of typed Protobuf
/// boundaries. The Protobuf envelope carries the codec explicitly; these
/// constants keep its semantic contract from being hand-mirrored by each
/// process.
pub mod codecs {
    pub const JSON_DOCUMENT: &str = "athena.json.v1";
    pub const CONFIG_DOCUMENT: &str = "athena.config.document.v1+json";
    pub const REPOSITORY_TOOL_DOCUMENT: &str = "athena.repository-tool.document.v1+json";
    pub const JSON_MEDIA_TYPE: &str = "application/json";
}

/// Transport revisions and bounds shared by gRPC clients and servers.
///
/// Endpoint messages can carry a 64 MiB workspace file, discovery snapshot,
/// or set of Python display frames.
/// The additional space covers the typed command/result envelope while keeping
/// the long-lived stream bounded.
pub mod transport {
    /// Exact bilateral endpoint protocol fence shared by the server and daemon.
    pub const CURRENT_ENDPOINT_PROTOCOL_REVISION:
        crate::runtime::endpoint::v1::EndpointProtocolRevision =
        crate::runtime::endpoint::v1::EndpointProtocolRevision::ExactV34;

    pub const EXECUTION_MAX_MESSAGE_BYTES: usize =
        crate::value::v1::ExecutionValueLimit::MessageBytes as usize;
    pub const EXECUTION_INLINE_VALUE_BYTES: usize =
        crate::value::v1::ExecutionValueLimit::InlineBytes as usize;
    /// Provisioning and the two kernel handshakes precede the cell's execution budget.
    pub const REPL_PROVISION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
    pub const REPL_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
    pub const ENDPOINT_GATEWAY_MAX_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
    pub const ENDPOINT_GATEWAY_MAX_MESSAGE_BYTES: usize =
        ENDPOINT_GATEWAY_MAX_PAYLOAD_BYTES + 8 * 1024 * 1024;
    /// Runtime-worker assignments can contain the complete context for models
    /// with million-token windows. Keep the typed envelope bounded while
    /// leaving headroom for context, tool schemas, and provider replay data.
    pub const RUNTIME_WORKER_MAX_MESSAGE_BYTES: usize = 72 * 1024 * 1024;
    pub const COMMAND_OUTCOME_AMBIGUOUS_CODE: &str = "command_outcome_ambiguous";
}

/// SDK languages with a complete typed BlockWorker runtime.
///
/// Discovery remains multi-language; readiness and endpoints share this exact
/// registry so an authoring scanner cannot accidentally imply executability.
pub mod block_worker {
    pub const SUPPORTED_LANGUAGES: &[&str] = &["python"];

    pub fn supports_language(language: &str) -> bool {
        SUPPORTED_LANGUAGES.contains(&language)
    }
}

pub mod google {
    pub mod rpc {
        tonic::include_proto!("google.rpc");
    }
}

pub mod common {
    pub mod v1 {
        tonic::include_proto!("athena.common.v1");
    }
}

pub mod value {
    pub mod v1 {
        #![allow(clippy::large_enum_variant)]
        tonic::include_proto!("athena.value.v1");
    }
}

pub mod discovery {
    pub mod v1 {
        #![allow(clippy::large_enum_variant)]
        tonic::include_proto!("athena.discovery.v1");
    }
}

pub mod workflow {
    pub mod v1 {
        #![allow(clippy::large_enum_variant)]
        tonic::include_proto!("athena.workflow.v1");
    }
}

pub mod execution {
    pub mod v1 {
        #![allow(clippy::large_enum_variant)]
        tonic::include_proto!("athena.execution.v1");
    }
}

pub mod run {
    pub mod v1 {
        #![allow(clippy::large_enum_variant)]
        tonic::include_proto!("athena.run.v1");
    }
}

pub mod session {
    pub mod v1 {
        #![allow(clippy::large_enum_variant)]
        tonic::include_proto!("athena.session.v1");
    }
}

pub mod notification {
    pub mod v1 {
        tonic::include_proto!("athena.notification.v1");
    }
}

pub mod runtime {
    pub mod block {
        pub mod v1 {
            #![allow(clippy::large_enum_variant)]
            tonic::include_proto!("athena.runtime.block.v1");
        }
    }

    pub mod endpoint {
        pub mod v1 {
            #![allow(clippy::large_enum_variant)]
            tonic::include_proto!("athena.runtime.endpoint.v1");
        }
    }

    pub mod scanner {
        pub mod v1 {
            #![allow(clippy::large_enum_variant)]
            tonic::include_proto!("athena.runtime.scanner.v1");
        }
    }

    pub mod worker {
        pub mod v1 {
            // Generated oneof envelopes intentionally mix small and large task
            // specs; the layout is prost's, not ours.
            #![allow(clippy::large_enum_variant)]
            tonic::include_proto!("athena.runtime.worker.v1");
        }
    }
}

/// Encoded descriptors for reflection, breaking checks, and contract tests.
pub const FILE_DESCRIPTOR_SET: &[u8] = tonic::include_file_descriptor_set!("athena_descriptor");

fn descriptor<M: Name>() -> MessageDescriptor {
    static DESCRIPTORS: LazyLock<DescriptorPool> = LazyLock::new(|| {
        DescriptorPool::decode(FILE_DESCRIPTOR_SET)
            .expect("Cargo-generated Protobuf descriptors must decode")
    });
    DESCRIPTORS
        .get_message_by_name(&M::full_name())
        .expect("generated message must belong to the compiled descriptor pool")
}

impl runtime::endpoint::v1::attempt_event::Event {
    /// Delivery evidence belongs to the terminal event regardless of outcome.
    pub fn event_delivery_diagnostic(
        &self,
    ) -> Option<&runtime::block::v1::EventDeliveryDiagnostic> {
        use runtime::endpoint::v1::attempt_event::Event;
        match self {
            Event::ResourceCreated(_) | Event::KubernetesResourceCleaned(_) => None,
            Event::Completed(event) => event.event_delivery_diagnostic.as_ref(),
            Event::Failed(event) => event.event_delivery_diagnostic.as_ref(),
            Event::Killed(event) => event.event_delivery_diagnostic.as_ref(),
        }
    }
}

/// SHA-256 over the canonical protobuf encoding of an endpoint command's
/// selected typed payload. The oneof field tag is included as a domain
/// separator between payload variants.
///
/// Callers still reject a command without a selected payload; this helper is
/// deliberately deterministic for every generated `EndpointCommand` value.
pub fn endpoint_command_payload_digest(
    command: &runtime::endpoint::v1::EndpointCommand,
) -> [u8; 32] {
    let payload_only = runtime::endpoint::v1::EndpointCommand {
        command_id: String::new(),
        target_connection_generation: 0,
        deadline_unix_ms: 0,
        payload_digest: Vec::new(),
        payload: command.payload.clone(),
    };
    Sha256::digest(payload_only.encode_to_vec()).into()
}

pub const PACKAGES: &[&str] = &[
    "athena.common.v1",
    "athena.value.v1",
    "athena.discovery.v1",
    "athena.workflow.v1",
    "athena.execution.v1",
    "athena.run.v1",
    "athena.session.v1",
    "athena.runtime.block.v1",
    "athena.runtime.endpoint.v1",
    "athena.runtime.scanner.v1",
    "athena.runtime.worker.v1",
];
