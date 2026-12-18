use athena_proto::runtime::block::v1::{BlockWorkerProtocolRevision, OpenWorkerRequest};
use athena_proto::runtime::endpoint::v1::{EndpointRole, Hello};
use athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION;
use prost::Message;

const BLOCK_WORKER_HELLO_WIRE_HEX: &str =
    include_str!("../../../testing/contracts/proto/block_worker_hello.hex");
const ENDPOINT_HELLO_WIRE_HEX: &str =
    include_str!("../../../testing/contracts/proto/endpoint_hello.hex");

fn wire_hex(message: impl Message) -> String {
    message
        .encode_to_vec()
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn endpoint_message_descriptor(name: &str) -> prost_types::DescriptorProto {
    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    descriptors
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some("athena.runtime.endpoint.v1"))
        .and_then(|file| {
            file.message_type
                .into_iter()
                .find(|message| message.name.as_deref() == Some(name))
        })
        .unwrap_or_else(|| panic!("missing endpoint message {name}"))
}

fn endpoint_enum_descriptor(name: &str) -> prost_types::EnumDescriptorProto {
    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    descriptors
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some("athena.runtime.endpoint.v1"))
        .and_then(|file| {
            file.enum_type
                .into_iter()
                .find(|enumeration| enumeration.name.as_deref() == Some(name))
        })
        .unwrap_or_else(|| panic!("missing endpoint enum {name}"))
}

fn block_worker_file_descriptor() -> prost_types::FileDescriptorProto {
    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    descriptors
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some("athena.runtime.block.v1"))
        .expect("Block worker file descriptor")
}

fn block_worker_message_descriptor(name: &str) -> prost_types::DescriptorProto {
    block_worker_file_descriptor()
        .message_type
        .into_iter()
        .find(|message| message.name.as_deref() == Some(name))
        .unwrap_or_else(|| panic!("missing Block worker message {name}"))
}

fn block_worker_enum_descriptor(name: &str) -> prost_types::EnumDescriptorProto {
    block_worker_file_descriptor()
        .enum_type
        .into_iter()
        .find(|enumeration| enumeration.name.as_deref() == Some(name))
        .unwrap_or_else(|| panic!("missing Block worker enum {name}"))
}

fn descriptor_fields(name: &str) -> Vec<(String, i32)> {
    endpoint_message_descriptor(name)
        .field
        .into_iter()
        .map(|field| {
            (
                field.name.expect("field name"),
                field.number.expect("field number"),
            )
        })
        .collect()
}

#[test]
fn block_worker_hello_matches_the_python_wire_fixture() {
    let message = OpenWorkerRequest {
        worker_id: "worker-1".to_owned(),
        worker_version: "0.1.0".to_owned(),
        protocol_revision: BlockWorkerProtocolRevision::ExactV18.into(),
        process_id: 42,
    };

    assert_eq!(wire_hex(message), BLOCK_WORKER_HELLO_WIRE_HEX.trim(),);
}

#[test]
fn block_worker_v18_has_one_current_control_shape() {
    let revision = block_worker_enum_descriptor("BlockWorkerProtocolRevision");
    assert_eq!(
        revision
            .value
            .into_iter()
            .map(|value| (
                value.name.expect("enum value name"),
                value.number.expect("enum value")
            ))
            .collect::<Vec<_>>(),
        vec![
            ("BLOCK_WORKER_PROTOCOL_REVISION_UNSPECIFIED".to_owned(), 0),
            ("BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18".to_owned(), 18),
        ],
    );
    assert_eq!(
        revision
            .reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![
            (Some(1), Some(1)),
            (Some(2), Some(2)),
            (Some(3), Some(3)),
            (Some(4), Some(4)),
            (Some(5), Some(5)),
            (Some(6), Some(6)),
            (Some(7), Some(7)),
            (Some(8), Some(8)),
            (Some(9), Some(9)),
            (Some(10), Some(10)),
            (Some(11), Some(11)),
            (Some(12), Some(12)),
            (Some(13), Some(13)),
            (Some(14), Some(14)),
            (Some(15), Some(15)),
            (Some(16), Some(16)),
            (Some(17), Some(17)),
        ],
    );
    assert_eq!(
        revision.reserved_name,
        vec![
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V1".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V2".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V3".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V4".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V5".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V6".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V7".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V8".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V9".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V10".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V11".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V12".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V13".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V14".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V15".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V16".to_owned(),
            "BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V17".to_owned(),
        ],
    );

    let response = block_worker_message_descriptor("OpenWorkerResponse");
    assert_eq!(
        response
            .field
            .into_iter()
            .map(|field| (
                field.name.expect("field name"),
                field.number.expect("field number")
            ))
            .collect::<Vec<_>>(),
        vec![
            ("worker_session_id".to_owned(), 1),
            ("protocol_revision".to_owned(), 2),
            ("max_input_descriptors_per_page".to_owned(), 4),
            ("max_event_bytes".to_owned(), 5),
            ("heartbeat_interval_ms".to_owned(), 6),
        ],
    );
    assert_eq!(
        response
            .reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![(Some(3), Some(4))],
    );
    assert_eq!(response.reserved_name, vec!["lease_ttl_seconds"]);

    let methods = block_worker_file_descriptor()
        .service
        .into_iter()
        .find(|service| service.name.as_deref() == Some("BlockWorkerService"))
        .expect("Block worker service descriptor")
        .method;
    assert!(!methods
        .iter()
        .any(|method| method.name.as_deref() == Some("RenewWorkerLease")));
    let assignment = methods
        .iter()
        .find(|method| method.name.as_deref() == Some("AssignmentControl"))
        .expect("assignment control method");
    assert_eq!(
        assignment.input_type.as_deref(),
        Some(".athena.runtime.block.v1.AssignmentControlRequest")
    );
    assert!(assignment.client_streaming.unwrap_or(false));
    assert!(assignment.server_streaming.unwrap_or(false));
    let assignment_request = block_worker_message_descriptor("AssignmentControlRequest");
    assert_eq!(
        assignment_request
            .field
            .into_iter()
            .map(|field| (
                field.name.expect("field name"),
                field.number.expect("field number")
            ))
            .collect::<Vec<_>>(),
        vec![("fence".to_owned(), 1)],
    );
    assert_eq!(
        assignment_request.reserved_name,
        vec!["task_accepted", "going_away"]
    );
    for removed in [
        "OpenAssignmentControl",
        "BlockTaskAccepted",
        "WorkerGoingAway",
    ] {
        assert!(!block_worker_file_descriptor()
            .message_type
            .iter()
            .any(|message| message.name.as_deref() == Some(removed)));
    }
}

#[test]
fn endpoint_hello_has_a_stable_canonical_wire_shape() {
    let message = Hello {
        compute_endpoint_id: "00000000-0000-0000-0000-000000000001".to_owned(),
        machine_id: "machine-1".to_owned(),
        connection_generation: 7,
        role: EndpointRole::Sync.into(),
        endpoint_version: "0.1.0".to_owned(),
        protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
        repositories: Vec::new(),
        authoring_contexts: Vec::new(),
        backend: None,
    };

    let encoded = wire_hex(message);
    if std::env::var("ATHENA_UPDATE_PROTO_GOLDENS").as_deref() == Ok("1") {
        std::fs::write(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../testing/contracts/proto/endpoint_hello.hex"),
            format!("{encoded}\n"),
        )
        .expect("update endpoint wire fixture");
    } else {
        assert_eq!(encoded, ENDPOINT_HELLO_WIRE_HEX.trim());
    }
    assert_eq!(
        descriptor_fields("Hello"),
        vec![
            ("compute_endpoint_id".to_owned(), 1),
            ("machine_id".to_owned(), 2),
            ("connection_generation".to_owned(), 3),
            ("role".to_owned(), 4),
            ("endpoint_version".to_owned(), 5),
            ("protocol_revision".to_owned(), 6),
            ("repositories".to_owned(), 8),
            ("authoring_contexts".to_owned(), 11),
            ("backend".to_owned(), 12),
        ],
    );
    let hello = endpoint_message_descriptor("Hello");
    assert_eq!(
        hello
            .reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![
            (Some(7), Some(8)),
            (Some(9), Some(10)),
            (Some(10), Some(11))
        ],
    );
    assert_eq!(
        hello.reserved_name,
        vec!["backends", "max_inflight_commands", "max_inflight_attempts"]
    );
}

#[test]
fn endpoint_protocol_revision_is_an_exact_v34_protocol_fence() {
    assert_eq!(CURRENT_ENDPOINT_PROTOCOL_REVISION as i32, 34);
    let revision = endpoint_enum_descriptor("EndpointProtocolRevision");
    let values = revision
        .value
        .into_iter()
        .map(|value| {
            (
                value.name.expect("enum value name"),
                value.number.expect("enum value number"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        vec![
            ("ENDPOINT_PROTOCOL_REVISION_UNSPECIFIED".to_owned(), 0),
            ("ENDPOINT_PROTOCOL_REVISION_EXACT_V34".to_owned(), 34),
        ]
    );
    assert_eq!(
        revision
            .reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![
            (Some(1), Some(1)),
            (Some(2), Some(2)),
            (Some(3), Some(3)),
            (Some(4), Some(4)),
            (Some(5), Some(5)),
            (Some(6), Some(6)),
            (Some(7), Some(7)),
            (Some(8), Some(8)),
            (Some(9), Some(9)),
            (Some(10), Some(10)),
            (Some(11), Some(11)),
            (Some(12), Some(12)),
            (Some(13), Some(13)),
            (Some(14), Some(14)),
            (Some(15), Some(15)),
            (Some(16), Some(16)),
            (Some(17), Some(17)),
            (Some(18), Some(18)),
            (Some(19), Some(19)),
            (Some(20), Some(20)),
            (Some(21), Some(21)),
            (Some(22), Some(22)),
            (Some(23), Some(23)),
            (Some(24), Some(24)),
            (Some(25), Some(25)),
            (Some(26), Some(26)),
            (Some(27), Some(27)),
            (Some(28), Some(28)),
            (Some(29), Some(29)),
            (Some(30), Some(30)),
            (Some(31), Some(31)),
            (Some(32), Some(32)),
            (Some(33), Some(33)),
        ],
    );
    assert_eq!(
        revision.reserved_name,
        vec![
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V1".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V2".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V3".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V4".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V5".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V6".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V7".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V8".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V9".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V10".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V11".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V12".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V13".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V14".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V15".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V16".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V17".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V18".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V19".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V20".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V21".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V22".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V23".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V24".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V25".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V26".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V27".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V28".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V29".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V30".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V31".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V32".to_owned(),
            "ENDPOINT_PROTOCOL_REVISION_EXACT_V33".to_owned(),
        ],
    );
}

#[test]
fn resource_creation_cannot_be_confused_with_retired_execution_start() {
    let event = endpoint_message_descriptor("AttemptEvent");
    assert!(event.reserved_name.contains(&"started".to_owned()));
    assert!(event
        .reserved_range
        .iter()
        .any(|range| range.start == Some(4) && range.end == Some(5)));
    // Field 4 used to be the empty AttemptStarted message. It must remain
    // unknown, never acquire the meaning of a physical resource report.
    let retired =
        athena_proto::runtime::endpoint::v1::AttemptEvent::decode(&[0x22, 0x00][..]).unwrap();
    assert!(retired.event.is_none());
}

#[test]
fn exact_publication_has_one_command_shape() {
    let discover = endpoint_message_descriptor("DiscoverWorkspaceCommand");
    assert_eq!(
        discover
            .reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![(Some(3), Some(4))],
    );
    assert_eq!(discover.reserved_name, vec!["exact_commit_tree"]);
    assert_eq!(
        descriptor_fields("DiscoverWorkspaceCommand"),
        vec![
            ("materialization".to_owned(), 1),
            ("scan_paths".to_owned(), 2),
        ],
    );
    assert_eq!(
        descriptor_fields("PrepareExactPublicationCommand"),
        vec![
            ("materialization".to_owned(), 1),
            ("lab_id".to_owned(), 2),
            ("repo_url".to_owned(), 3),
            ("commit_sha".to_owned(), 4),
            ("upload_code_bundle".to_owned(), 5),
            ("workspace_id".to_owned(), 6),
        ],
    );
    assert_eq!(
        descriptor_fields("GitPushCommand"),
        vec![
            ("materialization".to_owned(), 1),
            ("remote_name".to_owned(), 2),
            ("branch_name".to_owned(), 3),
            ("commit_sha".to_owned(), 5),
        ],
    );
    let push = endpoint_message_descriptor("GitPushCommand");
    assert_eq!(push.reserved_name, vec!["expected_remote_head_sha"]);
    assert_eq!(
        push.reserved_range
            .iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![(Some(4), Some(5))],
    );
    assert!(descriptor_fields("EndpointCommand")
        .contains(&("prepare_exact_publication".to_owned(), 33)));
}

#[test]
fn endpoint_session_contract_has_one_current_control_shape() {
    let request = endpoint_message_descriptor("EndpointSessionRequest");
    assert_eq!(request.reserved_name, vec!["going_away"]);
    assert_eq!(
        request
            .field
            .into_iter()
            .map(|field| field.name.expect("field name"))
            .collect::<Vec<_>>(),
        vec![
            "hello",
            "reconcile_snapshot",
            "reconcile_applied",
            "heartbeat",
            "command_accepted",
            "command_result",
            "attempt_event",
            "work_claim",
            "supervisor_release",
        ],
    );

    let reconcile = endpoint_message_descriptor("ReconcileSnapshot");
    assert_eq!(reconcile.reserved_name, vec!["authoring_contexts"]);
    let heartbeat = endpoint_message_descriptor("EndpointHeartbeat");
    assert_eq!(heartbeat.reserved_name, vec!["active_attempts"]);

    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    let endpoint_file = descriptors
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some("athena.runtime.endpoint.v1"))
        .expect("endpoint file descriptor");
    assert!(!endpoint_file
        .message_type
        .iter()
        .any(|message| message.name.as_deref() == Some("EndpointGoingAway")));
}

#[test]
fn endpoint_web_tool_protocol_is_retired() {
    let command = endpoint_message_descriptor("EndpointCommand");
    assert!(command
        .reserved_name
        .contains(&"execute_web_tool".to_owned()));
    assert!(command
        .reserved_range
        .iter()
        .any(|range| range.start == Some(27) && range.end == Some(28)));

    let result = endpoint_message_descriptor("CommandResult");
    assert!(result.reserved_name.contains(&"web_tool".to_owned()));
    assert!(result
        .reserved_range
        .iter()
        .any(|range| range.start == Some(25) && range.end == Some(26)));

    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    let endpoint_file = descriptors
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some("athena.runtime.endpoint.v1"))
        .expect("endpoint file descriptor");
    assert!(!endpoint_file.message_type.iter().any(|message| {
        matches!(
            message.name.as_deref(),
            Some("ExecuteWebToolCommand" | "WebToolResult")
        )
    }));
}

#[test]
fn endpoint_ack_has_no_package_version_admission_field() {
    assert_eq!(
        descriptor_fields("HelloAck"),
        vec![
            ("transport_session_id".to_owned(), 1),
            ("protocol_revision".to_owned(), 2),
            ("lease_ttl_seconds".to_owned(), 4),
            ("heartbeat_interval_seconds".to_owned(), 5),
            ("credential_expires_unix_ms".to_owned(), 6),
        ]
    );
    let ack = endpoint_message_descriptor("HelloAck");
    assert_eq!(
        ack.reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![(Some(3), Some(4))],
    );
    assert_eq!(ack.reserved_name, vec!["required_endpoint_version"]);
}

#[test]
fn process_launch_carries_only_the_execution_argv() {
    assert_eq!(
        descriptor_fields("ProcessLaunch"),
        vec![("executable_prefix".to_owned(), 2)]
    );
    let launch = endpoint_message_descriptor("ProcessLaunch");
    assert_eq!(
        launch
            .reserved_range
            .into_iter()
            .map(|range| (range.start, range.end))
            .collect::<Vec<_>>(),
        vec![(Some(1), Some(2))]
    );
    assert_eq!(launch.reserved_name, vec!["materialization"]);
}

#[test]
fn kubernetes_launch_separates_worker_and_platform_images() {
    assert_eq!(
        descriptor_fields("ContainerLaunch"),
        vec![
            ("image".to_owned(), 1),
            ("image_digest".to_owned(), 2),
            ("executable_prefix".to_owned(), 3),
        ]
    );
    assert_eq!(
        descriptor_fields("KubernetesLaunch"),
        vec![
            ("worker".to_owned(), 1),
            ("materializer_image".to_owned(), 2)
        ]
    );

    let attempt_launch = endpoint_message_descriptor("AttemptLaunch");
    let docker = attempt_launch
        .field
        .iter()
        .find(|field| field.name.as_deref() == Some("docker"))
        .expect("Docker launch field");
    let kubernetes = attempt_launch
        .field
        .iter()
        .find(|field| field.name.as_deref() == Some("kubernetes"))
        .expect("Kubernetes launch field");
    assert_eq!(
        docker.type_name.as_deref(),
        Some(".athena.runtime.endpoint.v1.ContainerLaunch")
    );
    assert_eq!(
        kubernetes.type_name.as_deref(),
        Some(".athena.runtime.endpoint.v1.KubernetesLaunch")
    );
}

#[test]
fn materialization_status_carries_the_exact_physical_path_for_safe_adoption() {
    assert_eq!(
        descriptor_fields("GetMaterializationStatusCommand"),
        vec![
            ("materialization".to_owned(), 1),
            ("expected_path".to_owned(), 2),
        ]
    );
}

#[test]
fn reconciliation_requires_server_activation_before_local_replay() {
    assert_eq!(
        descriptor_fields("ReconcileActivated"),
        vec![("fence".to_owned(), 1), ("reconciliation_id".to_owned(), 2),]
    );
    assert!(
        descriptor_fields("EndpointSessionResponse")
            .contains(&("reconcile_activated".to_owned(), 9)),
        "the activation ACK must remain a distinct typed handshake frame",
    );
}

#[test]
fn runtime_contracts_expose_only_the_intended_services() {
    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    let services = descriptors
        .file
        .iter()
        .flat_map(|file| {
            let package = file.package.as_deref().unwrap_or_default();
            file.service.iter().filter_map(move |service| {
                service
                    .name
                    .as_deref()
                    .map(|name| format!("{package}.{name}"))
            })
        })
        .collect::<Vec<_>>();

    assert!(services.contains(&"athena.runtime.endpoint.v1.EndpointGatewayService".to_owned()));
    assert!(services.contains(&"athena.runtime.block.v1.BlockWorkerService".to_owned()));

    let descriptor_debug = format!("{descriptors:?}");
    assert!(
        !descriptor_debug.contains("google.protobuf.Struct"),
        "runtime contracts must not use protobuf Struct as a generic payload",
    );
}

#[test]
fn every_terminal_outcome_round_trips_its_delivery_diagnostic() {
    use athena_proto::runtime::block::v1::EventDeliveryDiagnostic;
    use athena_proto::runtime::endpoint::v1::{
        attempt_event::Event, AttemptCompleted, AttemptEvent, AttemptFailed, AttemptKilled,
    };
    let diagnostic = EventDeliveryDiagnostic {
        unconfirmed_count: 2,
        first_event_id: "first".into(),
        last_event_id: "last".into(),
        last_error: "UNAVAILABLE".into(),
    };
    for diagnostic in [None, Some(diagnostic)] {
        for event in [
            Event::Completed(AttemptCompleted {
                completion: Some(Default::default()),
                event_delivery_diagnostic: diagnostic.clone(),
            }),
            Event::Failed(AttemptFailed {
                event_delivery_diagnostic: diagnostic.clone(),
                ..Default::default()
            }),
            Event::Killed(AttemptKilled {
                event_delivery_diagnostic: diagnostic.clone(),
                ..Default::default()
            }),
        ] {
            let original = AttemptEvent {
                event: Some(event),
                ..Default::default()
            };
            let decoded = AttemptEvent::decode(original.encode_to_vec().as_slice()).unwrap();
            assert_eq!(decoded, original);
            assert_eq!(
                decoded.event.as_ref().unwrap().event_delivery_diagnostic(),
                diagnostic.as_ref()
            );
        }
    }
}

#[test]
fn inspector_assets_have_no_endpoint_command_or_result_arm() {
    let command = endpoint_message_descriptor("EndpointCommand");
    assert!(command
        .reserved_name
        .iter()
        .any(|name| name == "fetch_inspector"));
    assert!(command
        .field
        .iter()
        .all(|field| field.name.as_deref() != Some("fetch_inspector")));
    let result = endpoint_message_descriptor("CommandResult");
    for retired in ["inspector_fetch", "inspector_error"] {
        assert!(result.reserved_name.iter().any(|name| name == retired));
        assert!(result
            .field
            .iter()
            .all(|field| field.name.as_deref() != Some(retired)));
    }
}
