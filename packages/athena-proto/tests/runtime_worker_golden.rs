use athena_proto::runtime::worker::v1::{
    Hello, InferenceAdapter, RuntimeWorkerProtocolRevision, SelectedTool, TurnContextInputs,
};
use prost::Message;

const HELLO_WIRE_HEX: &str =
    include_str!("../../../testing/contracts/proto/runtime_worker_hello.hex");

fn worker_file_descriptor() -> prost_types::FileDescriptorProto {
    let descriptors = prost_types::FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET)
        .expect("canonical descriptor set");
    descriptors
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some("athena.runtime.worker.v1"))
        .expect("runtime worker file descriptor")
}

fn worker_message_descriptor(name: &str) -> prost_types::DescriptorProto {
    worker_file_descriptor()
        .message_type
        .into_iter()
        .find(|message| message.name.as_deref() == Some(name))
        .unwrap_or_else(|| panic!("missing runtime worker message {name}"))
}

#[test]
fn runtime_worker_hello_matches_the_cross_language_wire_fixture() {
    let message = Hello {
        worker_id: "worker-1".to_owned(),
        version: "0.1.0".to_owned(),
        adapters: vec![
            InferenceAdapter::AnthropicMessages.into(),
            InferenceAdapter::OpenaiResponses.into(),
            InferenceAdapter::OpenaiChatCompletions.into(),
        ],
        tool_catalog_hash: "sha256:abc".to_owned(),
        protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext.into(),
    };

    let encoded = message
        .encode_to_vec()
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    assert_eq!(encoded, HELLO_WIRE_HEX.trim());
}

#[test]
fn runtime_worker_control_contract_has_one_current_shape() {
    let request = worker_message_descriptor("WorkerSessionRequest");
    assert_eq!(
        request
            .field
            .into_iter()
            .map(|field| (
                field.name.expect("field name"),
                field.number.expect("field number")
            ))
            .collect::<Vec<_>>(),
        vec![
            ("hello".to_owned(), 1),
            ("heartbeat".to_owned(), 2),
            ("task_event".to_owned(), 4),
            ("task_completed".to_owned(), 5),
            ("task_failed".to_owned(), 6),
            ("task_cancelled".to_owned(), 7),
            ("going_away".to_owned(), 8),
        ],
    );
    assert_eq!(request.reserved_name, vec!["task_accepted"]);

    let heartbeat = worker_message_descriptor("Heartbeat");
    assert_eq!(
        heartbeat
            .field
            .into_iter()
            .map(|field| (
                field.name.expect("field name"),
                field.number.expect("field number")
            ))
            .collect::<Vec<_>>(),
        vec![("drain_state".to_owned(), 3)],
    );
    assert_eq!(
        heartbeat.reserved_name,
        vec!["active_task_ids", "inflight_llm_calls"]
    );

    assert!(!worker_file_descriptor()
        .message_type
        .iter()
        .any(|message| message.name.as_deref() == Some("TaskAccepted")));
}

#[test]
fn selected_tools_match_the_python_assignment_wire_fixture() {
    let message = TurnContextInputs {
        context_generation: 42,
        selected_tools: vec![
            SelectedTool {
                tool_id: "athena:exec_command".into(),
                revision: "sha256:abc".into(),
            },
            SelectedTool {
                tool_id: "athena:run_control".into(),
                revision: "sha256:def".into(),
            },
        ],
        ..Default::default()
    };
    let encoded = message
        .encode_to_vec()
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        encoded,
        include_str!("../../../testing/contracts/proto/runtime_worker_selection.hex").trim()
    );
    let result = worker_message_descriptor("CompactionResult");
    assert!(result
        .reserved_name
        .iter()
        .any(|name| name == "active_tools"));
    assert!(!result
        .field
        .iter()
        .any(|field| field.name.as_deref() == Some("active_tools")));
}
