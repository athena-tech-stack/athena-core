use std::collections::BTreeMap;

use prost::Message;
use prost_types::{DescriptorProto, FieldDescriptorProto, FileDescriptorSet};

fn session_messages(descriptor: &FileDescriptorSet) -> BTreeMap<&str, &DescriptorProto> {
    descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some("athena.session.v1"))
        .flat_map(|file| file.message_type.iter())
        .map(|message| {
            (
                message.name.as_deref().expect("message has a name"),
                message,
            )
        })
        .collect()
}

fn fields(message: &DescriptorProto) -> BTreeMap<&str, &FieldDescriptorProto> {
    message
        .field
        .iter()
        .map(|field| (field.name.as_deref().expect("field has a name"), field))
        .collect()
}

#[test]
fn session_package_exposes_only_the_locked_resource_services() {
    let descriptor =
        FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET).expect("decode descriptors");
    let services = descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some("athena.session.v1"))
        .flat_map(|file| file.service.iter())
        .map(|service| {
            (
                service.name.as_deref().expect("service has a name"),
                service
                    .method
                    .iter()
                    .map(|method| method.name.as_deref().expect("method has a name"))
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    assert_eq!(
        services,
        BTreeMap::from([
            (
                "InferenceService",
                vec!["RegisterConnection", "DisableConnection"]
            ),
            (
                "RepoService",
                vec![
                    "ListRepos",
                    "GetRepo",
                    "ListRepoBranches",
                    "CreateRepoBranch",
                    "RetireRepoBranch"
                ],
            ),
            (
                "SessionService",
                vec![
                    "CreateSession",
                    "GetSession",
                    "ListSessions",
                    "ArchiveSession",
                    "GetOriginSession",
                    "AddSessionRepos",
                    "RemoveSessionRepo",
                    "SetSessionAuthoringPool",
                    "PrepareSession",
                    "PrepareSessionRepo",
                    "ReconcileSessionRepo",
                    "PublishSessionRepo",
                ],
            ),
            (
                "AgentService",
                vec![
                    "GetAgentContext",
                    "CreateAgent",
                    "GetAgent",
                    "ListAgents",
                    "SetAgentModel",
                    "SetAgentApprovalMode",
                    "SetAgentRole",
                    "SetAgentMemoryNamespaces",
                    "SendMessage",
                    "StopAgent",
                    "CloseAgent",
                    "ResumeAgent",
                    "WaitForTurn",
                    "RespondToAgentRequest",
                    "ListAgentItems",
                    "WatchAgent",
                ],
            ),
        ])
    );
}

#[test]
fn session_wire_has_action_scope_presence_and_idempotent_mutations() {
    let descriptor =
        FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET).expect("decode descriptors");
    let messages = session_messages(&descriptor);

    for message_name in [
        "RegisterConnectionRequest",
        "DisableConnectionRequest",
        "GetRepoRequest",
        "CreateSessionRequest",
        "RetireRepoBranchRequest",
    ] {
        let lab_id = fields(messages[message_name])["lab_id"];
        assert_eq!(
            lab_id.proto3_optional,
            Some(true),
            "{message_name}.lab_id must distinguish omission from an empty value"
        );
    }

    for message_name in [
        "RegisterConnectionRequest",
        "RetireRepoBranchRequest",
        "CreateSessionRequest",
        "AddSessionReposRequest",
        "CreateAgentRequest",
        "SetAgentModelRequest",
        "SetAgentApprovalModeRequest",
        "SetAgentRoleRequest",
        "SetAgentMemoryNamespacesRequest",
        "SendMessageRequest",
        "StopAgentRequest",
        "CloseAgentRequest",
        "ResumeAgentRequest",
        "RespondToAgentRequestRequest",
    ] {
        assert!(
            fields(messages[message_name]).contains_key("idempotency_key"),
            "{message_name} must carry durable command identity"
        );
    }

    let set_model = fields(messages["SetAgentModelRequest"]);
    assert_eq!(
        set_model["model_route_id"].r#type,
        Some(prost_types::field_descriptor_proto::Type::String as i32)
    );

    let list_items = fields(messages["ListAgentItemsRequest"]);
    assert_eq!(list_items["turn_id"].proto3_optional, Some(true));
    assert_eq!(
        list_items["page"].type_name.as_deref(),
        Some(".athena.common.v1.PageRequest")
    );

    assert_eq!(
        fields(messages["StopAgentRequest"])["reason"].proto3_optional,
        Some(true)
    );
    assert_eq!(
        fields(messages["Agent"])["closed_at"].proto3_optional,
        Some(true)
    );
}

#[test]
fn session_repo_is_attachment_identity_without_placement_leaks() {
    let descriptor =
        FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET).expect("decode descriptors");
    let messages = session_messages(&descriptor);
    let authoring = fields(messages["SessionRepoAuthoringProjection"]);
    assert_eq!(
        authoring["preparation_failure"].type_name.as_deref(),
        Some(".athena.common.v1.Failure"),
    );
    let session_repo_fields = fields(messages["SessionRepo"])
        .into_keys()
        .collect::<Vec<_>>();

    assert_eq!(
        session_repo_fields,
        vec![
            "authoring",
            "branch_name",
            "id",
            "position",
            "repo",
            "seed_branch_name",
            "selection_version",
        ]
    );

    for file in descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some("athena.session.v1"))
    {
        for message in &file.message_type {
            for field in &message.field {
                for forbidden in [".google.protobuf.Any", ".google.protobuf.Struct"] {
                    assert_ne!(
                        field.type_name.as_deref(),
                        Some(forbidden),
                        "session contract must not add an ungoverned {forbidden} escape hatch"
                    );
                }
            }
        }
    }
}

#[test]
fn agent_items_are_a_closed_typed_projection() {
    let descriptor =
        FileDescriptorSet::decode(athena_proto::FILE_DESCRIPTOR_SET).expect("decode descriptors");
    let messages = session_messages(&descriptor);
    let agent_item = messages["AgentItem"];
    let content = agent_item
        .oneof_decl
        .iter()
        .position(|oneof| oneof.name.as_deref() == Some("content"))
        .expect("AgentItem has a content oneof") as i32;
    let content_fields = agent_item
        .field
        .iter()
        .filter(|field| field.oneof_index == Some(content))
        .map(|field| field.name.as_deref().expect("field has a name"))
        .collect::<Vec<_>>();

    assert_eq!(
        content_fields,
        vec![
            "user_message",
            "assistant_message",
            "tool_call",
            "tool_result",
            "approval",
            "input",
            "system_message",
            "interrupt",
        ]
    );
    assert_eq!(
        fields(messages["AgentUserMessage"])["attachments"]
            .type_name
            .as_deref(),
        Some(".athena.session.v1.MessageAttachment")
    );
    assert_eq!(
        fields(messages["AgentUserMessage"])["attachments"].number,
        Some(5)
    );
    assert_eq!(
        fields(messages["SendMessageRequest"])["attachments"]
            .type_name
            .as_deref(),
        Some(".athena.session.v1.MessageAttachmentInput")
    );
    assert_eq!(
        fields(messages["AgentUserMessage"])["idempotency_key"].number,
        Some(4)
    );
    assert_eq!(
        fields(messages["AgentToolCall"])["input"]
            .type_name
            .as_deref(),
        Some(".athena.value.v1.Value")
    );
    assert_eq!(
        fields(messages["AgentToolResult"])["output"]
            .type_name
            .as_deref(),
        Some(".athena.value.v1.Value")
    );
    assert_eq!(
        fields(messages["AgentToolResult"])["status"].number,
        Some(7)
    );
}
