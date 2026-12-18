//! Bounded delivery of execution values through output and worker-input descriptors.
use crate::ApplicationError;
use athena_proto::execution::v1 as execution_pb;
use athena_proto::execution::v1::{ExecutionOutputPage, NamedExecutionOutput};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use prost::Message;
use tonic::Status;
use uuid::Uuid;

pub(crate) const MAX_PAGE_SIZE: usize = 128;
// A Run page wraps this message in one length-delimited field: one tag byte
// and at most five length bytes. Standalone worker pages use the same bound.
const MAX_PAGE_BYTES: usize = athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES - 6;

pub(crate) fn page_size(requested: u32) -> Result<usize, Status> {
    match requested {
        0 => Ok(32),
        size if size as usize <= MAX_PAGE_SIZE => Ok(size as usize),
        _ => Err(Status::invalid_argument("output page_size exceeds 128")),
    }
}

fn token(scope: Uuid, offset: usize) -> String {
    URL_SAFE_NO_PAD.encode(format!("{scope}:{offset}"))
}

pub(crate) fn offset(token: Option<&str>, scope: Uuid) -> Result<usize, Status> {
    let Some(token) = token else {
        return Ok(0);
    };
    let bytes = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Status::invalid_argument("invalid output page token"))?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| Status::invalid_argument("invalid output page token"))?;
    let (identity, offset) = text
        .split_once(':')
        .ok_or_else(|| Status::invalid_argument("invalid output page token"))?;
    if identity != scope.to_string() {
        return Err(Status::invalid_argument(
            "output page token belongs to another result",
        ));
    }
    offset
        .parse()
        .map_err(|_| Status::invalid_argument("invalid output page offset"))
}

/// Reserve the exact continuation-envelope upper bound even for a lone output,
/// so publication and both delivery surfaces agree on descriptor admissibility.
pub(crate) fn validate_output(output: &NamedExecutionOutput) -> Result<(), String> {
    let page = ExecutionOutputPage {
        outputs: vec![output.clone()],
        next_page_token: Some(token(Uuid::nil(), usize::MAX)),
    };
    if page.encoded_len() > MAX_PAGE_BYTES {
        return Err(format!(
            "Output {:?} reference metadata exceeds the execution message limit",
            output.name
        ));
    }
    Ok(())
}

pub(crate) fn page(
    scope: Uuid,
    start: usize,
    outputs: impl IntoIterator<Item = NamedExecutionOutput>,
    more_after_batch: bool,
) -> Result<ExecutionOutputPage, Status> {
    let mut page = ExecutionOutputPage::default();
    let mut outputs = outputs.into_iter().peekable();
    while let Some(output) = outputs.next() {
        validate_output(&output).map_err(Status::resource_exhausted)?;
        page.outputs.push(output);
        let end = start + page.outputs.len();
        page.next_page_token =
            (outputs.peek().is_some() || more_after_batch).then(|| token(scope, end));
        if page.encoded_len() > MAX_PAGE_BYTES {
            page.outputs.pop();
            page.next_page_token = Some(token(scope, start + page.outputs.len()));
            break;
        }
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::{
        execution::v1::ExecutionOutput,
        value::v1::{value::Kind, Value},
    };

    fn output(name: &str, bytes: usize) -> NamedExecutionOutput {
        NamedExecutionOutput {
            name: name.into(),
            output: Some(ExecutionOutput {
                value: Some(Value {
                    kind: Some(Kind::StringValue("x".repeat(bytes))),
                }),
                ..Default::default()
            }),
        }
    }

    #[test]
    fn multiple_valid_outputs_form_bounded_complete_pages() {
        let scope = Uuid::new_v4();
        let outputs = (0..8)
            .map(|index| output(&index.to_string(), 800 * 1024))
            .collect::<Vec<_>>();
        let first = page(scope, 0, outputs.clone(), false).unwrap();
        assert!(first.encoded_len() + 6 <= athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES);
        assert!(first.outputs.len() < outputs.len());
        let start = offset(first.next_page_token.as_deref(), scope).unwrap();
        let last = page(scope, start, outputs.into_iter().skip(start), false).unwrap();
        assert!(last.next_page_token.is_none());
        assert_eq!(first.outputs.len() + last.outputs.len(), 8);
        assert!(last.encoded_len() + 6 <= athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES);
        assert!(offset(first.next_page_token.as_deref(), Uuid::new_v4()).is_err());
    }

    #[test]
    fn unpageable_descriptor_is_rejected_explicitly() {
        assert!(validate_output(&output(
            "huge",
            athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES
        ))
        .is_err());
    }
}

pub(crate) fn output_resolution_origin(value: &str) -> Result<i32, ApplicationError> {
    let origin = match value {
        "executed" => execution_pb::OutputResolutionOrigin::Executed,
        "cached" => execution_pb::OutputResolutionOrigin::Cached,
        "seeded" => execution_pb::OutputResolutionOrigin::Seeded,
        "run_projection" => execution_pb::OutputResolutionOrigin::RunProjection,
        other => {
            return Err(ApplicationError::known_internal(format!(
                "execution output has unsupported resolution origin {other:?}"
            )))
        }
    };
    Ok(origin as i32)
}

pub(crate) fn project_output(
    output: athena_core_control_service::store::ExecutionOutputProjectionRow,
) -> Result<NamedExecutionOutput, ApplicationError> {
    Ok(NamedExecutionOutput {
        name: output.output_name.clone(),
        output: Some(execution_pb::ExecutionOutput {
            execution_output_id: output.execution_output_id.to_string(),
            run_id: output.run_id.to_string(),
            execution_attempt_id: match output.owner {
                athena_core_control_service::store::ExecutionOutputOwner::Attempt(id) => {
                    Some(id.to_string())
                }
                athena_core_control_service::store::ExecutionOutputOwner::Run => None,
            },
            node_id: output.node_id,
            output_name: output.output_name,
            resolution_origin: output_resolution_origin(&output.resolution_origin)?,
            value: Some(crate::workflow_contract::encode_logical_value(
                &output.value,
            )),
            source_execution_output_id: output.source_execution_output_id.map(|id| id.to_string()),
        }),
    })
}

pub(crate) fn validate_input(
    name: &str,
    value: &athena_core_control::logical_value::LogicalValue,
) -> Result<(), String> {
    use athena_proto::runtime::block::v1 as worker_pb;
    // Input cursors are the decimal offset followed by a SHA-256 hex digest.
    let page = worker_pb::ReadTaskInputsResponse {
        descriptors: vec![worker_pb::TaskInputDescriptor {
            kind: worker_pb::TaskInputKind::Input.into(),
            name: name.into(),
            value: Some(crate::workflow_contract::encode_logical_value(value)),
        }],
        next_page_token: Some(format!("{}.{}", usize::MAX, "0".repeat(64))),
    };
    if page.encoded_len() > athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES {
        return Err(format!(
            "Input {name:?} reference metadata exceeds the execution message limit"
        ));
    }
    Ok(())
}

/// Validate the final canonical projection supplied by a publication transaction.
/// This runs after artifact annotations and durable upload identities are filled in.
pub(crate) fn validate_output_projection(
    output: &athena_core_control_service::store::ExecutionOutputProjectionRow,
) -> Result<(), String> {
    let descriptor = project_output(output.clone()).map_err(|error| error.failure.message)?;
    validate_output(&descriptor)
}

pub(crate) fn list_page(
    page: athena_core_control_service::store::ExecutionOutputListPage,
) -> Result<athena_proto::value::v1::ListPage, Status> {
    let result = athena_proto::value::v1::ListPage {
        start_index: page.start_index,
        item_count: u64::from(page.item_count),
        value: Some(crate::workflow_contract::encode_logical_value(
            &page.output.value,
        )),
        page_output_id: page.output.execution_output_id.to_string(),
    };
    if result.encoded_len() > athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES {
        return Err(Status::resource_exhausted(
            "list page exceeds the execution message limit",
        ));
    }
    Ok(result)
}
