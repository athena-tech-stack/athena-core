use super::*;
use athena_core_control::runtime_input::RuntimeInput;
use athena_core_control_service::store::{
    ExecutionOutputOwner, ExecutionOutputProjectionRow, ExecutionOutputTarget,
};

fn valid(_: &ExecutionOutputProjectionRow) -> Result<(), String> {
    Ok(())
}

pub(super) async fn verify_list_page_authority(
    store: &PgCoreControlStore,
    observer: &AttemptProjectionRow,
    lease: &ActionLease,
    fence: &block_pb::WorkerFence,
    blob: &ExecutionOutputProjectionRow,
    client: &mut pb::run_service_client::RunServiceClient<tonic::transport::Channel>,
    worker: &mut block_pb::block_worker_service_client::BlockWorkerServiceClient<
        tonic::transport::Channel,
    >,
) {
    let target = ExecutionOutputTarget {
        owner: ExecutionOutputOwner::Attempt(observer.execution_attempt_id),
        lab_id: blob.lab_id,
        run_id: observer.run_id,
        node_id: observer.node_id.clone(),
        output_name: "paged-authority".into(),
        resolution_origin: "executed".into(),
        effective_cache_key: None,
        code_sha: None,
    };
    let root = store
        .begin_output_list(valid, &Uuid::new_v4().to_string(), target, 1)
        .await
        .unwrap()
        .output;
    let publication = store
        .prepare_execution_output_publication(
            &RuntimeInput::List(vec![RuntimeInput::ExistingExecutionOutput(
                blob.execution_output_id,
            )]),
            blob.lab_id,
        )
        .await
        .unwrap();
    let page = store
        .append_output_list_page(valid, root.execution_output_id, 0, 1, &publication)
        .await
        .unwrap();
    let alias = store
        .clone_execution_output(
            &Uuid::new_v4().to_string(),
            root.execution_output_id,
            ExecutionOutputTarget {
                owner: ExecutionOutputOwner::Run,
                lab_id: blob.lab_id,
                run_id: blob.run_id,
                node_id: "__workflow__".into(),
                output_name: "paged-authority".into(),
                resolution_origin: "executed".into(),
                effective_cache_key: None,
                code_sha: None,
            },
        )
        .await
        .unwrap()
        .output;
    let root_id = root.execution_output_id.to_string();
    let page_id = page.output.execution_output_id.to_string();
    let athena_core_control::logical_value::LogicalValue::BlobRef(blob_value) = &blob.value else {
        panic!("managed blob fixture");
    };
    let request = pb::ReadOutputListPageRequest {
        execution_output_id: alias.execution_output_id.to_string(),
        value_path: vec![root_id.clone()],
        item_index: 0,
    };
    let read = client
        .read_output_list_page(action_request(request.clone(), lease))
        .await
        .expect("Run output grants one bounded page through its retained root")
        .into_inner();
    assert_eq!((read.start_index, read.item_count), (0, 1));
    assert_eq!(read.page_output_id, page_id);
    let download = pb::AcquireOutputDownloadRequest {
        execution_output_id: alias.execution_output_id.to_string(),
        value_path: vec![root_id.clone(), page_id.clone()],
        blob_id: blob_value.blob_id.clone(),
    };
    assert!(client
        .acquire_output_download(action_request(download.clone(), lease))
        .await
        .unwrap()
        .into_inner()
        .url
        .contains("X-Amz-Signature="));
    for path in [
        vec![page_id.clone()],
        vec![root_id.clone(), blob.execution_output_id.to_string()],
    ] {
        assert_eq!(
            client
                .acquire_output_download(action_request(
                    pb::AcquireOutputDownloadRequest {
                        value_path: path,
                        ..download.clone()
                    },
                    lease,
                ))
                .await
                .expect_err("output identity cannot skip an ownership edge")
                .code(),
            Code::PermissionDenied
        );
    }
    assert_eq!(
        client
            .read_output_list_page(action_request(
                pb::ReadOutputListPageRequest {
                    execution_output_id: root_id.clone(),
                    value_path: vec![],
                    ..request.clone()
                },
                lease,
            ))
            .await
            .expect_err("an internal attempt output is not a public Run-output anchor")
            .code(),
        Code::NotFound
    );
    assert_eq!(
        client
            .read_output_list_page(action_request(
                pb::ReadOutputListPageRequest {
                    item_index: 1,
                    ..request
                },
                lease,
            ))
            .await
            .expect_err("the final page does not authorize an extra item")
            .code(),
        Code::InvalidArgument
    );

    let input_request = block_pb::ReadInputListPageRequest {
        fence: Some(fence.clone()),
        task_id: observer.execution_attempt_id.to_string(),
        value_path: vec![root_id.clone()],
        item_index: 0,
    };
    assert_eq!(
        worker
            .read_input_list_page(block_worker_request(input_request.clone(), lease))
            .await
            .expect_err("a known same-team output is not automatically a task input")
            .code(),
        Code::PermissionDenied
    );
    // Supply the existing admitted input representation; no new page grants exist.
    let original = store
        .get_attempt(observer.execution_attempt_id)
        .await
        .unwrap()
        .node_inputs;
    let inputs = serde_json::to_value(BTreeMap::from([(
        "collection",
        RuntimeInput::ExistingExecutionOutput(root.execution_output_id),
    )]))
    .unwrap();
    sqlx::query!(
        "UPDATE execution_attempts SET node_inputs = $2 WHERE id = $1",
        observer.execution_attempt_id,
        inputs
    )
    .execute(store.pool())
    .await
    .unwrap();
    assert_eq!(
        worker
            .read_input_list_page(block_worker_request(input_request.clone(), lease))
            .await
            .expect("assigned root grants its page")
            .into_inner(),
        read
    );
    let input_download = block_pb::AcquireInputDownloadRequest {
        fence: Some(fence.clone()),
        task_id: observer.execution_attempt_id.to_string(),
        blob_id: blob_value.blob_id.clone(),
        value_path: vec![root_id, page_id],
    };
    assert!(worker
        .acquire_input_download(block_worker_request(input_download.clone(), lease))
        .await
        .unwrap()
        .into_inner()
        .url
        .contains("X-Amz-Signature="));
    assert_eq!(
        worker
            .acquire_input_download(block_worker_request(
                block_pb::AcquireInputDownloadRequest {
                    value_path: vec![],
                    ..input_download.clone()
                },
                lease,
            ))
            .await
            .expect_err("list contents require the actual page path")
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        worker
            .acquire_input_download(block_worker_request(
                block_pb::AcquireInputDownloadRequest {
                    blob_id: format!("sha256:{}", "f".repeat(64)),
                    ..input_download
                },
                lease,
            ))
            .await
            .expect_err("a page does not grant unrelated bytes")
            .code(),
        Code::PermissionDenied
    );
    let mut stale = input_request;
    stale.fence.as_mut().unwrap().worker_session_id = Uuid::new_v4().to_string();
    assert_eq!(
        worker
            .read_input_list_page(block_worker_request(stale, lease))
            .await
            .expect_err("list reads use the existing worker fence")
            .code(),
        Code::Unauthenticated
    );
    sqlx::query!(
        "UPDATE execution_attempts SET node_inputs = $2 WHERE id = $1",
        observer.execution_attempt_id,
        original
    )
    .execute(store.pool())
    .await
    .unwrap();
}
