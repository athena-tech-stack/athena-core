//! Tonic service implementation for public Block workers.

use super::*;

pub(super) fn service(
    adapter: BlockWorkerGrpcAdapter,
) -> BlockWorkerServiceServer<BlockWorkerGrpcAdapter> {
    BlockWorkerServiceServer::new(adapter)
        .max_decoding_message_size(MAX_RPC_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_RPC_MESSAGE_BYTES)
}

fn worker_heartbeat_interval(lease_ttl_seconds: i32) -> Duration {
    Duration::from_millis((lease_ttl_seconds.max(1) as u64 * 250).min(5_000))
}

fn input_page(
    descriptors: &[pb::TaskInputDescriptor],
    offset: usize,
    page_size: usize,
    token: impl Fn(usize) -> String,
) -> Result<pb::ReadTaskInputsResponse, Status> {
    let mut page = pb::ReadTaskInputsResponse::default();
    for descriptor in descriptors.iter().skip(offset).take(page_size) {
        page.descriptors.push(descriptor.clone());
        let end = offset + page.descriptors.len();
        page.next_page_token = (end < descriptors.len()).then(|| token(end));
        if page.encoded_len() > MAX_RPC_MESSAGE_BYTES {
            page.descriptors.pop();
            if page.descriptors.is_empty() {
                return Err(Status::resource_exhausted(format!(
                    "task input {:?} exceeds the worker RPC message limit",
                    descriptor.name
                )));
            }
            page.next_page_token = Some(token(offset + page.descriptors.len()));
            break;
        }
    }
    Ok(page)
}

#[tonic::async_trait]
impl BlockWorkerServiceRpc for BlockWorkerGrpcAdapter {
    type AssignmentControlStream = RpcStream<pb::AssignmentControlResponse>;
    type PublishEventsStream = RpcStream<pb::PublishEventsResponse>;

    async fn open_worker(
        &self,
        request: Request<pb::OpenWorkerRequest>,
    ) -> Result<Response<pb::OpenWorkerResponse>, Status> {
        let authority = self.authenticate(&request, None)?;
        let body = request.into_inner();
        validate_open_worker(&body)?;
        self.match_startable_attempt(&authority).await?;
        Ok(Response::new(pb::OpenWorkerResponse {
            worker_session_id: authority.worker_session_id(&body.worker_id),
            protocol_revision: pb::BlockWorkerProtocolRevision::ExactV18.into(),
            max_input_descriptors_per_page: MAX_INPUT_DESCRIPTORS_PER_PAGE,
            max_event_bytes: MAX_EVENT_BYTES,
            heartbeat_interval_ms: worker_heartbeat_interval(claim_lease_ttl(&self.action))
                .as_millis() as u32,
        }))
    }

    async fn read_task_inputs(
        &self,
        request: Request<pb::ReadTaskInputsRequest>,
    ) -> Result<Response<pb::ReadTaskInputsResponse>, Status> {
        let fence = request
            .get_ref()
            .fence
            .clone()
            .ok_or_else(|| Status::invalid_argument("worker fence is required"))?;
        let authority = self.authenticate(&request, Some(&fence))?;
        let body = request.into_inner();
        authority.validate_task_id(&body.task_id)?;
        let page_size = if body.page_size == 0 {
            MAX_INPUT_DESCRIPTORS_PER_PAGE
        } else if body.page_size > MAX_INPUT_DESCRIPTORS_PER_PAGE {
            return Err(Status::invalid_argument(format!(
                "page_size exceeds {MAX_INPUT_DESCRIPTORS_PER_PAGE}"
            )));
        } else {
            body.page_size
        };
        let outcome = claim_action_task(
            self.action.store.pool(),
            self.action.data_plane.credential_cipher().as_deref(),
            ActionTaskClaim {
                identity: authority.identity.clone(),
                lease_ttl_seconds: claim_lease_ttl(&self.action),
            },
        )
        .await
        .map_err(dispatched_store_status)?;
        let attempt = outcome
            .attempt
            .ok_or_else(|| Status::failed_precondition("attempt fence is no longer current"))?;
        if outcome.started || outcome.idempotent_replay {
            crate::run_engine::wake_scheduler(&self.action.runtime);
        }
        let descriptors = task_input_descriptors(
            &attempt,
            outcome.inputs,
            outcome.secrets,
            outcome.secret_environment,
            outcome.secret_files,
        )?;
        let offset = body
            .page_token
            .as_deref()
            .map(|token| parse_page_token(token, &authority, &fence, descriptors.len()))
            .transpose()?
            .unwrap_or(0);
        Ok(Response::new(input_page(
            &descriptors,
            offset,
            page_size as usize,
            |end| page_token(end, &authority, &fence),
        )?))
    }

    async fn read_input_list_page(
        &self,
        request: Request<pb::ReadInputListPageRequest>,
    ) -> Result<Response<athena_proto::value::v1::ListPage>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let path = request
            .get_ref()
            .value_path
            .iter()
            .map(|id| parse_uuid(id, "value_path"))
            .collect::<Result<Vec<_>, _>>()?;
        let page = action_io::read_input_list_page(
            &self.action,
            authority.identity.clone(),
            &path,
            request.get_ref().item_index,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(crate::execution_value_delivery::list_page(
            page,
        )?))
    }

    async fn acquire_input_download(
        &self,
        request: Request<pb::AcquireInputDownloadRequest>,
    ) -> Result<Response<value_pb::TransferCapability>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let hash = request
            .get_ref()
            .blob_id
            .strip_prefix("sha256:")
            .ok_or_else(|| {
                Status::invalid_argument("blob_id must be a canonical sha256:<digest> identity")
            })?
            .to_owned();
        let path = request
            .get_ref()
            .value_path
            .iter()
            .map(|id| parse_uuid(id, "value_path"))
            .collect::<Result<Vec<_>, _>>()?;
        let url = action_io::acquire_input_download_url(
            &self.action,
            authority.identity.clone(),
            hash,
            &path,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(transfer_capability(
            url,
            Vec::new(),
            crate::data_plane::artifact_download_url_expires_seconds(&self.action.data_plane),
        )?))
    }

    async fn get_task_readiness(
        &self,
        request: Request<pb::GetTaskReadinessRequest>,
    ) -> Result<Response<pb::GetTaskReadinessResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let (run_id, node_id, wait_for) =
            actions::get_task_readiness(&self.action, authority.identity.clone())
                .await
                .map_err(application_status)?;
        let (readiness, resolution_payload_json) = match wait_for {
            Some(interval) => (
                pb::get_task_readiness_response::Readiness::Waiting(
                    pb::get_task_readiness_response::Waiting {
                        poll_after_ms: interval.as_millis() as u32,
                    },
                ),
                None,
            ),
            None => {
                let resolution_payload_json = match request.get_ref().pause_request_id.as_deref() {
                    Some(request_id) => self
                        .action
                        .store
                        .get_block_pause_resolution(
                            authority.identity.execution_attempt_id,
                            require_text(request_id, "pause_request_id")?,
                        )
                        .await
                        .map_err(dispatched_store_status)?
                        .map(|input| input.to_string()),
                    None => None,
                };
                (
                    pb::get_task_readiness_response::Readiness::Runnable(()),
                    resolution_payload_json,
                )
            }
        };
        Ok(Response::new(pb::GetTaskReadinessResponse {
            readiness: Some(readiness),
            run_id: run_id.to_string(),
            node_id,
            resolution_payload_json,
        }))
    }

    async fn request_pause(
        &self,
        request: Request<pb::RequestPauseRequest>,
    ) -> Result<Response<pb::RequestPauseResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        let body = request.into_inner();
        authority.validate_task_id(&body.task_id)?;
        let input_schema = body
            .input_schema_json
            .as_deref()
            .map(|raw| {
                serde_json::from_str::<serde_json::Value>(raw).map_err(|error| {
                    Status::invalid_argument(format!(
                        "input_schema_json must be valid JSON: {error}"
                    ))
                })
            })
            .transpose()?;
        let request_id = require_text(&body.request_id, "request_id")?;
        let (run_id, outcome) = self
            .action
            .store
            .request_run_pause_from_attempt(
                authority.identity.clone(),
                request_id,
                body.reason.as_deref(),
                input_schema,
            )
            .await
            .map_err(dispatched_store_status)?;
        crate::run_notifications::publish_run_notification(
            &self.action.runtime,
            outcome.notification.as_ref(),
        );
        crate::run_engine::wake_scheduler(&self.action.runtime);
        Ok(Response::new(pb::RequestPauseResponse {
            run_id: run_id.to_string(),
        }))
    }

    async fn prepare_output(
        &self,
        request: Request<pb::PrepareOutputRequest>,
    ) -> Result<Response<pb::PrepareOutputResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let output_name = require_text(&body.output_name, "output_name")?.to_owned();
        let kind = pb::OutputKind::try_from(body.kind)
            .map_err(|_| Status::invalid_argument("output kind is invalid"))?;
        if !matches!(kind, pb::OutputKind::Value | pb::OutputKind::Artifact) {
            return Err(Status::invalid_argument("output kind is invalid"));
        }
        let digest = sha256_hex(&body.sha256)?;
        let size = i64::try_from(body.byte_length)
            .map_err(|_| Status::invalid_argument("output byte_length is too large"))?;
        if let Some(codec) = body.codec.as_deref() {
            require_text(codec, "codec")?;
        }
        let source_artifact_id = if let Some(source_artifact_id) =
            body.source_artifact_id.as_deref()
        {
            if kind != pb::OutputKind::Value {
                return Err(Status::invalid_argument(
                    "source_artifact_id is valid only for DATA value output",
                ));
            }
            let source_artifact_id = parse_uuid(source_artifact_id, "source_artifact_id")?;
            let artifact =
                action_io::action_artifact(&self.action, &authority.identity, source_artifact_id)
                    .await
                    .map_err(application_status)?;
            validate_managed_artifact_source(&artifact, &digest, size, body.media_type.as_deref())?;
            Some(source_artifact_id)
        } else {
            None
        };
        let preparation = artifacts::prepare_output(
            &self.uploads,
            authority.identity.clone(),
            output_name,
            match kind {
                pb::OutputKind::Value => athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationKind::Value,
                pb::OutputKind::Artifact => athena_core_control_service::store::execution_output_preparations::ExecutionOutputPreparationKind::Artifact,
                _ => unreachable!("validated output kind"),
            },
            digest,
            size,
            body.media_type,
            body.codec,
            source_artifact_id,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(pb::PrepareOutputResponse {
            output_upload_id: preparation.upload_id.to_string(),
            upload_required: preparation.upload_required,
            target: preparation
                .target
                .map(|target| signed_upload_target(target.url, target.headers, target.expires_at))
                .transpose()
                .map_err(postcommit_projection_status)?
                .map(pb::prepare_output_response::Target::Signed),
        }))
    }

    async fn commit_output(
        &self,
        request: Request<pb::CommitOutputRequest>,
    ) -> Result<Response<pb::CommitOutputResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let preparation_id = parse_uuid(&body.output_upload_id, "output_upload_id")?;
        let request_hash = sha256_hex(&body.sha256)?;
        let request_size = i64::try_from(body.byte_length)
            .map_err(|_| Status::invalid_argument("output byte_length is too large"))?;
        let attempt = self.match_startable_attempt(&authority).await?;
        let prepared = athena_core_control_service::store::execution_output_preparations::execution_output_preparation(
            self.action.store.pool(),
            attempt.execution_attempt_id,
            preparation_id,
            &authority.identity.dispatch_id,
        )
        .await
        .map_err(known_store_status)?
        .ok_or_else(|| Status::not_found("output preparation was not found for this dispatch"))?;
        if prepared.expected_content_hash != request_hash
            || prepared.expected_size_bytes != request_size
        {
            return Err(Status::already_exists(
                "output commit does not match its preparation",
            ));
        }
        if let Some(source_artifact_id) = prepared.source_artifact_id {
            let artifact =
                action_io::action_artifact(&self.action, &authority.identity, source_artifact_id)
                    .await
                    .map_err(application_status)?;
            validate_managed_artifact_source(
                &artifact,
                &request_hash,
                request_size,
                prepared.mime_type.as_deref(),
            )?;
            let mut content = artifact_blob_ref(&artifact, prepared.codec.clone())?;
            content.blob_id = prepared.id.to_string();
            return Ok(Response::new(pb::CommitOutputResponse {
                output_name: prepared.output_name,
                published: Some(pb::commit_output_response::Published::Value(
                    value_pb::Value {
                        kind: Some(value_pb::value::Kind::BlobRef(content)),
                    },
                )),
            }));
        }
        let upload_id = prepared.id;

        let published = if prepared.output_kind == "artifact" {
            let artifact = artifacts::complete_artifact_upload(
                &self.uploads,
                authority.identity.clone(),
                upload_id,
                artifacts::ArtifactRegistrationSpec {
                    name: prepared.output_name.clone(),
                    format: None,
                    mime_type: None,
                    tags: Vec::new(),
                    metadata: json!({}),
                    code_sha: None,
                },
                Some((&request_hash, request_size)),
            )
            .await
            .map_err(application_status)?;
            pb::commit_output_response::Published::Artifact(
                artifact_metadata_from_json(&artifact)
                    .map_err(postcommit_projection_status)?
                    .artifact
                    .ok_or_else(|| {
                        postcommit_projection_status(Status::internal(
                            "artifact registration omitted identity",
                        ))
                    })?,
            )
        } else {
            let upload = artifacts::complete_value_upload(
                &self.uploads,
                authority.identity.clone(),
                upload_id,
                &request_hash,
                request_size,
            )
            .await
            .map_err(application_status)?;
            pb::commit_output_response::Published::Value(value_pb::Value {
                kind: Some(value_pb::value::Kind::BlobRef(value_pb::BlobRef {
                    blob_id: upload_id.to_string(),
                    content_digest: upload.expected_content_hash,
                    size_bytes: u64::try_from(upload.expected_size_bytes).map_err(|_| {
                        postcommit_projection_status(Status::internal(
                            "persisted upload size is invalid",
                        ))
                    })?,
                    media_type: upload.mime_type,
                    codec: prepared.codec.clone(),
                })),
            })
        };
        Ok(Response::new(pb::CommitOutputResponse {
            output_name: prepared.output_name,
            published: Some(published),
        }))
    }

    async fn prepare_artifact_upload(
        &self,
        request: Request<pb::PrepareArtifactUploadRequest>,
    ) -> Result<Response<pb::PrepareArtifactUploadResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let digest = sha256_hex(&body.sha256)?;
        let size = i64::try_from(body.byte_length)
            .map_err(|_| Status::invalid_argument("artifact byte_length is too large"))?;
        let upload_id = parse_uuid(&body.artifact_upload_id, "artifact_upload_id")?;
        let preparation = artifacts::prepare_upload(
            &self.uploads,
            authority.identity.clone(),
            upload_id,
            digest,
            size,
            body.media_type,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(pb::PrepareArtifactUploadResponse {
            artifact_upload_id: preparation.upload_id.to_string(),
            upload_required: preparation.upload_required,
            target: preparation
                .target
                .map(|target| signed_upload_target(target.url, target.headers, target.expires_at))
                .transpose()
                .map_err(postcommit_projection_status)?
                .map(pb::prepare_artifact_upload_response::Target::Signed),
        }))
    }

    async fn commit_artifact_upload(
        &self,
        request: Request<pb::CommitArtifactUploadRequest>,
    ) -> Result<Response<pb::ArtifactMetadata>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let upload_id = parse_uuid(&body.artifact_upload_id, "artifact_upload_id")?;
        let registration = body
            .registration
            .ok_or_else(|| Status::invalid_argument("artifact registration is required"))?;
        let artifact = artifacts::complete_artifact_upload(
            &self.uploads,
            authority.identity.clone(),
            upload_id,
            artifact_registration(registration)?,
            None,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(
            artifact_metadata_from_json(&artifact).map_err(postcommit_projection_status)?,
        ))
    }

    async fn register_external_artifact(
        &self,
        request: Request<pb::RegisterExternalArtifactRequest>,
    ) -> Result<Response<pb::ArtifactMetadata>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let uri = require_text(&body.uri, "uri")?.to_owned();
        let connection =
            require_text(&body.provider_connection_name, "provider_connection_name")?.to_owned();
        let registration = body
            .registration
            .ok_or_else(|| Status::invalid_argument("artifact registration is required"))?;
        let artifact = artifacts::register_external_artifact(
            &self.uploads,
            authority.identity.clone(),
            uri,
            connection,
            artifact_registration(registration)?,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(
            artifact_metadata_from_json(&artifact).map_err(postcommit_projection_status)?,
        ))
    }

    async fn get_artifact(
        &self,
        request: Request<pb::GetArtifactRequest>,
    ) -> Result<Response<pb::ArtifactMetadata>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let artifact_id = parse_uuid(&request.get_ref().artifact_id, "artifact_id")?;
        let artifact = action_io::action_artifact(&self.action, &authority.identity, artifact_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(artifact_metadata_from_json(&artifact)?))
    }

    async fn acquire_artifact_download(
        &self,
        request: Request<pb::AcquireArtifactDownloadRequest>,
    ) -> Result<Response<value_pb::TransferCapability>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let attempt = self.match_startable_attempt(&authority).await?;
        let artifact_id = parse_uuid(&request.get_ref().artifact_id, "artifact_id")?;
        let expires =
            crate::data_plane::artifact_download_url_expires_seconds(&self.action.data_plane);
        let url = action_io::acquire_artifact_download_url(
            &self.action,
            &authority.identity,
            &attempt,
            artifact_id,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(transfer_capability(
            url,
            Vec::new(),
            expires,
        )?))
    }

    async fn prepare_runtime_call_input_upload(
        &self,
        request: Request<pb::PrepareRuntimeCallInputUploadRequest>,
    ) -> Result<Response<pb::PrepareRuntimeCallInputUploadResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let call_key = require_text(&body.call_key, "call_key")?.to_owned();
        let input_name = require_text(&body.input_name, "input_name")?.to_owned();
        let digest = sha256_hex(&body.sha256)?;
        let size = i64::try_from(body.byte_length)
            .map_err(|_| Status::invalid_argument("input byte_length is too large"))?;
        if let Some(codec) = body.codec.as_deref() {
            require_text(codec, "codec")?;
        }
        let preparation = runtime_call_inputs::prepare_runtime_call_input_upload(
            &self.uploads,
            authority.identity.clone(),
            call_key.clone(),
            input_name.clone(),
            digest,
            size,
            body.media_type.clone(),
            body.codec.clone(),
        )
        .await
        .map_err(application_status)?;
        if let Some(committed) = preparation.committed_value_ref.as_ref() {
            if committed.codec != body.codec {
                return Err(postcommit_projection_status(Status::failed_precondition(
                    "runtime call input was already committed with a different codec",
                )));
            }
        }
        let committed_input = preparation
            .committed_value_ref
            .map(runtime_call_input_from_blob);
        Ok(Response::new(pb::PrepareRuntimeCallInputUploadResponse {
            input_upload_id: encode_runtime_input_upload_id(
                preparation.upload_id,
                &call_key,
                &input_name,
                body.codec.as_deref(),
                &authority,
            )
            .map_err(postcommit_projection_status)?,
            upload_required: preparation.upload_required,
            target: preparation
                .target
                .map(|target| signed_upload_target(target.url, target.headers, target.expires_at))
                .transpose()
                .map_err(postcommit_projection_status)?
                .map(pb::prepare_runtime_call_input_upload_response::Target::Signed),
            committed_input,
        }))
    }

    async fn commit_runtime_call_input_upload(
        &self,
        request: Request<pb::CommitRuntimeCallInputUploadRequest>,
    ) -> Result<Response<execution_pb::RuntimeInput>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let call_key = require_text(&body.call_key, "call_key")?.to_owned();
        let input_name = require_text(&body.input_name, "input_name")?.to_owned();
        let prepared = decode_runtime_input_upload_id(&body.input_upload_id, &authority)?;
        if prepared.call_key != call_key || prepared.input_name != input_name {
            return Err(Status::permission_denied(
                "input_upload_id does not match its runtime call input",
            ));
        }
        let upload_id = prepared.upload_id;
        let value = runtime_call_inputs::commit_runtime_call_input_upload(
            &self.uploads,
            authority.identity.clone(),
            call_key,
            input_name,
            upload_id,
            prepared.codec,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(runtime_call_input_from_blob(value)))
    }

    async fn create_runtime_call(
        &self,
        request: Request<pb::CreateRuntimeCallRequest>,
    ) -> Result<Response<pb::RuntimeCallSnapshot>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let call_key = require_text(&body.call_key, "call_key")?.to_owned();
        let source = call_source_native(
            body.source
                .ok_or_else(|| Status::invalid_argument("runtime call source is required"))?,
        )?;
        let code_selector = body.code_selector.map(code_selector_native).transpose()?;
        let mut inputs = BTreeMap::new();
        for input in body.inputs {
            let name = require_text(&input.name, "runtime call input name")?.to_owned();
            let wire_value = input
                .value
                .ok_or_else(|| Status::invalid_argument("runtime call input value is required"))?;
            let input =
                crate::workflow_contract::runtime_input(wire_value, &format!("inputs.{name}"))
                    .map_err(Status::invalid_argument)?;
            if inputs.insert(name.clone(), input).is_some() {
                return Err(Status::invalid_argument(format!(
                    "runtime call input {name:?} is duplicated"
                )));
            }
        }
        let snapshot = runtime_calls::create_runtime_call(
            &self.action,
            authority.identity.clone(),
            runtime_calls::RuntimeCallRequest {
                call_key,
                source,
                code_selector,
                inputs,
            },
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(
            runtime_call_snapshot_from_projection(snapshot)
                .map_err(super::outcome_unknown_after_dispatch)
                .map_err(application_status)?,
        ))
    }

    async fn get_runtime_call(
        &self,
        request: Request<pb::GetRuntimeCallRequest>,
    ) -> Result<Response<pb::RuntimeCallSnapshot>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let call_key = require_text(&request.get_ref().call_key, "call_key")?.to_owned();
        let snapshot =
            runtime_calls::get_runtime_call(&self.action, authority.identity.clone(), call_key)
                .await
                .map_err(application_status)?;
        Ok(Response::new(
            runtime_call_snapshot_from_projection(snapshot).map_err(application_status)?,
        ))
    }

    async fn get_runtime_call_output(
        &self,
        request: Request<pb::GetRuntimeCallOutputRequest>,
    ) -> Result<Response<athena_proto::execution::v1::NamedExecutionOutput>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let call = runtime_calls::get_runtime_call(&self.action, authority.identity, body.call_key)
            .await
            .map_err(application_status)?;
        require_consumed_result(&call)?;
        let selected = call
            .outputs
            .iter()
            .find(|output| output.output_name == body.name)
            .ok_or_else(|| {
                Status::not_found(format!("Runtime call has no output {:?}", body.name))
            })?;
        let output = runtime_output_descriptor(&self.action, selected.execution_output_id).await?;
        crate::execution_value_delivery::validate_output(&output)
            .map_err(Status::resource_exhausted)?;
        Ok(Response::new(output))
    }

    async fn list_runtime_call_outputs(
        &self,
        request: Request<pb::ListRuntimeCallOutputsRequest>,
    ) -> Result<Response<athena_proto::execution::v1::ExecutionOutputPage>, Status> {
        use crate::execution_value_delivery as delivery;
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let call = runtime_calls::get_runtime_call(&self.action, authority.identity, body.call_key)
            .await
            .map_err(application_status)?;
        require_consumed_result(&call)?;
        let start = delivery::offset(body.page_token.as_deref(), call.runtime_call_id)?;
        let limit = delivery::page_size(body.page_size)?;
        if start > call.outputs.len() {
            return Err(Status::invalid_argument(
                "output page offset is out of bounds",
            ));
        }
        let end = start.saturating_add(limit).min(call.outputs.len());
        let mut outputs = Vec::with_capacity(end - start);
        for selected in &call.outputs[start..end] {
            outputs
                .push(runtime_output_descriptor(&self.action, selected.execution_output_id).await?);
        }
        Ok(Response::new(delivery::page(
            call.runtime_call_id,
            start,
            outputs,
            end < call.outputs.len(),
        )?))
    }

    async fn consume_runtime_call(
        &self,
        request: Request<pb::ConsumeRuntimeCallRequest>,
    ) -> Result<Response<pb::RuntimeCallSnapshot>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let call_key = require_text(&request.get_ref().call_key, "call_key")?.to_owned();
        let snapshot =
            runtime_calls::consume_runtime_call(&self.action, authority.identity.clone(), call_key)
                .await
                .map_err(application_status)?;
        Ok(Response::new(
            runtime_call_snapshot_from_projection(snapshot)
                .map_err(super::outcome_unknown_after_dispatch)
                .map_err(application_status)?,
        ))
    }

    async fn cancel_runtime_call(
        &self,
        request: Request<pb::CancelRuntimeCallRequest>,
    ) -> Result<Response<pb::RuntimeCallSnapshot>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let call_key = require_text(&request.get_ref().call_key, "call_key")?.to_owned();
        let snapshot =
            runtime_calls::cancel_runtime_call(&self.action, authority.identity.clone(), call_key)
                .await
                .map_err(application_status)?;
        Ok(Response::new(
            runtime_call_snapshot_from_projection(snapshot)
                .map_err(super::outcome_unknown_after_dispatch)
                .map_err(application_status)?,
        ))
    }

    async fn finish_attempt(
        &self,
        request: Request<pb::FinishAttemptRequest>,
    ) -> Result<Response<pb::FinishAttemptResponse>, Status> {
        let fence = required_fence(request.get_ref().fence.as_ref())?;
        let authority = self.authenticate(&request, Some(fence))?;
        authority.validate_task_id(&request.get_ref().task_id)?;
        let body = request.into_inner();
        let delivery_diagnostic = body.event_delivery_diagnostic;
        let outcome = body
            .outcome
            .ok_or_else(|| Status::invalid_argument("attempt outcome is required"))?;
        let (kind, completion, failure) = match outcome {
            pb::finish_attempt_request::Outcome::Completed(completed) => (
                RuntimeCallbackKind::BlockComplete,
                Some(crate::endpoint_transport::decode_block_completion(
                    completed,
                )?),
                None,
            ),
            pb::finish_attempt_request::Outcome::Failed(failed) => {
                let failure = failed
                    .failure
                    .ok_or_else(|| Status::invalid_argument("BlockFailure requires Failure"))?;
                let failure = crate::application_error::decode_protocol_failure(failure)
                    .map_err(Status::invalid_argument)?;
                (
                    RuntimeCallbackKind::BlockFailed,
                    None,
                    Some(athena_core_control_service::store::AttemptCallbackFailure {
                        failure,
                        traceback: failed.traceback,
                    }),
                )
            }
            pb::finish_attempt_request::Outcome::Cancelled(_) => {
                (RuntimeCallbackKind::BlockKilled, None, None)
            }
        };
        let identity = AttemptCallbackIdentity {
            dispatch_id: authority.identity.dispatch_id.clone(),
            capability: authority.identity.capability.clone(),
            owner: AttemptCallbackOwner::Action {
                execution_attempt_id: authority.identity.execution_attempt_id,
                compute_endpoint_id: authority.identity.compute_endpoint_id,
                compute_endpoint_backend_id: authority.identity.compute_endpoint_backend_id,
            },
        };
        let request_id = format!("attempt-callback:{}:{}", identity.dispatch_id, kind.wire());
        let commit = self
            .action
            .store
            .commit_attempt_callback(
                crate::execution_value_delivery::validate_output_projection,
                &request_id,
                AttemptCallbackCommit {
                    identity,
                    kind,
                    completion,
                    failure,
                },
            )
            .await;
        let outcome = match commit {
            Ok(outcome) => outcome,
            Err(StoreError::NotFound { .. })
            | Err(StoreError::Forbidden(_))
            | Err(StoreError::Conflict(_)) => {
                return Ok(Response::new(pb::FinishAttemptResponse {
                    disposition: pb::FinishDisposition::StaleRejected.into(),
                }));
            }
            Err(error) => return Err(dispatched_store_status(error)),
        };
        let attempt = match outcome.attempt {
            Some(attempt) => attempt,
            None => {
                return Ok(Response::new(pb::FinishAttemptResponse {
                    disposition: pb::FinishDisposition::StaleRejected.into(),
                }));
            }
        };
        if outcome.changed {
            if let Some(diagnostic) =
                delivery_diagnostic.filter(|value| value.unconfirmed_count > 0)
            {
                tracing::warn!(
                    run_id = %attempt.run_id,
                    execution_attempt_id = %authority.identity.execution_attempt_id,
                    unconfirmed_count = diagnostic.unconfirmed_count,
                    first_event_id = %diagnostic.first_event_id.chars().take(64).collect::<String>(),
                    last_event_id = %diagnostic.last_event_id.chars().take(64).collect::<String>(),
                    last_error = %diagnostic.last_error.chars().take(512).collect::<String>(),
                    "block worker finished with unconfirmed telemetry delivery"
                );
            }
        }
        if outcome.changed || outcome.idempotent_replay {
            crate::run_notifications::publish_run_notification(
                &self.action.runtime,
                outcome.notification.as_ref(),
            );
            crate::run_engine::wake_scheduler(&self.action.runtime);
        }
        Ok(Response::new(pb::FinishAttemptResponse {
            disposition: if outcome.idempotent_replay {
                pb::FinishDisposition::AlreadyApplied.into()
            } else {
                pb::FinishDisposition::Applied.into()
            },
        }))
    }

    async fn assignment_control(
        &self,
        request: Request<Streaming<pb::AssignmentControlRequest>>,
    ) -> Result<Response<Self::AssignmentControlStream>, Status> {
        let authority = self.authenticate(&request, None)?;
        let mut inbound = request.into_inner();
        let first = tokio::time::timeout(Duration::from_secs(10), inbound.message())
            .await
            .map_err(|_| Status::deadline_exceeded("worker heartbeat admission timed out"))??
            .ok_or_else(|| Status::invalid_argument("worker heartbeat is required"))?;
        authority.validate_fence(required_fence(first.fence.as_ref())?)?;
        let attempt = self.match_live_attempt(&authority).await?;
        let run_identity = self
            .action
            .store
            .get_run_gate_identity(attempt.run_id)
            .await
            .map_err(known_store_status)?;
        let task = task_descriptor(&attempt, &authority, run_identity.lab_id)?;
        let task_id = task.task_id.clone();
        let (sender, receiver) = mpsc::channel(4);
        sender
            .send(Ok(pb::AssignmentControlResponse {
                body: Some(pb::assignment_control_response::Body::AssignTask(
                    pb::AssignBlockTask { task: Some(task) },
                )),
            }))
            .await
            .map_err(|_| Status::unavailable("assignment stream closed"))?;

        let adapter = self.clone();
        tokio::spawn(async move {
            let mut poll = tokio::time::interval(Duration::from_millis(500));
            poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // This live control stream is the worker's sole ongoing liveness owner.
            // Observation RPCs and telemetry never extend the attempt lease.
            let mut renew_at = tokio::time::Instant::now();
            let renewal_interval = worker_heartbeat_interval(claim_lease_ttl(&adapter.action));
            let mut heartbeat_deadline = tokio::time::Instant::now() + renewal_interval * 3;
            let liveness = ActionAttemptMatch {
                identity: authority.identity.clone(),
                accepted_statuses: vec![
                    AttemptStatus::Dispatched,
                    AttemptStatus::Running,
                    AttemptStatus::Killing,
                ],
            };
            if athena_core_control_service::store::action_fence::renew_action_liveness(
                adapter.action.store.pool(),
                &liveness,
                claim_lease_ttl(&adapter.action),
            )
            .await
            .ok()
            .flatten()
            .is_none()
            {
                return;
            }
            renew_at += renewal_interval;
            let mut cancellation_sent = false;
            loop {
                tokio::select! {
                    _ = sender.closed() => return,
                    _ = tokio::time::sleep_until(heartbeat_deadline) => return,
                    frame = inbound.message() => {
                        let Ok(Some(frame)) = frame else { return };
                        if required_fence(frame.fence.as_ref()).and_then(|fence| authority.validate_fence(fence)).is_err() { return; }
                        heartbeat_deadline = tokio::time::Instant::now() + renewal_interval * 3;
                        if tokio::time::Instant::now() >= renew_at {
                            if athena_core_control_service::store::action_fence::renew_action_liveness(
                                adapter.action.store.pool(), &liveness, claim_lease_ttl(&adapter.action),
                            ).await.ok().flatten().is_none() { return; }
                            // A client cannot increase write rate by flooding heartbeats.
                            renew_at = tokio::time::Instant::now() + renewal_interval;
                        }
                    }
                    _ = poll.tick() => {
                        let status = athena_core_control_service::store::action_fence::inspect_action_attempt(
                            adapter.action.store.pool(), &liveness,
                        ).await.map(|authority| authority.map(|value| value.status));
                        match status {
                            Ok(Some(AttemptStatus::Killing)) => {
                                if !cancellation_sent {
                                    cancellation_sent = true;
                                    if sender.send(Ok(pb::AssignmentControlResponse {
                                        body: Some(pb::assignment_control_response::Body::CancelTask(
                                            pb::CancelBlockTask {
                                                task_id: task_id.clone(),
                                                reason: "attempt cancellation was requested".to_owned(),
                                            },
                                        )),
                                    })).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Ok(Some(_)) => {}
                            Ok(None) | Err(_) => return,
                        }
                    }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }

    async fn publish_events(
        &self,
        request: Request<Streaming<pb::PublishEventsRequest>>,
    ) -> Result<Response<Self::PublishEventsStream>, Status> {
        let authority = self.authenticate(&request, None)?;
        let mut inbound = request.into_inner();
        let adapter = self.clone();
        let (sender, receiver) = mpsc::channel(16);
        tokio::spawn(async move {
            while let Some(frame) = inbound.next().await {
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(status) => {
                        let _ = sender.send(Err(status)).await;
                        return;
                    }
                };
                let result = adapter.publish_one_event(&authority, frame).await;
                match result {
                    Ok(event_id) => {
                        if sender
                            .send(Ok(pb::PublishEventsResponse { event_id }))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Err(status) => {
                        let _ = sender.send(Err(status)).await;
                        return;
                    }
                }
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(receiver))))
    }
}

pub(super) fn validate_open_worker(body: &pb::OpenWorkerRequest) -> Result<(), Status> {
    require_text(&body.worker_id, "worker_id")?;
    if pb::BlockWorkerProtocolRevision::try_from(body.protocol_revision)
        != Ok(pb::BlockWorkerProtocolRevision::ExactV18)
    {
        return Err(Status::failed_precondition(
            "Block worker protocol revision does not match this server",
        ));
    }
    if body.process_id == 0 {
        return Err(Status::invalid_argument("process_id must be positive"));
    }
    Ok(())
}

impl BlockWorkerGrpcAdapter {
    async fn publish_one_event(
        &self,
        authority: &WorkerAuthority,
        event: pb::PublishEventsRequest,
    ) -> Result<String, Status> {
        if event.encoded_len() > MAX_EVENT_BYTES as usize {
            return Err(Status::resource_exhausted(
                "worker event exceeds the advertised limit",
            ));
        }
        authority.validate_fence(required_fence(event.fence.as_ref())?)?;
        authority.validate_task_id(&event.task_id)?;
        self.match_startable_attempt(authority).await?;
        let event_id = parse_uuid(&event.event_id, "event_id")?.to_string();
        let (event_type, event_name, payload) = worker_event_json(
            event
                .event
                .ok_or_else(|| Status::invalid_argument("worker event body is required"))?,
        )?;
        action_io::emit_event(
            &self.action,
            authority.identity.clone(),
            event_id.clone(),
            event_type.to_owned(),
            event_name,
            payload,
        )
        .await
        .map_err(application_status)?;
        Ok(event_id)
    }
}

#[cfg(test)]
mod input_page_tests {
    use super::*;

    fn descriptor(name: &str, bytes: usize) -> pb::TaskInputDescriptor {
        pb::TaskInputDescriptor {
            kind: pb::TaskInputKind::Input.into(),
            name: name.into(),
            value: Some(value_pb::Value {
                kind: Some(value_pb::value::Kind::InlineBytes(value_pb::InlineBytes {
                    data: vec![0; bytes],
                    media_type: None,
                })),
            }),
        }
    }

    #[test]
    fn input_pages_stop_before_the_rpc_byte_limit() {
        let descriptors = [
            descriptor("first", MAX_RPC_MESSAGE_BYTES / 2 + 1),
            descriptor("second", MAX_RPC_MESSAGE_BYTES / 2 + 1),
        ];
        let page = input_page(&descriptors, 0, 128, |end| end.to_string()).unwrap();
        assert_eq!(page.descriptors.len(), 1);
        assert_eq!(page.next_page_token.as_deref(), Some("1"));
        assert!(page.encoded_len() <= MAX_RPC_MESSAGE_BYTES);
        let next = input_page(&descriptors, 1, 128, |end| end.to_string()).unwrap();
        assert_eq!(next.descriptors.len(), 1);
        assert!(next.next_page_token.is_none());
    }

    #[test]
    fn one_oversized_input_has_a_clear_error() {
        let descriptors = [descriptor("large", MAX_RPC_MESSAGE_BYTES)];
        let error = input_page(&descriptors, 0, 128, |end| end.to_string()).unwrap_err();
        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
    }
}

fn require_consumed_result(call: &RuntimeCallProjectionRow) -> Result<(), Status> {
    if call.state != RuntimeCallState::Succeeded || call.result_consumed_at.is_none() {
        return Err(Status::failed_precondition(
            "Consume the succeeded runtime call before reading its outputs",
        ));
    }
    Ok(())
}

async fn runtime_output_descriptor(
    state: &ComputeActionRouteState,
    id: Uuid,
) -> Result<athena_proto::execution::v1::NamedExecutionOutput, Status> {
    let output = state
        .store
        .get_execution_output(id)
        .await
        .map_err(dispatched_store_status)?;
    if output.deleted_at.is_some() {
        return Err(Status::not_found("Execution output was deleted"));
    }
    crate::execution_value_delivery::project_output(output).map_err(application_status)
}
