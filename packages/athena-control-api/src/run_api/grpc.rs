//! Protobuf transport for the public Run application service.
//!
//! This module owns only transport concerns: authentication metadata, strict
//! request decoding, canonical wire projections, structured gRPC errors, and
//! the state-watch barrier. Lifecycle and launch behavior remain in
//! [`RunApplication`].

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use athena_core_control::grpc_caller_policy::GrpcSurface;
use athena_core_control_service::store::RunApiSnapshotRow;
use athena_proto::run::v1 as pb;
use athena_proto::value::v1 as value_pb;

use athena_runtime_plane_service::state::{DirtyBatch, RuntimePlaneState, WatchSubscription};
use axum::http::StatusCode;
use chrono::Utc;
use tokio::sync::{mpsc, OwnedSemaphorePermit, Semaphore};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tower::Layer;
use uuid::Uuid;

use super::wire::{decode_named_runtime_inputs, decode_profile_spec, timestamp};
use super::wire_events::decode_event_type_filters;
use super::{
    ApplicationError, EventOrder, EventQuery, EventWatchQuery, LaunchRunRequest,
    RequestedRunSource, RunApplication, RunCaller, RunProfileApplication,
    RunProfileImport as ApplicationRunProfileImport, RunProfileSelection,
};

mod event_watch;
mod projection;
mod sdk_surfaces;
pub(crate) use projection::run_event as encode_run_event;

use super::grpc_support::{application_status, authenticate_caller_for_surface, parse_uuid};
use event_watch::{
    acquire_watch_run_events_permit, event_watch_start, run_event_watch_response,
    run_event_watch_with_lifetime,
};
use projection::{event_page, project_named_output, run_event, run_profile, run_snapshot};

const WATCH_RECOVERY_INTERVAL: Duration = Duration::from_secs(5);
const EVENT_WATCH_MAX_DURATION: Duration = Duration::from_secs(4 * 60 * 60);
const MAX_CONCURRENT_WATCH_RUNS: usize = 256;
const MAX_CONCURRENT_WATCH_RUN_EVENTS: usize = 256;
const DEFAULT_EVENT_PAGE_SIZE: usize = 100;

#[derive(Clone)]
pub struct RunGrpcAdapter {
    application: RunApplication,
    profile_application: RunProfileApplication,
    auth: crate::auth::AuthConfig,
    execution_claim_lease_ttl_seconds: i32,
    watch_runs_permits: Arc<Semaphore>,
    watch_run_events_permits: Arc<Semaphore>,
}

pub struct RunGrpcServices {
    pub run: pb::run_service_server::RunServiceServer<RunGrpcAdapter>,
    pub events: pb::run_event_service_server::RunEventServiceServer<RunGrpcAdapter>,
    pub profiles: pb::run_profile_service_server::RunProfileServiceServer<RunGrpcAdapter>,
}

impl RunGrpcServices {
    /// Compose the native gRPC and gRPC-Web services into the public Axum edge
    /// without installing tonic-web's separate default CORS policy.
    pub fn into_axum_router(self) -> axum::Router {
        let grpc_web = tonic_web::GrpcWebLayer::new();
        tonic::service::Routes::new(grpc_web.layer(self.run))
            .add_service(grpc_web.layer(self.events))
            .add_service(grpc_web.layer(self.profiles))
            .into_axum_router()
    }
}

pub(crate) fn grpc_services(
    application: RunApplication,
    auth: crate::auth::AuthConfig,
    execution_claim_lease_ttl_seconds: i32,
) -> RunGrpcServices {
    let profile_application = RunProfileApplication::new(application.store.clone());
    let adapter = RunGrpcAdapter {
        application,
        profile_application,
        auth,
        execution_claim_lease_ttl_seconds,
        watch_runs_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_WATCH_RUNS)),
        watch_run_events_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_WATCH_RUN_EVENTS)),
    };
    RunGrpcServices {
        run: pb::run_service_server::RunServiceServer::new(adapter.clone())
            .max_decoding_message_size(athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES)
            .max_encoding_message_size(athena_proto::transport::EXECUTION_MAX_MESSAGE_BYTES),
        events: pb::run_event_service_server::RunEventServiceServer::new(adapter.clone()),
        profiles: pb::run_profile_service_server::RunProfileServiceServer::new(adapter),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn run_api_services_from_parts(
    reference_urls: athena_core_control::references::ReferenceUrls,
    store: athena_core_control_service::store::PgCoreControlStore,
    runtime: RuntimePlaneState,
    edition: crate::edition::EditionExtension,
    credential_cipher: Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    inference: Arc<crate::config::InferenceConfig>,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    expansion_safety: crate::config::ExpansionSafetyLimits,
    attachment_claim_lease_ttl_seconds: i32,
    data_plane: crate::data_plane::DataPlaneState,
    auth: crate::auth::AuthConfig,
    execution_claim_lease_ttl_seconds: i32,
) -> RunGrpcServices {
    let event_cursor_secret = auth.secret_key.clone();
    let launch_services = super::launch::RunLaunchServices {
        store,
        runtime,
        edition,
        credential_cipher,
        inference,
        response_waiters,
        expansion_safety,
        attachment_claim_lease_ttl_seconds,
    };
    grpc_services(
        RunApplication::new(
            launch_services,
            data_plane,
            reference_urls,
            event_cursor_secret,
        ),
        auth,
        execution_claim_lease_ttl_seconds,
    )
}

impl RunGrpcAdapter {
    async fn authenticate<T>(&self, request: &Request<T>) -> Result<RunCaller, Status> {
        self.authenticate_surface(request, GrpcSurface::RunService)
            .await
    }

    async fn authenticate_surface<T>(
        &self,
        request: &Request<T>,
        surface: GrpcSurface,
    ) -> Result<RunCaller, Status> {
        authenticate_caller_for_surface(
            self.application.store.pool(),
            &self.auth,
            request,
            self.execution_claim_lease_ttl_seconds,
            surface,
        )
        .await
    }
}

#[tonic::async_trait]
impl pb::run_service_server::RunService for RunGrpcAdapter {
    async fn prepare_run_input_upload(
        &self,
        request: Request<pb::PrepareRunInputUploadRequest>,
    ) -> Result<Response<pb::PrepareRunInputUploadResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let request = request.into_inner();
        let lab_id = request
            .lab_id
            .as_deref()
            .map(|id| parse_uuid(id, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        let blob = crate::workflow_contract::blob_ref(
            request
                .value
                .ok_or_else(|| Status::invalid_argument("value is required"))?,
        );
        let target = self
            .application
            .prepare_run_input_upload(&caller, lab_id, &blob)
            .await
            .map_err(application_status)?;
        let target = target
            .map(|target| -> Result<value_pb::TransferCapability, Status> {
                let expires = chrono::DateTime::parse_from_rfc3339(&target.expires_at)
                    .map_err(|_| Status::internal("invalid upload expiry"))?
                    .with_timezone(&Utc);
                Ok(value_pb::TransferCapability {
                    url: target.url,
                    headers: target
                        .headers
                        .into_iter()
                        .map(|(name, value)| value_pb::TransferHeader { name, value })
                        .collect(),
                    expires_at: Some(timestamp(expires)),
                })
            })
            .transpose()?;
        Ok(Response::new(pb::PrepareRunInputUploadResponse {
            upload_required: target.is_some(),
            target,
        }))
    }

    async fn commit_run_input_upload(
        &self,
        request: Request<pb::CommitRunInputUploadRequest>,
    ) -> Result<Response<value_pb::BlobRef>, Status> {
        let caller = self.authenticate(&request).await?;
        let request = request.into_inner();
        let lab_id = request
            .lab_id
            .as_deref()
            .map(|id| parse_uuid(id, "lab_id"))
            .transpose()
            .map_err(application_status)?;
        let value = request
            .value
            .ok_or_else(|| Status::invalid_argument("value is required"))?;
        let blob = crate::workflow_contract::blob_ref(value.clone());
        self.application
            .commit_run_input_upload(&caller, lab_id, &blob)
            .await
            .map_err(application_status)?;
        Ok(Response::new(value))
    }

    async fn launch_run(
        &self,
        request: Request<pb::LaunchRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let request = decode_launch_request(request.into_inner()).map_err(application_status)?;
        let snapshot = self
            .application
            .launch_run(&caller, request)
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    async fn get_run(
        &self,
        request: Request<pb::GetRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_id = parse_uuid(&request.get_ref().run_id, "run_id").map_err(application_status)?;
        let snapshot = self
            .application
            .get_snapshot(&caller, run_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    type WatchRunsStream = ReceiverStream<Result<pb::WatchRunsResponse, Status>>;

    async fn watch_runs(
        &self,
        request: Request<pb::WatchRunsRequest>,
    ) -> Result<Response<Self::WatchRunsStream>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_ids = parse_run_ids(&request.get_ref().run_ids).map_err(application_status)?;
        if run_ids.is_empty() {
            return Err(application_status(ApplicationError::known_invalid(
                "required",
                "run_ids",
                "run_ids must contain at least one Run ID",
            )));
        }
        let watch_permit =
            acquire_watch_runs_permit(&self.watch_runs_permits).map_err(application_status)?;

        // Subscribe before the authoritative read. A mutation on either side
        // of the read is therefore represented by the read or by a queued
        // invalidation.
        self.application
            .authorize_run_reads(
                &caller,
                &run_ids,
                athena_core_control_service::store::lab_access::LabReadAction::Runs,
            )
            .await
            .map_err(application_status)?;
        let subscription = self
            .application
            .runtime
            .control_wakeups
            .run_snapshots
            .subscribe(&run_ids);
        let snapshots = match self.application.get_snapshots(&caller, &run_ids).await {
            Ok(snapshots) => snapshots,
            Err(error) => {
                drop(subscription);
                return Err(application_status(error));
            }
        };
        let (initial, emitted) =
            initial_watch_responses(&run_ids, snapshots).map_err(application_status)?;
        // One response may be in flight. Everything else stays keyed by Run
        // in the producer and is replaced by a newer durable snapshot before
        // delivery to a slow consumer.
        let (sender, receiver) = mpsc::channel(1);
        let adapter = self.clone();
        tokio::spawn(async move {
            let _watch_permit = watch_permit;
            for response in initial {
                if sender.send(Ok(response)).await.is_err() {
                    return;
                }
            }
            adapter
                .run_watch(caller, run_ids, subscription, sender, emitted)
                .await;
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }

    async fn get_run_output(
        &self,
        request: Request<pb::GetRunOutputRequest>,
    ) -> Result<Response<athena_proto::execution::v1::NamedExecutionOutput>, Status> {
        use athena_core_control_service::store::{RunApiOutputPageRow, RunOutputSelection};
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        match self
            .application
            .read_outputs(&caller, run_id, RunOutputSelection::Name(body.name.clone()))
            .await
            .map_err(application_status)?
        {
            RunApiOutputPageRow::Outputs { mut outputs, .. } => {
                let output = outputs.pop().ok_or_else(|| {
                    Status::not_found(format!("Run does not declare output {:?}", body.name))
                })?;
                let output = project_named_output(run_id, output).map_err(application_status)?;
                crate::execution_value_delivery::validate_output(&output)
                    .map_err(Status::resource_exhausted)?;
                Ok(Response::new(output))
            }
            RunApiOutputPageRow::TerminalError { failure, .. } => {
                Err(Status::failed_precondition(failure.message))
            }
        }
    }

    async fn list_run_outputs(
        &self,
        request: Request<pb::ListRunOutputsRequest>,
    ) -> Result<Response<pb::RunOutputPage>, Status> {
        use crate::execution_value_delivery as delivery;
        use athena_core_control_service::store::{RunApiOutputPageRow, RunOutputSelection};
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let start = delivery::offset(body.page_token.as_deref(), run_id)?;
        let limit = delivery::page_size(body.page_size)?;
        let result = match self
            .application
            .read_outputs(
                &caller,
                run_id,
                RunOutputSelection::Page {
                    offset: start,
                    limit,
                },
            )
            .await
            .map_err(application_status)?
        {
            RunApiOutputPageRow::Outputs {
                outputs,
                next_offset,
                ..
            } => {
                let outputs = outputs
                    .into_iter()
                    .map(|output| project_named_output(run_id, output))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(application_status)?;
                pb::run_output_page::Result::Outputs(delivery::page(
                    run_id,
                    start,
                    outputs,
                    next_offset.is_some(),
                )?)
            }
            RunApiOutputPageRow::TerminalError {
                status, failure, ..
            } => pb::run_output_page::Result::Error(pb::TerminalRunError {
                status: projection::run_status(status),
                failure: Some(projection::run_failure(failure)),
            }),
        };
        Ok(Response::new(pb::RunOutputPage {
            result: Some(result),
        }))
    }

    async fn read_output_list_page(
        &self,
        request: Request<pb::ReadOutputListPageRequest>,
    ) -> Result<Response<value_pb::ListPage>, Status> {
        let caller = self.authenticate(&request).await?;
        let output_id = parse_uuid(
            &request.get_ref().execution_output_id,
            "execution_output_id",
        )
        .map_err(application_status)?;
        let path = request
            .get_ref()
            .value_path
            .iter()
            .map(|id| parse_uuid(id, "value_path"))
            .collect::<Result<Vec<_>, _>>()
            .map_err(application_status)?;
        let page = self
            .application
            .read_output_list_page(&caller, output_id, &path, request.get_ref().item_index)
            .await
            .map_err(application_status)?;
        Ok(Response::new(crate::execution_value_delivery::list_page(
            page,
        )?))
    }

    async fn acquire_output_download(
        &self,
        request: Request<pb::AcquireOutputDownloadRequest>,
    ) -> Result<Response<value_pb::TransferCapability>, Status> {
        let caller = self.authenticate(&request).await?;
        let execution_output_id = parse_uuid(
            &request.get_ref().execution_output_id,
            "execution_output_id",
        )
        .map_err(application_status)?;
        let path = request
            .get_ref()
            .value_path
            .iter()
            .map(|id| parse_uuid(id, "value_path"))
            .collect::<Result<Vec<_>, _>>()
            .map_err(application_status)?;
        let output = self
            .application
            .authorize_output_download(
                &caller,
                execution_output_id,
                &request.get_ref().blob_id,
                &path,
            )
            .await
            .map_err(application_status)?;
        let expires_in =
            crate::data_plane::artifact_download_url_expires_seconds(&self.application.data_plane);
        let key =
            athena_data_plane::managed_blob_key(&output.lab_id.to_string(), &output.content_hash);
        let url = crate::data_plane::presigned_managed_get_url(
            &self.application.data_plane,
            &key,
            expires_in,
        )
        .await
        .map_err(|response| {
            let status = response.status();
            tracing::warn!(
                %status,
                execution_output_id = %output.execution_output_id,
                "Run output download capability could not be signed"
            );
            let error = if status == StatusCode::SERVICE_UNAVAILABLE {
                ApplicationError::known_unavailable(
                    "data_access_unavailable",
                    "Run output data access is unavailable",
                )
            } else {
                ApplicationError::known(
                    athena_core_control::FailureKind::Internal,
                    "data_access_unavailable",
                    "Run output data access is unavailable",
                )
            };
            application_status(error)
        })?;
        let seconds = i64::try_from(expires_in).map_err(|_| {
            application_status(ApplicationError::known_internal(
                "data access expiry overflow",
            ))
        })?;
        let expires_at = Utc::now()
            .checked_add_signed(chrono::Duration::seconds(seconds))
            .ok_or_else(|| {
                application_status(ApplicationError::known_internal(
                    "data access expiry overflow",
                ))
            })?;
        Ok(Response::new(value_pb::TransferCapability {
            url,
            headers: Vec::new(),
            expires_at: Some(timestamp(expires_at)),
        }))
    }

    async fn get_run_metric(
        &self,
        request: Request<pb::GetRunMetricRequest>,
    ) -> Result<Response<pb::RunMetric>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let metric = self
            .application
            .get_metric(&caller, run_id, &body.name)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::RunMetric {
            value: metric.value,
        }))
    }

    async fn kill_run(
        &self,
        request: Request<pb::KillRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_id = parse_uuid(&request.get_ref().run_id, "run_id").map_err(application_status)?;
        let body = request.into_inner();
        let snapshot = self
            .application
            .kill_run(&caller, run_id, &body.idempotency_key)
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    async fn pause_run(
        &self,
        request: Request<pb::PauseRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_id = parse_uuid(&request.get_ref().run_id, "run_id").map_err(application_status)?;
        let body = request.into_inner();
        let snapshot = self
            .application
            .pause_run(&caller, run_id, &body.idempotency_key, body.reason)
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    async fn resume_run(
        &self,
        request: Request<pb::ResumeRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_id = parse_uuid(&request.get_ref().run_id, "run_id").map_err(application_status)?;
        let body = request.into_inner();
        let input = body
            .input_json
            .map(|raw| {
                serde_json::from_str::<serde_json::Value>(&raw).map_err(|error| {
                    ApplicationError::known_invalid(
                        "invalid_json",
                        "input_json",
                        format!("input_json must be valid JSON: {error}"),
                    )
                })
            })
            .transpose()
            .map_err(application_status)?;
        let snapshot = self
            .application
            .resume_run(
                &caller,
                run_id,
                &body.idempotency_key,
                athena_core_control_service::store::ReviewDecision {
                    expected: body.expected_review_id,
                    input,
                },
            )
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    async fn kill_nodes(
        &self,
        request: Request<pb::KillNodesRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_id = parse_uuid(&request.get_ref().run_id, "run_id").map_err(application_status)?;
        let body = request.into_inner();
        let snapshot = self
            .application
            .kill_nodes(&caller, run_id, body.node_ids, &body.idempotency_key)
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    async fn release_held_nodes(
        &self,
        request: Request<pb::ReleaseHeldNodesRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        let run_id = parse_uuid(&request.get_ref().run_id, "run_id").map_err(application_status)?;
        let body = request.into_inner();
        let input = body
            .input_json
            .map(|raw| {
                serde_json::from_str::<serde_json::Value>(&raw).map_err(|error| {
                    ApplicationError::known_invalid(
                        "invalid_json",
                        "input_json",
                        format!("input_json must be valid JSON: {error}"),
                    )
                })
            })
            .transpose()
            .map_err(application_status)?;
        let snapshot = self
            .application
            .release_held_nodes(
                &caller,
                run_id,
                body.node_ids,
                &body.idempotency_key,
                athena_core_control_service::store::ReviewDecision {
                    expected: body.expected_review_ids.into_iter().collect(),
                    input,
                },
            )
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    async fn list_runs(
        &self,
        request: Request<pb::ListRunsRequest>,
    ) -> Result<Response<pb::ListRunsResponse>, Status> {
        self.handle_list_runs(request).await
    }

    async fn fail_run(
        &self,
        request: Request<pb::FailRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        self.handle_fail_run(request).await
    }

    async fn delete_run(
        &self,
        request: Request<pb::DeleteRunRequest>,
    ) -> Result<Response<pb::DeleteRunResponse>, Status> {
        self.handle_delete_run(request).await
    }

    async fn create_gate(
        &self,
        request: Request<pb::CreateGateRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        self.handle_create_gate(request).await
    }

    async fn list_gates(
        &self,
        request: Request<pb::ListGatesRequest>,
    ) -> Result<Response<pb::GateList>, Status> {
        self.handle_list_gates(request).await
    }

    async fn get_gate(
        &self,
        request: Request<pb::GetGateRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        self.handle_get_gate(request).await
    }

    async fn set_gate_budget(
        &self,
        request: Request<pb::SetGateBudgetRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        self.handle_set_gate_budget(request).await
    }

    async fn retire_gate(
        &self,
        request: Request<pb::RetireGateRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        self.handle_retire_gate(request).await
    }

    async fn list_gate_firings(
        &self,
        request: Request<pb::ListGateFiringsRequest>,
    ) -> Result<Response<pb::GateFiringList>, Status> {
        self.handle_list_gate_firings(request).await
    }

    async fn list_metric_series(
        &self,
        request: Request<pb::ListMetricSeriesRequest>,
    ) -> Result<Response<pb::ListMetricSeriesResponse>, Status> {
        self.handle_list_metric_series(request).await
    }

    async fn query_metric_points(
        &self,
        request: Request<pb::QueryMetricPointsRequest>,
    ) -> Result<Response<pb::QueryMetricPointsResponse>, Status> {
        self.handle_query_metric_points(request).await
    }

    async fn get_latest_progress(
        &self,
        request: Request<pb::GetLatestProgressRequest>,
    ) -> Result<Response<pb::GetLatestProgressResponse>, Status> {
        self.handle_get_latest_progress(request).await
    }

    async fn list_artifacts(
        &self,
        request: Request<pb::ListArtifactsRequest>,
    ) -> Result<Response<pb::ListArtifactsResponse>, Status> {
        self.handle_list_artifacts(request).await
    }

    async fn get_artifact_metadata(
        &self,
        request: Request<pb::GetArtifactMetadataRequest>,
    ) -> Result<Response<pb::LabArtifact>, Status> {
        self.handle_get_artifact_metadata(request).await
    }

    async fn get_artifact_lineage(
        &self,
        request: Request<pb::GetArtifactLineageRequest>,
    ) -> Result<Response<pb::GetArtifactLineageResponse>, Status> {
        self.handle_get_artifact_lineage(request).await
    }

    async fn acquire_artifact_download(
        &self,
        request: Request<pb::AcquireArtifactDownloadRequest>,
    ) -> Result<Response<value_pb::TransferCapability>, Status> {
        self.handle_acquire_artifact_download(request).await
    }

    async fn list_notes(
        &self,
        request: Request<pb::ListNotesRequest>,
    ) -> Result<Response<pb::ListNotesResponse>, Status> {
        self.handle_list_notes(request).await
    }

    async fn get_note(
        &self,
        request: Request<pb::GetNoteRequest>,
    ) -> Result<Response<pb::NoteRecord>, Status> {
        self.handle_get_note(request).await
    }

    async fn save_note(
        &self,
        request: Request<pb::SaveNoteRequest>,
    ) -> Result<Response<pb::NoteRecord>, Status> {
        self.handle_save_note(request).await
    }

    async fn delete_note(
        &self,
        request: Request<pb::DeleteNoteRequest>,
    ) -> Result<Response<pb::DeleteNoteResponse>, Status> {
        self.handle_delete_note(request).await
    }

    async fn list_note_history(
        &self,
        request: Request<pb::ListNoteHistoryRequest>,
    ) -> Result<Response<pb::ListNoteHistoryResponse>, Status> {
        self.handle_list_note_history(request).await
    }

    async fn get_note_graph(
        &self,
        request: Request<pb::GetNoteGraphRequest>,
    ) -> Result<Response<pb::GetNoteGraphResponse>, Status> {
        self.handle_get_note_graph(request).await
    }

    async fn list_note_namespaces(
        &self,
        request: Request<pb::ListNoteNamespacesRequest>,
    ) -> Result<Response<pb::ListNoteNamespacesResponse>, Status> {
        self.handle_list_note_namespaces(request).await
    }
}

#[tonic::async_trait]
impl pb::run_event_service_server::RunEventService for RunGrpcAdapter {
    async fn query_run_events(
        &self,
        request: Request<pb::QueryRunEventsRequest>,
    ) -> Result<Response<pb::RunEventPage>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunEventService)
            .await?;
        let body = request.into_inner();
        let run_ids = parse_run_ids(&body.run_ids).map_err(application_status)?;
        let order = match pb::RunEventOrder::try_from(body.order) {
            Ok(pb::RunEventOrder::Ascending) => EventOrder::Asc,
            Ok(pb::RunEventOrder::Descending) => EventOrder::Desc,
            _ => {
                return Err(application_status(ApplicationError::known_invalid(
                    "invalid_event_order",
                    "order",
                    "order must be RUN_EVENT_ORDER_ASCENDING or RUN_EVENT_ORDER_DESCENDING",
                )))
            }
        };
        let page = body.page.unwrap_or_default();
        let limit = if page.page_size == 0 {
            DEFAULT_EVENT_PAGE_SIZE
        } else {
            usize::try_from(page.page_size).map_err(|_| {
                application_status(ApplicationError::known_internal("event limit overflow"))
            })?
        };
        let event_types =
            decode_event_type_filters(body.event_types).map_err(application_status)?;
        let page = self
            .application
            .query_events(
                &caller,
                EventQuery {
                    run_ids,
                    event_types,
                    event_name: body.event_name,
                    node_id: body.node_id,
                    order,
                    limit,
                    page_token: page.page_token,
                },
            )
            .await
            .map_err(application_status)?;
        Ok(Response::new(event_page(page).map_err(application_status)?))
    }

    type WatchRunEventsStream = ReceiverStream<Result<pb::WatchRunEventsResponse, Status>>;

    async fn watch_run_events(
        &self,
        request: Request<pb::WatchRunEventsRequest>,
    ) -> Result<Response<Self::WatchRunEventsStream>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunEventService)
            .await?;
        let body = request.into_inner();
        let run_ids = parse_run_ids(&body.run_ids).map_err(application_status)?;
        let event_types =
            decode_event_type_filters(body.event_types).map_err(application_status)?;
        let watch_permit = acquire_watch_run_events_permit(&self.watch_run_events_permits)
            .map_err(application_status)?;
        let start = event_watch_start(body.start, body.resume_token).map_err(application_status)?;
        let (mut watch, initial_checkpoint, subscription) = self
            .application
            .start_event_watch(
                &caller,
                EventWatchQuery {
                    run_ids: run_ids.clone(),
                    event_types,
                    event_name: body.event_name,
                    node_id: body.node_id,
                    start,
                },
            )
            .await
            .map_err(application_status)?;
        let (sender, receiver) = mpsc::channel(16);
        let application = self.application.clone();
        tokio::spawn(async move {
            let _watch_permit = watch_permit;
            let stream = async {
                let mut recovery = watch_recovery_interval();
                if sender
                    .send(Ok(run_event_watch_response(None, initial_checkpoint)))
                    .await
                    .is_err()
                {
                    return;
                }
                loop {
                    if sender.is_closed() {
                        return;
                    }
                    subscription.wake.take();
                    let batch = match application
                        .read_event_watch_batch(&caller, &run_ids, &mut watch)
                        .await
                    {
                        Ok(batch) => batch,
                        Err(error) => {
                            let _ = sender.send(Err(application_status(error))).await;
                            return;
                        }
                    };
                    for (event, checkpoint) in batch.events {
                        let event = match run_event(event) {
                            Ok(event) => event,
                            Err(error) => {
                                let _ = sender.send(Err(application_status(error))).await;
                                return;
                            }
                        };
                        if sender
                            .send(Ok(run_event_watch_response(Some(event), checkpoint)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    if let Some(checkpoint) = batch.filtered_checkpoint {
                        if sender
                            .send(Ok(run_event_watch_response(None, checkpoint)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    if !batch.has_more
                        && crate::control_notifications::next_work(
                            &subscription.wake,
                            &mut recovery,
                            &application.runtime.shutdown,
                        )
                        .await
                        .is_none()
                    {
                        return;
                    }
                }
            };
            tokio::select! {
                biased;
                _ = application.runtime.shutdown.cancelled() => {}
                _ = sender.closed() => {}
                _ = run_event_watch_with_lifetime(stream, &sender) => {}
            }
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

#[tonic::async_trait]
impl pb::run_profile_service_server::RunProfileService for RunGrpcAdapter {
    async fn get_run_profile(
        &self,
        request: Request<pb::GetRunProfileRequest>,
    ) -> Result<Response<pb::RunProfile>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunProfileService)
            .await?;
        let profile_id =
            parse_uuid(&request.get_ref().profile_id, "profile_id").map_err(application_status)?;
        let profile = self
            .profile_application
            .get_profile(&caller, profile_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(
            run_profile(profile).map_err(application_status)?,
        ))
    }

    async fn list_run_profiles(
        &self,
        request: Request<pb::ListRunProfilesRequest>,
    ) -> Result<Response<pb::ListRunProfilesResponse>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunProfileService)
            .await?;
        let raw_lab_id = request.get_ref().lab_id.trim();
        let lab_id = if raw_lab_id.is_empty() {
            None
        } else {
            Some(parse_uuid(raw_lab_id, "lab_id").map_err(application_status)?)
        };
        let profiles = self
            .profile_application
            .list_profiles_for_optional_lab(&caller, lab_id)
            .await
            .map_err(application_status)?
            .into_iter()
            .map(|profile| pb::RunProfileSummary {
                profile_id: profile.id.to_string(),
                name: profile.name,
                created_at: Some(timestamp(profile.created_at)),
            })
            .collect();
        Ok(Response::new(pb::ListRunProfilesResponse { profiles }))
    }

    async fn create_run_profile(
        &self,
        request: Request<pb::CreateRunProfileRequest>,
    ) -> Result<Response<pb::RunProfile>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunProfileService)
            .await?;
        let body = request.into_inner();
        let lab_id = parse_uuid(&body.lab_id, "lab_id").map_err(application_status)?;
        let spec = decode_profile_spec(
            body.spec.ok_or_else(|| {
                application_status(ApplicationError::known_invalid(
                    "required",
                    "spec",
                    "spec is required",
                ))
            })?,
            "spec",
        )
        .map_err(application_status)?;
        let profile = self
            .profile_application
            .create_profile(&caller, lab_id, &body.name, spec)
            .await
            .map_err(application_status)?;
        Ok(Response::new(
            run_profile(profile).map_err(application_status)?,
        ))
    }

    async fn import_run_profiles(
        &self,
        request: Request<pb::ImportRunProfilesRequest>,
    ) -> Result<Response<pb::ImportRunProfilesResponse>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunProfileService)
            .await?;
        let body = request.into_inner();
        let lab_id = parse_uuid(&body.lab_id, "lab_id").map_err(application_status)?;
        let profiles = body
            .profiles
            .into_iter()
            .enumerate()
            .map(|(index, profile)| {
                let field = format!("profiles[{index}].spec");
                let spec = decode_profile_spec(
                    profile.spec.ok_or_else(|| {
                        ApplicationError::known_invalid(
                            "required",
                            &field,
                            format!("{field} is required"),
                        )
                    })?,
                    &field,
                )?;
                Ok(ApplicationRunProfileImport {
                    name: profile.name,
                    spec,
                })
            })
            .collect::<Result<Vec<_>, ApplicationError>>()
            .map_err(application_status)?;
        let profiles = self
            .profile_application
            .import_profiles(&caller, lab_id, profiles)
            .await
            .map_err(application_status)?
            .into_iter()
            .map(run_profile)
            .collect::<Result<Vec<_>, _>>()
            .map_err(application_status)?;
        Ok(Response::new(pb::ImportRunProfilesResponse { profiles }))
    }

    async fn create_run_profile_from_run(
        &self,
        request: Request<pb::CreateRunProfileFromRunRequest>,
    ) -> Result<Response<pb::RunProfile>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunProfileService)
            .await?;
        let body = request.into_inner();
        let lab_id = parse_uuid(&body.lab_id, "lab_id").map_err(application_status)?;
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let profile = self
            .profile_application
            .create_profile_from_run(&caller, lab_id, run_id, &body.name)
            .await
            .map_err(application_status)?;
        Ok(Response::new(
            run_profile(profile).map_err(application_status)?,
        ))
    }

    async fn delete_run_profile(
        &self,
        request: Request<pb::DeleteRunProfileRequest>,
    ) -> Result<Response<pb::DeleteRunProfileResponse>, Status> {
        let caller = self
            .authenticate_surface(&request, GrpcSurface::RunProfileService)
            .await?;
        let profile_id =
            parse_uuid(&request.get_ref().profile_id, "profile_id").map_err(application_status)?;
        self.profile_application
            .delete_profile(&caller, profile_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(pb::DeleteRunProfileResponse {
            profile_id: profile_id.to_string(),
        }))
    }
}

fn watch_recovery_interval() -> tokio::time::Interval {
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + WATCH_RECOVERY_INTERVAL,
        WATCH_RECOVERY_INTERVAL,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

impl RunGrpcAdapter {
    async fn run_watch(
        self,
        caller: RunCaller,
        run_ids: Vec<Uuid>,
        subscription: WatchSubscription,
        sender: mpsc::Sender<Result<pb::WatchRunsResponse, Status>>,
        mut emitted: BTreeMap<Uuid, EmittedState>,
    ) {
        let mut pending = BTreeMap::<Uuid, PendingWatchUpdate>::new();
        let mut recovery = watch_recovery_interval();
        let mut dirty = subscription.wake.take();
        loop {
            if let Some(batch) = dirty.take() {
                let dirty_ids = match batch {
                    DirtyBatch::All => run_ids.clone(),
                    DirtyBatch::Ids(ids) => ids,
                };
                let snapshots = tokio::select! {
                    biased;
                    _ = self.application.runtime.shutdown.cancelled() => return,
                    _ = sender.closed() => return,
                    result = self.application.get_snapshots(&caller, &dirty_ids) => result,
                };
                match snapshots {
                    Ok(snapshots) => {
                        if let Err(error) =
                            merge_watch_refresh(&dirty_ids, snapshots, &emitted, &mut pending)
                        {
                            let _ = sender.send(Err(application_status(error))).await;
                            return;
                        }
                    }
                    Err(error) => {
                        let _ = sender.send(Err(application_status(error))).await;
                        return;
                    }
                }
            }
            if !flush_watch_updates(&sender, &mut pending, &mut emitted) {
                return;
            }
            tokio::select! {
                biased;
                _ = self.application.runtime.shutdown.cancelled() => return,
                _ = sender.closed() => return,
                batch = crate::control_notifications::next_work(
                    &subscription.wake, &mut recovery, &self.application.runtime.shutdown,
                ) => { match batch { Some(batch) => dirty = Some(batch), None => return } }
                // A slow reader freeing capacity must flush pending snapshots even
                // when no further state changes occur. New hints win this select.
                capacity = sender.reserve(), if !pending.is_empty() => {
                    if capacity.is_err() { return; }
                }
            }
        }
    }
}

fn acquire_watch_runs_permit(
    permits: &Arc<Semaphore>,
) -> Result<OwnedSemaphorePermit, ApplicationError> {
    permits.clone().try_acquire_owned().map_err(|_| {
        ApplicationError::known_resource_exhausted(
            "watch_runs_capacity_exceeded",
            "The server has reached its concurrent WatchRuns stream limit",
        )
        .retryable(true)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EmittedState {
    Snapshot(u64),
    Deleted,
}

struct PendingWatchUpdate {
    response: pb::WatchRunsResponse,
    state: EmittedState,
}

fn initial_watch_responses(
    run_ids: &[Uuid],
    snapshots: Vec<RunApiSnapshotRow>,
) -> Result<(Vec<pb::WatchRunsResponse>, BTreeMap<Uuid, EmittedState>), ApplicationError> {
    let mut snapshots = snapshots
        .into_iter()
        .map(|snapshot| (snapshot.run_id, snapshot))
        .collect::<BTreeMap<_, _>>();
    let mut responses = Vec::with_capacity(run_ids.len() + 1);
    let mut emitted = BTreeMap::new();
    for run_id in run_ids {
        let (response, state) = match snapshots.remove(run_id) {
            Some(snapshot) => {
                let version = snapshot.resource_version;
                (watch_snapshot(snapshot), EmittedState::Snapshot(version))
            }
            None => (watch_deleted(*run_id), EmittedState::Deleted),
        };
        responses.push(response);
        emitted.insert(*run_id, state);
    }
    if !snapshots.is_empty() {
        return Err(ApplicationError::known_internal(
            "Run snapshot read returned an unrequested Run",
        ));
    }
    responses.push(pb::WatchRunsResponse {
        update: Some(pb::watch_runs_response::Update::SnapshotComplete(
            pb::SnapshotComplete {},
        )),
    });
    Ok((responses, emitted))
}

fn merge_watch_refresh(
    run_ids: &[Uuid],
    snapshots: Vec<RunApiSnapshotRow>,
    emitted: &BTreeMap<Uuid, EmittedState>,
    pending: &mut BTreeMap<Uuid, PendingWatchUpdate>,
) -> Result<(), ApplicationError> {
    let mut snapshots = snapshots
        .into_iter()
        .map(|snapshot| (snapshot.run_id, snapshot))
        .collect::<BTreeMap<_, _>>();
    for run_id in run_ids {
        let update = match snapshots.remove(run_id) {
            Some(snapshot) => {
                let state = EmittedState::Snapshot(snapshot.resource_version);
                if matches!(
                    emitted.get(run_id),
                    Some(EmittedState::Snapshot(version)) if *version >= snapshot.resource_version
                ) {
                    continue;
                }
                PendingWatchUpdate {
                    response: watch_snapshot(snapshot),
                    state,
                }
            }
            None if emitted.get(run_id) == Some(&EmittedState::Deleted) => continue,
            None => PendingWatchUpdate {
                response: watch_deleted(*run_id),
                state: EmittedState::Deleted,
            },
        };
        pending.insert(*run_id, update);
    }
    if !snapshots.is_empty() {
        return Err(ApplicationError::known_internal(
            "Run snapshot refresh returned an unrequested Run",
        ));
    }
    Ok(())
}

fn flush_watch_updates(
    sender: &mpsc::Sender<Result<pb::WatchRunsResponse, Status>>,
    pending: &mut BTreeMap<Uuid, PendingWatchUpdate>,
    emitted: &mut BTreeMap<Uuid, EmittedState>,
) -> bool {
    loop {
        let Some(run_id) = pending.keys().next().copied() else {
            return true;
        };
        let update = pending.get(&run_id).expect("pending key has an update");
        match sender.try_send(Ok(update.response.clone())) {
            Ok(()) => {
                let update = pending.remove(&run_id).expect("pending update exists");
                emitted.insert(run_id, update.state);
            }
            Err(mpsc::error::TrySendError::Full(_)) => return true,
            Err(mpsc::error::TrySendError::Closed(_)) => return false,
        }
    }
}

fn watch_snapshot(snapshot: RunApiSnapshotRow) -> pb::WatchRunsResponse {
    pb::WatchRunsResponse {
        update: Some(pb::watch_runs_response::Update::Snapshot(run_snapshot(
            snapshot,
        ))),
    }
}

fn watch_deleted(run_id: Uuid) -> pb::WatchRunsResponse {
    pb::WatchRunsResponse {
        update: Some(pb::watch_runs_response::Update::RunDeleted(
            pb::RunDeleted {
                run_id: run_id.to_string(),
            },
        )),
    }
}

fn decode_launch_request(
    request: pb::LaunchRunRequest,
) -> Result<LaunchRunRequest, ApplicationError> {
    let requested_lab_id = request
        .lab_id
        .map(|lab_id| parse_uuid(&lab_id, "lab_id"))
        .transpose()?;
    let source = request.source.ok_or_else(|| {
        ApplicationError::known_invalid("required", "source", "source selection is required")
    })?;
    let source = match source.source.ok_or_else(|| {
        ApplicationError::known_invalid("required", "source", "source selection is required")
    })? {
        pb::requested_run_source::Source::Attachment(source) => RequestedRunSource::Attachment {
            source_id: source.source_id,
            selection_version: Some(source.selection_version),
        },
        pb::requested_run_source::Source::PublishedBranch(source) => {
            RequestedRunSource::PublishedBranch {
                repo_url: source.repo_url,
                branch_name: source.branch_name,
            }
        }
        pb::requested_run_source::Source::PublishedCommit(source) => {
            RequestedRunSource::PublishedCommit {
                repo_url: source.repo_url,
                commit_sha: source.commit_sha,
            }
        }
    };
    let inputs = decode_named_runtime_inputs(request.inputs)?;
    let profile = request.profile.ok_or_else(|| {
        ApplicationError::known_invalid("required", "profile", "profile selection is required")
    })?;
    let profile = match profile.selection.ok_or_else(|| {
        ApplicationError::known_invalid("required", "profile", "profile selection is required")
    })? {
        pb::run_profile_selection::Selection::DefaultProfile(_) => RunProfileSelection::Default,
        pb::run_profile_selection::Selection::NoProfile(_) => RunProfileSelection::None,
        pb::run_profile_selection::Selection::SavedProfile(profile) => RunProfileSelection::Saved {
            profile_id: parse_uuid(&profile.profile_id, "profile.saved_profile.profile_id")?,
            overrides: profile
                .overrides
                .map(|spec| decode_profile_spec(spec, "profile.saved_profile.overrides"))
                .transpose()?,
        },
        pb::run_profile_selection::Selection::InlineProfile(profile) => {
            RunProfileSelection::Inline {
                spec: decode_profile_spec(
                    profile.spec.ok_or_else(|| {
                        ApplicationError::known_invalid(
                            "required",
                            "profile.inline_profile.spec",
                            "inline profile spec is required",
                        )
                    })?,
                    "profile.inline_profile.spec",
                )?,
            }
        }
    };
    Ok(LaunchRunRequest {
        requested_lab_id,
        workflow_key: request.workflow_key,
        source,
        inputs,
        profile,
        idempotency_key: request.idempotency_key,
        name: None,
        provenance: Default::default(),
    })
}

fn parse_run_ids(values: &[String]) -> Result<Vec<Uuid>, ApplicationError> {
    values
        .iter()
        .enumerate()
        .map(|(index, value)| parse_uuid(value, &format!("run_ids[{index}]")))
        .collect()
}

#[cfg(test)]
mod tests;
