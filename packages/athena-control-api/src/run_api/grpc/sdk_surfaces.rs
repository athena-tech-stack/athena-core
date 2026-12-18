//! Unified gRPC SDK surface handlers on [`RunGrpcAdapter`].
//!
//! Every RPC delegates to existing canonical store and application owners:
//! `PgCoreControlStore`, `crate::gates`, `crate::events::query`,
//! `crate::artifacts_read`, `crate::run_api::mutations`, and
//! `session_api_authority`. No duplicated business logic or uncached SQL.

use std::collections::HashSet;

use athena_core_control::{
    notes::{Note, NoteGraphQuery, NotePreview, NoteQuery, SaveNote},
    Failure, FailureKind, LabAction, RunStatus,
};
use athena_core_control_service::store::{
    artifact_lineage, lab_access::LabReadAction, session_api_authority, MetricSeriesListFilter,
    MetricStepRange, RunDeletionSelector, RunGateIdentity, RunListFilter, StoreError,
};
use athena_proto::{run::v1 as pb, value::v1 as value_pb};
use axum::http::StatusCode;
use chrono::Utc;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{
    application_status, parse_uuid,
    projection::{run_snapshot, run_status},
    RunGrpcAdapter,
};
use crate::{
    artifacts_read::{
        load_artifact_by_hash, load_artifact_row, query_artifacts, ArtifactFilters, ArtifactRow,
        ArtifactSort, ArtifactsReadState,
    },
    events::query::{query_run_events, RunEventQuery, RunEventQueryDirection},
    gates::{
        browser_gate_for_run, decode_gate_budget, gate_firing_list_response, gate_firing_page,
        gate_response, validate_idempotency_key, GateMutationApplication, GateRouteState,
    },
    run_api::{mutations::RunMutationApplication, wire::timestamp, RunCaller},
    ApplicationError,
};

const MAX_METRIC_RUN_IDS: usize = 100;

fn parse_optional_uuid(raw: Option<&str>, field: &str) -> Result<Option<Uuid>, Status> {
    raw.map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| parse_uuid(value, field))
        .transpose()
        .map_err(application_status)
}

fn parse_run_status_filter(raw: &str) -> Result<RunStatus, ApplicationError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "preparing" => Ok(RunStatus::Preparing),
        "created" => Ok(RunStatus::Created),
        "running" => Ok(RunStatus::Running),
        "paused" => Ok(RunStatus::Paused),
        "killing" => Ok(RunStatus::Killing),
        "succeeded" => Ok(RunStatus::Succeeded),
        "failed" => Ok(RunStatus::Failed),
        "killed" => Ok(RunStatus::Killed),
        other => Err(ApplicationError::known_invalid(
            "invalid_run_status",
            "status",
            format!("Unsupported run status filter '{other}'"),
        )),
    }
}

fn artifact_kind(format: Option<String>, source_kind: String) -> String {
    format.unwrap_or(source_kind)
}

fn project_lab_artifact(row: ArtifactRow) -> pb::LabArtifact {
    let kind = artifact_kind(row.format, row.source_kind);
    let metadata_json = if row.metadata.is_null() {
        None
    } else {
        Some(row.metadata.to_string())
    };
    pb::LabArtifact {
        artifact_id: row.id.to_string(),
        lab_id: row.lab_id.to_string(),
        kind,
        name: (!row.name.is_empty()).then_some(row.name),
        media_type: row.mime_type,
        size_bytes: row.size_bytes.and_then(|v| u64::try_from(v).ok()),
        content_hash: row.content_hash,
        external_uri: row.external_uri,
        producer_run_id: row.run_id.map(|id| id.to_string()),
        producer_node_id: row.node_id,
        metadata_json,
        created_at: Some(timestamp(row.created_at)),
    }
}

fn project_lineage_node(
    lab_id: Uuid,
    node: artifact_lineage::ArtifactLineageNode,
) -> pb::LabArtifact {
    pb::LabArtifact {
        artifact_id: node.id.to_string(),
        lab_id: lab_id.to_string(),
        kind: artifact_kind(node.format, node.source_kind),
        name: (!node.name.is_empty()).then_some(node.name),
        media_type: None,
        size_bytes: None,
        content_hash: None,
        external_uri: None,
        producer_run_id: node.run_id.map(|id| id.to_string()),
        producer_node_id: node.node_id,
        metadata_json: None,
        created_at: Some(timestamp(node.created_at)),
    }
}

fn project_note(note: Note) -> pb::NoteRecord {
    pb::NoteRecord {
        note_id: note.id.to_string(),
        lab_id: note.lab_id.to_string(),
        title: note.title,
        body: note.body,
        namespace: note.namespace,
        revision: u32::try_from(note.revision.max(0)).unwrap_or(u32::MAX),
        created_by: Some(note.created_by_user_id.to_string()),
        created_at: Some(timestamp(note.created_at)),
        updated_at: Some(timestamp(note.updated_at)),
        targets: note
            .targets
            .into_iter()
            .map(|target| format!("{}:{}", target.kind.as_str(), target.id))
            .collect(),
    }
}

fn project_note_preview(lab_id: Uuid, note: NotePreview) -> pb::NotePreview {
    pb::NotePreview {
        note_id: note.id.to_string(),
        lab_id: lab_id.to_string(),
        title: note.title,
        body: note.body,
        namespace: note.namespace,
        body_truncated: note.body_truncated,
        updated_at: Some(timestamp(note.updated_at)),
        targets: note
            .targets
            .into_iter()
            .map(|target| format!("{}:{}", target.kind.as_str(), target.id))
            .collect(),
    }
}

impl RunGrpcAdapter {
    async fn note_reader(
        &self,
        caller: &RunCaller,
        requested_lab_id: Option<Uuid>,
    ) -> Result<
        (
            Uuid,
            athena_core_control_service::store::notes::NoteReader<'static>,
        ),
        ApplicationError,
    > {
        let principal = crate::session_api::principal(caller);
        let store = &self.application.store;
        let mut tx = store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        let lab_id =
            crate::session_api::requested_or_action_lab(&mut tx, &principal, requested_lab_id)
                .await?;
        let reader = store
            .note_reader(tx, lab_id, &principal, None)
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        Ok((lab_id, reader))
    }

    async fn resolve_note_lab_id(
        &self,
        principal: &athena_core_control_service::store::session_api_authority::SessionApiPrincipal,
        requested_lab_id: Option<Uuid>,
    ) -> Result<Uuid, ApplicationError> {
        let mut tx = self
            .application
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        let lab_id =
            crate::session_api::requested_or_action_lab(&mut tx, principal, requested_lab_id)
                .await?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        Ok(lab_id)
    }

    fn gate_route_state(&self) -> GateRouteState {
        GateRouteState {
            store: self.application.store.clone(),
            credential_cipher: self.application.launch_services.credential_cipher.clone(),
            inference: self.application.launch_services.inference.clone(),
        }
    }

    fn artifacts_read_state(&self) -> ArtifactsReadState {
        ArtifactsReadState {
            store: self.application.store.clone(),
            cipher: self.application.launch_services.credential_cipher.clone(),
        }
    }

    async fn authorize_lab_caller(
        &self,
        caller: &RunCaller,
        requested_lab_id: Option<Uuid>,
        action: LabAction,
    ) -> Result<(Uuid, Uuid), ApplicationError> {
        let principal = crate::session_api::principal(caller);
        let mut tx = self
            .application
            .store
            .pool()
            .begin()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        let lab_id =
            crate::session_api::requested_or_action_lab(&mut tx, &principal, requested_lab_id)
                .await?;
        let authority = session_api_authority::authorize_lab_tx(
            &mut tx,
            self.application.store.authorization(),
            &principal,
            lab_id,
            action,
        )
        .await
        .map_err(ApplicationError::known_from_store_error)?;
        tx.commit()
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)?;
        Ok((authority.lab_id, authority.principal_user_id))
    }

    async fn authorize_run_caller(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        action: LabAction,
    ) -> Result<(RunGateIdentity, Uuid), ApplicationError> {
        let identity = self
            .application
            .store
            .get_run_gate_identity(run_id)
            .await
            .map_err(ApplicationError::known_from_store_error)?;
        let (_lab_id, user_id) = self
            .authorize_lab_caller(caller, Some(identity.lab_id), action)
            .await?;
        Ok((identity, user_id))
    }

    async fn authorize_runs_caller(
        &self,
        caller: &RunCaller,
        raw_run_ids: &[String],
    ) -> Result<Vec<Uuid>, ApplicationError> {
        if raw_run_ids.is_empty() {
            return Err(ApplicationError::known_invalid(
                "required",
                "run_ids",
                "At least one run_id is required",
            ));
        }
        if raw_run_ids.len() > MAX_METRIC_RUN_IDS {
            return Err(ApplicationError::known_invalid(
                "limit_exceeded",
                "run_ids",
                format!("At most {MAX_METRIC_RUN_IDS} run_ids may be queried at once"),
            ));
        }
        let mut run_ids = Vec::with_capacity(raw_run_ids.len());
        let mut seen = HashSet::with_capacity(raw_run_ids.len());
        for raw in raw_run_ids {
            let run_id = parse_uuid(raw, "run_ids")?;
            if seen.insert(run_id) {
                run_ids.push(run_id);
            }
        }
        self.application
            .authorize_run_reads(caller, &run_ids, LabReadAction::Runs)
            .await?;
        Ok(run_ids)
    }

    // -----------------------------------------------------------------------
    // Runs: list_runs, fail_run, delete_run
    // -----------------------------------------------------------------------

    pub(super) async fn handle_list_runs(
        &self,
        request: Request<pb::ListRunsRequest>,
    ) -> Result<Response<pb::ListRunsResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let session_id = parse_optional_uuid(body.session_id.as_deref(), "session_id")?;
        let statuses = body
            .status
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(parse_run_status_filter)
            .transpose()
            .map_err(application_status)?
            .into_iter()
            .collect::<Vec<_>>();
        let (lab_id, _user_id) = self
            .authorize_lab_caller(&caller, requested_lab_id, LabAction::ViewRuns)
            .await
            .map_err(application_status)?;
        let limit = if body.limit == 0 {
            50
        } else {
            i64::from(body.limit).clamp(1, 100)
        };
        let offset = i64::from(body.offset);
        let outcome = self
            .application
            .store
            .list_run_summaries(RunListFilter {
                principal_user_id: None,
                lab_id,
                experiment_id: None,
                launch_session_id: session_id,
                statuses,
                limit,
                offset,
            })
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        let total = u64::try_from(outcome.total.max(0)).unwrap_or(0);
        let has_more = offset.saturating_add(outcome.runs.len() as i64) < outcome.total;
        let runs = outcome
            .runs
            .into_iter()
            .map(|row| pb::RunSummary {
                run_id: row.run_id.to_string(),
                lab_id: row.lab_id.to_string(),
                run_number: u64::try_from(row.run_number.max(0)).unwrap_or(0),
                name: row.name,
                workflow_key: row.workflow_key,
                status: run_status(row.status),
                is_terminal: row.status.is_terminal(),
                session_id: row.launch_session_id.map(|id| id.to_string()),
                created_at: Some(timestamp(row.created_at)),
                started_at: row.started_at.map(timestamp),
                completed_at: row.completed_at.map(timestamp),
            })
            .collect();
        Ok(Response::new(pb::ListRunsResponse {
            runs,
            total,
            has_more,
        }))
    }

    pub(super) async fn handle_fail_run(
        &self,
        request: Request<pb::FailRunRequest>,
    ) -> Result<Response<pb::RunSnapshot>, Status> {
        let caller = self.authenticate(&request).await?;
        if matches!(
            caller,
            RunCaller::Action { .. } | RunCaller::ManagedAgent(_)
        ) {
            return Err(application_status(ApplicationError::known_forbidden(
                "FailRun requires a human user or external API key",
            )));
        }
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let message = body
            .error_message
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or("Run failed by user request")
            .to_string();
        let mutations = RunMutationApplication::new(
            self.application.store.clone(),
            self.application.runtime.clone(),
        );
        let snapshot = mutations
            .fail_run(
                &caller,
                run_id,
                Failure::known(FailureKind::Internal, "run_failed", message),
                &body.idempotency_key,
            )
            .await
            .map_err(application_status)?;
        Ok(Response::new(run_snapshot(snapshot)))
    }

    pub(super) async fn handle_delete_run(
        &self,
        request: Request<pb::DeleteRunRequest>,
    ) -> Result<Response<pb::DeleteRunResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        if !matches!(
            caller,
            RunCaller::Human { .. } | RunCaller::McpRepl(_) | RunCaller::ApiCredential(_)
        ) {
            return Err(application_status(ApplicationError::known_forbidden(
                "DeleteRun requires a human user or external API key",
            )));
        }
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let lab_id = parse_uuid(&body.lab_id, "lab_id").map_err(application_status)?;
        RunMutationApplication::new(
            self.application.store.clone(),
            self.application.runtime.clone(),
        )
        .delete_run(
            &caller,
            lab_id,
            RunDeletionSelector::Id(run_id),
            &body.idempotency_key,
        )
        .await
        .map_err(application_status)?;
        Ok(Response::new(pb::DeleteRunResponse {
            run_id: run_id.to_string(),
        }))
    }

    // -----------------------------------------------------------------------
    // Gates: create_gate, list_gates, get_gate, set_gate_budget, retire_gate,
    //        list_gate_firings
    // -----------------------------------------------------------------------

    pub(super) async fn handle_create_gate(
        &self,
        request: Request<pb::CreateGateRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        validate_idempotency_key(&body.idempotency_key).map_err(application_status)?;
        let definition = body.definition.ok_or_else(|| {
            application_status(ApplicationError::known_invalid(
                "required",
                "definition",
                "definition is required",
            ))
        })?;
        let principal = crate::session_api::principal(&caller);
        let gate = GateMutationApplication {
            state: &self.gate_route_state(),
            principal: &principal,
            run_id,
            command_id: &body.idempotency_key,
            cancellation: None,
        }
        .create(definition)
        .await
        .map_err(application_status)?;
        Ok(Response::new(
            gate_response(gate).map_err(application_status)?,
        ))
    }

    pub(super) async fn handle_list_gates(
        &self,
        request: Request<pb::ListGatesRequest>,
    ) -> Result<Response<pb::GateList>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        self.authorize_run_caller(&caller, run_id, LabAction::ViewGates)
            .await
            .map_err(application_status)?;
        let filter = if body.include_retired {
            athena_core_control_service::store::GateListFilter::All
        } else {
            athena_core_control_service::store::GateListFilter::NonRetired
        };
        let all_gates = self
            .application
            .store
            .list_gates(run_id, filter)
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        let total = all_gates.len() as u64;
        let offset = body.offset as usize;
        let page_iter = all_gates.into_iter().skip(offset);
        let page: Vec<_> = if body.limit > 0 {
            page_iter.take(body.limit as usize).collect()
        } else {
            page_iter.collect()
        };
        let has_more = (offset.saturating_add(page.len()) as u64) < total;
        let gates = page
            .into_iter()
            .map(gate_response)
            .collect::<Result<Vec<_>, _>>()
            .map_err(application_status)?;
        Ok(Response::new(pb::GateList {
            gates,
            total,
            has_more,
        }))
    }

    pub(super) async fn handle_get_gate(
        &self,
        request: Request<pb::GetGateRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let gate_id = parse_uuid(&body.gate_id, "gate_id").map_err(application_status)?;
        self.authorize_run_caller(&caller, run_id, LabAction::ViewGates)
            .await
            .map_err(application_status)?;
        let gate = browser_gate_for_run(&self.gate_route_state(), run_id, gate_id)
            .await
            .map_err(application_status)?;
        Ok(Response::new(
            gate_response(gate).map_err(application_status)?,
        ))
    }

    pub(super) async fn handle_set_gate_budget(
        &self,
        request: Request<pb::SetGateBudgetRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let gate_id = parse_uuid(&body.gate_id, "gate_id").map_err(application_status)?;
        validate_idempotency_key(&body.idempotency_key).map_err(application_status)?;
        let budget_pb = body.budget.ok_or_else(|| {
            application_status(ApplicationError::known_invalid(
                "required",
                "budget",
                "budget is required",
            ))
        })?;
        let budget = decode_gate_budget(budget_pb).map_err(application_status)?;
        let principal = crate::session_api::principal(&caller);
        let gate = GateMutationApplication {
            state: &self.gate_route_state(),
            principal: &principal,
            run_id,
            command_id: &body.idempotency_key,
            cancellation: None,
        }
        .set_budget(gate_id, budget)
        .await
        .map_err(application_status)?;
        Ok(Response::new(
            gate_response(gate).map_err(application_status)?,
        ))
    }

    pub(super) async fn handle_retire_gate(
        &self,
        request: Request<pb::RetireGateRequest>,
    ) -> Result<Response<pb::Gate>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let gate_id = parse_uuid(&body.gate_id, "gate_id").map_err(application_status)?;
        validate_idempotency_key(&body.idempotency_key).map_err(application_status)?;
        let principal = crate::session_api::principal(&caller);
        GateMutationApplication {
            state: &self.gate_route_state(),
            principal: &principal,
            run_id,
            command_id: &body.idempotency_key,
            cancellation: None,
        }
        .retire(gate_id)
        .await
        .map_err(application_status)?;
        let gate = self
            .application
            .store
            .get_gate(gate_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        Ok(Response::new(
            gate_response(gate).map_err(application_status)?,
        ))
    }

    pub(super) async fn handle_list_gate_firings(
        &self,
        request: Request<pb::ListGateFiringsRequest>,
    ) -> Result<Response<pb::GateFiringList>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        let gate_id = parse_uuid(&body.gate_id, "gate_id").map_err(application_status)?;
        let before_sequence = body
            .before_sequence
            .map(|value| {
                i64::try_from(value).map_err(|_| {
                    application_status(ApplicationError::known_invalid(
                        "invalid_range",
                        "before_sequence",
                        "before_sequence is out of range",
                    ))
                })
            })
            .transpose()?;
        let limit = (body.limit > 0).then(|| i64::from(body.limit));
        let (before_sequence, limit) =
            gate_firing_page(before_sequence, limit).map_err(application_status)?;
        self.authorize_run_caller(&caller, run_id, LabAction::ViewGates)
            .await
            .map_err(application_status)?;
        browser_gate_for_run(&self.gate_route_state(), run_id, gate_id)
            .await
            .map_err(application_status)?;
        let page = self
            .application
            .store
            .list_gate_firings(gate_id, before_sequence, limit)
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        Ok(Response::new(
            gate_firing_list_response(page).map_err(application_status)?,
        ))
    }

    // -----------------------------------------------------------------------
    // Metrics: list_metric_series, query_metric_points, get_latest_progress
    // -----------------------------------------------------------------------

    pub(super) async fn handle_list_metric_series(
        &self,
        request: Request<pb::ListMetricSeriesRequest>,
    ) -> Result<Response<pb::ListMetricSeriesResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_ids = self
            .authorize_runs_caller(&caller, &body.run_ids)
            .await
            .map_err(application_status)?;
        let metric_names = body
            .name
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .into_iter()
            .collect();
        let node_id = body
            .node_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let limit = if body.limit == 0 {
            100
        } else {
            i64::from(body.limit).clamp(1, 500)
        };
        let rows = self
            .application
            .store
            .list_metric_series(MetricSeriesListFilter {
                node_targets: None,
                run_ids,
                metric_names,
                node_id,
                after: None,
                limit,
            })
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        let series = rows
            .into_iter()
            .map(|row| pb::MetricSeriesItem {
                run_id: row.key.run_id.to_string(),
                node_id: row.key.node_id,
                name: row.key.name,
                point_count: u64::try_from(row.point_count.max(0)).unwrap_or(0),
                latest_value: row.latest.value.as_f64(),
                latest_step: row.latest.step.as_f64(),
                latest_at: Some(timestamp(row.latest.created_at)),
            })
            .collect();
        Ok(Response::new(pb::ListMetricSeriesResponse { series }))
    }

    pub(super) async fn handle_query_metric_points(
        &self,
        request: Request<pb::QueryMetricPointsRequest>,
    ) -> Result<Response<pb::QueryMetricPointsResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_ids = self
            .authorize_runs_caller(&caller, &body.run_ids)
            .await
            .map_err(application_status)?;
        let name = body.name.trim().to_string();
        if name.is_empty() {
            return Err(application_status(ApplicationError::known_invalid(
                "required",
                "name",
                "metric name is required",
            )));
        }
        let node_id = body
            .node_id
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let limit = if body.limit == 0 {
            1000
        } else {
            (body.limit as usize).clamp(1, 10_000)
        };
        if body.min_step.is_some_and(|step| !step.is_finite())
            || body.max_step.is_some_and(|step| !step.is_finite())
            || matches!((body.min_step, body.max_step), (Some(min), Some(max)) if min > max)
        {
            return Err(application_status(ApplicationError::known_invalid(
                "invalid_step_range",
                "min_step",
                "metric step bounds must be finite and ordered",
            )));
        }
        let page = query_run_events(
            &self.application.store,
            &self.application.event_cursor_secret,
            RunEventQuery {
                run_ids,
                event_types: vec!["metric".to_string()],
                event_name: Some(name.clone()),
                node_id: node_id.clone(),
                node_id_exact: node_id.is_some(),
                metric_steps: MetricStepRange {
                    min: body.min_step,
                    max: body.max_step,
                },
                direction: RunEventQueryDirection::Forward,
                limit,
                cursor: body.page_token,
            },
        )
        .await
        .map_err(crate::run_api::application::run_event_query_error)
        .map_err(application_status)?;
        let mut points = Vec::with_capacity(page.events.len());
        for event in page.events {
            let metric = crate::events::metrics::metric_payload(&event.payload)
                .map_err(application_status)?;
            points.push(pb::MetricPointItem {
                run_id: event.run_id.to_string(),
                node_id: event.node_id,
                name: event.event_name.unwrap_or_else(|| name.clone()),
                value: metric.value,
                step: metric.step,
                created_at: Some(timestamp(event.created_at)),
            });
        }
        Ok(Response::new(pb::QueryMetricPointsResponse {
            points,
            truncated: page.has_more,
            next_page_token: page.next_cursor,
        }))
    }

    pub(super) async fn handle_get_latest_progress(
        &self,
        request: Request<pb::GetLatestProgressRequest>,
    ) -> Result<Response<pb::GetLatestProgressResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let run_id = parse_uuid(&body.run_id, "run_id").map_err(application_status)?;
        self.application
            .authorize_run_reads(&caller, &[run_id], LabReadAction::Runs)
            .await
            .map_err(application_status)?;
        let node_filter = body
            .node_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let rows = self
            .application
            .store
            .latest_progress(run_id)
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        let progress = rows
            .into_iter()
            .filter(|row| node_filter.is_none_or(|target| row.node_id == target))
            .map(|row| pb::NodeProgressItem {
                run_id: run_id.to_string(),
                node_id: Some(row.node_id),
                current: row
                    .current
                    .as_u64()
                    .or_else(|| row.current.as_i64().and_then(|v| u64::try_from(v).ok()))
                    .unwrap_or(0),
                total: row
                    .total
                    .as_u64()
                    .or_else(|| row.total.as_i64().and_then(|v| u64::try_from(v).ok()))
                    .unwrap_or(0),
                message: row.message.as_str().map(str::to_string),
                updated_at: Some(timestamp(row.created_at)),
            })
            .collect();
        Ok(Response::new(pb::GetLatestProgressResponse { progress }))
    }

    // -----------------------------------------------------------------------
    // Artifacts: list_artifacts, get_artifact_metadata, get_artifact_lineage,
    //            acquire_artifact_download
    // -----------------------------------------------------------------------

    pub(super) async fn handle_list_artifacts(
        &self,
        request: Request<pb::ListArtifactsRequest>,
    ) -> Result<Response<pb::ListArtifactsResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let run_id = parse_optional_uuid(body.run_id.as_deref(), "run_id")?;
        let (lab_id, _user_id) = self
            .authorize_lab_caller(&caller, requested_lab_id, LabAction::ViewArtifacts)
            .await
            .map_err(application_status)?;
        let limit = if body.limit == 0 {
            100
        } else {
            i64::from(body.limit).clamp(1, 1000)
        };
        let offset = i64::from(body.offset);
        let filters = ArtifactFilters {
            kind: body
                .kind
                .map(|kind| kind.trim().to_owned())
                .filter(|kind| !kind.is_empty()),
            lab_id,
            run_ids: run_id.into_iter().collect(),
            node_id: body
                .node_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            mime_type: None,
            tags: Vec::new(),
            content_hash: None,
            name_pattern: body
                .query
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            sort: ArtifactSort::default(),
            limit,
            offset,
        };
        let (rows, total, has_more) = query_artifacts(&self.artifacts_read_state(), &filters)
            .await
            .map_err(application_status)?;
        let artifacts = rows.into_iter().map(project_lab_artifact).collect();
        Ok(Response::new(pb::ListArtifactsResponse {
            artifacts,
            total: u64::try_from(total.max(0)).unwrap_or(0),
            has_more,
        }))
    }

    pub(super) async fn handle_get_artifact_metadata(
        &self,
        request: Request<pb::GetArtifactMetadataRequest>,
    ) -> Result<Response<pb::LabArtifact>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let artifact_id = parse_optional_uuid(body.artifact_id.as_deref(), "artifact_id")?;
        let content_hash = body
            .content_hash
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let row = match (artifact_id, content_hash) {
            (Some(artifact_id), None) => {
                let row = load_artifact_row(self.application.store.pool(), artifact_id)
                    .await
                    .map_err(StoreError::from)
                    .map_err(ApplicationError::known_from_store_error)
                    .map_err(application_status)?
                    .ok_or_else(|| {
                        application_status(ApplicationError::known_not_found(
                            "Artifact",
                            artifact_id,
                        ))
                    })?;
                if requested_lab_id.is_some_and(|lab_id| lab_id != row.lab_id) {
                    return Err(application_status(ApplicationError::known_not_found(
                        "Artifact",
                        artifact_id,
                    )));
                }
                self.authorize_lab_caller(&caller, Some(row.lab_id), LabAction::ViewArtifacts)
                    .await
                    .map_err(application_status)?;
                row
            }
            (None, Some(hash)) => {
                let (lab_id, _user_id) = self
                    .authorize_lab_caller(&caller, requested_lab_id, LabAction::ViewArtifacts)
                    .await
                    .map_err(application_status)?;
                load_artifact_by_hash(self.application.store.pool(), lab_id, &hash)
                    .await
                    .map_err(StoreError::from)
                    .map_err(ApplicationError::known_from_store_error)
                    .map_err(application_status)?
                    .ok_or_else(|| {
                        application_status(ApplicationError::known_missing(
                            "artifact_not_found",
                            "Artifact not found",
                        ))
                    })?
            }
            _ => {
                return Err(application_status(ApplicationError::known_invalid(
                    "invalid_selector",
                    "artifact_id",
                    "Supply exactly one of artifact_id or content_hash",
                )));
            }
        };
        Ok(Response::new(project_lab_artifact(row)))
    }

    pub(super) async fn handle_get_artifact_lineage(
        &self,
        request: Request<pb::GetArtifactLineageRequest>,
    ) -> Result<Response<pb::GetArtifactLineageResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let artifact_id =
            parse_uuid(&body.artifact_id, "artifact_id").map_err(application_status)?;
        let lineage =
            artifact_lineage::get_artifact_lineage(self.application.store.pool(), artifact_id)
                .await
                .map_err(ApplicationError::known_from_store_error)
                .map_err(application_status)?
                .ok_or_else(|| {
                    application_status(ApplicationError::known_not_found("Artifact", artifact_id))
                })?;
        if requested_lab_id.is_some_and(|lab_id| lab_id != lineage.lab_id) {
            return Err(application_status(ApplicationError::known_not_found(
                "Artifact",
                artifact_id,
            )));
        }
        self.authorize_lab_caller(&caller, Some(lineage.lab_id), LabAction::ViewArtifacts)
            .await
            .map_err(application_status)?;
        let root_row = load_artifact_row(self.application.store.pool(), artifact_id)
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?
            .ok_or_else(|| {
                application_status(ApplicationError::known_not_found("Artifact", artifact_id))
            })?;
        let lab_id = lineage.lab_id;
        let mut edges = Vec::with_capacity(lineage.inputs.len() + lineage.outputs.len());
        let mut upstream = Vec::with_capacity(lineage.inputs.len());
        for input in lineage.inputs {
            edges.push(pb::ArtifactLineageEdge {
                source_artifact_id: input.id.to_string(),
                target_artifact_id: artifact_id.to_string(),
                run_id: root_row.run_id.map(|id| id.to_string()),
                node_id: root_row.node_id.clone(),
                relation: "input".to_string(),
            });
            upstream.push(project_lineage_node(lab_id, input));
        }
        let mut downstream = Vec::with_capacity(lineage.outputs.len());
        for output in lineage.outputs {
            edges.push(pb::ArtifactLineageEdge {
                source_artifact_id: artifact_id.to_string(),
                target_artifact_id: output.id.to_string(),
                run_id: output.run_id.map(|id| id.to_string()),
                node_id: output.node_id.clone(),
                relation: "output".to_string(),
            });
            downstream.push(project_lineage_node(lab_id, output));
        }
        Ok(Response::new(pb::GetArtifactLineageResponse {
            artifact: Some(project_lab_artifact(root_row)),
            upstream,
            downstream,
            edges,
        }))
    }

    pub(super) async fn handle_acquire_artifact_download(
        &self,
        request: Request<pb::AcquireArtifactDownloadRequest>,
    ) -> Result<Response<value_pb::TransferCapability>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let artifact_id =
            parse_uuid(&body.artifact_id, "artifact_id").map_err(application_status)?;
        let row = load_artifact_row(self.application.store.pool(), artifact_id)
            .await
            .map_err(StoreError::from)
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?
            .ok_or_else(|| {
                application_status(ApplicationError::known_not_found("Artifact", artifact_id))
            })?;
        if requested_lab_id.is_some_and(|lab_id| lab_id != row.lab_id) {
            return Err(application_status(ApplicationError::known_not_found(
                "Artifact",
                artifact_id,
            )));
        }
        self.authorize_lab_caller(&caller, Some(row.lab_id), LabAction::ViewArtifacts)
            .await
            .map_err(application_status)?;
        let content_hash = row.content_hash.ok_or_else(|| {
            application_status(ApplicationError::known_failed_precondition(
                "artifact_not_managed",
                "Artifact does not have managed downloadable bytes",
            ))
        })?;
        let expires_in =
            crate::data_plane::artifact_download_url_expires_seconds(&self.application.data_plane);
        let key = athena_data_plane::managed_blob_key(&row.lab_id.to_string(), &content_hash);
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
                %artifact_id,
                "Artifact download capability could not be signed"
            );
            let error = if status == StatusCode::SERVICE_UNAVAILABLE {
                ApplicationError::known_unavailable(
                    "data_access_unavailable",
                    "Artifact data access is unavailable",
                )
            } else {
                ApplicationError::known(
                    FailureKind::Internal,
                    "data_access_unavailable",
                    "Artifact data access is unavailable",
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

    // -----------------------------------------------------------------------
    // Notes: list_notes, get_note, save_note, delete_note, list_note_history,
    //        get_note_graph, list_note_namespaces
    // -----------------------------------------------------------------------

    pub(super) async fn handle_list_notes(
        &self,
        request: Request<pb::ListNotesRequest>,
    ) -> Result<Response<pb::ListNotesResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let (lab_id, reader) = self
            .note_reader(&caller, requested_lab_id)
            .await
            .map_err(application_status)?;
        let query = NoteQuery {
            query: body.query,
            namespaces: body.namespaces,
            limit: (body.limit > 0).then_some(body.limit),
            cursor: body.cursor,
            ..Default::default()
        };
        let page = reader
            .list_notes(query)
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        Ok(Response::new(pb::ListNotesResponse {
            notes: page
                .notes
                .into_iter()
                .map(|note| project_note_preview(lab_id, note))
                .collect(),
            next_cursor: page.next_cursor,
        }))
    }

    pub(super) async fn handle_get_note(
        &self,
        request: Request<pb::GetNoteRequest>,
    ) -> Result<Response<pb::NoteRecord>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let note_id = parse_uuid(&body.note_id, "note_id").map_err(application_status)?;
        let (_, reader) = self
            .note_reader(&caller, requested_lab_id)
            .await
            .map_err(application_status)?;
        let revision = body.revision.map(i64::from);
        let note = reader
            .get_note(note_id, revision)
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        Ok(Response::new(project_note(note)))
    }

    pub(super) async fn handle_save_note(
        &self,
        request: Request<pb::SaveNoteRequest>,
    ) -> Result<Response<pb::NoteRecord>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let note_id = parse_optional_uuid(body.note_id.as_deref(), "note_id")?;
        let principal = crate::session_api::principal(&caller);
        let lab_id = self
            .resolve_note_lab_id(&principal, requested_lab_id)
            .await
            .map_err(application_status)?;
        let save = SaveNote {
            note_id,
            title: body.title,
            body: body.body,
            namespace: body.namespace,
        };
        let note = self
            .application
            .store
            .save_note_as(
                &self.application.reference_urls,
                lab_id,
                save,
                athena_core_control_service::store::notes::NoteWriter::Sdk {
                    caller: &principal,
                    key: &body.idempotency_key,
                },
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)
            .map_err(application_status)?;
        crate::notes::publish_notes_invalidated(&self.application.runtime, lab_id, note.id);
        Ok(Response::new(project_note(note)))
    }

    pub(super) async fn handle_delete_note(
        &self,
        request: Request<pb::DeleteNoteRequest>,
    ) -> Result<Response<pb::DeleteNoteResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let note_id = parse_uuid(&body.note_id, "note_id").map_err(application_status)?;
        let principal = crate::session_api::principal(&caller);
        let lab_id = self
            .resolve_note_lab_id(&principal, requested_lab_id)
            .await
            .map_err(application_status)?;
        self.application
            .store
            .delete_note_as(
                lab_id,
                note_id,
                athena_core_control_service::store::notes::NoteWriter::Sdk {
                    caller: &principal,
                    key: &body.idempotency_key,
                },
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)
            .map_err(application_status)?;
        crate::notes::publish_notes_invalidated(&self.application.runtime, lab_id, note_id);
        Ok(Response::new(pb::DeleteNoteResponse {
            note_id: note_id.to_string(),
        }))
    }

    pub(super) async fn handle_list_note_history(
        &self,
        request: Request<pb::ListNoteHistoryRequest>,
    ) -> Result<Response<pb::ListNoteHistoryResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let note_id = parse_uuid(&body.note_id, "note_id").map_err(application_status)?;
        let (_, reader) = self
            .note_reader(&caller, requested_lab_id)
            .await
            .map_err(application_status)?;
        let page = reader
            .note_history(note_id, body.cursor, (body.limit > 0).then_some(body.limit))
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        Ok(Response::new(pb::ListNoteHistoryResponse {
            revisions: page
                .revisions
                .into_iter()
                .map(|rev| pb::NoteRevisionSummary {
                    note_id: note_id.to_string(),
                    revision: u32::try_from(rev.revision.max(0)).unwrap_or(u32::MAX),
                    title: rev.title,
                    namespace: page.namespace.clone(),
                    edited_by: Some(rev.edited_by_user_id.to_string()),
                    created_at: Some(timestamp(rev.created_at)),
                })
                .collect(),
            next_cursor: page.next_cursor,
        }))
    }

    pub(super) async fn handle_get_note_graph(
        &self,
        request: Request<pb::GetNoteGraphRequest>,
    ) -> Result<Response<pb::GetNoteGraphResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let (lab_id, reader) = self
            .note_reader(&caller, requested_lab_id)
            .await
            .map_err(application_status)?;
        let graph = reader
            .note_graph(NoteGraphQuery {
                query: None,
                principal_user_id: None,
                namespaces: body.namespaces,
                limit: None,
            })
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        let nodes = graph
            .nodes
            .into_iter()
            .map(|node| pb::NoteGraphNode {
                note_id: node.id.to_string(),
                lab_id: lab_id.to_string(),
                title: node.title,
                namespace: node.namespace,
            })
            .collect();
        let edges = graph
            .edges
            .into_iter()
            .map(|edge| pb::NoteGraphEdge {
                source_note_id: edge.source.to_string(),
                target_kind: "note".to_string(),
                target_id: edge.target.to_string(),
            })
            .collect();
        Ok(Response::new(pb::GetNoteGraphResponse {
            nodes,
            edges,
            partial: graph.partial,
        }))
    }

    pub(super) async fn handle_list_note_namespaces(
        &self,
        request: Request<pb::ListNoteNamespacesRequest>,
    ) -> Result<Response<pb::ListNoteNamespacesResponse>, Status> {
        let caller = self.authenticate(&request).await?;
        let body = request.into_inner();
        let requested_lab_id = parse_optional_uuid(body.lab_id.as_deref(), "lab_id")?;
        let (_, reader) = self
            .note_reader(&caller, requested_lab_id)
            .await
            .map_err(application_status)?;
        let namespaces = reader
            .list_note_namespaces()
            .await
            .map_err(ApplicationError::known_from_store_error)
            .map_err(application_status)?;
        Ok(Response::new(pb::ListNoteNamespacesResponse { namespaces }))
    }
}
