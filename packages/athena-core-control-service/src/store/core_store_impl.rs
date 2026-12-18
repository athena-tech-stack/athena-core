use super::*;

impl PgCoreControlStore {
    pub async fn health(&self) -> Result<bool, StoreError> {
        run_lifecycle::health(&self.pool).await
    }

    pub async fn revoke_compute_endpoint_runtime_credentials(
        &self,
        compute_endpoint_id: Uuid,
        preserve_token_ids: Vec<Uuid>,
        preserve_refresh_token_ids: Vec<Uuid>,
        revoke_refresh_tokens: bool,
    ) -> Result<Vec<Uuid>, StoreError> {
        compute_endpoint_lifecycle::revoke_compute_endpoint_runtime_credentials(
            &self.pool,
            compute_endpoint_id,
            &preserve_token_ids,
            &preserve_refresh_token_ids,
            revoke_refresh_tokens,
        )
        .await
    }

    pub async fn revoke_compute_endpoint_credential_set(
        &self,
        token_ids: Vec<Uuid>,
        refresh_token_ids: Vec<Uuid>,
    ) -> Result<Vec<Uuid>, StoreError> {
        compute_endpoint_lifecycle::revoke_compute_endpoint_credential_set(
            &self.pool,
            &token_ids,
            &refresh_token_ids,
        )
        .await
    }

    pub async fn teardown_compute_endpoint_connection(
        &self,
        command: ComputeEndpointConnectionTeardown,
    ) -> Result<Option<ComputeEndpointLifecycleOutcome>, StoreError> {
        compute_endpoint_lifecycle::teardown_compute_endpoint_connection(&self.pool, command).await
    }

    pub async fn disconnect_compute_endpoint_generation(
        &self,
        command: ComputeEndpointGenerationDisconnect,
    ) -> Result<Option<ComputeEndpointLifecycleOutcome>, StoreError> {
        compute_endpoint_lifecycle::disconnect_compute_endpoint_generation(&self.pool, command)
            .await
    }

    pub async fn expire_stale_compute_endpoint_runtime_leases(
        &self,
        observed_at: DateTime<Utc>,
    ) -> Result<Vec<ComputeEndpointLifecycleOutcome>, StoreError> {
        compute_endpoint_lifecycle::expire_stale_compute_endpoint_runtime_leases(
            &self.pool,
            observed_at,
        )
        .await
    }

    pub async fn apply_compute_endpoint_status_heartbeat(
        &self,
        command: authoring_context::ApplyComputeEndpointHeartbeat,
    ) -> Result<authoring_context::ApplyComputeEndpointHeartbeatOutcome, StoreError> {
        authoring_context::apply_compute_endpoint_status_heartbeat(&self.pool, command).await
    }

    pub async fn apply_compute_endpoint_topology(
        &self,
        command: authoring_context::ApplyComputeEndpointTopology,
    ) -> Result<authoring_context::ComputeEndpointTopologyOutcome, StoreError> {
        authoring_context::apply_compute_endpoint_topology(&self.pool, command).await
    }

    pub async fn ingest_user_message(
        &self,
        command: session_ingress::IngestUserMessage,
    ) -> Result<session_ingress::IngestUserMessageOutcome, StoreError> {
        session_ingress::ingest_user_message(&self.pool, self.authorization(), command).await
    }

    pub async fn ingest_manual_response(
        &self,
        command: session_ingress::IngestManualResponse,
    ) -> Result<session_ingress::IngestManualResponseOutcome, StoreError> {
        session_ingress::ingest_manual_response(&self.pool, self.authorization(), command).await
    }

    pub async fn ingest_interrupt(
        &self,
        command: session_ingress::IngestInterrupt,
    ) -> Result<session_ingress::IngestInterruptOutcome, StoreError> {
        session_ingress::ingest_interrupt(&self.pool, self.authorization(), command).await
    }

    pub async fn request_run_kill(
        &self,
        request_id: &str,
        run_id: Uuid,
    ) -> Result<RunKillOutcome, StoreError> {
        run_kill::request_run_kill(&self.pool, request_id, run_id).await
    }

    pub async fn advance_run_cancellation(
        &self,
        run_id: Uuid,
    ) -> Result<(bool, Option<RunLiveNotification>), StoreError> {
        run_kill::advance_run_cancellation(&self.pool, self.run_mutation_authority, run_id).await
    }

    pub async fn request_node_kill(
        &self,
        request_id: &str,
        run_id: Uuid,
        node_ids: Vec<String>,
    ) -> Result<NodeKillOutcome, StoreError> {
        run_kill::request_node_kill(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            run_id,
            node_ids,
        )
        .await
    }

    pub async fn finalize_terminal_payload_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        complete_success: bool,
        scan: &TerminalPayloadScan,
    ) -> Result<TerminalPayloadCompletionOutcome, StoreError> {
        run_kill::finalize_terminal_payload_run(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            run_id,
            complete_success,
            scan,
        )
        .await
    }

    pub async fn get_run_provenance(&self, run_id: Uuid) -> Result<RunProvenanceRead, StoreError> {
        run_projections::get_run_provenance(&self.pool, run_id).await
    }

    pub async fn get_run_control_state(
        &self,
        run_id: Uuid,
    ) -> Result<RunControlStateRead, StoreError> {
        run_inspection::get_run_control_state(&self.pool, run_id).await
    }

    pub async fn get_run_detail_base(&self, run_id: Uuid) -> Result<RunDetailBaseRead, StoreError> {
        run_inspection::get_run_detail_base(&self.pool, run_id).await
    }

    pub async fn get_run_receipt(&self, run_id: Uuid) -> Result<RunReceiptRow, StoreError> {
        run_inspection::get_run_receipt(&self.pool, run_id).await
    }

    pub async fn get_run_overview(
        &self,
        run_id: Uuid,
    ) -> Result<RunOverviewProjectionRow, StoreError> {
        run_inspection::get_run_overview(&self.pool, run_id).await
    }

    pub async fn get_run_node_artifacts(
        &self,
        run_id: Uuid,
        node_id: &str,
    ) -> Result<Vec<RunNodeArtifactRow>, StoreError> {
        run_inspection::get_run_node_artifacts(&self.pool, run_id, node_id).await
    }

    pub async fn get_run_attempt_io(
        &self,
        run_id: Uuid,
        attempt_id: Uuid,
    ) -> Result<RunAttemptIoRead, StoreError> {
        run_inspection::get_run_attempt_io(&self.pool, run_id, attempt_id).await
    }

    pub async fn get_run_browser_detail(
        &self,
        run_id: Uuid,
    ) -> Result<RunBrowserDetailRead, StoreError> {
        run_inspection::get_run_browser_detail(&self.pool, run_id).await
    }

    pub async fn get_run_attempts(
        &self,
        run_id: Uuid,
    ) -> Result<RunAttemptsProjectionRow, StoreError> {
        run_inspection::get_run_attempts(&self.pool, run_id).await
    }

    pub async fn get_run_diagnostics(&self, run_id: Uuid) -> Result<RunDiagnosticsRow, StoreError> {
        run_inspection::get_run_diagnostics(&self.pool, run_id).await
    }

    pub async fn get_run_child_graph(
        &self,
        run_id: Uuid,
        parent_id: Uuid,
    ) -> Result<RunChildGraphInspection, StoreError> {
        run_inspection::get_run_child_graph(&self.pool, run_id, parent_id).await
    }

    pub async fn get_run_attempt_inspection(
        &self,
        run_id: Uuid,
        attempt_id: Uuid,
    ) -> Result<RunAttemptInspection, StoreError> {
        run_inspection::get_run_attempt_inspection(&self.pool, run_id, attempt_id).await
    }

    pub async fn get_run_attempt_node_id(
        &self,
        run_id: Uuid,
        attempt_id: Uuid,
    ) -> Result<String, StoreError> {
        sqlx::query_scalar!(
            "SELECT node_id FROM execution_attempts WHERE id = $1 AND run_id = $2",
            attempt_id,
            run_id
        )
        .fetch_optional(&self.pool)
        .await?
        .ok_or(StoreError::NotFound {
            entity: "Attempt",
            id: attempt_id,
        })
    }

    pub async fn get_run_inspection_plan(
        &self,
        run_id: Uuid,
    ) -> Result<RunInspectionPlan, StoreError> {
        run_inspection::get_run_inspection_plan(&self.pool, run_id).await
    }

    pub async fn get_run_inspection_profile(
        &self,
        run_id: Uuid,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        run_inspection::get_run_inspection_profile(&self.pool, run_id).await
    }

    pub async fn list_run_attempt_summaries(
        &self,
        filter: RunAttemptSummaryFilter,
    ) -> Result<RunAttemptSummaryPage, StoreError> {
        run_inspection::list_run_attempt_summaries(&self.pool, filter).await
    }

    pub async fn get_run_browser_inspection(
        &self,
        run_id: Uuid,
    ) -> Result<RunBrowserProjectionRow, StoreError> {
        run_projections::get_run_browser_inspection(&self.pool, run_id).await
    }

    pub async fn get_authoring_context_seed_branch(
        &self,
        context_id: Uuid,
        lab_id: Uuid,
        workspace_id: Uuid,
        repo_id: &str,
        branch_name: &str,
    ) -> Result<Option<String>, StoreError> {
        run_projections::get_authoring_context_seed_branch(
            &self.pool,
            context_id,
            lab_id,
            workspace_id,
            repo_id,
            branch_name,
        )
        .await
    }

    pub async fn get_run_api_snapshots(
        &self,
        run_ids: &[Uuid],
    ) -> Result<Vec<RunApiSnapshotRow>, StoreError> {
        run_api_projections::get_run_api_snapshots(&self.pool, run_ids).await
    }

    pub async fn get_run_api_snapshot(
        &self,
        run_id: Uuid,
    ) -> Result<RunApiSnapshotRow, StoreError> {
        run_api_projections::get_run_api_snapshot(&self.pool, run_id).await
    }

    pub async fn get_run_api_outputs(
        &self,
        run_id: Uuid,
        selection: RunOutputSelection,
    ) -> Result<RunApiOutputPageRow, StoreError> {
        run_api_projections::get_run_api_outputs(&self.pool, run_id, selection).await
    }

    pub async fn get_run_api_metric(
        &self,
        run_id: Uuid,
        metric_name: &str,
    ) -> Result<RunApiMetricProjectionRow, StoreError> {
        run_api_projections::get_run_api_metric(&self.pool, run_id, metric_name).await
    }

    pub async fn get_engine_session_projection(
        &self,
        session_id: Uuid,
        transcript_id: Uuid,
    ) -> Result<EngineSessionProjectionRow, StoreError> {
        run_projections::get_engine_session_projection(&self.pool, session_id, transcript_id).await
    }

    pub async fn list_stale_preparing_runs(
        &self,
        max_idle_seconds: i64,
    ) -> Result<Vec<Uuid>, StoreError> {
        run_projections::list_stale_preparing_runs(&self.pool, max_idle_seconds).await
    }

    pub async fn count_active_runs_for_quota(&self, team_id: Uuid) -> Result<i64, StoreError> {
        run_lifecycle::count_active_runs_for_quota(&self.pool, team_id).await
    }

    pub async fn count_runs_by_lab(
        &self,
        lab_ids: &[Uuid],
    ) -> Result<Vec<RunCountByLabRow>, StoreError> {
        run_lifecycle::count_runs_by_lab(&self.pool, lab_ids).await
    }

    pub async fn count_events_by_lab(
        &self,
        lab_ids: &[Uuid],
    ) -> Result<Vec<EventCountByLabRow>, StoreError> {
        events::count_events_by_lab(&self.pool, lab_ids).await
    }

    pub async fn count_events_for_run(
        &self,
        run_id: Uuid,
        event_types: &[String],
    ) -> Result<i64, StoreError> {
        events::count_events_for_run(&self.pool, run_id, event_types).await
    }

    pub async fn count_events(&self, filter: EventCountFilter) -> Result<i64, StoreError> {
        events::count_events(&self.pool, filter).await
    }

    pub async fn get_run_event_high_waters(
        &self,
        run_ids: &[Uuid],
    ) -> Result<Vec<RunEventHighWater>, StoreError> {
        events::get_run_event_high_waters(&self.pool, run_ids).await
    }

    pub async fn list_events(
        &self,
        filter: EventQueryFilter,
    ) -> Result<Vec<EventProjectionRow>, StoreError> {
        events::list_events(&self.pool, filter).await
    }

    pub async fn capture_and_seal_run_event_delivery(
        &self,
        run_ids: &[Uuid],
        limit: i64,
    ) -> Result<RunEventDeliverySealOutcome, StoreError> {
        events::capture_and_seal_run_event_delivery(&self.pool, run_ids, limit).await
    }

    pub async fn list_delivered_events(
        &self,
        filter: EventQueryFilter,
    ) -> Result<Vec<DeliveredEventProjectionRow>, StoreError> {
        events::list_delivered_events(&self.pool, filter).await
    }

    pub async fn get_event(&self, event_id: i64) -> Result<Option<EventProjectionRow>, StoreError> {
        events::get_event(&self.pool, event_id).await
    }

    pub async fn latest_progress(
        &self,
        run_id: Uuid,
    ) -> Result<Vec<LatestProgressProjectionRow>, StoreError> {
        events::latest_progress(&self.pool, run_id).await
    }

    pub async fn list_metric_series(
        &self,
        filter: MetricSeriesListFilter,
    ) -> Result<Vec<MetricSeriesProjectionRow>, StoreError> {
        events::list_metric_series(&self.pool, filter).await
    }

    pub async fn sample_metric_points(
        &self,
        series: MetricSeriesKey,
        snapshot_upper: i64,
        max_points: i64,
    ) -> Result<SampledMetricPointsProjection, StoreError> {
        events::sample_metric_points(&self.pool, series, snapshot_upper, max_points).await
    }

    pub async fn append_event(
        &self,
        request_id: &str,
        event: EventAppend,
    ) -> Result<EventAppendOutcome, StoreError> {
        events::append_event(&self.pool, request_id, event).await
    }

    pub async fn append_action_event(
        &self,
        event: ActionEventAppend,
    ) -> Result<ActionEventAppendOutcome, StoreError> {
        events::append_action_event(&self.pool, event).await
    }

    pub async fn resolve_run_numbers(
        &self,
        lab_id: Uuid,
        run_numbers: &[i32],
    ) -> Result<Vec<RunNumberResolutionRow>, StoreError> {
        run_lifecycle::resolve_run_numbers(&self.pool, lab_id, run_numbers).await
    }

    pub async fn list_run_summaries(
        &self,
        filter: RunListFilter,
    ) -> Result<RunSummaryListOutcome, StoreError> {
        run_summaries::list_run_summaries(&self.pool, filter).await
    }

    pub async fn apply_map_expansion_batch(
        &self,
        request_id: &str,
        expansion: AttemptExpansionApply,
        batch: MapExpansionBatch,
    ) -> Result<AttemptExpansionOutcome, StoreError> {
        attempt_creation::apply_map_expansion_batch(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            expansion,
            batch,
        )
        .await
    }

    pub async fn list_map_expansion_items(
        &self,
        parent_attempt_id: Uuid,
        after_index: Option<u64>,
        limit: i64,
    ) -> Result<Vec<athena_core_control::AttemptMapExpansionItem>, StoreError> {
        map_items::list_map_expansion_items(&self.pool, parent_attempt_id, after_index, limit).await
    }

    pub async fn map_expansion_item_for_child(
        &self,
        parent_attempt_id: Uuid,
        node_id: &str,
    ) -> Result<athena_core_control::AttemptMapExpansionItem, StoreError> {
        map_items::map_expansion_item_for_child(&self.pool, parent_attempt_id, node_id).await
    }

    pub async fn is_allowed_failure_terminal_attempt(
        &self,
        run_id: Uuid,
        node_id: &str,
    ) -> Result<bool, StoreError> {
        attempts::is_allowed_failure_terminal_attempt(&self.pool, run_id, node_id).await
    }

    pub async fn map_item_has_unhandled_failure(
        &self,
        run_id: Uuid,
        child_node_ids: &[String],
    ) -> Result<bool, StoreError> {
        attempts::map_item_has_unhandled_failure(&self.pool, run_id, child_node_ids).await
    }

    pub async fn apply_attempt_expansion(
        &self,
        request_id: &str,
        expansion: AttemptExpansionApply,
    ) -> Result<AttemptExpansionOutcome, StoreError> {
        attempt_creation::apply_attempt_expansion(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            expansion,
        )
        .await
    }

    pub async fn transition_attempt_status(
        &self,
        request_id: &str,
        run_id: Uuid,
        node_id: &str,
        attempt_number: u32,
        expected_status: AttemptStatus,
        new_status: AttemptStatus,
        update: AttemptStatusUpdate,
    ) -> Result<AttemptTransitionOutcome, StoreError> {
        attempt_transitions::transition_attempt_status(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            run_id,
            node_id,
            attempt_number,
            expected_status,
            new_status,
            update,
        )
        .await
    }

    pub async fn mark_attempt_context_pending(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        error_message: String,
    ) -> Result<AttemptContextPendingOutcome, StoreError> {
        attempt_transitions::mark_attempt_context_pending(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
            error_message,
        )
        .await
    }

    pub async fn list_run_attempts(
        &self,
        run_id: Uuid,
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempts::list_run_attempts(&self.pool, run_id).await
    }

    pub async fn get_run_attempts_by_node_ids(
        &self,
        run_id: Uuid,
        node_ids: &[String],
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempts::get_run_attempts_by_node_ids(&self.pool, run_id, node_ids).await
    }

    pub async fn attempt_required_output_names(
        &self,
        attempt: &AttemptProjectionRow,
    ) -> Result<Vec<String>, StoreError> {
        attempt_output_contract::required_output_names(&self.pool, attempt).await
    }

    pub async fn runtime_call_has_unfinished_attempts(
        &self,
        runtime_call_id: Uuid,
    ) -> Result<bool, StoreError> {
        attempts::runtime_call_has_unfinished_attempts(&self.pool, runtime_call_id).await
    }

    pub async fn list_cancelable_runtime_call_nodes(
        &self,
        runtime_call_id: Uuid,
    ) -> Result<Vec<String>, StoreError> {
        attempts::list_cancelable_runtime_call_nodes(&self.pool, runtime_call_id).await
    }

    pub async fn list_run_tick_attempts(
        &self,
        run_id: Uuid,
        after: Option<Uuid>,
        limit: i64,
    ) -> Result<RunTickAttemptPage, StoreError> {
        attempts::list_run_tick_attempts(&self.pool, run_id, after, limit).await
    }

    pub async fn find_run_execution_state(
        &self,
        run_id: Uuid,
    ) -> Result<Option<RunExecutionState>, StoreError> {
        run_projections::find_run_execution_state(&self.pool, run_id).await
    }

    pub async fn get_run_execution_read(
        &self,
        run_id: Uuid,
    ) -> Result<RunExecutionRead, StoreError> {
        run_projections::get_run_execution_read(&self.pool, run_id).await
    }

    pub async fn leaf_dependency_closeout_for_attempt(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
    ) -> Result<LeafDependencyCloseoutDecision, StoreError> {
        attempts::leaf_dependency_closeout_for_attempt(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
        )
        .await
    }

    pub async fn expander_dependency_closeout_for_attempt(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
    ) -> Result<ExpanderDependencyCloseoutDecision, StoreError> {
        attempts::expander_dependency_closeout_for_attempt(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
        )
        .await
    }

    pub async fn expander_child_closeout_for_attempt(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
    ) -> Result<ExpanderChildCloseoutDecision, StoreError> {
        attempt_expander_closeout::expander_child_closeout_for_attempt(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
        )
        .await
    }

    pub async fn materialized_attempt_role_for_attempt(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        expected_role: MaterializedAttemptRole,
    ) -> Result<MaterializedAttemptRoleDecision, StoreError> {
        attempt_materialized_roles::materialized_attempt_role_for_attempt(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
            expected_role,
        )
        .await
    }

    pub async fn list_referenced_code_bundle_ids(&self) -> Result<Vec<Uuid>, StoreError> {
        run_lifecycle::list_referenced_code_bundle_ids(&self.pool).await
    }

    pub async fn get_attempt(
        &self,
        execution_attempt_id: Uuid,
    ) -> Result<AttemptProjectionRow, StoreError> {
        attempts::get_attempt(&self.pool, execution_attempt_id).await
    }

    pub async fn list_pending_placement_attempts(
        &self,
        compute_pool_id: Uuid,
        limit: Option<i64>,
        exclude_execution_attempt_ids: &[Uuid],
        eligible_backend: Option<&str>,
        exclude_run_ids: &[Uuid],
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempts::list_pending_placement_attempts(
            &self.pool,
            compute_pool_id,
            limit,
            exclude_execution_attempt_ids,
            eligible_backend,
            exclude_run_ids,
        )
        .await
    }

    pub async fn defer_pending_placement_attempts(
        &self,
        execution_attempt_ids: &[Uuid],
    ) -> Result<(), StoreError> {
        attempts::defer_pending_placement_attempts(&self.pool, execution_attempt_ids).await
    }

    pub async fn sweep_attempt_deadlines(
        &self,
        _request_id: &str,
        lab_id: Uuid,
        now: DateTime<Utc>,
        startup_grace_seconds: i32,
    ) -> Result<AttemptDeadlineSweepOutcome, StoreError> {
        attempt_deadlines::sweep_attempt_deadlines(&self.pool, lab_id, now, startup_grace_seconds)
            .await
    }

    pub async fn list_labs_due_for_attempt_reconciliation(
        &self,
        now: DateTime<Utc>,
        startup_grace_seconds: i32,
    ) -> Result<Vec<Uuid>, StoreError> {
        attempt_deadlines::list_labs_due_for_attempt_reconciliation(
            &self.pool,
            now,
            startup_grace_seconds,
        )
        .await
    }

    pub async fn count_active_attempts(
        &self,
        filter: ActiveAttemptCountFilter,
    ) -> Result<i64, StoreError> {
        attempts::count_active_attempts(&self.pool, filter).await
    }

    pub async fn list_owned_active_attempts(
        &self,
        compute_endpoint_id: Uuid,
        connection_generation: i64,
        active_statuses: &[AttemptStatus],
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempts::list_owned_active_attempts(
            &self.pool,
            compute_endpoint_id,
            connection_generation,
            active_statuses,
        )
        .await
    }

    pub async fn list_active_attempts(
        &self,
        filter: ActiveAttemptCountFilter,
        active_statuses: &[AttemptStatus],
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempts::list_active_attempts(&self.pool, filter, active_statuses).await
    }

    /// The caller supplies the pools admitted by its authorization boundary.
    pub async fn list_compute_summary_attempts(
        &self,
        compute_pool_ids: &[Uuid],
    ) -> Result<Vec<ComputeSummaryAttemptRow>, StoreError> {
        attempts::list_compute_summary_attempts(&self.pool, compute_pool_ids).await
    }

    pub async fn list_active_compute_endpoint_backend_refs(
        &self,
        compute_endpoint_backend_ids: &[Uuid],
        active_statuses: &[AttemptStatus],
    ) -> Result<Vec<Uuid>, StoreError> {
        attempts::list_active_compute_endpoint_backend_refs(
            &self.pool,
            compute_endpoint_backend_ids,
            active_statuses,
        )
        .await
    }

    pub async fn mark_attempt_pending_placement(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        compute_pool_id: Uuid,
        update: AttemptPlacementUpdate,
    ) -> Result<AttemptTransitionOutcome, StoreError> {
        attempt_dispatch::mark_attempt_pending_placement(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
            compute_pool_id,
            update,
        )
        .await
    }

    pub async fn queue_prepared_attempt(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        compute_pool_id: Uuid,
        update: PreparedAttemptQueueUpdate,
    ) -> Result<AttemptTransitionOutcome, StoreError> {
        attempt_dispatch::queue_prepared_attempt(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
            compute_pool_id,
            update,
        )
        .await
    }

    pub async fn claim_attempt_dispatch(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        claim: AttemptDispatchClaim,
    ) -> Result<AttemptDispatchOutcome, StoreError> {
        attempt_dispatch::claim_attempt_dispatch(
            &self.pool,
            self.authorization(),
            request_id,
            execution_attempt_id,
            claim,
        )
        .await
    }

    pub async fn inspect_dispatched_attempt_callback(
        &self,
        execution_attempt_id: Uuid,
        request: DispatchedAttemptMatch,
    ) -> Result<DispatchedAttemptCallbackInspectionOutcome, StoreError> {
        attempt_dispatch_commands::inspect_dispatched_attempt_callback(
            &self.pool,
            execution_attempt_id,
            request,
        )
        .await
    }

    pub async fn inspect_action_read_authority(
        &self,
        request: &ActionAttemptMatch,
    ) -> Result<Option<action_fence::ActionReadAuthority>, StoreError> {
        action_fence::inspect_action_read_authority(&self.pool, request).await
    }

    pub async fn match_action_attempt(
        &self,
        request: ActionAttemptMatch,
    ) -> Result<DispatchedAttemptMatchOutcome, StoreError> {
        attempt_dispatch_commands::match_action_attempt(&self.pool, request).await
    }

    pub async fn recover_action_attempt_capability(
        &self,
        request: ActionAttemptRecoveryMatch,
    ) -> Result<Option<ActionAttemptCapability>, StoreError> {
        attempt_dispatch_commands::recover_action_attempt_capability(&self.pool, request).await
    }

    pub async fn create_runtime_call(
        &self,
        create: RuntimeCallCreate,
    ) -> Result<RuntimeCallCreateOutcome, StoreError> {
        runtime_calls::create_runtime_call(&self.pool, self.authorization(), create).await
    }

    pub async fn get_runtime_call_for_action(
        &self,
        request: RuntimeCallActionRequest,
    ) -> Result<Option<RuntimeCallProjectionRow>, StoreError> {
        runtime_calls::get_runtime_call_for_action(&self.pool, request).await
    }

    pub async fn consume_runtime_call(
        &self,
        request: RuntimeCallActionRequest,
    ) -> Result<RuntimeCallMutationOutcome, StoreError> {
        runtime_calls::consume_runtime_call(&self.pool, request).await
    }

    pub async fn cancel_runtime_call(
        &self,
        request: RuntimeCallActionRequest,
    ) -> Result<RuntimeCallMutationOutcome, StoreError> {
        runtime_calls::cancel_runtime_call(&self.pool, request).await
    }

    pub async fn reconcile_runtime_call(
        &self,
        reconcile: RuntimeCallReconcile,
    ) -> Result<RuntimeCallMutationOutcome, StoreError> {
        runtime_calls::reconcile_runtime_call(&self.pool, self.run_mutation_authority, reconcile)
            .await
    }

    pub async fn materialize_runtime_call_children(
        &self,
        materialize: RuntimeCallChildrenMaterialize,
    ) -> Result<RuntimeCallChildrenMaterializeOutcome, StoreError> {
        runtime_calls::materialize_runtime_call_children(
            &self.pool,
            self.run_mutation_authority,
            materialize,
        )
        .await
    }

    pub async fn list_reconcilable_runtime_calls(
        &self,
        run_id: Uuid,
        cursor: Option<RuntimeCallReconcileCursor>,
        limit: i64,
    ) -> Result<RuntimeCallReconcilePage, StoreError> {
        runtime_calls::list_reconcilable_runtime_calls(&self.pool, run_id, cursor, limit).await
    }

    pub async fn list_runtime_calls_for_parent_attempt(
        &self,
        parent_execution_attempt_id: Uuid,
    ) -> Result<Vec<RuntimeCallProjectionRow>, StoreError> {
        runtime_calls::list_runtime_calls_for_parent_attempt(
            &self.pool,
            parent_execution_attempt_id,
        )
        .await
    }

    pub async fn runtime_call_parent_completion_for_attempt(
        &self,
        parent_execution_attempt_id: Uuid,
    ) -> Result<RuntimeCallParentCompletionOutcome, StoreError> {
        runtime_calls::runtime_call_parent_completion_for_attempt(
            &self.pool,
            parent_execution_attempt_id,
        )
        .await
    }

    pub async fn request_runtime_call_cancellation_for_parent_attempt(
        &self,
        parent_execution_attempt_id: Uuid,
    ) -> Result<RuntimeCallParentCancelOutcome, StoreError> {
        runtime_calls::request_runtime_call_cancellation_for_parent_attempt(
            &self.pool,
            parent_execution_attempt_id,
        )
        .await
    }

    pub async fn commit_attempt_callback(
        &self,
        validate_output: ExecutionOutputValidator,
        request_id: &str,
        request: AttemptCallbackCommit,
    ) -> Result<AttemptCallbackCommitOutcome, StoreError> {
        attempt_callbacks::commit_attempt_callback(
            &self.pool,
            self.authorization(),
            validate_output,
            request_id,
            None,
            request,
        )
        .await
    }

    pub async fn commit_endpoint_attempt_callback(
        &self,
        validate_output: ExecutionOutputValidator,
        request_id: &str,
        connection_owner_id: Uuid,
        request: AttemptCallbackCommit,
    ) -> Result<AttemptCallbackCommitOutcome, StoreError> {
        attempt_callbacks::commit_attempt_callback(
            &self.pool,
            self.authorization(),
            validate_output,
            request_id,
            Some(connection_owner_id),
            request,
        )
        .await
    }

    pub async fn release_attempt_claim(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        release: AttemptClaimRelease,
    ) -> Result<AttemptClaimReleaseOutcome, StoreError> {
        attempt_dispatch_commands::release_attempt_claim(
            &self.pool,
            request_id,
            execution_attempt_id,
            release,
        )
        .await
    }

    pub async fn release_endpoint_attempt_claim(
        &self,
        request_id: &str,
        supervisor: SupervisorFence,
        execution_attempt_id: Uuid,
        release: AttemptClaimRelease,
    ) -> Result<AttemptClaimReleaseOutcome, StoreError> {
        attempt_dispatch_commands::release_endpoint_attempt_claim(
            &self.pool,
            request_id,
            supervisor,
            execution_attempt_id,
            release,
        )
        .await
    }

    pub async fn renew_attempt_leases(
        &self,
        request_id: &str,
        request: AttemptLeaseRenewal,
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempt_dispatch_commands::renew_attempt_leases(&self.pool, request_id, request).await
    }

    pub async fn append_attempt_placement_failure(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        failure: AttemptPlacementFailureUpdate,
    ) -> Result<AttemptProjectionRow, StoreError> {
        attempt_state_commands::append_attempt_placement_failure(
            &self.pool,
            request_id,
            execution_attempt_id,
            failure,
        )
        .await
    }

    pub async fn record_attempt_contact_lost(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        contact: AttemptContactLostUpdate,
    ) -> Result<AttemptProjectionRow, StoreError> {
        attempt_state_commands::record_attempt_contact_lost(
            &self.pool,
            request_id,
            execution_attempt_id,
            contact,
        )
        .await
    }

    pub async fn reconcile_connection_generation_attempts(
        &self,
        _request_id: &str,
        compute_endpoint_id: Uuid,
        connection_generation: i64,
        replacement_connection_generation: i64,
        replacement_connection_owner_id: Uuid,
        reason: &str,
        contact_lost_at: DateTime<Utc>,
        observed_at: DateTime<Utc>,
    ) -> Result<ConnectionGenerationAttemptReconciliationOutcome, StoreError> {
        attempt_state_commands::reconcile_connection_generation_attempts(
            &self.pool,
            _request_id,
            compute_endpoint_id,
            connection_generation,
            replacement_connection_generation,
            replacement_connection_owner_id,
            reason,
            contact_lost_at,
            observed_at,
        )
        .await
    }

    pub async fn record_attempt_runtime_state(
        &self,
        request_id: &str,
        execution_attempt_id: Uuid,
        update: AttemptRuntimeStateUpdate,
    ) -> Result<AttemptProjectionRow, StoreError> {
        attempt_state_commands::record_attempt_runtime_state(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            execution_attempt_id,
            update,
        )
        .await
    }

    pub async fn restore_active_attempts(
        &self,
        request_id: &str,
        compute_endpoint_id: Uuid,
        connection_owner_id: Uuid,
        claimed_connection_generation: i64,
        lease_ttl_seconds: i32,
        active_attempts: Vec<ActiveAttemptRestore>,
    ) -> Result<Vec<ActiveAttemptRestoreOutcome>, StoreError> {
        attempt_state_commands::restore_active_attempts(
            &self.pool,
            request_id,
            compute_endpoint_id,
            connection_owner_id,
            claimed_connection_generation,
            lease_ttl_seconds,
            active_attempts,
        )
        .await
    }

    pub async fn record_attempt_resource(
        &self,
        supervisor: SupervisorFence,
        identity: ActionAttemptIdentity,
        handle: athena_core_control::BackendHandle,
    ) -> Result<AttemptResourceReportOutcome, StoreError> {
        attempt_state_commands::record_attempt_resource(&self.pool, supervisor, identity, handle)
            .await
    }

    pub async fn list_live_attempt_routes(
        &self,
        run_id: Uuid,
        node_ids: &[String],
    ) -> Result<Vec<AttemptRouteRow>, StoreError> {
        attempts::list_live_attempt_routes(&self.pool, run_id, node_ids).await
    }

    pub async fn list_killing_attempt_dispatches(
        &self,
        filter: KillingAttemptDispatchFilter,
    ) -> Result<Vec<String>, StoreError> {
        attempts::list_killing_attempt_dispatches(&self.pool, filter).await
    }

    pub async fn list_cancelable_attempts(
        &self,
        run_id: Uuid,
        node_ids: &[String],
    ) -> Result<Vec<AttemptProjectionRow>, StoreError> {
        attempt_dispatch_commands::list_cancelable_attempts(&self.pool, run_id, node_ids).await
    }

    pub async fn preflight_create_gate(
        &self,
        request_id: &str,
        request_digest: &str,
        run_id: Uuid,
        caller: Option<&session_api_authority::SessionApiPrincipal>,
    ) -> Result<Option<GateProjectionRow>, StoreError> {
        gates::preflight_create_gate(&self.pool, request_id, request_digest, run_id, caller).await
    }

    pub async fn create_gate(
        &self,
        request_id: &str,
        gate: GateCreate,
    ) -> Result<GateCommandOutcome, StoreError> {
        gates::create_gate(self, request_id, None, gate, None).await
    }

    pub async fn create_gate_with_digest(
        &self,
        request_id: &str,
        request_digest: &str,
        gate: GateCreate,
        mutation_audit: Option<GateMutationAudit>,
    ) -> Result<GateCommandOutcome, StoreError> {
        gates::create_gate(
            self,
            request_id,
            Some(request_digest),
            gate,
            mutation_audit.as_ref(),
        )
        .await
    }

    pub async fn require_managed_agent_wake_target(
        &self,
        caller_agent_id: Uuid,
        target_agent_id: Uuid,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await?;
        require_managed_agent_wake_target_tx(&mut tx, caller_agent_id, target_agent_id).await
    }

    pub async fn set_gate_budget(
        &self,
        request_id: &str,
        gate_id: Uuid,
        budget: Option<i64>,
        mutation_audit: Option<GateMutationAudit>,
    ) -> Result<GateCommandOutcome, StoreError> {
        gates::set_gate_budget(self, request_id, gate_id, budget, mutation_audit.as_ref()).await
    }

    pub async fn preflight_set_gate_budget(
        &self,
        request_id: &str,
        expected_run_id: Uuid,
        gate_id: Uuid,
        budget: Option<i64>,
        caller: &session_api_authority::SessionApiPrincipal,
    ) -> Result<Option<GateProjectionRow>, StoreError> {
        gates::preflight_set_gate_budget(
            &self.pool,
            request_id,
            expected_run_id,
            gate_id,
            budget,
            caller,
        )
        .await
    }

    pub async fn retire_gate(
        &self,
        request_id: &str,
        gate_id: Uuid,
        mutation_audit: Option<GateMutationAudit>,
    ) -> Result<RetireGateOutcome, StoreError> {
        gates::retire_gate(self, request_id, gate_id, mutation_audit.as_ref()).await
    }

    pub async fn preflight_retire_gate(
        &self,
        request_id: &str,
        expected_run_id: Uuid,
        gate_id: Uuid,
        caller: &session_api_authority::SessionApiPrincipal,
    ) -> Result<Option<RetireGateOutcome>, StoreError> {
        gates::preflight_retire_gate(&self.pool, request_id, expected_run_id, gate_id, caller).await
    }

    pub async fn deliver_next_gate_run_action(
        &self,
    ) -> Result<Option<GateRunDeliveryOutcome>, StoreError> {
        gates::deliver_next_gate_run_action(self).await
    }

    pub async fn evaluate_next_policy_batch(
        &self,
        batch_size: i64,
    ) -> Result<Option<PolicyEvaluationBatchOutcome>, StoreError> {
        gates::evaluate_next_policy_batch(&self.pool, batch_size).await
    }

    pub async fn next_policy_evaluation_at(&self) -> Result<Option<DateTime<Utc>>, StoreError> {
        gates::next_policy_evaluation_at(&self.pool).await
    }

    pub async fn next_gate_run_delivery_at(&self) -> Result<Option<DateTime<Utc>>, StoreError> {
        gates::next_gate_run_delivery_at(&self.pool).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn release_held_nodes(
        &self,
        request_id: &str,
        run_id: Uuid,
        node_ids: Vec<String>,
        released_by: Option<Uuid>,
        source: String,
        input: Option<serde_json::Value>,
    ) -> Result<ReleaseHeldNodesOutcome, StoreError> {
        gate_support::release_held_nodes(
            &self.pool,
            request_id,
            run_id,
            node_ids,
            released_by,
            source,
            input,
        )
        .await
    }

    pub async fn settle_webhook_delivery(
        &self,
        gate_firing_id: Uuid,
        action_index: usize,
        claim_token: Uuid,
        status: &str,
        result: serde_json::Value,
    ) -> Result<bool, StoreError> {
        gates::settle_webhook_delivery(
            &self.pool,
            gate_firing_id,
            action_index,
            claim_token,
            status,
            result,
        )
        .await
    }

    pub async fn claim_next_pending_webhook_delivery(
        &self,
    ) -> Result<Option<GateWebhookDispatch>, StoreError> {
        gates::claim_next_pending_webhook_delivery(&self.pool).await
    }

    pub async fn next_pending_webhook_delivery_at(
        &self,
    ) -> Result<Option<DateTime<Utc>>, StoreError> {
        gates::next_pending_webhook_delivery_at(&self.pool).await
    }

    pub async fn authorize_run_gate_action(
        &self,
        run_id: Uuid,
        principal: &session_api_authority::SessionApiPrincipal,
        action: athena_core_control::LabAction,
    ) -> Result<Uuid, StoreError> {
        let mut tx = self.pool.begin().await?;
        let lab_id = sqlx::query_scalar!("SELECT lab_id FROM runs WHERE id = $1", run_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound {
                entity: "Run",
                id: run_id,
            })?;
        let user_id = gates::authorize_gate_action_tx(
            &mut tx,
            self.authorization(),
            principal,
            lab_id,
            action,
        )
        .await?;
        tx.commit().await?;
        Ok(user_id)
    }

    pub async fn get_run_gate_identity(&self, run_id: Uuid) -> Result<RunGateIdentity, StoreError> {
        gates::get_run_gate_identity(&self.pool, run_id).await
    }

    pub async fn get_gate(&self, gate_id: Uuid) -> Result<GateProjectionRow, StoreError> {
        gates::get_gate(&self.pool, gate_id).await
    }

    pub async fn list_gates(
        &self,
        run_id: Uuid,
        filter: GateListFilter,
    ) -> Result<Vec<GateProjectionRow>, StoreError> {
        gates::list_gates(&self.pool, run_id, filter).await
    }

    pub async fn list_gate_firings(
        &self,
        gate_id: Uuid,
        before_sequence: Option<i64>,
        limit: i64,
    ) -> Result<GateFiringHistoryPage, StoreError> {
        gates::list_gate_firings(&self.pool, gate_id, before_sequence, limit).await
    }
}
