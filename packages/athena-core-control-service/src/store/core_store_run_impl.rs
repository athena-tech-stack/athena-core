use super::*;

impl PgCoreControlStore {
    pub async fn create_preparing_run(
        &self,
        request_id: &str,
        run: PreparingRunCreate,
    ) -> Result<CreatePreparingRunOutcome, StoreError> {
        run_lifecycle::create_preparing_run(&self.pool, self.authorization(), request_id, run).await
    }

    pub async fn claim_run_preparation(
        &self,
        identity: RunPreparationIdentity,
        lease_ttl_seconds: i64,
    ) -> Result<RunPreparationClaimOutcome, StoreError> {
        run_preparation::claim_run_preparation(&self.pool, identity, lease_ttl_seconds).await
    }

    pub async fn renew_run_preparation(
        &self,
        claim: RunPreparationClaim,
        lease_ttl_seconds: i64,
    ) -> Result<bool, StoreError> {
        run_preparation::renew_run_preparation(&self.pool, claim, lease_ttl_seconds).await
    }

    pub async fn advance_run_preparation(
        &self,
        claim: RunPreparationClaim,
        phase: RunPreparationPhase,
        commit_sha: Option<String>,
        lease_ttl_seconds: i64,
    ) -> Result<(), StoreError> {
        run_preparation::advance_run_preparation(
            &self.pool,
            claim,
            phase,
            commit_sha,
            lease_ttl_seconds,
        )
        .await
    }

    pub async fn fail_owned_preparing_run(
        &self,
        request_id: &str,
        claim: RunPreparationClaim,
        failure: Failure,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_preparation::fail_owned_preparing_run(&self.pool, request_id, claim, failure).await
    }

    pub async fn finalize_and_start_preparing_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        finalization: PreparingRunFinalization,
    ) -> Result<CreatePreparedRunOutcome, StoreError> {
        run_lifecycle::finalize_and_start_preparing_run(
            &self.pool,
            request_id,
            run_id,
            finalization,
        )
        .await
    }

    pub async fn finalize_and_start_owned_preparing_run(
        &self,
        request_id: &str,
        claim: RunPreparationClaim,
        finalization: PreparingRunFinalization,
    ) -> Result<CreatePreparedRunOutcome, StoreError> {
        run_lifecycle::finalize_and_start_owned_preparing_run(
            &self.pool,
            request_id,
            claim,
            finalization,
        )
        .await
    }

    pub async fn create_prepared_run(
        &self,
        request_id: &str,
        run: PreparedRunCreate,
    ) -> Result<CreatePreparedRunOutcome, StoreError> {
        run_lifecycle::create_prepared_run(&self.pool, self.authorization(), request_id, run).await
    }

    pub async fn preflight_prepared_run_launch(
        &self,
        identity: PreparedRunLaunchIdentity,
    ) -> Result<Option<PreparedRunLaunchReplay>, StoreError> {
        public_run_launch::preflight_prepared_run_launch(&self.pool, self.authorization(), identity)
            .await
    }

    pub async fn get_run_status(&self, run_id: Uuid) -> Result<RunStatus, StoreError> {
        run_lifecycle::get_run_status(&self.pool, run_id).await
    }

    pub async fn transition_run_status(
        &self,
        request_id: &str,
        run_id: Uuid,
        expected_status: RunStatus,
        new_status: RunStatus,
        failure: Option<Failure>,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::transition_run_status_command(
            &self.pool,
            request_id,
            run_id,
            expected_status,
            new_status,
            failure,
        )
        .await
    }

    pub async fn pause_run(
        &self,
        request_id: &str,
        run_id: Uuid,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::pause_run(&self.pool, request_id, run_id).await
    }

    pub async fn fail_running_run_for_internal_error(
        &self,
        request_id: &str,
        run_id: Uuid,
        failure: Failure,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::fail_running_run_for_internal_error(&self.pool, request_id, run_id, failure)
            .await
    }

    pub async fn fail_preparing_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        failure: Failure,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::fail_preparing_run(&self.pool, request_id, run_id, failure, None).await
    }

    pub async fn fail_stale_preparing_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        failure: Failure,
        stale_after_seconds: i64,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::fail_preparing_run(
            &self.pool,
            request_id,
            run_id,
            failure,
            Some(stale_after_seconds),
        )
        .await
    }

    pub async fn complete_terminal_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        success: bool,
        failure: Option<Failure>,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::complete_terminal_run(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            run_id,
            success,
            failure,
        )
        .await
    }

    pub async fn fail_active_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        failure: Failure,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::fail_active_run(
            &self.pool,
            self.run_mutation_authority,
            request_id,
            run_id,
            failure,
        )
        .await
    }

    pub async fn resume_run(
        &self,
        request_id: &str,
        run_id: Uuid,
        decision: ReviewDecision<String>,
    ) -> Result<RunTransitionOutcome, StoreError> {
        run_lifecycle::resume_run(&self.pool, request_id, run_id, decision).await
    }

    pub async fn request_run_pause_from_attempt(
        &self,
        identity: ActionAttemptIdentity,
        pause_request_id: &str,
        reason: Option<&str>,
        input_schema: Option<serde_json::Value>,
    ) -> Result<(Uuid, RunTransitionOutcome), StoreError> {
        run_lifecycle::request_run_pause_from_attempt(
            &self.pool,
            self.authorization(),
            identity,
            pause_request_id,
            reason,
            input_schema,
        )
        .await
    }

    pub async fn get_block_pause_resolution(
        &self,
        execution_attempt_id: Uuid,
        request_id: &str,
    ) -> Result<Option<serde_json::Value>, StoreError> {
        run_lifecycle::get_block_pause_resolution(&self.pool, execution_attempt_id, request_id)
            .await
    }

    pub async fn delete_run(
        &self,
        request_id: &str,
        run_id: Uuid,
    ) -> Result<DeleteRunOutcome, StoreError> {
        run_deletion::delete_run(&self.pool, request_id, run_id).await
    }

    pub async fn bulk_delete_runs(
        &self,
        request_id: &str,
        run_ids: Vec<Uuid>,
    ) -> Result<DeleteRunOutcome, StoreError> {
        run_deletion::bulk_delete_runs(&self.pool, request_id, run_ids).await
    }

    pub async fn resolve_run_id_in_lab(
        &self,
        lab_id: Uuid,
        run_id: Uuid,
    ) -> Result<Option<Uuid>, StoreError> {
        sqlx::query_scalar!(
            "SELECT id FROM runs WHERE lab_id = $1 AND id = $2",
            lab_id,
            run_id
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(StoreError::from)
    }

    pub async fn resolve_run_number_in_lab(
        &self,
        lab_id: Uuid,
        run_number: i32,
    ) -> Result<Option<Uuid>, StoreError> {
        sqlx::query_scalar!(
            "SELECT id FROM runs WHERE lab_id = $1 AND run_number = $2",
            lab_id,
            run_number
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(StoreError::from)
    }

    pub async fn delete_lab_with_terminal_runs(
        &self,
        user_id: Uuid,
        lab_id: Uuid,
        storage_delete_not_before: DateTime<Utc>,
    ) -> Result<DeleteRunOutcome, StoreError> {
        run_deletion::delete_lab_with_terminal_runs(
            &self.pool,
            self.authorization(),
            user_id,
            lab_id,
            storage_delete_not_before,
        )
        .await
    }

    pub async fn delete_lab_with_terminal_runs_for_principal(
        &self,
        caller: &super::authorization::ApiCallerPrincipal,
        lab_id: Uuid,
        storage_delete_not_before: DateTime<Utc>,
    ) -> Result<DeleteRunOutcome, StoreError> {
        run_deletion::delete_lab_with_terminal_runs_for_principal(
            &self.pool,
            self.authorization(),
            caller,
            lab_id,
            storage_delete_not_before,
        )
        .await
    }
}
