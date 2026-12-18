use super::*;

impl PgCoreControlStore {
    pub async fn create_execution_output(
        &self,
        request_id: &str,
        output: ExecutionOutputCreate,
    ) -> Result<ExecutionOutputCommandOutcome, StoreError> {
        execution_outputs::create_execution_output(&self.pool, request_id, output).await
    }

    pub async fn prepare_execution_output_publication(
        &self,
        input: &athena_core_control::runtime_input::RuntimeInput,
        lab_id: Uuid,
    ) -> Result<ExecutionOutputPublication, StoreError> {
        execution_outputs::prepare_execution_output_publication(&self.pool, input, lab_id).await
    }

    pub async fn publish_execution_output(
        &self,
        validate_output: ExecutionOutputValidator,
        request_id: &str,
        publication: &ExecutionOutputPublication,
        target: ExecutionOutputTarget,
    ) -> Result<ExecutionOutputCommandOutcome, StoreError> {
        execution_outputs::publish_execution_output(
            &self.pool,
            self.run_mutation_authority,
            validate_output,
            request_id,
            publication,
            target,
        )
        .await
    }

    pub async fn begin_output_list(
        &self,
        validate_output: ExecutionOutputValidator,
        request_id: &str,
        target: ExecutionOutputTarget,
        item_count: u64,
    ) -> Result<ExecutionOutputCommandOutcome, StoreError> {
        execution_outputs::begin_output_list(
            &self.pool,
            self.run_mutation_authority,
            validate_output,
            request_id,
            target,
            item_count,
        )
        .await
    }

    pub async fn output_list_progress(&self, id: Uuid) -> Result<u64, StoreError> {
        execution_outputs::output_list_progress(&self.pool, id).await
    }

    pub async fn append_output_list_page(
        &self,
        validate_output: ExecutionOutputValidator,
        list_output_id: Uuid,
        start_index: u64,
        item_count: u32,
        page: &ExecutionOutputPublication,
    ) -> Result<ExecutionOutputListPage, StoreError> {
        execution_outputs::append_output_list_page(
            &self.pool,
            self.run_mutation_authority,
            validate_output,
            list_output_id,
            start_index,
            item_count,
            page,
        )
        .await
    }

    pub async fn read_output_list_page(
        &self,
        lab_id: Uuid,
        reference: &athena_core_control::logical_value::ListRef,
        item_index: u64,
    ) -> Result<Option<ExecutionOutputListPage>, StoreError> {
        execution_outputs::read_output_list_page(&self.pool, lab_id, reference, item_index).await
    }

    /// The caller must authorize the root output through its existing input or
    /// Run-output scope. UUIDs and descendant paths do not grant authority.
    pub async fn resolve_output_value_path(
        &self,
        lab_id: Uuid,
        root_output_id: Uuid,
        path: &[Uuid],
    ) -> Result<ExecutionOutputProjectionRow, StoreError> {
        execution_outputs::resolve_output_value_path(&self.pool, lab_id, root_output_id, path).await
    }

    pub async fn clone_execution_output(
        &self,
        request_id: &str,
        source_execution_output_id: Uuid,
        target: ExecutionOutputTarget,
    ) -> Result<ExecutionOutputCommandOutcome, StoreError> {
        execution_outputs::clone_execution_output(
            &self.pool,
            request_id,
            source_execution_output_id,
            target,
        )
        .await
    }

    pub async fn cached_output_reuse_plan(
        &self,
        execution_attempt_id: Uuid,
        effective_cache_key: Option<&str>,
        required_output_names: &[String],
    ) -> Result<CachedOutputReusePlan, StoreError> {
        execution_output_reuse::cached_output_reuse_plan(
            &self.pool,
            execution_attempt_id,
            effective_cache_key,
            required_output_names,
        )
        .await
    }

    pub async fn apply_cached_output_reuse(
        &self,
        validate_output: ExecutionOutputValidator,
        request_id: &str,
        execution_attempt_id: Uuid,
        effective_cache_key: Option<&str>,
        required_output_names: &[String],
        node_inputs: &serde_json::Value,
        code_sha: Option<&str>,
        compute_pool_id: Option<Uuid>,
    ) -> Result<CachedOutputReuseApplyOutcome, StoreError> {
        execution_output_reuse::apply_cached_output_reuse(
            &self.pool,
            self.run_mutation_authority,
            validate_output,
            request_id,
            execution_attempt_id,
            effective_cache_key,
            required_output_names,
            node_inputs,
            code_sha,
            compute_pool_id,
        )
        .await
    }

    pub async fn apply_seeded_output_reuse(
        &self,
        validate_output: ExecutionOutputValidator,
        request_id: &str,
        execution_attempt_id: Uuid,
        effective_cache_key: Option<&str>,
        outputs: Vec<SeededOutputReuseSource>,
        code_sha: Option<&str>,
        compute_pool_id: Option<Uuid>,
    ) -> Result<SeededOutputReuseApplyOutcome, StoreError> {
        execution_output_reuse::apply_seeded_output_reuse(
            &self.pool,
            self.run_mutation_authority,
            validate_output,
            request_id,
            execution_attempt_id,
            effective_cache_key,
            outputs,
            code_sha,
            compute_pool_id,
        )
        .await
    }

    pub async fn tombstone_execution_outputs(
        &self,
        request_id: &str,
        execution_output_ids: Vec<Uuid>,
        reason: String,
    ) -> Result<TombstoneExecutionOutputsOutcome, StoreError> {
        execution_outputs::tombstone_execution_outputs(
            &self.pool,
            request_id,
            execution_output_ids,
            reason,
        )
        .await
    }

    pub async fn get_execution_output(
        &self,
        execution_output_id: Uuid,
    ) -> Result<ExecutionOutputProjectionRow, StoreError> {
        execution_outputs::get_execution_output(&self.pool, execution_output_id).await
    }

    pub async fn list_execution_outputs(
        &self,
        run_id: Uuid,
        node_id: Option<&str>,
        include_deleted: bool,
    ) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
        execution_outputs::list_execution_outputs(&self.pool, run_id, node_id, include_deleted)
            .await
    }

    pub async fn get_latest_execution_output(
        &self,
        run_id: Uuid,
        node_id: &str,
        output_name: &str,
    ) -> Result<Option<ExecutionOutputProjectionRow>, StoreError> {
        execution_outputs::get_latest_execution_output(&self.pool, run_id, node_id, output_name)
            .await
    }

    pub async fn get_latest_execution_output_id(
        &self,
        run_id: Uuid,
        node_id: &str,
        output_name: &str,
    ) -> Result<Option<Uuid>, StoreError> {
        execution_outputs::get_latest_execution_output_id(&self.pool, run_id, node_id, output_name)
            .await
    }

    pub async fn list_latest_execution_outputs_by_output_name(
        &self,
        run_id: Uuid,
        node_id: &str,
        include_deleted: bool,
    ) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
        execution_outputs::list_latest_execution_outputs_by_output_name(
            &self.pool,
            run_id,
            node_id,
            include_deleted,
        )
        .await
    }

    pub async fn list_execution_outputs_for_artifact(
        &self,
        artifact_id: Uuid,
        include_deleted: bool,
    ) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
        execution_outputs::list_execution_outputs_for_artifact(
            &self.pool,
            artifact_id,
            include_deleted,
        )
        .await
    }

    pub async fn list_reusable_execution_outputs(
        &self,
        lab_id: Uuid,
        effective_cache_key: &str,
    ) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
        execution_outputs::list_reusable_execution_outputs(&self.pool, lab_id, effective_cache_key)
            .await
    }

    pub async fn list_latest_reusable_execution_outputs_by_output_name(
        &self,
        lab_id: Uuid,
        effective_cache_key: &str,
    ) -> Result<Vec<ExecutionOutputProjectionRow>, StoreError> {
        execution_outputs::list_latest_reusable_execution_outputs_by_output_name(
            &self.pool,
            lab_id,
            effective_cache_key,
        )
        .await
    }

    pub async fn count_live_managed_execution_outputs(
        &self,
        lab_id: Uuid,
        content_hash: &str,
        exclude_execution_output_ids: &[Uuid],
    ) -> Result<i64, StoreError> {
        execution_outputs::count_live_managed_execution_outputs(
            &self.pool,
            lab_id,
            content_hash,
            exclude_execution_output_ids,
        )
        .await
    }

    pub async fn count_execution_outputs_by_lab(
        &self,
        lab_ids: &[Uuid],
    ) -> Result<Vec<ExecutionOutputCountByLabRow>, StoreError> {
        execution_outputs::count_execution_outputs_by_lab(&self.pool, lab_ids).await
    }
}
