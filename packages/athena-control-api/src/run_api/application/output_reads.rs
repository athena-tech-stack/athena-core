//! Read bounded retained values under the existing Run-output authority.
use super::*;
use athena_core_control_service::store::{ExecutionOutputListPage, ExecutionOutputProjectionRow};

impl RunApplication {
    async fn authorized_output_value(
        &self,
        caller: &RunCaller,
        execution_output_id: Uuid,
        value_path: &[Uuid],
    ) -> Result<ExecutionOutputProjectionRow, ApplicationError> {
        let row = sqlx::query!(
            r#"SELECT run_id, lab_id FROM execution_outputs
               WHERE id = $1 AND owner_kind = 'run' AND execution_attempt_id IS NULL
                 AND node_id = '__workflow__' AND NOT is_list_page AND deleted_at IS NULL"#,
            execution_output_id,
        )
        .fetch_optional(self.store.pool())
        .await
        .map_err(StoreError::from)
        .map_err(ApplicationError::known_from_store_error)?
        .ok_or_else(|| ApplicationError::known_not_found("ExecutionOutput", execution_output_id))?;
        self.authorize_run_reads(caller, &[row.run_id], LabReadAction::Artifacts)
            .await?;
        self.store
            .resolve_output_value_path(row.lab_id, execution_output_id, value_path)
            .await
            .map_err(ApplicationError::known_from_store_error)
    }

    pub(crate) async fn read_output_list_page(
        &self,
        caller: &RunCaller,
        execution_output_id: Uuid,
        value_path: &[Uuid],
        item_index: u64,
    ) -> Result<ExecutionOutputListPage, ApplicationError> {
        let output = self
            .authorized_output_value(caller, execution_output_id, value_path)
            .await?;
        let LogicalValue::ListRef(reference) = &output.value else {
            return Err(ApplicationError::known_invalid(
                "invalid_value_path",
                "value_path",
                "value_path must end at a list root",
            ));
        };
        if reference.execution_output_id != output.execution_output_id {
            return Err(ApplicationError::known_invalid(
                "invalid_value_path",
                "value_path",
                "value_path must include the canonical list root",
            ));
        }
        self.store
            .read_output_list_page(output.lab_id, reference, item_index)
            .await
            .map_err(ApplicationError::known_from_store_error)?
            .ok_or_else(|| {
                ApplicationError::known_invalid(
                    "invalid_list_index",
                    "item_index",
                    "list item index is outside the collection",
                )
            })
    }

    pub(crate) async fn authorize_output_download(
        &self,
        caller: &RunCaller,
        execution_output_id: Uuid,
        blob_id: &str,
        value_path: &[Uuid],
    ) -> Result<AuthorizedRunDataOutput, ApplicationError> {
        let content_hash = blob_id
            .strip_prefix("sha256:")
            .filter(|hash| athena_core_control::content_hash::is_content_hash(hash))
            .ok_or_else(|| {
                ApplicationError::known_invalid(
                    "invalid_blob_id",
                    "blob_id",
                    "blob_id must be a canonical sha256 content identity",
                )
            })?;
        let output = self
            .authorized_output_value(caller, execution_output_id, value_path)
            .await?;
        if !output
            .references
            .iter()
            .any(|reference| reference.content_hash.as_deref() == Some(content_hash))
        {
            return Err(ApplicationError::known_not_found(
                "ExecutionOutput",
                execution_output_id,
            ));
        }
        Ok(AuthorizedRunDataOutput {
            execution_output_id,
            lab_id: output.lab_id,
            content_hash: content_hash.into(),
        })
    }
}
