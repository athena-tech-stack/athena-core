//! Adoption observes existing Git worktrees. Durable ownership lives in the
//! control plane; the daemon caches only server-admitted materializations.
use super::*;
use athena_proto::runtime::endpoint::v1::{
    AdoptManagedWorktreeCommand, FindManagedWorktreeCommand, ManagedWorktreeFoundResult,
};

impl EndpointCommandHandler {
    async fn inspect_adoption_checkout(
        &self,
        workspace: &WorkspaceRecord,
        path: &Path,
        branch: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<GitStatus> {
        reject_symlink(path)?;
        if path.canonicalize().map_err(file_error)? != path
            || path == workspace.local_path
            || !self
                .git
                .is_registered_worktree(&workspace.local_path, path, cancellation)
                .await?
        {
            return Err(EndpointApplicationError::known_conflict(
                "invalid_worktree",
                "adoption requires an exact registered non-root worktree in this clone",
            ));
        }
        self.git.status(path, Some(branch), cancellation).await
    }

    pub(super) async fn find_managed_worktree(
        &self,
        command: FindManagedWorktreeCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let workspace = self.workspace(&command.workspace_id)?;
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _guard = lock.lock().await;
        let worktrees = self
            .git
            .registered_worktrees(&workspace.local_path, cancellation)
            .await?;
        let mut found = None;
        if command.branch_name.trim().is_empty() {
            return Err(stale_fence_error());
        }
        for worktree in &worktrees {
            if worktree.path == workspace.local_path
                || worktree.branch.as_deref() != Some(command.branch_name.as_str())
            {
                continue;
            }
            self.inspect_adoption_checkout(
                workspace,
                &worktree.path,
                &command.branch_name,
                cancellation,
            )
            .await?;
            if found.is_some() {
                return Err(EndpointApplicationError::known_conflict(
                    "ambiguous_worktree_ownership",
                    "multiple checkouts match the selected branch",
                ));
            }
            found = Some(worktree.path.to_string_lossy().into_owned());
        }
        Ok(command_result::Outcome::ManagedWorktreeFound(
            ManagedWorktreeFoundResult {
                worktree_path: found,
            },
        ))
    }

    pub(super) async fn adopt_managed_worktree(
        &self,
        command: AdoptManagedWorktreeCommand,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<command_result::Outcome> {
        let fence = require_fence(command.materialization)?;
        let workspace = self.workspace(&fence.workspace_id)?;
        let lock = self.workspace_lock(&workspace.workspace_id)?;
        let _guard = lock.lock().await;
        let path = PathBuf::from(command.worktree_path);
        let status = self
            .inspect_adoption_checkout(workspace, &path, &fence.branch_name, cancellation)
            .await?;
        let local = LocalMaterialization {
            fence,
            path,
            kind: MaterializationKind::ManagedWorktree,
        };
        let mut owned = self
            .materializations
            .write()
            .expect("materialization lock poisoned");
        if owned.values().any(|entry| {
            entry.path == local.path
                && (entry.fence.workspace_id != local.fence.workspace_id
                    || entry.fence.authoring_context_id != local.fence.authoring_context_id
                    || entry.fence.branch_name != local.fence.branch_name)
        }) {
            return Err(EndpointApplicationError::known_conflict(
                "checkout_binding_conflict",
                "checkout is already admitted under another authoring context",
            ));
        }
        // The server claim admits this binding. An expired attempt may have
        // cached the same context under a prior binding without finalizing it.
        owned.retain(|_, entry| entry.path != local.path);
        owned.insert(
            local.fence.context_materialization_binding_id.clone(),
            local.clone(),
        );
        Ok(command_result::Outcome::Materialization(
            materialization_result_from_status(&local, status),
        ))
    }
}
