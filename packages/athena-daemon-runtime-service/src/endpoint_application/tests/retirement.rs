use super::*;
use athena_proto::runtime::endpoint::v1::DeleteMaterializationCommand;

#[tokio::test]
async fn retirement_deletes_dirty_unpublished_checkout_after_restart() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let local = fixture.ensure(&handler).await;
    std::fs::write(local.path.join("committed.txt"), "unpublished").unwrap();
    git(&local.path, ["add", "committed.txt"]);
    git(&local.path, ["commit", "-m", "unpublished work"]);
    std::fs::write(local.path.join("README.md"), "dirty").unwrap();
    std::fs::write(local.path.join("untracked.txt"), "discard").unwrap();
    let command = DeleteMaterializationCommand {
        materialization: Some(fixture.fence()),
        expected_path: local.path.display().to_string(),
        repository_root: false,
        retirement_operation_id: Uuid::new_v4().to_string(),
    };
    drop(handler);
    let restarted = fixture.handler();
    assert!(restarted.materializations.read().unwrap().is_empty());
    restarted
        .delete_materialization(command.clone(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(!local.path.exists());
    assert_eq!(
        std::fs::read_to_string(fixture.workspace.join("README.md")).unwrap(),
        "initial\n"
    );
    restarted
        .delete_materialization(command, &CancellationToken::new())
        .await
        .unwrap();
    restarted
        .ensure_materialization(
            EnsureMaterializationCommand {
                materialization: Some(MaterializationFence {
                    authoring_context_id: Uuid::new_v4().to_string(),
                    context_materialization_binding_id: Uuid::new_v4().to_string(),
                    ..fixture.fence()
                }),
                commit_sha: fixture.head.clone(),
                requested_path: None,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        fixture.head
    );
}

#[tokio::test]
async fn retirement_keeps_repository_root_files_and_rejects_unknown_paths() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    std::fs::write(fixture.workspace.join("README.md"), "root edits").unwrap();
    let command = DeleteMaterializationCommand {
        materialization: Some(MaterializationFence {
            branch_name: "main".into(),
            ..fixture.fence()
        }),
        expected_path: fixture
            .workspace
            .canonicalize()
            .unwrap()
            .display()
            .to_string(),
        repository_root: true,
        retirement_operation_id: Uuid::new_v4().to_string(),
    };
    handler
        .delete_materialization(command.clone(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(fixture.workspace.join("README.md")).unwrap(),
        "root edits"
    );
    let unrelated = fixture.workspace.join("unrelated");
    std::fs::create_dir(&unrelated).unwrap();
    assert!(handler
        .delete_materialization(
            DeleteMaterializationCommand {
                expected_path: unrelated.display().to_string(),
                repository_root: false,
                ..command
            },
            &CancellationToken::new()
        )
        .await
        .is_err());
    assert!(unrelated.exists());
}

#[tokio::test]
async fn retirement_rejects_a_path_owned_by_a_replacement_binding() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let local = fixture.ensure(&handler).await;
    let old_fence = fixture.fence();
    let mut replacement = local.clone();
    replacement.fence.context_materialization_binding_id = Uuid::new_v4().to_string();
    replacement.fence.authoring_context_id = Uuid::new_v4().to_string();
    {
        let mut bindings = handler.materializations.write().unwrap();
        bindings.clear();
        bindings.insert(
            replacement.fence.context_materialization_binding_id.clone(),
            replacement,
        );
    }
    let error = handler
        .delete_materialization(
            DeleteMaterializationCommand {
                materialization: Some(old_fence),
                expected_path: local.path.display().to_string(),
                repository_root: false,
                retirement_operation_id: Uuid::new_v4().to_string(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "stale_materialization");
    assert!(local.path.exists());
}
