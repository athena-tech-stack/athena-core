use super::*;

fn reconcile_command(fixture: &GitFixture) -> ReconcileMaterializationCommand {
    ReconcileMaterializationCommand {
        materialization: Some(fixture.fence()),
        remote_name: "origin".to_owned(),
        branch_name: "authoring".to_owned(),
        mode: MaterializationReconcileMode::FastForwardOnly as i32,
        expected_remote_head_sha: None,
    }
}

fn checkpoint(path: &Path, name: &str) -> String {
    std::fs::write(path.join(name), name).unwrap();
    git(path, ["add", name]);
    git(path, ["commit", "-m", name]);
    git(path, ["rev-parse", "HEAD"])
}

fn advance_origin(fixture: &GitFixture) -> String {
    let head = checkpoint(&fixture.workspace, "remote.txt");
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    head
}

#[tokio::test]
async fn fast_forward_reconcile_handles_equal_ahead_behind_and_diverged_histories() {
    for (local_advance, remote_advance) in
        [(false, false), (true, false), (false, true), (true, true)]
    {
        let fixture = GitFixture::new();
        let handler = fixture.handler();
        let materialization = fixture.ensure(&handler).await;
        let local_head = if local_advance {
            checkpoint(&materialization.path, "local.txt")
        } else {
            fixture.head.clone()
        };
        let remote_head = if remote_advance {
            advance_origin(&fixture)
        } else {
            fixture.head.clone()
        };
        let mut command = reconcile_command(&fixture);
        command.expected_remote_head_sha = Some(remote_head.clone());
        let outcome = handler
            .reconcile_materialization(command, &CancellationToken::new())
            .await;
        let expected_head = if local_advance {
            &local_head
        } else {
            &remote_head
        };
        if local_advance && remote_advance {
            let error = outcome.unwrap_err();
            assert_eq!(error.code, "non_fast_forward");
            assert_eq!(error.certainty, FailureCertainty::Known);
        } else {
            let command_result::Outcome::MaterializationReconciled(result) = outcome.unwrap()
            else {
                panic!("unexpected reconcile outcome");
            };
            assert_eq!(&result.head_sha, expected_head);
        }
        assert_eq!(
            &git(&materialization.path, ["rev-parse", "HEAD"]),
            expected_head
        );
        assert_eq!(git(&materialization.path, ["status", "--porcelain"]), "");
        assert_eq!(
            git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
            remote_head
        );
    }
}

#[tokio::test]
async fn reconcile_fetches_exact_branch_despite_same_named_remote_tag() {
    for with_expectation in [false, true] {
        let fixture = GitFixture::new();
        let handler = fixture.handler();
        let materialization = fixture.ensure(&handler).await;
        git(&fixture.remote, ["tag", "authoring", &fixture.head]);
        let remote_head = advance_origin(&fixture);
        let mut command = reconcile_command(&fixture);
        command.expected_remote_head_sha = with_expectation.then(|| remote_head.clone());
        let result = handler
            .reconcile_materialization(command, &CancellationToken::new())
            .await
            .unwrap();
        let command_result::Outcome::MaterializationReconciled(result) = result else {
            panic!("unexpected reconcile outcome");
        };
        assert_eq!(result.head_sha, remote_head);
        assert_eq!(
            git(&materialization.path, ["rev-parse", "HEAD"]),
            remote_head
        );
        assert_eq!(
            git(&fixture.remote, ["rev-parse", "refs/tags/authoring"]),
            fixture.head
        );
    }
}

#[tokio::test]
async fn reconcile_does_not_substitute_a_tag_for_a_missing_branch() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let remote_head = advance_origin(&fixture);
    git(&fixture.remote, ["tag", "authoring", &remote_head]);
    git(
        &fixture.remote,
        ["update-ref", "-d", "refs/heads/authoring"],
    );
    let error = handler
        .reconcile_materialization(reconcile_command(&fixture), &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, "git_fetch_failed");
    assert_eq!(
        git(&materialization.path, ["rev-parse", "HEAD"]),
        fixture.head
    );
}

#[tokio::test]
async fn reconcile_preserves_local_head_when_remote_expectation_is_stale() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    advance_origin(&fixture);
    let mut command = reconcile_command(&fixture);
    command.expected_remote_head_sha = Some(fixture.head.clone());
    let error = handler
        .reconcile_materialization(command, &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, "cas_mismatch");
    assert_eq!(
        git(&materialization.path, ["rev-parse", "HEAD"]),
        fixture.head
    );
}

#[tokio::test]
async fn same_named_tags_do_not_change_observed_branch_or_block_publication() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    git(&fixture.workspace, ["tag", "authoring"]);
    for branch in ["main", "heads/Feature", "refs/heads/literal"] {
        git(&fixture.workspace, ["branch", "-m", branch]);
        git(&fixture.workspace, ["tag", branch]);
        let observed = crate::workspace::inspect_repository(&fixture.workspace)
            .await
            .unwrap();
        assert_eq!(observed.current_branch.as_deref(), Some(branch));
    }
    let target = checkpoint(&materialization.path, "local.txt");
    let (_, status) = handler
        .materialization(&fixture.fence(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(status.branch, "authoring");
    handler
        .git_push(
            GitPushCommand {
                materialization: Some(fixture.fence()),
                remote_name: "origin".to_owned(),
                branch_name: "authoring".to_owned(),
                commit_sha: target.clone(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        target
    );
    assert_eq!(
        git(&materialization.path, ["rev-parse", "refs/tags/authoring"]),
        fixture.head
    );
}

#[tokio::test]
async fn observation_distinguishes_detached_head_from_non_branch_symbolic_head() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    git(&fixture.workspace, ["checkout", "--detach"]);
    let observed = crate::workspace::inspect_repository(&fixture.workspace)
        .await
        .unwrap();
    assert_eq!(observed.current_branch, None);
    let error = handler
        .git
        .status(&fixture.workspace, None, &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, "detached_head");

    git(&fixture.workspace, ["tag", "non-branch"]);
    git(
        &fixture.workspace,
        ["symbolic-ref", "HEAD", "refs/tags/non-branch"],
    );
    assert!(crate::workspace::inspect_repository(&fixture.workspace)
        .await
        .is_err());
    let error = handler
        .git
        .status(&fixture.workspace, None, &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_branch");
}

#[tokio::test]
async fn ancestry_check_preserves_git_errors() {
    let fixture = GitFixture::new();
    let error = fixture
        .handler()
        .git
        .is_ancestor(
            &fixture.workspace,
            &"0".repeat(40),
            &fixture.head,
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "git_failed");
}
