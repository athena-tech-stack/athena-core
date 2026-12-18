use super::*;

fn push_command(fixture: &GitFixture, target: &str) -> GitPushCommand {
    GitPushCommand {
        materialization: Some(fixture.fence()),
        remote_name: "origin".to_owned(),
        branch_name: "authoring".to_owned(),
        commit_sha: target.to_owned(),
    }
}

fn checkpoint(path: &Path, name: &str) -> String {
    std::fs::write(path.join(name), name).unwrap();
    git(path, ["add", name]);
    git(path, ["commit", "-m", name]);
    git(path, ["rev-parse", "HEAD"])
}

// Git invokes receive-pack after the endpoint's ls-remote observation. This
// injects a real remote race or transport failure without test-only production hooks.
fn receive_pack(fixture: &GitFixture, script: &str) {
    let path = fixture._temp.path().join("receive-pack.sh");
    std::fs::write(&path, format!("#!/bin/sh\nset -eu\n{script}\n")).unwrap();
    git(
        &fixture.workspace,
        [
            "config",
            "remote.origin.receivepack",
            &format!("sh '{}'", path.display()),
        ],
    );
}

#[tokio::test]
async fn publish_exact_lease_rejects_remote_creation_and_advancement_races() {
    for missing in [true, false] {
        let fixture = GitFixture::new();
        let handler = fixture.handler();
        let materialization = fixture.ensure(&handler).await;
        let concurrent_head = checkpoint(&materialization.path, "concurrent.txt");
        // Make the concurrent commit available on origin without moving the
        // branch being published. It is an ancestor of the intended target.
        git(
            &materialization.path,
            ["push", "origin", "HEAD:refs/heads/race-source"],
        );
        let target = checkpoint(&materialization.path, "target.txt");
        if missing {
            git(
                &fixture.remote,
                ["update-ref", "-d", "refs/heads/authoring"],
            );
        }
        receive_pack(
            &fixture,
            &format!(
                "git --git-dir=\"$1\" update-ref refs/heads/authoring {concurrent_head}\nexec git-receive-pack \"$@\""
            ),
        );
        let error = handler
            .git_push(push_command(&fixture, &target), &CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(error.code, "remote_head_changed");
        assert_eq!(error.certainty, FailureCertainty::Known);
        assert_eq!(
            git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
            concurrent_head
        );
        assert_eq!(git(&materialization.path, ["rev-parse", "HEAD"]), target);
    }
}

#[tokio::test]
async fn publish_never_rewinds_an_existing_origin_branch() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    fixture.ensure(&handler).await;
    let remote_head = checkpoint(&fixture.workspace, "advanced.txt");
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    let error = handler
        .git_push(
            push_command(&fixture, &fixture.head),
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "non_fast_forward");
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        remote_head
    );
}

#[tokio::test]
async fn publish_verifies_success_after_receive_pack_exits_unsuccessfully() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = checkpoint(&materialization.path, "target.txt");
    receive_pack(&fixture, "git-receive-pack \"$@\"\nexit 1");
    let command = push_command(&fixture, &target);
    for _ in 0..2 {
        let result = handler
            .git_push(command.clone(), &CancellationToken::new())
            .await
            .unwrap();
        let command_result::Outcome::GitPush(pushed) = result else {
            panic!("unexpected push outcome");
        };
        assert_eq!(pushed.remote_head_sha, target);
        assert_eq!(
            git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
            target
        );
    }
}

#[tokio::test]
async fn publish_unverifiable_transport_failure_remains_unknown() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = checkpoint(&materialization.path, "target.txt");
    receive_pack(
        &fixture,
        "git-receive-pack \"$@\"\nmv \"$1\" \"$1.unavailable\"\nexit 1",
    );
    let error = handler
        .git_push(push_command(&fixture, &target), &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.certainty, FailureCertainty::Unknown);
    // Publication did reach origin even though postflight could not observe it.
    std::fs::rename(
        fixture.remote.with_extension("git.unavailable"),
        &fixture.remote,
    )
    .unwrap();
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        target
    );
    handler
        .git_push(push_command(&fixture, &target), &CancellationToken::new())
        .await
        .unwrap();
}

#[tokio::test]
async fn publish_fetches_unavailable_origin_history_before_checking_ancestry() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = checkpoint(&materialization.path, "local.txt");
    let peer = fixture._temp.path().join("peer");
    git(
        fixture._temp.path(),
        [
            "clone",
            fixture.remote.to_str().unwrap(),
            peer.to_str().unwrap(),
        ],
    );
    git(&peer, ["checkout", "authoring"]);
    git(&peer, ["config", "user.name", "Peer"]);
    git(&peer, ["config", "user.email", "peer@example.com"]);
    let remote_head = checkpoint(&peer, "peer.txt");
    git(&peer, ["push", "origin", "authoring"]);
    assert!(
        !handler
            .git
            .run(
                &materialization.path,
                ["cat-file", "-e", &remote_head],
                &CancellationToken::new()
            )
            .await
            .unwrap()
            .success
    );
    let error = handler
        .git_push(push_command(&fixture, &target), &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.code, "non_fast_forward");
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        remote_head
    );
    assert_eq!(git(&materialization.path, ["rev-parse", "HEAD"]), target);
}

#[tokio::test]
async fn publish_transport_failure_does_not_misclassify_later_remote_movement_as_rejection() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = checkpoint(&materialization.path, "target.txt");
    receive_pack(&fixture, &format!("git-receive-pack \"$@\"\ngit --git-dir=\"$1\" update-ref -d refs/heads/authoring {target}\nexit 1"));
    let error = handler
        .git_push(push_command(&fixture, &target), &CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.certainty, FailureCertainty::Unknown);
    assert_eq!(error.code, "git_push_failed");
}

#[tokio::test]
async fn publish_updates_only_the_selected_branch_even_with_follow_tags_enabled() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;
    let target = checkpoint(&materialization.path, "target.txt");
    git(&materialization.path, ["config", "push.followTags", "true"]);
    git(
        &materialization.path,
        ["tag", "-a", "unpublished-tag", "-m", "local tag"],
    );
    handler
        .git_push(push_command(&fixture, &target), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        target
    );
    assert_eq!(git(&fixture.remote, ["tag", "--list"]), "");
}

#[tokio::test]
async fn publish_creates_missing_origin_branch_from_athena_published_seed() {
    for checkpoint in [false, true] {
        let fixture = GitFixture::new();
        git(
            &fixture.remote,
            ["update-ref", "-d", "refs/heads/authoring"],
        );
        let handler = fixture.handler();
        let materialization = fixture.ensure(&handler).await;
        if checkpoint {
            std::fs::write(materialization.path.join("local.txt"), "local\n").unwrap();
            git(&materialization.path, ["add", "local.txt"]);
            git(&materialization.path, ["commit", "-m", "checkpoint"]);
        }
        let target = git(&materialization.path, ["rev-parse", "HEAD"]);
        let command = GitPushCommand {
            materialization: Some(fixture.fence()),
            remote_name: "origin".to_owned(),
            branch_name: "authoring".to_owned(),
            commit_sha: target.clone(),
        };
        // Branch creation publishes an Athena seed without creating an origin
        // ref. Both the untouched seed and a later checkpoint must be pushable.
        for _ in 0..2 {
            let pushed = handler
                .git_push(command.clone(), &CancellationToken::new())
                .await
                .unwrap();
            let command_result::Outcome::GitPush(pushed) = pushed else {
                panic!("unexpected push outcome");
            };
            assert_eq!(pushed.remote_head_sha, target);
            assert_eq!(
                git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
                target
            );
        }
    }
}

#[tokio::test]
async fn publish_fast_forwards_from_the_observed_origin_head_after_reconcile() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;

    std::fs::write(materialization.path.join("local.txt"), "local\n").unwrap();
    git(&materialization.path, ["add", "local.txt"]);
    git(&materialization.path, ["commit", "-m", "local change"]);

    std::fs::write(fixture.workspace.join("remote.txt"), "remote\n").unwrap();
    git(&fixture.workspace, ["add", "remote.txt"]);
    git(&fixture.workspace, ["commit", "-m", "remote change"]);
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    let remote_head_before_reconcile = git(&fixture.workspace, ["rev-parse", "HEAD"]);

    let reconciled = handler
        .reconcile_materialization(
            ReconcileMaterializationCommand {
                materialization: Some(fixture.fence()),
                remote_name: "origin".to_owned(),
                branch_name: "authoring".to_owned(),
                mode: MaterializationReconcileMode::Rebase as i32,
                expected_remote_head_sha: None,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::MaterializationReconciled(reconciled) = reconciled else {
        panic!("unexpected reconcile outcome");
    };
    let local_head = reconciled.head_sha;
    assert_ne!(local_head, remote_head_before_reconcile);

    let pushed = handler
        .git_push(
            GitPushCommand {
                materialization: Some(fixture.fence()),
                remote_name: "origin".to_owned(),
                branch_name: "authoring".to_owned(),
                commit_sha: local_head.clone(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::GitPush(pushed) = pushed else {
        panic!("unexpected push outcome");
    };
    assert_eq!(pushed.remote_head_sha, local_head);
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        local_head
    );
}

#[tokio::test]
async fn publish_rejects_diverged_origin_history() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;

    std::fs::write(materialization.path.join("local.txt"), "local\n").unwrap();
    git(&materialization.path, ["add", "local.txt"]);
    git(&materialization.path, ["commit", "-m", "local change"]);

    std::fs::write(fixture.workspace.join("remote.txt"), "remote\n").unwrap();
    git(&fixture.workspace, ["add", "remote.txt"]);
    git(&fixture.workspace, ["commit", "-m", "remote change"]);
    git(
        &fixture.workspace,
        ["push", "origin", "HEAD:refs/heads/authoring"],
    );
    let remote_head = git(&fixture.workspace, ["rev-parse", "HEAD"]);
    let local_head = git(&materialization.path, ["rev-parse", "HEAD"]);

    let error = handler
        .git_push(
            GitPushCommand {
                materialization: Some(fixture.fence()),
                remote_name: "origin".to_owned(),
                branch_name: "authoring".to_owned(),
                commit_sha: local_head,
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "non_fast_forward");
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        remote_head
    );
}

#[tokio::test]
async fn publish_pushes_the_prepared_commit_when_local_head_moves() {
    let fixture = GitFixture::new();
    let handler = fixture.handler();
    let materialization = fixture.ensure(&handler).await;

    std::fs::write(materialization.path.join("prepared.txt"), "prepared\n").unwrap();
    git(&materialization.path, ["add", "prepared.txt"]);
    git(&materialization.path, ["commit", "-m", "prepared"]);
    let prepared_head = git(&materialization.path, ["rev-parse", "HEAD"]);

    std::fs::write(materialization.path.join("later.txt"), "later\n").unwrap();
    git(&materialization.path, ["add", "later.txt"]);
    git(&materialization.path, ["commit", "-m", "later"]);
    let later_head = git(&materialization.path, ["rev-parse", "HEAD"]);

    let pushed = handler
        .git_push(
            GitPushCommand {
                materialization: Some(fixture.fence()),
                remote_name: "origin".to_owned(),
                branch_name: "authoring".to_owned(),
                commit_sha: prepared_head.clone(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let command_result::Outcome::GitPush(pushed) = pushed else {
        panic!("unexpected push outcome");
    };
    assert_eq!(pushed.remote_head_sha, prepared_head);
    assert_eq!(
        git(&fixture.remote, ["rev-parse", "refs/heads/authoring"]),
        prepared_head
    );
    assert_eq!(
        git(&materialization.path, ["rev-parse", "HEAD"]),
        later_head
    );
}
