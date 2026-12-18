use super::*;
use crate::{validate_and_classify_session_tool, SessionToolInputError};
use serde_json::json;

fn assert_effect(command: &str, expected: ToolMutationTier) {
    use crate::tool_permission::{authorize_tool_call, PermissionAction, ToolPermissionInputs};

    let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
        .unwrap_or_else(|error| panic!("{command}: {error}"));
    assert_eq!(meta.mutation_tier, expected, "{command}");
    assert_eq!(
        meta.concurrency,
        if expected == ToolMutationTier::ReadOnly {
            ToolConcurrency::ParallelSafe
        } else {
            ToolConcurrency::Serial
        },
        "{command}"
    );
    for (mode, action) in [
        (
            "ask",
            if expected == ToolMutationTier::ReadOnly {
                PermissionAction::Allow
            } else {
                PermissionAction::NeedsConfirmation
            },
        ),
        (
            "edits",
            if expected == ToolMutationTier::Destructive {
                PermissionAction::NeedsConfirmation
            } else {
                PermissionAction::Allow
            },
        ),
        ("skip", PermissionAction::Allow),
    ] {
        let decision = authorize_tool_call(&ToolPermissionInputs {
            tool_name: "exec_command",
            approval_mode: mode,
            routing_error: None,
            daemon_target: crate::tool_permission::DaemonToolTarget::Ready,
            invocation_meta: Some(&meta),
        });
        assert_eq!(decision.action, action, "{mode}: {command}");
    }
}

#[test]
fn embedded_programs_cannot_inherit_the_outer_commands_read_tier() {
    for command in [
        "sed -n 'w written.txt' sample.txt",
        "sed -n 's/sample/changed/w written.txt' sample.txt",
        "sed -n 'e touch marker' sample.txt",
        "sed -n '1p; w written.txt' sample.txt",
        "sed -n -e 1p -e 'w written.txt' sample.txt",
        "sed -n -f script.sed sample.txt",
        "sed -nfscript.sed sample.txt",
        "sed -n --file=script.sed sample.txt",
        "sed -n -i '' 'e touch marker' sample.txt",
        "sed -n --expression='e touch marker' sample.txt",
        "rg --pre ./preprocessor.sh sample sample.txt",
        "rg --pre=./preprocessor.sh sample sample.txt",
        "rg --hostname-bin=./hostname.sh sample sample.txt",
        "git diff --ext-diff",
        "git diff --ext-d",
        "git show --textconv HEAD",
    ] {
        assert_effect(command, ToolMutationTier::Destructive);
    }
}

#[test]
fn wrappers_cannot_hide_the_effect_of_the_command_they_execute() {
    for command in [
        "env MODE=test rm -rf build",
        "env -- MODE=test rm -rf build",
        "env -i -u MODE --chdir=. command -- rm -rf build",
        "/usr/bin/env --unset=MODE exec -a cleanup rm -rf build",
        "env -S 'rm -rf build'",
        "command -p rm -rf build",
        "sudo -u root rm -rf build",
        "trap 'rm -rf build' EXIT",
        "exec bash -c 'rm -rf build'",
        "env --unknown rm -rf build",
    ] {
        assert_effect(command, ToolMutationTier::Destructive);
    }
    for command in [
        "env MODE=test cat sample.txt",
        "command -- cat sample.txt",
        "command -v rm",
        "exec -a reader cat sample.txt",
        "./env cat sample.txt",
    ] {
        assert_effect(command, ToolMutationTier::Mutating);
    }
    for command in [
        "env MODE=test git commit -m checkpoint",
        "command -- git push origin main",
        "exec git pull --ff-only",
    ] {
        assert!(
            validate_and_classify_session_tool("exec_command", &json!({"cmd": command})).is_err(),
            "{command}"
        );
    }
    let nested = format!("{}cat sample.txt", "env ".repeat(10));
    assert_effect(&nested, ToolMutationTier::Destructive);
}

#[test]
fn shell_expansion_is_not_proof_of_literal_read_arguments() {
    for command in [
        "find . -del*",
        "find . -delet?",
        "find . -delet[e]",
        "find . -{delete,print}",
        "rg --pre{=,=sh} pattern payload.sh",
        "rg --pr* pattern payload.sh",
        "git diff --out*",
        "cat *",
        "ls ~HOME",
        "git show HEAD~1",
        "cat foo^bar",
        "cat foo#bar",
        "cat =sh",
    ] {
        assert_effect(command, ToolMutationTier::Destructive);
    }
    for command in [
        "find . -name '*.rs'",
        "rg -g\"*.rs\" pattern src",
        "git show 'HEAD~1'",
        "cat 'foo^bar' 'foo#bar' '=sh'",
        "cat file\\*name",
    ] {
        assert_effect(command, ToolMutationTier::ReadOnly);
    }
    for command in [
        "find . -de\\lete",
        "find . -de\"lete\"",
        "rg --pr\"e\" ./script pattern .",
    ] {
        assert_effect(command, ToolMutationTier::Destructive);
    }
}

#[test]
fn executable_paths_do_not_erase_the_difference_between_system_and_local_programs() {
    for command in [
        "./cat sample.txt",
        "tools/rg sample .",
        "/tmp/cat sample.txt",
        "/usr/bin/../local/bin/cat sample.txt",
    ] {
        assert_effect(command, ToolMutationTier::Mutating);
    }
    for command in [
        "cat sample.txt",
        "/bin/cat sample.txt",
        "/usr/bin/cat sample.txt",
        "/usr/bin/nl -ba sample.txt",
    ] {
        assert_effect(command, ToolMutationTier::ReadOnly);
    }
}

#[test]
fn redirects_are_effects_and_not_command_arguments() {
    for command in [
        "cat < sample.txt",
        "<sample.txt cat",
        "cat 0<sample.txt",
        "ls 2>/dev/null",
        "ls 2>>/dev/null",
        "ls 2>&1",
        "cat 0<&3",
        "ls 2>&-",
        "ls 2>&1-",
        "ls &>/dev/null",
        "ls >| /dev/null",
        "ls >'/dev/null' 2>&1 | head",
        "nl < sample.txt | sed -n '1,5p'",
        "sed 2>/dev/null -n '1p' sample.txt",
        "cat \"2\">/dev/null sample.txt",
        "cat 2 >/dev/null sample.txt",
    ] {
        assert_effect(command, ToolMutationTier::ReadOnly);
    }
    for command in [
        "cat sample.txt > copied.txt",
        "cat sample.txt >> copied.txt",
        "cat <>sample.txt",
        "ls &>listing.txt",
        "ls 2>&log.txt",
        "ls >/dev/null 2>log.txt",
        "sed -n '1p' sample.txt >copied.txt",
    ] {
        assert_effect(command, ToolMutationTier::Mutating);
    }
    for command in [
        "cat >",
        "cat > >file",
        "cat <<EOF",
        "cat <<< sample",
        "cat <(touch marker)",
        "cat > /dev/null$(touch marker)",
    ] {
        assert_effect(command, ToolMutationTier::Destructive);
    }
}

#[test]
fn supported_inspection_programs_and_search_operands_remain_reads() {
    for command in [
        "nl -ba sample.txt | sed -n '1,10p'",
        "sed -En '1,10p' sample.txt",
        "sed -n '1p; 3,$p' sample.txt",
        "sed -n -e '1p' -e '5p' sample.txt",
        "sed -ne1p sample.txt",
        "sed --quiet --expression=1p sample.txt",
        "rg -e --pre sample.txt",
        "rg -ne --pre sample.txt",
        "rg -ne--pre sample.txt",
        "rg --regexp=--pre sample.txt",
        "rg -- --pre sample.txt",
        "rg -g --pre sample .",
        "git diff -- --ext-diff",
        "cat sample.txt # a comment with > redirects and an unmatched quote '\nls",
        "cat 'a#b'",
        "ls &&\n pwd",
        "cat sample.txt\n\nls",
    ] {
        assert_effect(command, ToolMutationTier::ReadOnly);
    }
    for command in [
        "ls &&",
        "ls &&; pwd",
        "ls ||",
        "ls &",
        "ls |& head",
        "(ls)",
        "cat ${FILE}",
        "cat \"$(touch marker)\"",
    ] {
        assert_effect(command, ToolMutationTier::Destructive);
    }
}

#[test]
fn repo_command_projection_is_input_sensitive() {
    let read =
        validate_and_classify_session_tool("exec_command", &json!({"cmd": "git status --short"}))
            .expect("catalog tool");
    assert!(read.requires_daemon());
    assert_eq!(read.mutation_tier, ToolMutationTier::ReadOnly);
    assert_eq!(read.concurrency, ToolConcurrency::ParallelSafe);
    assert_eq!(read.command_patterns, ["git status"]);

    let destructive =
        validate_and_classify_session_tool("exec_command", &json!({"cmd": "git reset --hard"}))
            .expect("catalog tool");
    assert_eq!(destructive.mutation_tier, ToolMutationTier::Destructive);
    assert_eq!(destructive.concurrency, ToolConcurrency::Serial);
    assert_eq!(destructive.command_patterns, ["git reset"]);

    for command in [
        json!(["/bin/sh", "-lc", "rm -rf build"]),
        json!(["bash", "-c", "git status; rm -rf build"]),
        json!(["eval", "rm -rf build"]),
    ] {
        let wrapped = validate_and_classify_session_tool(
                "exec_command",
                &json!({"cmd": command.as_array().unwrap().iter().filter_map(Value::as_str).collect::<Vec<_>>().join(" ")}),
            )
            .expect("catalog tool");
        assert_eq!(wrapped.mutation_tier, ToolMutationTier::Destructive);
        assert_eq!(wrapped.concurrency, ToolConcurrency::Serial);
    }

    for command in [
        "ls && rm -rf build",
        "git status; git reset --hard",
        "printf \"$(rm -rf build)\"",
        "(ls)",
        "ls &",
        "cat <<EOF",
    ] {
        let compound = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("catalog tool");
        assert_eq!(compound.mutation_tier, ToolMutationTier::Destructive);
        assert_eq!(compound.concurrency, ToolConcurrency::Serial);
    }

    for command in [
        "ls | head",
        "pwd && ls -la",
        "git status; git diff",
        "find . -print | head",
        "ls 2>/dev/null",
        "nl -ba README.md | sed -n '1,10p'",
    ] {
        let compound = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("catalog tool");
        assert_eq!(compound.mutation_tier, ToolMutationTier::ReadOnly);
        assert_eq!(compound.concurrency, ToolConcurrency::ParallelSafe);
    }

    let sequence = validate_and_classify_session_tool(
        "exec_command",
        &json!({"cmd": "git status && git diff"}),
    )
    .expect("catalog tool");
    assert_eq!(sequence.command_patterns, ["git status", "git diff"]);

    let quoted =
        validate_and_classify_session_tool("exec_command", &json!({"cmd": "printf '%s' 'a; b'"}))
            .expect("quoted punctuation is ordinary text");
    assert_eq!(quoted.mutation_tier, ToolMutationTier::Mutating);
}

#[test]
fn attachment_git_exclusively_owns_commit_publish_and_reconcile() {
    for (command, subcommand, action) in [
        ("git commit -m checkpoint", "commit", "commit"),
        ("git push origin main", "push", "publish"),
        ("git pull --ff-only", "pull", "reconcile"),
        ("git merge feature", "merge", "reconcile"),
        ("git rebase main", "rebase", "reconcile"),
    ] {
        let error = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect_err("owned Git operation must not reach exec classification");
        assert_eq!(
            error,
            SessionToolInputError::InvalidInput {
                tool_name: "exec_command".to_string(),
                message: format!(
                    "`git {subcommand}` is owned by `athena_attachment_git`; use `athena_attachment_git(action=\"{action}\")`."
                ),
            }
        );
    }
}

#[test]
fn attachment_git_ownership_uses_the_existing_command_parser() {
    for (command, subcommand, action) in [
        (
            "git status --short && git commit -m checkpoint",
            "commit",
            "commit",
        ),
        (
            "/usr/bin/git --no-pager -C workspace push origin main",
            "push",
            "publish",
        ),
        (
            "git -c user.name=Athena -C workspace rebase main",
            "rebase",
            "reconcile",
        ),
    ] {
        let error = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect_err("owned Git operation must be rejected in every parsed command");
        assert_eq!(
            error.input_error_message(),
            format!(
                "`git {subcommand}` is owned by `athena_attachment_git`; use `athena_attachment_git(action=\"{action}\")`."
            )
        );
    }
}

#[test]
fn non_owned_repo_commands_keep_their_existing_classification() {
    for command in [
        "git status --short",
        "git diff --stat",
        "git log -1",
        "git show HEAD",
    ] {
        let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("Git inspection remains available through exec");
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
    }

    for command in [
        "git add src/lib.rs",
        "git fetch origin",
        "git -C workspace status --short",
        "git --help commit",
        "mkdir scratch",
    ] {
        let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("non-owned mutation remains available through exec");
        assert_eq!(meta.mutation_tier, ToolMutationTier::Mutating);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
    }
}

#[test]
fn repo_command_flags_cannot_hide_mutation_behind_read_prefixes() {
    for command in ["find . -delete", "find . -exec rm {} ;"] {
        let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("catalog command");
        assert_eq!(meta.mutation_tier, ToolMutationTier::Destructive);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
    }
    for command in [
        "find . -fprint matches.txt",
        "find . -fprint0 matches.bin",
        "find . -fprintf report.txt '%p\\n'",
        "/usr/bin/find . -fls listing.txt",
        "sed -n -i.bak '1p' README.md",
        "git diff --output=changes.patch",
        "git diff --out=changes.patch",
        "git log -ochanges.patch",
        "/usr/bin/git status --output status.txt",
    ] {
        let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("catalog command");
        assert_eq!(meta.mutation_tier, ToolMutationTier::Mutating);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
    }

    for command in [
        "find . -print",
        "find . -print0",
        "find . -printf '%p\\n'",
        "find . -ls",
    ] {
        let meta = validate_and_classify_session_tool("exec_command", &json!({"cmd": command}))
            .expect("catalog command");
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
    }
}

#[test]
fn command_projection_preserves_the_canonical_shell_tokenization() {
    let words = |command| {
        shell::parse(command).map(|parsed| parsed.commands.into_iter().next().unwrap_or_default())
    };
    assert_eq!(
        words("printf '%s' \"a b\" #tag"),
        Some(vec!["printf".into(), "%s".into(), "a b".into(),])
    );
    assert_eq!(words("echo \"\""), Some(vec!["echo".into(), "".into()]));
    assert_eq!(
        words(r#"echo "a\q" "a\$b" "a\\b" "a\`b""#),
        Some(vec![
            "echo".into(),
            r"a\q".into(),
            "a$b".into(),
            r"a\b".into(),
            "a`b".into(),
        ])
    );
    assert_eq!(
        words("echo \"a\\\nb\""),
        Some(vec!["echo".into(), "ab".into()])
    );
    assert_eq!(words("echo 'unterminated"), None);
    assert!(matches!(
        validate_and_classify_session_tool(
            "exec_command",
            &json!({"cmd": "echo 'unterminated"}),
        ),
        Err(SessionToolInputError::InvalidInput { message, .. })
            if message == "$.cmd contains invalid shell quoting"
    ));
}
