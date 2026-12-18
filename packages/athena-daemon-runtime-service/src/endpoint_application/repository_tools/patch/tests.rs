use super::*;

fn apply_update(source: &str, hunks: &str) -> String {
    let patch = format!("*** Begin Patch\n*** Update File: example.py\n{hunks}*** End Patch");
    let operations = parse_patch_operations(&patch).unwrap();
    let [ParsedPatchOperation::Update { path, chunks, .. }] = operations.as_slice() else {
        panic!("expected a single file update");
    };
    apply_update_chunks(source, chunks, path).unwrap()
}

#[test]
fn fuzzy_context_preserves_python_indentation() {
    let original = "def calculate():\n    x = 10\n    y = 20\n    return x + y\n";
    let patch = "@@ def calculate():\n    x = 10\n-    y = 20\n+    y = 30\n    return x + y\n";
    assert_eq!(apply_update(original, patch), original.replace("20", "30"));
}

#[test]
fn context_survives_insertions_deletions_and_mixed_line_endings() {
    let original = "header\r\nold\n  “middle”  \nremove\r\n\nlast  \r";
    let patch = concat!(
        "@@\n header\n-old\n+one\n+two\n \"middle\"\n-remove\n\n",
        "@@\n last\n+end\n*** End of File\n",
    );
    assert_eq!(
        apply_update(original, patch),
        "header\r\none\r\ntwo\r\n  “middle”  \n\nlast  \rend\r\n"
    );
}

#[test]
fn explicit_whitespace_edits_are_not_context() {
    assert_eq!(
        apply_update("    x\r\n    y", "@@\n-    x\n+  x\n   y\n"),
        "  x\r\n    y\r\n"
    );
}

fn update_chunk(anchor: Option<&str>, old_lines: &[&str], new_lines: &[&str]) -> ParsedUpdateChunk {
    ParsedUpdateChunk {
        anchor: anchor.map(str::to_owned),
        old_lines: old_lines.iter().map(|line| (*line).to_owned()).collect(),
        new_lines: new_lines
            .iter()
            .map(|line| UpdateLine::Added((*line).to_owned()))
            .collect(),
        end_of_file: false,
    }
}

#[test]
fn patch_sequence_prefers_exact_matches_before_lenient_matches() {
    let lines = source_lines("target   \ntarget");
    let pattern = vec!["target".to_owned()];
    let eof_lines = source_lines("target\ntarget   ");

    assert_eq!(find_patch_sequence(&lines, &pattern, 0, false), Some(1));
    assert_eq!(find_patch_sequence(&eof_lines, &pattern, 0, true), Some(1));
}

#[test]
fn every_update_chunk_uses_progressive_context_matching() {
    let old_content = concat!(
        "exact old\n",
        "trailing old   \n",
        "    indented old\n",
        "Use “smart”—space\u{00a0}here\n",
    );
    let chunks = vec![
        update_chunk(None, &["exact old"], &["exact new"]),
        update_chunk(None, &["trailing old"], &["trailing new"]),
        update_chunk(None, &["indented old"], &["indented new"]),
        update_chunk(None, &["Use \"smart\"-space here"], &["normalized new"]),
    ];

    assert_eq!(
        apply_update_chunks(old_content, &chunks, "example.txt").unwrap(),
        "exact new\ntrailing new\nindented new\nnormalized new\n",
    );
}

#[test]
fn update_anchors_use_progressive_matching() {
    let chunks = vec![update_chunk(Some("section"), &["old"], &["new"])];

    assert_eq!(
        apply_update_chunks("section   \nold\n", &chunks, "example.txt").unwrap(),
        "section   \nnew\n",
    );
}

#[test]
fn update_failure_identifies_hunk_and_bounds_expected_context() {
    let expected = (0..20)
        .map(|index| format!("missing line {index}: {}", "x".repeat(256)))
        .collect::<Vec<_>>();
    let chunks = vec![
        update_chunk(None, &["present"], &["changed"]),
        ParsedUpdateChunk {
            old_lines: expected,
            new_lines: vec![UpdateLine::Added("replacement".to_owned())],
            ..ParsedUpdateChunk::default()
        },
    ];

    let error = apply_update_chunks("present\n", &chunks, "README.md").unwrap_err();

    assert_eq!(error.code, "patch_conflict");
    assert!(error
        .message
        .starts_with("update hunk 2 context not found in README.md; expected:\n"));
    assert!(error.message.contains("missing line 0"));
    assert!(!error.message.contains("missing line 19"));
    assert!(error.message.ends_with('…'));
    assert!(error.message.len() <= MAX_PATCH_FAILURE_CONTEXT_BYTES + 128);
}

#[test]
fn prepared_patch_does_not_overwrite_a_concurrent_change() {
    let temporary = tempfile::tempdir().expect("create temporary directory");
    let root = temporary.path().join("workspace");
    let git_dir = temporary.path().join("git");
    fs::create_dir_all(&root).expect("create workspace");
    fs::create_dir_all(&git_dir).expect("create git directory");

    let workspace_id = "00000000-0000-4000-8000-000000000001";
    let command_id = "00000000-0000-4000-8000-000000000002";
    let target = root.join("README.md");
    fs::write(&target, "initial\n").expect("write initial file");

    let stage = patch_stage_path(&root, command_id, 0);
    write_patch_stage(&stage, b"updated\n", None).expect("write patch stage");
    let journal_path =
        patch_journal_path(&git_dir, workspace_id, command_id).expect("journal path");
    let mut journal = PatchJournal {
        version: PATCH_JOURNAL_VERSION,
        workspace_id: workspace_id.to_owned(),
        command_id: command_id.to_owned(),
        state: PatchJournalState::Prepared,
        operations: vec![PatchJournalOperation {
            index: 0,
            kind: PatchOperationKind::Update,
            source_relative_path: "README.md".to_owned(),
            target_relative_path: "README.md".to_owned(),
            old_sha256: Some(sha256_hex(b"initial\n")),
            new_sha256: Some(sha256_hex(b"updated\n")),
            unix_mode: None,
        }],
        content: Value::Null,
        metadata: Value::Null,
    };
    write_patch_journal(&journal_path, &journal).expect("write patch journal");

    fs::write(&target, "concurrent\n").expect("write concurrent change");
    let error = complete_patch_journal(&root, &journal_path, &mut journal)
        .expect_err("concurrent change must reject publication");

    assert_eq!(
        error.code,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE
    );
    assert!(error.message.contains("patch_transaction_conflict"));
    assert_eq!(fs::read_to_string(&target).unwrap(), "concurrent\n");
}

#[test]
fn only_unpublished_journal_failures_release_stage_ownership() {
    let error =
        EndpointApplicationError::known_unavailable("repository_tool_io_failed", "fsync failed");
    let unpublished = PatchJournalWriteError::Unpublished(error.clone());
    let published = PatchJournalWriteError::Published(error);

    assert!(matches!(
        unpublished,
        PatchJournalWriteError::Unpublished(_)
    ));
    let published = match published {
        PatchJournalWriteError::Published(error) => patch_outcome_ambiguous(error),
        PatchJournalWriteError::Unpublished(_) => unreachable!(),
    };
    assert_eq!(
        published.code,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE
    );
}

#[test]
fn unreadable_published_journal_is_an_unknown_patch_outcome() {
    let temporary = tempfile::tempdir().expect("create temporary directory");
    let root = temporary.path().join("workspace");
    let git_dir = temporary.path().join("git");
    fs::create_dir_all(&root).expect("create workspace");
    fs::create_dir_all(&git_dir).expect("create git directory");
    let workspace_id = "00000000-0000-4000-8000-000000000001";
    let command_id = "00000000-0000-4000-8000-000000000002";
    let journal_path =
        patch_journal_path(&git_dir, workspace_id, command_id).expect("journal path");
    fs::create_dir_all(journal_path.parent().expect("journal parent"))
        .expect("create journal parent");
    fs::write(&journal_path, b"not-json\n").expect("publish malformed journal");

    let error = apply_patch(
        &root,
        &git_dir,
        workspace_id,
        command_id,
        &root,
        &Map::new(),
    )
    .expect_err("published journal cannot be treated as a preflight rejection");
    assert_eq!(
        error.code,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE
    );
}
