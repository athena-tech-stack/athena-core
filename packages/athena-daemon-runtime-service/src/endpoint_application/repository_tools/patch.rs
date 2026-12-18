use super::*;

const MAX_PATCH_FAILURE_CONTEXT_LINES: usize = 12;
const MAX_PATCH_FAILURE_CONTEXT_BYTES: usize = 2 * 1024;

#[derive(Debug, PartialEq, Eq)]
enum ParsedPatchOperation {
    Add {
        path: String,
        lines: Vec<String>,
    },
    Update {
        path: String,
        move_path: Option<String>,
        chunks: Vec<ParsedUpdateChunk>,
    },
    Delete {
        path: String,
    },
}

impl ParsedPatchOperation {
    fn kind(&self) -> PatchOperationKind {
        match self {
            Self::Add { .. } => PatchOperationKind::Add,
            Self::Update { .. } => PatchOperationKind::Update,
            Self::Delete { .. } => PatchOperationKind::Delete,
        }
    }

    fn path(&self) -> &str {
        match self {
            Self::Add { path, .. } | Self::Update { path, .. } | Self::Delete { path } => path,
        }
    }

    fn move_path(&self) -> Option<&str> {
        match self {
            Self::Update { move_path, .. } => move_path.as_deref(),
            Self::Add { .. } | Self::Delete { .. } => None,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct ParsedUpdateChunk {
    anchor: Option<String>,
    old_lines: Vec<String>,
    new_lines: Vec<UpdateLine>,
    end_of_file: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum UpdateLine {
    Context(usize),
    Added(String),
}

impl ParsedUpdateChunk {
    fn push_context(&mut self, line: String) {
        // A fuzzy match can differ from the patch. Keep the source line verbatim.
        self.new_lines
            .push(UpdateLine::Context(self.old_lines.len()));
        self.old_lines.push(line);
    }

    fn has_lines(&self) -> bool {
        !self.old_lines.is_empty() || !self.new_lines.is_empty()
    }
}

pub(in crate::endpoint_application) fn recover_patch_transactions(
    root: &Path,
    git_dir: &Path,
    workspace_id: &str,
) -> ApplicationResult<()> {
    let directory = patch_journal_directory(git_dir, workspace_id);
    let metadata = match fs::symlink_metadata(&directory) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(file_error(error)),
    };
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            "repository patch transaction directory is unsafe",
        ));
    }
    let mut entries = fs::read_dir(&directory)
        .map_err(file_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(file_error)?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        let file_type = entry.file_type().map_err(file_error)?;
        if file_type.is_symlink() || !file_type.is_file() {
            return Err(EndpointApplicationError::known_internal(
                "patch_transaction_invalid",
                format!(
                    "unexpected entry in patch transaction directory: {}",
                    entry.path().display()
                ),
            ));
        }
        let journal_path = entry.path();
        if journal_path.extension().and_then(|value| value.to_str()) == Some("tmp") {
            // A temporary journal is not a commit record. It can only be left
            // by a crash before the atomic rename that publishes the journal.
            fs::remove_file(&journal_path).map_err(file_error)?;
            continue;
        }
        let mut journal = load_patch_journal(&journal_path)?;
        validate_patch_journal(&journal, workspace_id, None)?;
        let expected_name = format!("{}.json", journal.command_id);
        if journal_path.file_name().and_then(|value| value.to_str()) != Some(&expected_name) {
            return Err(EndpointApplicationError::known_internal(
                "patch_transaction_invalid",
                "repository patch journal name does not match its command identity",
            ));
        }
        complete_patch_journal(root, &journal_path, &mut journal)?;
    }
    Ok(())
}

pub(super) fn apply_patch(
    root: &Path,
    git_dir: &Path,
    workspace_id: &str,
    command_id: &str,
    working_directory: &Path,
    parameters: &Map<String, Value>,
) -> ApplicationResult<(Value, Option<Value>)> {
    let journal_path = patch_journal_path(git_dir, workspace_id, command_id)?;
    let journal_exists = match fs::symlink_metadata(&journal_path) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(patch_outcome_ambiguous(file_error(error))),
    };
    if journal_exists {
        // An existing command journal may own partially applied files. Even
        // inability to read or validate it cannot prove the patch untouched.
        let mut journal = load_patch_journal(&journal_path).map_err(patch_outcome_ambiguous)?;
        validate_patch_journal(&journal, workspace_id, Some(command_id))
            .map_err(patch_outcome_ambiguous)?;
        complete_patch_journal(root, &journal_path, &mut journal)?;
        return Ok((journal.content, Some(journal.metadata)));
    }

    let patch_text = required_string(parameters, "patch_text", true)?;
    if patch_text.len() > MAX_PATCH_TEXT_BYTES {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "patch_too_large",
            format!("patch_text exceeds {MAX_PATCH_TEXT_BYTES} bytes"),
        ));
    }
    let parsed = parse_patch_operations(patch_text)?;
    if parsed.len() > MAX_PATCH_FILES {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "patch_too_large",
            format!("patch touches more than {MAX_PATCH_FILES} files"),
        ));
    }
    let mut touched_paths = BTreeSet::new();
    let mut prepared = Vec::with_capacity(parsed.len());
    let mut transaction_bytes = 0_usize;

    for (index, operation) in parsed.into_iter().enumerate() {
        let kind = operation.kind();
        let source = resolve_tool_path(root, working_directory, operation.path(), false)?;
        let target = if let Some(move_path) = operation.move_path() {
            resolve_tool_path(root, working_directory, move_path, false)?
        } else {
            source.clone()
        };
        let source_relative = repo_relative(root, &source)?;
        let target_relative = repo_relative(root, &target)?;
        for relative in BTreeSet::from([source_relative.clone(), target_relative.clone()]) {
            if !touched_paths.insert(relative.clone()) {
                return Err(EndpointApplicationError::known_conflict(
                    "patch_conflict",
                    format!("patch touches the same path more than once: {relative}"),
                ));
            }
        }

        let (old_content, new_content, old_sha256, new_sha256, unix_mode) = match &operation {
            ParsedPatchOperation::Add { lines, .. } => {
                if fs::symlink_metadata(&source).is_ok() {
                    return Err(EndpointApplicationError::known_conflict(
                        "patch_conflict",
                        format!("cannot add file that already exists: {source_relative}"),
                    ));
                }
                let content = patch_lines_to_text(lines);
                let digest = sha256_hex(content.as_bytes());
                (String::new(), content, None, Some(digest), None)
            }
            ParsedPatchOperation::Update { chunks, .. } => {
                let (bytes, digest) = read_workspace_file(root, &source_relative, MAX_FILE_BYTES)?;
                let old_content = String::from_utf8(bytes).map_err(|error| {
                    EndpointApplicationError::known_invalid_argument(
                        "invalid_text_file",
                        format!("{source_relative} is not UTF-8: {error}"),
                    )
                })?;
                if source != target && fs::symlink_metadata(&target).is_ok() {
                    return Err(EndpointApplicationError::known_conflict(
                        "patch_conflict",
                        format!("move target already exists: {target_relative}"),
                    ));
                }
                let new_content = apply_update_chunks(&old_content, chunks, &source_relative)?;
                let old_sha256 = encode_hex(&digest);
                let new_sha256 = sha256_hex(new_content.as_bytes());
                #[cfg(unix)]
                let unix_mode = {
                    use std::os::unix::fs::PermissionsExt;
                    Some(
                        fs::metadata(&source)
                            .map_err(file_error)?
                            .permissions()
                            .mode(),
                    )
                };
                #[cfg(not(unix))]
                let unix_mode = None;
                (
                    old_content,
                    new_content,
                    Some(old_sha256),
                    Some(new_sha256),
                    unix_mode,
                )
            }
            ParsedPatchOperation::Delete { .. } => {
                let (bytes, digest) = read_workspace_file(root, &source_relative, MAX_FILE_BYTES)?;
                let old_content = String::from_utf8(bytes).map_err(|error| {
                    EndpointApplicationError::known_invalid_argument(
                        "invalid_text_file",
                        format!("{source_relative} is not UTF-8: {error}"),
                    )
                })?;
                (
                    old_content,
                    String::new(),
                    Some(encode_hex(&digest)),
                    None,
                    None,
                )
            }
        };
        transaction_bytes = transaction_bytes
            .checked_add(old_content.len())
            .and_then(|value| value.checked_add(new_content.len()))
            .ok_or_else(|| {
                EndpointApplicationError::known_resource_exhausted(
                    "patch_too_large",
                    "patch size overflow",
                )
            })?;
        if transaction_bytes > MAX_PATCH_TRANSACTION_BYTES {
            return Err(EndpointApplicationError::known_resource_exhausted(
                "patch_too_large",
                format!(
                    "patch transaction exceeds {MAX_PATCH_TRANSACTION_BYTES} source and result bytes"
                ),
            ));
        }
        prepared.push(PreparedPatchOperation {
            journal: PatchJournalOperation {
                index,
                kind,
                source_relative_path: source_relative,
                target_relative_path: target_relative,
                old_sha256,
                new_sha256,
                unix_mode,
            },
            old_content,
            new_content,
        });
    }

    let (content, metadata) = patch_receipt(&prepared);
    let mut staged_paths = Vec::new();
    for operation in &prepared {
        if operation.journal.new_sha256.is_none() {
            continue;
        }
        let staged_path = patch_stage_path(root, command_id, operation.journal.index);
        if let Err(error) = write_patch_stage(
            &staged_path,
            operation.new_content.as_bytes(),
            operation.journal.unix_mode,
        ) {
            cleanup_patch_stages(&staged_paths);
            return Err(error);
        }
        staged_paths.push(staged_path);
    }

    let mut journal = PatchJournal {
        version: PATCH_JOURNAL_VERSION,
        workspace_id: workspace_id.to_owned(),
        command_id: command_id.to_owned(),
        state: PatchJournalState::Prepared,
        operations: prepared
            .into_iter()
            .map(|operation| operation.journal)
            .collect(),
        content: content.clone(),
        metadata: metadata.clone(),
    };
    if let Err(error) = write_patch_journal(&journal_path, &journal) {
        match error {
            PatchJournalWriteError::Unpublished(error) => {
                cleanup_patch_stages(&staged_paths);
                return Err(error);
            }
            PatchJournalWriteError::Published(error) => {
                // The durable journal now owns every stage. Removing one here
                // would make same-command replay and startup recovery unable
                // to finish the published transaction.
                return Err(patch_outcome_ambiguous(error));
            }
        }
    }
    complete_patch_journal(root, &journal_path, &mut journal)?;
    Ok((content, Some(metadata)))
}

fn parse_patch_operations(patch_text: &str) -> ApplicationResult<Vec<ParsedPatchOperation>> {
    let normalized = patch_text.replace("\r\n", "\n").replace('\r', "\n");
    let normalized = normalized.trim();
    if normalized.is_empty() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_patch",
            "patch_text is required",
        ));
    }
    let lines = normalized.split('\n').collect::<Vec<_>>();
    if lines.first() != Some(&"*** Begin Patch") {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_patch",
            "invalid patch format: missing Begin marker",
        ));
    }
    let mut operations = Vec::new();
    let mut index = 1;
    while index < lines.len() {
        let line = lines[index];
        if line == "*** End Patch" {
            if index != lines.len() - 1 {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    "invalid patch format: content after End marker",
                ));
            }
            if operations.is_empty() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    "patch is empty",
                ));
            }
            return Ok(operations);
        }
        if let Some(path) = line.strip_prefix("*** Add File: ") {
            let path = path.trim();
            if path.is_empty() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    "Add File path is required",
                ));
            }
            index += 1;
            let mut contents = Vec::new();
            while index < lines.len() && !is_patch_operation_header(lines[index]) {
                let content = lines[index].strip_prefix('+').ok_or_else(|| {
                    EndpointApplicationError::known_invalid_argument(
                        "invalid_patch",
                        format!("invalid add file line for {path}: {}", lines[index]),
                    )
                })?;
                contents.push(content.to_owned());
                index += 1;
            }
            operations.push(ParsedPatchOperation::Add {
                path: path.to_owned(),
                lines: contents,
            });
            continue;
        }
        if let Some(path) = line.strip_prefix("*** Update File: ") {
            let path = path.trim();
            if path.is_empty() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    "Update File path is required",
                ));
            }
            index += 1;
            let move_path = if index < lines.len() {
                lines[index]
                    .strip_prefix("*** Move to: ")
                    .map(str::trim)
                    .map(|path| {
                        if path.is_empty() {
                            Err(EndpointApplicationError::known_invalid_argument(
                                "invalid_patch",
                                "Move target path is required",
                            ))
                        } else {
                            Ok(path.to_owned())
                        }
                    })
                    .transpose()?
            } else {
                None
            };
            if move_path.is_some() {
                index += 1;
            }
            let chunks = parse_update_chunks(&lines, &mut index, path)?;
            operations.push(ParsedPatchOperation::Update {
                path: path.to_owned(),
                move_path,
                chunks,
            });
            continue;
        }
        if let Some(path) = line.strip_prefix("*** Delete File: ") {
            let path = path.trim();
            if path.is_empty() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    "Delete File path is required",
                ));
            }
            operations.push(ParsedPatchOperation::Delete {
                path: path.to_owned(),
            });
            index += 1;
            if index < lines.len() && !is_patch_operation_header(lines[index]) {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    format!("delete file hunk for {path} must not include content"),
                ));
            }
            continue;
        }
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_patch",
            format!("invalid patch hunk header: {line}"),
        ));
    }
    Err(EndpointApplicationError::known_invalid_argument(
        "invalid_patch",
        "invalid patch format: missing End marker",
    ))
}

fn parse_update_chunks(
    lines: &[&str],
    index: &mut usize,
    repo_path: &str,
) -> ApplicationResult<Vec<ParsedUpdateChunk>> {
    let mut chunks = Vec::new();
    let mut current: Option<ParsedUpdateChunk> = None;

    while *index < lines.len() && !is_patch_operation_header(lines[*index]) {
        let line = lines[*index];
        if line == "@@" {
            finish_update_chunk(&mut chunks, current.take(), repo_path)?;
            current = Some(ParsedUpdateChunk::default());
        } else if let Some(anchor) = line.strip_prefix("@@ ") {
            if anchor.is_empty() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    format!("update anchor for {repo_path} is empty"),
                ));
            }
            finish_update_chunk(&mut chunks, current.take(), repo_path)?;
            current = Some(ParsedUpdateChunk {
                anchor: Some(anchor.to_owned()),
                ..ParsedUpdateChunk::default()
            });
        } else if line == "*** End of File" {
            let chunk = current.as_mut().ok_or_else(|| {
                EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    format!("End of File for {repo_path} requires an update chunk"),
                )
            })?;
            if !chunk.has_lines() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    format!("End of File for {repo_path} requires update lines"),
                ));
            }
            chunk.end_of_file = true;
            *index += 1;
            if *index < lines.len() && !is_patch_operation_header(lines[*index]) {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    format!("End of File must finish the update for {repo_path}"),
                ));
            }
            break;
        } else {
            let chunk = current.get_or_insert_with(ParsedUpdateChunk::default);
            if line.is_empty() {
                chunk.push_context(String::new());
            } else if let Some(context) = line.strip_prefix(' ') {
                chunk.push_context(context.to_owned());
            } else if let Some(removed) = line.strip_prefix('-') {
                chunk.old_lines.push(removed.to_owned());
            } else if let Some(added) = line.strip_prefix('+') {
                chunk.new_lines.push(UpdateLine::Added(added.to_owned()));
            } else {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_patch",
                    format!("invalid update line for {repo_path}: {line}"),
                ));
            }
        }
        *index += 1;
    }

    finish_update_chunk(&mut chunks, current, repo_path)?;
    if chunks.is_empty() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_patch",
            format!("update file hunk for {repo_path} is empty"),
        ));
    }
    Ok(chunks)
}

fn finish_update_chunk(
    chunks: &mut Vec<ParsedUpdateChunk>,
    chunk: Option<ParsedUpdateChunk>,
    repo_path: &str,
) -> ApplicationResult<()> {
    let Some(chunk) = chunk else {
        return Ok(());
    };
    if !chunk.has_lines() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_patch",
            format!("update chunk for {repo_path} is empty"),
        ));
    }
    chunks.push(chunk);
    Ok(())
}

fn is_patch_operation_header(line: &str) -> bool {
    line == "*** End Patch"
        || line.starts_with("*** Add File: ")
        || line.starts_with("*** Update File: ")
        || line.starts_with("*** Delete File: ")
}

fn patch_lines_to_text(lines: &[String]) -> String {
    if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.join("\n"))
    }
}

#[derive(Clone, Copy)]
struct SourceLine<'a> {
    text: &'a str,
    ending: &'a str,
}

impl SourceLine<'_> {
    fn append_to(&self, output: &mut String) {
        output.push_str(self.text);
        output.push_str(self.ending);
    }
}

fn source_lines(mut text: &str) -> Vec<SourceLine<'_>> {
    let mut lines = Vec::new();
    while let Some(index) = text.find(['\r', '\n']) {
        let (line, rest) = text.split_at(index);
        let (ending, remaining) = rest.split_at(if rest.starts_with("\r\n") { 2 } else { 1 });
        lines.push(SourceLine { text: line, ending });
        text = remaining;
    }
    if !text.is_empty() {
        // Updates terminate the final line using the file's first line ending.
        let ending = lines.first().map_or("\n", |line| line.ending);
        lines.push(SourceLine { text, ending });
    }
    lines
}

fn apply_update_chunks(
    old_content: &str,
    chunks: &[ParsedUpdateChunk],
    repo_path: &str,
) -> ApplicationResult<String> {
    let lines = source_lines(old_content);
    let ending = lines.first().map_or("\n", |line| line.ending);
    let mut output = String::with_capacity(old_content.len());
    let mut cursor = 0;
    for (chunk_index, chunk) in chunks.iter().enumerate() {
        let hunk_number = chunk_index + 1;
        let mut search_start = cursor;
        if let Some(anchor) = chunk.anchor.as_deref() {
            let anchor_pattern = [anchor.to_owned()];
            let Some(anchor_index) = find_patch_sequence(&lines, &anchor_pattern, cursor, false)
            else {
                let guidance = if regex::Regex::new(r"^-\d+(?:,\d+)? \+\d+(?:,\d+)? @@(?: .*)?$")
                    .expect("valid unified-diff header pattern")
                    .is_match(anchor)
                {
                    "; use `@@` or `@@ <exact source line>`; numbered unified-diff headers aren't supported"
                } else {
                    ""
                };
                return Err(EndpointApplicationError::known_conflict(
                    "patch_conflict",
                    format!(
                        "update hunk {hunk_number} anchor not found in {repo_path}; expected anchor:\n{}{guidance}",
                        bounded_expected_block(&anchor_pattern),
                    ),
                ));
            };
            search_start = anchor_index + 1;
        }
        if chunk.old_lines.is_empty() {
            return Err(EndpointApplicationError::known_conflict(
                "patch_conflict",
                format!("update hunk {hunk_number} for {repo_path} has no context to match"),
            ));
        }
        let start = find_patch_sequence(&lines, &chunk.old_lines, search_start, chunk.end_of_file);
        let Some(start) = start else {
            let message = if chunk.end_of_file {
                format!(
                    "update hunk {hunk_number} does not match the end of {repo_path}; expected:\n{}",
                    bounded_expected_block(&chunk.old_lines),
                )
            } else {
                format!(
                    "update hunk {hunk_number} context not found in {repo_path}; expected:\n{}",
                    bounded_expected_block(&chunk.old_lines),
                )
            };
            return Err(EndpointApplicationError::known_conflict(
                "patch_conflict",
                message,
            ));
        };
        for line in &lines[cursor..start] {
            line.append_to(&mut output);
        }
        for edit in &chunk.new_lines {
            let line = match edit {
                UpdateLine::Context(offset) => lines[start + offset],
                UpdateLine::Added(text) => SourceLine { text, ending },
            };
            line.append_to(&mut output);
        }
        cursor = start + chunk.old_lines.len();
    }
    for line in &lines[cursor..] {
        line.append_to(&mut output);
    }
    Ok(output)
}

fn find_patch_sequence(
    lines: &[SourceLine<'_>],
    pattern: &[String],
    start: usize,
    end_of_file: bool,
) -> Option<usize> {
    if pattern.is_empty() || pattern.len() > lines.len() {
        return None;
    }
    let final_start = lines.len() - pattern.len();
    if start > final_start {
        return None;
    }

    for matches in [
        patch_lines_match_exact as fn(&str, &str) -> bool,
        patch_lines_match_without_trailing_whitespace,
        patch_lines_match_without_surrounding_whitespace,
        patch_lines_match_normalized,
    ] {
        if end_of_file {
            if patch_sequence_matches(lines, pattern, final_start, matches) {
                return Some(final_start);
            }
            continue;
        }
        for candidate in start..=final_start {
            if patch_sequence_matches(lines, pattern, candidate, matches) {
                return Some(candidate);
            }
        }
    }
    None
}

fn patch_sequence_matches(
    lines: &[SourceLine<'_>],
    pattern: &[String],
    start: usize,
    matches: fn(&str, &str) -> bool,
) -> bool {
    pattern
        .iter()
        .enumerate()
        .all(|(offset, expected)| matches(lines[start + offset].text, expected))
}

fn patch_lines_match_exact(actual: &str, expected: &str) -> bool {
    actual == expected
}

fn patch_lines_match_without_trailing_whitespace(actual: &str, expected: &str) -> bool {
    actual.trim_end() == expected.trim_end()
}

fn patch_lines_match_without_surrounding_whitespace(actual: &str, expected: &str) -> bool {
    actual.trim() == expected.trim()
}

fn patch_lines_match_normalized(actual: &str, expected: &str) -> bool {
    normalize_patch_line(actual) == normalize_patch_line(expected)
}

fn normalize_patch_line(value: &str) -> String {
    value
        .trim()
        .chars()
        .map(|character| match character {
            '\u{2010}' | '\u{2011}' | '\u{2012}' | '\u{2013}' | '\u{2014}' | '\u{2015}'
            | '\u{2212}' => '-',
            '\u{2018}' | '\u{2019}' | '\u{201a}' | '\u{201b}' => '\'',
            '\u{201c}' | '\u{201d}' | '\u{201e}' | '\u{201f}' => '"',
            '\u{00a0}' | '\u{2002}' | '\u{2003}' | '\u{2004}' | '\u{2005}' | '\u{2006}'
            | '\u{2007}' | '\u{2008}' | '\u{2009}' | '\u{200a}' | '\u{202f}' | '\u{205f}'
            | '\u{3000}' => ' ',
            other => other,
        })
        .collect()
}

fn bounded_expected_block(lines: &[String]) -> String {
    let mut block = lines
        .iter()
        .take(MAX_PATCH_FAILURE_CONTEXT_LINES)
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    let omitted = lines.len() > MAX_PATCH_FAILURE_CONTEXT_LINES
        || block.len() > MAX_PATCH_FAILURE_CONTEXT_BYTES;
    if omitted {
        block = truncate_utf8(
            block,
            MAX_PATCH_FAILURE_CONTEXT_BYTES.saturating_sub("\n…".len()),
        );
        block.push_str("\n…");
    }
    block
}

fn patch_receipt(prepared: &[PreparedPatchOperation]) -> (Value, Value) {
    let mut files = Vec::with_capacity(prepared.len());
    let mut total_diff = String::new();
    let mut summaries = Vec::with_capacity(prepared.len());
    for operation in prepared {
        let moved =
            operation.journal.source_relative_path != operation.journal.target_relative_path;
        let operation_name = match operation.journal.kind {
            PatchOperationKind::Add => "add",
            PatchOperationKind::Update if moved => "move",
            PatchOperationKind::Update => "update",
            PatchOperationKind::Delete => "delete",
        };
        let diff = simple_unified_diff(
            &operation.journal.source_relative_path,
            &operation.journal.target_relative_path,
            &operation.old_content,
            &operation.new_content,
        );
        append_truncated(&mut total_diff, &diff, MAX_PATCH_DIFF_BYTES);
        let additions =
            operation
                .new_content
                .lines()
                .count()
                .saturating_sub(common_prefix_line_count(
                    &operation.old_content,
                    &operation.new_content,
                ));
        let deletions =
            operation
                .old_content
                .lines()
                .count()
                .saturating_sub(common_prefix_line_count(
                    &operation.old_content,
                    &operation.new_content,
                ));
        let mut item = json!({
            "repo_path": operation.journal.target_relative_path,
            "source_repo_path": operation.journal.source_relative_path,
            "operation": operation_name,
            "additions": additions,
            "deletions": deletions,
            "diff": truncate_utf8(diff, MAX_PATCH_DIFF_BYTES),
        });
        if let (Some(digest), Some(object)) = (&operation.journal.new_sha256, item.as_object_mut())
        {
            object.insert(
                "read_token".to_owned(),
                Value::String(format!("sha256:{digest}")),
            );
            object.insert("content_sha256".to_owned(), Value::String(digest.clone()));
            object.insert("size_bytes".to_owned(), json!(operation.new_content.len()));
            object.insert(
                "line_count".to_owned(),
                json!(operation.new_content.lines().count()),
            );
        }
        files.push(item);
        summaries.push(format!(
            "{operation_name} {}",
            operation.journal.target_relative_path
        ));
    }
    (
        Value::String(format!("Applied patch to files:\n{}", summaries.join("\n"))),
        json!({
            "operation": "apply_patch",
            "files": files,
            "diff": truncate_utf8(total_diff, MAX_PATCH_DIFF_BYTES),
        }),
    )
}

fn common_prefix_line_count(old_content: &str, new_content: &str) -> usize {
    old_content
        .lines()
        .zip(new_content.lines())
        .take_while(|(left, right)| left == right)
        .count()
}

fn simple_unified_diff(
    source_relative: &str,
    target_relative: &str,
    old_content: &str,
    new_content: &str,
) -> String {
    if old_content == new_content && source_relative == target_relative {
        return String::new();
    }
    let mut diff = format!("--- a/{source_relative}\n+++ b/{target_relative}\n@@\n");
    for line in old_content.lines() {
        append_truncated(&mut diff, &format!("-{line}\n"), MAX_PATCH_DIFF_BYTES);
    }
    for line in new_content.lines() {
        append_truncated(&mut diff, &format!("+{line}\n"), MAX_PATCH_DIFF_BYTES);
    }
    truncate_utf8(diff, MAX_PATCH_DIFF_BYTES)
}

fn append_truncated(target: &mut String, value: &str, limit: usize) {
    if target.len() >= limit {
        return;
    }
    let remaining = limit - target.len();
    if value.len() <= remaining {
        target.push_str(value);
        return;
    }
    let mut boundary = remaining;
    while boundary > 0 && !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    target.push_str(&value[..boundary]);
}

fn truncate_utf8(mut value: String, limit: usize) -> String {
    if value.len() <= limit {
        return value;
    }
    let mut boundary = limit;
    while boundary > 0 && !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    value.truncate(boundary);
    value
}

fn patch_journal_directory(git_dir: &Path, workspace_id: &str) -> PathBuf {
    git_dir.join(PATCH_JOURNAL_DIRECTORY).join(workspace_id)
}

fn patch_journal_path(
    git_dir: &Path,
    workspace_id: &str,
    command_id: &str,
) -> ApplicationResult<PathBuf> {
    if !is_canonical_uuid(workspace_id) || !is_canonical_uuid(command_id) {
        return Err(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            "patch transaction identities must be canonical UUIDs",
        ));
    }
    Ok(patch_journal_directory(git_dir, workspace_id).join(format!("{command_id}.json")))
}

fn patch_stage_path(root: &Path, command_id: &str, index: usize) -> PathBuf {
    root.join(format!(".athena-patch-{command_id}-{index}.tmp"))
}

fn write_patch_stage(path: &Path, content: &[u8], unix_mode: Option<u32>) -> ApplicationResult<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err(EndpointApplicationError::known_conflict(
                "patch_transaction_conflict",
                format!("unsafe patch staging path: {}", path.display()),
            ));
        }
        Ok(_) => fs::remove_file(path).map_err(file_error)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(file_error(error)),
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(file_error)?;
    file.write_all(content).map_err(file_error)?;
    #[cfg(unix)]
    if let Some(mode) = unix_mode {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(mode))
            .map_err(file_error)?;
    }
    file.sync_all().map_err(file_error)?;
    fsync_directory(path.parent().expect("stage path has parent"))?;
    Ok(())
}

fn cleanup_patch_stages(paths: &[PathBuf]) {
    for path in paths {
        if fs::symlink_metadata(path)
            .is_ok_and(|metadata| metadata.is_file() && !metadata.file_type().is_symlink())
        {
            let _ = fs::remove_file(path);
        }
    }
}

#[derive(Debug)]
enum PatchJournalWriteError {
    Unpublished(crate::endpoint_runtime::EndpointApplicationError),
    Published(crate::endpoint_runtime::EndpointApplicationError),
}

impl PatchJournalWriteError {
    fn into_application_error(self) -> crate::endpoint_runtime::EndpointApplicationError {
        match self {
            Self::Unpublished(error) | Self::Published(error) => error,
        }
    }
}

fn patch_outcome_ambiguous(
    error: crate::endpoint_runtime::EndpointApplicationError,
) -> crate::endpoint_runtime::EndpointApplicationError {
    EndpointApplicationError::outcome_unknown(
        FailureKind::Unavailable,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
        format!("repository patch outcome requires journal recovery: {error}"),
        true,
    )
}

fn write_patch_journal(path: &Path, journal: &PatchJournal) -> Result<(), PatchJournalWriteError> {
    let unpublished = PatchJournalWriteError::Unpublished;
    let mut bytes = serde_json::to_vec(journal).map_err(|error| {
        unpublished(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            format!("could not encode patch transaction: {error}"),
        ))
    })?;
    bytes.push(b'\n');
    if bytes.len() as u64 > MAX_PATCH_JOURNAL_BYTES {
        return Err(unpublished(
            EndpointApplicationError::known_resource_exhausted(
                "patch_transaction_too_large",
                format!("patch transaction journal exceeds {MAX_PATCH_JOURNAL_BYTES} bytes"),
            ),
        ));
    }
    let directory = path.parent().expect("journal path has parent");
    create_control_directory(directory).map_err(unpublished)?;
    let temporary = directory.join(format!(
        ".{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .expect("validated journal name")
    ));
    match fs::symlink_metadata(&temporary) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            return Err(unpublished(EndpointApplicationError::known_internal(
                "patch_transaction_invalid",
                "patch journal temporary path is unsafe",
            )));
        }
        Ok(_) => fs::remove_file(&temporary)
            .map_err(file_error)
            .map_err(unpublished)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(unpublished(file_error(error))),
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(file_error)
        .map_err(unpublished)?;
    file.write_all(&bytes)
        .map_err(file_error)
        .map_err(unpublished)?;
    file.sync_all().map_err(file_error).map_err(unpublished)?;
    fs::rename(&temporary, path)
        .map_err(file_error)
        .map_err(unpublished)?;
    fsync_directory(directory).map_err(PatchJournalWriteError::Published)?;
    Ok(())
}

fn create_control_directory(path: &Path) -> ApplicationResult<()> {
    fs::create_dir_all(path).map_err(file_error)?;
    let metadata = fs::symlink_metadata(path).map_err(file_error)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            "patch transaction control path is unsafe",
        ));
    }
    Ok(())
}

fn load_patch_journal(path: &Path) -> ApplicationResult<PatchJournal> {
    let metadata = fs::symlink_metadata(path).map_err(file_error)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_file()
        || metadata.len() > MAX_PATCH_JOURNAL_BYTES
    {
        return Err(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            "patch transaction journal is unsafe or oversized",
        ));
    }
    let bytes = fs::read(path).map_err(file_error)?;
    serde_json::from_slice(&bytes).map_err(|error| {
        EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            format!("could not decode patch transaction journal: {error}"),
        )
    })
}

fn validate_patch_journal(
    journal: &PatchJournal,
    workspace_id: &str,
    command_id: Option<&str>,
) -> ApplicationResult<()> {
    if journal.version != PATCH_JOURNAL_VERSION
        || journal.workspace_id != workspace_id
        || !is_canonical_uuid(&journal.workspace_id)
        || !is_canonical_uuid(&journal.command_id)
        || command_id.is_some_and(|expected| journal.command_id != expected)
        || journal.operations.is_empty()
        || journal.operations.len() > MAX_PATCH_FILES
    {
        return Err(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            "patch transaction identity or version is invalid",
        ));
    }
    let mut touched = BTreeSet::new();
    for (index, operation) in journal.operations.iter().enumerate() {
        if operation.index != index
            || !valid_repository_relative_path(&operation.source_relative_path)
            || !valid_repository_relative_path(&operation.target_relative_path)
            || operation
                .old_sha256
                .as_deref()
                .is_some_and(|digest| decode_hex(digest).is_none())
            || operation
                .new_sha256
                .as_deref()
                .is_some_and(|digest| decode_hex(digest).is_none())
        {
            return Err(EndpointApplicationError::known_internal(
                "patch_transaction_invalid",
                "patch transaction operation is invalid",
            ));
        }
        let shape_valid = match operation.kind {
            PatchOperationKind::Add => {
                operation.old_sha256.is_none()
                    && operation.new_sha256.is_some()
                    && operation.source_relative_path == operation.target_relative_path
            }
            PatchOperationKind::Update => {
                operation.old_sha256.is_some() && operation.new_sha256.is_some()
            }
            PatchOperationKind::Delete => {
                operation.old_sha256.is_some()
                    && operation.new_sha256.is_none()
                    && operation.source_relative_path == operation.target_relative_path
            }
        };
        if !shape_valid {
            return Err(EndpointApplicationError::known_internal(
                "patch_transaction_invalid",
                "patch transaction operation has an invalid state shape",
            ));
        }
        for path in BTreeSet::from([
            operation.source_relative_path.as_str(),
            operation.target_relative_path.as_str(),
        ]) {
            if !touched.insert(path) {
                return Err(EndpointApplicationError::known_internal(
                    "patch_transaction_invalid",
                    "patch transaction touches one path more than once",
                ));
            }
        }
    }
    Ok(())
}

fn complete_patch_journal(
    root: &Path,
    journal_path: &Path,
    journal: &mut PatchJournal,
) -> ApplicationResult<()> {
    complete_patch_journal_inner(root, journal_path, journal).map_err(patch_outcome_ambiguous)
}

fn complete_patch_journal_inner(
    root: &Path,
    journal_path: &Path,
    journal: &mut PatchJournal,
) -> ApplicationResult<()> {
    if journal.state == PatchJournalState::Applied {
        return Ok(());
    }
    for operation in &journal.operations {
        let source = resolve_workspace_path(root, &operation.source_relative_path, false)?;
        let target = resolve_workspace_path(root, &operation.target_relative_path, false)?;
        let stage = patch_stage_path(root, &journal.command_id, operation.index);
        match operation.kind {
            PatchOperationKind::Add => {
                publish_new_target(
                    root,
                    &target,
                    &stage,
                    operation.new_sha256.as_deref().expect("validated"),
                )?;
            }
            PatchOperationKind::Update if source == target => {
                let new_digest = operation.new_sha256.as_deref().expect("validated");
                match existing_regular_file_digest(&target)? {
                    Some(actual) if actual == new_digest => remove_stage_if_present(&stage)?,
                    Some(actual) if Some(actual.as_str()) == operation.old_sha256.as_deref() => {
                        require_stage_digest(&stage, new_digest)?;
                        fs::rename(&stage, &target).map_err(file_error)?;
                        fsync_directory(target.parent().expect("target has parent"))?;
                    }
                    _ => return Err(patch_transaction_conflict(&target)),
                }
            }
            PatchOperationKind::Update => {
                let old_digest = operation.old_sha256.as_deref().expect("validated");
                let new_digest = operation.new_sha256.as_deref().expect("validated");
                let source_digest = existing_regular_file_digest(&source)?;
                let target_digest = existing_regular_file_digest(&target)?;
                match (source_digest.as_deref(), target_digest.as_deref()) {
                    (Some(actual), None) if actual == old_digest => {
                        publish_new_target(root, &target, &stage, new_digest)?;
                    }
                    (Some(actual), Some(published))
                        if actual == old_digest && published == new_digest =>
                    {
                        remove_stage_if_present(&stage)?;
                    }
                    (None, Some(published)) if published == new_digest => {
                        remove_stage_if_present(&stage)?;
                    }
                    _ => return Err(patch_transaction_conflict(&source)),
                }
                match existing_regular_file_digest(&source)? {
                    Some(actual) if actual == old_digest => {
                        fs::remove_file(&source).map_err(file_error)?;
                        fsync_directory(source.parent().expect("source has parent"))?;
                    }
                    None => {}
                    _ => return Err(patch_transaction_conflict(&source)),
                }
            }
            PatchOperationKind::Delete => {
                let old_digest = operation.old_sha256.as_deref().expect("validated");
                match existing_regular_file_digest(&source)? {
                    Some(actual) if actual == old_digest => {
                        fs::remove_file(&source).map_err(file_error)?;
                        fsync_directory(source.parent().expect("source has parent"))?;
                    }
                    None => {}
                    _ => return Err(patch_transaction_conflict(&source)),
                }
            }
        }
    }
    journal.state = PatchJournalState::Applied;
    write_patch_journal(journal_path, journal)
        .map_err(PatchJournalWriteError::into_application_error)
}

fn publish_new_target(
    root: &Path,
    target: &Path,
    stage: &Path,
    expected_digest: &str,
) -> ApplicationResult<()> {
    match existing_regular_file_digest(target)? {
        Some(actual) if actual == expected_digest => {
            remove_stage_if_present(stage)?;
            return Ok(());
        }
        Some(_) => return Err(patch_transaction_conflict(target)),
        None => {}
    }
    ensure_safe_parent_directories(root, target)?;
    require_stage_digest(stage, expected_digest)?;
    match fs::hard_link(stage, target) {
        Ok(()) => {
            fs::remove_file(stage).map_err(file_error)?;
            fsync_directory(target.parent().expect("target has parent"))?;
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            if existing_regular_file_digest(target)?.as_deref() == Some(expected_digest) {
                remove_stage_if_present(stage)?;
                Ok(())
            } else {
                Err(patch_transaction_conflict(target))
            }
        }
        Err(error) => Err(file_error(error)),
    }
}

fn require_stage_digest(stage: &Path, expected_digest: &str) -> ApplicationResult<()> {
    match existing_regular_file_digest(stage)? {
        Some(actual) if actual == expected_digest => Ok(()),
        _ => Err(EndpointApplicationError::known_internal(
            "patch_transaction_invalid",
            "patch transaction staging content is missing or invalid",
        )),
    }
}

fn remove_stage_if_present(stage: &Path) -> ApplicationResult<()> {
    match fs::symlink_metadata(stage) {
        Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
            Err(EndpointApplicationError::known_internal(
                "patch_transaction_invalid",
                "patch transaction staging path is unsafe",
            ))
        }
        Ok(_) => {
            fs::remove_file(stage).map_err(file_error)?;
            fsync_directory(stage.parent().expect("stage has parent"))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(file_error(error)),
    }
}

fn existing_regular_file_digest(path: &Path) -> ApplicationResult<Option<String>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(file_error(error)),
    };
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(patch_transaction_conflict(path));
    }
    if metadata.len() > MAX_FILE_BYTES {
        return Err(EndpointApplicationError::known_conflict(
            "patch_transaction_conflict",
            format!("patch transaction file is oversized: {}", path.display()),
        ));
    }
    let bytes = fs::read(path).map_err(file_error)?;
    Ok(Some(sha256_hex(&bytes)))
}

fn ensure_safe_parent_directories(root: &Path, target: &Path) -> ApplicationResult<()> {
    let parent = target.parent().ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "patch target has no parent directory",
        )
    })?;
    let relative = parent.strip_prefix(root).map_err(|_| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "patch target escaped repository root",
        )
    })?;
    let mut current = root.to_path_buf();
    for component in relative.components() {
        let Component::Normal(part) = component else {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_path",
                "patch target parent is invalid",
            ));
        };
        current.push(part);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "symlink_path",
                    format!("patch target parent is unsafe: {}", current.display()),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(&current).map_err(file_error)?;
                fsync_directory(current.parent().expect("created directory has parent"))?;
            }
            Err(error) => return Err(file_error(error)),
        }
    }
    Ok(())
}

fn fsync_directory(path: &Path) -> ApplicationResult<()> {
    OpenOptions::new()
        .read(true)
        .open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(file_error)
}

fn valid_repository_relative_path(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && !value.contains('\0')
        && !Path::new(value).is_absolute()
        && Path::new(value)
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
        && !matches!(
            Path::new(value)
                .components()
                .next()
                .and_then(|component| match component {
                    Component::Normal(value) => value.to_str(),
                    _ => None,
                }),
            Some(".git" | ".athena")
        )
}

fn is_canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|parsed| parsed.hyphenated().to_string() == value)
}

fn sha256_hex(bytes: &[u8]) -> String {
    encode_hex(&Sha256::digest(bytes))
}

fn patch_transaction_conflict(path: &Path) -> crate::endpoint_runtime::EndpointApplicationError {
    EndpointApplicationError::known_conflict(
        "patch_transaction_conflict",
        format!(
            "repository changed while applying a committed patch transaction: {}",
            path.display()
        ),
    )
}

#[cfg(test)]
mod tests;
