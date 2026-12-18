//! Input-sensitive effects of repository commands. Shell syntax, executable
//! identity, and command-specific languages must all permit a read before it
//! can enter the read-only frontier. Unknown programs retain the existing
//! mutating baseline; opaque shell/program evaluation requires confirmation
//! even in edits mode.

use super::{CommandPolicy, ToolConcurrency, ToolInvocationMeta, ToolMutationTier};
use serde_json::Value;

mod sed;
mod shell;
mod wrappers;

const MAX_WRAPPER_DEPTH: usize = 8;

pub(super) fn project_repo_command(
    meta: &mut ToolInvocationMeta,
    command: Option<&Value>,
    policy: &CommandPolicy,
) -> Result<(), String> {
    let command = command
        .and_then(Value::as_str)
        .ok_or_else(|| "$.cmd must be string".to_string())?;
    let parsed =
        shell::parse(command).ok_or_else(|| "$.cmd contains invalid shell quoting".to_string())?;
    let mut tier = parsed.effect;
    if parsed.commands.is_empty() {
        tier = merge(tier, ToolMutationTier::Mutating);
    }
    let mut patterns = Vec::new();
    for mut argv in parsed.commands {
        tier = merge(tier, classify(&argv, policy, 0)?);
        if let Some(name) = known_executable(&argv[0]) {
            argv[0] = name.to_owned();
        }
        match argv.as_slice() {
            [command, subcommand, ..] if command == "git" => {
                patterns.push(format!("{command} {subcommand}"));
            }
            [command, ..] => patterns.push(command.clone()),
            [] => {}
        }
    }
    meta.mutation_tier = tier;
    meta.concurrency = if tier == ToolMutationTier::ReadOnly {
        ToolConcurrency::ParallelSafe
    } else {
        ToolConcurrency::Serial
    };
    meta.command_patterns = patterns;
    Ok(())
}

/// Only bare command names and conventional system locations participate in
/// the catalog vocabulary. A worktree's ./cat is an arbitrary program.
fn known_executable(command: &str) -> Option<&str> {
    let name = command
        .strip_prefix("/usr/bin/")
        .or_else(|| command.strip_prefix("/bin/"))
        .unwrap_or(command);
    (!name.is_empty() && !name.contains('/')).then_some(name)
}

fn owned_attachment_git_operation(argv: &[String]) -> Option<(&str, &str)> {
    if argv.first()?.rsplit('/').next()? != "git" {
        return None;
    }
    let mut arguments = argv.iter().skip(1);
    let subcommand = loop {
        let argument = arguments.next()?.as_str();
        match argument {
            "-h" | "--help" | "--version" | "--exec-path" | "--html-path" | "--man-path"
            | "--info-path" => return None,
            "-C" | "-c" | "--git-dir" | "--work-tree" | "--namespace" | "--config-env" => {
                arguments.next()?;
            }
            option if option.starts_with('-') => {}
            _ => break argument,
        }
    };
    let action = match subcommand {
        "commit" => "commit",
        "push" => "publish",
        "pull" | "merge" | "rebase" => "reconcile",
        _ => return None,
    };
    Some((subcommand, action))
}

fn classify(
    argv: &[String],
    policy: &CommandPolicy,
    wrapper_depth: usize,
) -> Result<ToolMutationTier, String> {
    if wrapper_depth > MAX_WRAPPER_DEPTH {
        return Ok(ToolMutationTier::Destructive);
    }
    // Apply ownership at every recognized invocation, including wrapped Git.
    if let Some((subcommand, action)) = owned_attachment_git_operation(argv) {
        return Err(format!(
            "`git {subcommand}` is owned by `athena_attachment_git`; use `athena_attachment_git(action=\"{action}\")`."
        ));
    }
    let Some(command) = argv.first() else {
        return Ok(ToolMutationTier::Mutating);
    };
    let basename = command.rsplit('/').next().unwrap_or(command);
    if matches!(basename, "eval" | "source" | "." | "sudo" | "trap")
        || (matches!(basename, "sh" | "bash" | "dash" | "zsh" | "ksh" | "fish")
            && argv[1..].iter().any(|argument| {
                argument == "--command"
                    || (argument.starts_with('-')
                        && !argument.starts_with("--")
                        && argument[1..].contains('c'))
            }))
        || shell::is_control_word(command)
    {
        return Ok(ToolMutationTier::Destructive);
    }
    let Some(name) = known_executable(command) else {
        return Ok(ToolMutationTier::Mutating);
    };
    let matches = |prefix: &Vec<String>| {
        prefix.first().is_some_and(|first| first == name)
            && argv.len() >= prefix.len()
            && argv[1..].iter().zip(&prefix[1..]).all(|(a, b)| a == b)
    };
    let baseline = if policy.destructive_prefixes.iter().any(matches) {
        ToolMutationTier::Destructive
    } else if policy.read_only_prefixes.iter().any(matches) {
        ToolMutationTier::ReadOnly
    } else {
        ToolMutationTier::Mutating
    };
    let arguments = &argv[1..];
    let effect = match name {
        "sed" => sed::classify(arguments),
        "rg" => rg_effect(arguments),
        "find" => find_effect(arguments),
        "git" => git_effect(arguments),
        _ => ToolMutationTier::ReadOnly,
    };
    let nested_effect = match wrappers::wrapped_command(name, arguments) {
        wrappers::WrappedCommand::NotWrapped => ToolMutationTier::ReadOnly,
        wrappers::WrappedCommand::Opaque => ToolMutationTier::Destructive,
        wrappers::WrappedCommand::Invoke(inner) => classify(inner, policy, wrapper_depth + 1)?,
    };
    // Inner commands can only add restrictions. A read inside env/command/exec
    // does not grant those wrappers a read-only classification of their own.
    Ok(merge(baseline, merge(effect, nested_effect)))
}

pub(super) const fn merge(left: ToolMutationTier, right: ToolMutationTier) -> ToolMutationTier {
    match (left, right) {
        (ToolMutationTier::Destructive, _) | (_, ToolMutationTier::Destructive) => {
            ToolMutationTier::Destructive
        }
        (ToolMutationTier::Mutating, _) | (_, ToolMutationTier::Mutating) => {
            ToolMutationTier::Mutating
        }
        (ToolMutationTier::ReadOnly, ToolMutationTier::ReadOnly) => ToolMutationTier::ReadOnly,
    }
}

fn rg_effect(arguments: &[String]) -> ToolMutationTier {
    let mut args = arguments.iter();
    while let Some(argument) = args.next() {
        if argument == "--" {
            break;
        }
        let option = argument.split('=').next().unwrap_or(argument);
        if matches!(option, "--pre" | "--hostname-bin") {
            return ToolMutationTier::Destructive;
        }
        if argument.starts_with('-') && !argument.starts_with("--") {
            // A value-taking short option ends its cluster. For example,
            // -ne --pre searches for the literal pattern --pre.
            for (index, flag) in argument[1..].char_indices() {
                if matches!(
                    flag,
                    'e' | 'f' | 'g' | 't' | 'T' | 'r' | 'E' | 'A' | 'B' | 'C' | 'j' | 'm' | 'M'
                ) {
                    if index + 2 == argument.len() {
                        args.next();
                    }
                    break;
                }
            }
            continue;
        }
        // These options consume a value, which is data even if it resembles a
        // program-execution flag. Attached/equals values need no extra skip.
        if matches!(
            argument.as_str(),
            "--regexp"
                | "--file"
                | "--glob"
                | "--iglob"
                | "--type"
                | "--type-not"
                | "--type-add"
                | "--type-clear"
                | "--replace"
                | "--pre-glob"
                | "--ignore-file"
                | "--color"
                | "--colors"
                | "--encoding"
                | "--engine"
                | "--hyperlink-format"
                | "--field-context-separator"
                | "--field-match-separator"
                | "--context-separator"
        ) {
            args.next();
        }
    }
    ToolMutationTier::ReadOnly
}

fn find_effect(arguments: &[String]) -> ToolMutationTier {
    let mut effect = ToolMutationTier::ReadOnly;
    for argument in arguments {
        effect = merge(
            effect,
            match argument.as_str() {
                "-delete" | "-exec" | "-execdir" | "-ok" | "-okdir" => {
                    ToolMutationTier::Destructive
                }
                "-fprint" | "-fprint0" | "-fprintf" | "-fls" => ToolMutationTier::Mutating,
                _ => ToolMutationTier::ReadOnly,
            },
        );
    }
    effect
}

fn git_effect(arguments: &[String]) -> ToolMutationTier {
    let mut effect = ToolMutationTier::ReadOnly;
    for argument in arguments {
        if argument == "--" {
            break;
        }
        let option = argument.split('=').next().unwrap_or(argument);
        // Git accepts unambiguous long-option abbreviations. They must retain
        // the effect of the option they abbreviate.
        effect = merge(
            effect,
            match option {
                option
                    if option.starts_with("--")
                        && ("--ext-diff".starts_with(option)
                            || "--textconv".starts_with(option)) =>
                {
                    ToolMutationTier::Destructive
                }
                option
                    if (option.starts_with("--") && "--output".starts_with(option))
                        || option.starts_with("-o") =>
                {
                    ToolMutationTier::Mutating
                }
                _ => ToolMutationTier::ReadOnly,
            },
        );
    }
    effect
}

#[cfg(test)]
mod tests;
