//! sed is a program interpreter, even with -n. Automatic reads are limited to
//! explicit inline inspection programs. File-sourced and unrecognized programs
//! may write files or execute commands, so they retain the confirmation floor.

use std::sync::OnceLock;

use regex::Regex;

use super::{merge, ToolMutationTier};

pub(super) fn classify(arguments: &[String]) -> ToolMutationTier {
    let mut programs = Vec::new();
    let mut effect = ToolMutationTier::ReadOnly;
    let mut options = true;
    let mut args = arguments.iter();
    while let Some(argument) = args.next() {
        if options && argument == "--" {
            options = false;
            continue;
        }
        if options && argument.starts_with("--") {
            let (option, value) = argument
                .split_once('=')
                .map_or((argument.as_str(), None), |(k, v)| (k, Some(v)));
            match option {
                "--quiet" | "--silent" | "--regexp-extended" | "--posix" | "--sandbox"
                | "--unbuffered" | "--null-data" => {}
                "--in-place" => effect = merge(effect, ToolMutationTier::Mutating),
                "--expression" => {
                    let Some(program) = value.or_else(|| args.next().map(String::as_str)) else {
                        return ToolMutationTier::Destructive;
                    };
                    programs.push(program);
                }
                _ => return ToolMutationTier::Destructive,
            }
        } else if options && argument.starts_with('-') && argument != "-" {
            for (index, flag) in argument[1..].char_indices() {
                match flag {
                    'n' | 'E' | 'r' | 'u' | 'z' => {}
                    'i' | 'e' => {
                        let rest = &argument[index + 2..];
                        if flag == 'i' {
                            // Bare -i has different operand rules in GNU and
                            // BSD sed. Do not guess which following word is a
                            // backup suffix versus an executable program.
                            if rest.is_empty() {
                                return ToolMutationTier::Destructive;
                            }
                            effect = merge(effect, ToolMutationTier::Mutating);
                        } else {
                            let Some(program) = (!rest.is_empty())
                                .then_some(rest)
                                .or_else(|| args.next().map(String::as_str))
                            else {
                                return ToolMutationTier::Destructive;
                            };
                            programs.push(program);
                        }
                        break;
                    }
                    _ => return ToolMutationTier::Destructive,
                }
            }
        } else if programs.is_empty() {
            programs.push(argument.as_str());
        }
    }
    if programs.is_empty()
        || programs
            .iter()
            .any(|program| !is_inspection_program(program))
    {
        return ToolMutationTier::Destructive;
    }
    effect
}

fn is_inspection_program(program: &str) -> bool {
    static INSPECTION: OnceLock<Regex> = OnceLock::new();
    // Deliberately bounded grammar: numeric/end-of-file addresses, optional
    // ranges/negation, and commands with no program or filename operands.
    let expression = INSPECTION.get_or_init(|| {
        Regex::new(r"\A\s*(?:(?:[0-9]+|\$)(?:\s*,\s*(?:[0-9]+|\$))?\s*)?!?\s*[pPdD=lqQ]\s*\z")
            .expect("constant sed inspection grammar")
    });
    program
        .split([';', '\n'])
        .all(|command| command.trim().is_empty() || expression.is_match(command))
}
