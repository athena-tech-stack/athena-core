//! Locate a nested invocation without evaluating the wrapper. Unsupported
//! options and alternate command languages remain opaque to classification.

pub(super) enum WrappedCommand<'a> {
    NotWrapped,
    Invoke(&'a [String]),
    Opaque,
}

pub(super) fn wrapped_command<'a>(name: &str, arguments: &'a [String]) -> WrappedCommand<'a> {
    match name {
        "env" => env_command(arguments),
        "command" | "exec" => shell_command(name, arguments),
        _ => WrappedCommand::NotWrapped,
    }
}

fn env_command(arguments: &[String]) -> WrappedCommand<'_> {
    let mut index = 0;
    let mut options = true;
    while let Some(argument) = arguments.get(index) {
        let consumed = match argument.as_str() {
            "--" if options => {
                options = false;
                1
            }
            // Assignments remain valid after --; their values are not commands.
            value
                if value
                    .split_once('=')
                    .is_some_and(|(name, _)| !name.is_empty() && !name.starts_with('-')) =>
            {
                1
            }
            "-i" | "--ignore-environment" | "-0" | "--null" if options => 1,
            "-u" | "--unset" | "-C" | "--chdir" if options => {
                if arguments.get(index + 1).is_none() {
                    return WrappedCommand::Opaque;
                }
                2
            }
            value
                if options
                    && (value.starts_with("--unset=")
                        || value.starts_with("--chdir=")
                        || (value.len() > 2
                            && (value.starts_with("-u") || value.starts_with("-C")))) =>
            {
                1
            }
            value if options && value.starts_with('-') => {
                // In particular, env -S has its own argument-expansion language.
                return WrappedCommand::Opaque;
            }
            _ => return WrappedCommand::Invoke(&arguments[index..]),
        };
        index += consumed;
    }
    WrappedCommand::NotWrapped
}

fn shell_command<'a>(name: &str, arguments: &'a [String]) -> WrappedCommand<'a> {
    let mut index = 0;
    while let Some(argument) = arguments.get(index) {
        if argument == "--" {
            index += 1;
            break;
        }
        if !argument.starts_with('-') {
            break;
        }
        match name {
            "command" => {
                let flags = &argument[1..];
                if flags.is_empty() || !flags.chars().all(|flag| matches!(flag, 'p' | 'v' | 'V')) {
                    return WrappedCommand::Opaque;
                }
                if flags.contains(['v', 'V']) {
                    return WrappedCommand::NotWrapped;
                }
            }
            "exec" if argument == "-a" => {
                index += 1;
                if arguments.get(index).is_none() {
                    return WrappedCommand::Opaque;
                }
            }
            "exec" if argument.starts_with("-a") => {}
            "exec"
                if argument.len() > 1
                    && argument[1..].chars().all(|flag| matches!(flag, 'c' | 'l')) => {}
            _ => return WrappedCommand::Opaque,
        }
        index += 1;
    }
    if index == arguments.len() {
        WrappedCommand::NotWrapped
    } else {
        WrappedCommand::Invoke(&arguments[index..])
    }
}
