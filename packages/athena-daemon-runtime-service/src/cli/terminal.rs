use std::{
    env,
    io::{self, IsTerminal},
};

use dialoguer::{Input, Select};
use uuid::Uuid;

use crate::control_client::LabSummary;

use super::CliError;

pub(super) const RESET: &str = "\x1b[0m";
pub(super) const BOLD: &str = "\x1b[1m";
pub(super) const GOLD: &str = "\x1b[38;2;212;175;55m";
pub(super) const GOLD_LIGHT: &str = "\x1b[38;2;245;215;110m";
pub(super) const GOLD_DARK: &str = "\x1b[38;2;184;134;11m";
pub(super) const WHITE: &str = "\x1b[38;2;250;250;249m";
pub(super) const MUTED: &str = "\x1b[38;2;161;161;161m";
pub(super) const SUBTLE: &str = "\x1b[38;2;107;107;107m";
const SUCCESS: &str = "\x1b[38;2;34;197;94m";
const ERROR: &str = "\x1b[38;2;239;68;68m";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BannerStyle {
    Success,
    Error,
    Info,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LabPromptChoice {
    Existing(Uuid),
    Create,
}

pub(super) trait LabPrompter {
    fn is_interactive(&self) -> bool;
    fn choose_lab(&self, labs: &[LabSummary]) -> Result<LabPromptChoice, CliError>;
    fn prompt_new_lab_name(&self, default_name: &str) -> Result<String, CliError>;
}

#[derive(Debug, Clone, Copy)]
pub(super) struct TerminalPolicy {
    pub(super) interactive: bool,
    pub(super) color: bool,
    pub(super) width: usize,
}

impl TerminalPolicy {
    pub(super) fn detect() -> Self {
        let stdout_is_terminal = io::stdout().is_terminal();
        Self {
            interactive: io::stdin().is_terminal() && stdout_is_terminal,
            color: supports_color(
                enabled_environment_flag("NO_COLOR"),
                enabled_environment_flag("FORCE_COLOR"),
                env::var("TERM").ok().as_deref(),
                stdout_is_terminal,
            ),
            width: terminal_width(env::var("COLUMNS").ok().as_deref()),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct TerminalUi {
    policy: TerminalPolicy,
}

impl TerminalUi {
    pub(super) fn detect() -> Self {
        Self {
            policy: TerminalPolicy::detect(),
        }
    }

    pub(super) fn welcome(&self, email: Option<&str>, workspace: &str) {
        if !self.policy.interactive {
            return;
        }
        let greeting = match email.map(str::trim).filter(|value| !value.is_empty()) {
            Some(email) => format!(
                "Welcome back, {}!",
                styled(email, GOLD_LIGHT, true, self.policy.color)
            ),
            None => format!(
                "Welcome to {}!",
                styled("Athena", GOLD_LIGHT, true, self.policy.color)
            ),
        };
        println!(
            "  {} {greeting}",
            styled("◆", GOLD, false, self.policy.color)
        );
        println!(
            "    {} {workspace}",
            styled("Workspace:", MUTED, false, self.policy.color)
        );
        println!();
    }

    pub(super) fn banner(&self, text: impl AsRef<str>, style: BannerStyle) {
        let text = text.as_ref();
        if !self.policy.interactive {
            println!("{text}");
            return;
        }
        let (icon, tone) = match style {
            BannerStyle::Success => ("✓", SUCCESS),
            BannerStyle::Error => ("✗", ERROR),
            BannerStyle::Info => ("◆", GOLD),
        };
        println!(
            "  {} {}",
            styled(icon, tone, false, self.policy.color),
            styled(text, tone, false, self.policy.color)
        );
    }

    pub(super) fn binding_banner(&self, text: impl AsRef<str>) {
        if self.policy.interactive {
            self.banner(text, BannerStyle::Success);
        }
    }

    pub(super) fn running(&self) {
        if !self.policy.interactive {
            println!("Daemon running • Press Ctrl+C to stop");
            return;
        }
        println!();
        println!(
            "  {} {} Press {} to stop",
            styled("Daemon running", SUCCESS, true, self.policy.color),
            styled("•", MUTED, false, self.policy.color),
            styled("Ctrl+C", GOLD_LIGHT, false, self.policy.color),
        );
        println!();
    }

    pub(super) fn selection_summary(&self, lab_name: &str, lab_slug: &str, pool_name: &str) {
        let pool_ref = format!("personal/{pool_name}");
        let rerun = format!(
            "athena sync --lab {} --pool {}",
            shell_quote(lab_slug),
            shell_quote(pool_name)
        );
        if !self.policy.interactive {
            println!("Lab: {lab_name} ({lab_slug})");
            println!("Pool: {pool_ref}");
            println!("Rerun: {rerun}");
            return;
        }
        println!();
        println!(
            "  {} {} ({})",
            styled("Lab:", MUTED, false, self.policy.color),
            styled(lab_name, WHITE, true, self.policy.color),
            styled(lab_slug, SUBTLE, false, self.policy.color),
        );
        println!(
            "  {} {}",
            styled("Pool:", MUTED, false, self.policy.color),
            styled(&pool_ref, WHITE, false, self.policy.color),
        );
        println!(
            "  {} {}",
            styled("Rerun:", MUTED, false, self.policy.color),
            styled(&rerun, GOLD_LIGHT, false, self.policy.color),
        );
    }

    pub(super) fn shutting_down(&self) {
        if self.policy.interactive {
            println!();
            self.banner("Shutting down…", BannerStyle::Info);
        }
    }

    pub(super) fn stopped(&self) {
        if self.policy.interactive {
            self.banner("Daemon stopped", BannerStyle::Info);
            println!();
        }
    }
}

impl LabPrompter for TerminalUi {
    fn is_interactive(&self) -> bool {
        self.policy.interactive
    }

    fn choose_lab(&self, labs: &[LabSummary]) -> Result<LabPromptChoice, CliError> {
        let mut labels = labs.iter().map(lab_choice_label).collect::<Vec<_>>();
        labels.push("Create new lab".to_owned());
        let selected = Select::new()
            .with_prompt("Choose a lab for this sync")
            .items(&labels)
            .default(0)
            .interact_opt()
            .map_err(prompt_error)?
            .ok_or(CliError::Cancelled)?;
        if selected == labs.len() {
            return Ok(LabPromptChoice::Create);
        }
        let lab = labs.get(selected).ok_or_else(|| {
            CliError::Invalid("terminal selected an unknown lab choice".to_owned())
        })?;
        Ok(LabPromptChoice::Existing(lab.id))
    }

    fn prompt_new_lab_name(&self, default_name: &str) -> Result<String, CliError> {
        loop {
            let name = Input::<String>::new()
                .with_prompt("New lab name")
                .default(default_name.to_owned())
                .interact_text()
                .map_err(prompt_error)?;
            let name = name.trim();
            if !name.is_empty() {
                return Ok(name.to_owned());
            }
            self.banner("Name cannot be empty.", BannerStyle::Error);
        }
    }
}

pub(super) fn supports_color(
    no_color: bool,
    force_color: bool,
    term: Option<&str>,
    is_terminal: bool,
) -> bool {
    if no_color {
        return false;
    }
    if force_color {
        return true;
    }
    is_terminal && term != Some("dumb")
}

pub(super) fn terminal_width(columns: Option<&str>) -> usize {
    columns
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|width| *width > 0)
        .unwrap_or(80)
}

pub(super) fn styled(text: &str, tone: &str, bold: bool, color: bool) -> String {
    if !color {
        return text.to_owned();
    }
    format!("{tone}{}{text}{RESET}", if bold { BOLD } else { "" })
}

fn enabled_environment_flag(name: &str) -> bool {
    env::var_os(name).is_some_and(|value| !value.is_empty())
}

fn prompt_error(error: dialoguer::Error) -> CliError {
    match error {
        dialoguer::Error::IO(error) if error.kind() == io::ErrorKind::Interrupted => {
            CliError::Cancelled
        }
        error => CliError::Invalid(format!("terminal prompt failed: {error}")),
    }
}

fn lab_choice_label(lab: &LabSummary) -> String {
    let status = if lab.daemon_status == "connected" {
        "online"
    } else {
        "offline"
    };
    format!("{} ({}, {status})", lab.name, lab.slug)
}

fn shell_quote(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_@%+=:,./-".contains(&byte))
    {
        return value.to_owned();
    }
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn color_policy_and_width_match_the_shared_cli_contract() {
        assert!(!supports_color(true, true, Some("xterm"), true));
        assert!(supports_color(false, true, Some("dumb"), false));
        assert!(!supports_color(false, false, Some("dumb"), true));
        assert!(supports_color(false, false, Some("xterm"), true));
        assert_eq!(terminal_width(None), 80);
        assert_eq!(terminal_width(Some("0")), 80);
        assert_eq!(terminal_width(Some("52")), 52);
    }

    #[test]
    fn lab_choices_project_live_daemon_status_without_owning_it() {
        let connected = LabSummary {
            id: Uuid::new_v4(),
            name: "Research".to_owned(),
            slug: "research".to_owned(),
            daemon_status: "connected".to_owned(),
        };
        let disconnected = LabSummary {
            id: Uuid::new_v4(),
            name: "Archive".to_owned(),
            slug: "archive".to_owned(),
            daemon_status: "disconnected".to_owned(),
        };

        assert_eq!(lab_choice_label(&connected), "Research (research, online)");
        assert_eq!(
            lab_choice_label(&disconnected),
            "Archive (archive, offline)"
        );
    }

    #[test]
    fn interrupted_terminal_prompts_cancel_sync() {
        let error = dialoguer::Error::IO(io::Error::from(io::ErrorKind::Interrupted));
        assert!(matches!(prompt_error(error), CliError::Cancelled));
    }

    #[test]
    fn rerun_arguments_are_safe_to_paste_into_a_shell() {
        assert_eq!(shell_quote("research-lab"), "research-lab");
        assert_eq!(shell_quote("pool one"), "'pool one'");
        assert_eq!(shell_quote("richard's"), "'richard'\\''s'");
    }
}
