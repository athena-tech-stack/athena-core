use std::io::{self, Write};

use super::terminal::{styled, TerminalPolicy, GOLD, GOLD_DARK, GOLD_LIGHT, MUTED, SUBTLE};
#[cfg(test)]
use super::terminal::{supports_color, terminal_width, BOLD, RESET};

#[derive(Clone, Copy)]
struct WordmarkLine {
    athena: &'static str,
    labs: &'static str,
}

const WIDE_WORDMARK: &[WordmarkLine] = &[
    WordmarkLine {
        athena: r"▄▀█ ▀█▀ █░█ █▀▀ █▄░█ ▄▀█",
        labs: r"  █░░ ▄▀█ █▄▄ █▀",
    },
    WordmarkLine {
        athena: r"█▀█ ░█░ █▀█ ██▄ █░▀█ █▀█",
        labs: r"  █▄▄ █▀█ █▄█ ▄█",
    },
];
const MINIMAL_WORDMARK: &[WordmarkLine] = &[WordmarkLine {
    athena: "◆ athena",
    labs: "labs",
}];

pub(super) fn print() -> io::Result<()> {
    let stdout = io::stdout();
    let policy = TerminalPolicy::detect();
    let output = render(env!("CARGO_PKG_VERSION"), policy.width, policy.color);
    stdout.lock().write_all(output.as_bytes())
}

pub(super) fn print_for_sync() -> io::Result<()> {
    let stdout = io::stdout();
    let policy = TerminalPolicy::detect();
    if !policy.interactive {
        return Ok(());
    }
    let output = render_brand(env!("CARGO_PKG_VERSION"), policy.width, policy.color);
    stdout.lock().write_all(output.as_bytes())
}

fn render_brand(version: &str, terminal_width: usize, color: bool) -> String {
    let wordmark = if terminal_width >= 48 {
        WIDE_WORDMARK
    } else {
        MINIMAL_WORDMARK
    };
    let box_width = terminal_width.saturating_sub(4).clamp(12, 64);
    let mut output = String::new();

    output.push('\n');
    push_indent(&mut output);
    push_styled(
        &mut output,
        &format!("╭{}╮", "─".repeat(box_width)),
        GOLD_DARK,
        false,
        color,
    );
    output.push('\n');

    for line in wordmark {
        push_wordmark_line(&mut output, *line, box_width, color);
    }

    push_box_line(&mut output, &" ".repeat(box_width), MUTED, false, color);
    let long_info = format!("Agentic R&D Orchestration  •  v{version}");
    let short_info = format!("athena  •  v{version}");
    let info = if character_width(&long_info) <= box_width {
        long_info
    } else {
        short_info
    };
    push_box_line(
        &mut output,
        &centered(&info, box_width),
        MUTED,
        false,
        color,
    );

    push_indent(&mut output);
    push_styled(
        &mut output,
        &format!("╰{}╯", "─".repeat(box_width)),
        GOLD_DARK,
        false,
        color,
    );
    output.push_str("\n\n");

    output
}

fn render(version: &str, terminal_width: usize, color: bool) -> String {
    let mut output = render_brand(version, terminal_width, color);

    push_indent(&mut output);
    push_styled(&mut output, "Quick Start:", GOLD, true, color);
    output.push_str("\n\n");
    push_command(
        &mut output,
        "athena login",
        "Authenticate with the server",
        color,
    );
    push_command(&mut output, "athena sync", "Connect your workspace", color);
    push_command(
        &mut output,
        "athena status",
        "Check connection status",
        color,
    );
    output.push('\n');
    push_indent(&mut output);
    push_styled(&mut output, "Documentation:", SUBTLE, false, color);
    output.push_str(" https://buildathena.dev/docs\n\n");
    output
}

fn push_box_line(output: &mut String, content: &str, tone: &str, bold: bool, color: bool) {
    push_indent(output);
    push_styled(output, "│", GOLD_DARK, false, color);
    push_styled(output, content, tone, bold, color);
    push_styled(output, "│", GOLD_DARK, false, color);
    output.push('\n');
}

fn push_wordmark_line(output: &mut String, line: WordmarkLine, width: usize, color: bool) {
    let content_width = character_width(line.athena) + character_width(line.labs);
    let left = width.saturating_sub(content_width) / 2;
    let right = width.saturating_sub(content_width + left);

    push_indent(output);
    push_styled(output, "│", GOLD_DARK, false, color);
    output.push_str(&" ".repeat(left));
    push_styled(output, line.athena, GOLD, true, color);
    push_styled(output, line.labs, GOLD_LIGHT, true, color);
    output.push_str(&" ".repeat(right));
    push_styled(output, "│", GOLD_DARK, false, color);
    output.push('\n');
}

fn push_command(output: &mut String, command: &str, description: &str, color: bool) {
    output.push_str("    ");
    push_styled(output, command, GOLD_LIGHT, false, color);
    output.push_str("  ");
    push_styled(output, description, MUTED, false, color);
    output.push('\n');
}

fn push_indent(output: &mut String) {
    output.push_str("  ");
}

fn push_styled(output: &mut String, text: &str, tone: &str, bold: bool, color: bool) {
    output.push_str(&styled(text, tone, bold, color));
}

fn centered(text: &str, width: usize) -> String {
    let fitted = text.chars().take(width).collect::<String>();
    let fitted_width = character_width(&fitted);
    let left = width.saturating_sub(fitted_width) / 2;
    let right = width.saturating_sub(fitted_width + left);
    format!("{}{}{}", " ".repeat(left), fitted, " ".repeat(right))
}

fn character_width(text: &str) -> usize {
    text.chars().count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_splash_restores_athenalabs_branding_and_quick_start() {
        let output = render("0.4.3", 80, false);

        assert!(output.contains("▄▀█ ▀█▀ █░█ █▀▀ █▄░█ ▄▀█  █░░ ▄▀█ █▄▄ █▀"));
        assert!(output.contains("Agentic R&D Orchestration  •  v0.4.3"));
        assert!(output.contains("athena login"));
        assert!(output.contains("athena sync"));
        assert!(output.contains("athena status"));
        assert!(output.contains("https://buildathena.dev/docs"));
        assert!(!output.contains("\x1b["));
    }

    #[test]
    fn sync_splash_reuses_the_brand_without_quick_start_guidance() {
        let brand = render_brand("0.4.3", 80, false);
        let full = render("0.4.3", 80, false);

        assert!(full.starts_with(&brand));
        assert!(brand.contains("Agentic R&D Orchestration  •  v0.4.3"));
        assert!(!brand.contains("Quick Start:"));
        assert!(!brand.contains("https://buildathena.dev/docs"));
    }

    #[test]
    fn splash_adapts_to_minimal_terminals() {
        let wide = render("0.4.3", 50, false);
        let minimal = render("0.4.3", 30, false);

        assert!(wide.contains("▄▀█ ▀█▀"));
        assert!(wide.contains("█░░ ▄▀█ █▄▄ █▀"));
        assert!(minimal.contains("◆ athenalabs"));
        assert!(!minimal.contains("▄▀█ ▀█▀"));
    }

    #[test]
    fn color_policy_matches_the_cli_contract() {
        assert!(!supports_color(true, true, Some("xterm"), true));
        assert!(supports_color(false, true, Some("dumb"), false));
        assert!(!supports_color(false, false, Some("dumb"), true));
        assert!(!supports_color(false, false, Some("xterm"), false));
        assert!(supports_color(false, false, Some("xterm"), true));
    }

    #[test]
    fn forced_color_wraps_styled_segments_in_ansi_codes() {
        let output = render("0.4.3", 80, true);

        assert!(output.contains(GOLD));
        assert!(output.contains(&format!("{GOLD_LIGHT}{BOLD}  █░░ ▄▀█ █▄▄ █▀")));
        assert!(output.contains(BOLD));
        assert!(output.contains(RESET));
    }

    #[test]
    fn invalid_terminal_width_uses_the_wide_default() {
        assert_eq!(terminal_width(None), 80);
        assert_eq!(terminal_width(Some("not-a-number")), 80);
        assert_eq!(terminal_width(Some("0")), 80);
        assert_eq!(terminal_width(Some("50")), 50);
    }
}
