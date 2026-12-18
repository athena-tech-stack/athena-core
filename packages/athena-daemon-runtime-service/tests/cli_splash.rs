use std::process::Command;

#[test]
fn bare_cli_prints_the_splash_instead_of_command_help() {
    let output = Command::new(env!("CARGO_BIN_EXE_athena"))
        .env("NO_COLOR", "1")
        .env("COLUMNS", "80")
        .output()
        .expect("run bare athena CLI");
    let stdout = String::from_utf8(output.stdout).expect("splash is UTF-8");

    assert!(output.status.success());
    assert!(stdout.contains("Agentic R&D Orchestration"));
    assert!(stdout.contains("Quick Start:"));
    assert!(stdout.contains("athena sync"));
    assert!(!stdout.contains("Usage: athena"));
}

#[test]
fn explicit_help_still_prints_clap_help() {
    let output = Command::new(env!("CARGO_BIN_EXE_athena"))
        .arg("--help")
        .env("NO_COLOR", "1")
        .output()
        .expect("run athena --help");
    let stdout = String::from_utf8(output.stdout).expect("help is UTF-8");

    assert!(output.status.success());
    assert!(stdout.contains("Usage: athena [COMMAND]"));
    assert!(!stdout.contains("Quick Start:"));
}
