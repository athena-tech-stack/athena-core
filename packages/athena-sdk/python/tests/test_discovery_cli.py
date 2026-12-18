from __future__ import annotations

import subprocess
from pathlib import Path
from unittest.mock import patch

from click.testing import CliRunner

from athena.discovery._scanner import DiscoveryCandidateTimeoutError
from athena.discovery.cli import (
    INVALID_SCAN_PATH_EXIT_CODE,
    INVALID_WORKTREE_EXIT_CODE,
    SCANNER_TIMEOUT_EXIT_CODE,
    discover,
)


def test_blocks_reports_non_git_root_with_typed_exit(tmp_path: Path) -> None:
    result = CliRunner().invoke(
        discover,
        ["blocks", "--path", str(tmp_path), "--stdout"],
    )

    assert result.exit_code == INVALID_WORKTREE_EXIT_CODE
    assert "Workspace is not a Git worktree" in result.output


def test_blocks_reports_invalid_scan_path_with_typed_exit(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=tmp_path, check=True)

    result = CliRunner().invoke(
        discover,
        [
            "blocks",
            "--path",
            str(tmp_path),
            "--scan-paths",
            "../outside",
            "--stdout",
        ],
    )

    assert result.exit_code == INVALID_SCAN_PATH_EXIT_CODE
    assert "Scan path escapes workspace" in result.output


def test_blocks_reports_git_candidate_timeout_with_typed_exit(tmp_path: Path) -> None:
    with patch(
        "athena.discovery.cli.scan_workspace",
        side_effect=DiscoveryCandidateTimeoutError("Git enumeration timed out"),
    ):
        result = CliRunner().invoke(
            discover,
            ["blocks", "--path", str(tmp_path), "--stdout"],
        )

    assert result.exit_code == SCANNER_TIMEOUT_EXIT_CODE
    assert "Git enumeration timed out" in result.output


def test_standalone_scan_uses_defaults_when_exclusions_are_omitted(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=tmp_path, check=True)
    excluded = tmp_path / ".venv" / "bad.py"
    excluded.parent.mkdir()
    excluded.write_text("@block()\ndef broken(:\n")
    result = CliRunner().invoke(discover, ["blocks", "--path", str(tmp_path), "--stdout"])
    assert result.exit_code == 0, result.output
    assert "Found 0 blocks" in result.output
