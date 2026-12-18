"""Tests for workspace scanner and discovery functionality."""

import subprocess
import tarfile
import tempfile
from pathlib import Path
from unittest.mock import patch

import pytest

from athena.discovery._scanner import (
    GIT_ENUMERATION_TIMEOUT_SECONDS,
    DiscoveryCandidateTimeoutError,
    WorkspaceScanner,
    _load_module_from_path,
    _quick_detect_decorators,
    discovery_candidate_files,
)


def _init_git(path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=path, check=True)


class TestDecoratorDetector:
    """Tests for the AST-based decorator detector."""

    def test_detects_block_decorator(self) -> None:
        """Test detection of @block decorator."""
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("""
from athena import block

@block(name="TestBlock")
def my_block(ctx):
    pass
""")
            f.flush()

            decorators, errors = _quick_detect_decorators(Path(f.name))
            assert ("my_block", "block") in decorators
            assert errors == []

    def test_detects_multiple_decorators(self) -> None:
        """Test detection of multiple decorated functions."""
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("""
from athena import block

@block(name="BlockA")
def block_a(ctx):
    pass

@block(name="BlockB")
def block_b(ctx):
    pass
""")
            f.flush()

            decorators, errors = _quick_detect_decorators(Path(f.name))
            assert ("block_a", "block") in decorators
            assert ("block_b", "block") in decorators
            assert errors == []

    def test_handles_syntax_errors(self) -> None:
        """Test that syntax errors are captured."""
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("def broken( <<<syntax error>>>")
            f.flush()

            decorators, errors = _quick_detect_decorators(Path(f.name))
            assert decorators == []
            assert len(errors) == 1
            assert "error" in errors[0]


class TestWorkspaceScanner:
    """Tests for the workspace scanner."""

    def test_scan_empty_workspace(self) -> None:
        """Test scanning an empty workspace."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            assert registry.blocks == []
            assert registry.registry_revision == 2
            assert "workspace" not in registry.DESCRIPTOR.fields_by_name

    def test_git_candidate_commands_have_a_typed_bound(self, tmp_path: Path) -> None:
        timeout = subprocess.TimeoutExpired(cmd=["git"], timeout=GIT_ENUMERATION_TIMEOUT_SECONDS)

        with (
            patch("athena.discovery._scanner.subprocess.run", side_effect=timeout) as run,
            pytest.raises(DiscoveryCandidateTimeoutError, match="timed out after 20s"),
        ):
            discovery_candidate_files(tmp_path, exclude_paths=[])

        assert run.call_args.kwargs["timeout"] == GIT_ENUMERATION_TIMEOUT_SECONDS

    def test_explicit_git_archive_tree_scans_without_live_git_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            archive_tree = Path(tmpdir)
            (archive_tree / "block.py").write_text(
                "from athena import block\n@block(name='Archived')\ndef archived(ctx): pass\n"
            )
            excluded = archive_tree / "node_modules"
            excluded.mkdir()
            (excluded / "hidden.py").write_text(
                "from athena import block\n@block(name='Hidden')\ndef hidden(ctx): pass\n"
            )

            registry = WorkspaceScanner(
                archive_tree,
                exclude_paths=["node_modules"],
                git_archive_tree=True,
            ).scan()

            assert [block.name for block in registry.blocks] == ["Archived"]

    def test_live_scan_reads_dirty_bytes_while_exact_archive_reads_commit(self) -> None:
        """Live and exact discovery scan their intended Git source surfaces."""
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            workspace = root / "workspace"
            workspace.mkdir()
            _init_git(workspace)

            source = workspace / "block.py"
            source.write_text(
                "from athena import block\n@block(name='Committed')\ndef item(ctx): pass\n"
            )
            (workspace / ".gitignore").write_text("ignored.py\n")
            subprocess.run(
                ["git", "add", ".gitignore", "block.py"],
                cwd=workspace,
                check=True,
            )
            subprocess.run(
                [
                    "git",
                    "-c",
                    "user.name=Athena Test",
                    "-c",
                    "user.email=athena-test@example.invalid",
                    "commit",
                    "--quiet",
                    "-m",
                    "committed discovery source",
                ],
                cwd=workspace,
                check=True,
            )
            commit_sha = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=workspace,
                capture_output=True,
                check=True,
                text=True,
            ).stdout.strip()

            source.write_text(
                "from athena import block\n@block(name='Dirty')\ndef item(ctx): pass\n"
            )
            (workspace / "untracked.py").write_text(
                "from athena import block\n@block(name='Untracked')\ndef untracked(ctx): pass\n"
            )
            (workspace / "ignored.py").write_text(
                "from athena import block\n@block(name='Ignored')\ndef ignored(ctx): pass\n"
            )

            live_registry = WorkspaceScanner(workspace, exclude_paths=[]).scan()

            archive_path = root / "commit.tar.gz"
            subprocess.run(
                [
                    "git",
                    "-C",
                    str(workspace),
                    "archive",
                    "--format=tar.gz",
                    "--output",
                    str(archive_path),
                    commit_sha,
                ],
                check=True,
            )
            archive_tree = root / "archive-tree"
            archive_tree.mkdir()
            with tarfile.open(archive_path, "r:gz") as archive:
                members = archive.getmembers()
                for member in members:
                    member_path = Path(member.name)
                    assert not member_path.is_absolute()
                    assert ".." not in member_path.parts
                    assert member.isfile() or member.isdir()
                archive.extractall(archive_tree, members=members, filter="data")

            exact_registry = WorkspaceScanner(
                archive_tree, git_archive_tree=True, exclude_paths=[]
            ).scan()

            assert {block.name for block in live_registry.blocks} == {
                "Dirty",
                "Untracked",
            }
            assert [block.name for block in exact_registry.blocks] == ["Committed"]
            assert not (archive_tree / "untracked.py").exists()
            assert not (archive_tree / "ignored.py").exists()

    def test_scan_with_blocks(self) -> None:
        """Test scanning workspace with blocks."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            # Create a block file
            block_file = Path(tmpdir) / "my_block.py"
            block_file.write_text("""
from athena import block, BlockContext

@block(name="TestBlock", description="A test block")
async def test_block(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            assert len(registry.blocks) == 1
            assert registry.blocks[0].name == "TestBlock"
            assert registry.blocks[0].description == "A test block"
            assert registry.blocks[0].block_key == "my_block.py:test_block"

    def test_scan_applies_configured_venv_exclusion(self) -> None:
        """Test that scanner applies an explicit .venv prefix."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            # Create a block in .venv (should be skipped)
            venv_dir = Path(tmpdir) / ".venv" / "lib"
            venv_dir.mkdir(parents=True)

            (venv_dir / "ignored_block.py").write_text("""
from athena import block

@block(name="IgnoredBlock")
def ignored(ctx):
    pass
""")

            # Create a valid block
            (Path(tmpdir) / "valid_block.py").write_text("""
from athena import block, BlockContext

@block(name="ValidBlock")
async def valid(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[".venv"])
            registry = scanner.scan()

            assert len(registry.blocks) == 1
            assert registry.blocks[0].name == "ValidBlock"

    def test_scan_with_scan_paths(self) -> None:
        """Test scanning only specific paths."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            # Create blocks in different directories
            blocks_dir = Path(tmpdir) / "blocks"
            blocks_dir.mkdir()

            (blocks_dir / "included.py").write_text("""
from athena import block, BlockContext

@block(name="IncludedBlock")
async def included(ctx: BlockContext):
    pass
""")

            other_dir = Path(tmpdir) / "other"
            other_dir.mkdir()

            (other_dir / "excluded.py").write_text("""
from athena import block, BlockContext

@block(name="ExcludedBlock")
async def excluded(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), scan_paths=["blocks"], exclude_paths=[])
            registry = scanner.scan()

            assert len(registry.blocks) == 1
            assert registry.blocks[0].name == "IncludedBlock"

    def test_scan_uses_git_tracked_and_untracked_nonignored_files(self) -> None:
        """Git, not unrestricted directory walking, owns live scan candidates."""
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir)
            _init_git(workspace)
            (workspace / ".gitignore").write_text("ignored.py\n")
            (workspace / "tracked.py").write_text(
                "from athena import block\n@block(name='Tracked')\ndef tracked(ctx): pass\n"
            )
            (workspace / "untracked.py").write_text(
                "from athena import block\n@block(name='Untracked')\ndef untracked(ctx): pass\n"
            )
            (workspace / "ignored.py").write_text(
                "from athena import block\n@block(name='Ignored')\ndef ignored(ctx): pass\n"
            )
            node_modules = workspace / "node_modules"
            node_modules.mkdir()
            (node_modules / "forced.py").write_text(
                "from athena import block\n@block(name='Forced')\ndef forced(ctx): pass\n"
            )
            subprocess.run(["git", "add", "tracked.py"], cwd=workspace, check=True)
            subprocess.run(
                ["git", "add", "--force", "node_modules/forced.py"],
                cwd=workspace,
                check=True,
            )

            registry = WorkspaceScanner(workspace, exclude_paths=["node_modules"]).scan()

            assert {block.name for block in registry.blocks} == {"Tracked", "Untracked"}

    def test_git_candidates_prune_dependencies_but_keep_inspector_dist(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir)
            _init_git(workspace)
            dependency = workspace / "node_modules" / "package" / "index.js"
            dependency.parent.mkdir(parents=True)
            dependency.write_text("dependency")
            inspector_entry = workspace / "inspectors" / "example" / "dist" / "index.html"
            inspector_entry.parent.mkdir(parents=True)
            inspector_entry.write_text("<html></html>")
            subprocess.run(
                ["git", "add", "--force", str(dependency.relative_to(workspace))],
                cwd=workspace,
                check=True,
            )

            candidates = discovery_candidate_files(workspace, exclude_paths=["node_modules"])

            assert dependency.resolve() not in candidates
            assert inspector_entry.resolve() in candidates

    def test_scan_reads_dirty_worktree_bytes(self) -> None:
        """Tracked candidates are imported from current bytes, not the index."""
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir)
            _init_git(workspace)
            source = workspace / "block.py"
            source.write_text(
                "from athena import block\n@block(name='Before')\ndef item(ctx): pass\n"
            )
            subprocess.run(["git", "add", "block.py"], cwd=workspace, check=True)
            source.write_text(
                "from athena import block\n@block(name='After')\ndef item(ctx): pass\n"
            )

            registry = WorkspaceScanner(workspace, exclude_paths=[]).scan()

            assert [block.name for block in registry.blocks] == ["After"]

    def test_scan_rejects_non_git_workspace(self) -> None:
        with (
            tempfile.TemporaryDirectory() as tmpdir,
            pytest.raises(ValueError, match="not a Git worktree"),
        ):
            WorkspaceScanner(Path(tmpdir), exclude_paths=[]).scan()

    def test_scan_rejects_plain_directory_nested_in_another_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            repository = Path(tmpdir)
            _init_git(repository)
            plain_directory = repository / ".athena" / "runtime" / "authoring-contexts" / "slot"
            plain_directory.mkdir(parents=True)

            with pytest.raises(ValueError, match="not a Git worktree root"):
                WorkspaceScanner(plain_directory, exclude_paths=[]).scan()

    def test_scan_rejects_missing_and_out_of_root_scan_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir) / "workspace"
            workspace.mkdir()
            _init_git(workspace)

            with pytest.raises(ValueError, match="does not exist"):
                WorkspaceScanner(workspace, scan_paths=["missing"], exclude_paths=[]).scan()
            with pytest.raises(ValueError, match="must be workspace-relative"):
                WorkspaceScanner(
                    workspace, scan_paths=[str(Path(tmpdir).resolve())], exclude_paths=[]
                ).scan()

    def test_scan_path_cannot_bypass_configured_exclusions(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir)
            _init_git(workspace)
            node_modules = workspace / "node_modules"
            node_modules.mkdir()
            (node_modules / "forced.py").write_text(
                "from athena import block\n@block(name='Forced')\ndef forced(ctx): pass\n"
            )
            subprocess.run(
                ["git", "add", "--force", "node_modules/forced.py"],
                cwd=workspace,
                check=True,
            )

            registry = WorkspaceScanner(
                workspace,
                scan_paths=["node_modules"],
                exclude_paths=["node_modules"],
            ).scan()

            assert registry.blocks == []

    def test_empty_exclusions_allow_ordinary_repository_directories(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            workspace = Path(tmpdir)
            _init_git(workspace)
            source = workspace / "node_modules" / "included.py"
            source.parent.mkdir()
            source.write_text(
                "from athena import block\n@block(name='Included')\ndef included(ctx): pass\n"
            )
            subprocess.run(
                ["git", "add", "--force", "node_modules/included.py"],
                cwd=workspace,
                check=True,
            )

            registry = WorkspaceScanner(workspace, exclude_paths=[]).scan()

            assert [block.name for block in registry.blocks] == ["Included"]

    def test_scan_does_not_follow_symlink_directories(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as outside:
            workspace = Path(tmpdir)
            _init_git(workspace)
            (Path(outside) / "outside.py").write_text(
                "from athena import block\n@block(name='Outside')\ndef outside(ctx): pass\n"
            )
            (workspace / "linked").symlink_to(Path(outside), target_is_directory=True)

            registry = WorkspaceScanner(workspace, exclude_paths=[]).scan()

            assert registry.blocks == []

    def test_scan_blocks_with_secrets(self) -> None:
        """Test scanning workspace discovers block secrets."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            # Create a block with secrets
            block_file = Path(tmpdir) / "api_block.py"
            block_file.write_text("""
from athena import block, BlockContext

@block(
    name="APIBlock",
    description="Block that calls external APIs",
    secrets=["OPENAI_API_KEY", "AWS_ACCESS_KEY_ID"],
)
async def api_block(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            assert len(registry.blocks) == 1
            assert registry.blocks[0].name == "APIBlock"
            assert registry.blocks[0].secrets == ["OPENAI_API_KEY", "AWS_ACCESS_KEY_ID"]

    def test_scan_blocks_secrets_defaults_empty(self) -> None:
        """Test that blocks without secrets have empty list."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            block_file = Path(tmpdir) / "simple_block.py"
            block_file.write_text("""
from athena import block, BlockContext

@block(name="SimpleBlock")
async def simple_block(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            assert len(registry.blocks) == 1
            assert registry.blocks[0].secrets == []


class TestTracebackCapture:
    """Tests for traceback capture in scanner (bug #2)."""

    def test_load_module_returns_traceback_on_failure(self) -> None:
        """Test that _load_module_from_path returns traceback on import failure."""
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("import nonexistent_module_xyz_12345\n")
            f.flush()

            module, error, tb = _load_module_from_path(Path(f.name), "__test_mod")

            assert module is None
            assert error is not None
            assert "nonexistent_module_xyz_12345" in error
            assert tb is not None
            assert "Traceback" in tb
            assert "nonexistent_module_xyz_12345" in tb

    def test_load_module_returns_none_traceback_on_success(self) -> None:
        """Test that _load_module_from_path returns None traceback on success."""
        with tempfile.NamedTemporaryFile(suffix=".py", delete=False, mode="w") as f:
            f.write("x = 42\n")
            f.flush()

            module, error, tb = _load_module_from_path(Path(f.name), "__test_mod_ok")

            assert module is not None
            assert error is None
            assert tb is None

    def test_scan_errors_include_traceback(self) -> None:
        """Test that scan_errors include traceback for import failures."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            block_file = Path(tmpdir) / "broken_block.py"
            block_file.write_text("""
import nonexistent_dep_for_testing

from athena import block, BlockContext

@block(name="BrokenBlock")
async def broken_block(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            assert len(registry.blocks) == 0
            assert len(scanner.issues) == 1
            err = scanner.issues[0]
            assert err.file == "broken_block.py"
            assert "Traceback" in err.traceback
            assert "nonexistent_dep_for_testing" in err.traceback
            assert "broken_block" in err.functions


class TestDuplicateBlockDisplayNames:
    """Tests for duplicate block display names."""

    def test_duplicate_block_display_names_are_allowed(self) -> None:
        """Two blocks may share @block(name=...) because identity is path + entrypoint."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            file_a = Path(tmpdir) / "block_a.py"
            file_a.write_text("""
from athena import block, BlockContext

@block(name="Train")
async def train_a(ctx: BlockContext):
    pass
""")

            file_b = Path(tmpdir) / "block_b.py"
            file_b.write_text("""
from athena import block, BlockContext

@block(name="Train")
async def train_b(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            # Both blocks are still registered (blocks list is not deduplicated)
            assert len(registry.blocks) == 2

            dup_errors = [e for e in scanner.issues if "Duplicate block name" in e.message]
            assert len(dup_errors) == 0

    def test_unique_block_names_no_error(self) -> None:
        """Unique display names also produce no duplicate error."""
        with tempfile.TemporaryDirectory() as tmpdir:
            _init_git(Path(tmpdir))
            file_a = Path(tmpdir) / "block_a.py"
            file_a.write_text("""
from athena import block, BlockContext

@block(name="TrainVAE")
async def train_vae(ctx: BlockContext):
    pass
""")

            file_b = Path(tmpdir) / "block_b.py"
            file_b.write_text("""
from athena import block, BlockContext

@block(name="TrainLDM")
async def train_ldm(ctx: BlockContext):
    pass
""")

            scanner = WorkspaceScanner(Path(tmpdir), exclude_paths=[])
            registry = scanner.scan()

            assert len(registry.blocks) == 2
            dup_errors = [e for e in scanner.issues if "Duplicate block name" in e.message]
            assert len(dup_errors) == 0
