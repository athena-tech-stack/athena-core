"""Tests for WorkspaceScanner."""

import subprocess
import sys
from pathlib import Path

import pytest

from athena.discovery._scanner import WorkspaceScanner, _load_module_from_path, scan_workspace


@pytest.fixture(autouse=True)
def _git_worktree(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=tmp_path, check=True)


def _init_nested_worktree(path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=path, check=True)


@pytest.fixture
def mock_workspace(tmp_path: Path) -> Path:
    """Create a mock workspace with blocks."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _init_nested_worktree(workspace)

    # Create blocks directory
    blocks_dir = workspace / "blocks"
    blocks_dir.mkdir()

    # Create a block file
    (blocks_dir / "train_vae.py").write_text(
        '''
from athena import block, BlockContext, ArtifactRef, ConfigRef


@block(
    name="TrainVAE",
    description="Train a VAE model",
    outputs=["checkpoint", "samples"],
    config=ConfigRef(search_path="conf/blocks", config_name="train_vae"),
)
async def train_vae(ctx: BlockContext, data) -> dict:
    """Train VAE model."""
    return {"checkpoint": None, "samples": None}
'''
    )

    # Create another block
    (blocks_dir / "train_ldm.py").write_text(
        '''
from athena import block, BlockContext, ArtifactRef, ConfigRef


@block(
    name="TrainLDM",
    description="Train a LDM model",
    outputs=["checkpoint"],
    config=ConfigRef(search_path="conf/blocks", config_name="train_ldm"),
)
async def train_ldm(ctx: BlockContext, vae, data) -> dict:
    """Train LDM model."""
    return {"checkpoint": None}
'''
    )

    # Create a file that should be skipped (no decorators)
    (workspace / "utils.py").write_text(
        """
def helper_function():
    return 42
"""
    )

    # Create a .venv directory that should be skipped
    venv_dir = workspace / ".venv"
    venv_dir.mkdir()
    (venv_dir / "some_package.py").write_text(
        """
# This should be skipped
from athena import block
@block(name="ShouldBeSkipped")
async def should_be_skipped(ctx):
    pass
"""
    )

    return workspace


class TestWorkspaceScanner:
    """Tests for WorkspaceScanner."""

    def test_scanner_finds_blocks(self, mock_workspace: Path) -> None:
        """Test that scanner finds decorated blocks."""
        scanner = WorkspaceScanner(mock_workspace, exclude_paths=[".venv"])
        registry = scanner.scan()

        assert len(registry.blocks) == 2
        assert list(scanner.issues) == []

        block_names = {b.name for b in registry.blocks}
        assert "TrainVAE" in block_names
        assert "TrainLDM" in block_names

    def test_scanner_captures_block_details(self, mock_workspace: Path) -> None:
        """Test that scanner captures block inputs/outputs."""
        scanner = WorkspaceScanner(mock_workspace, exclude_paths=[".venv"])
        registry = scanner.scan()

        vae_block = next(b for b in registry.blocks if b.name == "TrainVAE")

        assert len(vae_block.inputs) == 1
        assert vae_block.inputs[0].name == "data"
        assert vae_block.inputs[0].HasField("required")
        assert vae_block.inputs[0].required is True
        assert len(vae_block.outputs) == 2
        output_names = set(vae_block.outputs)
        assert "checkpoint" in output_names
        assert "samples" in output_names
        assert vae_block.config_ref.search_path == "conf/blocks"
        assert vae_block.config_ref.config_name == "train_vae"

    def test_scanner_captures_relative_paths(self, mock_workspace: Path) -> None:
        """Test that scanner captures relative file paths."""
        scanner = WorkspaceScanner(mock_workspace, exclude_paths=[".venv"])
        registry = scanner.scan()

        vae_block = next(b for b in registry.blocks if b.name == "TrainVAE")
        assert vae_block.block_key == "blocks/train_vae.py:train_vae"

    def test_scanner_resolves_default_executable(self, mock_workspace: Path) -> None:
        """Discovery normalizes the default executable prefix."""
        scanner = WorkspaceScanner(mock_workspace, exclude_paths=[".venv"])
        registry = scanner.scan()

        vae_block = next(b for b in registry.blocks if b.name == "TrainVAE")

        assert vae_block.environment.executable == ["python"]

    def test_scanner_resolves_custom_executable(self, tmp_path: Path) -> None:
        """Discovery resolves custom executable prefixes without exposing harness in user code."""
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _init_nested_worktree(workspace)
        (workspace / "custom.py").write_text(
            """
from athena import BlockContext, BlockEnvironment, ResourceSpec, block


@block(
    name="CustomEnvBlock",
    environment=BlockEnvironment(
        executable=["uv", "run", "python"],
        resources=ResourceSpec(
            shared_memory="8Gi",
            ephemeral_storage="16Gi",
        ),
    ),
)
async def custom_env_block(ctx: BlockContext) -> dict:
    return {}
"""
        )

        scanner = WorkspaceScanner(workspace, exclude_paths=[])
        registry = scanner.scan()

        assert len(registry.blocks) == 1
        block = registry.blocks[0]
        assert block.environment.executable == ["uv", "run", "python"]
        assert block.environment.resources.shared_memory == "8Gi"
        assert block.environment.resources.ephemeral_storage == "16Gi"

    def test_scanner_skips_venv(self, mock_workspace: Path) -> None:
        """Test that scanner skips .venv directory."""
        scanner = WorkspaceScanner(mock_workspace, exclude_paths=[".venv"])
        registry = scanner.scan()

        block_names = {b.name for b in registry.blocks}
        assert "ShouldBeSkipped" not in block_names

    def test_scanner_honors_configured_extensions(self, mock_workspace: Path) -> None:
        scanner = WorkspaceScanner(mock_workspace, extensions={".pyi"}, exclude_paths=[])

        registry = scanner.scan()

        assert registry.blocks == []

    def test_scanner_rejects_explicit_empty_extensions(self, mock_workspace: Path) -> None:
        with pytest.raises(ValueError, match="Scanner extensions must be non-empty dotted strings"):
            WorkspaceScanner(mock_workspace, extensions=[], exclude_paths=[])

    def test_registry_does_not_expose_endpoint_local_workspace_path(
        self, mock_workspace: Path
    ) -> None:
        scanner = WorkspaceScanner(mock_workspace, exclude_paths=[".venv"])
        registry = scanner.scan()

        assert "workspace" not in registry.DESCRIPTOR.fields_by_name

    def test_scan_workspace_convenience(self, mock_workspace: Path) -> None:
        """Test scan_workspace convenience function."""
        registry = scan_workspace(mock_workspace, exclude_paths=[".venv"])

        assert len(registry.blocks) == 2


class TestScannerEdgeCases:
    """Tests for scanner edge cases."""

    def test_load_module_from_path_does_not_write_bytecode(self, tmp_path: Path) -> None:
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        module_path = workspace / "module.py"
        module_path.write_text("VALUE = 1\n", encoding="utf-8")

        previous = sys.dont_write_bytecode
        module, error, _traceback = _load_module_from_path(module_path, "test_module")

        assert module is not None
        assert error is None
        assert sys.dont_write_bytecode is previous
        assert not (workspace / "__pycache__").exists()

    def test_empty_workspace(self, tmp_path: Path) -> None:
        """Test scanning empty workspace."""
        scanner = WorkspaceScanner(tmp_path, exclude_paths=[])
        registry = scanner.scan()

        assert len(registry.blocks) == 0

    def test_workspace_with_syntax_errors(self, tmp_path: Path) -> None:
        """Test that scanner handles files with syntax errors."""
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _init_nested_worktree(workspace)

        (workspace / "bad_syntax.py").write_text(
            """
def broken(:
    pass
"""
        )

        # Also add a valid block file
        (workspace / "good.py").write_text(
            """
from athena import block, BlockContext

@block(name="GoodBlock")
async def good_block(ctx: BlockContext) -> dict:
    return {}
"""
        )

        scanner = WorkspaceScanner(workspace, exclude_paths=[])
        registry = scanner.scan()

        # Should find the good block but skip the bad file
        assert len(registry.blocks) == 1
        assert registry.blocks[0].name == "GoodBlock"

    def test_workspace_with_import_errors(self, tmp_path: Path) -> None:
        """Test that scanner handles files with import errors."""
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        _init_nested_worktree(workspace)

        (workspace / "import_error.py").write_text(
            """
from nonexistent_module import something
from athena import block, BlockContext

@block(name="WontLoad")
async def wont_load(ctx: BlockContext) -> dict:
    return {}
"""
        )

        scanner = WorkspaceScanner(workspace, exclude_paths=[])
        registry = scanner.scan()

        # Should handle the import error gracefully
        assert len(registry.blocks) == 0

        assert len(scanner.issues) == 1
        assert scanner.issues[0].file == "import_error.py"
        assert "wont_load" in scanner.issues[0].functions
        assert "nonexistent_module" in scanner.issues[0].message
