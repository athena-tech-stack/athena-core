"""CLI commands for discovery.

Provides the `athena-discover` command-line tool for scanning workspaces.
"""

import json
import sys
from pathlib import Path

import click
from google.protobuf import text_format

from athena._proto.discovery.v1 import discovery_pb2
from athena.discovery._scanner import DiscoveryCandidateTimeoutError, scan_workspace

INVALID_WORKTREE_EXIT_CODE = 20
INVALID_SCAN_PATH_EXIT_CODE = 21
SCANNER_TIMEOUT_EXIT_CODE = 22


class DiscoveryInputError(click.ClickException):
    """CLI error whose exit status preserves the rejected input category."""

    def __init__(self, message: str, *, exit_code: int) -> None:
        super().__init__(message)
        object.__setattr__(self, "exit_code", exit_code)


@click.group()
def discover() -> None:
    """Athena discovery CLI for finding blocks."""
    pass


@discover.command()
@click.option(
    "--path",
    "-p",
    default=".",
    type=click.Path(exists=True, file_okay=False, dir_okay=True),
    help="Workspace path to scan.",
)
@click.option(
    "--output",
    "-o",
    default=".athena/block_registry.pb",
    type=click.Path(),
    help="Output file path for the canonical registry Protobuf.",
)
@click.option(
    "--stdout",
    is_flag=True,
    help="Print output to stdout instead of file.",
)
@click.option(
    "--scan-paths",
    default=None,
    help="Comma-separated list of paths relative to workspace to scan.",
)
@click.option(
    "--exclude-paths",
    default=None,
    help="JSON array of exclusion paths; omission uses the Rust-owned defaults, [] excludes nothing.",
)
@click.option(
    "--git-archive-tree",
    is_flag=True,
    help="Scan an already scoped, safely extracted git archive tree.",
)
def blocks(
    path: str,
    output: str,
    stdout: bool,
    scan_paths: str | None,
    git_archive_tree: bool,
    exclude_paths: str | None,
) -> None:
    """Discover all @block decorated functions.

    Scans the workspace for Python files containing @block
    decorators and outputs a canonical registry Protobuf file.
    """
    workspace_path = Path(path).resolve()

    click.echo(f"Scanning workspace: {workspace_path}", err=True)

    parsed_scan_paths = scan_paths.split(",") if scan_paths else None
    parsed_excludes = None
    if exclude_paths is not None:
        try:
            parsed_excludes = json.loads(exclude_paths)
        except json.JSONDecodeError as exc:
            raise click.BadParameter(
                "must be a JSON array of paths", param_hint="--exclude-paths"
            ) from exc
        if not isinstance(parsed_excludes, list) or not all(
            isinstance(path, str) for path in parsed_excludes
        ):
            raise click.BadParameter("must be a JSON array of paths", param_hint="--exclude-paths")
    try:
        registry = scan_workspace(
            workspace_path,
            scan_paths=parsed_scan_paths,
            exclude_paths=parsed_excludes,
            git_archive_tree=git_archive_tree,
        )
    except DiscoveryCandidateTimeoutError as exc:
        raise DiscoveryInputError(str(exc), exit_code=SCANNER_TIMEOUT_EXIT_CODE) from exc
    except ValueError as exc:
        message = str(exc)
        exit_code = (
            INVALID_SCAN_PATH_EXIT_CODE
            if message.startswith("Scan path ")
            else INVALID_WORKTREE_EXIT_CODE
        )
        raise DiscoveryInputError(message, exit_code=exit_code) from exc

    click.echo(
        f"Found {len(registry.blocks)} blocks",
        err=True,
    )

    if stdout:
        click.echo(text_format.MessageToString(registry))
    else:
        output_path = Path(output)
        if not output_path.is_absolute():
            output_path = workspace_path / output_path

        # Create parent directories if needed
        output_path.parent.mkdir(parents=True, exist_ok=True)

        output_path.write_bytes(registry.SerializeToString(deterministic=True))
        click.echo(f"Registry written to: {output_path}", err=True)


@discover.command()
@click.option(
    "--path",
    "-p",
    default=".",
    type=click.Path(exists=True, file_okay=False, dir_okay=True),
    help="Workspace path.",
)
@click.option(
    "--registry",
    "-r",
    default=".athena/block_registry.pb",
    type=click.Path(),
    help="Path to the canonical block registry Protobuf.",
)
def list_blocks(path: str, registry: str) -> None:
    """List discovered blocks from the registry."""
    workspace_path = Path(path).resolve()

    registry_path = Path(registry)
    if not registry_path.is_absolute():
        registry_path = workspace_path / registry_path

    if not registry_path.exists():
        click.echo(
            f"Error: Registry not found at {registry_path}. Run 'athena-discover blocks' first.",
            err=True,
        )
        sys.exit(1)

    try:
        block_registry = discovery_pb2.BlockRegistry.FromString(registry_path.read_bytes())
    except Exception as e:
        click.echo(f"Error: Could not load registry: {e}", err=True)
        sys.exit(1)

    click.echo("Blocks:")
    for block in block_registry.blocks:
        inputs_str = ", ".join(f"{i.name}: {i.source_type}" for i in block.inputs)
        outputs_str = ", ".join(block.outputs)
        file_path, _, entrypoint = block.block_key.rpartition(":")
        click.echo(f"  {block.name}")
        click.echo(f"    File: {file_path}:{entrypoint}")
        if inputs_str:
            click.echo(f"    Inputs: {inputs_str}")
        if outputs_str:
            click.echo(f"    Outputs: {outputs_str}")


def main() -> None:
    """Main entry point for the CLI."""
    discover()


if __name__ == "__main__":
    main()
