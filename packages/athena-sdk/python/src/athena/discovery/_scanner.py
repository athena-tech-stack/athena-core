"""Internal workspace scanner for discovering blocks.

This module provides the WorkspaceScanner class which scans a workspace
directory for Python files containing @block decorators.
"""

import ast
import contextlib
import importlib.util
import logging
import os
import subprocess
import sys
import time
import traceback as tb_module
from collections.abc import Collection
from pathlib import Path
from typing import Any

from athena._proto.discovery.v1 import discovery_pb2 as discovery_pb
from athena.decorators import get_block_spec
from athena.discovery._defaults import DEFAULT_EXCLUDE_PATHS
from athena.module_loading import candidate_import_roots, prepend_sys_path
from athena.workflows import (
    WorkflowCompileError,
    compile_workflow,
    get_workflow_spec,
)

logger = logging.getLogger(__name__)

PYTHON_HARNESS_MODULE = "athena.harness"
PYTHON_BLOCK_FILE_PLACEHOLDER = "{file}"
GIT_ENUMERATION_TIMEOUT_SECONDS = 20.0

MANDATORY_EXCLUDE_COMPONENTS = frozenset({".git", ".athena"})


class DiscoveryCandidateTimeoutError(TimeoutError):
    """Git could not enumerate the canonical discovery candidates in time."""


class DecoratorDetector(ast.NodeVisitor):
    """AST visitor that detects Athena decorators."""

    def __init__(self) -> None:
        self.decorated_functions: list[tuple[str, str]] = []  # (func_name, decorator_type)
        self.invalid_decorators: list[tuple[str, str]] = []  # (func_name, decorator_type)
        self._function_depth = 0

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._check_decorators(node)
        self._function_depth += 1
        self.generic_visit(node)
        self._function_depth -= 1

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._check_decorators(node)
        self._function_depth += 1
        self.generic_visit(node)
        self._function_depth -= 1

    def _check_decorators(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        """Check if a function has Athena workflow/block decorators."""
        for decorator in node.decorator_list:
            decorator_name = self._get_decorator_name(decorator)
            if decorator_name in ("block", "workflow"):
                if self._function_depth != 0:
                    self.invalid_decorators.append((node.name, decorator_name))
                    continue
                self.decorated_functions.append((node.name, decorator_name))

    def _get_decorator_name(self, decorator: ast.expr) -> str | None:
        """Extract the base name from a decorator expression."""
        if isinstance(decorator, ast.Name):
            return decorator.id
        elif isinstance(decorator, ast.Call):
            if isinstance(decorator.func, ast.Name):
                return decorator.func.id
            elif isinstance(decorator.func, ast.Attribute):
                return decorator.func.attr
        elif isinstance(decorator, ast.Attribute):
            return decorator.attr
        return None


def _quick_detect_decorators(
    file_path: Path,
) -> tuple[list[tuple[str, str]], list[dict[str, str]]]:
    """Quickly detect decorated functions using AST parsing.

    Returns a tuple of (decorated_functions, errors) where:
        - decorated_functions is a list of (python_symbol, decorator_type) tuples
        - errors is a list of {"file": str, "error": str} dicts for any parse failures
    """
    try:
        source = file_path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(file_path))
        detector = DecoratorDetector()
        detector.visit(tree)
        errors = [
            {
                "file": str(file_path),
                "error": (f"@{decorator_name} on '{func_name}' must be defined at module scope"),
            }
            for func_name, decorator_name in detector.invalid_decorators
        ]
        return detector.decorated_functions, errors
    except (SyntaxError, UnicodeDecodeError) as e:
        logger.debug(f"Could not parse {file_path}: {e}")
        return [], [{"file": str(file_path), "error": str(e)}]


def _load_module_from_path(
    file_path: Path,
    module_name: str,
    *,
    workspace_path: Path | None = None,
) -> tuple[Any | None, str | None, str | None]:
    """Dynamically load a Python module from a file path.

    Returns:
        Tuple of (module, error_string, traceback_string).
        On success error_string and traceback_string are None.
        On failure module is None, error_string contains the exception message,
        and traceback_string contains the full traceback.
    """
    try:
        with prepend_sys_path(candidate_import_roots(file_path, workspace_path=workspace_path)):
            spec = importlib.util.spec_from_file_location(module_name, file_path)
            if spec is None or spec.loader is None:
                return None, "Could not create module spec", None

            module = importlib.util.module_from_spec(spec)
            # Use a unique module name to avoid conflicts
            sys.modules[module_name] = module

            try:
                with _suppress_bytecode_writes():
                    spec.loader.exec_module(module)
                return module, None, None
            finally:
                # Clean up sys.modules to avoid side effects
                sys.modules.pop(module_name, None)

    except Exception as e:
        logger.warning(f"Could not load module from {file_path}: {e}")
        return None, str(e), tb_module.format_exc()


@contextlib.contextmanager
def _suppress_bytecode_writes():
    """Avoid discovery-time __pycache__ writes while importing modules."""
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        yield
    finally:
        sys.dont_write_bytecode = previous


def _normalize_exclude_paths(
    workspace_path: Path,
    exclude_paths: Collection[str | Path] | None = None,
) -> tuple[Path, ...]:
    """Validate repository-relative exclusion prefixes without following symlinks."""

    normalized: list[Path] = []
    for raw_path in DEFAULT_EXCLUDE_PATHS if exclude_paths is None else exclude_paths:
        text = str(raw_path)
        candidate = Path(text)
        if (
            not text
            or text.strip() != text
            or candidate.is_absolute()
            or ".." in candidate.parts
            or not candidate.parts
        ):
            raise ValueError(f"Exclude path must be below the workspace root: {text!r}")
        target = workspace_path / candidate
        if _has_symlink_component(target, relative_to=workspace_path):
            raise ValueError(f"Exclude path must not traverse a symlink: {text}")
        try:
            relative = target.resolve(strict=False).relative_to(workspace_path)
        except (OSError, ValueError) as exc:
            raise ValueError(f"Exclude path escapes workspace: {text}") from exc
        if not relative.parts:
            raise ValueError(f"Exclude path must be below the workspace root: {text!r}")
        normalized.append(relative)
    return tuple(normalized)


def _is_excluded_candidate(relative_path: Path, exclude_paths: Collection[Path]) -> bool:
    """Apply mandatory platform exclusions and configured repository prefixes."""

    if any(part in MANDATORY_EXCLUDE_COMPONENTS for part in relative_path.parts):
        return True
    return any(
        relative_path == excluded or excluded in relative_path.parents for excluded in exclude_paths
    )


def _git_workspace_files(workspace_path: Path, exclude_paths: Collection[Path]) -> list[Path]:
    """Return tracked and non-ignored untracked files from a live Git worktree."""
    if not workspace_path.is_dir():
        raise ValueError(f"Workspace is not a directory: {workspace_path}")
    deadline = time.monotonic() + GIT_ENUMERATION_TIMEOUT_SECONDS

    try:
        worktree_check = subprocess.run(
            ["git", "-C", str(workspace_path), "rev-parse", "--show-toplevel"],
            capture_output=True,
            check=False,
            timeout=GIT_ENUMERATION_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        raise DiscoveryCandidateTimeoutError(
            f"Git worktree validation timed out after {GIT_ENUMERATION_TIMEOUT_SECONDS:g}s"
        ) from exc
    except OSError as exc:
        raise RuntimeError(f"Could not execute Git: {exc}") from exc
    if worktree_check.returncode != 0:
        raise ValueError(f"Workspace is not a Git worktree root: {workspace_path}")
    reported_root = Path(os.fsdecode(worktree_check.stdout.strip())).resolve()
    if reported_root != workspace_path:
        raise ValueError(f"Workspace is not a Git worktree root: {workspace_path}")

    remaining_seconds = deadline - time.monotonic()
    if remaining_seconds <= 0:
        raise DiscoveryCandidateTimeoutError(
            f"Git workspace file enumeration timed out after {GIT_ENUMERATION_TIMEOUT_SECONDS:g}s"
        )
    try:
        result = subprocess.run(
            [
                "git",
                "-C",
                str(workspace_path),
                "ls-files",
                "--cached",
                "--others",
                "--exclude-standard",
                "-z",
            ],
            capture_output=True,
            check=False,
            timeout=remaining_seconds,
        )
    except subprocess.TimeoutExpired as exc:
        raise DiscoveryCandidateTimeoutError(
            f"Git workspace file enumeration timed out after {GIT_ENUMERATION_TIMEOUT_SECONDS:g}s"
        ) from exc
    except OSError as exc:
        raise RuntimeError(f"Could not execute Git: {exc}") from exc
    if result.returncode != 0:
        detail = result.stderr.decode(errors="replace").strip()
        suffix = f": {detail}" if detail else ""
        raise RuntimeError(f"Could not enumerate Git workspace files{suffix}")

    files: list[Path] = []
    for encoded_path in result.stdout.split(b"\0"):
        if not encoded_path:
            continue
        relative_path = Path(os.fsdecode(encoded_path))
        if relative_path.is_absolute() or ".." in relative_path.parts:
            raise RuntimeError(f"Git returned an invalid workspace path: {relative_path}")
        candidate = workspace_path / relative_path
        if _is_excluded_candidate(relative_path, exclude_paths):
            continue
        if _has_symlink_component(candidate, relative_to=workspace_path):
            continue
        files.append(candidate)
    return files


def _git_archive_tree_files(workspace_path: Path, exclude_paths: Collection[Path]) -> list[Path]:
    """Enumerate a safely extracted Git archive without live Git metadata."""
    if not workspace_path.is_dir():
        raise ValueError(f"Workspace is not a directory: {workspace_path}")

    files: list[Path] = []
    for root, dir_names, file_names in os.walk(workspace_path, followlinks=False):
        root_path = Path(root)
        dir_names[:] = sorted(
            name
            for name in dir_names
            if not _is_excluded_candidate(
                (root_path / name).relative_to(workspace_path), exclude_paths
            )
            and not (root_path / name).is_symlink()
        )
        for name in sorted(file_names):
            candidate = root_path / name
            if not candidate.is_symlink() and not _is_excluded_candidate(
                candidate.relative_to(workspace_path), exclude_paths
            ):
                files.append(candidate)
    return files


def discovery_candidate_files(
    workspace_path: str | Path,
    *,
    git_archive_tree: bool = False,
    exclude_paths: Collection[str | Path] | None = None,
) -> list[Path]:
    """Return the canonical candidate file universe for one discovery scan."""

    root = Path(workspace_path).resolve()
    normalized_excludes = _normalize_exclude_paths(root, exclude_paths)
    return (
        _git_archive_tree_files(root, normalized_excludes)
        if git_archive_tree
        else _git_workspace_files(root, normalized_excludes)
    )


def _has_symlink_component(path: Path, *, relative_to: Path) -> bool:
    """Return whether a relative path traverses or names a symlink."""
    current = relative_to
    for part in path.relative_to(relative_to).parts:
        current = current / part
        if current.is_symlink():
            return True
    return False


def _scanner_issue(raw: dict[str, Any]) -> discovery_pb.DiscoveryIssue:
    issue = discovery_pb.DiscoveryIssue(
        stage=discovery_pb.DISCOVERY_ISSUE_STAGE_SCANNER,
        severity=discovery_pb.DISCOVERY_ISSUE_SEVERITY_ERROR,
        message=str(raw.get("error") or "scanner failed"),
        error_code="scanner_import_failed",
        recoverable=True,
        language="python",
    )
    for field_name in ("file", "function", "traceback"):
        value = raw.get(field_name)
        if isinstance(value, str) and value:
            setattr(issue, field_name, value)
    functions = raw.get("functions")
    if isinstance(functions, list):
        issue.functions.extend(str(item) for item in functions if str(item))
    return issue


class WorkspaceScanner:
    """Scanner for discovering blocks in a workspace."""

    def __init__(
        self,
        workspace_path: Path,
        scan_paths: list[str] | None = None,
        *,
        extensions: Collection[str] | None = None,
        exclude_paths: Collection[str | Path] | None = None,
        git_archive_tree: bool = False,
    ) -> None:
        """Initialize the scanner.

        Args:
            workspace_path: Path to the workspace root directory.
            scan_paths: Optional list of paths relative to workspace to scan.
                        If None, scans the entire workspace.
            extensions: Exact configured source extensions for this scanner.
            exclude_paths: Repository-relative file or directory prefixes to exclude.
                Required resolved policy from the caller; an empty collection excludes nothing.
            git_archive_tree: Whether this is an already scoped, safely extracted
                ``git archive`` tree instead of a live Git worktree.
        """
        self.workspace_path = workspace_path.resolve()
        self.scan_paths = scan_paths
        configured_extensions = frozenset({".py"} if extensions is None else extensions)
        if not configured_extensions or any(
            not extension.startswith(".") or len(extension) < 2
            for extension in configured_extensions
        ):
            raise ValueError("Scanner extensions must be non-empty dotted strings")
        self.extensions = configured_extensions
        self.exclude_paths = _normalize_exclude_paths(self.workspace_path, exclude_paths)
        self.git_archive_tree = git_archive_tree
        self.issues: list[discovery_pb.DiscoveryIssue] = []

    def scan(
        self,
        *,
        candidate_files: Collection[Path] | None = None,
    ) -> discovery_pb.BlockRegistry:
        """Scan the workspace for blocks.

        Args:
            candidate_files: Candidate snapshot shared with related discovery
                consumers. The scanner enumerates it when omitted.

        Returns:
            BlockRegistry containing all discovered blocks.
        """
        blocks: list[discovery_pb.DiscoveredBlock] = []
        workflows: list[discovery_pb.DiscoveredWorkflow] = []
        scan_errors: list[dict[str, Any]] = []

        # The endpoint supplies candidates for protocol scans; standalone scans enumerate Git.
        workspace_files = (
            discovery_candidate_files(
                self.workspace_path,
                git_archive_tree=self.git_archive_tree,
                exclude_paths=self.exclude_paths,
            )
            if candidate_files is None
            else candidate_files
        )
        python_files = self._find_python_files(workspace_files)

        for file_path in python_files:
            # Quick AST check first
            decorated, parse_errors = _quick_detect_decorators(file_path)
            for err in parse_errors:
                # Convert absolute path to relative for consistency
                try:
                    rel = Path(err["file"]).relative_to(self.workspace_path)
                    err["file"] = str(rel)
                except ValueError:
                    pass
                scan_errors.append(err)
            if not decorated:
                continue

            relative_path = file_path.relative_to(self.workspace_path)
            decorated_functions = sorted({name for name, _kind in decorated})

            if not decorated_functions:
                continue

            # We have decorated functions, do the full import
            module_name = f"__athena_scan_{hash(str(file_path))}"

            module, load_error, load_traceback = _load_module_from_path(
                file_path,
                module_name,
                workspace_path=self.workspace_path,
            )
            if module is None:
                err_entry: dict[str, Any] = {
                    "file": str(relative_path),
                    "functions": decorated_functions,
                    "error": load_error or "unknown import failure",
                }
                if load_traceback:
                    err_entry["traceback"] = load_traceback
                scan_errors.append(err_entry)
                continue

            for func_name in decorated_functions:
                func = getattr(module, func_name, None)
                if func is None:
                    scan_errors.append(
                        {
                            "file": str(relative_path),
                            "error": (
                                f"Function '{func_name}' detected by AST but not "
                                f"accessible after import (conditional definition or __all__ filtering?)"
                            ),
                        }
                    )
                    continue

                block = self._extract_block(
                    func,
                    relative_path,
                    func_name,
                )
                if block is not None:
                    blocks.append(block)
                    continue

                try:
                    workflow, workflow_errors = self._extract_workflow(
                        func,
                        relative_path,
                        func_name,
                    )
                except WorkflowCompileError as exc:
                    scan_errors.append(
                        {
                            "file": str(relative_path),
                            "function": func_name,
                            "error": str(exc),
                        }
                    )
                    continue
                scan_errors.extend(
                    {
                        "file": str(relative_path),
                        "function": func_name,
                        "error": error,
                    }
                    for error in workflow_errors
                )
                if workflow:
                    workflows.append(workflow)

        seen_workflow_keys: dict[str, str] = {}
        for workflow in workflows:
            workflow_key = workflow.workflow_key
            if workflow_key in seen_workflow_keys:
                scan_errors.append(
                    {
                        "file": workflow_key.rsplit(":", 1)[0],
                        "error": (
                            f"Duplicate workflow key '{workflow_key}': also defined in "
                            f"'{seen_workflow_keys[workflow_key]}'."
                        ),
                    }
                )
            else:
                seen_workflow_keys[workflow_key] = workflow_key.rsplit(":", 1)[0]

        self.issues = [_scanner_issue(error) for error in scan_errors]
        registry = discovery_pb.BlockRegistry(
            registry_revision=2,
            blocks=blocks,
            workflows=workflows,
        )
        return registry

    def _find_python_files(self, workspace_files: Collection[Path]) -> list[Path]:
        """Find Git-scoped Python files, skipping excluded directories.

        If scan_paths is configured, only scans those paths relative to workspace.
        Otherwise, scans all tracked and non-ignored untracked workspace files.
        """
        selected_paths = self._validated_scan_paths()
        python_files: list[Path] = []

        for candidate in workspace_files:
            try:
                relative_path = candidate.relative_to(self.workspace_path)
            except ValueError as exc:
                raise RuntimeError(f"Git candidate escapes workspace: {candidate}") from exc
            if candidate.suffix not in self.extensions:
                continue
            if _has_symlink_component(candidate, relative_to=self.workspace_path):
                continue
            if not candidate.is_file():
                # Deleted tracked files and submodule entries can appear in ls-files.
                continue
            if selected_paths and not any(
                relative_path == selected or selected in relative_path.parents
                for selected in selected_paths
            ):
                continue
            python_files.append(candidate)

        return sorted(python_files, key=lambda path: os.fsencode(str(path)))

    def _validated_scan_paths(self) -> list[Path]:
        """Validate configured workspace-relative scan paths without traversing links."""
        if not self.scan_paths:
            return []

        validated: list[Path] = []
        for raw_scan_path in self.scan_paths:
            scan_path = Path(raw_scan_path)
            if not raw_scan_path or scan_path.is_absolute():
                raise ValueError(f"Scan path must be workspace-relative: {raw_scan_path!r}")

            target = self.workspace_path / scan_path
            try:
                normalized_target = target.resolve(strict=False)
                normalized_target.relative_to(self.workspace_path)
            except (OSError, ValueError) as exc:
                raise ValueError(f"Scan path escapes workspace: {raw_scan_path}") from exc
            if _has_symlink_component(target, relative_to=self.workspace_path):
                raise ValueError(f"Scan path must not traverse a symlink: {raw_scan_path}")
            if not target.exists():
                raise ValueError(f"Scan path does not exist: {raw_scan_path}")
            if not target.is_dir() and not target.is_file():
                raise ValueError(f"Scan path is not a file or directory: {raw_scan_path}")

            normalized_relative = normalized_target.relative_to(self.workspace_path)
            validated.append(normalized_relative)
        return validated

    def _extract_block(
        self,
        func: Any,
        file_path: Path,
        func_name: str,
    ) -> discovery_pb.DiscoveredBlock | None:
        """Extract block information from a decorated function."""
        spec = get_block_spec(func)
        if spec is None:
            return None

        block = discovery_pb.DiscoveredBlock()
        block.CopyFrom(spec)
        block.block_key = f"{file_path.as_posix()}:{func_name}"
        block.language = "python"
        # Only the endpoint may attest the image build context.
        if block.environment.HasField("image_spec"):
            block.environment.image_spec.ClearField("context_digest")
        return block

    def _extract_workflow(
        self,
        func: Any,
        relative_path: Path,
        func_name: str,
    ) -> tuple[discovery_pb.DiscoveredWorkflow | None, list[str]]:
        """Compile a decorated workflow function into discovery metadata."""
        spec = get_workflow_spec(func)
        if spec is None:
            return None, []
        workflow = compile_workflow(
            func,
            workspace_path=self.workspace_path,
            file_path=relative_path,
            entrypoint=func_name,
        )
        return workflow, []


def scan_workspace(
    workspace_path: str | Path,
    scan_paths: list[str] | None = None,
    *,
    extensions: Collection[str] | None = None,
    exclude_paths: Collection[str | Path] | None = None,
    git_archive_tree: bool = False,
) -> discovery_pb.BlockRegistry:
    """Convenience function to scan a workspace.

    Args:
        workspace_path: Path to the workspace root.
        scan_paths: Optional list of paths relative to workspace to scan.
                    If None, scans the entire workspace.
        extensions: Exact configured source extensions for this scanner.
        exclude_paths: Repository-relative file or directory prefixes to exclude.
            Required resolved policy from the caller; an empty collection excludes nothing.
        git_archive_tree: Whether this is a safely extracted ``git archive`` tree.

    Returns:
        BlockRegistry with all discovered blocks.
    """
    path = Path(workspace_path) if isinstance(workspace_path, str) else workspace_path
    scanner = WorkspaceScanner(
        path,
        scan_paths=scan_paths,
        extensions=extensions,
        exclude_paths=exclude_paths,
        git_archive_tree=git_archive_tree,
    )
    return scanner.scan()
