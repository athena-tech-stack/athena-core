from __future__ import annotations

import contextlib
import sys
from collections.abc import Iterator
from pathlib import Path

_WORKSPACE_MARKERS = ("athena.yaml", "pyproject.toml", ".git")


def candidate_import_roots(
    file_path: Path,
    *,
    workspace_path: Path | None = None,
) -> list[Path]:
    roots: list[Path] = []
    seen: set[Path] = set()

    def add(path: Path | None) -> None:
        if path is None:
            return
        resolved = path.resolve()
        if resolved in seen:
            return
        seen.add(resolved)
        roots.append(resolved)

    add(workspace_path)

    resolved_file = file_path.resolve()
    for parent in resolved_file.parents:
        if any((parent / marker).exists() for marker in _WORKSPACE_MARKERS):
            add(parent)
            break

    add(resolved_file.parent)
    return roots


@contextlib.contextmanager
def prepend_sys_path(paths: list[Path]) -> Iterator[None]:
    inserted: list[str] = []
    try:
        for path in reversed(paths):
            path_str = str(path)
            if path_str in sys.path:
                continue
            sys.path.insert(0, path_str)
            inserted.append(path_str)
        yield
    finally:
        for path_str in inserted:
            with contextlib.suppress(ValueError):
                sys.path.remove(path_str)
