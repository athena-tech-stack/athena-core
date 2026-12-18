"""Scanner-owned resolution of repository-language block config references."""

from __future__ import annotations

import json
import shutil
import tempfile
from collections.abc import Collection
from pathlib import Path, PurePosixPath
from typing import Any

import yaml
from hydra import compose, initialize_config_dir
from omegaconf import OmegaConf

from athena._proto.discovery.v1 import discovery_pb2
from athena._proto.value.v1 import value_pb2

CONFIG_CODEC = "athena.discovery.block-config.v1+json"
CONFIG_MEDIA_TYPE = "application/json"
CONFIG_SCHEMA_URI = "urn:athena:schema:discovery:block-config:1"


class ConfigResolutionError(RuntimeError):
    """One repository-authored ConfigRef could not be resolved."""


def resolve_block_configs(
    registry: discovery_pb2.BlockRegistry,
    *,
    workspace_path: Path,
    candidate_files: Collection[Path],
) -> tuple[
    list[discovery_pb2.BlockConfigEntry],
    list[discovery_pb2.DiscoveryIssue],
]:
    """Resolve this language scanner's ConfigRefs into a typed wire projection."""

    workspace_root = workspace_path.resolve(strict=True)
    allowed_files = frozenset(
        _normalized_candidate(workspace_root, candidate)
        for candidate in candidate_files
        if Path(candidate).is_file()
    )
    entries: list[discovery_pb2.BlockConfigEntry] = []
    issues: list[discovery_pb2.DiscoveryIssue] = []

    for block in registry.blocks:
        block_key = block.block_key
        if not block.HasField("config_ref"):
            entries.append(
                discovery_pb2.BlockConfigEntry(
                    block_key=block_key,
                    config=_encoded_config({}),
                )
            )
            continue

        config_ref = block.config_ref
        entrypoint = block_key.rsplit(":", 1)[-1]
        issue_file = block_key.rsplit(":", 1)[0]
        try:
            primary = _primary_config_path(workspace_root, config_ref)
            issue_file = primary.relative_to(workspace_root).as_posix()
            if primary not in allowed_files or not primary.is_file():
                raise ConfigResolutionError(
                    f"config ref not found: {config_ref.search_path}/{config_ref.config_name}.yaml"
                )
            resolved = _resolve_hydra(
                workspace_root=workspace_root,
                search_path=config_ref.search_path,
                config_name=config_ref.config_name,
                overrides=list(config_ref.overrides),
                allowed_files=allowed_files,
            )
            entries.append(
                discovery_pb2.BlockConfigEntry(
                    block_key=block_key,
                    config=_encoded_config(resolved),
                    is_composed=_uses_composition(
                        yaml.safe_load(primary.read_text(encoding="utf-8"))
                    ),
                )
            )
        except (
            ConfigResolutionError,
            OSError,
            TypeError,
            ValueError,
            yaml.YAMLError,
        ) as error:
            issues.append(
                discovery_pb2.DiscoveryIssue(
                    stage=discovery_pb2.DISCOVERY_ISSUE_STAGE_CONFIG,
                    severity=discovery_pb2.DISCOVERY_ISSUE_SEVERITY_WARNING,
                    message=f"Failed to load config for {entrypoint}: {error}",
                    error_code="config_resolution_failed",
                    recoverable=True,
                    language=block.language,
                    file=issue_file,
                    block_key=block_key,
                )
            )
    return entries, issues


def _resolve_hydra(
    *,
    workspace_root: Path,
    search_path: str,
    config_name: str,
    overrides: list[str],
    allowed_files: Collection[Path],
) -> dict[str, Any]:
    if not search_path.strip() or search_path.strip() != search_path:
        raise ConfigResolutionError("ConfigRef.search_path must be normalized")
    if not config_name.strip() or config_name.strip() != config_name:
        raise ConfigResolutionError("ConfigRef.config_name must be normalized")
    config_dir = _repository_path(workspace_root, search_path, "ConfigRef.search_path")
    _repository_path(
        workspace_root,
        PurePosixPath(search_path) / f"{config_name}.yaml",
        "ConfigRef.config_name",
    )

    with tempfile.TemporaryDirectory(prefix="athena-discovery-config-") as temp_dir:
        staged_config_dir = Path(temp_dir) / "config"
        for candidate in allowed_files:
            try:
                relative_path = candidate.relative_to(config_dir)
            except ValueError:
                continue
            if candidate.suffix.lower() not in {".yaml", ".yml"}:
                continue
            safe_candidate = _repository_path(
                workspace_root,
                candidate.relative_to(workspace_root),
                "ConfigRef config tree",
            )
            if safe_candidate != candidate:
                continue
            staged_path = staged_config_dir / relative_path
            staged_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(candidate, staged_path)

        try:
            with initialize_config_dir(
                config_dir=str(staged_config_dir),
                version_base=None,
            ):
                composed = compose(config_name=config_name, overrides=overrides)
                resolved = OmegaConf.to_container(composed, resolve=True)
        except Exception as error:
            detail = str(error).replace(str(staged_config_dir), str(config_dir))
            raise ConfigResolutionError(
                f"Hydra failed to compose {search_path}/{config_name}: {detail}"
            ) from error

    if resolved is None:
        return {}
    if not isinstance(resolved, dict):
        raise ConfigResolutionError(
            f"Hydra config {search_path}/{config_name} must resolve to a mapping"
        )
    return {str(key): value for key, value in resolved.items()}


def _primary_config_path(workspace_root: Path, config_ref: Any) -> Path:
    return _repository_path(
        workspace_root,
        PurePosixPath(config_ref.search_path) / f"{config_ref.config_name}.yaml",
        "ConfigRef primary config",
    )


def _normalized_candidate(workspace_root: Path, candidate: Path) -> Path:
    candidate = Path(candidate)
    if not candidate.is_absolute():
        candidate = workspace_root / candidate
    return _repository_path(
        workspace_root,
        candidate.relative_to(workspace_root),
        "discovery candidate",
    )


def _repository_path(
    workspace_root: Path,
    raw_path: str | Path | PurePosixPath,
    field_name: str,
) -> Path:
    relative = PurePosixPath(str(raw_path))
    if relative.is_absolute() or any(part in {"", ".."} for part in relative.parts):
        raise ConfigResolutionError(f"{field_name} must be repository-relative")
    candidate = workspace_root
    for part in relative.parts:
        if part == ".":
            continue
        candidate /= part
        if candidate.is_symlink():
            raise ConfigResolutionError(f"{field_name} must not traverse a symlink")
    try:
        candidate.relative_to(workspace_root)
    except ValueError as error:
        raise ConfigResolutionError(f"{field_name} escaped the workspace") from error
    return candidate


def _uses_composition(value: Any) -> bool:
    if isinstance(value, dict):
        if any(key in value for key in ("$include", "$extends", "$ref", "defaults")):
            return True
        return any(_uses_composition(item) for item in value.values())
    if isinstance(value, list):
        return any(_uses_composition(item) for item in value)
    if isinstance(value, str):
        return "${" in value and "}" in value
    return False


def _encoded_config(value: dict[str, Any]) -> value_pb2.EncodedValue:
    body = json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return value_pb2.EncodedValue(
        codec=CONFIG_CODEC,
        inline_bytes=body,
        media_type=CONFIG_MEDIA_TYPE,
        schema_uri=CONFIG_SCHEMA_URI,
    )
