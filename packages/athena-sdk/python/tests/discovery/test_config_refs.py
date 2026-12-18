from __future__ import annotations

import json
from pathlib import Path

from athena import ConfigRef
from athena._proto.discovery.v1 import discovery_pb2
from athena.discovery.config_refs import (
    CONFIG_CODEC,
    CONFIG_MEDIA_TYPE,
    CONFIG_SCHEMA_URI,
    resolve_block_configs,
)


def _registry(
    workspace: Path,
    *,
    config: discovery_pb2.ConfigRef | None,
) -> discovery_pb2.BlockRegistry:
    return discovery_pb2.BlockRegistry(
        registry_revision=2,
        blocks=[
            discovery_pb2.DiscoveredBlock(
                block_key="blocks/train.py:train",
                name="Train",
                config_ref=config,
                language="python",
            )
        ],
    )


def _decoded_config(entry: object) -> dict[str, object]:
    encoded = entry.config
    assert encoded.codec == CONFIG_CODEC
    assert encoded.media_type == CONFIG_MEDIA_TYPE
    assert encoded.schema_uri == CONFIG_SCHEMA_URI
    return json.loads(encoded.inline_bytes)


def test_block_without_config_ref_emits_empty_config(tmp_path: Path) -> None:
    entries, issues = resolve_block_configs(
        _registry(tmp_path, config=None),
        workspace_path=tmp_path,
        candidate_files=[],
    )

    assert issues == []
    assert len(entries) == 1
    assert entries[0].block_key == "blocks/train.py:train"
    assert not entries[0].is_composed
    assert _decoded_config(entries[0]) == {}


def test_hydra_config_ref_is_resolved_from_candidate_set(tmp_path: Path) -> None:
    config_dir = tmp_path / "conf"
    config_dir.mkdir()
    base = config_dir / "base.yaml"
    base.write_text("trainer:\n  epochs: 10\n", encoding="utf-8")
    primary = config_dir / "train.yaml"
    primary.write_text(
        "defaults:\n  - base\n  - _self_\ntrainer:\n  accelerator: gpu\n",
        encoding="utf-8",
    )
    config_ref = ConfigRef(
        search_path="conf",
        config_name="train",
        overrides=["trainer.epochs=20"],
    )

    entries, issues = resolve_block_configs(
        _registry(tmp_path, config=config_ref),
        workspace_path=tmp_path,
        candidate_files=[base, primary],
    )

    assert issues == []
    assert len(entries) == 1
    block_config_ref = _registry(tmp_path, config=config_ref).blocks[0].config_ref
    assert block_config_ref.search_path == "conf"
    assert block_config_ref.config_name == "train"
    assert list(block_config_ref.overrides) == ["trainer.epochs=20"]
    assert entries[0].is_composed
    assert _decoded_config(entries[0]) == {"trainer": {"accelerator": "gpu", "epochs": 20}}


def test_search_path_at_primary_directory_yields_flat_mapping(tmp_path: Path) -> None:
    config_dir = tmp_path / "conf" / "blocks"
    config_dir.mkdir(parents=True)
    primary = config_dir / "train.yaml"
    primary.write_text("epochs: 10\n", encoding="utf-8")

    entries, issues = resolve_block_configs(
        _registry(
            tmp_path,
            config=ConfigRef(search_path="conf/blocks", config_name="train"),
        ),
        workspace_path=tmp_path,
        candidate_files=[primary],
    )

    assert issues == []
    assert _decoded_config(entries[0]) == {"epochs": 10}


def test_directory_config_name_preserves_hydra_package(tmp_path: Path) -> None:
    config_dir = tmp_path / "conf" / "blocks"
    config_dir.mkdir(parents=True)
    primary = config_dir / "train.yaml"
    primary.write_text("epochs: 10\n", encoding="utf-8")

    entries, issues = resolve_block_configs(
        _registry(
            tmp_path,
            config=ConfigRef(search_path="conf", config_name="blocks/train"),
        ),
        workspace_path=tmp_path,
        candidate_files=[primary],
    )

    assert issues == []
    assert _decoded_config(entries[0]) == {"blocks": {"epochs": 10}}


def test_missing_config_is_a_structured_issue_not_scan_failure(
    tmp_path: Path,
) -> None:
    entries, issues = resolve_block_configs(
        _registry(
            tmp_path,
            config=ConfigRef(search_path="conf", config_name="missing"),
        ),
        workspace_path=tmp_path,
        candidate_files=[],
    )

    assert entries == []
    assert len(issues) == 1
    assert issues[0].stage == discovery_pb2.DISCOVERY_ISSUE_STAGE_CONFIG
    assert issues[0].severity == discovery_pb2.DISCOVERY_ISSUE_SEVERITY_WARNING
    assert issues[0].error_code == "config_resolution_failed"
    assert issues[0].block_key == "blocks/train.py:train"
    assert issues[0].recoverable
    assert issues[0].language == "python"
    assert issues[0].file == "conf/missing.yaml"
