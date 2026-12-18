"""Public discovery package boundary."""

import importlib.util

import athena.discovery as discovery


def test_scanner_is_not_part_of_the_public_discovery_api() -> None:
    assert discovery.__all__ == [
        "BlockInput",
        "BlockRegistry",
        "DiscoveredBlock",
        "DiscoveredWorkflow",
    ]
    assert not hasattr(discovery, "WorkspaceScanner")
    assert not hasattr(discovery, "scan_workspace")
    assert importlib.util.find_spec("athena.discovery.scanner") is None
