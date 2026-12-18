"""Explicit assignment fixtures; production visibility is selected by Rust."""

from athena_runtime_worker._generated_tool_catalog import TOOL_RECORDS
from athena_runtime_worker._pb import pb


def sampled_tools(*deferred_ids: str) -> list[pb.SelectedTool]:
    return [
        pb.SelectedTool(tool_id=record["tool_id"], revision=record["revision"])
        for record in TOOL_RECORDS
        if "session_agent" in record["surfaces"]
        and (record["exposure"] == "stable" or record["tool_id"] in deferred_ids)
    ]
