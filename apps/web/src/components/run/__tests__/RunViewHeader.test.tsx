import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import type { Run } from "@/types";
import RunViewHeader from "../RunViewHeader";

vi.mock("@/components/ConnectionStatusIndicator", () => ({
  ConnectionStatusIndicator: () => null,
}));

function run(name: string | null): Run {
  return {
    id: "run-1",
    lab_id: "lab-1",
    run_number: 17,
    name,
    workflow_key: "workflows/example.py:run",
    status: "succeeded",
    is_terminal: true,
    node_count: 0,
    created_at: "2026-08-01T00:00:00Z",
    started_at: null,
    completed_at: null,
    failure: null,
    principal_user_id: "user-1",
    principal_display_name: null,
    launch_session_id: "session-1",
    launch_source: {
      kind: "published_ref",
      repo_id: "github.com/acme/example",
      repo_url: "https://github.com/acme/example.git",
      requested_ref: { kind: "branch", branch_name: "main" },
      commit_sha: "abc123",
    },
    graph: { nodes: [], edges: [] },
    attempts: [],
    placement: null,
    held_nodes: null,
    pause_gate: null,
    lifecycle: {
      display_status: "succeeded",
      display_label: "Succeeded",
      display_tone: "success",
      capabilities: {
        can_start: false,
        can_pause: false,
        can_resume: false,
        can_kill: false,
      },
      blocked_reason: null,
    },
  };
}

function renderHeader(runValue: Run) {
  return render(
    <RunViewHeader
      run={runValue}
      rightOffset={0}
      placementLabel={null}
      onOpenBranch={vi.fn()}
      effectiveRunListMode="all"
      canStart={false}
      canPause={false}
      canResume={false}
      canKill={false}
      hasBranchProvenance
      startPending={false}
      pausePending={false}
      resumePending={false}
      killPending={false}
      onStart={vi.fn()}
      onPause={vi.fn()}
      onResume={vi.fn()}
      onKill={vi.fn()}
    />,
  );
}

describe("RunViewHeader", () => {
  it("shows the projected principal name", () => {
    renderHeader({ ...run(null), principal_display_name: "JJ" });
    expect(screen.getByText("JJ")).toBeInTheDocument();
    expect(screen.queryByText("user-1")).not.toBeInTheDocument();
  });

  it("keeps deleted-principal history readable", () => {
    renderHeader({ ...run(null), principal_user_id: null });
    expect(screen.getByText("Deleted user")).toBeInTheDocument();
  });

  it("uses the canonical title fallback for whitespace-only names", () => {
    renderHeader(run("   "));

    expect(screen.getByTitle("#17 · Run")).toBeInTheDocument();
  });

  it("copies the projected error for a failed run", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: { writeText },
    });
    const failedRun = run("Failed run");
    failedRun.status = "failed";
    failedRun.lifecycle.display_status = "failed";
    failedRun.lifecycle.display_label = "Failed";
    failedRun.lifecycle.display_tone = "error";
    failedRun.failure = {
      kind: "internal",
      code: "runtime_call_failed",
      message: "Runtime call failed",
      retryable: false,
      certainty: "known",
    };

    renderHeader(failedRun);
    const copyButton = screen.getByRole("button", { name: "Copy run error" });
    await user.click(copyButton);

    expect(writeText).toHaveBeenCalledWith("Runtime call failed");
    expect(copyButton).toHaveAttribute("title", "Run error copied");
    expect(screen.getByRole("status")).toHaveTextContent("Run error copied");
  });
});
