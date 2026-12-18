import type { ComponentProps, ReactNode } from "react";
import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import RunCanvasPane from "../RunCanvasPane";
import type { Gate, Run } from "@/types";

vi.mock("@/components/dag/DagCanvas", () => ({
  default: () => <div data-testid="dag-canvas" />,
}));

vi.mock("@/components/ErrorBoundary", () => ({
  ErrorBoundary: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

vi.mock("@/components/run/InspectorOverlay", () => ({
  default: ({
    runIds,
    visible,
    attachmentId,
    attachmentIds,
    attachmentSourceLoading,
    attachmentSourceError,
    onRetryAttachmentSource,
  }: {
    runIds?: string[];
    visible?: boolean;
    attachmentId?: string | null;
    attachmentIds?: string[] | null;
    attachmentSourceLoading?: boolean;
    attachmentSourceError?: boolean;
    onRetryAttachmentSource?: () => void;
  }) => (
    <div
      hidden={!visible}
      data-testid="inspector-overlay"
      data-run-ids={runIds?.join(",") ?? ""}
      data-attachment-id={attachmentId ?? ""}
      data-attachment-ids={attachmentIds?.join(",") ?? ""}
      data-attachment-source-loading={String(attachmentSourceLoading ?? false)}
      data-attachment-source-error={String(attachmentSourceError ?? false)}
      onClick={onRetryAttachmentSource}
    />
  ),
}));

vi.mock("@/api/hooks", () => ({
  gateMutationIntent: vi.fn(),
  useGateInspect: () => ({ data: undefined, isPending: false, isError: false, refetch: vi.fn() }),
  useSetGateBudget: () => ({ mutate: vi.fn() }),
  usePendingGateBudgetIds: () => [],
  useGateFirings: () => ({ data: { pages: [] }, isLoading: false, isError: false, hasNextPage: false }),
}));

vi.mock("@/components/run/RunArtifactsPopup", () => ({
  default: () => null,
}));

vi.mock("@/components/run/RunEventsPopup", () => ({
  default: () => null,
}));

vi.mock("@/utils/runInspect", () => ({
  getRunInspectDagSpec: () => undefined,
}));

const run = {
  id: "run-1",
  lab_id: "lab-1",
  launch_source: {
    kind: "attachment",
    attachment_id: "attachment-1",
    workspace_id: "workspace-1",
    authoring_context_id: "context-1",
    repo_id: "github.com/acme/repo",
    repo_url: "https://github.com/acme/repo.git",
    branch_name: "main",
    revision: {
      state: "published",
      commit_sha: "commit-1",
    },
  },
  principal_user_id: "user-1",
  principal_display_name: null,
  name: "Run 1",
  run_number: 1,
  workflow_key: "workflows/test.py:run",
  node_count: 1,
  status: "created",
  is_terminal: false,
  started_at: null,
  completed_at: null,
  failure: null,
  created_at: "2026-06-24T00:00:00Z",
  lifecycle: {
    status_label: "Created",
    placement_state: null,
    branch_status: null,
    can_start: true,
    can_pause: false,
    can_resume: false,
    can_kill: false,
    can_delete: true,
  },
  graph: { nodes: [], edges: [] },
  attempts: [],
  placement: null,
  held_nodes: null,
  pause_gate: null,
} as Run;

describe("RunCanvasPane", () => {
  it.each(["selected", "linked"])("resets a %s gate when switching to another cached run", (selection) => {
    function gates(runId: string): Gate[] {
      return ["first", "second"].map((name) => ({
        id: `${runId}-${name}`,
        run_id: runId,
        name: `${runId} ${name}`,
        description: null,
        predicate_kind: "run_status",
        predicate_summary: "run failed",
        actions: [{ action: "pause", action_params: {} }],
        budget: 1,
        source: "runtime",
        active_from_sequence: "1",
        retired_from_sequence: null,
        created_at: "2026-11-18T00:00:00Z",
        updated_at: "2026-11-18T00:00:00Z",
      }));
    }
    const props: ComponentProps<typeof RunCanvasPane> = {
      labId: "lab-1",
      selectedRunId: run.id,
      run,
      runLoading: false,
      runReadFailed: false,
      awaitingAutoSelection: false,
      runInspect: undefined,
      overlay: { run_id: run.id, gates: gates(run.id) },
      artifacts: undefined,
      events: [],
      eventsLoading: false,
      overlayType: "gates",
      eyeRunIds: new Set(),
      activeExclusive: {
        type: "gates", runId: run.id,
        ...(selection === "linked" ? { openRequest: { version: 1, runId: run.id, artifactId: null, gateId: "run-1-second" } } : {}),
      },
      rightOffset: 0,
      sidebarWidth: 0,
      isTerminalRun: false,
      hasNextPage: false,
      isFetchingNextPage: false,
      onLoadMore: vi.fn(),
      onRetryRun: vi.fn(),
      onNavigateToRun: vi.fn(),
      onOpenArtifact: vi.fn(),
    };
    const { rerender } = render(<RunCanvasPane {...props} />);
    if (selection === "selected") fireEvent.click(screen.getByText("run-1 second"));
    expect(screen.getByRole("main", { name: "Selected gate" })).toHaveTextContent("run-1 second");

    // A refreshed overlay for the same run must retain the user's selection.
    rerender(<RunCanvasPane {...props} overlay={{ run_id: run.id, gates: gates(run.id) }} />);
    expect(screen.getByRole("main", { name: "Selected gate" })).toHaveTextContent("run-1 second");

    // Closing and reopening gates on the same run retains the selected gate.
    rerender(<RunCanvasPane {...props} overlayType={null} activeExclusive={null} />);
    expect(screen.queryByRole("main", { name: "Selected gate" })).not.toBeInTheDocument();
    rerender(<RunCanvasPane {...props} activeExclusive={{ type: "gates", runId: run.id }} />);
    expect(screen.getByRole("main", { name: "Selected gate" })).toHaveTextContent("run-1 second");

    if (selection === "linked") {
      fireEvent.click(screen.getByText("run-1 first"));
      rerender(<RunCanvasPane {...props} activeExclusive={{
        type: "gates", runId: run.id,
        openRequest: { version: 2, runId: run.id, artifactId: null, gateId: "run-1-second" },
      }} />);
      expect(screen.getByRole("main", { name: "Selected gate" })).toHaveTextContent("run-1 second");
    }

    const nextProps = {
      ...props,
      selectedRunId: "run-2",
      run: { ...run, id: "run-2" },
      overlay: { run_id: "run-2", gates: gates("run-2") },
      activeExclusive: { type: "gates" as const, runId: "run-2" },
    };
    // Cached runs switch directly, without a loading frame unmounting the popup.
    rerender(<RunCanvasPane {...nextProps} />);
    expect(screen.getByRole("main", { name: "Selected gate" })).toHaveTextContent("run-2 first");
    expect(screen.queryByText("Gate unavailable")).not.toBeInTheDocument();

    fireEvent.click(screen.getByText("run-2 second"));
    rerender(<RunCanvasPane {...props} activeExclusive={{ type: "gates", runId: run.id }} overlay={{ run_id: run.id, gates: [] }} />);
    expect(screen.getByRole("heading", { name: "No gates configured" })).toBeInTheDocument();
  });

  it("retains the inspector across eye toggles and run loading, but releases it on lab change or exit", () => {
    const props: ComponentProps<typeof RunCanvasPane> = {
      labId: "lab-1",
      selectedRunId: "run-1",
      run,
      runLoading: false,
      runReadFailed: false,
      awaitingAutoSelection: false,
      runInspect: undefined,
      overlay: undefined,
      artifacts: undefined,
      events: [],
      eventsLoading: false,
      overlayType: "inspectors",
      eyeRunIds: new Set(["run-1"]),
      activeExclusive: null,
      rightOffset: 0,
      sidebarWidth: 0,
      isTerminalRun: false,
      hasNextPage: false,
      isFetchingNextPage: false,
      onLoadMore: vi.fn(),
      onRetryRun: vi.fn(),
      onNavigateToRun: vi.fn(),
      onOpenArtifact: vi.fn(),
    };
    const { rerender, unmount } = render(<RunCanvasPane {...props} overlayType={null} eyeRunIds={new Set()} />);
    expect(screen.queryByTestId("inspector-overlay")).not.toBeInTheDocument();
    rerender(<RunCanvasPane {...props} />);
    const inspectorOverlay = screen.getByTestId("inspector-overlay");
    expect(inspectorOverlay).toBeVisible();
    rerender(<RunCanvasPane {...props} overlayType={null} eyeRunIds={new Set()} />);
    expect(screen.getByTestId("inspector-overlay")).toBe(inspectorOverlay);
    expect(inspectorOverlay).not.toBeVisible();
    expect(inspectorOverlay).toHaveAttribute("data-run-ids", "run-1");
    rerender(<RunCanvasPane {...props} />);
    expect(screen.getByTestId("inspector-overlay")).toBe(inspectorOverlay);
    expect(inspectorOverlay).toBeVisible();


    const nextEyeRunIds = new Set(["run-2"]);
    rerender(<RunCanvasPane {...props} selectedRunId="run-2" eyeRunIds={nextEyeRunIds} runLoading />);
    expect(screen.getByTestId("inspector-overlay")).toBe(inspectorOverlay);
    expect(inspectorOverlay).toHaveAttribute("data-run-ids", "run-2");

    rerender(<RunCanvasPane {...props} selectedRunId="run-2" eyeRunIds={nextEyeRunIds} />);
    expect(screen.getByTestId("inspector-overlay")).toBe(inspectorOverlay);

    rerender(<RunCanvasPane {...props} selectedRunId="run-2" eyeRunIds={nextEyeRunIds} run={{ ...run, id: "run-2" }} />);
    expect(screen.getByTestId("inspector-overlay")).toBe(inspectorOverlay);
    rerender(<RunCanvasPane {...props} labId="lab-2" overlayType={null} eyeRunIds={new Set()} />);
    expect(screen.queryByTestId("inspector-overlay")).not.toBeInTheDocument();
    rerender(<RunCanvasPane {...props} labId="lab-2" />);
    expect(screen.getByTestId("inspector-overlay")).not.toBe(inspectorOverlay);
    unmount();
    expect(screen.queryByTestId("inspector-overlay")).not.toBeInTheDocument();
  });

  it.each(["gates", "artifacts", "events"] as const)(
    "shows run loading instead of the %s backdrop while switching runs",
    (overlayType) => {
      const props: ComponentProps<typeof RunCanvasPane> = {
        labId: "lab-1",
        selectedRunId: "run-1",
        run,
        runLoading: false,
        runReadFailed: false,
        awaitingAutoSelection: false,
        runInspect: undefined,
        overlay: undefined,
        artifacts: undefined,
        events: [],
        eventsLoading: false,
        overlayType,
        eyeRunIds: new Set(),
        activeExclusive: { type: overlayType, runId: "run-1" },
        rightOffset: 0,
        sidebarWidth: 0,
        isTerminalRun: false,
        hasNextPage: false,
        isFetchingNextPage: false,
        onLoadMore: vi.fn(),
        onRetryRun: vi.fn(),
        onNavigateToRun: vi.fn(),
        onOpenArtifact: vi.fn(),
      };
      const { container, rerender } = render(<RunCanvasPane {...props} />);
      expect(container.querySelector('[data-run-overlay-active="true"]')).not.toBeNull();

      rerender(<RunCanvasPane {...props} selectedRunId="run-2" runLoading />);
      expect(screen.getByRole("status", { name: "Loading run" })).toBeInTheDocument();
      expect(container.querySelector('[data-run-overlay-active="true"]')).toBeNull();
    },
  );

  it("contains canvas overlays below the sibling session drawer", () => {
    render(
      <RunCanvasPane
        labId="lab-1"
        selectedRunId="run-1"
        run={run}
        runLoading={false}
        runReadFailed={false}
        awaitingAutoSelection={false}
        runInspect={undefined}
        overlay={undefined}
        artifacts={undefined}
        events={[]}
        eventsLoading={false}
        overlayType={null}
        eyeRunIds={new Set()}
        activeExclusive={null}
        rightOffset={0}
        sidebarWidth={0}
        isTerminalRun={false}
        hasNextPage={false}
        isFetchingNextPage={false}
        onLoadMore={vi.fn()}
        onRetryRun={vi.fn()}
        onNavigateToRun={vi.fn()}
      />,
    );

    expect(screen.getByTestId("dag-canvas").parentElement).toHaveClass(
      "isolate",
    );
  });

  it("does not bind a historical run overlay to its private source attachment", () => {
    render(
      <RunCanvasPane
        labId="lab-1"
        selectedRunId="run-1"
        run={run}
        runLoading={false}
        runReadFailed={false}
        awaitingAutoSelection={false}
        runInspect={undefined}
        overlay={undefined}
        artifacts={undefined}
        events={[]}
        eventsLoading={false}
        overlayType="inspectors"
        eyeRunIds={new Set(["run-1"])}
        activeExclusive={null}
        rightOffset={0}
        sidebarWidth={0}
        isTerminalRun={false}
        hasNextPage={false}
        isFetchingNextPage={false}
        onLoadMore={vi.fn()}
        onRetryRun={vi.fn()}
        onNavigateToRun={vi.fn()}
      />,
    );

    expect(screen.getByTestId("inspector-overlay")).toHaveAttribute(
      "data-attachment-id",
      "",
    );
  });

  it("passes the active caller Session attachment collection into inspectors", () => {
    const onRetryAttachmentSource = vi.fn();
    render(
      <RunCanvasPane
        labId="lab-1"
        selectedRunId="run-1"
        run={run}
        runLoading={false}
        runReadFailed={false}
        awaitingAutoSelection={false}
        runInspect={undefined}
        overlay={undefined}
        artifacts={undefined}
        events={[]}
        eventsLoading={false}
        overlayType="inspectors"
        eyeRunIds={new Set(["run-1"])}
        activeExclusive={null}
        rightOffset={0}
        sidebarWidth={0}
        isTerminalRun={false}
        inspectorAttachmentIds={["attachment-a", "attachment-b"]}
        inspectorAttachmentSourceLoading
        inspectorAttachmentSourceError
        onRetryInspectorAttachmentSource={onRetryAttachmentSource}
        hasNextPage={false}
        isFetchingNextPage={false}
        onLoadMore={vi.fn()}
        onRetryRun={vi.fn()}
        onNavigateToRun={vi.fn()}
      />,
    );

    expect(screen.getByTestId("inspector-overlay")).toHaveAttribute(
      "data-attachment-ids",
      "attachment-a,attachment-b",
    );
    expect(screen.getByTestId("inspector-overlay")).toHaveAttribute(
      "data-attachment-source-loading",
      "true",
    );
    expect(screen.getByTestId("inspector-overlay")).toHaveAttribute(
      "data-attachment-source-error",
      "true",
    );
    fireEvent.click(screen.getByTestId("inspector-overlay"));
    expect(onRetryAttachmentSource).toHaveBeenCalledOnce();
  });

  it("waits for the selected run instead of rendering a different run during a selection change", () => {
    render(
      <RunCanvasPane
        labId="lab-1"
        selectedRunId="run-2"
        run={run}
        runLoading={false}
        runReadFailed={false}
        awaitingAutoSelection={false}
        runInspect={undefined}
        overlay={undefined}
        artifacts={undefined}
        events={[]}
        eventsLoading={false}
        overlayType={null}
        eyeRunIds={new Set()}
        activeExclusive={null}
        rightOffset={0}
        sidebarWidth={0}
        isTerminalRun={false}
        hasNextPage={false}
        isFetchingNextPage={false}
        onLoadMore={vi.fn()}
        onRetryRun={vi.fn()}
        onNavigateToRun={vi.fn()}
      />,
    );

    expect(
      screen.getByRole("status", { name: "Loading run" }),
    ).toBeInTheDocument();
    expect(screen.queryByTestId("dag-canvas")).not.toBeInTheDocument();
  });

  it("surfaces a run query failure and retries it", () => {
    const onRetryRun = vi.fn();
    render(
      <RunCanvasPane
        labId="lab-1"
        selectedRunId="run-1"
        run={undefined}
        runLoading={false}
        runReadFailed
        awaitingAutoSelection={false}
        runInspect={undefined}
        overlay={undefined}
        artifacts={undefined}
        events={[]}
        eventsLoading={false}
        overlayType={null}
        eyeRunIds={new Set()}
        activeExclusive={null}
        rightOffset={0}
        sidebarWidth={0}
        isTerminalRun={false}
        hasNextPage={false}
        isFetchingNextPage={false}
        onLoadMore={vi.fn()}
        onRetryRun={onRetryRun}
        onNavigateToRun={vi.fn()}
        onOpenArtifact={vi.fn()}
      />,
    );

    expect(
      screen.getByRole("heading", { name: "Could not load run" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Run details could not be loaded."),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("status", { name: "Loading run" }),
    ).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetryRun).toHaveBeenCalledOnce();
  });

  it("distinguishes preparation from a failed pre-execution launch", () => {
    const props = {
      labId: "lab-1",
      selectedRunId: "run-1",
      run: {
        ...run,
        status: "preparing",
        node_count: null,
        graph: null,
      } as Run,
      runLoading: false,
      runReadFailed: false,
      awaitingAutoSelection: false,
      runInspect: undefined,
      overlay: undefined,
      artifacts: undefined,
      events: [],
      eventsLoading: false,
      overlayType: null,
      eyeRunIds: new Set(),
      activeExclusive: null,
      rightOffset: 0,
      sidebarWidth: 0,
      isTerminalRun: false,
      hasNextPage: false,
      isFetchingNextPage: false,
      onLoadMore: vi.fn(),
      onRetryRun: vi.fn(),
      onNavigateToRun: vi.fn(),
    } satisfies ComponentProps<typeof RunCanvasPane>;
    const { rerender } = render(<RunCanvasPane {...props} />);
    expect(
      screen.getByRole("heading", { name: "Preparing graph" }),
    ).toBeInTheDocument();

    rerender(
      <RunCanvasPane
        {...props}
        run={{
          ...run,
          status: "failed",
          node_count: null,
          graph: null,
          is_terminal: true,
          failure: {
            kind: "conflict",
            code: "git_commit_stage_failed",
            message:
              "Publish-and-Run preparation failed: index.lock already exists [code: git_commit_stage_failed; retryable: no]",
            retryable: false,
            certainty: "known",
          },
        }}
        isTerminalRun
      />,
    );
    expect(
      screen.getByRole("heading", { name: "Run preparation failed" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "Publish-and-Run preparation failed: index.lock already exists [code: git_commit_stage_failed; retryable: no]",
      ),
    ).toHaveClass(
      "inline-block",
      "max-w-2xl",
      "whitespace-pre-wrap",
      "break-words",
    );

    rerender(
      <RunCanvasPane
        {...props}
        run={{
          ...run,
          status: "failed",
          node_count: null,
          graph: null,
          is_terminal: true,
          started_at: "2026-06-24T00:01:00Z",
          failure: {
            kind: "internal",
            code: "run_failed",
            message: "Execution failed before the graph could be recovered",
            retryable: false,
            certainty: "known",
          },
        }}
        isTerminalRun
      />,
    );
    expect(
      screen.getByRole("heading", { name: "Execution plan unavailable" }),
    ).toBeInTheDocument();
  });
});
