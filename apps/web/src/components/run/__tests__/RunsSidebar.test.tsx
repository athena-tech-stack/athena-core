import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import {
  AgentAttachmentProvider,
  useAgentAttachments,
} from "@/context/AgentAttachmentContext";
import RunsSidebar from "../RunsSidebar";
import type { Run, RunStatus } from "@/types";
import { runColorForNumber } from "@/constants/runColors";

const mockUseRuns = vi.fn();
// Fixture Git commit identity.
const COMMIT_SHA = "ae12f868289be998c28cac1d66c982bfbd9cd036"; // pragma: allowlist secret

vi.mock("@/api/hooks", () => ({
  useRuns: (...args: unknown[]) => mockUseRuns(...args),
}));

const RUN_LABEL: Record<RunStatus, string> = {
  created: "Created",
  running: "Running",
  paused: "Paused",
  killing: "Killing",
  succeeded: "Succeeded",
  failed: "Failed",
  killed: "Killed",
};

function buildRunLifecycle(status: RunStatus): Run["lifecycle"] {
  return {
    display_status: status,
    display_label: RUN_LABEL[status],
    display_tone:
      status === "running"
        ? "active"
        : status === "paused" || status === "killing"
          ? "attention"
          : status === "succeeded"
            ? "success"
            : status === "failed"
              ? "error"
              : "muted",
    capabilities: {
      can_start: status === "created",
      can_pause: status === "running",
      can_resume: status === "paused",
      can_kill: status === "running" || status === "paused",
    },
    blocked_reason: null,
  };
}

function getRunRow(runName: string, runId: string): HTMLElement {
  const row = screen.getByText(runName).closest(`[data-run-id="${runId}"]`);
  if (!(row instanceof HTMLElement)) {
    throw new Error(`Expected run row for ${runId}`);
  }
  return row;
}

type TestDagSpec = {
  nodes: Array<{
    id: string;
    file_path: string;
    entrypoint: string;
    label: string;
    config?: unknown;
  }>;
  edges: [];
};

function buildRun(
  overrides: Omit<Partial<Run>, "launch_source"> & {
    id: string;
    created_at: string;
    dag_spec: TestDagSpec;
    branchName?: string | null;
    isDirty?: boolean;
  },
): Run {
  const {
    id,
    created_at,
    dag_spec,
    branchName = null,
    isDirty = false,
    ...rest
  } = overrides;
  const status = (overrides.status ?? "failed") as RunStatus;
  return {
    id,
    lab_id: "lab-1",
    launch_source: branchName
      ? {
          kind: "attachment",
          attachment_id: "attachment-1",
          workspace_id: "workspace-1",
          authoring_context_id: "context-1",
          repo_id: "github.com/acme/repo",
          repo_url: "https://github.com/acme/repo.git",
          branch_name: branchName,
          revision: isDirty
            ? {
                state: "preparing",
                observed_head_sha: "observed",
                is_dirty: true,
              }
            : {
                state: "published",
                commit_sha: COMMIT_SHA,
              },
        }
      : {
          kind: "published_ref",
          repo_id: "github.com/acme/repo",
          repo_url: "https://github.com/acme/repo.git",
          requested_ref: {
            kind: "commit",
            commit_sha: COMMIT_SHA,
          },
          commit_sha: COMMIT_SHA,
        },
    principal_user_id: "user-1",
    principal_display_name: null,
    name: "Test Run",
    run_number: 1,
    workflow_key: "workflows/test.py:run",
    node_count: dag_spec.nodes.length,
    status,
    is_terminal:
      status !== "created" &&
      status !== "running" &&
      status !== "paused" &&
      status !== "killing",
    started_at: null,
    completed_at: null,
    failure: null,
    created_at,
    graph: {
      nodes: dag_spec.nodes.map(({ id, file_path, entrypoint, label }) => ({
        id,
        file_path,
        entrypoint,
        label,
      })),
      edges: dag_spec.edges,
    },
    attempts: [],
    placement: null,
    held_nodes: null,
    pause_gate: null,
    lifecycle: buildRunLifecycle(status),
    ...rest,
  };
}

function AttachmentProbe() {
  const { attachments } = useAgentAttachments();
  return (
    <div>
      <div data-testid="attachment-count">{attachments.length}</div>
      {attachments
        .filter((attachment) => attachment.type === "run")
        .map((attachment) => (
          <div
            key={attachment.runId}
            data-testid={`run-attachment-${attachment.runId}`}
          >
            {attachment.runId}
          </div>
        ))}
    </div>
  );
}

function sidebarView(
  width = 320,
  overrides: Partial<Parameters<typeof RunsSidebar>[0]> = {},
) {
  return (
    <AgentAttachmentProvider sessionId="session-1" transcriptId="transcript-1">
      <RunsSidebar
        labId="lab-1"
        selectedRunId="run-session"
        eyeRunIds={new Set()}
        activeExclusive={null}
        onSelectRun={vi.fn()}
        onInteractRun={vi.fn()}
        onToggleEye={vi.fn()}
        onToggleExclusive={vi.fn()}
        width={width}
        onResizeStart={vi.fn()}
        {...overrides}
      />
      <AttachmentProbe />
    </AgentAttachmentProvider>
  );
}

function renderSidebar(
  width = 320,
  overrides: Partial<Parameters<typeof RunsSidebar>[0]> = {},
) {
  return render(sidebarView(width, overrides));
}

describe("RunsSidebar", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  beforeEach(() => {
    mockUseRuns.mockReturnValue({
      data: {
        pages: [
          {
            runs: [
              buildRun({
                id: "run-session",
                name: "Session Run",
                run_number: 2,
                branchName: "session/8524b764/athena-test-0011",
                created_at: "2026-03-22T09:02:00Z",
                dag_spec: {
                  nodes: [
                    { block_key: "a:b",
                      id: "n1",
                      file_path: "a",
                      entrypoint: "b",
                      label: "B",
                      config: {},
                    },
                  ],
                  edges: [],
                },
              }),
              buildRun({
                id: "run-main",
                name: "Main Run",
                run_number: 1,
                branchName: "main",
                created_at: "2026-03-22T09:00:00Z",
                dag_spec: {
                  nodes: [
                    { block_key: "a:b",
                      id: "n2",
                      file_path: "a",
                      entrypoint: "b",
                      label: "B",
                      config: {},
                    },
                  ],
                  edges: [],
                },
              }),
              buildRun({
                id: "run-sha",
                name: "Commit Run",
                run_number: 3,
                created_at: "2026-03-22T09:04:00Z",
                dag_spec: {
                  nodes: [
                    { block_key: "a:b",
                      id: "n3",
                      file_path: "a",
                      entrypoint: "b",
                      label: "B",
                      config: {},
                    },
                  ],
                  edges: [],
                },
              }),
              buildRun({
                id: "run-held-failure",
                name: "Held Failure",
                run_number: 4,
                status: "failed",
                branchName: "main",
                held_nodes: {
                  node_a: {
                    gate_id: "gate-1",
                    gate_name: "hold",
                    review_id: 'hold-1', held_at: "2026-03-22T09:05:00Z",
                  },
                },
                created_at: "2026-03-22T09:05:00Z",
                dag_spec: {
                  nodes: [
                    { block_key: "a:b",
                      id: "n4",
                      file_path: "a",
                      entrypoint: "b",
                      label: "B",
                      config: {},
                    },
                  ],
                  edges: [],
                },
              }),
            ],
          },
        ],
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
      fetchNextPage: vi.fn(),
      hasNextPage: false,
      isFetchingNextPage: false,
    });
  });

  it("renders branch labels and exact commit SHAs from the launch source", () => {
    renderSidebar();

    expect(screen.getByText("session/8524b")).toBeInTheDocument();
    expect(
      screen.queryByText("session/8524b764/athena-test-0011"),
    ).not.toBeInTheDocument();
    expect(screen.getAllByText("main")).toHaveLength(2);
    expect(screen.getByText("ae12f86")).toBeInTheDocument();
    expect(screen.getByLabelText(`Commit: ${COMMIT_SHA}`)).toHaveAttribute(
      "title", `Commit: ${COMMIT_SHA}`,
    );
    expect(screen.queryByText("detached")).not.toBeInTheDocument();
  });

  it("does not resolve a failed first read as an empty run list", async () => {
    const onAvailableRunIdsChange = vi.fn();
    const refetch = vi.fn();
    mockUseRuns.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
      fetchNextPage: vi.fn(),
      hasNextPage: false,
      isFetchingNextPage: false,
    });

    renderSidebar(320, { onAvailableRunIdsChange });

    expect(screen.getByText("Unable to load runs")).toBeInTheDocument();
    expect(screen.queryByText(/^No runs$/)).not.toBeInTheDocument();
    expect(onAvailableRunIdsChange).not.toHaveBeenCalled();
    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "Retry" }));
    expect(refetch).toHaveBeenCalledOnce();
  });

  it("observes the pagination sentinel when a hidden sidebar becomes visible", async () => {
    const fetchNextPage = vi.fn();
    const observers: Array<{
      callback: IntersectionObserverCallback;
      observer: IntersectionObserver;
      options?: IntersectionObserverInit;
    }> = [];
    class MockIntersectionObserver {
      constructor(
        callback: IntersectionObserverCallback,
        options?: IntersectionObserverInit,
      ) {
        observers.push({
          callback,
          observer: this as unknown as IntersectionObserver,
          options,
        });
      }

      observe = vi.fn();
      disconnect = vi.fn();
      unobserve = vi.fn();
      takeRecords = vi.fn(() => []);
    }
    vi.stubGlobal("IntersectionObserver", MockIntersectionObserver);
    mockUseRuns.mockReturnValue({
      data: {
        pages: [
          {
            runs: [
              buildRun({
                id: "run-session",
                name: "Session Run",
                run_number: 2,
                created_at: "2026-03-22T09:02:00Z",
                dag_spec: { nodes: [], edges: [] },
              }),
            ],
          },
        ],
      },
      isLoading: false,
      fetchNextPage,
      hasNextPage: true,
      isFetchingNextPage: false,
    });

    const view = renderSidebar(320, { hidden: true });
    expect(observers).toHaveLength(0);

    view.rerender(sidebarView(320, { hidden: false }));

    await waitFor(() => expect(observers).toHaveLength(1));
    const sentinel = screen.getByText("Scroll for more").parentElement;
    expect(sentinel).not.toBeNull();
    expect(observers[0].options?.root).toBe(sentinel?.parentElement);

    act(() => {
      observers[0].callback(
        [{ isIntersecting: true } as IntersectionObserverEntry],
        observers[0].observer,
      );
    });
    expect(fetchNextPage).toHaveBeenCalledOnce();
  });

  it("matches search against the full raw dedicated branch string", async () => {
    const user = userEvent.setup();
    renderSidebar();

    await user.type(
      screen.getByPlaceholderText("Search runs..."),
      "session/8524b764/athena-test-0011",
    );

    expect(screen.getByText("Session Run")).toBeInTheDocument();
    expect(screen.queryByText("Main Run")).not.toBeInTheDocument();
    expect(screen.queryByText("Commit Run")).not.toBeInTheDocument();
    expect(screen.getByText("session/8524b")).toBeInTheDocument();
  });

  it.each([COMMIT_SHA.slice(0, 7), COMMIT_SHA])("matches commit search %s", (query) => {
    renderSidebar();

    fireEvent.change(screen.getByPlaceholderText("Search runs..."), {
      target: { value: query },
    });

    expect(screen.getByText("Commit Run")).toBeInTheDocument();
    expect(screen.queryByText("Session Run")).not.toBeInTheDocument();
    expect(screen.queryByText("Main Run")).not.toBeInTheDocument();
  });

  it("matches the canonical visible run label, including Run and #number", async () => {
    const user = userEvent.setup();
    mockUseRuns.mockReturnValue({
      data: {
        pages: [
          {
            runs: [
              buildRun({
                id: "run-unnamed",
                name: null,
                run_number: 52,
                workflow_key: "workflows/alpha.py:execute",
                created_at: "2026-03-22T09:10:00Z",
                dag_spec: { nodes: [], edges: [] },
              }),
              buildRun({
                id: "run-named",
                name: "Evaluation",
                run_number: 53,
                workflow_key: "workflows/evaluation.py:execute",
                created_at: "2026-03-22T09:11:00Z",
                dag_spec: { nodes: [], edges: [] },
              }),
            ],
          },
        ],
      },
      isLoading: false,
      fetchNextPage: vi.fn(),
      hasNextPage: false,
      isFetchingNextPage: false,
    });
    renderSidebar();

    const search = screen.getByPlaceholderText("Search runs...");
    await user.type(search, "Run");
    expect(
      document.querySelector('[data-run-id="run-unnamed"]'),
    ).toBeInTheDocument();
    expect(
      document.querySelector('[data-run-id="run-named"]'),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Clear search" }));
    await user.type(search, "#52");
    expect(
      document.querySelector('[data-run-id="run-unnamed"]'),
    ).toBeInTheDocument();
    expect(
      document.querySelector('[data-run-id="run-named"]'),
    ).not.toBeInTheDocument();
  });

  it("truncates long run titles instead of letting them wrap", () => {
    const longName =
      "Brain Imaging Posterior Sampling - Tar Archive Fix with an extremely long suffix";
    mockUseRuns.mockReturnValue({
      data: {
        pages: [
          {
            runs: [
              buildRun({
                id: "run-long",
                name: longName,
                run_number: 25,
                created_at: "2026-03-22T09:06:00Z",
                dag_spec: {
                  nodes: [
                    { block_key: "a:b",
                      id: "n5",
                      file_path: "a",
                      entrypoint: "b",
                      label: "B",
                      config: {},
                    },
                  ],
                  edges: [],
                },
              }),
            ],
          },
        ],
      },
      isLoading: false,
      fetchNextPage: vi.fn(),
      hasNextPage: false,
      isFetchingNextPage: false,
    });

    renderSidebar(220);

    const title = screen.getByTitle(`#25 · ${longName}`);
    expect(title).toHaveClass("block");
    expect(title).toHaveClass("truncate");
  });

  it("renders failed status even when stale held metadata exists", () => {
    renderSidebar();

    const row = screen
      .getByText("Held Failure")
      .closest('[data-run-id="run-held-failure"]');
    const dot = row?.querySelector(".w-2.h-2");

    expect(dot).toBeInTheDocument();
    expect(dot).toHaveClass("bg-error");
    expect(dot).not.toHaveClass("bg-amber-400");
  });

  it("renders failed launch preparation without a dirty-worktree marker", () => {
    mockUseRuns.mockReturnValue({
      data: {
        pages: [
          {
            runs: [
              buildRun({
                id: "run-preparation-failed",
                name: "Preparation Failure",
                run_number: 5,
                status: "failed",
                branchName: "main",
                isDirty: true,
                node_count: null,
                graph: null,
                failure: {
                  kind: "conflict",
                  code: "run_preparation_failed",
                  message: "Publish-and-Run preparation failed with HTTP 409",
                  retryable: false,
                  certainty: "known",
                },
                created_at: "2026-03-22T09:06:00Z",
                dag_spec: { nodes: [], edges: [] },
              }),
            ],
          },
        ],
      },
      isLoading: false,
      fetchNextPage: vi.fn(),
      hasNextPage: false,
      isFetchingNextPage: false,
    });

    renderSidebar();

    const row = getRunRow("Preparation Failure", "run-preparation-failed");
    expect(within(row).getByText("Preparation failed")).toBeInTheDocument();
    expect(within(row).getByText("main")).toBeInTheDocument();
    expect(within(row).queryByText("*")).not.toBeInTheDocument();
    expect(
      within(row).queryByTitle("Ran with uncommitted changes"),
    ).not.toBeInTheDocument();
  });

  it("shift-click attaches a run to agent instead of selecting it", async () => {
    const onSelectRun = vi.fn();
    const onInteractRun = vi.fn();
    const onToggleEye = vi.fn();
    renderSidebar(320, { onSelectRun, onInteractRun, onToggleEye });

    const row = screen
      .getByText("Session Run")
      .closest('[data-run-id="run-session"]');
    expect(row).toBeTruthy();

    fireEvent.click(row!, { shiftKey: true });

    expect(onSelectRun).not.toHaveBeenCalled();
    expect(onInteractRun).not.toHaveBeenCalled();
    expect(onToggleEye).not.toHaveBeenCalled();
    expect(screen.getByTestId("attachment-count")).toHaveTextContent("1");
    expect(screen.getByTestId("run-attachment-run-session")).toHaveTextContent(
      "run-session",
    );
  });

  it.each(["metaKey", "ctrlKey"])("%s-click on the eye forwards comparison modifiers without attaching or selecting the run", (modifier) => {
    const onToggleEye = vi.fn();
    const onInteractRun = vi.fn();
    renderSidebar(320, { onToggleEye, onInteractRun });

    const row = getRunRow("Session Run", "run-session");

    fireEvent.click(
      within(row).getByTitle(/Inspectors \(Cmd\/Ctrl\+click/),
      { [modifier]: true, shiftKey: true },
    );

    expect(onToggleEye).toHaveBeenCalledWith("run-session", expect.objectContaining({
      [modifier]: true,
      shiftKey: true,
      orderedRunIds: ["run-session", "run-main", "run-sha", "run-held-failure"],
    }));
    expect(onInteractRun).not.toHaveBeenCalled();
    expect(screen.getByTestId("attachment-count")).toHaveTextContent("0");
  });

  it("shift-clicking a row attaches to agent even with an active inspector comparison", () => {
    const onToggleEye = vi.fn();
    const onInteractRun = vi.fn();
    renderSidebar(320, {
      eyeRunIds: new Set(["run-other"]),
      onToggleEye,
      onInteractRun,
    });

    const row = getRunRow("Session Run", "run-session");
    fireEvent.click(row, { shiftKey: true });

    expect(onToggleEye).not.toHaveBeenCalled();
    expect(onInteractRun).not.toHaveBeenCalled();
    expect(screen.getByTestId("attachment-count")).toHaveTextContent("1");
  });

  it("uses the canonical Run number color for an active inspector", () => {
    renderSidebar(320, { eyeRunIds: new Set(["run-session"]) });

    const row = getRunRow("Session Run", "run-session");
    expect(
      within(row).getByTitle(/Inspectors \(Cmd\/Ctrl\+click/),
    ).toHaveStyle({ color: runColorForNumber(2) });
  });

  it("forwards ctrl-click interactions for multi-select handling", async () => {
    const onInteractRun = vi.fn();
    renderSidebar(320, { onInteractRun });

    const row = screen
      .getByText("Session Run")
      .closest('[data-run-id="run-session"]');
    expect(row).toBeTruthy();

    fireEvent.click(row!, { ctrlKey: true });

    expect(onInteractRun).toHaveBeenCalledWith(
      "run-session",
      expect.objectContaining({
        shiftKey: false,
        ctrlKey: true,
        metaKey: false,
      }),
    );
  });

  it("renders a selected fallback run row in all-runs mode when it is not in the loaded page", () => {
    renderSidebar(320, {
      scope: "all",
      selectedRunId: "run-offpage",
      selectedRunFallback: buildRun({
        id: "run-offpage",
        name: "Off Page Run",
        run_number: 99,
        created_at: "2026-03-22T09:07:00Z",
        dag_spec: {
          nodes: [
            { block_key: "a:b",
              id: "n6",
              file_path: "a",
              entrypoint: "b",
              label: "B",
              config: {},
            },
          ],
          edges: [],
        },
      }),
    });

    expect(screen.getByText("Off Page Run")).toBeInTheDocument();
  });
});
