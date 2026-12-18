import { LabTabPanel } from "@/pages/lab/LabTabPanel";
import { defaultExecutionPolicies } from '@/test/runPolicies'
import { useLayoutEffect, useState, type ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";

import RunViewComponent from "../RunView";
import type { RunOpenRequest, RunOpenOptions } from "@/pages/lab/runsViewSurface";
import { GrpcWebError } from "@/api/grpcWeb";
import { runKeys } from "@/api/queryKeys";
import type { LabRunRemovalEvent } from "@/hooks/useLabEvents";
import type { AgentSurfaceTarget, Run, RunInspect, RunStatus, SessionSurfaceTarget } from "@/types";

// Unit fixture for the navigation-owner boundary. Surface ownership and stale
// completion rejection are exercised by useLabPageSurfaceState tests.
function RunView(props: Omit<Parameters<typeof RunViewComponent>[0], 'beginRunNavigation' | 'onRunSelected'> & {
  onRunSelected?: (runId: string | null, options?: RunOpenOptions) => void
}) {
  const [request, setRequest] = useState<RunOpenRequest | null>(null)
  return <RunViewComponent {...props} runOpenRequest={props.runOpenRequest ?? request}
    beginRunNavigation={() => (runId, options) => {
      const { artifactId, ...scope } = options ?? {}
      props.onRunSelected?.(runId, scope)
      setRequest(previous => ({ version: (previous?.version ?? 0) + 1, runId, artifactId: artifactId ?? null }))
      return true
    }} />
}

const mockSetActiveRunIds = vi.fn();
const mockStartMutate = vi.fn();
const mockPauseMutate = vi.fn();
const mockResumeMutate = vi.fn();
const mockResumeMutateAsync = vi.fn();
const mockKillMutate = vi.fn();
const mockRunRefetch = vi.fn();
const mockEventsRefetch = vi.fn();
const mockUseRunsByIds = vi.fn();
const mockDeleteRunMutateAsync = vi.fn();
const mockBulkDeleteRunsMutateAsync = vi.fn();
const mockUseRuns = vi.fn();
const localStorageMock = {
  getItem: vi.fn(() => null),
  setItem: vi.fn(),
  removeItem: vi.fn(),
  clear: vi.fn(),
};

let mockRunStatus: RunStatus = "created";
let mockPauseSchema: Run["pause_input_schema_json"] = null;
let mockReviewId = "pause-1";
let mockRunName = "Test Run";
let mockRunErrorMessage: string | null = null;
let mockRunProfileYaml: string | null = null;
let mockEffectivePoliciesYaml: string | null = null;
let mockSidebarAvailableRunIds = ["run-1", "run-2"];
let mockSidebarAutoResolve = true;
let mockAllRunsTotal: number | undefined = 0;
let mockAllRunsPresenceLoading = false;
let mockAllRunsPresenceError = false;
let mockRunListDataAvailable = true;
let mockRunListLoading = false;
let mockRunListError = false;
let mockEventsDataAvailable = true;
let mockEventsError = false;
const mockRunListRefetch = vi.fn();
const mockRunLaunchSessionIds = new Map<string, string | null>();
const mockArtifactRunIds = new Map<string, string | null>();
const mockRunQueryErrorIds = new Set<string>();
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

vi.stubGlobal("localStorage", localStorageMock);

function buildRun(status: RunStatus, overrides: Partial<Run> = {}): Run {
  const graph = {
    nodes: [
      { block_key: "workflow.block:block-1",
        id: "node-1",
        file_path: "workflow.block",
        entrypoint: "block-1",
        label: "Block 1",
      },
    ],
    edges: [],
  };
  return {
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
    launch_session_id: "origin-session",
    principal_user_id: "user-1",
    principal_display_name: null,
    name: mockRunName,
    run_number: 7,
    workflow_key: "workflows/train.py:run",
    node_count: graph.nodes.length,
    status,
    is_terminal:
      status !== "created" &&
      status !== "running" &&
      status !== "paused" &&
      status !== "killing",
    started_at: null,
    completed_at: null,
    failure:
      mockRunErrorMessage === null
        ? null
        : {
            kind: "internal",
            code: "run_failed",
            message: mockRunErrorMessage,
            retryable: false,
            certainty: "known",
          },
    created_at: "2026-03-17T00:00:00Z",
    graph,
    attempts: [],
    placement: null,
    held_nodes: null,
    pause_gate: null,
    pause_review_id: mockReviewId,
    pause_input_schema_json: mockPauseSchema,
    lifecycle: buildRunLifecycle(status),
    ...overrides,
  };
}

function buildMockRun(runId: string): Run {
  return buildRun(mockRunStatus, {
    id: runId,
    name:
      runId === "run-2"
        ? "Second Run"
        : runId === "off-page-run"
          ? "Off-page Run"
          : mockRunName,
    ...(mockRunLaunchSessionIds.has(runId)
      ? { launch_session_id: mockRunLaunchSessionIds.get(runId) ?? null }
      : {}),
  });
}

function buildRunInspect(
  status: RunStatus,
  overrides: Partial<RunInspect> = {},
): RunInspect {
  const run = buildRun(status, overrides);
  return {
    ...run,
    execution_plan_id: "plan-1",
    run_profile_yaml: mockRunProfileYaml,
    effective_policies_yaml: mockEffectivePoliciesYaml,
    source_branch_seed_name: null,
    execution_plan_payload: {
      input_values: {},
      root_code_ref: {
        repo_url: "https://github.com/test/athena",
        commit_sha: "basecmt-1234",
      },
      execution_policies: defaultExecutionPolicies,
      execution: {
        "node-1": { block_key: "workflow.block:block-1",
          role: "leaf",
          file_path: "workflow.block",
          entrypoint: "block-1",
          label: "Block 1",
          code_ref: {
            repo_url: "https://github.com/test/athena",
            commit_sha: "basecmt-1234",
          },
          environment: {},
          config: {},
          secrets: [],
          policy: {},
        },
      },
    },
    execution_attempts: [],
    ...overrides,
  };
}

function buildRunRemovalSignal(deliveryId: number, event: LabRunRemovalEvent) {
  return {
    deliveryId,
    event,
  };
}

vi.mock("@/context/RealTimeContext", () => ({
  useRealTime: () => ({
    setActiveRunIds: mockSetActiveRunIds,
  }),
}));

vi.mock("@/context/DiscoveryContext", () => ({
  useDiscovery: () => ({
    blocks: [],
    workflows: [],
  }),
  useBindDiscoveryTarget: () => {},
}));

vi.mock("@/api/hooks", () => ({
  useLab: () => ({
    data: { id: "lab-1", name: "demo-lab" },
    isLoading: false,
  }),
  artifactQueryOptions: (artifactId: string) => ({
    queryKey: ["artifacts", artifactId],
    queryFn: async () => ({ id: artifactId, run_id: mockArtifactRunIds.has(artifactId) ? mockArtifactRunIds.get(artifactId) : "run-1" }),
  }),
  runQueryOptions: (runId: string) => ({
    queryKey: ["runs", runId],
    queryFn: async () => {
      if (mockRunQueryErrorIds.has(runId)) {
        throw new Error("Run could not be loaded");
      }
      return buildMockRun(runId);
    },
    staleTime: 3000,
  }),
  useRunInspect: (runId: string) => ({
    data:
      runId && !mockRunQueryErrorIds.has(runId)
        ? buildRunInspect(mockRunStatus, {
            id: runId,
            name:
              runId === "run-2"
                ? "Second Run"
                : runId === "off-page-run"
                  ? "Off-page Run"
                  : mockRunName,
            ...(mockRunLaunchSessionIds.has(runId)
              ? {
                  launch_session_id: mockRunLaunchSessionIds.get(runId) ?? null,
                }
              : {}),
          })
        : undefined,
    isLoading: false,
    isError: mockRunQueryErrorIds.has(runId),
    error: mockRunQueryErrorIds.has(runId)
      ? new Error("raw run read failure")
      : null,
    refetch: mockRunRefetch,
  }),
  useRuns: (
    labId: string,
    options?: {
      enabled?: boolean;
      pageSize?: number;
      scope?: "all" | "session";
      sessionId?: string | null;
    },
  ) => {
    mockUseRuns(labId, options);
    if (options?.pageSize !== 1) {
      return {
        data: mockRunListDataAvailable
          ? {
              pages: [
                { runs: [], total: 0, has_more: false, next_offset: null },
              ],
            }
          : undefined,
        isLoading: mockRunListLoading,
        isError: mockRunListError,
        refetch: mockRunListRefetch,
      };
    }
    return {
      data:
        mockAllRunsTotal === undefined
          ? undefined
          : {
              pages: [
                {
                  runs: [],
                  total: mockAllRunsTotal,
                  has_more: false,
                  next_offset: null,
                },
              ],
            },
      isLoading: mockAllRunsPresenceLoading,
      isError: mockAllRunsPresenceError,
      refetch: vi.fn(),
    };
  },
  useRunsByIds: (runIds: string[]) => {
    mockUseRunsByIds(runIds);
    return runIds.map((runId) => ({
      data: buildMockRun(runId),
      isLoading: false,
    }));
  },
  useRunOverlay: () => ({
    data: { gates: [] },
  }),
  useEvents: () => ({
    data: mockEventsDataAvailable ? { pages: [] } : undefined,
    fetchNextPage: vi.fn(),
    hasNextPage: false,
    isFetchingNextPage: false,
    isPending: false,
    isError: mockEventsError,
    refetch: mockEventsRefetch,
  }),
  useLiveEvents: () => ({
    data: [],
  }),
  useArtifacts: () => ({
    data: { artifacts: [] },
  }),
  useWorkspaces: () => ({
    data: { workspaces: [] },
  }),
  useSessionAttachments: () => ({
    data: [],
  }),
  useStartRun: () => ({
    mutate: mockStartMutate,
    isPending: false,
  }),
  usePauseRun: () => ({
    mutate: mockPauseMutate,
    isPending: false,
  }),
  useResumeRun: () => ({
    mutate: mockResumeMutate,
    mutateAsync: mockResumeMutateAsync,
    isPending: false,
  }),
  useKillRun: () => ({
    mutate: mockKillMutate,
    isPending: false,
  }),
  useDeleteRun: () => ({
    mutateAsync: mockDeleteRunMutateAsync,
    isPending: false,
  }),
  useBulkDeleteRuns: () => ({
    mutateAsync: mockBulkDeleteRunsMutateAsync,
    isPending: false,
  }),
}));

vi.mock("@/components/ConnectionStatusIndicator", () => ({
  ConnectionStatusIndicator: () => <div data-testid="connection-status" />,
}));

vi.mock("@/components/dag/DagCanvas", () => ({
  default: ({
    runSessionTargetId,
    onNavigateToRun,
    onOpenArtifact,
    onOpenSessionSurface,
    onOpenAgentSurface,
  }: {
    runSessionTargetId?: string | null;
    onNavigateToRun?: (runId: string) => void;
    onOpenArtifact?: (artifactId: string) => void;
    onOpenSessionSurface?: (target: SessionSurfaceTarget) => void;
    onOpenAgentSurface?: (target: AgentSurfaceTarget) => void;
  }) => (
    <div
      data-testid="dag-canvas"
      data-run-session-target-id={runSessionTargetId ?? ""}
    >
      <button type="button" onClick={() => onNavigateToRun?.("source-run")}>
        open source run
      </button>
      <button type="button" onClick={() => onOpenArtifact?.("artifact-1")}>
        open run artifact
      </button>
      <button type="button" onClick={() => onOpenSessionSurface?.({ sessionId: "node-session" })}>
        open node session
      </button>
      <button type="button" onClick={() => onOpenAgentSurface?.({
        sessionId: "node-session", agentId: "node-agent", controller: { runId: "run-1", nodeId: "node-1" },
      })}>
        open node agent
      </button>
    </div>
  ),
}));

vi.mock("@/components/ErrorBoundary", () => ({
  ErrorBoundary: ({ children }: { children: ReactNode }) => <>{children}</>,
}));

function MockRunsSidebar({
  onSelectRun,
  onToggleExclusive,
  onInteractRun,
  scope,
  sessionId,
  onAvailableRunIdsChange,
  selectedRunFallback,
  hidden,
}: {
  onSelectRun?: (runId: string) => void;
  onToggleExclusive?: (
    type: "gates" | "artifacts" | "events",
    runId: string,
  ) => void;
  onInteractRun?: (
    runId: string,
    options: {
      shiftKey: boolean;
      metaKey: boolean;
      ctrlKey: boolean;
      orderedRunIds: string[];
    },
  ) => void;
  scope?: "all" | "session";
  sessionId?: string | null;
  onAvailableRunIdsChange?: (runIds: string[]) => void;
  selectedRunFallback?: Run | null;
  hidden?: boolean;
}) {
  useLayoutEffect(() => {
    if (!mockSidebarAutoResolve) return;
    onAvailableRunIdsChange?.(mockSidebarAvailableRunIds);
  }, [onAvailableRunIdsChange]);

  if (hidden) {
    return null;
  }

  return (
    <div
      data-testid="runs-sidebar"
      data-scope={scope ?? "all"}
      data-session-id={sessionId ?? ""}
      data-selected-run-fallback-id={selectedRunFallback?.id ?? ""}
    >
      <button
        type="button"
        onClick={() => onToggleExclusive?.("events", "run-1")}
      >
        open events overlay
      </button>
      <button type="button" onClick={() => onSelectRun?.("run-2")}>
        select run 2
      </button>
      <button
        type="button"
        onClick={() =>
          onInteractRun?.("run-2", {
            shiftKey: false,
            metaKey: true,
            ctrlKey: false,
            orderedRunIds: ["run-1", "run-2"],
          })
        }
      >
        command select run 2
      </button>
    </div>
  );
}

vi.mock("@/components/run/RunsSidebar", () => ({
  default: (props: {
    onSelectRun?: (runId: string) => void;
    onToggleExclusive?: (
      type: "gates" | "artifacts" | "events",
      runId: string,
    ) => void;
    onInteractRun?: (
      runId: string,
      options: {
        shiftKey: boolean;
        metaKey: boolean;
        ctrlKey: boolean;
        orderedRunIds: string[];
      },
    ) => void;
    scope?: "all" | "session";
    sessionId?: string | null;
    onAvailableRunIdsChange?: (runIds: string[]) => void;
    selectedRunFallback?: Run | null;
  }) => {
    return <MockRunsSidebar {...props} />;
  },
}));

vi.mock("@/components/run/InspectorOverlay", () => ({
  default: () => <div data-testid="inspector-overlay" />,
}));

vi.mock("@/components/run/RunGatesPopup", () => ({
  default: () => <div data-testid="run-gates-popup" />,
}));

vi.mock("@/components/run/RunArtifactsPopup", () => ({
  default: ({
    artifactOpenRequest,
    onNavigateToRun,
  }: {
    artifactOpenRequest?: { artifactId: string | null } | null;
    onNavigateToRun?: (runId: string, artifactId?: string) => void;
  }) => (
    <div
      data-testid="run-artifacts-popup"
      data-focused-artifact-id={artifactOpenRequest?.artifactId ?? ""}
    >
      <button
        type="button"
        onClick={() => onNavigateToRun?.("source-run", "source-artifact")}
      >
        open source artifact
      </button>
    </div>
  ),
}));

vi.mock("@/components/run/RunEventsPopup", () => ({
  default: ({
    isUnavailable,
    onRetry,
  }: {
    isUnavailable?: boolean;
    onRetry?: () => void;
  }) => (
    <div data-testid="run-events-popup" data-unavailable={String(isUnavailable ?? false)}>
      <button type="button" onClick={onRetry}>Retry run events</button>
    </div>
  ),
}));

vi.mock("@/components/run/RunBranchModal", () => ({
  default: ({ open }: { open?: boolean }) =>
    open ? <div data-testid="run-branch-modal" /> : null,
}));

function renderRunView(props?: Partial<Parameters<typeof RunView>[0]>) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  const result = render(
    <QueryClientProvider client={queryClient}>
      <RunView labId="lab-1" initialRunId="run-1" rightOffset={0} {...props} />
    </QueryClientProvider>,
  );
  return { ...result, queryClient };
}

function RunViewHarness() {
  const [runId, setRunId] = useState("run-1");
  return (
    <RunView
      labId="lab-1"
      initialRunId={runId}
      rightOffset={0}
      onRunSelected={(nextRunId) => {
        if (nextRunId) {
          setRunId(nextRunId);
        }
      }}
    />
  );
}

function renderRunViewHarness() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  });
  const result = render(
    <QueryClientProvider client={queryClient}>
      <RunViewHarness />
    </QueryClientProvider>,
  );
  return { ...result, queryClient };
}

describe("RunView run controls", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockRunStatus = "created";
    mockRunName = "Test Run";
    mockRunErrorMessage = null;
    mockRunProfileYaml = null;
    mockEffectivePoliciesYaml = null;
    mockSidebarAvailableRunIds = ["run-1", "run-2"];
    mockSidebarAutoResolve = true;
    mockAllRunsTotal = 0;
    mockAllRunsPresenceLoading = false;
    mockAllRunsPresenceError = false;
    mockRunListDataAvailable = true;
    mockRunListLoading = false;
    mockRunListError = false;
    mockEventsDataAvailable = true;
    mockEventsError = false;
    mockEventsRefetch.mockReset();
    mockRunListRefetch.mockReset();
    mockRunListRefetch.mockResolvedValue(undefined);
    mockRunLaunchSessionIds.clear();
    mockArtifactRunIds.clear();
    mockRunQueryErrorIds.clear();
    mockUseRuns.mockClear();
    mockDeleteRunMutateAsync.mockReset();
    mockBulkDeleteRunsMutateAsync.mockReset();
    mockStartMutate.mockReset();
    mockPauseMutate.mockReset();
    mockResumeMutate.mockReset();
    mockResumeMutateAsync.mockReset();
    mockPauseSchema = null;
    mockReviewId = "pause-1";
    mockKillMutate.mockReset();
    mockRunRefetch.mockReset();
    mockRunRefetch.mockResolvedValue(undefined);
    mockUseRunsByIds.mockClear();
  });

  it("reconciles a deleted run and its overlay while the tab is hidden", async () => {
    const user = userEvent.setup();
    const onRunSelected = vi.fn();
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    queryClient.setQueryData(runKeys.list("lab-1", { scope: "all" }), {
      pages: [{ runs: [buildRun(mockRunStatus, { id: "run-2", name: "Second Run" })], total: 1 }],
      pageParams: [0],
    });
    const panel = (active: boolean, removed = false) => (
      <QueryClientProvider client={queryClient}>
        <LabTabPanel active={active} identity="lab-1/session-1">
          <RunView labId="lab-1" initialRunId="run-1" rightOffset={0} onRunSelected={onRunSelected}
            externalRunRemovalSignal={removed ? buildRunRemovalSignal(1, { kind: "deleted", runId: "run-1" }) : null} />
        </LabTabPanel>
      </QueryClientProvider>
    );
    const { rerender } = render(panel(true));
    await user.click(screen.getByRole("button", { name: "open events overlay" }));
    rerender(panel(false, true));
    await waitFor(() => expect(onRunSelected).toHaveBeenCalledWith("run-2"));
    rerender(panel(true));
    expect(screen.queryByTestId("run-events-popup")).toBeNull();
    expect(screen.getByTitle("#7 · Second Run")).toBeVisible();
  });

  it("retains artifact focus while hidden and disables run keyboard actions", async () => {
    const user = userEvent.setup();
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const panel = (active: boolean) => (
      <QueryClientProvider client={queryClient}>
        <LabTabPanel active={active} identity="lab-1/session-1">
          <RunView labId="lab-1" initialRunId="run-1" rightOffset={0} />
        </LabTabPanel>
      </QueryClientProvider>
    );
    const { rerender } = render(panel(true));
    await user.click(screen.getByRole("button", { name: "open run artifact" }));
    const artifacts = screen.getByTestId("run-artifacts-popup");
    rerender(panel(false));
    expect(mockSetActiveRunIds).toHaveBeenLastCalledWith([]);
    await user.keyboard("{Escape}{Delete}");
    rerender(panel(true));
    expect(screen.queryByRole("alertdialog")).toBeNull();
    expect(screen.getByTestId("run-artifacts-popup")).toBe(artifacts);
    expect(artifacts).toHaveAttribute("data-focused-artifact-id", "artifact-1");
  });

  it("loads the primary selected run only through its inspect projection", () => {
    renderRunView();

    expect(mockUseRunsByIds).toHaveBeenLastCalledWith([]);
    expect(screen.getByTitle("#7 · Test Run")).toBeInTheDocument();
  });

  it("switches the run configuration between the saved profile and compiled policies", async () => {
    mockRunProfileYaml = "execution:\n  defaults: {}\n";
    mockEffectivePoliciesYaml = "node-1:\n  placement:\n    system_retry_limit: 2\n";
    const user = userEvent.setup();
    renderRunView();

    await user.click(screen.getByRole("button", { name: "View run configuration" }));
    expect(screen.getByRole("dialog", { name: "Run configuration" })).toHaveTextContent(
      "execution:",
    );
    expect(screen.queryByText(/system_retry_limit: 2/)).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Effective policies" }));
    expect(screen.getByText(/system_retry_limit: 2/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Effective policies" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );

    await user.click(screen.getByRole("button", { name: "Done" }));
    await user.click(screen.getByRole("button", { name: "View run configuration" }));
    expect(screen.getByRole("button", { name: "Profile snapshot" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );
  });

  it("renders an icon-only start control for created runs", () => {
    renderRunView();

    expect(
      screen.getByRole("button", { name: "Start run" }),
    ).toBeInTheDocument();
    expect(screen.queryByText(/^Start$/)).not.toBeInTheDocument();
  });

  it("shows a stable retry when the selected run has no read snapshot", async () => {
    mockRunQueryErrorIds.add("run-1");

    renderRunView({ initialRunId: "run-1" });

    expect(
      screen.getByRole("heading", { name: "Could not load run" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText("Run details could not be loaded."),
    ).toBeInTheDocument();
    expect(screen.queryByText("raw run read failure")).not.toBeInTheDocument();
    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "Retry" }));
    expect(mockRunRefetch).toHaveBeenCalledOnce();
  });

  it("starts the run from the icon-only control", async () => {
    const user = userEvent.setup();
    renderRunView();

    await user.click(screen.getByRole("button", { name: "Start run" }));

    expect(mockStartMutate).toHaveBeenCalledWith(
      "run-1",
      expect.objectContaining({ onError: expect.any(Function) }),
    );
  });

  it("shows a control failure and refetches the run projection", async () => {
    const user = userEvent.setup();
    mockRunStatus = "running";
    mockKillMutate.mockImplementation(
      (_request: unknown, options: { onError?: (error: unknown) => void }) => {
        options.onError?.(
          new GrpcWebError(9, "Run already finished.", new Map(), [{
            kind: "failure",
            failure: {
              kind: "failed_precondition",
              code: "run_terminal",
              message: "Run already finished.",
              retryable: false,
              certainty: "known",
            },
          }]),
        );
      },
    );

    renderRunView();
    await user.click(screen.getByRole("button", { name: "Kill run" }));

    expect(screen.getByRole("alert")).toHaveTextContent(
      "Run already finished.",
    );
    expect(mockRunRefetch).toHaveBeenCalledOnce();

    await user.click(
      screen.getByRole("button", { name: "Dismiss run control error" }),
    );
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Kill run" }));
    expect(mockKillMutate.mock.calls[1][0].idempotencyKey)
      .not.toBe(mockKillMutate.mock.calls[0][0].idempotencyKey);
  });

  it("reuses a kill intent after an unknown outcome and renews it after success", async () => {
    const user = userEvent.setup();
    mockRunStatus = "running";
    mockKillMutate.mockImplementationOnce(
      (_request: unknown, options: { onError: (error: unknown) => void }) => {
        options.onError(new TypeError("Connection lost"));
      },
    ).mockImplementation(
      (_request: unknown, options: { onSuccess: () => void }) => options.onSuccess(),
    );
    renderRunView();

    await user.click(screen.getByRole("button", { name: "Kill run" }));
    await user.click(screen.getByRole("button", { name: "Kill run" }));
    await user.click(screen.getByRole("button", { name: "Kill run" }));

    const [first, retry, next] = mockKillMutate.mock.calls.map(([request]) => request);
    expect(first).toEqual({ runId: "run-1", idempotencyKey: expect.any(String) });
    expect(retry).toEqual(first);
    expect(next.idempotencyKey).not.toEqual(first.idempotencyKey);
  });

  it("offers the run origin when another Session is active", () => {
    renderRunView({ sessionId: "child-session" });

    expect(screen.getByTestId("dag-canvas")).toHaveAttribute(
      "data-run-session-target-id",
      "origin-session",
    );
  });

  it("routes header and node Session actions separately from exact Agent actions", async () => {
    const user = userEvent.setup();
    const onOpenSessionSurface = vi.fn();
    const onOpenAgentSurface = vi.fn();
    renderRunView({
      sessionId: "child-session",
      runListMode: "all",
      onOpenSessionSurface,
      onOpenAgentSurface,
    });

    const runSessionButton = screen.getByRole("button", {
      name: "Open run session",
    });
    const branchButton = screen.getByRole("button", { name: "Branch" });
    expect(runSessionButton).toHaveClass("text-athena-400");
    expect(runSessionButton.compareDocumentPosition(branchButton)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING,
    );

    await user.click(runSessionButton);

    expect(onOpenSessionSurface).toHaveBeenCalledWith({
      sessionId: "origin-session",
    });
    await user.click(screen.getByRole("button", { name: "open node session" }));
    expect(onOpenSessionSurface).toHaveBeenLastCalledWith({ sessionId: "node-session" });
    expect(onOpenAgentSurface).not.toHaveBeenCalled();

    await user.click(screen.getByRole("button", { name: "open node agent" }));
    expect(onOpenAgentSurface).toHaveBeenCalledWith({
      sessionId: "node-session", agentId: "node-agent", controller: { runId: "run-1", nodeId: "node-1" },
    });
    expect(onOpenSessionSurface).toHaveBeenCalledTimes(2);
  });

  it("opens an exact Run artifact in the existing artifact explorer", async () => {
    const user = userEvent.setup();
    renderRunView();

    await user.click(screen.getByRole("button", { name: "open run artifact" }));

    expect(screen.getByTestId("run-artifacts-popup")).toHaveAttribute(
      "data-focused-artifact-id",
      "artifact-1",
    );
  });

  it("opens a lab-owned output artifact in the selected Run", async () => {
    const user = userEvent.setup();
    const onRunSelected = vi.fn();
    mockArtifactRunIds.set("artifact-1", null);
    renderRunView({ onRunSelected });

    await user.click(screen.getByRole("button", { name: "open run artifact" }));

    await waitFor(() => expect(screen.getByTestId("run-artifacts-popup")).toHaveAttribute(
      "data-focused-artifact-id", "artifact-1",
    ));
    expect(onRunSelected).toHaveBeenCalledWith("run-1", expect.anything());
  });

  it.each(["available", "deleted"])("opens an input artifact in the current Run when its source is %s", async (sourceState) => {
    const user = userEvent.setup();
    const onRunSelected = vi.fn();
    mockArtifactRunIds.set("artifact-1", "source-run");
    if (sourceState === "deleted") mockRunQueryErrorIds.add("source-run");
    renderRunView({ onRunSelected });
    await user.click(screen.getByRole("button", { name: "open run artifact" }));
    await waitFor(() => expect(onRunSelected).toHaveBeenCalledWith("run-1", expect.anything()));
    expect(screen.getByTestId("run-artifacts-popup")).toHaveAttribute("data-focused-artifact-id", "artifact-1");
  });

  it.each(["session", "all"] as const)("opens a source artifact while preserving the %s filter", async (runListMode) => {
    const user = userEvent.setup();
    const onRunSelected = vi.fn();
    mockRunLaunchSessionIds.set("source-run", "session-1");
    renderRunView({
      sessionId: "session-1",
      runListMode,
      onRunSelected,
    });

    await user.click(screen.getByRole("button", { name: "open run artifact" }));
    await user.click(
      screen.getByRole("button", { name: "open source artifact" }),
    );

    await waitFor(() => {
      expect(screen.getByTestId("run-artifacts-popup")).toHaveAttribute(
        "data-focused-artifact-id",
        "source-artifact",
      );
    });
    expect(onRunSelected).toHaveBeenCalledWith("source-run", {
      targetLaunchSessionId: "session-1",
    });
  });

  it("truncates long header titles without hiding run controls", () => {
    mockRunName =
      "Brain Imaging Posterior Sampling - Tar Archive Fix with a very long trailing qualifier";

    renderRunView();

    const headerTitle = screen.getByTitle(`#7 · ${mockRunName}`);
    expect(headerTitle).toHaveClass("truncate");
    expect(
      screen.getByRole("button", { name: "Start run" }),
    ).toBeInTheDocument();
  });

  it("uses one line height for the run title and header metadata", () => {
    renderRunView();

    const headerTitle = screen.getByTitle("#7 · Test Run");
    const status = screen.getByText("Created");

    expect(headerTitle.parentElement).toHaveClass("leading-5");
    expect(status.closest(".leading-5")).toBe(headerTitle.parentElement);
  });

  it("keeps the All runs toggle on one line for failed runs", () => {
    mockRunStatus = "failed";
    mockRunErrorMessage =
      "One or more nodes failed while loading a long artifact payload";

    renderRunView();

    const allRunsButton = screen.getByRole("button", { name: "All runs" });
    expect(allRunsButton).toHaveClass("flex-shrink-0");
    expect(allRunsButton).toHaveClass("whitespace-nowrap");
    expect(
      screen.queryByRole("button", { name: "Fix with agent" }),
    ).not.toBeInTheDocument();
  });

  it("renders accessible pause and resume controls for active states", () => {
    const { rerender, queryClient } = renderRunView();

    mockRunStatus = "running";
    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView labId="lab-1" initialRunId="run-1" rightOffset={0} />
      </QueryClientProvider>,
    );
    expect(
      screen.getByRole("button", { name: "Pause run" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Start run" }),
    ).not.toBeInTheDocument();

    mockRunStatus = "paused";
    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView labId="lab-1" initialRunId="run-1" rightOffset={0} />
      </QueryClientProvider>,
    );
    expect(
      screen.getByRole("button", { name: "Resume run" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Kill run" }),
    ).toBeInTheDocument();
  });

  it("validates the draft and retains it when the server rejects a resume decision", async () => {
    mockRunStatus = "paused";
    mockPauseSchema = '{"type":"object","required":["approved"]}';
    mockResumeMutateAsync.mockRejectedValueOnce(new Error("approved must be true")).mockResolvedValueOnce({});
    renderRunView();

    fireEvent.click(screen.getByRole("button", { name: "Resume run" }));
    const input = screen.getByRole("textbox", { name: "Decision" });
    expect(screen.getByText(/"approved"/)).toBeInTheDocument();
    fireEvent.change(input, { target: { value: "{" } });
    fireEvent.click(screen.getByRole("button", { name: "Resume" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Enter a valid JSON object");
    fireEvent.change(input, { target: { value: "[]" } });
    fireEvent.click(screen.getByRole("button", { name: "Resume" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("JSON object");
    expect(mockResumeMutateAsync).not.toHaveBeenCalled();
    fireEvent.change(input, { target: { value: '{"approved":false}' } });
    fireEvent.click(screen.getByRole("button", { name: "Resume" }));
    expect(await screen.findByText("approved must be true")).toBeVisible();
    expect(input).toHaveValue('{"approved":false}');
    fireEvent.change(input, { target: { value: '{"approved":true}' } });
    fireEvent.click(screen.getByRole("button", { name: "Resume" }));
    expect(mockResumeMutateAsync).toHaveBeenLastCalledWith({ runId: "run-1", reviewId: "pause-1", input: '{"approved":true}' });
    await waitFor(() => expect(screen.queryByRole("dialog")).toBeNull());
  });

  it("discards a draft when the active pause requirement changes", () => {
    mockRunStatus = "paused";
    mockPauseSchema = '{"type":"object","required":["approved"]}';
    const { rerender, queryClient } = renderRunView();
    fireEvent.click(screen.getByRole("button", { name: "Resume run" }));
    fireEvent.change(screen.getByRole("textbox", { name: "Decision" }), { target: { value: '{"approved":true}' } });
    mockReviewId = "pause-2";
    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView labId="lab-1" initialRunId="run-1" rightOffset={0} />
      </QueryClientProvider>,
    );
    expect(screen.queryByRole("dialog")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Resume run" }));
    expect(screen.getByRole("textbox", { name: "Decision" })).toHaveValue("");
  });

  it("resumes a Run with no review requirement in one click", () => {
    mockRunStatus = "paused";
    renderRunView();
    fireEvent.click(screen.getByRole("button", { name: "Resume run" }));
    expect(mockResumeMutate).toHaveBeenCalledWith({ runId: "run-1", reviewId: "pause-1" }, expect.any(Object));
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("auto-selects the latest visible run when the view opens without a selected run", async () => {
    const onRunSelected = vi.fn();

    renderRunView({
      initialRunId: null,
      onRunSelected,
    });

    await waitFor(() => {
      expect(onRunSelected).toHaveBeenCalledWith("run-1");
      expect(screen.getByTitle("#7 · Test Run")).toBeInTheDocument();
    });
  });

  it("shows the empty run state instead of a loading spinner when the resolved run list is empty", () => {
    mockSidebarAvailableRunIds = [];
    const onBuildWorkflow = vi.fn();
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    queryClient.setQueryData(runKeys.list("lab-1", { scope: "all" }), {
      pages: [
        {
          runs: [],
          total: 0,
          has_more: false,
          next_offset: null,
        },
      ],
      pageParams: [0],
    });

    render(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId={null}
          rightOffset={0}
          onBuildWorkflow={onBuildWorkflow}
        />
      </QueryClientProvider>,
    );

    expect(
      screen.getByRole("heading", { name: "No runs" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "Runs will appear here when you execute workflows.",
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Build a workflow" }),
    ).toBeInTheDocument();
    expect(screen.queryByTestId("runs-sidebar")).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "View all runs" }),
    ).not.toBeInTheDocument();
  });

  it("keeps the runs sidebar hidden while the initial run list is still unresolved", () => {
    mockSidebarAvailableRunIds = [];
    mockSidebarAutoResolve = false;

    renderRunView({
      initialRunId: null,
    });

    expect(screen.getByLabelText("Loading runs")).toBeInTheDocument();
    expect(screen.queryByTestId("runs-sidebar")).not.toBeInTheDocument();
    expect(
      screen.queryByRole("heading", { name: "No runs" }),
    ).not.toBeInTheDocument();
  });

  it("does not resolve a failed initial run list read as no runs", async () => {
    mockSidebarAvailableRunIds = [];
    mockSidebarAutoResolve = false;
    mockRunListDataAvailable = false;
    mockRunListError = true;

    renderRunView({ initialRunId: null });

    expect(
      screen.getByRole("heading", { name: "Unable to load runs" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("heading", { name: "No runs" }),
    ).not.toBeInTheDocument();
    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "Retry" }));
    expect(mockRunListRefetch).toHaveBeenCalledOnce();
  });

  it("does not treat a cached list error as a resolved empty snapshot", async () => {
    mockSidebarAvailableRunIds = [];
    mockSidebarAutoResolve = false;
    mockRunListDataAvailable = false;
    mockRunListError = true;
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const queryKey = runKeys.list("lab-1", { scope: "all" });
    await expect(
      queryClient.fetchQuery({
        queryKey,
        queryFn: () => Promise.reject(new Error("cached list failure")),
      }),
    ).rejects.toThrow("cached list failure");

    render(
      <QueryClientProvider client={queryClient}>
        <RunView labId="lab-1" initialRunId={null} rightOffset={0} />
      </QueryClientProvider>,
    );

    expect(
      screen.getByRole("heading", { name: "Unable to load runs" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("heading", { name: "No runs" }),
    ).not.toBeInTheDocument();
  });

  it("shows the workflow CTA when neither the current scope nor the lab has runs", async () => {
    mockSidebarAvailableRunIds = [];
    mockAllRunsTotal = 0;
    const onBuildWorkflow = vi.fn();
    const onRunListModeChange = vi.fn();

    renderRunView({
      initialRunId: null,
      runListMode: "session",
      sessionId: "session-1",
      onBuildWorkflow,
      onRunListModeChange,
    });

    expect(
      await screen.findByRole("heading", { name: "No runs" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "Runs will appear here when you execute workflows.",
      ),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Build a workflow" }),
    ).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "View all runs" }),
    ).not.toBeInTheDocument();
    expect(mockUseRuns).toHaveBeenCalledWith("lab-1", {
      scope: "all",
      pageSize: 1,
      enabled: true,
    });

    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "Build a workflow" }));

    expect(onBuildWorkflow).toHaveBeenCalledTimes(1);
    expect(onRunListModeChange).not.toHaveBeenCalled();
  });

  it("offers the all-runs view when the current scope is empty but the lab has runs", async () => {
    mockSidebarAvailableRunIds = [];
    mockAllRunsTotal = 1;
    const onBuildWorkflow = vi.fn();
    const onRunListModeChange = vi.fn();

    renderRunView({
      initialRunId: null,
      runListMode: "session",
      sessionId: "session-1",
      onBuildWorkflow,
      onRunListModeChange,
    });

    const allRunsButton = await screen.findByRole("button", {
      name: "View all runs",
    });
    expect(mockUseRuns).toHaveBeenCalledWith("lab-1", {
      scope: "all",
      pageSize: 1,
      enabled: true,
    });

    await userEvent.setup().click(allRunsButton);

    expect(onRunListModeChange).toHaveBeenCalledWith("all");
    expect(onBuildWorkflow).not.toHaveBeenCalled();
  });

  it("does not check all runs while the current scope has runs", () => {
    renderRunView({
      runListMode: "session",
      sessionId: "session-1",
      onRunListModeChange: vi.fn(),
    });

    expect(mockUseRuns).toHaveBeenCalledWith("lab-1", {
      scope: "all",
      pageSize: 1,
      enabled: false,
    });
  });

  it("shows a pending CTA while it checks whether the lab has other runs", async () => {
    mockSidebarAvailableRunIds = [];
    mockAllRunsTotal = undefined;
    mockAllRunsPresenceLoading = true;

    renderRunView({
      initialRunId: null,
      runListMode: "session",
      sessionId: "session-1",
      onBuildWorkflow: vi.fn(),
      onRunListModeChange: vi.fn(),
    });

    expect(
      await screen.findByRole("button", { name: "Checking all runs…" }),
    ).toBeDisabled();
    expect(
      screen.queryByRole("button", { name: "View all runs" }),
    ).not.toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Build a workflow" }),
    ).not.toBeInTheDocument();
  });

  it("falls back to all runs when the presence check fails", async () => {
    mockSidebarAvailableRunIds = [];
    mockAllRunsTotal = undefined;
    mockAllRunsPresenceError = true;
    const onRunListModeChange = vi.fn();

    renderRunView({
      initialRunId: null,
      runListMode: "session",
      sessionId: "session-1",
      onBuildWorkflow: vi.fn(),
      onRunListModeChange,
    });

    await userEvent
      .setup()
      .click(await screen.findByRole("button", { name: "View all runs" }));

    expect(onRunListModeChange).toHaveBeenCalledWith("all");
  });

  it("opens the branch provenance modal", async () => {
    const user = userEvent.setup();
    renderRunView();

    const branchButton = screen.getByRole("button", { name: "Branch" });

    await user.click(branchButton);

    expect(screen.getByTestId("run-branch-modal")).toBeInTheDocument();
  });

  it("re-scopes the runs sidebar from the current page session selection", () => {
    const { rerender, queryClient } = renderRunView({ sessionId: "session-1" });

    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-scope",
      "session",
    );
    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-session-id",
      "session-1",
    );

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-1"
          rightOffset={0}
          sessionId={null}
        />
      </QueryClientProvider>,
    );

    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-scope",
      "all",
    );
    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-session-id",
      "",
    );
  });

  it("keeps an exact source Run in the current Session scope when it launched there", async () => {
    const onRunSelected = vi.fn();
    mockRunLaunchSessionIds.set("source-run", "session-1");

    renderRunView({
      sessionId: "session-1",
      runListMode: "session",
      onRunSelected,
    });

    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "open source run" }));

    await waitFor(() => {
      expect(onRunSelected).toHaveBeenCalledWith("source-run", {
        targetLaunchSessionId: "session-1",
      });
    });
  });

  it("opens a sessionless source Run in all-runs scope without leaving the current Session", async () => {
    const onRunSelected = vi.fn();
    mockRunLaunchSessionIds.set("source-run", null);

    renderRunView({
      sessionId: "session-1",
      runListMode: "session",
      onRunSelected,
    });

    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "open source run" }));

    await waitFor(() => {
      expect(onRunSelected).toHaveBeenCalledWith("source-run", {
        targetLaunchSessionId: null,
      });
    });
  });

  it("preserves the current Run when an exact source Run cannot be resolved", async () => {
    const onRunSelected = vi.fn();
    mockRunQueryErrorIds.add("source-run");

    const { queryClient } = renderRunView({
      sessionId: "session-1",
      runListMode: "session",
      onRunSelected,
    });

    await userEvent
      .setup()
      .click(screen.getByRole("button", { name: "open source run" }));

    await waitFor(() => {
      expect(queryClient.getQueryState(["runs", "source-run"])?.status).toBe(
        "error",
      );
    });
    expect(onRunSelected).not.toHaveBeenCalled();
    expect(screen.getByTitle("#7 · Test Run")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("preserves an exact same-Session Run that is outside the loaded sidebar page", async () => {
    const onRunSelected = vi.fn();
    mockSidebarAvailableRunIds = ["run-1"];
    mockRunLaunchSessionIds.set("off-page-run", "session-1");

    renderRunView({
      initialRunId: "off-page-run",
      sessionId: "session-1",
      runListMode: "session",
      onRunSelected,
    });

    expect(await screen.findByTitle("#7 · Off-page Run")).toBeInTheDocument();
    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-selected-run-fallback-id",
      "off-page-run",
    );
    expect(onRunSelected).not.toHaveBeenCalled();
  });

  it("shows the All runs toggle for session-scoped views and switches to all runs", async () => {
    const user = userEvent.setup();
    const onRunListModeChange = vi.fn();

    renderRunView({
      sessionId: "session-1",
      runListMode: "session",
      onRunListModeChange,
    });

    const toggle = screen.getByRole("button", { name: "All runs" });
    expect(toggle).toHaveAttribute("aria-pressed", "false");
    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-scope",
      "session",
    );

    await user.click(toggle);

    expect(onRunListModeChange).toHaveBeenCalledWith("all");
  });

  it("stays on all runs when no session is selected", async () => {
    const user = userEvent.setup();
    const onRunListModeChange = vi.fn();

    renderRunView({
      sessionId: null,
      runListMode: "session",
      onRunListModeChange,
    });

    const toggle = screen.getByRole("button", { name: "All runs" });
    expect(toggle).toHaveAttribute("aria-pressed", "true");
    expect(toggle).toBeDisabled();
    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-scope",
      "all",
    );

    await user.click(toggle);

    expect(onRunListModeChange).not.toHaveBeenCalled();
  });

  it("scopes to all runs when the All runs toggle is on", () => {
    renderRunView({
      sessionId: null,
      runListMode: "all",
    });

    const toggle = screen.getByRole("button", { name: "All runs" });
    expect(toggle).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByTestId("runs-sidebar")).toHaveAttribute(
      "data-scope",
      "all",
    );
  });

  it("marks active overlays and closes them on Escape", async () => {
    const user = userEvent.setup();
    renderRunView();

    expect(
      document.querySelector('[data-run-overlay-active="true"]'),
    ).not.toBeInTheDocument();

    await user.click(
      screen.getByRole("button", { name: "open events overlay" }),
    );

    expect(screen.getByTestId("run-events-popup")).toBeInTheDocument();
    expect(
      document.querySelector('[data-run-overlay-active="true"]'),
    ).toBeInTheDocument();

    await user.keyboard("{Escape}");

    await waitFor(() => {
      expect(screen.getByTestId("run-events-popup")).not.toBeVisible();
    });
    expect(
      document.querySelector('[data-run-overlay-active="true"]'),
    ).not.toBeInTheDocument();
  });

  it("passes first-page event failures to the retry surface", async () => {
    const user = userEvent.setup();
    mockEventsDataAvailable = false;
    mockEventsError = true;
    renderRunView();

    await user.click(
      screen.getByRole("button", { name: "open events overlay" }),
    );

    expect(screen.getByTestId("run-events-popup")).toHaveAttribute(
      "data-unavailable",
      "true",
    );
    await user.click(screen.getByRole("button", { name: "Retry run events" }));
    expect(mockEventsRefetch).toHaveBeenCalledOnce();
  });

  it("opens the delete modal from the Delete key and deletes terminal runs", async () => {
    const user = userEvent.setup();
    mockRunStatus = "failed";
    renderRunView();

    await user.keyboard("{Delete}");

    expect(
      screen.getByRole("alertdialog", { name: "Delete Run" }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(
        "Permanently deletes this run and everything it produced.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByTitle("run-1")).toHaveTextContent("#7 · Test Run");

    await user.click(screen.getByRole("button", { name: "Delete run" }));

    await waitFor(() => {
      expect(mockDeleteRunMutateAsync).toHaveBeenCalledWith("run-1");
    });
  });

  it("blocks delete for non-terminal runs", async () => {
    const user = userEvent.setup();
    mockRunStatus = "running";
    renderRunView();

    await user.keyboard("{Delete}");

    expect(
      screen.getByText("Delete is only available for terminal runs."),
    ).toBeInTheDocument();
    expect(screen.getByText("#7 · Test Run (running)")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Delete run" })).toBeDisabled();
    expect(mockDeleteRunMutateAsync).not.toHaveBeenCalled();
  });

  it("evicts a remotely deleted run and picks a fallback run", async () => {
    const user = userEvent.setup();
    const onRunSelected = vi.fn();
    const { rerender, queryClient } = renderRunView({ onRunSelected });
    queryClient.setQueryData(runKeys.list("lab-1", { scope: "all" }), {
      pages: [
        {
          runs: [
            buildRun(mockRunStatus, { id: "run-1" }),
            buildRun(mockRunStatus, { id: "run-2", name: "Second Run" }),
          ],
          total: 2,
          has_more: false,
          next_offset: null,
        },
      ],
      pageParams: [0],
    });

    await user.click(
      screen.getByRole("button", { name: "open events overlay" }),
    );
    expect(screen.getByTestId("run-events-popup")).toBeInTheDocument();

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-1"
          rightOffset={0}
          externalRunRemovalSignal={buildRunRemovalSignal(1, {
            kind: "deleted",
            runId: "run-1",
          })}
          onRunSelected={onRunSelected}
        />
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(onRunSelected).toHaveBeenCalledWith("run-2");
      expect(screen.queryByTestId("run-events-popup")).not.toBeInTheDocument();
      expect(screen.getByTitle("#7 · Second Run")).toBeInTheDocument();
    });
  });

  it("does not reapply a stale remote deletion event after the user selects that run later", async () => {
    const user = userEvent.setup();
    const { rerender, queryClient } = renderRunView();
    queryClient.setQueryData(runKeys.list("lab-1", { scope: "all" }), {
      pages: [
        {
          runs: [
            buildRun(mockRunStatus, { id: "run-1" }),
            buildRun(mockRunStatus, { id: "run-2", name: "Second Run" }),
          ],
          total: 2,
          has_more: false,
          next_offset: null,
        },
      ],
      pageParams: [0],
    });

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-1"
          rightOffset={0}
          externalRunRemovalSignal={buildRunRemovalSignal(1, {
            kind: "deleted",
            runId: "run-2",
          })}
        />
      </QueryClientProvider>,
    );

    await user.click(screen.getByRole("button", { name: "select run 2" }));

    await waitFor(() => {
      expect(screen.getByTitle("#7 · Second Run")).toBeInTheDocument();
    });
  });

  it("processes a later deletion delivery for the same run", async () => {
    const onRunSelected = vi.fn();
    const { rerender, queryClient } = renderRunView({ onRunSelected });
    queryClient.setQueryData(runKeys.list("lab-1", { scope: "all" }), {
      pages: [
        {
          runs: [
            buildRun(mockRunStatus, { id: "run-1" }),
            buildRun(mockRunStatus, { id: "run-2", name: "Second Run" }),
          ],
          total: 2,
          has_more: false,
          next_offset: null,
        },
      ],
      pageParams: [0],
    });

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-1"
          rightOffset={0}
          externalRunRemovalSignal={buildRunRemovalSignal(1, {
            kind: "deleted",
            runId: "run-1",
          })}
          onRunSelected={onRunSelected}
        />
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(onRunSelected).toHaveBeenCalledWith("run-2");
      expect(screen.getByTitle("#7 · Second Run")).toBeInTheDocument();
    });

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-2"
          rightOffset={0}
          externalRunRemovalSignal={null}
          onRunSelected={onRunSelected}
        />
      </QueryClientProvider>,
    );

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-1"
          runOpenRequest={{ version: 1, runId: 'run-1', artifactId: null }}
          rightOffset={0}
          externalRunRemovalSignal={null}
          onRunSelected={onRunSelected}
        />
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(screen.getByTitle("#7 · Test Run")).toBeInTheDocument();
    });

    onRunSelected.mockClear();

    rerender(
      <QueryClientProvider client={queryClient}>
        <RunView
          labId="lab-1"
          initialRunId="run-1"
          rightOffset={0}
          externalRunRemovalSignal={buildRunRemovalSignal(2, {
            kind: "deleted",
            runId: "run-1",
          })}
          onRunSelected={onRunSelected}
        />
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(onRunSelected).toHaveBeenCalledWith("run-2");
      expect(screen.getByTitle("#7 · Second Run")).toBeInTheDocument();
    });
  });

  it("preserves multi-select when the parent echoes the active run id back through props", async () => {
    const user = userEvent.setup();
    mockRunStatus = "failed";
    renderRunViewHarness();

    await user.click(
      screen.getByRole("button", { name: "command select run 2" }),
    );
    await user.keyboard("{Delete}");

    expect(
      screen.getByRole("alertdialog", { name: "Delete Runs" }),
    ).toBeInTheDocument();
    expect(screen.getByTitle("run-1")).toHaveTextContent("#7 · Test Run");
    expect(screen.getByTitle("run-2")).toHaveTextContent("#7 · Second Run");
  });
});
