import { fromJson, toJson } from '@bufbuild/protobuf'
import { RunProfileSpecSchema } from '@/api/generated/proto/athena/run/v1/profile_pb'
import { sessionWire, mutationWire } from '@/test/sessionContracts'
import { defaultExecutionPolicies } from '@/test/runPolicies'
import {
  QueryClient,
  QueryClientProvider,
  type InfiniteData,
} from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, describe, expect, it, vi } from "vitest";

import { api } from "../client";
import { runsInfiniteQueryOptions } from "../hooks/runs";
import { GrpcWebError } from "../grpcWeb";
import { CursorFailureReason } from "@/api/generated/proto/athena/common/v1/errors_pb";
import {
  RunEventOrder,
  RunEventType,
} from "@/api/generated/proto/athena/run/v1/event_pb";
import { RunEventService } from "@/api/generated/proto/athena/run/v1/run_service_pb";
import { AgentItemPageAnchor } from "@/api/generated/proto/athena/session/v1/agent_pb";
import { AgentService } from "@/api/generated/proto/athena/session/v1/session_service_pb";
import {
  invalidateRunPreviewQueries,
  useAcceptInvite,
  useSelectTeam,
  useApproveLoginSession,
  useEvents,
  useClearSession,
  useCreateSession,
  useAppendSessionAttachments,
  useDeleteSessionAttachment,
  useDeleteSession,
  usePrepareAndStartRun,
  usePreviewRun,
  usePostSessionMessage,
  useSessionEntriesInfinite,
  useSessionAttachments,
  useReconcileSessionAttachment,
} from "../hooks";
import { overlayKeys, runKeys, workspaceKeys } from "../queryKeys";
import { DEFAULT_RUN_PROFILE_SELECTION } from "../runRequests";
import { sessionKeys } from "../sessionKeys";
import { useAuthStore } from "@/stores/auth";
import {
  integerWorkflowInputDraft,
  stringWorkflowInputDraft,
} from "@/utils/workflowInputs";
import type {
  SessionAttachmentSummary,
  SessionSummary,
  Run,
  RunStatus,
  SessionEntry,
  SessionTranscriptSummary,
} from "@/types";

const grpcMocks = vi.hoisted(() => ({
  unary: vi.fn(),
}));

vi.mock("../grpcWeb", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../grpcWeb")>();
  return {
    ...actual,
    grpcWebUnary: grpcMocks.unary,
  };
});

const RUN_LABEL: Record<RunStatus, string> = {
  created: "Created",
  running: "Running",
  paused: "Paused",
  killing: "Killing",
  succeeded: "Succeeded",
  failed: "Failed",
  killed: "Killed",
};

const TEST_WORKFLOW_KEY = "workflows/train.py:run";

function buildRunLifecycle(status: RunStatus = "running"): Run["lifecycle"] {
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

function buildRun(overrides: Partial<Run> = {}): Run {
  const status = overrides.status ?? "running";
  return {
    id: "run-1",
    lab_id: "lab-1",
    launch_source: {
      kind: "attachment",
      attachment_id: "11111111-1111-1111-1111-111111111111",
      workspace_id: "11111111-1111-1111-1111-111111111111",
      authoring_context_id: "22222222-2222-2222-2222-222222222222",
      repo_id: "github.com/acme/repo",
      repo_url: "https://github.com/acme/repo.git",
      branch_name: "main",
      revision: {
        state: "published",
        commit_sha: "commit-1",
      },
    },
    principal_user_id: "33333333-3333-3333-3333-333333333333",
    principal_display_name: null,
    name: "Test Run",
    run_number: 1,
    workflow_key: "workflows/test.py:run",
    node_count: 0,
    status,
    is_terminal: false,
    started_at: null,
    completed_at: null,
    failure: null,
    created_at: "2026-03-22T09:00:00Z",
    graph: { nodes: [], edges: [] },
    attempts: [],
    placement: null,
    held_nodes: {
      node_a: {
        gate_id: "gate-1",
        gate_name: "hold",
        review_id: 'hold-1', held_at: "2026-03-22T09:01:00Z",
      },
    },
    pause_gate: {
      gate_id: "gate-1",
      gate_name: "hold",
      paused_at: "2026-03-22T09:01:00Z",
    },
    lifecycle: buildRunLifecycle(status),
    ...overrides,
  };
}

function buildRunPreviewKey(labId: string) {
  return runKeys.preview({
    lab_id: labId,
    run_profile: DEFAULT_RUN_PROFILE_SELECTION,
    workflow: {
      workflow_key: TEST_WORKFLOW_KEY,
      source_id: "attachment:11111111-1111-1111-1111-111111111111",
    },
  });
}

function buildSessionAttachment(
  overrides: Partial<SessionAttachmentSummary> = {},
): SessionAttachmentSummary {
  return {
    attachment_id: "context-1",
    workspace_id: "11111111-1111-1111-1111-111111111111",
    branch_name: "planner/55555555-5555-5555-5555-555555555555",
    head_sha: "session-head-sha-1",
    published_head_sha: "session-published-sha-1",
    state: "ready",
    host_compute_endpoint_id: "endpoint-1",
    worktree_path: "/tmp/athena-session",
    workspace_sync_root: "/tmp/live-repo",
    checkout_status_label: "Ready",
    checkout_unavailable: false,
    spawn_default_seed_branch_name:
      "planner/55555555-5555-5555-5555-555555555555",
    spawn_offline_helper_text:
      "Will initialize from published session branch planner/55555555-5555-5555-5555-555555555555 when connected.",
    run_allowed: true,
    run_warning: null,
    run_block_reason: null,
    publish_allowed: true,
    publish_block_reason: null,
    ...overrides,
  };
}

function buildSessionSummary(
  overrides: Partial<SessionSummary> = {},
): SessionSummary {
  return {
    id: "55555555-5555-5555-5555-555555555555",
    title: "Session",
    created_by_user_id: "user-1",
    status: "idle",
    authoring_compute_pool_id: null,
    authoring_pool_version: 0,
    pending_directive_count: 0,
    open_transcript_id: "transcript-1",
    active_runtime: null,
    created_at: "2026-03-22T09:00:00Z",
    last_activity: "2026-03-22T09:00:00Z",
    ...overrides,
  };
}

function buildSessionEntry(
  overrides: Partial<SessionEntry> = {},
): SessionEntry {
  return {
    id: "entry-1",
    transcript_id: "transcript-1",
    seq: 1,
    kind: "user_message",
    display_text: "hello",
    output: {
      type: "text",
      content: "hello",
      metadata: { entry_id: "entry-1", seq: 1 },
    },
    signals: [],
    created_at: "2026-03-22T09:00:00Z",
    ...overrides,
  };
}

describe("session API hooks", () => {
  afterEach(() => {
    useAuthStore.setState({ token: null });
    grpcMocks.unary.mockReset();
    vi.restoreAllMocks();
  });

  it("creates an empty peer session", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const postSpy = vi
      .spyOn(api, "post")
      .mockResolvedValue(sessionWire(buildSessionSummary()));
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useCreateSession(), { wrapper });

    await result.current.mutateAsync({
      labId: "lab-1",
      idempotencyKey: "operation-1",
      repos: [],
    });

    expect(postSpy).toHaveBeenCalledWith("/labs/lab-1/sessions", {
      idempotency_key: "operation-1",
      title: null,
      repos: [],
    });
  });

  it("creates a peer session from ordered repository attachments", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const postSpy = vi.spyOn(api, "post").mockResolvedValue(
      sessionWire(buildSessionSummary({
        id: "66666666-6666-6666-6666-666666666666",
      })),
    );
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useCreateSession(), { wrapper });

    await result.current.mutateAsync({
      labId: "lab-1",
      idempotencyKey: "operation-2",
      repos: [
        {
          canonicalRef: "github.com/athena/repo",
          branchName: "release/2026",
        },
      ],
    });

    expect(postSpy).toHaveBeenCalledWith("/labs/lab-1/sessions", {
      idempotency_key: "operation-2",
      title: null,
      repos: [
        {
          canonical_ref: "github.com/athena/repo",
          branch_name: "release/2026",
        },
      ],
    });
  });

  it("adds and removes exact session attachments with stable operation identities", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const postSpy = vi
      .spyOn(api, "post")
      .mockResolvedValue(sessionWire(buildSessionSummary()));
    const deleteSpy = vi.spyOn(api, "deleteJson").mockResolvedValue({
      attachment_id: "attachment-1",
      deleted: true,
      idempotent_replay: false,
    });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result: append } = renderHook(() => useAppendSessionAttachments(), {
      wrapper,
    });
    const { result: remove } = renderHook(() => useDeleteSessionAttachment(), {
      wrapper,
    });

    await append.current.mutateAsync({
      labId: "lab-1",
      sessionId: "session-1",
      idempotencyKey: "append-operation",
      repos: [
        {
          canonicalRef: "github.com/athena/repo",
          branchName: "main",
        },
      ],
    });
    await remove.current.mutateAsync({
      labId: "lab-1",
      sessionId: "session-1",
      attachmentId: "attachment-1",
      operationId: "delete-operation",
    });

    expect(postSpy).toHaveBeenCalledWith(
      "/labs/lab-1/sessions/session-1/attachments",
      {
        idempotency_key: "append-operation",
        repos: [
          {
            canonical_ref: "github.com/athena/repo",
            branch_name: "main",
          },
        ],
      },
    );
    expect(deleteSpy).toHaveBeenCalledWith(
      "/labs/lab-1/sessions/session-1/attachments/attachment-1",
      { operation_id: "delete-operation" },
    );
  });

  it("sends the stable operation identity with session archival", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const deleteSpy = vi.spyOn(api, "deleteJson").mockResolvedValue({
      session_id: "55555555-5555-5555-5555-555555555555",
      archived_session: true,
    });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useDeleteSession(), { wrapper });

    await result.current.mutateAsync({
      labId: "lab-1",
      sessionId: "55555555-5555-5555-5555-555555555555",
      operationId: "77777777-7777-7777-7777-777777777777",
    });

    expect(deleteSpy).toHaveBeenCalledWith(
      "/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555",
      {
        operation_id: "77777777-7777-7777-7777-777777777777",
      },
    );
  });

  it("keeps event history caches separate by page size", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    grpcMocks.unary.mockResolvedValue({
      events: [],
      page: {},
    });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { rerender } = renderHook(
      ({ pageSize }) => useEvents("run-1", { pageSize }),
      {
        wrapper,
        initialProps: { pageSize: 25 },
      },
    );

    await waitFor(() => {
      expect(grpcMocks.unary).toHaveBeenCalledTimes(1);
    });
    expect(grpcMocks.unary.mock.calls[0]).toEqual([
      RunEventService.method.queryRunEvents,
      {
        runIds: ["run-1"],
        eventTypes: [],
        nodeId: undefined,
        order: RunEventOrder.DESCENDING,
        page: { pageSize: 25, pageToken: undefined },
      },
    ]);

    rerender({ pageSize: 100 });

    await waitFor(() => {
      expect(grpcMocks.unary).toHaveBeenCalledTimes(2);
    });
    expect(grpcMocks.unary.mock.calls[1]?.[1]).toMatchObject({
      page: { pageSize: 100, pageToken: undefined },
    });
  });

  it("paginates event history with the opaque signed cursor", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    const signedCursor = "re1.vector-payload.vector-signature";
    grpcMocks.unary
      .mockResolvedValueOnce({
        events: [],
        page: { nextPageToken: signedCursor },
      })
      .mockResolvedValueOnce({
        events: [],
        page: {},
      });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(
      () => useEvents("run-1", { eventType: "metric", nodeId: "train" }),
      { wrapper },
    );

    await waitFor(() => {
      expect(result.current.hasNextPage).toBe(true);
    });
    await result.current.fetchNextPage();

    expect(grpcMocks.unary.mock.calls[0]).toEqual([
      RunEventService.method.queryRunEvents,
      {
        runIds: ["run-1"],
        eventTypes: [RunEventType.METRIC],
        nodeId: "train",
        order: RunEventOrder.DESCENDING,
        page: {
          pageSize: 100,
          pageToken: undefined,
        },
      },
    ]);
    expect(grpcMocks.unary.mock.calls[1]?.[1]).toEqual({
      runIds: ["run-1"],
      eventTypes: [RunEventType.METRIC],
      nodeId: "train",
      order: RunEventOrder.DESCENDING,
      page: {
        pageSize: 100,
        pageToken: signedCursor,
      },
    });
    for (const [, request] of grpcMocks.unary.mock.calls) {
      expect(request).not.toHaveProperty("direction");
      expect(request).not.toHaveProperty("cursor");
      expect(request).not.toHaveProperty("offset");
    }
  });

  it("replaces an unusable event-history continuation with a fresh snapshot", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    const signedCursor = "re1.expiring-snapshot.signature";
    grpcMocks.unary
      .mockResolvedValueOnce({
        events: [],
        page: { nextPageToken: signedCursor },
      })
      .mockRejectedValueOnce(
        new GrpcWebError(
          9,
          "event history cursor is outside retention",
          new Map(),
          [
            {
              kind: "cursor_failure",
              reason: CursorFailureReason.OUTSIDE_RETENTION,
            },
          ],
        ),
      )
      .mockResolvedValueOnce({
        events: [],
        page: {},
      });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(
      () => useEvents("run-1", { eventType: "metric", nodeId: "train" }),
      { wrapper },
    );

    await waitFor(() => {
      expect(result.current.hasNextPage).toBe(true);
    });
    await result.current.fetchNextPage();
    await waitFor(() => {
      expect(grpcMocks.unary).toHaveBeenCalledTimes(3);
      expect(result.current.error).toBeNull();
      expect(result.current.data?.pages).toHaveLength(1);
    });

    expect(grpcMocks.unary.mock.calls[1]?.[1]).toMatchObject({
      page: { pageToken: signedCursor },
    });
    expect(grpcMocks.unary.mock.calls[2]?.[1]).toMatchObject({
      page: { pageToken: undefined },
    });
  });

  it("keeps a peer's empty caller-private attachment response in its session cache", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    const getSpy = vi.spyOn(api, "get").mockResolvedValue([]);
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(
      () =>
        useSessionAttachments("lab-1", "55555555-5555-5555-5555-555555555555"),
      { wrapper },
    );

    await waitFor(() => {
      expect(getSpy).toHaveBeenCalledWith(
        "/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/attachments",
        undefined,
        { signal: expect.any(AbortSignal) },
      );
      expect(result.current.data).toEqual([]);
    });
    expect(getSpy).toHaveBeenCalledTimes(1);

    expect(
      queryClient.getQueryState(
        sessionKeys.sessionAttachments(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
        ),
      ),
    ).toBeDefined();
  });

  it("loads older Agent items through the opaque latest-page cursor", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    grpcMocks.unary
      .mockResolvedValueOnce({
        items: [
          {
            id: "entry-10",
            agentId: "transcript-1",
            sequence: 10n,
            createdAt: { seconds: 1_774_173_600n, nanos: 0 },
            content: {
              case: "assistantMessage",
              value: { text: "newest" },
            },
          },
        ],
        page: { nextPageToken: "cip2.opaque-snapshot" },
        streamCursor: "ssc1.snapshot-head",
      })
      .mockResolvedValueOnce({
        items: [
          {
            id: "entry-5",
            agentId: "transcript-1",
            sequence: 5n,
            createdAt: { seconds: 1_774_173_500n, nanos: 0 },
            content: {
              case: "assistantMessage",
              value: { text: "older" },
            },
          },
        ],
        page: {},
      });
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(
      () =>
        useSessionEntriesInfinite(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
          "transcript-1",
        ),
      { wrapper },
    );

    await waitFor(() => {
      expect(result.current.data?.pages[0].entries[0].seq).toBe(10);
    });
    expect(result.current.streamCursor).toBe("ssc1.snapshot-head");

    await result.current.fetchNextPage();

    await waitFor(() => {
      expect(grpcMocks.unary).toHaveBeenCalledTimes(2);
    });
    expect(grpcMocks.unary.mock.calls[0]?.[0]).toBe(
      AgentService.method.listAgentItems,
    );
    expect(grpcMocks.unary.mock.calls[0]?.[1]).toEqual({
      agentId: "transcript-1",
      pageAnchor: AgentItemPageAnchor.LATEST,
      page: { pageSize: 100 },
    });
    expect(grpcMocks.unary.mock.calls[1]?.[1]).toEqual({
      agentId: "transcript-1",
      pageAnchor: AgentItemPageAnchor.LATEST,
      page: { pageSize: 100, pageToken: "cip2.opaque-snapshot" },
    });
    expect(
      result.current.data?.pages.map((page) => page.entries[0].seq),
    ).toEqual([10, 5]);
    expect(result.current.streamCursor).toBe("ssc1.snapshot-head");
  });

  it("invalidates only matching preview queries for the given lab", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    const matchingPreviewKey = buildRunPreviewKey("lab-1");
    const unrelatedPreviewKey = buildRunPreviewKey("lab-2");

    queryClient.setQueryData(matchingPreviewKey, {
      readiness: { issues: [] },
      attempts: [],
    });
    queryClient.setQueryData(unrelatedPreviewKey, {
      readiness: { issues: [] },
      attempts: [],
    });
    queryClient.setQueryData(runKeys.detail("run-1"), buildRun());

    invalidateRunPreviewQueries(queryClient, "lab-1");

    await waitFor(() => {
      expect(queryClient.getQueryState(matchingPreviewKey)?.isInvalidated).toBe(
        true,
      );
    });
    expect(queryClient.getQueryState(unrelatedPreviewKey)?.isInvalidated).toBe(
      false,
    );
    expect(
      queryClient.getQueryState(runKeys.detail("run-1"))?.isInvalidated,
    ).toBe(false);
  });

  it("sends principal filtering to the server and isolates its query cache", async () => {
    const get = vi.spyOn(api, "get").mockResolvedValue({ runs: [], total: 0, has_more: false, next_offset: null });
    const options = runsInfiniteQueryOptions("lab-1", { principalUserId: "person-1" });
    await options.queryFn({ pageParam: 30 });
    expect(get).toHaveBeenCalledWith("/v1/labs/lab-1/runs", expect.objectContaining({ principal_user_id: "person-1", offset: 30 }));
    expect(options.queryKey).not.toEqual(runsInfiniteQueryOptions("lab-1").queryKey);
  });

  it("keeps domain query key factories stable for shared cache paths", () => {
    expect(runKeys.list("lab-1")).toEqual([
      "labs",
      "lab-1",
      "runs",
      "all",
      null,
      30,
      undefined,
      null,
    ]);
    expect(
      runKeys.list("lab-1", {
        scope: "session",
        sessionId: "55555555-5555-5555-5555-555555555555",
        pageSize: 50,
        status: "running",
        principalUserId: "person-1",
      }),
    ).toEqual([
      "labs",
      "lab-1",
      "runs",
      "session",
      "55555555-5555-5555-5555-555555555555",
      50,
      "running",
      "person-1",
    ]);
    expect(runKeys.detail("run-1")).toEqual(["runs", "run-1"]);
    expect(runKeys.liveEvents("run-1")).toEqual([
      "runs",
      "run-1",
      "events",
      "live",
    ]);
    expect(runKeys.latestProgress("run-1")).toEqual([
      "runs",
      "run-1",
      "progress",
      "latest",
    ]);
    expect(workspaceKeys.list("lab-1")).toEqual(["workspaces", "lab-1"]);
    expect(
      overlayKeys.attachmentInspectors(
        "lab-1",
        "55555555-5555-5555-5555-555555555555",
      ),
    ).toEqual([
      "labs",
      "lab-1",
      "overlay-surfaces",
      "attachment",
      "55555555-5555-5555-5555-555555555555",
      "inspectors",
    ]);
  });

  it("leaves returned session message state to the session stream", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const staleSession = buildSessionSummary();
    const staleTranscript: SessionTranscriptSummary = {
      id: "transcript-1",
      session_id: "55555555-5555-5555-5555-555555555555",
      ordinal: 1,
      display_name: "Agent 1",
      starter_preview: "continue",
      is_open: true,
      status: "idle",
      pending_directive_count: 0,
      model_route_id: "route-claude-3.7",
      approval_mode: "skip",
      active_runtime: null,
      created_at: "2026-03-22T09:00:00Z",
      ended_at: null,
    };
    vi.spyOn(api, "post").mockResolvedValue({
      id: "directive-1",
      agent_id: "transcript-1",
      accepted_at: "2026-03-22T09:00:01Z",
    });

    queryClient.setQueryData<SessionSummary[]>(sessionKeys.sessions("lab-1"), [
      staleSession,
    ]);
    queryClient.setQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts("lab-1", "55555555-5555-5555-5555-555555555555"),
      [staleTranscript],
    );

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => usePostSessionMessage(), { wrapper });

    await result.current.mutateAsync({
      labId: "lab-1",
      sessionId: "55555555-5555-5555-5555-555555555555",
      transcriptId: "transcript-1",
      idempotencyKey: "77777777-7777-7777-7777-777777777777",
      content: "continue",
    });

    expect(
      queryClient.getQueryData<SessionSummary[]>(
        sessionKeys.sessions("lab-1"),
      )?.[0],
    ).toEqual(staleSession);
    expect(
      queryClient.getQueryData<SessionTranscriptSummary[]>(
        sessionKeys.transcripts(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
        ),
      )?.[0],
    ).toEqual(staleTranscript);
  });

  it("clears the visible infinite transcript cache after clearing a session", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const oldEntry = buildSessionEntry({
      id: "entry-old",
      transcript_id: "transcript-1",
    });
    const newEntry = buildSessionEntry({
      id: "entry-new",
      transcript_id: "transcript-2",
    });
    const postSpy = vi.spyOn(api, "post").mockResolvedValue(mutationWire({
      status: "cleared",
      session: buildSessionSummary({
        open_transcript_id: "transcript-2",
      }),
      transcript: {
        id: "transcript-2",
        session_id: "55555555-5555-5555-5555-555555555555",
        ordinal: 2,
        display_name: "Agent 2",
        starter_preview: "Empty agent",
        is_open: true,
        status: "idle",
        pending_directive_count: 0,
        model_route_id: "route-claude-3.7",
        approval_mode: "skip",
        active_runtime: null,
        created_at: "2026-03-22T09:00:00Z",
        ended_at: null,
      },
    }));

    queryClient.setQueryData<SessionEntry[]>(
      sessionKeys.entries(
        "lab-1",
        "55555555-5555-5555-5555-555555555555",
        "transcript-1",
      ),
      [oldEntry],
    );
    queryClient.setQueryData<InfiniteData<SessionEntry[], unknown>>(
      sessionKeys.entriesInfinite(
        "lab-1",
        "55555555-5555-5555-5555-555555555555",
        "transcript-1",
      ),
      { pages: [[oldEntry]], pageParams: [undefined] },
    );
    queryClient.setQueryData<InfiniteData<SessionEntry[], unknown>>(
      sessionKeys.entriesInfinite(
        "lab-1",
        "55555555-5555-5555-5555-555555555555",
        "transcript-2",
      ),
      { pages: [[newEntry]], pageParams: [undefined] },
    );
    queryClient.setQueryData<SessionSummary[]>(sessionKeys.sessions("lab-1"), [
      buildSessionSummary({
        status: "processing",
        pending_directive_count: 1,
      }),
    ]);

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useClearSession(), { wrapper });

    await result.current.mutateAsync({
      labId: "lab-1",
      sessionId: "55555555-5555-5555-5555-555555555555",
      transcriptId: "transcript-1",
      operationId: "77777777-7777-7777-7777-777777777777",
    });

    expect(postSpy).toHaveBeenCalledWith(
      "/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents/transcript-1/clear",
      { operation_id: "77777777-7777-7777-7777-777777777777" },
    );

    expect(
      queryClient.getQueryData<SessionEntry[]>(
        sessionKeys.entries(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
          "transcript-1",
        ),
      ),
    ).toBeUndefined();
    expect(
      queryClient.getQueryData<InfiniteData<SessionEntry[], unknown>>(
        sessionKeys.entriesInfinite(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
          "transcript-1",
        ),
      ),
    ).toBeUndefined();
    expect(
      queryClient.getQueryData<InfiniteData<SessionEntry[], unknown>>(
        sessionKeys.entriesInfinite(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
          "transcript-2",
        ),
      ),
    ).toBeUndefined();
    expect(
      queryClient.getQueryData<SessionEntry[]>(
        sessionKeys.liveEntries(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
          "transcript-1",
        ),
      ),
    ).toEqual([]);
    expect(
      queryClient.getQueryData<SessionEntry[]>(
        sessionKeys.liveEntries(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
          "transcript-2",
        ),
      ),
    ).toEqual([]);
    expect(
      queryClient.getQueryData<SessionSummary[]>(
        sessionKeys.sessions("lab-1"),
      )?.[0],
    ).toEqual(
      expect.objectContaining({
        open_transcript_id: "transcript-2",
        status: "idle",
        pending_directive_count: 0,
      }),
    );
  });

  it("updates the canonical session attachment cache after a reconcile", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const staleContext = buildSessionAttachment({
      attachment_id: "context-1",
      head_sha: "stale-head-sha",
      published_head_sha: "published-sha",
    });
    const updatedContext = buildSessionAttachment({
      attachment_id: "context-1",
      head_sha: "reconciled-head-sha",
      published_head_sha: "published-sha",
    });
    const untouchedContext = buildSessionAttachment({
      attachment_id: "context-2",
      head_sha: "untouched-head-sha",
    });

    queryClient.setQueryData<SessionAttachmentSummary[]>(
      sessionKeys.sessionAttachments(
        "lab-1",
        "55555555-5555-5555-5555-555555555555",
      ),
      [staleContext, untouchedContext],
    );
    vi.spyOn(api, "post").mockResolvedValue(updatedContext);

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );
    const { result } = renderHook(() => useReconcileSessionAttachment(), {
      wrapper,
    });

    await result.current.mutateAsync({
      labId: "lab-1",
      sessionId: "55555555-5555-5555-5555-555555555555",
      attachmentId: "context-1",
      expectedVersion: 1,
      mode: "rebase",
    });

    expect(
      queryClient.getQueryData<SessionAttachmentSummary[]>(
        sessionKeys.sessionAttachments(
          "lab-1",
          "55555555-5555-5555-5555-555555555555",
        ),
      ),
    ).toEqual([updatedContext, untouchedContext]);
  });

  it("invalidates matching preview queries after prepare-and-start succeeds", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const matchingPreviewKey = buildRunPreviewKey("lab-1");
    const unrelatedPreviewKey = buildRunPreviewKey("lab-2");
    vi.spyOn(api, "post").mockResolvedValue(buildRun({ id: "run-created-1" }));

    queryClient.setQueryData(matchingPreviewKey, {
      readiness: { issues: [] },
      attempts: [],
    });
    queryClient.setQueryData(unrelatedPreviewKey, {
      readiness: { issues: [] },
      attempts: [],
    });

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(() => usePrepareAndStartRun(), { wrapper });

    await result.current.mutateAsync({
      idempotency_key: "launch-prepare-preview-invalidation",
      lab_id: "lab-1",
      run_profile: DEFAULT_RUN_PROFILE_SELECTION,
      workflow: {
        workflow_key: TEST_WORKFLOW_KEY,
        source_id: "attachment:11111111-1111-1111-1111-111111111111",
      },
    });

    await waitFor(() => {
      expect(queryClient.getQueryState(matchingPreviewKey)?.isInvalidated).toBe(
        true,
      );
    });
    expect(queryClient.getQueryState(unrelatedPreviewKey)?.isInvalidated).toBe(
      false,
    );
  });

  it("forwards an inline run profile through prepare-and-start mutations", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const run_profile = {
      source: "inline" as const,
      document: fromJson(RunProfileSpecSchema, {
        execution: {
          defaults: {
            placement: {
              priority: 5,
              backends: { backends: ['EXECUTION_BACKEND_KUBERNETES'] },
              queueTimeoutSeconds: 300,
            },
          },
        },
      }),
    };
    vi.spyOn(api, "post").mockResolvedValue(buildRun({ id: "run-created-1" }));

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const prepareHook = renderHook(() => usePrepareAndStartRun(), { wrapper });

    await prepareHook.result.current.mutateAsync({
      idempotency_key: "launch-inline-prepare",
      lab_id: "lab-1",
      workflow: {
        workflow_key: TEST_WORKFLOW_KEY,
        source_id: "attachment:11111111-1111-1111-1111-111111111111",
      },
      run_profile,
    });

    expect(api.post).toHaveBeenNthCalledWith(
      1,
      "/v1/labs/lab-1/runs/prepare-and-start",
      expect.objectContaining({
        workflow: {
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
          workflow_key: TEST_WORKFLOW_KEY,
        },
        run_profile: { ...run_profile, document: toJson(RunProfileSpecSchema, run_profile.document) },
      }),
    );
  });

  it("forwards workflow inputs through preview and prepare-and-start", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    const seed = integerWorkflowInputDraft("7").input!;
    const mode = stringWorkflowInputDraft("train").input!;
    const inputs = { seed, mode };
    const serializedInputs = {
      seed: { newValue: { integerDecimal: "7" } },
      mode: { newValue: { stringValue: "train" } },
    };
    vi.spyOn(api, "post").mockResolvedValue({
      ...buildRun({ id: "run-created-1" }),
      execution_plan_preview: {
        payload: {
          workflow_spec: {
            interface: { inputs: [], outputs: [] },
            ir: { nodes: [], outputs: {} },
          },
          input_values: {},
          root_code_ref: {
            repo_url: "https://github.com/test/repo.git",
            commit_sha: "abc1234",
          },
          execution_policies: defaultExecutionPolicies,
          execution: {},
        },
      },
      nodes: [],
      readiness: { issues: [] },
    });

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const prepareHook = renderHook(() => usePrepareAndStartRun(), { wrapper });

    renderHook(
      () =>
        usePreviewRun({
          lab_id: "lab-1",
          workflow: {
            workflow_key: TEST_WORKFLOW_KEY,
            source_id: "attachment:11111111-1111-1111-1111-111111111111",
          },
          run_profile: DEFAULT_RUN_PROFILE_SELECTION,
          inputs,
        }),
      { wrapper },
    );
    await waitFor(() => {
      expect(api.post).toHaveBeenNthCalledWith(
        1,
        "/v1/labs/lab-1/runs/preview",
        expect.objectContaining({ inputs: serializedInputs }),
      );
    });
    await prepareHook.result.current.mutateAsync({
      idempotency_key: "launch-input-prepare",
      lab_id: "lab-1",
      workflow: {
        workflow_key: TEST_WORKFLOW_KEY,
        source_id: "attachment:11111111-1111-1111-1111-111111111111",
      },
      run_profile: DEFAULT_RUN_PROFILE_SELECTION,
      inputs,
    });

    expect(api.post).toHaveBeenNthCalledWith(
      1,
      "/v1/labs/lab-1/runs/preview",
      expect.objectContaining({
        workflow: {
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
          workflow_key: TEST_WORKFLOW_KEY,
        },
        inputs: serializedInputs,
      }),
    );
    expect(api.post).toHaveBeenNthCalledWith(
      2,
      "/v1/labs/lab-1/runs/prepare-and-start",
      expect.objectContaining({
        workflow: {
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
          workflow_key: TEST_WORKFLOW_KEY,
        },
        inputs: serializedInputs,
      }),
    );
    expect(
      runKeys.preview({
        lab_id: "lab-1",
        workflow: {
          workflow_key: TEST_WORKFLOW_KEY,
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
        },
        run_profile: DEFAULT_RUN_PROFILE_SELECTION,
        inputs: { seed: integerWorkflowInputDraft("1").input! },
      }),
    ).not.toEqual(
      runKeys.preview({
        lab_id: "lab-1",
        workflow: {
          workflow_key: TEST_WORKFLOW_KEY,
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
        },
        run_profile: DEFAULT_RUN_PROFILE_SELECTION,
        inputs: { seed: integerWorkflowInputDraft("2").input! },
      }),
    );
  });

  it("forwards a run profile through preview requests and keys", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
      },
    });
    const run_profile = {
      source: "inline" as const,
      document: fromJson(RunProfileSpecSchema, {
        execution: {
          defaults: {
            placement: {
              priority: 9,
              backends: { backends: ['EXECUTION_BACKEND_DOCKER'] },
              maxExecutionSeconds: 120,
            },
          },
        },
      }),
    };
    vi.spyOn(api, "post").mockResolvedValue({
      execution_plan_preview: {
        payload: {
          workflow_spec: {
            interface: { inputs: [], outputs: [] },
            ir: { nodes: [], outputs: {} },
          },
          input_values: {},
          root_code_ref: {
            repo_url: "https://github.com/test/repo.git",
            commit_sha: "abc1234",
          },
          execution_policies: defaultExecutionPolicies,
          execution: {},
        },
      },
      nodes: [],
      readiness: { issues: [] },
    });

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    renderHook(
      () =>
        usePreviewRun({
          lab_id: "lab-1",
          workflow: {
            workflow_key: TEST_WORKFLOW_KEY,
            source_id: "attachment:11111111-1111-1111-1111-111111111111",
          },
          run_profile,
        }),
      { wrapper },
    );

    await waitFor(() => {
      expect(api.post).toHaveBeenCalledWith(
        "/v1/labs/lab-1/runs/preview",
        expect.objectContaining({ run_profile: { ...run_profile, document: toJson(RunProfileSpecSchema, run_profile.document) } }),
      );
    });
    expect(
      runKeys.preview({
        lab_id: "lab-1",
        workflow: {
          workflow_key: TEST_WORKFLOW_KEY,
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
        },
        run_profile: {
          source: "inline",
          document: fromJson(RunProfileSpecSchema, { execution: { defaults: { placement: { priority: 1 } } } }),
        },
      }),
    ).not.toEqual(
      runKeys.preview({
        lab_id: "lab-1",
        workflow: {
          workflow_key: TEST_WORKFLOW_KEY,
          source_id: "attachment:11111111-1111-1111-1111-111111111111",
        },
        run_profile: {
          source: "inline",
          document: fromJson(RunProfileSpecSchema, { execution: { defaults: { placement: { priority: 2 } } } }),
        },
      }),
    );
  });

});

describe("team cache invalidation hooks", () => {
  afterEach(() => {
    useAuthStore.setState({ token: null });
    vi.restoreAllMocks();
  });

  it("preserves active-team caches after approving a login session", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    queryClient.setQueryData(["currentUser"], { id: "user-1" });
    queryClient.setQueryData(["teams"], [{ id: "team-1" }]);
    queryClient.setQueryData(["teams", "team-1", "labs"], {
      labs: [],
      total: 0,
    });
    vi.spyOn(api, "approveLoginSession").mockResolvedValue({
      status: "approved",
    });

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(() => useApproveLoginSession(), { wrapper });

    await result.current.mutateAsync("55555555-5555-5555-5555-555555555555");

    await waitFor(() => {
      expect(queryClient.getQueryState(["currentUser"])?.isInvalidated).toBe(
        false,
      );
      expect(queryClient.getQueryState(["teams"])?.isInvalidated).toBe(false);
      expect(
        queryClient.getQueryState(["teams", "team-1", "labs"])?.isInvalidated,
      ).toBe(false);
    });
  });

  it("invalidates active-team caches after activating a team", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    queryClient.setQueryData(["currentUser"], {
      id: "user-1",
      selected_team_id: "team-1",
    });
    queryClient.setQueryData(
      ["teams"],
      [
        { id: "team-1", is_selected: true },
        { id: "team-2", is_selected: false },
      ],
    );
    queryClient.setQueryData(["teams", "team-1", "labs"], {
      labs: [],
      total: 0,
    });
    vi.spyOn(api, "post").mockResolvedValue({ selected_team_id: "team-2" });

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(() => useSelectTeam(), { wrapper });

    await result.current.mutateAsync("team-2");

    expect(queryClient.getQueryData(["currentUser"])).toMatchObject({
      selected_team_id: "team-2",
    });
    expect(queryClient.getQueryData(["teams"])).toEqual([
      expect.objectContaining({ id: "team-1", is_selected: false }),
      expect.objectContaining({ id: "team-2", is_selected: true }),
    ]);

    await waitFor(() => {
      expect(queryClient.getQueryState(["currentUser"])?.isInvalidated).toBe(
        true,
      );
      expect(queryClient.getQueryState(["teams"])?.isInvalidated).toBe(true);
      expect(
        queryClient.getQueryState(["teams", "team-1", "labs"])?.isInvalidated,
      ).toBe(true);
    });
  });

  it("invalidates active-team caches after accepting an invite", async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    });
    queryClient.setQueryData(["currentUser"], { id: "user-1" });
    queryClient.setQueryData(["teams"], [{ id: "team-1" }]);
    queryClient.setQueryData(["teams", "team-1", "labs"], {
      labs: [],
      total: 0,
    });
    vi.spyOn(api, "post").mockResolvedValue({
      id: "member-1",
      team_id: "team-2",
      user_id: "user-1",
      user_email: "user@example.com",
      user_display_name: "User",
      role: "member",
      created_at: "2026-04-01T00:00:00Z",
    });

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    );

    const { result } = renderHook(() => useAcceptInvite(), { wrapper });

    await result.current.mutateAsync({ token: "token-123" });

    await waitFor(() => {
      expect(queryClient.getQueryState(["currentUser"])?.isInvalidated).toBe(
        true,
      );
      expect(queryClient.getQueryState(["teams"])?.isInvalidated).toBe(true);
      expect(
        queryClient.getQueryState(["teams", "team-1", "labs"])?.isInvalidated,
      ).toBe(true);
    });
  });
});
