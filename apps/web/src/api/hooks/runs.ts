import { useInfiniteQuery, useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query'

import { api } from '../client'
import type { RunDecision } from '../runDecision'
import { grpcWebUnary } from '../grpcWeb'
import { RunService } from '../generated/proto/athena/run/v1/run_service_pb'
import { runKeys, workspaceKeys } from '../queryKeys'
import {
  serializeRunInputs,
  serializeRunProfileSelection,
  type PrepareAndStartRunRequest,
  type RunRequestOptions,
  type RunPreviewRequest,
} from '../runRequests'
import {
  invalidateRunListQueries,
  invalidateRunPreviewQueries,
  invalidateRunQueries,
  reconcileDeletedRunCaches,
} from '../runCache'
import { sessionKeys } from '../sessionKeys'
import type {
  Run,
  RunControlReceipt,
  RunLaunchReceipt,
  RunAttemptIo,
  RunDeleteResult,
  RunInspect,
  RunNodeSessions,
  RunPreview,
  RunSummary,
} from '@/types'

type RunsPage = {
  runs: RunSummary[]
  total: number
  has_more: boolean
  next_offset: number | null
}

export function useRuns(
  labId: string,
  options?: {
    status?: string
    principalUserId?: string | null
    pageSize?: number
    scope?: 'session' | 'all'
    sessionId?: string | null
    enabled?: boolean
  }
) {
  return useInfiniteQuery(runsInfiniteQueryOptions(labId, options))
}

export function runsInfiniteQueryOptions(
  labId: string,
  options?: {
    status?: string
    principalUserId?: string | null
    pageSize?: number
    scope?: 'session' | 'all'
    sessionId?: string | null
    enabled?: boolean
  }
) {
  const pageSize = options?.pageSize ?? 30
  const scope = options?.scope ?? 'all'
  const sessionId = scope === 'session' ? (options?.sessionId ?? null) : null
  return {
    queryKey: runKeys.list(labId, {
      scope,
      sessionId,
      pageSize,
      status: options?.status,
      principalUserId: options?.principalUserId,
    }),
    queryFn: async ({ pageParam = 0 }) => {
      const data = await api.get<RunsPage>(
        `/v1/labs/${labId}/runs`,
        {
          scope,
          session_id: sessionId ?? undefined,
          principal_user_id: options?.principalUserId ?? undefined,
          status: options?.status,
          limit: pageSize,
          offset: pageParam,
        }
      )
      return data
    },
    initialPageParam: 0,
    getNextPageParam: (lastPage: RunsPage) => lastPage.next_offset ?? undefined,
    enabled: !!labId && (options?.enabled ?? true) && (scope !== 'session' || !!sessionId),
    staleTime: 0,
  }
}

export function runQueryOptions(runId: string) {
  return {
    queryKey: runKeys.detail(runId),
    queryFn: ({ signal }: { signal: AbortSignal }) => api.get<Run>(`/v1/runs/${runId}`, undefined, { signal }),
    enabled: !!runId,
    staleTime: 3000,
  }
}

function runLaunchPayload(data: {
  inputs?: RunRequestOptions['inputs']
  run_profile?: RunRequestOptions['run_profile']
}) {
  const payload: {
    inputs?: ReturnType<typeof serializeRunInputs>
    run_profile?: ReturnType<typeof serializeRunProfileSelection>
  } = {}
  if (data.inputs !== undefined) payload.inputs = serializeRunInputs(data.inputs)
  if (data.run_profile !== undefined) payload.run_profile = serializeRunProfileSelection(data.run_profile)
  return payload
}

export function useRunsByIds(runIds: string[]) {
  return useQueries({
    queries: runIds.map((runId) => runQueryOptions(runId)),
  })
}

export function useRunNodeSessions(
  runId: string,
  nodeId: string,
  options?: { enabled?: boolean; refetchInterval?: number | false },
) {
  return useQuery({
    queryKey: runKeys.nodeSessions(runId, nodeId),
    queryFn: () => api.get<RunNodeSessions>(`/runs/${runId}/node-sessions`, {
      node_id: nodeId,
    }),
    enabled: !!runId && !!nodeId && (options?.enabled ?? true),
    refetchInterval: options?.refetchInterval ?? false,
    staleTime: 0,
  })
}

export function useRunAttemptIo(
  runId: string,
  attemptId: string,
  options?: { enabled?: boolean; refetchInterval?: number | false },
) {
  return useQuery({
    queryKey: runKeys.attemptIo(runId, attemptId),
    queryFn: () => api.get<RunAttemptIo>(`/runs/${runId}/attempts/${attemptId}/io`),
    enabled: !!runId && !!attemptId && (options?.enabled ?? true),
    refetchInterval: options?.refetchInterval ?? false,
    staleTime: 0,
  })
}

export function useRunInspect(runId: string, options?: { enabled?: boolean }) {
  return useQuery({
    queryKey: runKeys.inspect(runId),
    queryFn: () => api.get<RunInspect>(`/v1/runs/${runId}/inspect`),
    enabled: !!runId && (options?.enabled ?? true),
    staleTime: 3000,
  })
}

export function usePreviewRun(
  request: RunPreviewRequest | null,
  options?: { enabled?: boolean }
) {
  const enabled = !!request && (options?.enabled ?? true)
  return useQuery({
    queryKey: runKeys.preview(request),
    queryFn: () => api.post<RunPreview>(`/v1/labs/${request!.lab_id}/runs/preview`, {
      workflow: request!.workflow,
      ...runLaunchPayload(request!),
    }),
    enabled,
    refetchOnWindowFocus: false,
    staleTime: 30_000,
  })
}

export function usePrepareAndStartRun() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: PrepareAndStartRunRequest) =>
      api.post<RunLaunchReceipt>(`/v1/labs/${data.lab_id}/runs/prepare-and-start`, {
        idempotency_key: data.idempotency_key,
        ...(data.upload_code_bundle ? { upload_code_bundle: true } : {}),
        ...(data.launch_transcript_id
          ? { launch_transcript_id: data.launch_transcript_id }
          : {}),
        name: data.name,
        workflow: data.workflow,
        ...runLaunchPayload(data),
      }),
    onSuccess: (data, variables) => {
      // The launch receipt omits the graph and attempts; the detail query owns hydration.
      queryClient.invalidateQueries({ queryKey: runKeys.detail(data.id), exact: true })
      invalidateRunListQueries(queryClient)
      invalidateRunPreviewQueries(queryClient, variables.lab_id)
      queryClient.invalidateQueries({ queryKey: workspaceKeys.root() })
      queryClient.invalidateQueries({ queryKey: sessionKeys.root(variables.lab_id) })
    },
  })
}

function useRunMutation(endpoint: 'start' | 'pause') {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (runId: string) => api.post<RunControlReceipt>(`/v1/runs/${runId}/${endpoint}`),
    onSuccess: (_receipt, runId) => invalidateRunQueries(queryClient, runId),
  })
}

export function useStartRun() {
  return useRunMutation('start')
}
export function usePauseRun() { return useRunMutation('pause') }
export function useResumeRun() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ runId, reviewId, input }: { runId: string; reviewId: string; input?: RunDecision }) => api.resumeRun(runId, reviewId, input),
    onSuccess: (_receipt, { runId }) => invalidateRunQueries(queryClient, runId),
  })
}
export function useKillRun() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (request: { runId: string; idempotencyKey: string }) =>
      grpcWebUnary(RunService.method.killRun, request),
    onSuccess: (_snapshot, { runId }) => invalidateRunQueries(queryClient, runId),
  })
}

export function useDeleteRun() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (runId: string) => api.delete<RunDeleteResult>(`/v1/runs/${runId}`),
    onSuccess: (_result, runId) => {
      reconcileDeletedRunCaches(queryClient, [runId])
      invalidateRunListQueries(queryClient)
    },
  })
}

export function useBulkDeleteRuns() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (runIds: string[]) =>
      api.post<RunDeleteResult>('/runs/bulk-delete', { run_ids: runIds }),
    onSuccess: (_result, runIds) => {
      reconcileDeletedRunCaches(queryClient, runIds)
      invalidateRunListQueries(queryClient)
    },
  })
}

// Events (infinite scroll with cursor-based pagination)
