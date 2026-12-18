import type { JsonValue } from '@bufbuild/protobuf'
import { decodeAgentSummary, decodeQueueSummary } from '@/api/sessionAdapter'
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import { api, isAmbiguousMutationOutcome } from '../client'
import { agentItemEntry } from '../agentItemAdapter'
import { grpcWebUnary } from '../grpcWeb'
import { clearSessionEntryCaches, refreshSessionEntrySnapshot } from '../sessionEntryCache'
import { AGENT_ITEM_PAGE_SIZE, sessionKeys } from '../sessionKeys'
import {
  applySessionMutationState,
  closeSessionTranscriptLocally,
  refreshSessionMutationState,
  replayAmbiguousMutationOnce,
  upsertSessionTranscript,
} from '../sessionTranscriptMutationState'
import { AgentItemPageAnchor } from '../generated/proto/athena/session/v1/agent_pb'
import { AgentService } from '../generated/proto/athena/session/v1/session_service_pb'
import {
  clearSession,
  closeSessionTranscript,
  createSessionTranscript,
  patchSessionTranscriptModel,
  postSessionMessage,
  renameSessionTranscript,
  type PostSessionMessageRequest,
  type RespondToSessionPermissionRequest,
  type RespondToSessionUserInputRequest,
  respondToSessionPermissionRequest,
  respondToSessionUserInputRequest,
  resumeSessionTranscript,
  setSessionTranscriptApprovalMode,
  setSessionTranscriptMemoryNamespaces,
  stopSessionTranscript,
  type StopSessionTranscriptRequest,
} from '../sessionTranscriptRequests'
import type { SessionEntry, SessionSummary, SessionTranscriptSummary } from '@/types'

export function useSessionTranscripts(labId: string, sessionId: string | null, options?: { enabled?: boolean }) {
  return useQuery({
    queryKey: sessionKeys.transcripts(labId, sessionId),
    queryFn: () => api.get<JsonValue[]>(`/v1/labs/${labId}/sessions/${sessionId}/agents`).then((values) => values.map(decodeAgentSummary)),
    enabled: !!labId && !!sessionId && (options?.enabled ?? true),
  })
}

export function useSessionTranscript(
  labId: string,
  sessionId: string | null,
  transcriptId: string | null,
  options?: { enabled?: boolean },
) {
  return useQuery({
    queryKey: sessionKeys.transcript(labId, sessionId, transcriptId),
    queryFn: () =>
      api.get<JsonValue>(`/v1/labs/${labId}/sessions/${sessionId}/agents/${transcriptId}`).then(decodeAgentSummary),
    enabled: !!labId && !!sessionId && !!transcriptId && (options?.enabled ?? true),
  })
}

export function useCreateSessionTranscript() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: createSessionTranscript,
    onSuccess: (created, variables) => {
      queryClient.setQueryData<SessionTranscriptSummary[]>(
        sessionKeys.transcripts(variables.labId, variables.sessionId),
        (current) => upsertSessionTranscript(current, created),
      )
      queryClient.setQueryData<SessionSummary[]>(
        sessionKeys.sessions(variables.labId),
        (current) =>
          current?.map((session) =>
            session.id === variables.sessionId
              ? {
                  ...session,
                  open_transcript_id: created.id,
                  active_runtime: null,
                }
              : session,
          ) ?? current,
      )
    },
  })
}

export function usePatchSessionTranscriptModel() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: patchSessionTranscriptModel,
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
    },
  })
}

export function useRenameSessionTranscript() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: renameSessionTranscript,
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
    },
  })
}

export function useSetSessionTranscriptApprovalMode() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: setSessionTranscriptApprovalMode,
    onMutate: async (variables) => {
      const transcriptsKey = sessionKeys.transcripts(variables.labId, variables.sessionId)
      const transcriptKey = sessionKeys.transcript(variables.labId, variables.sessionId, variables.transcriptId)
      await Promise.all([
        queryClient.cancelQueries({ queryKey: transcriptsKey, exact: true }),
        queryClient.cancelQueries({ queryKey: transcriptKey, exact: true }),
      ])
      const previousTranscripts = queryClient.getQueryData<SessionTranscriptSummary[]>(transcriptsKey)
      const previousTranscript = queryClient.getQueryData<SessionTranscriptSummary>(transcriptKey)
      const previousListed = previousTranscripts?.find((t) => t.id === variables.transcriptId)
      const previousListedModes = previousListed
        ? { approval_mode: previousListed.approval_mode, effective_approval_mode: previousListed.effective_approval_mode }
        : undefined
      const previousExactModes = previousTranscript
        ? { approval_mode: previousTranscript.approval_mode, effective_approval_mode: previousTranscript.effective_approval_mode }
        : undefined
      const rank = { ask: 0, edits: 1, skip: 2 } as const
      const applyOptimisticMode = (t: SessionTranscriptSummary): SessionTranscriptSummary => ({
        ...t,
        approval_mode: variables.approvalMode,
        effective_approval_mode: !t.parent_agent_id
          ? variables.approvalMode
          : t.effective_approval_mode && rank[variables.approvalMode] < rank[t.effective_approval_mode]
            ? variables.approvalMode
            : t.effective_approval_mode,
      })

      queryClient.setQueryData<SessionTranscriptSummary[]>(transcriptsKey, (current) =>
        current?.map((t) => (t.id === variables.transcriptId ? applyOptimisticMode(t) : t)),
      )
      queryClient.setQueryData<SessionTranscriptSummary>(transcriptKey, (current) =>
        current ? applyOptimisticMode(current) : current,
      )

      return { previousExactModes, previousListedModes, transcriptKey, transcriptsKey }
    },
    onError: (_error, variables, context) => {
      if (context?.previousListedModes) {
        const prev = context.previousListedModes
        queryClient.setQueryData<SessionTranscriptSummary[]>(context.transcriptsKey, (current) =>
          current?.map((t) => (t.id === variables.transcriptId ? { ...t, ...prev } : t)),
        )
      }
      if (context?.previousExactModes) {
        const prev = context.previousExactModes
        queryClient.setQueryData<SessionTranscriptSummary>(context.transcriptKey, (current) =>
          current ? { ...current, ...prev } : current,
        )
      }
    },
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
      queryClient.setQueryData<SessionTranscriptSummary>(
        sessionKeys.transcript(variables.labId, variables.sessionId, variables.transcriptId),
        result.transcript,
      )
    },
  })
}

export function useSetSessionTranscriptMemoryNamespaces() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: setSessionTranscriptMemoryNamespaces,
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
      queryClient.setQueryData<SessionTranscriptSummary>(
        sessionKeys.transcript(variables.labId, variables.sessionId, variables.transcriptId),
        result.transcript,
      )
    },
  })
}

export function useResumeSessionTranscript() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: resumeSessionTranscript,
    onSuccess: (resumed, variables) => {
      queryClient.setQueryData<SessionTranscriptSummary[]>(
        sessionKeys.transcripts(variables.labId, variables.sessionId),
        (current) => upsertSessionTranscript(current, resumed),
      )
      queryClient.setQueryData<SessionSummary[]>(
        sessionKeys.sessions(variables.labId),
        (current) =>
          current?.map((session) =>
            session.id === variables.sessionId
              ? {
                  ...session,
                  open_transcript_id: resumed.id,
                  active_runtime: null,
                }
              : session,
          ) ?? current,
      )
    },
  })
}

export function useCloseSessionTranscript() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: closeSessionTranscript,
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
      queryClient.invalidateQueries({
        queryKey: sessionKeys.queue(variables.labId, variables.sessionId, variables.transcriptId),
      })
    },
  })
}

export interface SessionEntryPage {
  entries: SessionEntry[]
  nextPageToken: string | null
  streamCursor: string | null
}

export function useSessionEntriesInfinite(
  labId: string,
  sessionId: string | null,
  transcriptId: string | null,
  limit = AGENT_ITEM_PAGE_SIZE,
) {
  const snapshots = useInfiniteQuery({
    queryKey: sessionKeys.entriesInfinite(labId, sessionId, transcriptId, limit),
    queryFn: async ({ pageParam, signal }): Promise<SessionEntryPage> => {
      const response = await grpcWebUnary(
        AgentService.method.listAgentItems,
        {
          agentId: transcriptId ?? '',
          pageAnchor: AgentItemPageAnchor.LATEST,
          page: {
            pageSize: limit,
            ...(pageParam !== undefined ? { pageToken: pageParam } : {}),
          },
        },
        { signal },
      )
      return {
        entries: response.items.map(agentItemEntry),
        nextPageToken: response.page?.nextPageToken ?? null,
        streamCursor: response.streamCursor ?? null,
      }
    },
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (lastPage) => lastPage.nextPageToken ?? undefined,
    enabled: !!labId && !!sessionId && !!transcriptId,
  })
  const live = useQuery({
    queryKey: sessionKeys.liveEntries(labId, sessionId, transcriptId),
    queryFn: async (): Promise<SessionEntry[]> => [],
    initialData: [] as SessionEntry[],
    enabled: false,
  })
  return {
    ...snapshots,
    liveEntries: live.data,
    streamCursor: snapshots.data?.pages[0]?.streamCursor ?? null,
  }
}

export function useSessionQueue(labId: string, sessionId: string | null, transcriptId: string | null) {
  return useQuery({
    queryKey: sessionKeys.queue(labId, sessionId, transcriptId),
    queryFn: () =>
      api.get<JsonValue>(`/labs/${labId}/sessions/${sessionId}/agents/${transcriptId}/queue`).then(decodeQueueSummary),
    enabled: !!labId && !!sessionId && !!transcriptId,
  })
}

export function usePostSessionMessage() {
  const queryClient = useQueryClient()
  const refreshMessageState = (variables: PostSessionMessageRequest) => {
    void queryClient
      .invalidateQueries({
        queryKey: sessionKeys.queue(variables.labId, variables.sessionId, variables.transcriptId),
      })
      .catch(() => {})
    // Keep the local occurrence until authoritative history carries its exact
    // operation identity. A missing occurrence leaves the pending row intact.
    void refreshSessionEntrySnapshot(queryClient, variables.labId, variables.sessionId, variables.transcriptId).catch(
      () => {},
    )
  }
  return useMutation({
    retry: false,
    // The same Agent and idempotency key identify the already-dispatched
    // operation, so one replay recovers a lost acknowledgement safely.
    mutationFn: (variables: PostSessionMessageRequest) => replayAmbiguousMutationOnce(postSessionMessage, variables),
    onSuccess: (_receipt, variables) => {
      refreshMessageState(variables)
    },
    onError: (error, variables) => {
      // A failed replay cannot prove rejection. Refresh the exact
      // Agent while the optimistic occurrence remains available for recovery.
      if (isAmbiguousMutationOutcome(error)) refreshMessageState(variables)
    },
  })
}

export function useClearSession() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: clearSession,
    onSuccess: (result, variables) => {
      clearSessionEntryCaches(queryClient, variables.labId, variables.sessionId, variables.transcriptId)
      if (result.transcript.id !== variables.transcriptId) {
        clearSessionEntryCaches(queryClient, variables.labId, variables.sessionId, result.transcript.id)
      }
      queryClient.setQueryData<SessionTranscriptSummary[]>(
        sessionKeys.transcripts(variables.labId, variables.sessionId),
        (current) =>
          upsertSessionTranscript(closeSessionTranscriptLocally(current, variables.transcriptId), result.transcript),
      )
      applySessionMutationState(queryClient, variables.labId, result)
      queryClient.invalidateQueries({
        queryKey: sessionKeys.transcripts(variables.labId, variables.sessionId),
        exact: true,
      })
      queryClient.invalidateQueries({
        queryKey: sessionKeys.queue(variables.labId, variables.sessionId, variables.transcriptId),
      })
    },
  })
}

export function useStopSessionTranscript() {
  const queryClient = useQueryClient()
  return useMutation({
    retry: false,
    mutationFn: (variables: StopSessionTranscriptRequest) =>
      replayAmbiguousMutationOnce(stopSessionTranscript, variables),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({
        queryKey: sessionKeys.sessions(variables.labId),
        exact: true,
      })
      queryClient.invalidateQueries({
        queryKey: sessionKeys.transcripts(variables.labId, variables.sessionId),
      })
    },
    onError: (error, variables) => {
      if (isAmbiguousMutationOutcome(error)) refreshSessionMutationState(queryClient, variables)
    },
  })
}

export function useRespondToSessionUserInputRequest() {
  const queryClient = useQueryClient()
  return useMutation({
    retry: false,
    mutationFn: (variables: RespondToSessionUserInputRequest) =>
      replayAmbiguousMutationOnce(respondToSessionUserInputRequest, variables),
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
      queryClient.invalidateQueries({
        queryKey: sessionKeys.queue(variables.labId, variables.sessionId, variables.transcriptId),
      })
    },
    onError: (error, variables) => {
      if (isAmbiguousMutationOutcome(error)) refreshSessionMutationState(queryClient, variables)
    },
  })
}

export function useRespondToSessionPermissionRequest() {
  const queryClient = useQueryClient()
  return useMutation({
    retry: false,
    mutationFn: (variables: RespondToSessionPermissionRequest) =>
      replayAmbiguousMutationOnce(respondToSessionPermissionRequest, variables),
    onSuccess: (result, variables) => {
      applySessionMutationState(queryClient, variables.labId, result)
      queryClient.invalidateQueries({
        queryKey: sessionKeys.queue(variables.labId, variables.sessionId, variables.transcriptId),
      })
    },
    onError: (error, variables) => {
      if (isAmbiguousMutationOutcome(error)) refreshSessionMutationState(queryClient, variables)
    },
  })
}
