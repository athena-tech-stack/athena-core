import { useInfiniteQuery, useMutation, useMutationState, useQuery, useQueryClient } from '@tanstack/react-query'
import { create, toJson, type JsonValue } from '@bufbuild/protobuf'
import { GateBudgetSchema } from '@/api/generated/proto/athena/run/v1/profile_pb'

import { api } from '../client'
import { runKeys } from '../queryKeys'
import { decodeGateFirings, decodeGateInspect, decodeRunOverlay } from '../gateAdapter'

interface SetGateBudgetRequest {
  idempotency_key: string
  budget: JsonValue
}

/** One explicit browser Gate mutation. Reuse it only to retry that action. */
export interface GateMutationIntent {
  readonly idempotencyKey: string
}

interface SetGateBudgetVariables {
  runId: string
  gateId: string
  budget: number | null
  intent: GateMutationIntent
}

const setGateBudgetMutationKey = ['gates', 'set-budget'] as const

/** Call at the dialog-confirm/user-action boundary, before the first request attempt. */
export function gateMutationIntent(): GateMutationIntent {
  return { idempotencyKey: crypto.randomUUID() }
}

export function useRunOverlay(runId: string) {
  return useQuery({
    queryKey: runKeys.overlay(runId),
    queryFn: async () => decodeRunOverlay(await api.get<JsonValue>(`/v1/runs/${runId}/overlay`)),
    enabled: !!runId,
  })
}

export function useGateInspect(
  runId: string,
  gateId: string | null | undefined,
  options?: { enabled?: boolean },
) {
  return useQuery({
    queryKey: runKeys.gateInspect(runId, gateId ?? ''),
    queryFn: async () => decodeGateInspect(await api.get<JsonValue>(`/v1/runs/${runId}/overlay/gates/${gateId}/inspect`)),
    enabled: !!runId && !!gateId && (options?.enabled ?? true),
  })
}

export function useGateFirings(
  runId: string,
  gateId: string | null | undefined,
  options?: { enabled?: boolean; pageSize?: number },
) {
  const pageSize = Math.min(Math.max(options?.pageSize ?? 25, 1), 100)
  return useInfiniteQuery({
    queryKey: runKeys.gateFirings(runId, gateId ?? '', pageSize),
    queryFn: async ({ pageParam }) => decodeGateFirings(await api.get<JsonValue>(
      `/v1/runs/${runId}/overlay/gates/${gateId}/firings`,
      {
        limit: pageSize,
        before_sequence: pageParam ?? undefined,
      },
    )),
    refetchInterval: (query) => query.state.data?.pages.some((page) =>
      page.firings.some((firing) =>
        firing.has_open_reviews
        || firing.actions.some((action) => action.status === 'pending')),
    ) ? 1000 : false,
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) =>
      lastPage.has_more && lastPage.next_before_sequence
        ? lastPage.next_before_sequence
        : undefined,
    enabled: !!runId && !!gateId && (options?.enabled ?? true),
  })
}

export function usePendingGateBudgetIds(runId: string) {
  // A mutation observer tracks only its latest call; the cache retains every pending gate.
  const pending = useMutationState({
    filters: { mutationKey: setGateBudgetMutationKey, status: 'pending' },
    select: (mutation) => mutation.state.variables as SetGateBudgetVariables,
  })
  return pending.filter((variables) => variables.runId === runId).map((variables) => variables.gateId)
}

export function useSetGateBudget() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationKey: setGateBudgetMutationKey,
    mutationFn: ({
      runId,
      gateId,
      budget,
      intent,
    }: SetGateBudgetVariables) => {
      const request: SetGateBudgetRequest = {
        budget: toJson(GateBudgetSchema, create(GateBudgetSchema, { budget: budget === null
          ? { case: 'unlimited', value: {} }
          : { case: 'remaining', value: BigInt(budget) } })),
        idempotency_key: intent.idempotencyKey,
      }
      return api.put<JsonValue>(`/v1/runs/${runId}/overlay/gates/${gateId}/budget`, request).then(decodeGateInspect)
    },
    onSuccess: (_, variables) => {
      return queryClient.invalidateQueries({ queryKey: runKeys.overlay(variables.runId) })
    },
  })
}
