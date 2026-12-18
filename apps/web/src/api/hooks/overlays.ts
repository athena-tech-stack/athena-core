import { useEffect, useRef } from 'react'
import { useInfiniteQuery, useMutation, useQueries, useQuery, useQueryClient } from '@tanstack/react-query'

import { api } from '../client'
import {
  recoverRunEventHistoryQuery,
  RunEventHistoryCursorError,
  runEventHistoryQueryOptions,
} from '../runEventHistory'
import { artifactKeys, overlayKeys, runKeys } from '../queryKeys'
import { useRunEventHistoryReady } from '@/context/RunEventHistoryBridgeContext'
import { getInspectorStateKey, clearInspectorState } from '@/utils/inspectorState'
import {
  overlaySurfaceInspectorPath,
  overlaySurfaceInspectorsPath,
  overlaySurfaceTargets,
  type AttachmentOverlaySurfaceTarget,
  type OverlaySurfaceSelection,
  type OverlaySurfaceTarget,
} from '@/utils/overlaySurfaceTargets'
import type {
  Artifact,
  ArtifactDataDescriptor,
  ArtifactLineage,
  Event,
  LatestProgress,
  OverlayInspectorRuntimeRow,
} from '@/types'

interface OverlayInspectorInput {
  package_name: string
  display_name?: string
  inputs?: unknown
}

interface CreateOverlayInspectorVariables {
  target: AttachmentOverlaySurfaceTarget
  data: OverlayInspectorInput
}

interface DeleteOverlayInspectorVariables {
  target: OverlaySurfaceTarget
  inspectorId: string
  overlayItemId: string
}

function overlayInspectorsQueryKey(target: OverlaySurfaceTarget) {
  return overlayKeys.attachmentInspectors(target.labId, target.attachmentId)
}

export function useEvents(
  runId: string,
  options?: { eventType?: string; nodeId?: string; pageSize?: number }
) {
  const queryClient = useQueryClient()
  const historyReady = useRunEventHistoryReady(runId)
  const eventType = options?.eventType
  const nodeId = options?.nodeId
  const pageSize = options?.pageSize
  const queryOptions = runEventHistoryQueryOptions(runId, options)
  const query = useInfiniteQuery({
    ...queryOptions,
    enabled: !!runId && historyReady,
  })
  const recoveredErrorRef = useRef<unknown>(null)

  useEffect(() => {
    const error = query.error
    if (
      !runId
      || !(error instanceof RunEventHistoryCursorError)
      || recoveredErrorRef.current === error
    ) {
      return
    }
    recoveredErrorRef.current = error
    void recoverRunEventHistoryQuery(queryClient, runId, {
      eventType,
      nodeId,
      pageSize,
    }).catch(() => {
      // The replacement first-page query owns its resulting cache error.
    })
  }, [
    eventType,
    nodeId,
    pageSize,
    query.error,
    queryClient,
    runId,
  ])

  return query
}

export function useLiveEvents(runId: string) {
  return useQuery({
    queryKey: runKeys.liveEvents(runId),
    queryFn: () => [] as Event[],
    enabled: !!runId,
    staleTime: Infinity,
  })
}

export function useLatestProgress(runId: string) {
  return useQuery({
    queryKey: runKeys.latestProgress(runId),
    queryFn: () =>
      api.get<{ progress: Record<string, LatestProgress> }>(
        '/v1/events/progress/latest',
        { run_id: runId }
      ),
    enabled: !!runId,
    staleTime: 30_000,
  })
}

// Artifacts
export function useArtifacts(runId: string, labId: string) {
  return useQuery({
    queryKey: artifactKeys.list(runId, labId),
    queryFn: () =>
      api.get<{ artifacts: Artifact[]; total: number; has_more: boolean }>('/v1/artifacts', {
        run_id: runId,
        lab_id: labId,
      }),
    enabled: !!runId && !!labId,
  })
}

interface ArtifactExplorerPage {
  artifacts: Artifact[]
  total: number
  has_more: boolean
  offset: number
}

export function useArtifactExplorer(runId: string, labId: string) {
  return useInfiniteQuery({
    queryKey: artifactKeys.explorer(runId, labId),
    initialPageParam: 0,
    queryFn: async ({ pageParam }): Promise<ArtifactExplorerPage> => ({
      ...await api.get<Omit<ArtifactExplorerPage, 'offset'>>('/v1/artifacts', {
        run_id: runId,
        lab_id: labId,
        limit: 100,
        offset: pageParam,
      }),
      offset: pageParam,
    }),
    getNextPageParam: lastPage => (
      lastPage.has_more ? lastPage.offset + lastPage.artifacts.length : undefined
    ),
    enabled: !!runId && !!labId,
  })
}

export function artifactQueryOptions(artifactId: string) {
  return {
    queryKey: artifactKeys.detail(artifactId),
    queryFn: () => api.get<Artifact>(`/v1/artifacts/${artifactId}`),
  }
}

export function useArtifact(artifactId: string) {
  return useQuery({ ...artifactQueryOptions(artifactId), enabled: !!artifactId })
}

export function useArtifactLineage(artifactId: string) {
  return useQuery({
    queryKey: artifactKeys.lineage(artifactId),
    queryFn: () => api.get<ArtifactLineage>(`/v1/artifacts/${artifactId}/lineage`),
    enabled: !!artifactId,
  })
}

export function acquireArtifactDownload(artifactId: string) {
  return api.get<ArtifactDataDescriptor>(`/artifacts/${artifactId}/data`, {
    download: true,
  })
}

export function useOverlayInspectors(
  target: OverlaySurfaceSelection,
) {
  const targets = overlaySurfaceTargets(target)
  const queries = useQueries({
    queries: targets.map((overlayTarget) => ({
      queryKey: overlayInspectorsQueryKey(overlayTarget),
      queryFn: () =>
        api.get<{ inspectors: OverlayInspectorRuntimeRow[]; total: number }>(
          overlaySurfaceInspectorsPath(overlayTarget),
        ),
      enabled: true,
    })),
  })

  const inspectors = queries.flatMap((query) => query.data?.inspectors ?? [])
  const total = queries.reduce((sum, query) => sum + (query.data?.total ?? 0), 0)
  const firstError = queries.find((query) => query.error != null)
  const hasAnySnapshot = queries.length === 0 || queries.some((query) => query.data !== undefined)
  const hasCompleteSnapshot = queries.every((query) => query.data !== undefined)

  return {
    data: hasAnySnapshot ? { inspectors, total } : undefined,
    isLoading: queries.some((query) => query.isLoading),
    isFetching: queries.some((query) => query.isFetching),
    isError: queries.some((query) => query.isError),
    error: hasCompleteSnapshot ? null : firstError?.error ?? null,
    refetch: () => Promise.all(queries.map((query) => query.refetch())),
  }
}

// Overlay inspectors
export function useCreateOverlayInspector() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ target, data }: CreateOverlayInspectorVariables) =>
      api.post<OverlayInspectorRuntimeRow>(overlaySurfaceInspectorsPath(target), data),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({
        queryKey: overlayInspectorsQueryKey(variables.target),
      })
    },
  })
}

export function useDeleteOverlayInspector() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ target, inspectorId }: DeleteOverlayInspectorVariables) =>
      api.delete(overlaySurfaceInspectorPath(target, inspectorId)),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({
        queryKey: overlayInspectorsQueryKey(variables.target),
      })
      clearInspectorState(getInspectorStateKey(variables.target.labId, variables.overlayItemId))
    },
  })
}
