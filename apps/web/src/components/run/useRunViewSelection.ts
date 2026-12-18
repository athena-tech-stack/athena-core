import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'

import { runKeys } from '@/api/queryKeys'
import type { LabRunRemovalSignal } from '@/hooks/useLabEvents'
import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'

export type ExclusiveType = 'gates' | 'artifacts' | 'events'
type SidebarScope = 'all' | 'session'

export interface RunInteractionOptions {
  shiftKey: boolean
  metaKey: boolean
  ctrlKey: boolean
  orderedRunIds: string[]
}

interface UseRunViewSelectionParams {
  initialRunId: string | null
  labId: string
  sessionId: string | null
  sidebarScope: SidebarScope
  externalRunRemovalSignal?: LabRunRemovalSignal | null
  onRunSelected?: (runId: string | null) => void
  openRequest?: RunOpenRequest | null
  onRunInteraction?: () => void
}

interface UseRunViewSelectionResult {
  selectedRunId: string | null
  selectedRunIds: string[]
  selectedRunIdSet: Set<string>
  eyeRunIds: ReadonlySet<string>
  activeExclusive: {
    type: ExclusiveType
    runId: string
    openRequest?: RunOpenRequest
  } | null
  availableRunIds: string[]
  hasResolvedRunList: boolean
  awaitingAutoSelection: boolean
  handleToggleEye: (targetRunId: string, options: RunInteractionOptions) => void
  handleToggleExclusive: (type: ExclusiveType, targetRunId: string) => void
  handleSelectRun: (targetRunId: string) => void
  handleInteractRun: (targetRunId: string, options: RunInteractionOptions) => void
  handleAvailableRunIdsChange: (runIds: string[]) => void
  applyRunRemoval: (removedRunIds: Set<string>) => void
  clearAllOverlays: () => void
}

interface CachedRunListPage {
  runs: Array<{ id: string }>
}

function cachedRunListSnapshot(
  queryClient: ReturnType<typeof useQueryClient>,
  queryKey: ReturnType<typeof runKeys.list>,
): {
  hasResolvedRunList: boolean
  availableRunIds: string[]
} {
  const cachedList = queryClient.getQueryData<{
    pages?: CachedRunListPage[]
  }>(queryKey)
  if (cachedList === undefined) {
    return {
      hasResolvedRunList: false,
      availableRunIds: [],
    }
  }

  return {
    hasResolvedRunList: true,
    availableRunIds: cachedList?.pages?.flatMap((page) => page.runs.map((run) => run.id)) ?? [],
  }
}

export function useRunViewSelection({
  initialRunId,
  labId,
  sessionId,
  sidebarScope,
  externalRunRemovalSignal = null,
  onRunSelected,
  openRequest = null,
  onRunInteraction,
}: UseRunViewSelectionParams): UseRunViewSelectionResult {
  const queryClient = useQueryClient()
  const runListQueryKey = useMemo(
    () => runKeys.list(labId, {
      scope: sidebarScope,
      sessionId: sidebarScope === 'session' ? sessionId : null,
    }),
    [labId, sessionId, sidebarScope],
  )
  const initialCachedList = useMemo(
    () => cachedRunListSnapshot(queryClient, runListQueryKey),
    [queryClient, runListQueryKey],
  )

  const [selectedRunId, setSelectedRunId] = useState<string | null>(initialRunId)
  const [selectedRunIds, setSelectedRunIds] = useState<string[]>(
    initialRunId ? [initialRunId] : [],
  )
  const [selectionAnchorRunId, setSelectionAnchorRunId] = useState<string | null>(initialRunId)
  const [eyeRunIds, setEyeRunIds] = useState<Set<string>>(new Set())
  const eyeAnchorRunId = useRef<string | null>(null)
  const [activeExclusive, setActiveExclusive] = useState<{
    type: ExclusiveType
    runId: string
    openRequest?: RunOpenRequest
  } | null>(null)
  const [availableRunIds, setAvailableRunIds] = useState<string[]>(initialCachedList.availableRunIds)
  const [hasResolvedRunList, setHasResolvedRunList] = useState(initialCachedList.hasResolvedRunList)
  const handledOpenVersion = useRef<number | null>(null)
  const selectedRunIdRef = useRef<string | null>(initialRunId)
  const lastHandledExternalRunRemovalSignalId = useRef<number | null>(null)

  useEffect(() => {
    if (!openRequest || handledOpenVersion.current === openRequest.version) return
    handledOpenVersion.current = openRequest.version
    selectedRunIdRef.current = openRequest.runId
    setSelectedRunId(openRequest.runId)
    setSelectedRunIds(openRequest.inspector?.runIds ?? [openRequest.runId])
    setSelectionAnchorRunId(openRequest.runId)
    setEyeRunIds(new Set(openRequest.inspector?.runIds ?? []))
    eyeAnchorRunId.current = null
    setActiveExclusive(openRequest.gateId ? { type: 'gates', runId: openRequest.runId, openRequest } : openRequest.artifactId ? { type: 'artifacts', runId: openRequest.runId, openRequest } : null)
  }, [openRequest])

  useLayoutEffect(() => {
    selectedRunIdRef.current = selectedRunId
  }, [selectedRunId])

  const handleToggleEye = useCallback((targetRunId: string, options: RunInteractionOptions) => {
    onRunInteraction?.()
    const { shiftKey, metaKey, ctrlKey, orderedRunIds } = options
    const anchorIndex = orderedRunIds.indexOf(eyeAnchorRunId.current ?? targetRunId)
    const targetIndex = orderedRunIds.indexOf(targetRunId)
    eyeAnchorRunId.current = targetRunId
    setActiveExclusive(null)
    if (metaKey || ctrlKey) {
      setEyeRunIds((previous) => {
        const next = new Set(previous)
        if (shiftKey) {
          const range = anchorIndex >= 0 && targetIndex >= 0
            ? orderedRunIds.slice(Math.min(anchorIndex, targetIndex), Math.max(anchorIndex, targetIndex) + 1)
            : [targetRunId]
          for (const runId of range) next.add(runId)
        } else if (next.has(targetRunId)) {
          next.delete(targetRunId)
        } else {
          next.add(targetRunId)
        }
        return next
      })
      return
    }
    setEyeRunIds((previous) =>
      previous.size === 1 && previous.has(targetRunId) ? new Set() : new Set([targetRunId])
    )
  }, [onRunInteraction])

  const handleToggleExclusive = useCallback((type: ExclusiveType, targetRunId: string) => {
    onRunInteraction?.()
    setEyeRunIds(new Set())
    eyeAnchorRunId.current = null
    setActiveExclusive((previous) =>
      previous?.type === type && previous.runId === targetRunId ? null : { type, runId: targetRunId }
    )
    setSelectedRunId(targetRunId)
    onRunSelected?.(targetRunId)
  }, [onRunInteraction, onRunSelected])

  const handleSelectRun = useCallback((targetRunId: string) => {
    onRunInteraction?.()
    if (eyeRunIds.size > 0) eyeAnchorRunId.current = targetRunId
    setSelectedRunId(targetRunId)
    setSelectedRunIds([targetRunId])
    setSelectionAnchorRunId(targetRunId)
    setActiveExclusive((previous) => previous ? { type: previous.type, runId: targetRunId } : previous)
    setEyeRunIds((previous) => previous.size > 0 ? new Set([targetRunId]) : previous)
    onRunSelected?.(targetRunId)
  }, [eyeRunIds.size, onRunInteraction, onRunSelected])

  const handleInteractRun = useCallback((targetRunId: string, options: RunInteractionOptions) => {
    onRunInteraction?.()
    const { shiftKey, metaKey, ctrlKey, orderedRunIds } = options
    const toggleSelection = metaKey || ctrlKey
    const rangeSelection = shiftKey && toggleSelection

    if (toggleSelection && eyeRunIds.size > 0) {
      handleToggleEye(targetRunId, options)
      return
    }
    if (eyeRunIds.size > 0) eyeAnchorRunId.current = targetRunId

    let nextSelectedRunIds = [targetRunId]
    let nextSelectedRunId = targetRunId
    if (rangeSelection && orderedRunIds.length > 0) {
      const anchor = (
        selectionAnchorRunId && orderedRunIds.includes(selectionAnchorRunId)
          ? selectionAnchorRunId
          : selectedRunId
      ) ?? targetRunId
      const anchorIndex = orderedRunIds.indexOf(anchor)
      const targetIndex = orderedRunIds.indexOf(targetRunId)
      if (anchorIndex !== -1 && targetIndex !== -1) {
        const [start, end] = anchorIndex < targetIndex
          ? [anchorIndex, targetIndex]
          : [targetIndex, anchorIndex]
        nextSelectedRunIds = orderedRunIds.slice(start, end + 1)
      }
    } else if (toggleSelection) {
      const nextSelectedRunIdSet = new Set(selectedRunIds)
      if (nextSelectedRunIdSet.has(targetRunId) && nextSelectedRunIdSet.size > 1) {
        nextSelectedRunIdSet.delete(targetRunId)
        nextSelectedRunIds = selectedRunIds.filter((runId) => nextSelectedRunIdSet.has(runId))
        nextSelectedRunId = nextSelectedRunIds[nextSelectedRunIds.length - 1] ?? targetRunId
      } else {
        nextSelectedRunIdSet.add(targetRunId)
        nextSelectedRunIds = orderedRunIds.filter((runId) => nextSelectedRunIdSet.has(runId))
      }
    }

    setSelectedRunIds(nextSelectedRunIds)
    setSelectionAnchorRunId(targetRunId)
    setSelectedRunId(nextSelectedRunId)
    setActiveExclusive((previous) => previous ? { type: previous.type, runId: nextSelectedRunId } : previous)
    setEyeRunIds((previous) => previous.size > 0 ? new Set([nextSelectedRunId]) : previous)
    onRunSelected?.(nextSelectedRunId)
  }, [eyeRunIds, handleToggleEye, onRunInteraction, onRunSelected, selectedRunId, selectedRunIds, selectionAnchorRunId])

  const handleAvailableRunIdsChange = useCallback((runIds: string[]) => {
    setHasResolvedRunList(true)
    setAvailableRunIds(runIds)
    if (runIds.length === 0 || selectedRunIdRef.current
      || (openRequest && handledOpenVersion.current !== openRequest.version)) {
      return
    }
    const nextRunId = runIds[0]
    selectedRunIdRef.current = nextRunId
    setSelectedRunId(nextRunId)
    setSelectedRunIds([nextRunId])
    setSelectionAnchorRunId(nextRunId)
    onRunSelected?.(nextRunId)
  }, [onRunSelected, openRequest])

  useEffect(() => {
    const cachedList = cachedRunListSnapshot(queryClient, runListQueryKey)
    setHasResolvedRunList(cachedList.hasResolvedRunList)
    setAvailableRunIds(cachedList.availableRunIds)
  }, [queryClient, runListQueryKey])

  const pickFallbackRunId = useCallback((deletedRunIds: Set<string>): string | null => {
    const cachedList = queryClient.getQueryData<{
      pages?: Array<{ runs: Array<{ id: string }> }>
    }>(runListQueryKey)
    const candidateIds = cachedList?.pages?.flatMap((page) => page.runs.map((candidate) => candidate.id)) ?? []
    return candidateIds.find((candidateId) => !deletedRunIds.has(candidateId)) ?? null
  }, [queryClient, runListQueryKey])

  const reconcileRemoval = useCallback((removedRunIds: Set<string>) => {
    if (removedRunIds.size === 0) {
      return
    }
    if (eyeAnchorRunId.current && removedRunIds.has(eyeAnchorRunId.current)) {
      eyeAnchorRunId.current = null
    }

    const selectionAffected = (
      (selectedRunId ? removedRunIds.has(selectedRunId) : false)
      || selectedRunIds.some((runId) => removedRunIds.has(runId))
    )
    const eyeAffected = Array.from(eyeRunIds).some((runId) => removedRunIds.has(runId))
    const exclusiveAffected = activeExclusive ? removedRunIds.has(activeExclusive.runId) : false
    const anchorAffected = selectionAnchorRunId ? removedRunIds.has(selectionAnchorRunId) : false
    if (!selectionAffected && !eyeAffected && !exclusiveAffected && !anchorAffected) {
      return
    }

    const currentSelectedRunId = selectedRunId || null
    const remainingSelectedRunIds = selectedRunIds.filter((runId) => !removedRunIds.has(runId))
    const nextSelectedRunId = selectionAffected
      ? (
          currentSelectedRunId && !removedRunIds.has(currentSelectedRunId)
            ? currentSelectedRunId
            : remainingSelectedRunIds[remainingSelectedRunIds.length - 1] ?? pickFallbackRunId(removedRunIds)
        )
      : currentSelectedRunId
    const nextSelectedRunIds = selectionAffected
      ? (
          nextSelectedRunId
            ? (remainingSelectedRunIds.length > 0 ? remainingSelectedRunIds : [nextSelectedRunId])
            : []
        )
      : remainingSelectedRunIds
    const nextSelectionAnchorRunId = (
      selectionAnchorRunId && !removedRunIds.has(selectionAnchorRunId)
        ? selectionAnchorRunId
        : nextSelectedRunId
    ) ?? null
    const nextEyeRunIds = new Set(
      Array.from(eyeRunIds).filter((runId) => !removedRunIds.has(runId)),
    )
    const nextActiveExclusive = activeExclusive && removedRunIds.has(activeExclusive.runId)
      ? null
      : activeExclusive

    setSelectedRunId(nextSelectedRunId ?? null)
    setSelectedRunIds(nextSelectedRunIds)
    setSelectionAnchorRunId(nextSelectionAnchorRunId)
    setEyeRunIds(nextEyeRunIds)
    setActiveExclusive(nextActiveExclusive)
    if (nextSelectedRunId !== currentSelectedRunId) {
      onRunSelected?.(nextSelectedRunId)
    }
  }, [
    activeExclusive,
    eyeRunIds,
    onRunSelected,
    pickFallbackRunId,
    selectedRunId,
    selectedRunIds,
    selectionAnchorRunId,
  ])

  const removalHandler = useRef<typeof reconcileRemoval | null>(reconcileRemoval)
  useLayoutEffect(() => {
    removalHandler.current = reconcileRemoval
    return () => { removalHandler.current = null }
  }, [reconcileRemoval])
  const applyRunRemoval = useCallback((removedRunIds: Set<string>) => {
    removalHandler.current?.(removedRunIds)
  }, [])

  useEffect(() => {
    if (!externalRunRemovalSignal) {
      return
    }
    if (lastHandledExternalRunRemovalSignalId.current === externalRunRemovalSignal.deliveryId) {
      return
    }

    lastHandledExternalRunRemovalSignalId.current = externalRunRemovalSignal.deliveryId
    applyRunRemoval(new Set([externalRunRemovalSignal.event.runId]))
  }, [applyRunRemoval, externalRunRemovalSignal])

  const clearAllOverlays = useCallback(() => {
    onRunInteraction?.()
    setEyeRunIds(new Set())
    eyeAnchorRunId.current = null
    setActiveExclusive(null)
  }, [onRunInteraction])

  const selectedRunIdSet = useMemo(() => new Set(selectedRunIds), [selectedRunIds])
  const awaitingAutoSelection = !selectedRunId && (!hasResolvedRunList || availableRunIds.length > 0)

  return {
    selectedRunId,
    selectedRunIds,
    selectedRunIdSet,
    eyeRunIds,
    activeExclusive,
    availableRunIds,
    hasResolvedRunList,
    awaitingAutoSelection,
    handleToggleEye,
    handleToggleExclusive,
    handleSelectRun,
    handleInteractRun,
    handleAvailableRunIdsChange,
    applyRunRemoval,
    clearAllOverlays,
  }
}
