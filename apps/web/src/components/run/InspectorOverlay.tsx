import StateView from '@/components/ui/StateView'

import { useEffect, useMemo, useRef, useState } from 'react'
import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'
import { ArrowUpRightFromSquare, Eye, FolderOpen, LayoutGrid, PanelsTopLeft, Plus, RotateCw, Trash2 } from 'lucide-react'

import {
  useCreateOverlayInspector,
  useDeleteOverlayInspector,
  useOverlayInspectors,
} from '@/api/hooks'
import AddInspectorModal from '@/components/panels/AddInspectorModal'
import CenteredLoader from '@/components/ui/CenteredLoader'
import { useBindDiscoveryTarget, useDiscoveryOptional } from '@/context/DiscoveryContext'
import {
  buildAttachableInspectorOptions,
  resolveRuntimeOverlayInspector,
  type OverlayInspectorItem,
} from '@/utils/overlayInspectors'
import {
  matchesOverlaySurfaceDiscoveryTarget,
  overlaySurfaceDiscoveryTarget,
  overlaySurfaceTargets,
  resolveAttachmentOverlaySurfaceTarget,
  resolveOverlaySurfaceSelection,
} from '@/utils/overlaySurfaceTargets'
import type { InspectorOption } from '@/utils/inspectorSource'
import { buildInspectorTabUrl } from '@/utils/inspectorTabUrl'
import {
  loadInspectorOverlayPreferences,
  saveInspectorOverlayPreferences,
  type InspectorOverlayLayout,
} from '@/utils/inspectorPreferences'
import { buildRuntimeOverlayInspectorId } from '@/utils/overlayInspectorId'
import RunPopupContainer from './RunPopupContainer'
import RunPaneHeader, { RUN_PANE_CONTROL_HEIGHT } from './RunPaneHeader'
import InspectorBridgePanel, { type InspectorBridgePanelHandle } from './InspectorBridgePanel'

const INSPECTOR_HEADER_CONTROL = 'flex shrink-0 items-center rounded-md border border-purple-500/25 text-purple-400 transition-colors hover:border-purple-500/40'
const INSPECTOR_LAYOUT_OPTION = 'flex items-center justify-center p-1 transition-colors'

interface InspectorOverlayProps {
  visible?: boolean
  runIds: string[]
  labId: string
  attachmentId?: string | null
  attachmentIds?: string[] | null
  attachmentSourceLoading?: boolean
  attachmentSourceError?: boolean
  onRetryAttachmentSource?: () => void
  rightOffset: number
  openRequest?: RunOpenRequest | null
}

export default function InspectorOverlay({
  visible = true,
  runIds,
  labId,
  attachmentId = null,
  attachmentIds = null,
  attachmentSourceLoading = false,
  attachmentSourceError = false,
  onRetryAttachmentSource,
  rightOffset,
  openRequest = null,
}: InspectorOverlayProps) {
  const inspectorPanels = useRef(new Map<string, InspectorBridgePanelHandle>())
  const initialPreferences = useMemo(() => loadInspectorOverlayPreferences(labId), [labId])
  const [layout, setLayout] = useState<InspectorOverlayLayout>(() => (
    openRequest?.inspector ? 'tabs' : initialPreferences.layout
  ))
  const [selectedInspectorId, setSelectedInspectorId] = useState<string | null>(() => (
    openRequest?.inspector
      ? buildRuntimeOverlayInspectorId(openRequest.inspector.id)
      : initialPreferences.selectedInspectorId
  ))
  useEffect(() => {
    if (!openRequest?.inspector) return
    setSelectedInspectorId(buildRuntimeOverlayInspectorId(openRequest.inspector.id))
    setLayout('tabs')
  }, [openRequest])
  const [tabOrder, setTabOrder] = useState<string[]>(() => initialPreferences.tabOrder)
  const hasMountedPreferencesRef = useRef(false)
  useEffect(() => {
    if (!hasMountedPreferencesRef.current) {
      hasMountedPreferencesRef.current = true
      return
    }
    saveInspectorOverlayPreferences(labId, {
      layout,
      selectedInspectorId,
      tabOrder,
    })
  }, [labId, layout, selectedInspectorId, tabOrder])
  const [draggedTabId, setDraggedTabId] = useState<string | null>(null)
  const [dropTargetId, setDropTargetId] = useState<string | null>(null)
  const [showAddModal, setShowAddModal] = useState(false)
  const discovery = useDiscoveryOptional()
  const overlayTarget = useMemo(
    () => resolveOverlaySurfaceSelection({
      labId,
      attachmentId,
      attachmentIds,
    }),
    [attachmentId, attachmentIds, labId],
  )
  const sourceSelectionResolved = attachmentId !== null || attachmentIds !== null
  const hasOverlaySources = overlaySurfaceTargets(overlayTarget).length > 0
  useBindDiscoveryTarget(overlaySurfaceDiscoveryTarget(overlayTarget), { priority: 1 })
  const overlayQuery = useOverlayInspectors(
    overlayTarget,
  )
  const createOverlayInspector = useCreateOverlayInspector()
  const deleteOverlayInspector = useDeleteOverlayInspector()

  const isDiscoveryTargetAligned = matchesOverlaySurfaceDiscoveryTarget(
    discovery?.target,
    overlayTarget,
  )
  const isInspectorCatalogLoading = attachmentSourceLoading || (
    hasOverlaySources
    && Boolean(discovery)
    && (!isDiscoveryTargetAligned || discovery?.isLoading === true)
  )

  const runtimeRows = useMemo(
    () => overlayQuery.data?.inspectors ?? [],
    [overlayQuery.data?.inspectors],
  )
  const isRuntimeLoading = overlayQuery.isLoading

  const effectiveInspectors = useMemo(() => {
    if (!isDiscoveryTargetAligned || !discovery) {
      return runtimeRows.map((row) => resolveRuntimeOverlayInspector(row, []))
    }
    return runtimeRows.map((row) =>
      resolveRuntimeOverlayInspector(row, discovery.surfaceInspectors, discovery.sources)
    )
  }, [discovery, isDiscoveryTargetAligned, runtimeRows])

  // Only reorder the tab strip. Moving iframe DOM nodes can reload their documents.
  const orderedTabs = useMemo(() => {
    const remaining = new Map(effectiveInspectors.map((item) => [item.overlayItemId, item]))
    const ordered = tabOrder.flatMap((id) => {
      const item = remaining.get(id)
      remaining.delete(id)
      return item ? [item] : []
    })
    return [...ordered, ...remaining.values()]
  }, [effectiveInspectors, tabOrder])

  const orderIndexById = useMemo(
    () => new Map(orderedTabs.map((item, index) => [item.overlayItemId, index])),
    [orderedTabs],
  )

  const linkedInspectorId = openRequest?.inspector
    ? buildRuntimeOverlayInspectorId(openRequest.inspector.id)
    : null
  const hasSelectedInspector = selectedInspectorId !== null
    && effectiveInspectors.some((item) => item.overlayItemId === selectedInspectorId)
  const missingLinkedInspector = linkedInspectorId !== null
    && selectedInspectorId === linkedInspectorId
    && !hasSelectedInspector
  // Wait for in-flight attachment queries before picking a fallback tab so
  // faster attachments do not flash and jump once earlier attachments resolve.
  const waitingForInitialSelection = isRuntimeLoading && !hasSelectedInspector
  const activeInspectorId = hasSelectedInspector
    ? selectedInspectorId
    : (missingLinkedInspector || waitingForInitialSelection)
      ? undefined
      : orderedTabs[0]?.overlayItemId

  const duplicateNameCounts = useMemo(() => {
    const counts = new Map<string, number>()
    ;(discovery?.surfaceInspectors ?? []).forEach((inspector) => {
      counts.set(inspector.name, (counts.get(inspector.name) ?? 0) + 1)
    })
    return counts
  }, [discovery?.surfaceInspectors])

  const attachableInspectors = useMemo(
    () => (
      isDiscoveryTargetAligned && discovery
        ? buildAttachableInspectorOptions(
            discovery.surfaceInspectors,
            discovery.sources,
          )
        : []
    ),
    [
      discovery,
      isDiscoveryTargetAligned,
    ],
  )

  const ariaLabel = runIds.length === 1 ? 'Inspectors' : `Inspectors · ${runIds.length} runs`

  const handleAddInspector = async (inspector: InspectorOption) => {
    if (inspector.sourceKind !== 'attachment') return
    const target = resolveAttachmentOverlaySurfaceTarget(
      overlayTarget,
      inspector.attachmentId,
    )
    if (!target) return
    const created = await createOverlayInspector.mutateAsync({
      target,
      data: {
        package_name: inspector.packageName,
        display_name: inspector.displayName ?? inspector.packageName,
        inputs: {},
      },
    })
    setSelectedInspectorId(buildRuntimeOverlayInspectorId(created.id))
  }

  const handleRemoveRuntimeInspector = async (inspector: OverlayInspectorItem) => {
    if (
      inspector.attachedKind !== 'runtime'
      || !inspector.runtimeInspectorId
      || deleteOverlayInspector.isPending
    ) {
      return
    }
    const target = resolveAttachmentOverlaySurfaceTarget(
      overlayTarget,
      inspector.attachmentId,
    )
    if (!target) return
    const removingActive = inspector.overlayItemId === activeInspectorId
    const currentOrder = orderedTabs.map((item) => item.overlayItemId)
    const removedIndex = currentOrder.indexOf(inspector.overlayItemId)
    const nextSelectedId = removingActive
      ? (currentOrder[removedIndex + 1] ?? currentOrder[removedIndex - 1] ?? null)
      : null
    try {
      await deleteOverlayInspector.mutateAsync({
        target,
        inspectorId: inspector.runtimeInspectorId,
        overlayItemId: inspector.overlayItemId,
      })
      setTabOrder((previous) => previous.filter((id) => id !== inspector.overlayItemId))
      if (removingActive) {
        setSelectedInspectorId(nextSelectedId)
      }
    } catch {
      // Mutation error state is surfaced via deleteOverlayInspector.error.
    }
  }

  const isOverlayLoading = attachmentSourceLoading || isInspectorCatalogLoading || isRuntimeLoading
  const discoveryReadFailed = isDiscoveryTargetAligned && discovery?.loadError === true
  const overlayReadFailed = overlayQuery.error != null && runtimeRows.length === 0
  const loadError = attachmentSourceError || discoveryReadFailed || overlayReadFailed
  const retryReads = () => Promise.all([
    onRetryAttachmentSource?.(),
    discovery?.refetchDiscovery(),
    overlayQuery.refetch(),
  ])

  return (
    <div hidden={!visible}>
      <RunPopupContainer
        ariaLabel={ariaLabel}
        rightOffset={rightOffset}
      >
        <div className={`relative h-full overflow-hidden bg-bg ${effectiveInspectors.length > 0 ? '' : 'p-4'}`}>
          {loadError && effectiveInspectors.length === 0 ? (
            <StateView
              scope="pane"
              icon={FolderOpen}
              title="Inspectors are unavailable"
              description="The inspector catalog could not be loaded."
              onRetry={retryReads}
            />
          ) : isOverlayLoading && (effectiveInspectors.length === 0 || missingLinkedInspector || waitingForInitialSelection) ? (
            <CenteredLoader className="h-full" label="Loading inspectors" />
          ) : missingLinkedInspector && !isOverlayLoading ? (
            <StateView scope="pane" title="Inspector unavailable" onRetry={retryReads} />
          ) : !sourceSelectionResolved ? (
            <StateView
              scope="pane"
              icon={FolderOpen}
              title="Inspector source unavailable"
              description="Open a session to inspect its repository attachments."
            />
          ) : !hasOverlaySources ? (
            <StateView
              kind="empty"
              scope="pane"
              icon={FolderOpen}
              title="No attachment sources"
              description="Add a repository to the active session to discover inspectors."
            />
          ) : effectiveInspectors.length === 0 ? (
            <StateView
              kind="empty"
              scope="pane"
              icon={Eye}
              title="No inspectors attached"
              description="Add an inspector to visualize metrics and artifacts."
              action={(
                <div className="flex flex-col items-center">
                  <button
                    onClick={() => setShowAddModal(true)}
                    className="flex items-center gap-1 text-xs text-purple-400 transition-colors hover:text-purple-300"
                  >
                    <Plus className="h-3.5 w-3.5" />
                    Attach inspector
                  </button>
                  {runIds.length === 1 ? (
                    <span className="mt-4 flex items-center gap-1.5 text-[11px] font-normal text-fg-subtle">
                      <kbd className="inline-flex items-center rounded border border-line bg-bg-secondary px-1.5 py-0.5 font-mono text-[10px] leading-none text-fg-muted shadow-[0_1px_0_0_rgba(255,255,255,0.04)]">
                        ⇧
                      </kbd>
                      <span>+</span>
                      <Eye aria-hidden="true" className="h-3 w-3 text-fg-muted" />
                      <span>to multi-select</span>
                    </span>
                  ) : null}
                </div>
              )}
            />
          ) : (
            <div className="flex h-full min-h-0 flex-col">
              <RunPaneHeader divider={false}>
                <div className="flex min-w-0 flex-1 items-center overflow-x-auto">
                  {layout === 'tabs' ? (
                    <div role="tablist" aria-label="Inspectors" className="flex w-max min-w-full items-center">
                      {orderedTabs.map((inspector) => {
                        const name = inspector.displayName ?? inspector.packageName
                        const active = inspector.overlayItemId === activeInspectorId
                        return (
                          <div key={inspector.overlayItemId} className={`flex ${RUN_PANE_CONTROL_HEIGHT} shrink-0 items-center ${dropTargetId === inspector.overlayItemId ? 'rounded ring-1 ring-inset ring-purple-400/60' : ''} ${active ? 'text-purple-300' : 'text-fg-muted'}`}>
                            <button
                              type="button" role="tab" aria-selected={active}
                              id={`inspector-tab-${inspector.overlayItemId}`}
                              aria-controls={`inspector-page-${inspector.overlayItemId}`}
                              tabIndex={active ? 0 : -1}
                              draggable
                              onDragStart={(event) => {
                                event.dataTransfer.effectAllowed = 'move'
                                event.dataTransfer.setData('text/plain', inspector.overlayItemId)
                                setDraggedTabId(inspector.overlayItemId)
                              }}
                              onDragOver={(event) => {
                                if (!draggedTabId || draggedTabId === inspector.overlayItemId) return
                                event.preventDefault()
                                event.dataTransfer.dropEffect = 'move'
                                setDropTargetId(inspector.overlayItemId)
                              }}
                              onDragLeave={() => setDropTargetId(null)}
                              onDrop={(event) => {
                                if (!draggedTabId) return
                                event.preventDefault()
                                const ids = orderedTabs.map((item) => item.overlayItemId)
                                const from = ids.indexOf(draggedTabId)
                                const to = ids.indexOf(inspector.overlayItemId)
                                if (from >= 0 && to >= 0 && from !== to) {
                                  if (activeInspectorId && selectedInspectorId !== activeInspectorId) {
                                    setSelectedInspectorId(activeInspectorId)
                                  }
                                  ids.splice(from, 1)
                                  ids.splice(to, 0, draggedTabId)
                                  setTabOrder(ids)
                                }
                                setDraggedTabId(null)
                                setDropTargetId(null)
                              }}
                              onDragEnd={() => {
                                setDraggedTabId(null)
                                setDropTargetId(null)
                              }}
                              onClick={() => setSelectedInspectorId(inspector.overlayItemId)}
                              onKeyDown={(event) => {
                                const tabs = orderedTabs.map((item) => item.overlayItemId)
                                const index = tabs.indexOf(inspector.overlayItemId)
                                const next = event.key === 'ArrowRight' ? (index + 1) % tabs.length
                                  : event.key === 'ArrowLeft' ? (index - 1 + tabs.length) % tabs.length
                                  : event.key === 'Home' ? 0 : event.key === 'End' ? tabs.length - 1 : null
                                if (next === null) return
                                event.preventDefault()
                                setSelectedInspectorId(tabs[next])
                                document.getElementById(`inspector-tab-${tabs[next]}`)?.focus()
                              }}
                              className={`h-full max-w-64 truncate px-3 text-xs ${active ? 'hover:text-purple-200' : 'hover:text-fg'}`}
                              title={inspector.sourceLabel ? `${name} · ${inspector.sourceLabel}` : name}
                            >{name}</button>
                            {runIds.length > 0 ? <button
                              type="button" aria-label={`Open ${name} in new tab`} title="Open in new tab"
                              className="p-1 text-fg-subtle hover:text-fg"
                              onClick={() => window.open(buildInspectorTabUrl({ labId, inspectorId: inspector.overlayItemId, runIds, attachmentId: inspector.attachmentId ?? null }), '_blank')}
                            ><ArrowUpRightFromSquare className="h-3.5 w-3.5" /></button> : null}
                            {inspector.removable ? <button
                              type="button" aria-label={`Remove ${name}`} title="Remove inspector"
                              className="mr-2 p-1 text-fg-subtle hover:text-fg"
                              onClick={() => { void handleRemoveRuntimeInspector(inspector) }}
                            ><Trash2 className="h-3.5 w-3.5" /></button> : null}
                          </div>
                        )
                      })}
                    </div>
                  ) : null}
                </div>
                <button type="button" onClick={() => {
                  const ids = layout === 'grid' ? effectiveInspectors.map(inspector => inspector.overlayItemId) : [activeInspectorId]
                  for (const id of ids) if (id) void inspectorPanels.current.get(id)?.retry()
                }} className={`${INSPECTOR_HEADER_CONTROL} justify-center bg-bg p-1 hover:text-purple-300`} aria-label={layout === 'grid' ? 'Retry visible inspectors' : 'Retry inspector'} title={layout === 'grid' ? 'Retry visible inspectors' : 'Retry inspector'}>
                  <RotateCw aria-hidden="true" className="h-3.5 w-3.5" />
                </button>
                <div role="group" aria-label="Inspector layout" className={`${INSPECTOR_HEADER_CONTROL} overflow-hidden bg-bg`}>
                  <button type="button" aria-label="Tabs view" title="Tabs view" aria-pressed={layout === 'tabs'} onClick={() => setLayout('tabs')} className={`${INSPECTOR_LAYOUT_OPTION} ${layout === 'tabs' ? 'bg-purple-500/15 text-purple-300' : 'hover:bg-purple-500/10 hover:text-purple-300'}`}><PanelsTopLeft className="h-3.5 w-3.5" /></button>
                  <button type="button" aria-label="Grid view" title="Grid view" aria-pressed={layout === 'grid'} onClick={() => setLayout('grid')} className={`${INSPECTOR_LAYOUT_OPTION} ${layout === 'grid' ? 'bg-purple-500/15 text-purple-300' : 'hover:bg-purple-500/10 hover:text-purple-300'}`}><LayoutGrid className="h-3.5 w-3.5" /></button>
                </div>
                <button type="button" onClick={() => setShowAddModal(true)} className={`${INSPECTOR_HEADER_CONTROL} justify-center bg-bg p-1 hover:text-purple-300`} aria-label="Add inspector" title="Add inspector">
                  <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                </button>
              </RunPaneHeader>
              <div className={`min-h-0 flex-1 px-4 pb-4 pt-px ${layout === 'grid' ? 'inspector-overlay-grid-frame overflow-auto' : 'relative'}`}>
                <div className={layout === 'grid' ? 'inspector-overlay-grid' : 'h-full'}>
                  {effectiveInspectors.map((inspector) => {
                  const hasDuplicateName = (duplicateNameCounts.get(inspector.packageName) ?? 0) > 1
                  const sourceLabel = hasDuplicateName ? inspector.sourceLabel : null
                  const displayName = inspector.displayName ?? inspector.packageName
                  const isSingleRunDisabled = runIds.length > 1 && inspector.multiRun === false

                  return (
                    <div
                      key={inspector.overlayItemId}
                      id={`inspector-page-${inspector.overlayItemId}`}
                      role={layout === 'tabs' ? 'tabpanel' : undefined}
                      aria-labelledby={layout === 'tabs' ? `inspector-tab-${inspector.overlayItemId}` : undefined}
                      hidden={layout === 'tabs' && inspector.overlayItemId !== activeInspectorId}
                      style={layout === 'grid' ? { order: orderIndexById.get(inspector.overlayItemId) } : undefined}
                      className={layout === 'grid' ? 'relative flex aspect-square min-h-[280px] min-w-0 flex-col rounded-lg' : 'h-full min-h-0'}
                    >
                      <InspectorBridgePanel
                        ref={panel => {
                          if (panel) inspectorPanels.current.set(inspector.overlayItemId, panel)
                          else inspectorPanels.current.delete(inspector.overlayItemId)
                        }}
                        showControls={layout === 'grid'}
                        framed={layout === 'grid'}
                        onExpand={layout === 'grid' ? () => {
                          setSelectedInspectorId(inspector.overlayItemId)
                          setLayout('tabs')
                        } : undefined}
                        inspectorId={inspector.overlayItemId}
                        packageName={inspector.packageName}
                        displayName={displayName}
                        sourceLabel={sourceLabel}
                        labId={labId}
                        runIds={runIds}
                        attachmentId={inspector.attachmentId ?? null}
                        sourceAvailable={inspector.available}
                        onRetrySource={retryReads}
                        buildStatus={inspector.buildStatus ?? null}
                        buildError={inspector.buildError ?? null}
                        inputs={inspector.inputs}
                        canClose={inspector.removable}
                        onClose={inspector.removable ? () => {
                          void handleRemoveRuntimeInspector(inspector)
                        } : undefined}
                        warningMessage={isSingleRunDisabled
                          ? 'May have unexpected behavior with multiple runs selected.'
                          : null}
                      />
                    </div>
                  )
                })}
                </div>
              </div>
            </div>
          )}
        </div>
      </RunPopupContainer>

      <AddInspectorModal
        open={visible && showAddModal}
        inspectors={attachableInspectors}
        loading={isInspectorCatalogLoading}
        error={loadError}
        onClose={() => setShowAddModal(false)}
        onRetry={retryReads}
        onSelect={(inspector) => handleAddInspector(inspector)}
        runCount={runIds.length}
      />
    </div>
  )
}
