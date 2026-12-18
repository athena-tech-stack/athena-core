import { useEffect, useMemo } from 'react'
import { useParams, useSearchParams } from 'react-router-dom'
import { X } from 'lucide-react'

import {
  useOverlayInspectors,
} from '@/api/hooks'
import AppShellHeader from '@/components/AppShellHeader'
import InspectorDialogShell from '@/components/inspectors/InspectorDialogShell'
import { InspectorOverlayChrome, INSPECTOR_OVERLAY_BUTTON } from '@/components/inspectors/InspectorOverlayChrome'
import { useInspectorIframe } from '@/components/inspectors/InspectorIframe'
import CenteredLoader from '@/components/ui/CenteredLoader'
import InspectorStatus from '@/components/inspectors/InspectorStatus'
import { RealTimeProvider, useRealTime } from '@/context/RealTimeContext'
import { useBindDiscoveryTarget, useDiscovery } from '@/context/DiscoveryContext'
import {
  findInspectorMetadata,
  getInspectorSourceLabel,
  inspectorSourceRefFromDiscoverySource,
} from '@/utils/inspectorSource'
import { parseOverlayInspectorId } from '@/utils/overlayInspectorId'
import { resolveRuntimeOverlayInspector } from '@/utils/overlayInspectors'
import {
  overlaySurfaceDiscoveryTarget,
  resolveOverlaySurfaceSelection,
} from '@/utils/overlaySurfaceTargets'
import {
  parseInspectorTabRunIds,
} from '@/utils/inspectorTabUrl'

interface StandaloneInspectorViewProps {
  inspectorId: string
  packageName: string
  title: string
  headerMeta?: string
  labId: string
  runIds: string[]
  attachmentId?: string | null
  sourceAvailable: boolean
  onRetrySource: () => void
  inputs?: Record<string, unknown>
  buildStatus?: string | null
  buildError?: string | null
}

const EMPTY_INSPECTOR_INPUTS: Record<string, unknown> = {}

function StandaloneInspectorView({
  inspectorId,
  packageName,
  title,
  headerMeta,
  labId,
  runIds,
  attachmentId = null,
  sourceAvailable,
  onRetrySource,
  inputs = {},
  buildStatus = null,
  buildError = null,
}: StandaloneInspectorViewProps) {
  const {
    isReady,
    isLoading,
    failure,
    element,
  } = useInspectorIframe({
    inspectorId,
    packageName,
    labId,
    runIds,
    inputs,
    attachmentId,
    sourceAvailable,
    onRetrySource,
    buildStatus,
    buildError,
    title,
  })

  return (
    <div className="relative flex h-full min-h-0 overflow-hidden">
      <InspectorDialogShell
        modal={false}
        open
        title={title}
        headerMode="none"
        mode="centered"
        showBackdrop={false}
        showCloseButton={false}
        contentClassName="h-full max-h-none !rounded-xl !border-line bg-bg shadow-2xl"
        bodyClassName="min-h-0 flex-1 overflow-hidden bg-bg p-0"
        onClose={() => window.close()}
      >
        <div className="relative h-full w-full overflow-hidden">
          {element}
          <InspectorOverlayChrome
            name={title}
            meta={headerMeta || null}
            isReady={isReady}
            isLoading={isLoading}
            failureMessage={failure?.message}
            controls={(
              <button
                onClick={() => window.close()}
                className={INSPECTOR_OVERLAY_BUTTON}
                title="Close window"
                aria-label="Close window"
              >
                <X className="h-3.5 w-3.5" />
              </button>
            )}
          />
        </div>
      </InspectorDialogShell>
    </div>
  )
}

function InspectorPageState() {
  const { labId, inspectorId } = useParams()
  const [searchParams] = useSearchParams()
  const { setActiveRunIds } = useRealTime()
  const {
    surfaceInspectors,
    isLoading: discoveryLoading,
    sources,
    loadError: discoveryLoadError,
    refetchDiscovery,
  } = useDiscovery()

  const runIds = useMemo(
    () => parseInspectorTabRunIds(searchParams.get('runIds')),
    [searchParams],
  )
  const requestedAttachmentId = searchParams.get('attachmentId')
  const parsedOverlayInspectorId = parseOverlayInspectorId(inspectorId ?? '')
  const overlayTarget = useMemo(
    () => (
      labId
        ? resolveOverlaySurfaceSelection({
            labId,
            attachmentId: requestedAttachmentId,
          })
        : null
    ),
    [labId, requestedAttachmentId],
  )

  const discoveryTarget = useMemo(() => {
    return overlaySurfaceDiscoveryTarget(overlayTarget)
  }, [overlayTarget])
  useBindDiscoveryTarget(discoveryTarget)

  const overlayQuery = useOverlayInspectors(overlayTarget)
  const runtimeRows = useMemo(
    () => overlayQuery.data?.inspectors ?? [],
    [overlayQuery.data?.inspectors],
  )
  const runtimeOverlayLoading = overlayQuery.isLoading && overlayQuery.data === undefined
  const overlayReadFailed = overlayQuery.error !== null && overlayQuery.data === undefined
  const firstLoadFailed = discoveryLoadError || overlayReadFailed
  const retryReads = () => Promise.all([refetchDiscovery(), overlayQuery.refetch()])

  const sourceById = useMemo(
    () => new Map(sources.map((source) => [source.source_id, source] as const)),
    [sources],
  )

  const resolvedOverlayInspector = useMemo(() => {
    if (!inspectorId || !parsedOverlayInspectorId) return null
    if (parsedOverlayInspectorId.kind === 'runtime') {
      const row = runtimeRows.find((candidate) => candidate.id === parsedOverlayInspectorId.rowId)
      if (!row) return null
      return resolveRuntimeOverlayInspector(row, surfaceInspectors, sources)
    }
    return null
  }, [
    inspectorId,
    parsedOverlayInspectorId,
    runtimeRows,
    surfaceInspectors,
    sources,
  ])

  const effectivePackageName = resolvedOverlayInspector?.packageName ?? null
  const effectiveAttachmentId = resolvedOverlayInspector?.attachmentId ?? null
  const effectiveInputs = resolvedOverlayInspector?.inputs ?? EMPTY_INSPECTOR_INPUTS

  const metadata = useMemo(
    () => (
      effectivePackageName && resolvedOverlayInspector
        ? findInspectorMetadata(
            surfaceInspectors,
            effectivePackageName,
            {
              sourceId: resolvedOverlayInspector.sourceId,
              workspaceId: resolvedOverlayInspector.workspaceId,
              sourceKind: resolvedOverlayInspector.sourceKind,
              attachmentId: effectiveAttachmentId,
            },
          )
        : null
    ),
    [
      surfaceInspectors,
      effectivePackageName,
      effectiveAttachmentId,
      resolvedOverlayInspector,
    ],
  )

  const duplicateNameCount = useMemo(
    () => (
      effectivePackageName
        ? surfaceInspectors.filter((candidate) => candidate.name === effectivePackageName).length
        : 0
    ),
    [surfaceInspectors, effectivePackageName],
  )
  const title = (
    resolvedOverlayInspector?.displayName
    ?? metadata?.display_name
    ?? effectivePackageName
    ?? 'Inspector'
  )
  const metadataSource = metadata ? sourceById.get(metadata.source_id) ?? null : null
  const metadataSourceRef = metadataSource
    ? inspectorSourceRefFromDiscoverySource(metadataSource)
    : null
  const sourceLabel = resolvedOverlayInspector?.sourceLabel ?? (
    metadataSourceRef ? getInspectorSourceLabel(metadataSourceRef) : null
  )
  const headerMeta = duplicateNameCount > 1 ? sourceLabel : null

  const isRuntimeOverlayReady = parsedOverlayInspectorId?.kind !== 'runtime' || !runtimeOverlayLoading
  const isValidOverlayInspectorId = parsedOverlayInspectorId !== null
  const isKnownUnavailable = resolvedOverlayInspector?.available === false
  const canMountInspector = Boolean(
    labId
    && inspectorId
    && isValidOverlayInspectorId
    && effectivePackageName
    && effectiveAttachmentId
    && runIds.length > 0
    && overlayTarget
    && isRuntimeOverlayReady
    && resolvedOverlayInspector,
  )

  useEffect(() => {
    setActiveRunIds(runIds)
    return () => {
      setActiveRunIds([])
    }
  }, [runIds, setActiveRunIds])

  useEffect(() => {
    const previousTitle = document.title
    document.title = `${title} · AthenaLabs`
    return () => {
      document.title = previousTitle
    }
  }, [title])

  if (!labId || !inspectorId) {
    return (
      <div className="flex h-screen min-h-screen flex-col bg-bg">
        <AppShellHeader />
        <div className="flex min-h-0 flex-1 items-center justify-center px-4 py-6 sm:px-6">
          <InspectorStatus message="Inspector not found" />
        </div>
      </div>
    )
  }

  return (
    <div className="flex h-screen min-h-screen flex-col bg-bg">
      <AppShellHeader />
      <div className="flex min-h-0 flex-1 flex-col px-4 pb-4 pt-4 sm:px-6 sm:pb-6 sm:pt-6 lg:pt-14">
        <div className="min-h-0 flex-1">
          {firstLoadFailed && !canMountInspector ? (
            <InspectorStatus role="alert" message="Inspector unavailable" onRetry={retryReads} />
          ) : runIds.length === 0 ? (
            <InspectorStatus message="This Inspector link is missing its selected runs" />
          ) : canMountInspector && effectivePackageName ? (
            <StandaloneInspectorView
              inspectorId={inspectorId}
              packageName={effectivePackageName}
              title={title}
              headerMeta={headerMeta || undefined}
              labId={labId}
              runIds={runIds}
              attachmentId={effectiveAttachmentId}
              sourceAvailable={!isKnownUnavailable}
              onRetrySource={retryReads}
              inputs={effectiveInputs}
              buildStatus={resolvedOverlayInspector?.buildStatus ?? null}
              buildError={resolvedOverlayInspector?.buildError ?? null}
            />
          ) : !isValidOverlayInspectorId ? (
            <InspectorStatus message="Inspector not found" />
          ) : discoveryLoading || runtimeOverlayLoading ? (
            <CenteredLoader className="h-full" />
          ) : (
            <InspectorStatus message="Inspector not found" />
          )}
        </div>
      </div>
    </div>
  )
}

export default function InspectorPage() {
  return (
    <RealTimeProvider>
      <InspectorPageState />
    </RealTimeProvider>
  )
}
