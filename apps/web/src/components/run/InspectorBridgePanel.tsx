import { forwardRef, useImperativeHandle } from 'react'
import { ArrowUpRightFromSquare, Trash2, Maximize2 } from 'lucide-react'
import { InspectorOverlayChrome, INSPECTOR_OVERLAY_BUTTON } from '@/components/inspectors/InspectorOverlayChrome'
import { useInspectorIframe } from '@/components/inspectors/InspectorIframe'
import { buildInspectorTabUrl } from '@/utils/inspectorTabUrl'

export interface InspectorBridgePanelHandle {
  retry: () => Promise<void>
}

interface InspectorBridgePanelProps {
  onExpand?: () => void
  showControls?: boolean
  framed?: boolean
  inspectorId: string
  packageName: string
  displayName?: string
  sourceLabel?: string | null
  labId: string
  runIds: string[]
  attachmentId?: string | null
  sourceAvailable?: boolean
  onRetrySource?: () => void
  buildStatus?: string | null
  buildError?: string | null
  onClose?: () => void
  canClose?: boolean
  inputs?: Record<string, unknown>
  warningMessage?: string | null
}

const InspectorBridgePanel = forwardRef<InspectorBridgePanelHandle, InspectorBridgePanelProps>(function InspectorBridgePanel({
  onExpand,
  showControls = true,
  framed = true,
  inspectorId,
  packageName,
  displayName,
  sourceLabel = null,
  labId,
  runIds,
  attachmentId = null,
  sourceAvailable = true,
  onRetrySource,
  buildStatus = null,
  buildError = null,
  onClose,
  canClose = true,
  inputs,
  warningMessage = null,
}, ref) {
  const { isReady, isLoading, failure, element, retry } = useInspectorIframe({
    inspectorId, packageName, labId, runIds, inputs, attachmentId,
    sourceAvailable, onRetrySource, buildStatus, buildError, recordDiagnostics: true,
    title: `Inspector: ${packageName}`,
  })

  useImperativeHandle(ref, () => ({ retry }), [retry])

  const openInNewTab = () => {
    const url = buildInspectorTabUrl({
      labId,
      inspectorId,
      runIds,
      attachmentId,
    })
    window.open(url, '_blank')
  }

  const headerMeta = sourceLabel ?? ''

  const bodyContent = <div className="h-full min-h-0 flex-1 bg-bg">{element}</div>

  const overlayControls = (
    <>
      {runIds.length > 0 ? (
        <button
          onClick={openInNewTab}
          className={INSPECTOR_OVERLAY_BUTTON}
          title="Open in new page"
          aria-label="Open in new page"
        >
          <ArrowUpRightFromSquare className="h-3.5 w-3.5" />
        </button>
      ) : null}
      {canClose && onClose ? (
        <button
          onClick={onClose}
          className={INSPECTOR_OVERLAY_BUTTON}
          title="Remove inspector"
          aria-label="Remove inspector"
        >
          <Trash2 className="h-3.5 w-3.5" />
        </button>
      ) : null}
      {onExpand ? (
        <button onClick={onExpand} className={INSPECTOR_OVERLAY_BUTTON} title="Expand to tabs" aria-label="Expand to tabs">
          <Maximize2 className="h-3.5 w-3.5" />
        </button>
      ) : null}
    </>
  )

  const overlayChrome = (
    <InspectorOverlayChrome
      name={displayName ?? packageName}
      meta={headerMeta || null}
      isReady={isReady}
      isLoading={isLoading}
      failureMessage={failure?.message}
      warningMessage={warningMessage}
      controls={showControls ? overlayControls : null}
    />
  )


  return (
    <div className={`relative flex h-full min-h-0 flex-col overflow-hidden bg-bg ${framed ? 'rounded-lg border border-line' : ''}`}>
      {bodyContent}
      {overlayChrome}
    </div>
  )
})

export default InspectorBridgePanel
