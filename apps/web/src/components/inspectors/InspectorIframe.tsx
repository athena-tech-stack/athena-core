import { useRef, useState, useCallback, useEffect } from 'react'
import { useDiscoveryOptional } from '@/context/DiscoveryContext'
import CenteredLoader from '@/components/ui/CenteredLoader'
import InspectorStatus from './InspectorStatus'
import { useInspectorBridge, buildInspectorBundleUrl } from '@/hooks/useInspectorBridge'
import type { InspectorRuntimeFailure, InspectorSessionBootstrap } from '@/types/inspector'

// Allow the asset relay's 15-second response budget plus bundle execution.
const FRAME_READY_TIMEOUT_MS = 30_000
const MAX_FRAME_LOAD_ATTEMPTS = 3

interface InspectorIframeProps {
  inspectorId: string
  packageName: string
  labId: string
  runIds: string[]
  inputs?: Record<string, unknown>
  attachmentId?: string | null
  sourceAvailable?: boolean
  onRetrySource?: () => void
  className?: string
  title?: string
  recordDiagnostics?: boolean
  buildStatus?: string | null
  buildError?: string | null
}

interface InspectorIframeResult {
  retry: () => Promise<void>
  isReady: boolean
  isLoading: boolean
  hasError: boolean
  failure: InspectorRuntimeFailure | null
  bundleUrl: string | null
  sessionBootstrap: InspectorSessionBootstrap | null
  sessionError: string | null
  sessionLoading: boolean
  element: React.ReactNode
}

const FAILURE_TITLES: Record<InspectorRuntimeFailure['kind'], string> = {
  build: 'Inspector could not be loaded',
  bootstrap: 'Inspector session unavailable',
  load: 'Inspector could not be loaded',
  runtime: 'Inspector failed',
  uncaught_error: 'Inspector failed',
  unhandled_rejection: 'Inspector failed',
  bridge: 'Inspector request failed',
  data: 'Inspector data unavailable',
}

/** One loading/failure presentation for overlay and standalone inspectors. */
export function useInspectorIframe({
  inspectorId,
  packageName,
  labId,
  runIds,
  inputs = {},
  attachmentId = null,
  sourceAvailable = true,
  onRetrySource,
  className = 'w-full h-full border-0',
  title,
  recordDiagnostics = false,
  buildStatus = null,
  buildError = null,
}: InspectorIframeProps): InspectorIframeResult {
  const discovery = useDiscoveryOptional()
  const source = discovery?.sources.find(source => source.source_id === `attachment:${attachmentId}`)
  const sourceState = source?.source_kind === 'attachment' ? source.inspector_availability : null
  const catalogError = source?.source_kind === 'attachment' ? source.inspector_error : null
  const effectiveBuildStatus = catalogError ? 'failed' : buildStatus
  const bindingId = source?.source_kind === 'attachment' ? source.inspector_binding_id : null
  const removed = sourceState === 'ready' && !discovery?.surfaceInspectors.some(inspector =>
    inspector.source_id === `attachment:${attachmentId}` && inspector.name === packageName)
  const hostAvailable = sourceAvailable && sourceState !== 'unavailable'
  const targetIdentity = JSON.stringify([attachmentId, packageName, inspectorId, bindingId])
  const [mountedFrame, setMountedFrame] = useState<{ identity: string; target: string; url: string } | null>(null)
  const [readyFrameIdentity, setReadyFrameIdentity] = useState<string | null>(null)
  const iframeRef = useRef<HTMLIFrameElement | null>(null)
  const [frame, setFrameElement] = useState<HTMLIFrameElement | null>(null)
  const readiness = useRef({ identity: '', failures: 0 })
  const [dismissedBuildError, setDismissedBuildError] = useState<string | null>(null)
  const {
    isReady, failure, reportFailure, bundleVersion,
    bundleUrl: mintedBundleUrl, sessionBootstrap, sessionError, sessionLoading, retryBridge, resetBridge, reloadBridge,
  } = useInspectorBridge({
    iframeRef, inspectorId, packageName, labId, runIds, inputs, attachmentId,
    recordDiagnostics, buildStatus: effectiveBuildStatus, buildError: catalogError ?? buildError, enabled: !removed && (hostAvailable || mountedFrame?.target === targetIdentity),
  })

  const setFrame = useCallback((frame: HTMLIFrameElement | null) => {
    iframeRef.current = frame
    setFrameElement(frame)
    // A portal move or retry creates a new browsing context. Its bundle
    // identity and readiness must be established by that frame's own messages.
    if (frame) resetBridge()
  }, [resetBridge])
  const handleIframeError = useCallback(() => {
    reportFailure({ kind: 'load', recoverable: false, message: 'The inspector bundle could not be loaded.' })
  }, [reportFailure])

  const requiresSessionBootstrap = Boolean(attachmentId)
  const hasRequiredRunScope = !requiresSessionBootstrap || runIds.length > 0
  const frameIdentity = JSON.stringify([targetIdentity, bundleVersion])
  const retainedFrame = mountedFrame?.target === targetIdentity && !removed ? mountedFrame : null
  const hasCurrentFrame = hasRequiredRunScope && mountedFrame?.identity === frameIdentity
  const hasSuccessfulFrame = Boolean(retainedFrame && retainedFrame.identity === readyFrameIdentity)
  useEffect(() => {
    if (isReady && hasCurrentFrame) setReadyFrameIdentity(frameIdentity)
  }, [frameIdentity, hasCurrentFrame, isReady])
  const sessionBootstrapReady = !requiresSessionBootstrap
    || (hasRequiredRunScope && Boolean(sessionBootstrap) && (!sessionLoading || hasCurrentFrame))
  const admittedBundleUrl = hostAvailable && sessionBootstrapReady
    ? buildInspectorBundleUrl({ bundleVersion, bundleUrl: mintedBundleUrl })
    : null
  // A run-scope bootstrap mints a new asset grant, but the loaded package is
  // unchanged. Keep its browsing context and deliver the admitted runs via init.
  const bundleUrl = hasCurrentFrame ? mountedFrame.url : admittedBundleUrl ?? retainedFrame?.url ?? null
  useEffect(() => {
    if (removed || !hasRequiredRunScope || (mountedFrame && mountedFrame.target !== targetIdentity)) {
      setMountedFrame(null)
      setReadyFrameIdentity(null)
      return
    }
    if (admittedBundleUrl && mountedFrame?.identity !== frameIdentity) {
      setMountedFrame({ identity: frameIdentity, target: targetIdentity, url: admittedBundleUrl })
    }
  }, [admittedBundleUrl, frameIdentity, hasRequiredRunScope, mountedFrame, removed, targetIdentity])
  // Grant rotation and automatic reloads keep one budget for this exact bundle.
  const readinessIdentity = JSON.stringify([targetIdentity, mountedFrame?.url.split(/[?#]/)[0]])
  useEffect(() => {
    if (readiness.current.identity !== readinessIdentity || isReady) {
      readiness.current = { identity: readinessIdentity, failures: 0 }
    }
    if (!frame || !hasCurrentFrame || !hostAvailable || isReady || failure) return
    const timer = setTimeout(() => {
      if (iframeRef.current !== frame || !frame.isConnected) return
      if (++readiness.current.failures < MAX_FRAME_LOAD_ATTEMPTS) {
        // Reuse successful admission; a frame timeout must not multiply bootstrap retries.
        reloadBridge()
      } else {
        reportFailure({ kind: 'load', recoverable: false,
          message: 'The inspector did not signal readiness after three load attempts.' })
      }
    }, FRAME_READY_TIMEOUT_MS)
    return () => clearTimeout(timer)
  }, [failure, frame, hasCurrentFrame, hostAvailable, isReady, readinessIdentity, reloadBridge, reportFailure])

  const retry = useCallback(async () => {
    readiness.current.failures = 0
    await retryBridge()
  }, [retryBridge])
  const buildErrorIdentity = failure?.kind === 'build'
    ? JSON.stringify([frameIdentity, failure.message]) : null
  useEffect(() => {
    if (!buildErrorIdentity) setDismissedBuildError(null)
  }, [buildErrorIdentity])
  const showBuildError = hasSuccessfulFrame && buildErrorIdentity !== null
    && dismissedBuildError !== buildErrorIdentity
  const isLoading = hostAvailable && !failure && hasRequiredRunScope && Boolean(attachmentId)
    && ((sessionLoading && !sessionBootstrap) || !isReady)
  let element: React.ReactNode
  if (removed) {
    element = <InspectorStatus message="Inspector was removed from this source" onRetry={onRetrySource} />
  } else if (!hostAvailable && !retainedFrame) {
    element = <InspectorStatus message="Inspector host unavailable" onRetry={onRetrySource} />
  } else if (failure && (!failure.recoverable || (failure.kind === 'build' && !hasSuccessfulFrame))) {
    element = <InspectorStatus role="alert" message={FAILURE_TITLES[failure.kind]} onRetry={retry} />
  } else if (!hasRequiredRunScope) {
    element = <InspectorStatus message="Select runs to compare" />
  } else if (requiresSessionBootstrap && !sessionBootstrap && !bundleUrl) {
    element = <CenteredLoader className="h-full" />
  } else if (!bundleUrl) {
    element = <InspectorStatus message="No attachment source selected" />
  } else {
    element = (
      <div className="relative flex h-full min-h-0 flex-col">
        {!failure && (effectiveBuildStatus === 'building' || !hostAvailable || sourceState === 'pending') && (
          <div role="status" className="shrink-0 px-3 py-2 text-xs text-amber-300 bg-amber-950/20">
            {!hostAvailable ? 'Inspector host unavailable.'
              : sourceState === 'pending' ? 'Waiting for the current inspector catalog.' : 'Rebuilding inspector.'}
            {hasSuccessfulFrame ? ' Showing the previous successful version.' : ' Waiting for the inspector to load.'}
          </div>
        )}
        {showBuildError && (
          <div className="absolute inset-0 z-10">
            <InspectorStatus role="alert" message={FAILURE_TITLES.build}
              onDismiss={() => setDismissedBuildError(buildErrorIdentity)} />
          </div>
        )}
        <iframe
          key={bundleUrl}
          ref={setFrame}
          src={bundleUrl}
          className={`${className} min-h-0 flex-1${showBuildError ? ' invisible' : ''}`}
          sandbox="allow-scripts allow-same-origin"
          title={title ?? packageName}
          onError={handleIframeError}
        />
      </div>
    )
  }
  return {
    retry, isReady, isLoading, hasError: Boolean(failure), failure,
    bundleUrl: mintedBundleUrl, sessionBootstrap, sessionError, sessionLoading, element,
  }
}

export type { InspectorIframeProps }
