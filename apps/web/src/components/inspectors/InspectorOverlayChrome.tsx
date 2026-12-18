import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import type { ReactNode } from 'react'
import { AppWindow } from 'lucide-react'

interface InspectorOverlayChromeProps {
  name: string
  meta?: string | null
  isReady: boolean
  isLoading?: boolean
  failureMessage?: string
  warningMessage?: string | null
  /** Buttons rendered in the top-right control cluster. */
  controls: ReactNode
  /** Top offset for the control cluster (e.g. push below the app header). Default `top-2`. */
  topClassName?: string
}

/** Base treatment shared by both overlay clusters: transparent until hover, then "boxes up" like the brand mark. */
const OVERLAY_BOX =
  'pointer-events-auto absolute z-20 flex items-center rounded-lg border border-transparent ' +
  'bg-bg/40 backdrop-blur-sm transition-all duration-200 ease-out ' +
  'hover:border-line/70 hover:bg-bg/90 hover:shadow-lg hover:shadow-black/10'

/** Shared className for an icon button inside the control cluster. */
export const INSPECTOR_OVERLAY_BUTTON = 'rounded p-1 text-fg-muted transition-colors hover:text-fg'

interface InspectorOverlayControlsProps {
  children: ReactNode
  topClassName?: string
}

/** Floating top-right controls shared by inspector surfaces. */
export function InspectorOverlayControls({
  children,
  topClassName = 'top-2',
}: InspectorOverlayControlsProps) {
  return (
    <div className={`${OVERLAY_BOX} right-2 ${topClassName} gap-0.5 px-1 py-0.5`}>
      {children}
    </div>
  )
}

/**
 * Floating chrome for an inspector surface: controls top-right, identity stamp
 * bottom-right. No title bar — the inspector content fills the surface and these
 * overlay it. Used by the inline card, the maximized modal, and the standalone page.
 */
export function InspectorOverlayChrome({
  name,
  meta,
  isReady,
  isLoading = !isReady,
  failureMessage,
  warningMessage,
  controls,
  topClassName = 'top-2',
}: InspectorOverlayChromeProps) {
  return (
    <>
      <InspectorOverlayControls topClassName={topClassName}>
        {controls}
      </InspectorOverlayControls>

      <div className={`${OVERLAY_BOX} bottom-2 right-2 gap-1.5 px-1.5 py-1`}>
        <span className="flex h-5 w-5 flex-shrink-0 items-center justify-center rounded bg-bg-tertiary">
          <AppWindow className="h-3 w-3 text-fg-muted" />
        </span>
        <span className="max-w-[180px] truncate text-xs font-medium text-fg">{name}</span>
        {meta ? <span className="flex-shrink-0 text-[10px] text-fg-subtle">{meta}</span> : null}
        {failureMessage ? (
          <span
            role="img"
            aria-label={failureMessage}
            className="h-1.5 w-1.5 flex-shrink-0 rounded-full bg-error"
            title={failureMessage}
          />
        ) : isLoading ? (
          <LoadingSpinner label="Loading inspector" />
        ) : null}
        {warningMessage ? (
          <span className="flex-shrink-0 text-[10px] text-fg-subtle" title={warningMessage}>
            single-run
          </span>
        ) : null}
      </div>
    </>
  )
}
