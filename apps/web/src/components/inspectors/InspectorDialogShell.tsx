import { type CSSProperties, type ReactNode, useId } from 'react'
import { X } from 'lucide-react'

import { cn } from '@/utils/cn'
import { useBodyScrollLock, useModalPresence } from '@/components/ui/useModalPresence'

import { ModalInteractionContext } from '@/components/ui/modalInteraction'
import { useModalInteraction } from '@/components/ui/useModalInteraction'

type InspectorDialogShellMode = 'centered' | 'fullscreen' | 'stacked' | 'standalone'
type InspectorDialogShellTone = 'athena' | 'orange' | 'purple' | 'danger' | 'neutral' | 'success'
type InspectorDialogShellHeaderMode = 'full' | 'controls-only' | 'none'

const ICON_TONE_CLASS_BY_DIALOG: Record<InspectorDialogShellTone, string> = {
  athena: 'border-athena-500/25 bg-athena-500/10 text-athena-300',
  orange: 'border-orange-400/25 bg-orange-400/10 text-orange-300',
  purple: 'border-purple-400/25 bg-purple-400/10 text-purple-300',
  danger: 'border-error/25 bg-error/10 text-error',
  neutral: 'border-line bg-bg-secondary text-fg-muted',
  success: 'border-success/25 bg-success/10 text-success',
}

const SURFACE_CLASS_BY_MODE: Record<InspectorDialogShellMode, string> = {
  centered: 'w-full max-h-[calc(100vh-3rem)]',
  fullscreen: 'fixed inset-4 z-50 max-h-none',
  stacked: 'fixed z-50 max-h-none',
  standalone: 'fixed inset-4 z-50 max-h-none',
}

interface InspectorDialogShellProps {
  open?: boolean
  modal?: boolean
  title: ReactNode
  description?: ReactNode
  meta?: ReactNode
  icon?: ReactNode
  tone?: InspectorDialogShellTone
  titleAside?: ReactNode
  actions?: ReactNode
  mode?: InspectorDialogShellMode
  headerMode?: InspectorDialogShellHeaderMode
  showBackdrop?: boolean
  lockBodyScroll?: boolean
  showCloseButton?: boolean
  closeLabel?: string
  contentClassName?: string
  bodyClassName?: string
  backdropClassName?: string
  surfaceStyle?: CSSProperties
  role?: 'dialog' | 'alertdialog'
  children: ReactNode
  onClose: () => void
  onBackdropClose?: () => void
  onExited?: () => void
  onEscapeKeyDown?: (event: KeyboardEvent) => void
}

export default function InspectorDialogShell({
  open = true,
  modal = true,
  title,
  description,
  meta,
  icon,
  tone = 'purple',
  titleAside,
  actions,
  mode = 'centered',
  headerMode = 'full',
  showBackdrop,
  lockBodyScroll,
  showCloseButton = true,
  closeLabel = 'Close dialog',
  contentClassName,
  bodyClassName,
  backdropClassName,
  surfaceStyle,
  role = 'dialog',
  children,
  onClose,
  onBackdropClose,
  onExited,
  onEscapeKeyDown,
}: InspectorDialogShellProps) {
  const generatedTitleId = useId()
  const generatedDescriptionId = useId()
  const resolvedShowBackdrop = showBackdrop ?? (mode === 'centered' || mode === 'fullscreen')
  const resolvedLockBodyScroll = lockBodyScroll ?? (resolvedShowBackdrop || mode === 'standalone')
  const describedById = description ? generatedDescriptionId : undefined
  const { isMounted, isClosing } = useModalPresence(open, onExited)
  const interaction = useModalInteraction(modal && isMounted, modal && open, onClose, onEscapeKeyDown)
  useBodyScrollLock(isMounted && resolvedLockBodyScroll)

  if (!isMounted) return null

  const dataState = isClosing ? 'closed' : 'open'
  const handleClose = () => {
    if (!open) return
    onClose()
  }
  const handleBackdropClose = () => {
    if (!open) return
    ;(onBackdropClose ?? onClose)()
  }

  const surface = (
    <div
      ref={interaction.surface}
      data-modal-surface={modal ? '' : undefined}
      data-state={dataState}
      role={modal ? role : 'region'}
      aria-modal={modal ? true : undefined}
      aria-labelledby={generatedTitleId}
      aria-describedby={describedById}
      tabIndex={modal ? -1 : undefined}
      className={cn(
        'flex flex-col overflow-hidden rounded-3xl border border-athena-500/20 bg-bg shadow-xl outline-none',
        isClosing ? 'modal-surface-exit pointer-events-none' : 'modal-surface-enter',
        SURFACE_CLASS_BY_MODE[mode],
        contentClassName,
      )}
      style={surfaceStyle}
      onClick={(event) => event.stopPropagation()}
    >
      {headerMode === 'none' ? (
        <div className="sr-only">
          <h3 className="text-lg" id={generatedTitleId}>{title}</h3>
          {description ? (
            <p id={generatedDescriptionId}>{description}</p>
          ) : null}
        </div>
      ) : headerMode === 'controls-only' ? (
        <>
          <div className="sr-only">
            <h3 className="text-lg" id={generatedTitleId}>{title}</h3>
            {description ? (
              <p id={generatedDescriptionId}>{description}</p>
            ) : null}
          </div>
          <div className="flex items-center justify-end gap-2 border-b border-line bg-[radial-gradient(circle_at_top,_rgba(229,159,28,0.12),_transparent_58%)] px-6 py-4">
            {actions}
            {showCloseButton ? (
              <button
                type="button"
                onClick={handleClose}
                className="btn-ghost btn-icon btn-sm"
                aria-label={closeLabel}
                title={closeLabel}
              >
                <X className="h-4 w-4" />
              </button>
            ) : null}
          </div>
        </>
      ) : (
        <div className="border-b border-line bg-[radial-gradient(circle_at_top,_rgba(229,159,28,0.12),_transparent_58%)] px-6 py-5">
          <div className="flex items-start justify-between gap-4">
            <div className="min-w-0 flex-1">
              <div className="flex items-start gap-3">
                {icon ? (
                  <span
                    aria-hidden="true"
                    className={cn(
                      'inline-flex h-8 w-8 shrink-0 items-center justify-center rounded-2xl border',
                      ICON_TONE_CLASS_BY_DIALOG[tone],
                    )}
                  >
                    {icon}
                  </span>
                ) : null}
                <div className="min-w-0">
                  <div className="flex min-w-0 items-center gap-2">
                    <h3 id={generatedTitleId} className="truncate font-semibold text-fg text-lg">
                      {title}
                    </h3>
                    {titleAside ? (
                      <div className="flex shrink-0 items-center gap-2">
                        {titleAside}
                      </div>
                    ) : null}
                  </div>
                  {description ? (
                    <p id={generatedDescriptionId} className="mt-2 text-sm text-fg-muted">
                      {description}
                    </p>
                  ) : null}
                  {meta ? (
                    <div className={cn('flex flex-wrap items-center gap-2 text-xs text-fg-muted', description ? 'mt-3' : 'mt-2')}>
                      {meta}
                    </div>
                  ) : null}
                </div>
              </div>
            </div>
            <div className="flex shrink-0 items-start gap-2">
              {actions}
              {showCloseButton ? (
                <button
                  type="button"
                  onClick={handleClose}
                  className="btn-ghost btn-icon btn-sm"
                  aria-label={closeLabel}
                  title={closeLabel}
                >
                  <X className="h-4 w-4" />
                </button>
              ) : null}
            </div>
          </div>
        </div>
      )}

      <div className={cn('min-h-0 flex-1 overflow-hidden', bodyClassName)}>
        {children}
      </div>
    </div>
  )

  if (!resolvedShowBackdrop) {
    return <ModalInteractionContext.Provider value={modal ? interaction : null}>{surface}</ModalInteractionContext.Provider>
  }

  return (
    <ModalInteractionContext.Provider value={modal ? interaction : null}>
    <div
      data-state={dataState}
      className={cn(
        'px-4 py-6',
        isClosing ? 'modal-backdrop-exit pointer-events-none' : 'modal-backdrop-enter',
        backdropClassName,
      )}
      onClick={handleBackdropClose}
    >
      {surface}
    </div>
    </ModalInteractionContext.Provider>
  )
}
