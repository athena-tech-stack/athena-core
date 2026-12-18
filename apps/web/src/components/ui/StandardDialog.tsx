import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { type ReactNode, useId } from 'react'
import { createPortal } from 'react-dom'
import { X } from 'lucide-react'

import { cn } from '@/utils/cn'
import { useBodyScrollLock, useModalPresence } from './useModalPresence'

import { ModalInteractionContext } from './modalInteraction'
import { useModalInteraction } from './useModalInteraction'

type StandardDialogSize = 'sm' | 'md' | 'lg' | 'xl' | 'wide'
type StandardDialogTone = 'athena' | 'orange' | 'purple' | 'danger' | 'neutral' | 'success'

const SIZE_CLASS_BY_DIALOG: Record<StandardDialogSize, string> = {
  sm: 'max-w-md',
  md: 'max-w-lg',
  lg: 'max-w-2xl',
  xl: 'max-w-3xl',
  wide: 'max-w-5xl',
}

const ICON_TONE_CLASS_BY_DIALOG: Record<StandardDialogTone, string> = {
  athena: 'border-athena-500/25 bg-athena-500/10 text-athena-300',
  orange: 'border-orange-400/25 bg-orange-400/10 text-orange-300',
  purple: 'border-purple-400/25 bg-purple-400/10 text-purple-300',
  danger: 'border-error/25 bg-error/10 text-error',
  neutral: 'border-line bg-bg-secondary text-fg-muted',
  success: 'border-success/25 bg-success/10 text-success',
}

interface StandardDialogProps {
  open?: boolean
  title: ReactNode
  description?: ReactNode
  icon?: ReactNode
  tone?: StandardDialogTone
  size?: StandardDialogSize
  titleId?: string
  headerAside?: ReactNode
  closeLabel?: string
  role?: 'dialog' | 'alertdialog'
  bodyClassName?: string
  contentClassName?: string
  headerClassName?: string
  footerClassName?: string
  footer?: ReactNode
  children: ReactNode
  onClose: () => void
  onExited?: () => void
  onEscapeKeyDown?: (event: KeyboardEvent) => void
}

export default function StandardDialog({
  open = true,
  title,
  description,
  icon,
  tone = 'athena',
  size = 'md',
  titleId,
  headerAside,
  closeLabel = 'Close dialog',
  role = 'dialog',
  bodyClassName,
  contentClassName,
  headerClassName,
  footerClassName,
  footer,
  children,
  onClose,
  onExited,
  onEscapeKeyDown,
}: StandardDialogProps) {
  const active = useSurfaceActive()
  const generatedTitleId = useId()
  const generatedDescriptionId = useId()
  const resolvedTitleId = titleId ?? generatedTitleId
  const resolvedDescriptionId = description ? generatedDescriptionId : undefined
  const { isMounted, isClosing } = useModalPresence(open, onExited)
  const interaction = useModalInteraction(active && isMounted, active && open, onClose, onEscapeKeyDown)
  useBodyScrollLock(active && isMounted)

  if (!isMounted) return null

  const dataState = isClosing ? 'closed' : 'open'
  const handleClose = () => {
    if (!open) return
    onClose()
  }

  const dialog = (
    <div
      hidden={!active}
      data-state={dataState}
      className={cn(
        'px-4 py-6',
        isClosing ? 'modal-backdrop-exit pointer-events-none' : 'modal-backdrop-enter',
      )}
      onClick={handleClose}
    >
      <div
        ref={interaction.surface}
        data-modal-surface=""
        data-state={dataState}
        role={role}
        aria-modal="true"
        aria-labelledby={resolvedTitleId}
        aria-describedby={resolvedDescriptionId}
        tabIndex={-1}
        className={cn(
          'flex max-h-[calc(100vh-3rem)] w-full flex-col overflow-hidden rounded-3xl border border-athena-500/20 bg-bg shadow-xl outline-none',
          isClosing ? 'modal-surface-exit pointer-events-none' : 'modal-surface-enter',
          SIZE_CLASS_BY_DIALOG[size],
          contentClassName,
        )}
        onClick={(event) => event.stopPropagation()}
      >
        <div
          className={cn(
            'border-b border-line bg-[radial-gradient(circle_at_top,_rgba(229,159,28,0.12),_transparent_58%)] px-6 py-5',
            headerClassName,
          )}
        >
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
                  <h3 id={resolvedTitleId} className="font-semibold text-fg text-lg">
                    {title}
                  </h3>
                  {description ? (
                    <p id={resolvedDescriptionId} className="mt-2 text-sm text-fg-muted">
                      {description}
                    </p>
                  ) : null}
                </div>
              </div>
            </div>
            <div className="flex shrink-0 items-start gap-2">
              {headerAside}
              <button
                type="button"
                onClick={handleClose}
                className="btn-ghost btn-icon btn-sm"
                aria-label={closeLabel}
              >
                <X className="h-4 w-4" />
              </button>
            </div>
          </div>
        </div>

        <div className={cn('min-h-0 flex-1 overflow-y-auto px-6 py-5', bodyClassName)}>
          {children}
        </div>

        {footer ? (
          <div className={cn('flex items-center justify-end gap-2 border-t border-line px-6 py-4', footerClassName)}>
            {footer}
          </div>
        ) : null}
      </div>
    </div>
  )

  if (typeof document === 'undefined') {
    return <ModalInteractionContext.Provider value={interaction}>{dialog}</ModalInteractionContext.Provider>
  }

  return createPortal(
    <ModalInteractionContext.Provider value={interaction}>{dialog}</ModalInteractionContext.Provider>,
    document.body,
  )
}
