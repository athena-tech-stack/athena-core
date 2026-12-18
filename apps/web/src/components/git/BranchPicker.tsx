import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import RetryButton from '@athena/frontend/RetryButton'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useState } from 'react'
import { AlertCircle, Check, ChevronDown, GitBranch } from 'lucide-react'
import { createPortal } from 'react-dom'

import type { RepoBranchOption } from '@/api/repoBranches'
import { cn } from '@/utils/cn'
import { useButtonListbox } from '@/components/ui/useButtonListbox'
import {
  BRANCH_PICKER_DATA_ATTRIBUTE,
  resolveSelectedBranchCommitSha,
  shortBranchCommit,
} from './branchPickerUtils'

interface BranchSummaryProps {
  branchName: string
  commitSha: string | null
  isDirty: boolean
  placeholder?: string
  statusLabel?: string | null
  showChevron?: boolean
  isOpen?: boolean
  branchNameClassName?: string
}

export function BranchSummary({
  branchName,
  commitSha,
  isDirty,
  placeholder,
  statusLabel = null,
  showChevron = false,
  isOpen = false,
  branchNameClassName,
}: BranchSummaryProps) {
  return (
    <>
      <GitBranch className="h-3 w-3 shrink-0" />
      {branchName ? (
        <span className={cn('min-w-0 flex-1 truncate font-mono text-athena-400', branchNameClassName)}>
          {branchName}
        </span>
      ) : placeholder ? (
        <span className="min-w-0 flex-1 truncate text-fg-muted">{placeholder}</span>
      ) : null}
      {commitSha ? (
        <span className="shrink-0 font-mono text-fg-subtle">
          @ {shortBranchCommit(commitSha)}
        </span>
      ) : null}
      {statusLabel ? (
        <span className="text-warning">({statusLabel})</span>
      ) : isDirty ? (
        <span className="text-warning">(uncommitted)</span>
      ) : null}
      {showChevron ? (
        <ChevronDown
          className={cn(
            'ml-auto h-3 w-3 shrink-0 text-fg-subtle transition-transform',
            isOpen && 'rotate-180',
          )}
        />
      ) : null}
    </>
  )
}

interface BranchPickerProps {
  workspaceName: string
  selectedBranch: string
  placeholder?: string
  branches: RepoBranchOption[]
  disabled?: boolean
  isOpen: boolean
  onToggle: () => void
  onDismiss: () => void
  onSelect: (branchName: string) => void
  currentBranch?: string | null
  lastCommitSha?: string | null
  isDirty?: boolean
  statusLabel?: string | null
  triggerAriaLabel?: string
  listboxLabel?: string
  triggerClassName?: string
  branchNameClassName?: string
  menuClassName?: string
  menuHorizontalBleed?: number
  menuOffset?: number
  isLoading?: boolean
  loadingLabel?: string
  emptyMessage?: string
  menuError?: string | null
  onRetry?: (() => void) | undefined
  retryLabel?: string
  pendingBranchName?: string | null
  optionsDisabled?: boolean
}

export function BranchPicker({
  workspaceName,
  selectedBranch,
  placeholder,
  branches,
  disabled = false,
  isOpen,
  onToggle,
  onDismiss,
  onSelect,
  currentBranch = null,
  lastCommitSha = null,
  isDirty = false,
  statusLabel = null,
  triggerAriaLabel,
  listboxLabel,
  triggerClassName,
  branchNameClassName,
  menuClassName,
  menuHorizontalBleed = 0,
  menuOffset = 4,
  isLoading = false,
  loadingLabel = 'Loading branches...',
  emptyMessage = 'No branches found',
  menuError = null,
  onRetry,
  retryLabel = 'Retry',
  pendingBranchName = null,
  optionsDisabled = false,
}: BranchPickerProps) {
  const active = useSurfaceActive()
  const commitSha = resolveSelectedBranchCommitSha({
    currentBranch,
    lastCommitSha,
    branches,
    selectedBranch,
  })
  const { triggerRef, menuRef, onTriggerKeyDown, onMenuKeyDown } = useButtonListbox(
    active && isOpen, onDismiss, onToggle,
  )
  const [menuPosition, setMenuPosition] = useState<{
    top: number
    left: number
    width: number
  } | null>(null)

  useEffect(() => {
    if (!active || !isOpen) {
      setMenuPosition(null)
      return
    }

    const updatePosition = () => {
      const rect = triggerRef.current?.getBoundingClientRect()
      if (!rect) return

      const viewportPadding = 12
      const width = Math.min(
        rect.width + menuHorizontalBleed * 2,
        window.innerWidth - viewportPadding * 2,
      )
      const left = Math.min(
        Math.max(viewportPadding, rect.left - menuHorizontalBleed),
        window.innerWidth - width - viewportPadding,
      )

      setMenuPosition({
        top: rect.bottom + menuOffset,
        left,
        width,
      })
    }

    updatePosition()
    window.addEventListener('resize', updatePosition)
    window.addEventListener('scroll', updatePosition, true)
    return () => {
      window.removeEventListener('resize', updatePosition)
      window.removeEventListener('scroll', updatePosition, true)
    }
  }, [active, isOpen, menuHorizontalBleed, menuOffset, triggerRef])

  return (
    <div className="relative w-full" {...{ [BRANCH_PICKER_DATA_ATTRIBUTE]: '' }}>
      <button
        ref={triggerRef}
        onKeyDown={onTriggerKeyDown}
        type="button"
        aria-label={triggerAriaLabel ?? `Branch for ${workspaceName}`}
        aria-haspopup="listbox"
        aria-expanded={isOpen}
        disabled={disabled}
        onClick={onToggle}
        className={cn(
          'flex w-full min-w-0 items-center gap-1 text-left text-xs transition',
          disabled
            ? 'cursor-not-allowed text-fg-subtle'
            : 'cursor-pointer text-fg-muted hover:text-fg',
          triggerClassName,
        )}
      >
        <BranchSummary
          branchName={selectedBranch}
          placeholder={placeholder}
          commitSha={commitSha}
          isDirty={isDirty}
          statusLabel={statusLabel}
          showChevron={true}
          isOpen={isOpen}
          branchNameClassName={branchNameClassName}
        />
      </button>

      {active && isOpen && menuPosition && typeof document !== 'undefined'
        ? createPortal(
            <div
              ref={menuRef}
              tabIndex={-1}
              onKeyDown={onMenuKeyDown}
              className={cn(
                'fixed z-[80] overflow-hidden rounded-lg border border-line bg-bg shadow-lg',
                menuClassName,
              )}
              {...{ [BRANCH_PICKER_DATA_ATTRIBUTE]: '' }}
              style={{
                top: menuPosition.top,
                left: menuPosition.left,
                width: menuPosition.width,
              }}
            >
              {isLoading || menuError || branches.length === 0 ? (
                <div
                  role={!isLoading && menuError ? 'alert' : undefined}
                  className={cn(
                    'flex items-center gap-3 px-3 py-2.5 text-xs text-fg-muted',
                    (isLoading || !menuError) && 'min-h-14 justify-center',
                    !isLoading && menuError && branches.length > 0 && 'border-b border-line',
                  )}
                >
                  {isLoading ? (
                    <LoadingSpinner label={loadingLabel} />
                  ) : menuError ? (
                    <>
                      <AlertCircle aria-hidden="true" className="h-4 w-4 shrink-0 text-fg-subtle" />
                      <div className="min-w-0 flex-1 break-words">{menuError}</div>
                      {onRetry ? (
                        <RetryButton onClick={onRetry} className="min-h-8 shrink-0 px-2 text-xs">
                          {retryLabel}
                        </RetryButton>
                      ) : null}
                    </>
                  ) : emptyMessage}
                </div>
              ) : null}
              {!isLoading && branches.length > 0 ? (
                <div
                  className="max-h-64 overflow-y-auto p-2"
                  role="listbox"
                  aria-label={listboxLabel ?? `Branch options for ${workspaceName}`}
                >
                  {branches.map((branch) => {
                    const selected = branch.name === selectedBranch
                    const publishedCommit = resolveSelectedBranchCommitSha({ branches: [branch], selectedBranch: branch.name })
                    return (
                      <button
                        key={branch.name}
                        type="button"
                        role="option"
                        tabIndex={-1}
                        aria-selected={selected}
                        disabled={optionsDisabled}
                        onClick={() => onSelect(branch.name)}
                        className={cn(
                          'flex w-full min-w-0 items-center gap-1.5 rounded-md px-2.5 py-2.5 text-left text-xs transition-colors focus-visible:bg-bg-secondary',
                          selected ? 'bg-athena-500/10' : 'hover:bg-bg-secondary',
                          optionsDisabled && 'cursor-wait',
                        )}
                        aria-busy={pendingBranchName === branch.name}
                      >
                        <GitBranch
                          className={cn(
                            'h-3 w-3 shrink-0',
                            selected ? 'text-athena-400' : 'text-fg-subtle',
                          )}
                        />
                        <span
                          className={cn(
                            'min-w-0 flex-1 truncate font-mono',
                            selected ? 'text-athena-400' : 'text-fg',
                          )}
                        >
                          {branch.name}
                        </span>
                        {publishedCommit ? (
                          <span className="shrink-0 font-mono text-fg-subtle">
                            @ {shortBranchCommit(publishedCommit)}
                          </span>
                        ) : null}
                        <span className="flex h-4 w-4 shrink-0 items-center justify-center">
                          {selected ? (
                            <Check className="h-3.5 w-3.5 text-athena-300" />
                          ) : pendingBranchName === branch.name ? (
                            <LoadingSpinner label="Switching branch" decorative />
                          ) : null}
                        </span>
                      </button>
                    )
                  })}
                </div>
              ) : null}
            </div>,
            document.body,
          )
        : null}
    </div>
  )
}
