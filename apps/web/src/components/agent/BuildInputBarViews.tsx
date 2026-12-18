import type { BuildInputModelSelector } from './BuildInputBarControllers'
import type { ModelPickerOption } from './modelPicker'
import { useCallback, useLayoutEffect, type ClipboardEvent, type KeyboardEvent, type ReactNode, type RefObject } from 'react'

import type { LabModelRoute } from '@/types'
import type { Attachment } from '@/types/attachments'
import AttachmentBar from './AttachmentBar'
import CommandDropdown from './CommandDropdown'
import CommandOptionDropdown, { type CommandOption } from './CommandOptionDropdown'
import ModelSelectorDropdown from './ModelSelectorDropdown'
import ParameterEntry from './ParameterEntry'
import type { Command } from './commands'
import type { AgentQuestionItem, PermissionRequest } from './types'
import {
  matchingModelRoutes,
  primaryActionButtonClass,
  secondaryActionButtonClass,
} from './BuildInputBarModel'

export interface BuildInputPendingContext {
  eyebrow: string
  title: string
  currentIndex: number
  totalCount: number
  hasPrevious?: boolean
  hasNext?: boolean
  onPrevious?: () => void
  onNext?: () => void
  onOpenTarget?: () => void
}

interface CommandSelectorState {
  commandName: string
  options: CommandOption[]
  closeOnSelect?: boolean
  onSelect?: (option: CommandOption) => void | Promise<void>
}

export function PendingContextBanner({
  pendingContext,
}: {
  pendingContext?: BuildInputPendingContext
}) {
  if (!pendingContext) return null
  const showCount = pendingContext.totalCount > 1
  const showNavigation = Boolean(
    showCount && (pendingContext.onPrevious || pendingContext.onNext),
  )
  return (
    <div className="mb-2 flex items-center justify-between gap-3 rounded-lg border border-line/60 bg-bg/40 px-3 py-2">
      <div className="min-w-0">
        <div className="truncate text-[11px] uppercase tracking-wide text-fg-subtle">
          {pendingContext.eyebrow}
        </div>
        <div className="truncate text-xs text-fg">{pendingContext.title}</div>
      </div>
      <div className="flex shrink-0 items-center gap-2">
        {showCount ? (
          <span className="text-[11px] text-fg-subtle">
            {pendingContext.currentIndex + 1} of {pendingContext.totalCount}
          </span>
        ) : null}
        {showNavigation ? (
          <>
            <button
              type="button"
              onClick={pendingContext.onPrevious}
              disabled={!pendingContext.hasPrevious}
              className="rounded-lg border border-line bg-bg-secondary px-2 py-1 text-[11px] font-medium text-fg-muted transition-colors hover:text-fg disabled:cursor-default disabled:opacity-40"
            >
              Previous session
            </button>
            <button
              type="button"
              onClick={pendingContext.onNext}
              disabled={!pendingContext.hasNext}
              className="rounded-lg border border-line bg-bg-secondary px-2 py-1 text-[11px] font-medium text-fg-muted transition-colors hover:text-fg disabled:cursor-default disabled:opacity-40"
            >
              Next session
            </button>
          </>
        ) : null}
        {pendingContext.onOpenTarget ? (
          <button
            type="button"
            onClick={pendingContext.onOpenTarget}
            className="rounded-lg border border-line bg-bg-secondary px-2 py-1 text-[11px] font-medium text-fg-muted transition-colors hover:text-fg"
          >
            Open session
          </button>
        ) : null}
      </div>
    </div>
  )
}

export function PermissionRequestView({
  pendingContext,
  permissionContainerRef,
  primaryActionButtonRef,
  pendingRequest,
  warningCardBorderClass,
  onKeyDown,
  onPermissionApprove,
  onPermissionReject,
}: {
  pendingContext?: BuildInputPendingContext
  permissionContainerRef: RefObject<HTMLDivElement>
  primaryActionButtonRef: RefObject<HTMLButtonElement>
  pendingRequest: PermissionRequest
  warningCardBorderClass: string
  onKeyDown: (event: KeyboardEvent) => void
  onPermissionApprove?: () => void
  onPermissionReject?: () => void
}) {
  const params = pendingRequest.parameters
  const hasParams = params && Object.keys(params).length > 0

  return (
    <div
      ref={permissionContainerRef}
      tabIndex={-1}
      onKeyDown={onKeyDown}
      className="shrink-0 px-3 pb-3 pt-1.5 font-sans"
    >
      <div className={`overflow-hidden rounded-xl border bg-bg-tertiary transition-colors ${warningCardBorderClass}`}>
        <div className="max-h-72 overflow-y-auto px-3 py-3">
          <p className="break-words text-sm font-medium leading-5 text-fg mb-2">{pendingRequest.summary}</p>
          <div>
            {pendingRequest.command && pendingRequest.command.length > 0 && (
              <div className="mt-2 rounded-lg border border-line/60 bg-bg-secondary/60 px-3 py-2">
                <div className="text-[11px] uppercase tracking-wide text-fg-subtle">Command</div>
                <code className="mt-1 block whitespace-pre-wrap break-all font-mono text-xs leading-5 text-fg">{pendingRequest.command.join(' ')}</code>
                {pendingRequest.cwd && (
                  <div className="mt-1 break-all font-mono text-[11px] text-fg-muted">cwd: {pendingRequest.cwd}</div>
                )}
              </div>
            )}
            {pendingRequest.file_changes && pendingRequest.file_changes.length > 0 && (
              <div className="mt-2 rounded-lg border border-line/60 bg-bg-secondary/60 px-3 py-2">
                <div className="text-[11px] uppercase tracking-wide text-fg-subtle">Files</div>
                <div className="mt-1 divide-y divide-line/50">
                  {pendingRequest.file_changes.map(change => (
                    <div key={`${change.kind}:${change.path}`} className="break-all py-1 font-mono text-xs text-fg">
                      <span className="text-fg-muted">{change.kind}</span> {change.path}
                    </div>
                  ))}
                </div>
              </div>
            )}
            {hasParams && (
              <div className="mt-3 divide-y divide-line/50 border-t border-line/60 pt-2">
                {Object.entries(params).map(([key, value]) => (
                  <ParameterEntry key={key} name={key} value={value} />
                ))}
              </div>
            )}
          </div>
        </div>
        <div className="flex flex-wrap items-center justify-between gap-3 border-t border-line/60 px-3 py-2.5">
          {pendingContext && pendingContext.totalCount > 1 ? (
            <span className="text-[11px] tabular-nums text-fg-subtle">
              {pendingContext.currentIndex + 1}/{pendingContext.totalCount}
            </span>
          ) : null}
          <div className="ml-auto flex items-center gap-2">
            <button
              ref={primaryActionButtonRef}
              type="button"
              onClick={onPermissionApprove}
              className={primaryActionButtonClass}
            >
              Accept (y)
            </button>
            <button
              type="button"
              onClick={onPermissionReject}
              className={secondaryActionButtonClass}
            >
              Reject (n)
            </button>
          </div>
        </div>
      </div>
    </div>
  )
}

export function QuestionRequestView({
  pendingContext,
  questionContainerRef,
  otherInputRef,
  currentQuestion,
  totalQuestions,
  currentQuestionIndex,
  requiresDirectInput,
  isOtherMode,
  questionCardBorderClass,
  allOptions,
  focusedOptionIndex,
  multiSelectSelections,
  multiSelectContinueIndex,
  multiSelectContinueLabel,
  otherText,
  onQuestionKeyDown,
  onOptionClick,
  onFocusedOptionIndexChange,
  onMultiSelectContinue,
  canContinue,
  onPreviousQuestion,
  onOtherTextChange,
  onOtherKeyDown,
}: {
  pendingContext?: BuildInputPendingContext
  questionContainerRef: RefObject<HTMLDivElement>
  otherInputRef: RefObject<HTMLInputElement>
  currentQuestion: AgentQuestionItem
  totalQuestions: number
  currentQuestionIndex: number
  requiresDirectInput: boolean
  isOtherMode: boolean
  questionCardBorderClass: string
  allOptions: Array<{ label: string; description?: string }>
  focusedOptionIndex: number
  multiSelectSelections: Set<number>
  multiSelectContinueIndex: number
  multiSelectContinueLabel: string
  otherText: string
  onQuestionKeyDown: (event: KeyboardEvent) => void
  onOptionClick: (index: number) => void
  onFocusedOptionIndexChange: (index: number) => void
  onMultiSelectContinue: () => void
  canContinue: boolean
  onPreviousQuestion: () => void
  onOtherTextChange: (value: string) => void
  onOtherKeyDown: (event: KeyboardEvent<HTMLInputElement>) => void
}) {
  const questionHint = requiresDirectInput
    ? 'Enter submit · Esc dismiss'
    : currentQuestion.multi_select
      ? isOtherMode
        ? 'Enter done · Esc back'
        : '↑↓ choose option · Space/Enter toggle · Enter on continue proceeds · Esc dismiss'
      : isOtherMode
        ? 'Enter submit · Esc back'
        : '↑↓ choose option · Enter select · Esc dismiss'

  return (
    <div className="shrink-0 px-3 pb-3 pt-1.5 font-mono">
      <PendingContextBanner pendingContext={pendingContext} />
      <div
        ref={questionContainerRef}
        tabIndex={0}
        onKeyDown={isOtherMode || requiresDirectInput ? undefined : onQuestionKeyDown}
        className={`overflow-hidden rounded-xl border bg-bg-tertiary transition-colors focus:outline-none ${questionCardBorderClass}`}
      >
        <div className="px-3 py-2.5">
          <p className="mb-3 text-sm font-medium text-fg">
            {currentQuestion.question}
            {totalQuestions > 1 && (
              <span className="ml-2 font-normal text-fg-muted">({currentQuestionIndex + 1}/{totalQuestions})</span>
            )}
          </p>
          {currentQuestionIndex > 0 && (
            <button type="button" onClick={onPreviousQuestion} className="mb-3 text-xs text-fg-muted hover:text-fg">
              Previous question
            </button>
          )}
          {!requiresDirectInput && allOptions.length > 0 && (
            <div className="grid gap-2">
              {allOptions.map((opt, index) => (
                <button
                  key={index}
                  type="button"
                  onClick={() => onOptionClick(index)}
                  onFocus={() => onFocusedOptionIndexChange(index)}
                  onMouseEnter={() => onFocusedOptionIndexChange(index)}
                  className={`rounded-lg border px-3 py-2 text-left transition-colors ${
                    index === focusedOptionIndex
                      ? 'border-athena-500/50 bg-bg-secondary'
                      : currentQuestion.multi_select && multiSelectSelections.has(index)
                        ? 'border-athena-500/30 bg-athena-500/5'
                        : 'border-line hover:border-athena-500/30 hover:bg-bg-secondary'
                  }`}
                >
                  <div className="flex items-center gap-2">
                    {currentQuestion.multi_select && (
                      <span className="flex-shrink-0 text-sm text-athena-400">
                        {multiSelectSelections.has(index) ? '☑' : '☐'}
                      </span>
                    )}
                    <div>
                      <span className="text-sm text-fg">{opt.label}</span>
                      {opt.description && <p className="mt-0.5 text-xs text-fg-muted">{opt.description}</p>}
                    </div>
                  </div>
                </button>
              ))}
            </div>
          )}

          {currentQuestion.multi_select && !isOtherMode && !requiresDirectInput && (
            <div className="mt-3">
              <button
                type="button"
                onClick={onMultiSelectContinue}
                disabled={!canContinue}
                onFocus={() => onFocusedOptionIndexChange(multiSelectContinueIndex)}
                onMouseEnter={() => onFocusedOptionIndexChange(multiSelectContinueIndex)}
                className={`w-full rounded-lg border px-3 py-2 text-sm font-medium transition-colors ${
                  focusedOptionIndex === multiSelectContinueIndex
                    ? 'border-athena-500/50 bg-athena-500/12 text-athena-300'
                    : 'border-line bg-bg-secondary text-fg-muted hover:border-athena-500/30 hover:bg-bg-secondary/80 hover:text-fg'
                }`}
              >
                {multiSelectContinueLabel}
              </button>
            </div>
          )}

          {(isOtherMode || requiresDirectInput) && (
            <div className="mt-2">
              <input
                ref={otherInputRef}
                value={otherText}
                onChange={(event) => onOtherTextChange(event.target.value)}
                onKeyDown={onOtherKeyDown}
                type={currentQuestion.secret ? 'password' : 'text'}
                placeholder={currentQuestion.secret ? 'Type hidden response...' : 'Type your response...'}
                className="w-full rounded-lg border border-line bg-bg-secondary px-3 py-2 text-sm text-fg placeholder:text-fg-subtle focus:border-athena-500/50 focus:outline-none"
              />
            </div>
          )}
        </div>
        <div className="border-t border-line/50 px-3 py-2 text-xs text-fg-subtle">
          {questionHint}
        </div>
      </div>
    </div>
  )
}

export function ComposerView({
  attachments,
  onRemoveAttachment,
  isCommandMode,
  filteredCommands,
  selectedCommandIndex,
  getModelSelector,
  getCommandSelector,
  commandArgs,
  openModelSelector,
  primeCommandInput,
  setDirectiveValue,
  setSelectedCommandIndex,
  onExecuteCommand,
  activeModelSelector,
  activeModelOptions,
  modelSelectorIndex,
  chooseModelOption,
  activeCommandSelector,
  activeCommandOptions,
  commandSelectorIndex,
  openCommandSelector,
  closeCommandSelector,
  directive,
  textareaRef,
  onInputFocus,
  setIsTextareaFocused,
  handleInputKeyDown,
  handlePaste,
  resolvedPlaceholder,
  inputDisabled,
  disabledHint,
  showApprovalMode,
  approvalMode,
  effectiveApprovalMode,
  modelDisplayName,
  secondaryModelDisplay,
  secondaryModelLabel,
  showInputHint,
  inputHintLabel,
  composerBorderClass,
}: {
  attachments: Attachment[]
  onRemoveAttachment?: (attachment: Attachment) => void
  isCommandMode: boolean
  filteredCommands: Command[]
  selectedCommandIndex: number
  getModelSelector: (commandName: string) => BuildInputModelSelector | undefined
  getCommandSelector: (commandName: string) => CommandSelectorState | undefined
  commandArgs: string
  openModelSelector: (commandName: string, models?: LabModelRoute[]) => void
  primeCommandInput: (command: Command) => void
  setDirectiveValue: (value: string) => void
  setSelectedCommandIndex: (value: number) => void
  onExecuteCommand: (cmd: Command, args?: string) => void
  activeModelSelector: BuildInputModelSelector | null
  activeModelOptions: ModelPickerOption[]
  modelSelectorIndex: number
  chooseModelOption: (option: ModelPickerOption) => void
  activeCommandSelector: CommandSelectorState | null
  activeCommandOptions: CommandOption[]
  commandSelectorIndex: number
  openCommandSelector: (commandName: string) => void
  closeCommandSelector: () => void
  directive: string
  textareaRef: RefObject<HTMLTextAreaElement>
  onInputFocus?: () => void
  setIsTextareaFocused: (focused: boolean) => void
  handleInputKeyDown: (event: KeyboardEvent<HTMLTextAreaElement>) => void
  handlePaste: (event: ClipboardEvent<HTMLTextAreaElement>) => void
  resolvedPlaceholder: string
  inputDisabled: boolean
  disabledHint?: { title: string; detail?: string; command?: ReactNode } | null
  showApprovalMode: boolean
  approvalMode: string
  effectiveApprovalMode?: string
  modelDisplayName: string
  secondaryModelDisplay?: string | null
  secondaryModelLabel: string
  showInputHint: boolean
  inputHintLabel?: string
  composerBorderClass: string
}) {
  const resizeTextarea = useCallback(() => {
    const textarea = textareaRef.current
    if (!textarea) return

    // Let rows={1} size an empty composer, including a bare slash command.
    if (textarea.value === '') {
      textarea.style.height = ''
      return
    }

    textarea.style.height = 'auto'
    textarea.style.height = `${textarea.scrollHeight}px`
  }, [textareaRef])

  useLayoutEffect(() => {
    resizeTextarea()
  }, [directive, resizeTextarea])

  useLayoutEffect(() => {
    const textarea = textareaRef.current
    if (!textarea) return

    let previousWidth: number | undefined
    let resizeFrame: number | null = null
    const observer = new ResizeObserver(([entry]) => {
      const width = entry.contentRect.width
      if (width === previousWidth) return
      previousWidth = width

      // Measure outside observer delivery so changing height cannot create a
      // resize-observer loop. Height-only notifications never schedule work.
      if (resizeFrame === null) {
        resizeFrame = requestAnimationFrame(() => {
          resizeFrame = null
          resizeTextarea()
        })
      }
    })
    observer.observe(textarea)
    return () => {
      observer.disconnect()
      if (resizeFrame !== null) cancelAnimationFrame(resizeFrame)
    }
  }, [resizeTextarea, textareaRef])

  const activeApprovalMode = effectiveApprovalMode ?? approvalMode
  const approvalModeColor =
    activeApprovalMode === 'skip'
      ? 'text-error'
      : activeApprovalMode === 'edits'
        ? 'text-violet-400'
        : 'text-athena-400'

  return (
    <div className="relative z-10 shrink-0 px-3 pb-3 pt-1.5">
      <div className={`flex flex-col border rounded-xl bg-bg-tertiary transition-colors ${composerBorderClass}`}>
        {attachments.length > 0 && onRemoveAttachment && (
          <div className="order-1">
            <AttachmentBar attachments={attachments} onRemove={onRemoveAttachment} />
          </div>
        )}

        <div className="order-2 px-3 py-2.5 font-sans text-sm leading-5 relative">
          {isCommandMode && filteredCommands.length > 0 && (
            <div className="absolute bottom-full left-0 right-0 z-20 mb-1">
              <CommandDropdown
                commands={filteredCommands}
                selectedIndex={selectedCommandIndex}
                onSelect={(cmd) => {
                  const selector = getModelSelector(cmd.name)
                  if (selector && !commandArgs && (selector.models.length > 0 || selector.unroutedModels?.length)) {
                    openModelSelector(cmd.name)
                    return
                  }
                  if (selector && commandArgs) {
                    const matches = matchingModelRoutes(selector.models, commandArgs)
                    if (matches.length === 1 && !matches[0].selectable) {
                      setDirectiveValue('')
                      onExecuteCommand(cmd, commandArgs)
                      return
                    }
                    if (matches.length > 0) {
                      openModelSelector(cmd.name, matches)
                      return
                    }
                  }
                  const commandSelector = getCommandSelector(cmd.name)
                  if (commandSelector && !commandArgs && commandSelector.options.length > 0) {
                    openCommandSelector(cmd.name)
                    return
                  }
                  if (cmd.requiresArgs && !commandArgs) {
                    primeCommandInput(cmd)
                    return
                  }
                  setDirectiveValue('')
                  setSelectedCommandIndex(0)
                  onExecuteCommand(cmd, commandArgs)
                }}
              />
            </div>
          )}
          {activeModelSelector && activeModelOptions.length > 0 && (
            <div className="absolute bottom-full left-0 right-0 z-20 mb-1">
              <ModelSelectorDropdown
                options={activeModelOptions}
                selectedIndex={modelSelectorIndex}
                onSelect={chooseModelOption}
              />
            </div>
          )}
          {activeCommandSelector && activeCommandOptions.length > 0 && (
            <div className="absolute bottom-full left-0 right-0 z-20 mb-1">
              <CommandOptionDropdown
                options={activeCommandOptions}
                selectedIndex={commandSelectorIndex}
                onSelect={(option) => {
                  const shouldClose = activeCommandSelector.closeOnSelect !== false
                  void Promise.resolve(activeCommandSelector.onSelect?.(option)).finally(() => {
                    if (shouldClose) {
                      closeCommandSelector()
                    }
                  })
                }}
              />
            </div>
          )}
          <div className="flex items-start gap-2">
            <span className="font-mono text-athena-400 leading-5">
              {isCommandMode ? '/' : '>'}
            </span>
            <textarea
              ref={textareaRef}
              value={isCommandMode ? directive.slice(1) : directive}
              onChange={(event) => setDirectiveValue(isCommandMode ? '/' + event.target.value : event.target.value)}
              onFocus={() => {
                setIsTextareaFocused(true)
                onInputFocus?.()
              }}
              onBlur={() => {
                setIsTextareaFocused(false)
                closeCommandSelector()
              }}
              onKeyDown={handleInputKeyDown}
              onPaste={handlePaste}
              placeholder={resolvedPlaceholder}
              disabled={inputDisabled}
              rows={1}
              autoCapitalize="off"
              autoComplete="off"
              autoCorrect="off"
              spellCheck={false}
              className={`flex-1 bg-transparent text-sm leading-5 placeholder:font-sans placeholder:text-fg-subtle focus:outline-none resize-none overflow-hidden max-h-40 ${
                isCommandMode ? 'font-mono' : 'font-sans'
              } ${
                isCommandMode ? 'text-athena-400' : inputDisabled ? 'text-fg-muted opacity-50' : 'text-fg'
              }`}
            />
          </div>
        </div>

        {inputDisabled && disabledHint ? (
          <div className="order-3 border-t border-line/60 px-3 py-2 text-xs">
            <span className="font-medium text-fg">{disabledHint.title}</span>
            {disabledHint.detail || disabledHint.command ? (
              <span className="ml-2 text-fg-muted">
                {disabledHint.detail}
                {disabledHint.command ? (
                  <span className="ml-1">{disabledHint.command}</span>
                ) : null}
              </span>
            ) : null}
          </div>
        ) : null}

        {showApprovalMode ? (
          <div className="order-4 px-3 pb-2 pl-8 font-mono text-xs flex items-center">
            <div className="flex-1 whitespace-nowrap overflow-hidden text-ellipsis">
              <span className={approvalModeColor}>{'>>>'}</span>
              <span className={`${approvalModeColor} ml-1`}>
                {activeApprovalMode}
              </span>
              {effectiveApprovalMode && effectiveApprovalMode !== approvalMode ? (
                <span className="text-fg-muted ml-1">
                  (configured: {approvalMode})
                </span>
              ) : null}
              <span className="text-fg-muted ml-1.5">{modelDisplayName}</span>
              {secondaryModelDisplay ? (
                <span className="text-fg-muted ml-1.5">
                  {secondaryModelLabel} {secondaryModelDisplay}
                </span>
              ) : null}
            </div>
          </div>
        ) : (
          <div className="order-4 px-3 pb-2 pl-8 font-mono text-xs text-fg-subtle flex items-center">
            <span className="flex-1 whitespace-nowrap overflow-hidden text-ellipsis text-fg-muted">
              model {modelDisplayName}
              {secondaryModelDisplay ? ` · ${secondaryModelLabel} ${secondaryModelDisplay}` : ''}
            </span>
            {showInputHint ? (
              <span className="opacity-50 mr-2">{inputHintLabel}</span>
            ) : null}
          </div>
        )}
      </div>
    </div>
  )
}
