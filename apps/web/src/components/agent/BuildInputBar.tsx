import { useState, useRef, useEffect, useMemo, useCallback } from 'react'
import type { Command } from './commands'
import {
  ComposerView,
  type BuildInputPendingContext,
} from './BuildInputBarViews'
import {
  type BuildInputModelSelector,
  type BuildInputCommandSelector,
  useBuildInputSelectorController,
} from './BuildInputBarControllers'
import PendingAgentRequestControl from './PendingAgentRequestControl'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import type { Attachment } from '@/types/attachments'
import type { LabModelRoute, RouteThinking } from '@/types'
import { thinkingLabel } from './modelPicker'
import type {
  ApprovalMode,
  PermissionRequest,
  AgentQuestion,
} from './types'
import {
  consumeKeyboardEvent,
  hasSelectedText,
  isSelectableModel,
  isStopShortcutEvent,
  matchingModelRoutes,
  nextSelectableModelIndex,
  targetIsEditable,
} from './BuildInputBarModel'

interface BuildInputDisabledHint {
  title: string
  detail?: string
  command?: React.ReactNode
}

interface BuildInputBarProps {
  isRunning: boolean
  disabled?: boolean
  disabledHint?: BuildInputDisabledHint | null
  selectedModel: string | null
  selectedThinking?: RouteThinking
  approvalMode: ApprovalMode
  effectiveApprovalMode?: ApprovalMode
  availableModels?: LabModelRoute[]
  modelSelectors: BuildInputModelSelector[]
  commands: Command[]
  commandSelectors?: BuildInputCommandSelector[]
  placeholder?: string
  showApprovalMode?: boolean
  pendingQuestion?: AgentQuestion
  pendingRequest?: PermissionRequest
  pendingRequestRenderedInHistory?: boolean
  pendingContext?: BuildInputPendingContext
  borderColorClass?: string
  onSubmit: (directive: string, approvalMode: ApprovalMode, attachments: Attachment[]) => void | Promise<void>
  onExecuteCommand: (cmd: Command, args?: string) => void
  onApprovalModeChange: (mode: ApprovalMode) => void
  onNavigateBack?: () => void
  onInputFocus?: () => void
  onFocusUp?: () => void
  onQuestionResponse?: (answers: Record<string, string | string[]>) => void
  onQuestionDismiss?: () => void
  onPermissionApprove?: () => void
  onPermissionReject?: () => void
  onStop?: () => void
  inputHintLabel?: string
  secondaryModelDisplay?: string | null
  secondaryModelLabel?: string
  emptyEscapeAction?: 'stop' | 'navigate_back'
}

export default function BuildInputBar({
  isRunning,
  disabled,
  disabledHint,
  selectedModel,
  selectedThinking,
  approvalMode,
  effectiveApprovalMode,
  availableModels,
  modelSelectors,
  commands,
  commandSelectors,
  placeholder,
  showApprovalMode = true,
  pendingQuestion,
  pendingRequest,
  pendingRequestRenderedInHistory = false,
  pendingContext,
  borderColorClass,
  onSubmit,
  onExecuteCommand,
  onApprovalModeChange,
  onNavigateBack,
  onInputFocus,
  onFocusUp,
  onQuestionResponse,
  onQuestionDismiss,
  onPermissionApprove,
  onPermissionReject,
  onStop,
  inputHintLabel,
  secondaryModelDisplay,
  secondaryModelLabel = '/',
  emptyEscapeAction = 'stop',
}: BuildInputBarProps) {
  // Input state
  const [directive, setDirectiveValue] = useState('')
  const [showCancelFeedbackFlash, setShowCancelFeedbackFlash] = useState(false)
  const [isTextareaFocused, setIsTextareaFocused] = useState(false)
  const textareaRef = useRef<HTMLTextAreaElement>(null)
  const blockedFlashTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const latestDirectiveRef = useRef('')
  const submitClearVersionRef = useRef(0)

  const flashCancelFeedback = useCallback(() => {
    setShowCancelFeedbackFlash(true)
    if (blockedFlashTimeoutRef.current !== null) {
      clearTimeout(blockedFlashTimeoutRef.current)
    }
    blockedFlashTimeoutRef.current = setTimeout(() => {
      setShowCancelFeedbackFlash(false)
      blockedFlashTimeoutRef.current = null
    }, 200)
  }, [])

  const inputDisabled = Boolean(disabled)
  const resolvedPlaceholder = inputDisabled
    ? disabledHint?.title ?? placeholder ?? 'Daemon disconnected...'
    : placeholder ?? 'Enter directive...'
  const showInputHint = Boolean(inputHintLabel && isTextareaFocused && directive.trim() === '')

  // Attachments context
  const attachmentsContext = useAgentAttachmentsOptional()
  const canAttach = attachmentsContext?.canAttach ?? false
  const attachments = useMemo(() => attachmentsContext?.attachments ?? [], [attachmentsContext?.attachments])
  const addAttachment = attachmentsContext?.addAttachment
  const removeAttachment = attachmentsContext?.removeAttachment

  useEffect(() => {
    latestDirectiveRef.current = directive
  }, [directive])

  const {
    isCommandMode,
    commandQuery,
    commandArgs,
    filteredCommands,
    selectedCommandIndex,
    setSelectedCommandIndex,
    activeModelSelector,
    activeModelOptions,
    chooseModelOption,
    modelSelectorIndex,
    setModelSelectorIndex,
    closeModelSelector,
    openModelSelector,
    getModelSelector,
    activeCommandSelector,
    activeCommandOptions,
    commandSelectorIndex,
    setCommandSelectorIndex,
    closeCommandSelector,
    openCommandSelector,
    getCommandSelector,
    primeCommandInput,
  } = useBuildInputSelectorController({
    directive,
    commands,
    modelSelectors,
    commandSelectors,
    setDirectiveValue,
  })
  const cancelFeedbackBorderClass = 'border-error/50 ring-1 ring-error/20'
  const composerBorderClass = showCancelFeedbackFlash
    ? cancelFeedbackBorderClass
    : borderColorClass ? borderColorClass : 'border-line focus-within:border-athena-500/50'

  useEffect(() => {
    return () => {
      if (blockedFlashTimeoutRef.current !== null) {
        clearTimeout(blockedFlashTimeoutRef.current)
      }
    }
  }, [])

  useEffect(() => {
    if (!isRunning || !onStop) return undefined

    const handleStopShortcut = (event: KeyboardEvent) => {
      if (!isStopShortcutEvent(event)) return
      if (hasSelectedText()) return
      if (targetIsEditable(event.target) && directive.trim()) return

      event.preventDefault()
      event.stopPropagation()
      flashCancelFeedback()
      onStop()
    }

    window.addEventListener('keydown', handleStopShortcut, true)
    return () => window.removeEventListener('keydown', handleStopShortcut, true)
  }, [directive, flashCancelFeedback, isRunning, onStop])

  const submitDirective = useCallback(async () => {
    const currentDirective = directive.trim()
    if (!currentDirective) return
    const currentAttachments = [...attachments]
    setDirectiveValue('')
    const submitClearVersion = submitClearVersionRef.current + 1
    submitClearVersionRef.current = submitClearVersion
    try {
      await onSubmit(currentDirective, approvalMode, currentAttachments)
    } catch (error) {
      const shouldRestoreDraft = (
        submitClearVersionRef.current === submitClearVersion
        && latestDirectiveRef.current === ''
      )
      if (shouldRestoreDraft) {
        setDirectiveValue(currentDirective)
      }
      throw error
    }
  }, [
    attachments,
    directive,
    onSubmit,
    approvalMode,
    setDirectiveValue,
  ])

  const handleInputKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    // Generic command option selector keyboard
    if (activeCommandSelector && activeCommandOptions.length > 0) {
      if (e.key === '/') {
        consumeKeyboardEvent(e)
        flashCancelFeedback()
        closeCommandSelector()
        setDirectiveValue('')
        return
      }
      if (e.key === 'ArrowDown') {
        consumeKeyboardEvent(e)
        setCommandSelectorIndex(prev => prev < activeCommandOptions.length - 1 ? prev + 1 : 0)
        return
      }
      if (e.key === 'ArrowUp') {
        consumeKeyboardEvent(e)
        setCommandSelectorIndex(prev => prev > 0 ? prev - 1 : activeCommandOptions.length - 1)
        return
      }
      if (e.key === 'Enter') {
        consumeKeyboardEvent(e)
        const option = activeCommandOptions[commandSelectorIndex]
        if (option) {
          const shouldClose = activeCommandSelector.closeOnSelect !== false
          void Promise.resolve(activeCommandSelector.onSelect?.(option)).finally(() => {
            if (shouldClose) {
              closeCommandSelector()
            }
          })
        }
        return
      }
      if (e.key === 'Escape') {
        consumeKeyboardEvent(e)
        closeCommandSelector()
        return
      }
      return
    }

    // Model selector keyboard
    if (activeModelSelector && activeModelOptions.length > 0) {
      if (e.key === '/') {
        consumeKeyboardEvent(e)
        flashCancelFeedback()
        closeModelSelector()
        setDirectiveValue('')
        return
      }
      if (e.key === 'ArrowDown') {
        consumeKeyboardEvent(e)
        setModelSelectorIndex((prev) => nextSelectableModelIndex(activeModelOptions, prev, 1))
        return
      }
      if (e.key === 'ArrowUp') {
        consumeKeyboardEvent(e)
        setModelSelectorIndex((prev) => nextSelectableModelIndex(activeModelOptions, prev, -1))
        return
      }
      if (e.key === 'Enter') {
        consumeKeyboardEvent(e)
        const model = activeModelOptions[modelSelectorIndex]
        if (model && isSelectableModel(model)) {
          chooseModelOption(model)
        }
        return
      }
      if (e.key === 'Escape') {
        consumeKeyboardEvent(e)
        closeModelSelector()
        return
      }
      return
    }

    // Command mode keyboard
    if (isCommandMode && filteredCommands.length > 0) {
      if (e.key === 'ArrowDown') {
        consumeKeyboardEvent(e)
        setSelectedCommandIndex(prev =>
          prev < filteredCommands.length - 1 ? prev + 1 : 0
        )
        return
      }
      if (e.key === 'ArrowUp') {
        consumeKeyboardEvent(e)
        setSelectedCommandIndex(prev =>
          prev > 0 ? prev - 1 : filteredCommands.length - 1
        )
        return
      }
      if (e.key === 'Tab') {
        consumeKeyboardEvent(e)
        const cmd = filteredCommands[selectedCommandIndex]
        if (cmd) {
          primeCommandInput(cmd)
        }
        return
      }
      if (e.key === 'Enter' && !e.shiftKey) {
        consumeKeyboardEvent(e)
        const cmd = filteredCommands[selectedCommandIndex]
        if (cmd) {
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
        }
        return
      }
    }

    if (e.key === 'Backspace' && isCommandMode && commandQuery === '') {
      consumeKeyboardEvent(e)
      setDirectiveValue('')
      setSelectedCommandIndex(0)
      return
    }

    if (isStopShortcutEvent(e) && !directive.trim() && isRunning && onStop) {
      consumeKeyboardEvent(e)
      flashCancelFeedback()
      onStop()
      return
    }

    if (e.key === 'Escape') {
      consumeKeyboardEvent(e)
      if (isCommandMode) {
        setDirectiveValue('')
        setSelectedCommandIndex(0)
        return
      }
      if (attachments.length > 0) {
        const lastAttachment = attachments[attachments.length - 1]
        removeAttachment?.(lastAttachment)
        return
      }
      if (!directive.trim()) {
        if (emptyEscapeAction === 'navigate_back') {
          onNavigateBack?.()
        } else if (onStop && isRunning) {
          flashCancelFeedback()
          onStop()
        } else {
          flashCancelFeedback()
          onNavigateBack?.()
        }
        return
      }
      flashCancelFeedback()
      return
    }

    if (e.key === 'ArrowUp') {
      const pos = textareaRef.current?.selectionStart ?? 0
      const isFirstLine = pos === 0 || !directive.slice(0, pos).includes('\n')
      if (isFirstLine) {
        consumeKeyboardEvent(e)
        onFocusUp?.()
        return
      }
    }

    // Enter = submit, Shift+Enter = newline
    if (e.key === 'Enter' && !e.shiftKey && directive.trim()) {
      if (disabled) {
        consumeKeyboardEvent(e)
        return
      }
      consumeKeyboardEvent(e)
      void submitDirective().catch(() => {})
    }
    if (e.key === 'Tab' && e.shiftKey) {
      consumeKeyboardEvent(e)
      const nextMode: ApprovalMode =
        approvalMode === 'ask' ? 'edits' : approvalMode === 'edits' ? 'skip' : 'ask'
      onApprovalModeChange(nextMode)
    }
  }

  // Handle paste
  const handlePaste = (e: React.ClipboardEvent) => {
    const text = e.clipboardData.getData('text')
    if (text.length > 500 && addAttachment && canAttach) {
      e.preventDefault()
      addAttachment({
        type: 'pasted_content',
        content: text,
        preview: text.slice(0, 100).replace(/\n/g, ' ') + (text.length > 100 ? '...' : ''),
        lineCount: text.split('\n').length,
        charCount: text.length,
      })
    }
  }

  // Model display name
  const modelDisplayName = useMemo(() => {
    const route = availableModels?.find((model) => model.id === selectedModel)
    const choice = selectedThinking ?? route?.thinking_options?.[0]
    const thinking = choice ? thinkingLabel(choice) : undefined
    if (route) {
      return thinking ? `${route.model.label} · ${thinking} · ${route.connection.name}` : route.display_label
    }
    if (!selectedModel) return availableModels?.[0]?.display_label ?? 'auto'
    const label = availableModels ? 'Selected model' : selectedModel
    return thinking ? `${label} · ${thinking}` : label
  }, [availableModels, selectedModel, selectedThinking])

  if (pendingRequest || pendingQuestion) {
    return (
      <PendingAgentRequestControl
        pendingContext={pendingContext}
        pendingRequest={pendingRequest}
        pendingQuestion={pendingQuestion}
        onPermissionApprove={onPermissionApprove}
        onPermissionReject={onPermissionReject}
        onQuestionResponse={onQuestionResponse}
        onQuestionDismiss={onQuestionDismiss}
      />
    )
  }

  // The durable history card owns the sole interactive control once the
  // canonical request item has hydrated. Keep the composer hidden while that
  // request remains pending instead of presenting two conflicting actions.
  if (pendingRequestRenderedInHistory) {
    return null
  }

  return (
    <ComposerView
      attachments={attachments}
      onRemoveAttachment={removeAttachment}
      isCommandMode={isCommandMode}
      filteredCommands={filteredCommands}
      selectedCommandIndex={selectedCommandIndex}
      getModelSelector={(commandName) => getModelSelector(commandName) ?? undefined}
      getCommandSelector={(commandName) => getCommandSelector(commandName) ?? undefined}
      commandArgs={commandArgs}
      openModelSelector={openModelSelector}
      primeCommandInput={primeCommandInput}
      setDirectiveValue={setDirectiveValue}
      setSelectedCommandIndex={setSelectedCommandIndex}
      onExecuteCommand={onExecuteCommand}
      activeModelSelector={activeModelSelector}
      activeModelOptions={activeModelOptions}
      modelSelectorIndex={modelSelectorIndex}
      chooseModelOption={chooseModelOption}
      activeCommandSelector={activeCommandSelector}
      activeCommandOptions={activeCommandOptions}
      commandSelectorIndex={commandSelectorIndex}
      openCommandSelector={openCommandSelector}
      closeCommandSelector={closeCommandSelector}
      directive={directive}
      textareaRef={textareaRef}
      onInputFocus={onInputFocus}
      setIsTextareaFocused={setIsTextareaFocused}
      handleInputKeyDown={handleInputKeyDown}
      handlePaste={handlePaste}
      resolvedPlaceholder={resolvedPlaceholder}
      inputDisabled={inputDisabled}
      disabledHint={disabledHint}
      showApprovalMode={showApprovalMode}
      approvalMode={approvalMode}
      effectiveApprovalMode={effectiveApprovalMode}
      modelDisplayName={modelDisplayName}
      secondaryModelDisplay={secondaryModelDisplay}
      secondaryModelLabel={secondaryModelLabel}
      showInputHint={showInputHint}
      inputHintLabel={inputHintLabel}
      composerBorderClass={composerBorderClass}
    />
  )
}
