import { useCallback, useEffect, useRef, useState } from 'react'

import { useBuildInputQuestionController } from './BuildInputBarControllers'
import {
  PermissionRequestView,
  QuestionRequestView,
  type BuildInputPendingContext,
} from './BuildInputBarViews'
import {
  consumeKeyboardEvent,
  focusElementWithoutScroll,
} from './BuildInputBarModel'
import type { AgentQuestion, PermissionRequest } from './types'

interface PendingAgentRequestControlProps {
  autoFocus?: boolean
  pendingQuestion?: AgentQuestion
  pendingRequest?: PermissionRequest
  pendingContext?: BuildInputPendingContext
  onQuestionResponse?: (answers: Record<string, string | string[]>) => void
  onQuestionDismiss?: () => void
  onPermissionApprove?: () => void
  onPermissionReject?: () => void
}

/**
 * The one interactive control for an active Agent request. It can be mounted at
 * the durable request's timeline position or, before hydration, in the input
 * footer. Request content is supplied by the typed AgentItem when hydrated;
 * active runtime state contributes only actionability.
 */
export default function PendingAgentRequestControl({
  autoFocus = true,
  pendingQuestion,
  pendingRequest,
  pendingContext,
  onQuestionResponse,
  onQuestionDismiss,
  onPermissionApprove,
  onPermissionReject,
}: PendingAgentRequestControlProps) {
  const [showCancelFeedbackFlash, setShowCancelFeedbackFlash] = useState(false)
  const blockedFlashTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const permissionContainerRef = useRef<HTMLDivElement>(null)
  const primaryActionButtonRef = useRef<HTMLButtonElement>(null)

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

  useEffect(() => () => {
    if (blockedFlashTimeoutRef.current !== null) {
      clearTimeout(blockedFlashTimeoutRef.current)
    }
  }, [])

  useEffect(() => {
    if (!autoFocus || !pendingRequest?.request_id) return
    focusElementWithoutScroll(primaryActionButtonRef.current ?? permissionContainerRef.current)
  }, [autoFocus, pendingRequest?.request_id])

  const handlePermissionKeyDown = useCallback((event: React.KeyboardEvent) => {
    if (event.key === 'y' || (event.key === 'Enter' && event.target === event.currentTarget)) {
      consumeKeyboardEvent(event)
      onPermissionApprove?.()
    } else if (event.key === 'Escape' || event.key === 'n') {
      consumeKeyboardEvent(event)
      flashCancelFeedback()
      onPermissionReject?.()
    }
  }, [flashCancelFeedback, onPermissionApprove, onPermissionReject])

  const {
    isQuestionMode,
    questionContainerRef,
    otherInputRef,
    currentQuestion,
    totalQuestions,
    currentQuestionIndex,
    requiresDirectInput,
    isOtherMode,
    allOptions,
    focusedOptionIndex,
    multiSelectSelections,
    multiSelectContinueIndex,
    multiSelectContinueLabel,
    otherText,
    handleQuestionKeyDown,
    handleOptionClick,
    setFocusedOptionIndex,
    handleMultiSelectContinue,
    canContinue,
    handlePreviousQuestion,
    setOtherText,
    handleOtherKeyDown,
  } = useBuildInputQuestionController({
    autoFocus,
    pendingQuestion,
    onQuestionResponse,
    onQuestionDismiss,
    flashCancelFeedback,
  })

  const cancelFeedbackBorderClass = 'border-error/50 ring-1 ring-error/20'
  const warningCardBorderClass = showCancelFeedbackFlash
    ? cancelFeedbackBorderClass
    : 'border-line focus-within:border-athena-500/45 focus-within:ring-1 focus-within:ring-athena-500/20'
  const questionCardBorderClass = showCancelFeedbackFlash
    ? cancelFeedbackBorderClass
    : 'border-athena-500/30 focus:border-athena-500/45 focus:ring-1 focus:ring-athena-500/20 focus-within:border-athena-500/45 focus-within:ring-1 focus-within:ring-athena-500/20'

  if (pendingRequest) {
    return (
      <PermissionRequestView
        pendingContext={pendingContext}
        permissionContainerRef={permissionContainerRef}
        primaryActionButtonRef={primaryActionButtonRef}
        pendingRequest={pendingRequest}
        warningCardBorderClass={warningCardBorderClass}
        onKeyDown={handlePermissionKeyDown}
        onPermissionApprove={onPermissionApprove}
        onPermissionReject={onPermissionReject}
      />
    )
  }

  if (isQuestionMode && currentQuestion) {
    return (
      <QuestionRequestView
        pendingContext={pendingContext}
        questionContainerRef={questionContainerRef}
        otherInputRef={otherInputRef}
        currentQuestion={currentQuestion}
        totalQuestions={totalQuestions}
        currentQuestionIndex={currentQuestionIndex}
        requiresDirectInput={requiresDirectInput}
        isOtherMode={isOtherMode}
        questionCardBorderClass={questionCardBorderClass}
        allOptions={allOptions}
        focusedOptionIndex={focusedOptionIndex}
        multiSelectSelections={multiSelectSelections}
        multiSelectContinueIndex={multiSelectContinueIndex}
        multiSelectContinueLabel={multiSelectContinueLabel}
        otherText={otherText}
        onQuestionKeyDown={handleQuestionKeyDown}
        onOptionClick={handleOptionClick}
        onFocusedOptionIndexChange={setFocusedOptionIndex}
        onMultiSelectContinue={handleMultiSelectContinue}
        canContinue={canContinue}
        onPreviousQuestion={handlePreviousQuestion}
        onOtherTextChange={setOtherText}
        onOtherKeyDown={handleOtherKeyDown}
      />
    )
  }

  return null
}
