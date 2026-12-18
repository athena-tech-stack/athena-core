import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent as ReactKeyboardEvent,
} from 'react'

import { pickerOptions, type ModelPickerOption, type ModelPickerStage } from './modelPicker'
import type { LabModelRoute, LabModelRouteModel, RouteThinking } from '@/types'
import type { CommandOption } from './CommandOptionDropdown'
import type { Command } from './commands'
import { filterCommands } from './commands'
import {
  consumeKeyboardEvent,
  firstSelectableModelIndex,
} from './BuildInputBarModel'
import type { AgentQuestion, AgentQuestionItem } from './types'

export interface BuildInputModelSelector {
  commandName: string
  models: LabModelRoute[]
  unroutedModels?: LabModelRouteModel[]
  selectedModelId: string | null
  selectedThinking?: RouteThinking
  onSelect?: (model: LabModelRoute, thinking?: RouteThinking) => void
}

export interface BuildInputCommandSelector {
  commandName: string
  options: CommandOption[]
  closeOnSelect?: boolean
  onSelect?: (option: CommandOption) => void | Promise<void>
}

export function useBuildInputSelectorController({
  directive,
  commands,
  modelSelectors,
  commandSelectors,
  setDirectiveValue,
}: {
  directive: string
  commands: Command[]
  modelSelectors: BuildInputModelSelector[]
  commandSelectors?: BuildInputCommandSelector[]
  setDirectiveValue: (value: string) => void
}) {
  const [selectedCommandIndex, setSelectedCommandIndex] = useState(0)
  const [activeModelSelectorCommand, setActiveModelSelectorCommand] = useState<string | null>(null)
  const [modelStage, setModelStage] = useState<ModelPickerStage>({ kind: 'model' })
  const [activeModelOptionsOverride, setActiveModelOptionsOverride] = useState<LabModelRoute[] | null>(null)
  const [activeCommandSelectorCommand, setActiveCommandSelectorCommand] = useState<string | null>(null)
  const [modelSelectorIndex, setModelSelectorIndex] = useState(0)
  const [commandSelectorIndex, setCommandSelectorIndex] = useState(0)

  const isCommandMode = directive.startsWith('/')
  const commandText = directive.slice(1)
  const firstSpaceIndex = commandText.indexOf(' ')
  const commandQuery = firstSpaceIndex === -1 ? commandText : commandText.slice(0, firstSpaceIndex)
  const commandArgs = firstSpaceIndex === -1 ? '' : commandText.slice(firstSpaceIndex + 1).trim()
  const filteredCommands = useMemo(
    () => (isCommandMode ? filterCommands(commandQuery, commands) : []),
    [commands, isCommandMode, commandQuery],
  )

  const activeModelSelector = useMemo(
    () => (
      activeModelSelectorCommand
        ? modelSelectors.find((selector) => (
            selector.commandName === activeModelSelectorCommand
          )) ?? null
        : null
    ),
    [activeModelSelectorCommand, modelSelectors],
  )
  const routes = activeModelOptionsOverride ?? activeModelSelector?.models ?? []
  const activeModelOptions = pickerOptions(routes, modelStage, activeModelSelector?.selectedModelId ?? null, activeModelSelector?.selectedThinking,
    activeModelOptionsOverride ? [] : activeModelSelector?.unroutedModels)
  const activeCommandSelector = useMemo(
    () => (
      activeCommandSelectorCommand
        ? commandSelectors?.find((selector) => (
            selector.commandName === activeCommandSelectorCommand
          )) ?? null
        : null
    ),
    [activeCommandSelectorCommand, commandSelectors],
  )
  const activeCommandOptions = activeCommandSelector?.options ?? []

  const getModelSelector = useCallback(
    (commandName: string) => modelSelectors.find((selector) => (
      selector.commandName === commandName
    )) ?? null,
    [modelSelectors],
  )
  const getCommandSelector = useCallback(
    (commandName: string) => commandSelectors?.find((selector) => (
      selector.commandName === commandName
    )) ?? null,
    [commandSelectors],
  )

  useEffect(() => {
    setSelectedCommandIndex(0)
  }, [filteredCommands.length])

  useEffect(() => {
    if (activeModelSelectorCommand && !activeModelSelector) {
      setActiveModelSelectorCommand(null)
      setActiveModelOptionsOverride(null)
      setModelSelectorIndex(0)
    }
  }, [activeModelSelector, activeModelSelectorCommand])

  useEffect(() => {
    if (activeCommandSelectorCommand && !activeCommandSelector) {
      setActiveCommandSelectorCommand(null)
      setCommandSelectorIndex(0)
    }
  }, [activeCommandSelector, activeCommandSelectorCommand])

  const closeModelSelector = useCallback(() => {
    setActiveModelSelectorCommand(null)
    setActiveModelOptionsOverride(null)
    setModelSelectorIndex(0)
  }, [])

  function selectRoute(route: LabModelRoute, selector: BuildInputModelSelector) {
    const choices = route.thinking_options ?? []
    if (choices.length > 1) {
      setModelStage({ kind: 'thinking', routeId: route.id })
      setModelSelectorIndex(0)
      return
    }
    if (choices.length) selector.onSelect?.(route, choices[0])
    else selector.onSelect?.(route)
    closeModelSelector()
  }

  function chooseModelOption(option: ModelPickerOption) {
    if (!activeModelSelector || !option.selectable) return
    if (modelStage.kind === 'thinking') {
      const route = routes.find(item => item.id === modelStage.routeId && item.selectable)
      const choice = route?.thinking_options?.[Number(option.id)]
      if (route && choice) activeModelSelector.onSelect?.(route, choice)
      closeModelSelector()
    } else if (modelStage.kind === 'connection') {
      const route = routes.find(item => item.id === option.id && item.selectable)
      if (route) selectRoute(route, activeModelSelector)
    } else {
      const eligible = routes.filter(route => route.model.id === option.id && route.selectable)
      if (eligible.length === 1) selectRoute(eligible[0], activeModelSelector)
      else if (eligible.length > 1) {
        setModelStage({ kind: 'connection', modelId: option.id })
        setModelSelectorIndex(0)
      }
    }
  }

  function openModelSelector(commandName: string, options?: LabModelRoute[]) {
    const selector = getModelSelector(commandName)
    if (!selector) return
    setDirectiveValue('')
    setSelectedCommandIndex(0)
    setActiveCommandSelectorCommand(null)
    setCommandSelectorIndex(0)
    setActiveModelOptionsOverride(options ?? null)
    setActiveModelSelectorCommand(commandName)
    const models = options ?? selector.models
    const selectedModel = options?.length && options.every(route => route.model.id === options[0].model.id)
      ? options[0].model.id : null
    const eligible = models.filter(route => route.selectable)
    if (selectedModel && eligible.length === 1) {
      selectRoute(eligible[0], selector)
      return
    }
    const stage: ModelPickerStage = selectedModel && eligible.length
      ? { kind: 'connection', modelId: selectedModel } : { kind: 'model' }
    setModelStage(stage)
    setModelSelectorIndex(firstSelectableModelIndex(pickerOptions(models, stage, selector.selectedModelId)))
  }

  const closeCommandSelector = useCallback(() => {
    setActiveCommandSelectorCommand(null)
    setCommandSelectorIndex(0)
  }, [])

  const openCommandSelector = useCallback((commandName: string) => {
    setDirectiveValue('')
    setSelectedCommandIndex(0)
    setActiveModelSelectorCommand(null)
    setModelSelectorIndex(0)
    setCommandSelectorIndex(0)
    setActiveCommandSelectorCommand(commandName)
  }, [setDirectiveValue])

  const primeCommandInput = useCallback((command: Command) => {
    setDirectiveValue(`/${command.name}${command.requiresArgs ? ' ' : ''}`)
    setSelectedCommandIndex(0)
  }, [setDirectiveValue])

  return {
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
  }
}

interface QuestionDraft {
  selected: Set<number>
  text: string
  otherMode: boolean
}

function emptyQuestionDraft(question: AgentQuestionItem | undefined): QuestionDraft {
  return { selected: new Set(), text: '', otherMode: Boolean(question && (question.secret || question.options.length === 0)) }
}

function questionAnswer(question: AgentQuestionItem, draft: QuestionDraft): string | string[] | null {
  const direct = question.secret || question.options.length === 0
  const labels = direct ? [draft.text.trim()] : Array.from(draft.selected).map(index => (
    index === question.options.length && question.allow_other
      ? draft.text.trim() : question.options[index]?.label ?? ''
  ))
  if (!labels.length || labels.some(label => !label.trim())) return null
  return question.multi_select ? labels : labels[0]
}

export function useBuildInputQuestionController({
  autoFocus = true,
  pendingQuestion,
  onQuestionResponse,
  onQuestionDismiss,
  flashCancelFeedback,
}: {
  pendingQuestion?: AgentQuestion
  onQuestionResponse?: (answers: Record<string, string | string[]>) => void
  onQuestionDismiss?: () => void
  flashCancelFeedback: () => void
  autoFocus?: boolean
}) {
  const [focusedOptionIndex, setFocusedOptionIndex] = useState(0)
  const [currentQuestionIndex, setCurrentQuestionIndex] = useState(0)
  const [drafts, setDrafts] = useState<Record<number, QuestionDraft>>({})
  const questionContainerRef = useRef<HTMLDivElement>(null)
  const otherInputRef = useRef<HTMLInputElement>(null)
  const lastPendingQuestionRequestId = useRef<string | null>(null)

  useEffect(() => {
    const requestId = pendingQuestion?.request_id ?? null
    if (lastPendingQuestionRequestId.current === requestId) return
    lastPendingQuestionRequestId.current = requestId
    setFocusedOptionIndex(0)
    setCurrentQuestionIndex(0)
    setDrafts({})
  }, [pendingQuestion?.request_id])

  const currentQuestion = pendingQuestion?.questions[currentQuestionIndex]
  const draft = drafts[currentQuestionIndex] ?? emptyQuestionDraft(currentQuestion)
  const otherText = draft.text
  const isOtherMode = draft.otherMode
  const multiSelectSelections = draft.selected
  const totalQuestions = pendingQuestion?.questions.length ?? 0
  const requiresDirectInput = Boolean(currentQuestion && (currentQuestion.secret || currentQuestion.options.length === 0))
  const allOptions = currentQuestion ? [
    ...currentQuestion.options,
    ...(currentQuestion.allow_other ? [{ label: 'Other...', description: '' }] : []),
  ] : []
  const otherIndex = currentQuestion?.allow_other ? allOptions.length - 1 : -1
  const multiSelectContinueIndex = currentQuestion?.multi_select ? allOptions.length : -1
  const questionActionCount = allOptions.length + (currentQuestion?.multi_select ? 1 : 0)
  const multiSelectContinueLabel = currentQuestionIndex < totalQuestions - 1 ? 'Next question' : 'Submit answers'
  const canContinue = Boolean(currentQuestion && questionAnswer(currentQuestion, draft) !== null)

  useEffect(() => {
    if (!pendingQuestion) return
    if (isOtherMode) otherInputRef.current?.focus()
    else if (autoFocus) questionContainerRef.current?.focus()
  }, [autoFocus, pendingQuestion, currentQuestionIndex, isOtherMode])

  function updateDraft(next: QuestionDraft) {
    setDrafts(previous => ({ ...previous, [currentQuestionIndex]: next }))
  }

  function goToQuestion(index: number) {
    setCurrentQuestionIndex(index)
    setFocusedOptionIndex(0)
  }

  function commitAndAdvance(next: QuestionDraft) {
    if (!currentQuestion || !pendingQuestion || !onQuestionResponse) return
    if (questionAnswer(currentQuestion, next) === null) return
    const nextDrafts = { ...drafts, [currentQuestionIndex]: next }
    setDrafts(nextDrafts)
    if (currentQuestionIndex < totalQuestions - 1) {
      goToQuestion(currentQuestionIndex + 1)
      return
    }
    const answers: Record<string, string | string[]> = {}
    for (const [index, question] of pendingQuestion.questions.entries()) {
      const answer = questionAnswer(question, nextDrafts[index] ?? emptyQuestionDraft(question))
      if (answer === null) {
        goToQuestion(index)
        return
      }
      answers[question.id] = answer
    }
    onQuestionResponse(answers)
  }

  function handleOptionClick(index: number) {
    if (!currentQuestion || !allOptions[index]) return
    const selected = new Set(draft.selected)
    if (currentQuestion.multi_select) {
      if (selected.has(index)) selected.delete(index)
      else selected.add(index)
      updateDraft({ ...draft, selected, otherMode: index === otherIndex && selected.has(index) })
    } else if (index === otherIndex) {
      updateDraft({ ...draft, selected: new Set([index]), otherMode: true })
    } else {
      commitAndAdvance({ ...draft, selected: new Set([index]), otherMode: false })
    }
  }

  function handleMultiSelectContinue() {
    commitAndAdvance(draft)
  }

  function handleQuestionKeyDown(event: ReactKeyboardEvent) {
    // Native buttons own Enter/Space activation; avoid a second bubbled action.
    if (event.target !== event.currentTarget && (event.key === 'Enter' || event.key === ' ')) return
    if (!currentQuestion || questionActionCount === 0) return
    if (event.key === 'ArrowDown' || event.key === 'ArrowRight') {
      consumeKeyboardEvent(event)
      questionContainerRef.current?.focus()
      setFocusedOptionIndex(previous => (previous + 1) % questionActionCount)
    } else if (event.key === 'ArrowUp' || event.key === 'ArrowLeft') {
      consumeKeyboardEvent(event)
      questionContainerRef.current?.focus()
      setFocusedOptionIndex(previous => (previous - 1 + questionActionCount) % questionActionCount)
    } else if (event.key === 'Enter') {
      consumeKeyboardEvent(event)
      if (focusedOptionIndex === multiSelectContinueIndex) handleMultiSelectContinue()
      else handleOptionClick(focusedOptionIndex)
    } else if (event.key === ' ' && currentQuestion.multi_select) {
      consumeKeyboardEvent(event)
      if (focusedOptionIndex !== multiSelectContinueIndex) handleOptionClick(focusedOptionIndex)
    } else if (event.key === 'Escape') {
      consumeKeyboardEvent(event)
      flashCancelFeedback()
      onQuestionDismiss?.()
    }
  }

  function handleOtherKeyDown(event: ReactKeyboardEvent<HTMLInputElement>) {
    if (event.key === 'Enter') {
      consumeKeyboardEvent(event)
      if (!canContinue) return
      if (requiresDirectInput || !currentQuestion?.multi_select) commitAndAdvance(draft)
      else {
        updateDraft({ ...draft, otherMode: false })
        setFocusedOptionIndex(multiSelectContinueIndex)
      }
    } else if (event.key === 'Escape') {
      consumeKeyboardEvent(event)
      flashCancelFeedback()
      if (requiresDirectInput) onQuestionDismiss?.()
      else {
        const selected = new Set(draft.selected)
        selected.delete(otherIndex)
        updateDraft({ selected, text: '', otherMode: false })
        setFocusedOptionIndex(otherIndex)
      }
    }
  }

  return {
    isQuestionMode: Boolean(pendingQuestion),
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
    canContinue,
    handlePreviousQuestion: () => { if (currentQuestionIndex > 0) goToQuestion(currentQuestionIndex - 1) },
    handleQuestionKeyDown,
    handleOptionClick,
    setFocusedOptionIndex,
    handleMultiSelectContinue,
    setOtherText: (text: string) => updateDraft({ ...draft, text }),
    handleOtherKeyDown,
  }
}
