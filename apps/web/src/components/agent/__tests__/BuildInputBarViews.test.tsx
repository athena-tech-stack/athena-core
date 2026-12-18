import { pickerOptions } from '../modelPicker'
import { createRef, type ComponentProps } from 'react'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import type { LabModelRoute } from '@/types'
import {
  ComposerView,
  PendingContextBanner,
  PermissionRequestView,
  QuestionRequestView,
} from '../BuildInputBarViews'

function modelRoute(id: string, name: string, selectable = true): LabModelRoute {
  return {
    id,
    model: { id: name, name, label: name, description: `${name} description` },
    connection: { id: `connection-${id}`, name: 'Connection', scope: 'team' },
    display_label: `${name} via Connection`,
    selectable,
    thinking_options: [],
    unavailable_reason: selectable
      ? null
      : { short_label: 'Unavailable', detail: 'Route is offline' },
  }
}

function composerProps(
  overrides: Partial<ComponentProps<typeof ComposerView>> = {},
): ComponentProps<typeof ComposerView> {
  return {
    attachments: [],
    onRemoveAttachment: vi.fn(),
    isCommandMode: false,
    filteredCommands: [],
    selectedCommandIndex: 0,
    getModelSelector: vi.fn(() => undefined),
    getCommandSelector: vi.fn(() => undefined),
    commandArgs: '',
    openModelSelector: vi.fn(),
    primeCommandInput: vi.fn(),
    setDirectiveValue: vi.fn(),
    setSelectedCommandIndex: vi.fn(),
    onExecuteCommand: vi.fn(),
    activeModelSelector: null,
    activeModelOptions: [],
    modelSelectorIndex: 0,
    chooseModelOption: vi.fn(),
    activeCommandSelector: null,
    activeCommandOptions: [],
    commandSelectorIndex: 0,
    openCommandSelector: vi.fn(),
    closeCommandSelector: vi.fn(),
    directive: '',
    textareaRef: createRef<HTMLTextAreaElement>(),
    onInputFocus: vi.fn(),
    setIsTextareaFocused: vi.fn(),
    handleInputKeyDown: vi.fn(),
    handlePaste: vi.fn(),
    resolvedPlaceholder: 'Enter directive...',
    inputDisabled: false,
    disabledHint: null,
    showApprovalMode: true,
    approvalMode: 'edits',
    modelDisplayName: 'Gemini',
    secondaryModelDisplay: null,
    secondaryModelLabel: '/',
    showInputHint: false,
    inputHintLabel: 'ctrl+c stop',
    composerBorderClass: 'border-line',
    ...overrides,
  }
}

describe('BuildInputBarViews', () => {
  it('uses body typography for prose and monospace for slash commands', () => {
    const props = composerProps({ directive: 'Inspect this run' })
    const { rerender } = render(<ComposerView {...props} />)

    expect(screen.getByRole('textbox')).toHaveClass('font-sans', 'placeholder:font-sans', 'text-sm', 'leading-5')
    expect(screen.getByRole('textbox')).not.toHaveClass('font-mono', 'text-[13px]')

    rerender(<ComposerView {...props} directive="/model" isCommandMode />)
    expect(screen.getByRole('textbox')).toHaveValue('model')
    expect(screen.getByRole('textbox')).toHaveClass('font-mono', 'placeholder:font-sans', 'text-sm', 'leading-5')
    expect(screen.getByRole('textbox')).not.toHaveClass('font-sans')
  })

  it.each([true, false])('keeps footer metadata readable with approval mode %s', (showApprovalMode) => {
    render(<ComposerView {...composerProps({ showApprovalMode, secondaryModelDisplay: 'Backup model' })} />)

    const modelLabels = showApprovalMode
      ? [screen.getByText('Gemini'), screen.getByText('/ Backup model')]
      : [screen.getByText('model Gemini · / Backup model')]
    for (const label of modelLabels) {
      expect(label).toHaveClass('text-fg-muted')
      expect(label.closest('.font-mono.text-xs')).not.toBeNull()
    }
  })

  it('renders pending context navigation only when useful', () => {
    const { rerender } = render(<PendingContextBanner />)
    expect(screen.queryByText(/of/)).not.toBeInTheDocument()

    rerender(
      <PendingContextBanner
        pendingContext={{ eyebrow: 'Pending', title: 'Agent 1', currentIndex: 0, totalCount: 1 }}
      />,
    )
    expect(screen.getByText('Agent 1')).toBeInTheDocument()
    expect(screen.queryByRole('button')).not.toBeInTheDocument()

    const onPrevious = vi.fn()
    const onNext = vi.fn()
    const onOpenTarget = vi.fn()
    rerender(
      <PendingContextBanner
        pendingContext={{
          eyebrow: 'Pending',
          title: 'Agent 2',
          currentIndex: 1,
          totalCount: 3,
          hasPrevious: true,
          hasNext: false,
          onPrevious,
          onNext,
          onOpenTarget,
        }}
      />,
    )

    expect(screen.getByText('2 of 3')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Previous session' }))
    fireEvent.click(screen.getByRole('button', { name: 'Open session' }))
    expect(screen.getByRole('button', { name: 'Next session' })).toBeDisabled()
    expect(onPrevious).toHaveBeenCalledOnce()
    expect(onNext).not.toHaveBeenCalled()
    expect(onOpenTarget).toHaveBeenCalledOnce()
  })

  it('renders permission evidence and wires approval actions', () => {
    const onKeyDown = vi.fn()
    const onApprove = vi.fn()
    const onReject = vi.fn()
    const { container } = render(
      <PermissionRequestView
        permissionContainerRef={createRef<HTMLDivElement>()}
        primaryActionButtonRef={createRef<HTMLButtonElement>()}
        pendingRequest={{
          request_id: 'permission-1',
          kind: 'tool',
          summary: 'Run a command',
          tool_name: 'exec_command',
          reason: 'Tests the build',
          command: ['npm', 'test'],
          cwd: '/workspace',
          file_changes: [{ kind: 'modify', path: 'src/example.ts' }],
          parameters: { retries: 2, nested: { enabled: true } },
        }}
        warningCardBorderClass="border-warning"
        onKeyDown={onKeyDown}
        onPermissionApprove={onApprove}
        onPermissionReject={onReject}
      />,
    )

    expect(screen.queryByText('Tests the build')).not.toBeInTheDocument()
    expect(screen.getByText('npm test')).toBeInTheDocument()
    expect(screen.getByText('cwd: /workspace')).toBeInTheDocument()
    expect(screen.getByText('src/example.ts')).toBeInTheDocument()
    expect(screen.getByText('retries')).toBeInTheDocument()
    expect(screen.getByText('nested')).toBeInTheDocument()
    fireEvent.keyDown(container.firstElementChild as HTMLElement, { key: 'y' })
    fireEvent.click(screen.getByRole('button', { name: 'Accept (y)' }))
    fireEvent.click(screen.getByRole('button', { name: 'Reject (n)' }))
    expect(onKeyDown).toHaveBeenCalledOnce()
    expect(onApprove).toHaveBeenCalledOnce()
    expect(onReject).toHaveBeenCalledOnce()
  })

  it('wires question options, multi-select continuation, and direct text entry', () => {
    const onOptionClick = vi.fn()
    const onFocusChange = vi.fn()
    const onContinue = vi.fn()
    const onTextChange = vi.fn()
    const onOtherKeyDown = vi.fn()
    const onQuestionKeyDown = vi.fn()
    const common = {
      questionContainerRef: createRef<HTMLDivElement>(),
      otherInputRef: createRef<HTMLInputElement>(),
      totalQuestions: 2,
      currentQuestionIndex: 0,
      questionCardBorderClass: 'border-line',
      allOptions: [
        { label: 'Alpha', description: 'First option' },
        { label: 'Beta' },
      ],
      focusedOptionIndex: 0,
      multiSelectSelections: new Set([1]),
      multiSelectContinueIndex: 2,
      multiSelectContinueLabel: 'Next question',
      otherText: '',
      onQuestionKeyDown,
      onOptionClick,
      onFocusedOptionIndexChange: onFocusChange,
      onMultiSelectContinue: onContinue,
      canContinue: true,
      onPreviousQuestion: vi.fn(),
      onOtherTextChange: onTextChange,
      onOtherKeyDown,
    }
    const { rerender } = render(
      <QuestionRequestView
        {...common}
        currentQuestion={{
          id: 'choices',
          header: 'Choices',
          question: 'Choose values',
          options: common.allOptions,
          multi_select: true,
          allow_other: false,
          secret: false,
        }}
        requiresDirectInput={false}
        isOtherMode={false}
      />,
    )

    const alpha = screen.getByRole('button', { name: /Alpha/ })
    fireEvent.click(alpha)
    fireEvent.focus(alpha)
    fireEvent.mouseEnter(alpha)
    const continueButton = screen.getByRole('button', { name: 'Next question' })
    fireEvent.focus(continueButton)
    fireEvent.mouseEnter(continueButton)
    fireEvent.click(continueButton)
    fireEvent.keyDown(screen.getByText('Choose values').closest('div[tabindex="0"]') as HTMLElement, {
      key: 'ArrowDown',
    })
    expect(onOptionClick).toHaveBeenCalledWith(0)
    expect(onFocusChange).toHaveBeenCalledWith(0)
    expect(onFocusChange).toHaveBeenCalledWith(2)
    expect(onContinue).toHaveBeenCalledOnce()
    expect(onQuestionKeyDown).toHaveBeenCalledOnce()

    rerender(
      <QuestionRequestView
        {...common}
        currentQuestion={{
          id: 'response',
          header: 'Response',
          question: 'Explain why',
          options: [],
          multi_select: false,
          allow_other: false,
          secret: false,
        }}
        requiresDirectInput
        isOtherMode={false}
      />,
    )
    const input = screen.getByPlaceholderText('Type your response...')
    fireEvent.change(input, { target: { value: 'Because' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(input).toHaveAttribute('type', 'text')
    expect(onTextChange).toHaveBeenCalledWith('Because')
    expect(onOtherKeyDown).toHaveBeenCalledOnce()
    expect(screen.getByText('Enter submit · Esc dismiss')).toBeInTheDocument()
  })

  it('routes command clicks through model, option, argument, and execution behavior', () => {
    const routeA = modelRoute('route-a', 'shared')
    const routeB = modelRoute('route-b', 'shared')
    const selector = { commandName: 'model', models: [routeA, routeB], selectedModelId: null, onSelect: vi.fn() }

    const noArgs = composerProps({
      isCommandMode: true,
      filteredCommands: [{ name: 'model', description: 'Pick a model' }],
      getModelSelector: vi.fn(() => selector),
    })
    const { rerender } = render(<ComposerView {...noArgs} />)
    fireEvent.click(screen.getByText('/model'))
    expect(noArgs.openModelSelector).toHaveBeenCalledWith('model')

    const exact = composerProps({
      isCommandMode: true,
      filteredCommands: [{ name: 'model', description: 'Pick a model' }],
      commandArgs: 'route-a',
      getModelSelector: vi.fn(() => selector),
    })
    rerender(<ComposerView {...exact} />)
    fireEvent.click(screen.getByText('/model'))
    expect(exact.openModelSelector).toHaveBeenCalledWith('model', [routeA])

    const ambiguous = composerProps({
      isCommandMode: true,
      filteredCommands: [{ name: 'model', description: 'Pick a model' }],
      commandArgs: 'shared',
      getModelSelector: vi.fn(() => selector),
    })
    rerender(<ComposerView {...ambiguous} />)
    fireEvent.click(screen.getByText('/model'))
    expect(ambiguous.openModelSelector).toHaveBeenCalledWith('model', [routeA, routeB])

    const option = { value: 'agent-2', label: 'Agent 2', description: 'Resume agent' }
    const commandSelector = { commandName: 'resume', options: [option], onSelect: vi.fn() }
    const configured = composerProps({
      isCommandMode: true,
      filteredCommands: [{ name: 'resume', description: 'Resume agent' }],
      getCommandSelector: vi.fn(() => commandSelector),
    })
    rerender(<ComposerView {...configured} />)
    fireEvent.click(screen.getByText('/resume'))
    expect(configured.openCommandSelector).toHaveBeenCalledWith('resume')

    const requiresArgs = composerProps({
      isCommandMode: true,
      filteredCommands: [{ name: 'search', description: 'Search session', requiresArgs: true }],
    })
    rerender(<ComposerView {...requiresArgs} />)
    fireEvent.click(screen.getByText('/search'))
    expect(requiresArgs.primeCommandInput).toHaveBeenCalledWith(requiresArgs.filteredCommands[0])

    const execute = composerProps({
      isCommandMode: true,
      filteredCommands: [{ name: 'help', description: 'Show help' }],
    })
    rerender(<ComposerView {...execute} />)
    fireEvent.click(screen.getByText('/help'))
    expect(execute.onExecuteCommand).toHaveBeenCalledWith(execute.filteredCommands[0], '')
  })

  it('closes selector popovers after valid click selections', async () => {
    const unavailable = modelRoute('offline', 'Offline', false)
    const available = modelRoute('online', 'Online')
    const onModel = vi.fn()
    const options = pickerOptions([unavailable, available], {kind:'model'}, null)
    const model = composerProps({
      activeModelSelector: {
        commandName: 'model',
        models: [unavailable, available],
        selectedModelId: null,
        onSelect: onModel,
      },
      activeModelOptions: options,
      chooseModelOption: onModel,
    })
    const { rerender } = render(<ComposerView {...model} />)
    fireEvent.click(screen.getByText('Offline'))
    expect(onModel).not.toHaveBeenCalled()
    fireEvent.click(screen.getByText('Online'))
    expect(onModel).toHaveBeenCalledWith(options[1])

    const commandOption = { value: 'agent-2', label: 'Agent 2', description: 'Resume agent' }
    const onCommand = vi.fn().mockResolvedValue(undefined)
    const closeCommand = vi.fn()
    const command = composerProps({
      activeCommandSelector: {
        commandName: 'resume',
        options: [commandOption],
        onSelect: onCommand,
      },
      activeCommandOptions: [commandOption],
      closeCommandSelector: closeCommand,
    })
    rerender(<ComposerView {...command} />)
    fireEvent.click(screen.getByText('Agent 2'))
    expect(onCommand).toHaveBeenCalledWith(commandOption)
    await waitFor(() => expect(closeCommand).toHaveBeenCalledOnce())
  })

  it('wires composer input, disabled context, and model metadata', () => {
    const setFocused = vi.fn()
    const onInputFocus = vi.fn()
    const onKeyDown = vi.fn()
    const onPaste = vi.fn()
    const props = composerProps({
      directive: 'hello',
      setIsTextareaFocused: setFocused,
      onInputFocus,
      handleInputKeyDown: onKeyDown,
      handlePaste: onPaste,
      showApprovalMode: false,
      secondaryModelDisplay: 'Backup model',
      secondaryModelLabel: 'fallback',
      showInputHint: true,
    })
    const { rerender } = render(<ComposerView {...props} />)

    const input = screen.getByDisplayValue('hello')
    fireEvent.focus(input)
    fireEvent.blur(input)
    fireEvent.keyDown(input, { key: 'A' })
    fireEvent.paste(input, { clipboardData: { getData: () => 'pasted' } })
    expect(setFocused).toHaveBeenNthCalledWith(1, true)
    expect(setFocused).toHaveBeenNthCalledWith(2, false)
    expect(onInputFocus).toHaveBeenCalledOnce()
    expect(onKeyDown).toHaveBeenCalledOnce()
    expect(onPaste).toHaveBeenCalledOnce()

    rerender(
      <ComposerView
        {...props}
        inputDisabled
        disabledHint={{
          title: 'Daemon disconnected',
          detail: 'Reconnect with',
          command: <code>athena sync</code>,
        }}
      />,
    )
    expect(screen.getByText('Daemon disconnected')).toBeInTheDocument()
    expect(screen.getByText('Reconnect with')).toBeInTheDocument()
    expect(screen.getByText('athena sync')).toBeInTheDocument()
    expect(screen.getByText(/model Gemini · fallback Backup model/)).toBeInTheDocument()
    expect(screen.getByText('ctrl+c stop')).toBeInTheDocument()
  })
})
