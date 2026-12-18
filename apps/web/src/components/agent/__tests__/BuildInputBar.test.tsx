import { useEffect, type ReactElement } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { act, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import BuildInputBar from '../BuildInputBar'
import type { AgentQuestion, PermissionRequest } from '../types'
import { AgentAttachmentProvider, useAgentAttachments } from '@/context/AgentAttachmentContext'
import type { LabModelRoute } from '@/types'
import type { Attachment } from '@/types/attachments'

function modelRoute(
  id: string,
  name: string,
  label: string,
  overrides: Partial<LabModelRoute> = {},
): LabModelRoute {
  return {
    id,
    model: { id: name, name, label, description: null },
    connection: {
      id: 'connection-1',
      name: 'Athena managed',
      scope: 'installation',
    },
    display_label: label,
    thinking_options: [],
    selectable: true,
    unavailable_reason: null,
    ...overrides,
  }
}

function deferredPromise<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

const baseProps = {
  isRunning: false,
  disabled: false,
  selectedModel: null,
  approvalMode: 'edits' as const,
  onApprovalModeChange: vi.fn(),
  commands: [
    { name: 'new', description: 'New agent' },
    { name: 'model', description: 'Select model' },
    { name: 'resume', description: 'Resume agent', requiresArgs: true },
  ],
  modelSelectors: [],
  onSubmit: vi.fn(),
  onExecuteCommand: vi.fn(),
  onQuestionResponse: vi.fn(),
  onQuestionDismiss: vi.fn(),
  onPermissionApprove: vi.fn(),
  onPermissionReject: vi.fn(),
}

function renderQuestion(question: AgentQuestion, onQuestionResponse = vi.fn()) {
  return render(
    <BuildInputBar
      {...baseProps}
      onQuestionResponse={onQuestionResponse}
      pendingQuestion={question}
    />
  )
}

function AttachmentSeed({ attachment }: { attachment: Attachment }) {
  const { addAttachment } = useAgentAttachments()

  useEffect(() => {
    addAttachment(attachment)
  }, [addAttachment, attachment])

  return null
}

function renderWithAttachments(
  ui: ReactElement,
  attachment?: Attachment,
) {
  return render(
    <AgentAttachmentProvider sessionId="session-1" transcriptId="transcript-1">
      {attachment ? <AttachmentSeed attachment={attachment} /> : null}
      {ui}
    </AgentAttachmentProvider>
  )
}

function makePendingPermission(overrides: Partial<PermissionRequest> = {}): PermissionRequest {
  return {
    request_id: 'permission-1',
    kind: 'tool',
    summary: 'Agent wants to use Bash',
    tool_name: 'Bash',
    parameters: {},
    command: ['mkdir', '-p', 'athenalabs'],
    file_changes: [],
    ...overrides,
  }
}

describe('BuildInputBar', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('disables browser writing assistance on the directive textarea', () => {
    render(<BuildInputBar {...baseProps} />)

    const input = screen.getByPlaceholderText('Enter directive...')

    expect(input).toHaveAttribute('autoCapitalize', 'off')
    expect(input).toHaveAttribute('autoComplete', 'off')
    expect(input).toHaveAttribute('autoCorrect', 'off')
    expect(input).toHaveAttribute('spellCheck', 'false')
  })

  it('labels a selected route outside the shared picker without exposing its id', () => {
    render(
      <BuildInputBar
        {...baseProps}
        selectedModel="internal-route-id"
        availableModels={[]}
      />,
    )

    expect(screen.getByText('Selected model')).toBeInTheDocument()
    expect(screen.queryByText('internal-route-id')).not.toBeInTheDocument()
  })

  it('hides the composer while a durable history card owns the pending request', () => {
    render(
      <BuildInputBar
        {...baseProps}
        pendingRequestRenderedInHistory
      />,
    )

    expect(screen.queryByPlaceholderText('Enter directive...')).not.toBeInTheDocument()
  })

  it('keeps an empty composer to one line while entering command mode', async () => {
    const user = userEvent.setup()
    const scrollHeightDescriptor = Object.getOwnPropertyDescriptor(
      HTMLTextAreaElement.prototype,
      'scrollHeight',
    )
    Object.defineProperty(HTMLTextAreaElement.prototype, 'scrollHeight', {
      configurable: true,
      get: () => 80,
    })

    try {
      render(<BuildInputBar {...baseProps} />)

      const input = screen.getByPlaceholderText('Enter directive...')
      expect(input.style.height).toBe('')

      await user.type(input, '/')

      expect(input).toHaveValue('')
      expect(input.style.height).toBe('')
    } finally {
      if (scrollHeightDescriptor) {
        Object.defineProperty(HTMLTextAreaElement.prototype, 'scrollHeight', scrollHeightDescriptor)
      } else {
        delete (HTMLTextAreaElement.prototype as Partial<HTMLTextAreaElement>).scrollHeight
      }
    }
  })

  it('responds to questions using stable ids', async () => {
    const user = userEvent.setup()
    const onQuestionResponse = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        onQuestionResponse={onQuestionResponse}
        pendingQuestion={{
          request_id: 'question-1',
          questions: [
            {
              id: 'color',
              header: 'Color',
              question: 'Pick a color',
              options: [{ label: 'Blue', description: 'Preferred' }],
              multi_select: false,
              allow_other: false,
              secret: false,
            },
          ],
        }}
      />
    )

    await user.click(screen.getByRole('button', { name: /Blue/i }))

    expect(onQuestionResponse).toHaveBeenCalledWith({ color: 'Blue' })
  })

  it('masks secret question input and submits by question id', async () => {
    const user = userEvent.setup()
    const onQuestionResponse = vi.fn()

    renderQuestion(
      {
        request_id: 'question-2',
        questions: [
          {
            id: 'token',
            header: 'API token',
            question: 'Enter the API token',
            options: [],
            multi_select: false,
            allow_other: false,
            secret: true,
          },
        ],
      },
      onQuestionResponse,
    )

    const input = screen.getByPlaceholderText('Type hidden response...')
    expect(input).toHaveAttribute('type', 'password')

    await user.type(input, 'super-secret{enter}')

    expect(onQuestionResponse).toHaveBeenCalledWith({ token: 'super-secret' })
  })

  it('uses left and right navigation in multi-select mode and only advances from the continue button', async () => {
    const user = userEvent.setup()
    const onQuestionResponse = vi.fn()

    renderQuestion(
      {
        request_id: 'question-multi-1',
        questions: [
          {
            id: 'fruits',
            header: 'Fruits',
            question: 'Choose fruits',
            options: [
              { label: 'Apple', description: '' },
              { label: 'Banana', description: '' },
            ],
            multi_select: true,
            allow_other: false,
            secret: false,
          },
          {
            id: 'color',
            header: 'Color',
            question: 'Pick a color',
            options: [{ label: 'Blue', description: '' }],
            multi_select: false,
            allow_other: false,
            secret: false,
          },
        ],
      },
      onQuestionResponse,
    )

    expect(screen.getByRole('button', { name: 'Next question' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Next question' }))
    expect(screen.getByText('Choose fruits')).toBeInTheDocument()

    const questionContainer = screen.getByText('Choose fruits').closest('div[tabindex="0"]') as HTMLDivElement | null
    expect(questionContainer).not.toBeNull()
    questionContainer?.focus()

    await user.keyboard('{ArrowRight}{Enter}')

    expect(onQuestionResponse).not.toHaveBeenCalled()
    expect(screen.getByText('Choose fruits')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Next question' })).toBeInTheDocument()

    await user.keyboard('{ArrowRight}{Enter}')

    expect(onQuestionResponse).not.toHaveBeenCalled()
    expect(screen.getByText('Pick a color')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Previous question' }))
    expect(screen.getByRole('button', { name: 'Next question' })).toBeEnabled()
    await user.click(screen.getByRole('button', { name: /Apple/ }))
    await user.click(screen.getByRole('button', { name: 'Next question' }))
    await user.click(screen.getByRole('button', { name: 'Blue' }))
    expect(onQuestionResponse).toHaveBeenCalledExactlyOnceWith({ fruits: ['Banana', 'Apple'], color: 'Blue' })
  })

  it('keeps the active question when the same pending question request rerenders', async () => {
    const user = userEvent.setup()

    const question = {
      request_id: 'question-stable-1',
      questions: [
        {
          id: 'color',
          header: 'Color',
          question: 'Pick a color',
          options: [{ label: 'Blue', description: 'Preferred' }],
          multi_select: false,
          allow_other: false,
          secret: false,
        },
        {
          id: 'shape',
          header: 'Shape',
          question: 'Pick a shape',
          options: [{ label: 'Circle', description: '' }],
          multi_select: false,
          allow_other: false,
          secret: false,
        },
      ],
    }

    const { rerender } = renderQuestion(question)

    await user.click(screen.getByRole('button', { name: /Blue/i }))
    expect(screen.getByText('Pick a shape')).toBeInTheDocument()

    rerender(
      <BuildInputBar
        {...baseProps}
        pendingQuestion={{
          request_id: 'question-stable-1',
          questions: question.questions.map((item) => ({
            ...item,
            options: item.options.map((option) => ({ ...option })),
          })),
        }}
      />
    )

    expect(screen.getByText('Pick a shape')).toBeInTheDocument()
    expect(screen.queryByText('Pick a color')).not.toBeInTheDocument()
  })

  it('requests a permission-mode change without owning controlled state', async () => {
    const user = userEvent.setup()
    const onApprovalModeChange = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        approvalMode="skip"
        onApprovalModeChange={onApprovalModeChange}
      />
    )

    await user.click(screen.getByPlaceholderText('Enter directive...'))
    await user.keyboard('{Shift>}{Tab}{/Shift}')

    expect(onApprovalModeChange).toHaveBeenCalledWith('ask')
    expect(screen.getByText('skip')).toBeInTheDocument()
  })

  it('autofocuses the permission primary action and supports tab navigation between actions', async () => {
    const user = userEvent.setup()

    render(
      <BuildInputBar
        {...baseProps}
        pendingRequest={makePendingPermission()}
      />
    )

    const approveButton = screen.getByRole('button', { name: 'Accept (y)' })
    const rejectButton = screen.getByRole('button', { name: 'Reject (n)' })

    await waitFor(() => {
      expect(approveButton).toHaveFocus()
    })

    await user.tab()
    expect(rejectButton).toHaveFocus()

    await user.tab({ shift: true })
    expect(approveButton).toHaveFocus()
  })

  it('uses Enter on the focused permission action instead of always approving', async () => {
    const user = userEvent.setup()
    const onPermissionApprove = vi.fn()
    const onPermissionReject = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        onPermissionApprove={onPermissionApprove}
        onPermissionReject={onPermissionReject}
        pendingRequest={makePendingPermission()}
      />
    )

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Accept (y)' })).toHaveFocus()
    })

    await user.tab()
    expect(screen.getByRole('button', { name: 'Reject (n)' })).toHaveFocus()

    await user.keyboard('{Enter}')

    expect(onPermissionReject).toHaveBeenCalledOnce()
    expect(onPermissionApprove).not.toHaveBeenCalled()
  })

  it('keeps permission hotkeys wired to approve and reject', async () => {
    const user = userEvent.setup()
    const onPermissionApprove = vi.fn()
    const onPermissionReject = vi.fn()
    const { rerender } = render(
      <BuildInputBar
        {...baseProps}
        onPermissionApprove={onPermissionApprove}
        onPermissionReject={onPermissionReject}
        pendingRequest={makePendingPermission({ request_id: 'permission-1' })}
      />
    )

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Accept (y)' })).toHaveFocus()
    })
    await user.keyboard('y')
    expect(onPermissionApprove).toHaveBeenCalledOnce()

    rerender(
      <BuildInputBar
        {...baseProps}
        onPermissionApprove={onPermissionApprove}
        onPermissionReject={onPermissionReject}
        pendingRequest={makePendingPermission({ request_id: 'permission-2' })}
      />
    )

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Accept (y)' })).toHaveFocus()
    })
    await user.keyboard('n')
    expect(onPermissionReject).toHaveBeenCalledOnce()

    rerender(
      <BuildInputBar
        {...baseProps}
        onPermissionApprove={onPermissionApprove}
        onPermissionReject={onPermissionReject}
        pendingRequest={makePendingPermission({ request_id: 'permission-3' })}
      />
    )

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Accept (y)' })).toHaveFocus()
    })
    await user.keyboard('{Escape}')
    expect(onPermissionReject).toHaveBeenCalledTimes(2)
  })

  it('delegates empty-input escape navigation when configured to navigate back', async () => {
    const user = userEvent.setup()
    const onNavigateBack = vi.fn()
    const onStop = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        emptyEscapeAction="navigate_back"
        onNavigateBack={onNavigateBack}
        onStop={onStop}
      />
    )

    await user.click(screen.getByPlaceholderText('Enter directive...'))
    await user.keyboard('{Escape}')

    expect(onNavigateBack).toHaveBeenCalledOnce()
    expect(onStop).not.toHaveBeenCalled()
  })

  it('uses stop as the default empty-input escape action while running', async () => {
    const user = userEvent.setup()
    const onNavigateBack = vi.fn()
    const onStop = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        onNavigateBack={onNavigateBack}
        onStop={onStop}
      />
    )

    await user.click(screen.getByPlaceholderText('Enter directive...'))
    await user.keyboard('{Escape}')

    expect(onStop).toHaveBeenCalledOnce()
    expect(onNavigateBack).not.toHaveBeenCalled()
  })

  it('flashes cancel feedback when Escape has no action', async () => {
    const user = userEvent.setup()

    render(
      <BuildInputBar
        {...baseProps}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    const composer = input.closest('.rounded-xl')
    expect(composer).not.toBeNull()

    await user.click(input)
    await user.keyboard('{Escape}')

    expect(composer).toHaveClass('border-error/50')
  })

  it('keeps ctrl+c mapped to stop while running with an empty input', async () => {
    const user = userEvent.setup()
    const onNavigateBack = vi.fn()
    const onStop = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        emptyEscapeAction="navigate_back"
        onNavigateBack={onNavigateBack}
        onStop={onStop}
      />
    )

    await user.click(screen.getByPlaceholderText('Enter directive...'))
    await user.keyboard('{Control>}c{/Control}')

    expect(onStop).toHaveBeenCalledOnce()
    expect(onNavigateBack).not.toHaveBeenCalled()
  })

  it('shows an input hint only while the textarea is focused and empty', async () => {
    const user = userEvent.setup()

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        onStop={vi.fn()}
        inputHintLabel="ctrl+c stop"
        showApprovalMode={false}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    expect(screen.queryByText('ctrl+c stop')).not.toBeInTheDocument()

    await user.click(input)
    expect(screen.getByText('ctrl+c stop')).toBeInTheDocument()

    await user.keyboard('x')
    expect(screen.queryByText('ctrl+c stop')).not.toBeInTheDocument()
  })

  it('closes the model selector when slash is pressed again', async () => {
    const user = userEvent.setup()

    render(
      <BuildInputBar
        {...baseProps}
        modelSelectors={[{
          commandName: 'model',
          models: [modelRoute('route-gpt-5', 'gpt-5', 'GPT-5')],
          selectedModelId: null,
        }]}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')

    await user.click(input)
    await user.keyboard('/model{Enter}')

    expect(screen.getByText('GPT-5', { selector: '.command-name' })).toBeInTheDocument()

    await user.keyboard('/')

    expect(screen.queryByText('GPT-5', { selector: '.command-name' })).not.toBeInTheDocument()
    expect(screen.queryByText('/new')).not.toBeInTheDocument()
    expect(input).toHaveValue('')
  })

  it('shows slash commands in the order supplied by the caller', async () => {
    const user = userEvent.setup()
    const { container } = render(
      <BuildInputBar
        {...baseProps}
      />
    )

    await user.click(screen.getByPlaceholderText('Enter directive...'))
    await user.keyboard('/')

    expect(Array.from(container.querySelectorAll('.command-name')).map((node) => node.textContent)).toEqual([
      '/new',
      '/model',
      '/resume',
    ])
  })

  it('closes the slash command list on Escape without stopping the run', async () => {
    const user = userEvent.setup()
    const onStop = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        onStop={onStop}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    const composer = input.closest('.rounded-xl')
    expect(composer).not.toBeNull()

    await user.click(input)
    await user.keyboard('/')
    expect(screen.getByText('/model', { selector: '.command-name' })).toBeInTheDocument()

    await user.keyboard('{Escape}')

    expect(screen.queryByText('/model', { selector: '.command-name' })).not.toBeInTheDocument()
    expect(input).toHaveValue('')
    expect(composer).not.toHaveClass('border-error/50')
    expect(onStop).not.toHaveBeenCalled()
  })

  it('closes the model selector on Escape without stopping the run', async () => {
    const user = userEvent.setup()
    const onStop = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        onStop={onStop}
        modelSelectors={[{
          commandName: 'model',
          models: [modelRoute('route-gpt-5', 'gpt-5', 'GPT-5')],
          selectedModelId: null,
        }]}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    const composer = input.closest('.rounded-xl')
    expect(composer).not.toBeNull()

    await user.click(input)
    await user.keyboard('/model{Enter}')
    expect(screen.getByText('GPT-5', { selector: '.command-name' })).toBeInTheDocument()

    await user.keyboard('{Escape}')

    expect(screen.queryByText('GPT-5', { selector: '.command-name' })).not.toBeInTheDocument()
    expect(composer).not.toHaveClass('border-error/50')
    expect(onStop).not.toHaveBeenCalled()
  })

  it('closes a command option selector on Escape without stopping the run', async () => {
    const user = userEvent.setup()
    const onStop = vi.fn()
    const onSelect = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        onStop={onStop}
        commands={[
          { name: 'resume', description: 'Resume an agent' },
        ]}
        commandSelectors={[
          {
            commandName: 'resume',
            options: [
              {
                value: 'transcript-2',
                label: 'Agent 2',
                description: 'Pick up previous context',
              },
            ],
            onSelect,
          },
        ]}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    const composer = input.closest('.rounded-xl')
    expect(composer).not.toBeNull()

    await user.click(input)
    await user.keyboard('/resume{Enter}')
    expect(screen.getByText('Agent 2', { selector: '.command-name' })).toBeInTheDocument()

    await user.keyboard('{Escape}')

    expect(screen.queryByText('Agent 2', { selector: '.command-name' })).not.toBeInTheDocument()
    expect(composer).not.toHaveClass('border-error/50')
    expect(onSelect).not.toHaveBeenCalled()
    expect(onStop).not.toHaveBeenCalled()
  })

  it('opens the matching configured model selector for a custom command', async () => {
    const user = userEvent.setup()

    render(
      <BuildInputBar
        {...baseProps}
        commands={[
          { name: 'model', description: 'Select agent model' },
          { name: 'alt-model', description: 'Select alternate model' },
        ]}
        availableModels={[
          modelRoute('route-claude-3.7', 'claude-3.7', 'Claude 3.7'),
        ]}
        modelSelectors={[
          {
            commandName: 'model',
            models: [
              modelRoute('route-claude-3.7', 'claude-3.7', 'Claude 3.7'),
            ],
            selectedModelId: 'route-claude-3.7',
          },
          {
            commandName: 'alt-model',
            models: [
              modelRoute('route-default', 'inherit-default-model', 'Inherit default model'),
              modelRoute('route-gpt-5', 'gpt-5', 'GPT-5'),
            ],
            selectedModelId: null,
          },
        ]}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')

    await user.click(input)
    await user.keyboard('/alt-model{Enter}')

    expect(screen.getByText('Inherit default model', { selector: '.command-name' })).toBeInTheDocument()
    expect(screen.getByText('GPT-5', { selector: '.command-name' })).toBeInTheDocument()
    expect(screen.queryByText('Claude 3.7', { selector: '.command-name' })).not.toBeInTheDocument()
  })

  it('narrows the route picker when a model name matches multiple routes', async () => {
    const user = userEvent.setup()
    const onSelect = vi.fn()
    const athenaRoute = modelRoute('route-gpt-5-athena', 'gpt-5', 'GPT-5', {
      display_label: 'GPT-5 — Athena',
    })
    const teamRoute = modelRoute('route-gpt-5-team', 'gpt-5', 'GPT-5', {
      connection: { id: 'connection-team', name: 'Team OpenAI', scope: 'team' },
      display_label: 'GPT-5 — Team OpenAI',
    })

    render(
      <BuildInputBar
        {...baseProps}
        modelSelectors={[
          {
            commandName: 'model',
            models: [athenaRoute, teamRoute],
            selectedModelId: null,
            onSelect,
          },
        ]}
      />,
    )

    await user.type(screen.getByPlaceholderText('Enter directive...'), '/model gpt-5{enter}')

    expect(screen.getByText('Athena managed', { selector: '.command-name' })).toBeInTheDocument()
    expect(screen.getByText('Team OpenAI', { selector: '.command-name' })).toBeInTheDocument()
    expect(onSelect).not.toHaveBeenCalled()
    expect(baseProps.onExecuteCommand).not.toHaveBeenCalled()
  })

  it('commits only a complete Model, Connection and Thinking selection', async () => {
    const user = userEvent.setup()
    const onSelect = vi.fn()
    const first = modelRoute('r1', 'qwen', 'Qwen', {
      thinking_options: [{ effort: 'low' }, { effort: 'high' }],
    })
    const second = modelRoute('r2', 'qwen', 'Qwen', {
      connection: {id: 'c2', name: 'Second', scope: 'team'},
      thinking_options: [{budget_tokens: 4096}],
    })
    render(<BuildInputBar {...baseProps} modelSelectors={[{
      commandName: 'model', models: [first, second], selectedModelId: null, onSelect,
    }]} />)
    const input = screen.getByPlaceholderText('Enter directive...')
    await user.type(input, '/model{enter}')
    await user.click(screen.getByText('Qwen', {selector: '.command-name'}))
    expect(screen.queryByText('Qwen', { selector: '.command-description' })).not.toBeInTheDocument()
    await user.click(screen.getByText('Athena managed', {selector: '.command-name'}))
    expect(screen.getByText('high').parentElement).toHaveTextContent(/^high$/)
    expect(onSelect).not.toHaveBeenCalled()
    await user.keyboard('{Escape}')
    expect(onSelect).not.toHaveBeenCalled()
    await user.type(input, '/model r1{enter}')
    await user.click(screen.getByText('high', {selector: '.command-name'}))
    expect(onSelect).toHaveBeenCalledWith(first, {effort: 'high'})
    await user.type(input, '/model r2{enter}')
    expect(onSelect).toHaveBeenCalledWith(second, {budget_tokens: 4096})
  })

  it('shows a model with no connection and prevents selection', async () => {
    const user = userEvent.setup()
    const onSelect = vi.fn()
    render(<BuildInputBar {...baseProps} modelSelectors={[{
      commandName: 'model', models: [], selectedModelId: null, onSelect,
      unroutedModels: [{ id: 'q', label: 'Qwen', name: 'qwen', description: null }],
    }]} />)
    await user.type(screen.getByPlaceholderText('Enter directive...'), '/model{enter}')
    await user.click(screen.getByText('Qwen', { selector: '.command-name' }))
    expect(screen.getByText('No configured connection')).toBeInTheDocument()
    expect(onSelect).not.toHaveBeenCalled()
  })

  it('fills commands that require args into the input instead of executing them immediately', async () => {
    const user = userEvent.setup()
    const onExecuteCommand = vi.fn()

    render(
      <BuildInputBar
        {...baseProps}
        onExecuteCommand={onExecuteCommand}
        commands={[
          {
            name: 'rename',
            description: 'Rename this session agent',
            requiresArgs: true,
          },
        ]}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')

    await user.click(input)
    await user.keyboard('/ren{Enter}')

    expect(onExecuteCommand).not.toHaveBeenCalled()
    expect(input).toHaveValue('rename ')

    await user.keyboard('Experiment kitchen{Enter}')

    expect(onExecuteCommand).toHaveBeenCalledWith(
      expect.objectContaining({ name: 'rename', requiresArgs: true }),
      'Experiment kitchen',
    )
  })

  it('passes attachments to submit and clears only the directive after success', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn().mockResolvedValue(undefined)

    renderWithAttachments(
      <BuildInputBar
        {...baseProps}
        onSubmit={onSubmit}
      />,
      {
        type: 'artifact',
        artifactId: 'artifact-1',
        artifactName: 'metrics.json',
        contentHash: 'abcdef1234567890', // pragma: allowlist secret
        sizeBytes: 1024,
        nodeId: 'eval',
        runId: 'run-1',
      },
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    await user.click(input)
    await user.type(input, 'Inspect this artifact{Enter}')

    await waitFor(() => {
      expect(onSubmit).toHaveBeenCalledWith(
        'Inspect this artifact',
        'edits',
        [
          expect.objectContaining({
            type: 'artifact',
            artifactName: 'metrics.json',
          }),
        ],
      )
    })
    expect(screen.getByText('metrics.json')).toBeInTheDocument()
    expect(input).toHaveValue('')
  })

  it('keeps attachments and directive when submit fails', async () => {
    const user = userEvent.setup()
    const onSubmit = vi.fn().mockRejectedValue(new Error('send failed'))

    renderWithAttachments(
      <BuildInputBar
        {...baseProps}
        onSubmit={onSubmit}
      />,
      {
        type: 'artifact',
        artifactId: 'artifact-1',
        artifactName: 'metrics.json',
        contentHash: 'abcdef1234567890', // pragma: allowlist secret
        sizeBytes: 1024,
        nodeId: 'eval',
        runId: 'run-1',
      },
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    await user.click(input)
    await user.type(input, 'Inspect this artifact{Enter}')

    await waitFor(() => {
      expect(onSubmit).toHaveBeenCalled()
    })
    expect(screen.getByText('metrics.json')).toBeInTheDocument()
    expect(input).toHaveValue('Inspect this artifact')
  })

  it('submits and clears the draft while running so the backend can queue it', async () => {
    const user = userEvent.setup()
    const deferred = deferredPromise<void>()
    const onSubmit = vi.fn().mockReturnValue(deferred.promise)

    render(
      <BuildInputBar
        {...baseProps}
        isRunning
        onSubmit={onSubmit}
      />
    )

    const input = screen.getByPlaceholderText('Enter directive...')
    expect(input).not.toBeDisabled()
    await user.click(input)
    await user.type(input, 'Investigate the failure{enter}')

    await waitFor(() => {
      expect(onSubmit).toHaveBeenCalledWith('Investigate the failure', 'edits', [])
    })
    expect(input).toHaveValue('')

    deferred.resolve()
    await waitFor(() => {
      expect(input).toHaveValue('')
    })
  })

  it('preserves a newer draft when an earlier send fails', async () => {
    const user = userEvent.setup()
    const deferred = deferredPromise<void>()
    const onSubmit = vi.fn().mockReturnValue(deferred.promise)
    render(<BuildInputBar {...baseProps} onSubmit={onSubmit} />)

    const input = screen.getByPlaceholderText('Enter directive...')
    await user.type(input, 'First message{Enter}')
    expect(onSubmit).toHaveBeenCalledWith('First message', 'edits', [])
    expect(input).toHaveValue('')
    await user.type(input, 'New draft')

    await act(async () => deferred.reject(new Error('send failed')))
    expect(input).toHaveValue('New draft')
    expect(input).toHaveFocus()
  })

  it('does not restore an earlier failed message after a newer submission', async () => {
    const user = userEvent.setup()
    const first = deferredPromise<void>()
    const second = deferredPromise<void>()
    const onSubmit = vi.fn()
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(second.promise)
    render(<BuildInputBar {...baseProps} onSubmit={onSubmit} />)

    const input = screen.getByPlaceholderText('Enter directive...')
    await user.type(input, 'First message{Enter}')
    await user.type(input, 'Second message{Enter}')
    expect(onSubmit).toHaveBeenNthCalledWith(2, 'Second message', 'edits', [])
    expect(input).toHaveValue('')

    await act(async () => first.reject(new Error('first send failed')))
    expect(input).toHaveValue('')
    await act(async () => second.reject(new Error('second send failed')))
    expect(input).toHaveValue('Second message')
  })
})
