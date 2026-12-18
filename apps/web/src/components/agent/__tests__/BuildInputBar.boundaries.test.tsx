import { act, useEffect, type ReactElement } from 'react'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { AgentAttachmentProvider, useAgentAttachments } from '@/context/AgentAttachmentContext'
import type { LabModelRoute } from '@/types'
import type { Attachment } from '@/types/attachments'
import BuildInputBar from '../BuildInputBar'

const baseProps = {
  isRunning: false,
  disabled: false,
  selectedModel: null,
  approvalMode: 'edits' as const,
  onApprovalModeChange: vi.fn(),
  commands: [
    { name: 'new', description: 'New agent' },
    { name: 'model', description: 'Select model' },
    { name: 'rename', description: 'Rename agent', requiresArgs: true },
  ],
  modelSelectors: [],
  onSubmit: vi.fn(),
  onExecuteCommand: vi.fn(),
}

function modelRoute(id: string, name: string, selectable = true): LabModelRoute {
  return {
    id,
    model: { id: name, name, label: name, description: null },
    connection: { id: `connection-${id}`, name: 'Connection', scope: 'team' },
    display_label: `${name} via Connection`,
    selectable,
    unavailable_reason: selectable
      ? null
      : { short_label: 'Unavailable', detail: 'Route is offline' },
  }
}

function AttachmentSeed({ attachment }: { attachment: Attachment }) {
  const { addAttachment } = useAgentAttachments()
  useEffect(() => addAttachment(attachment), [addAttachment, attachment])
  return null
}

function renderWithAttachments(ui: ReactElement, attachment?: Attachment) {
  return render(
    <AgentAttachmentProvider sessionId="session-1" transcriptId="transcript-1">
      {attachment ? <AttachmentSeed attachment={attachment} /> : null}
      {ui}
    </AgentAttachmentProvider>,
  )
}

describe('BuildInputBar boundary behavior', () => {
  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('clears transient blocked-action feedback after its display interval', () => {
    vi.useFakeTimers()
    render(<BuildInputBar {...baseProps} />)
    const input = screen.getByPlaceholderText('Enter directive...')
    const composer = input.closest('.rounded-xl')

    fireEvent.keyDown(input, { key: 'Escape' })
    expect(composer).toHaveClass('border-error/50')

    act(() => vi.advanceTimersByTime(200))
    expect(composer).not.toHaveClass('border-error/50')
  })

  it('stops globally only when ctrl+c is not selecting or editing text', () => {
    const onStop = vi.fn()
    const selection = vi.spyOn(window, 'getSelection')
    selection.mockReturnValue({ toString: () => '' } as Selection)
    render(
      <BuildInputBar {...baseProps} isRunning onStop={onStop} />,
    )
    const input = screen.getByPlaceholderText('Enter directive...')

    fireEvent.change(input, { target: { value: 'working' } })
    fireEvent.keyDown(input, { key: 'c', ctrlKey: true })
    expect(onStop).not.toHaveBeenCalled()

    fireEvent.change(input, { target: { value: '' } })
    selection.mockReturnValue({ toString: () => 'selected output' } as Selection)
    fireEvent.keyDown(document.body, { key: 'c', ctrlKey: true })
    expect(onStop).not.toHaveBeenCalled()

    selection.mockReturnValue({ toString: () => '' } as Selection)
    fireEvent.keyDown(document.body, { key: 'c', ctrlKey: true })
    expect(onStop).toHaveBeenCalledOnce()
  })

  it('navigates and selects generic command options from the keyboard', async () => {
    const onSelect = vi.fn().mockResolvedValue(undefined)
    const options = [
      { value: 'one', label: 'Agent 1', description: 'First agent' },
      { value: 'two', label: 'Agent 2', description: 'Second agent' },
    ]
    render(
      <BuildInputBar
        {...baseProps}
        commands={[{ name: 'resume', description: 'Resume agent' }]}
        commandSelectors={[{ commandName: 'resume', options, onSelect }]}
      />,
    )
    const secondInput = screen.getByPlaceholderText('Enter directive...')
    fireEvent.change(secondInput, { target: { value: '/resume' } })
    fireEvent.keyDown(secondInput, { key: 'Enter' })
    fireEvent.keyDown(secondInput, { key: 'ArrowDown' })
    fireEvent.keyDown(secondInput, { key: 'ArrowUp' })
    fireEvent.keyDown(secondInput, { key: 'ArrowDown' })
    fireEvent.keyDown(secondInput, { key: 'Enter' })
    expect(onSelect).toHaveBeenCalledWith(options[1])
    await waitFor(() => expect(screen.queryByText('Agent 1')).not.toBeInTheDocument())
  })

  it('skips unavailable models during keyboard selection and ignores an all-unavailable picker', () => {
    const unavailable = modelRoute('offline', 'Offline', false)
    const available = modelRoute('online', 'Online')
    const onSelect = vi.fn()
    const { unmount } = render(
      <BuildInputBar
        {...baseProps}
        modelSelectors={[{
          commandName: 'model', models: [unavailable, available], selectedModelId: null, onSelect,
        }]}
      />,
    )
    const input = screen.getByPlaceholderText('Enter directive...')
    fireEvent.change(input, { target: { value: '/model' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    fireEvent.keyDown(input, { key: 'ArrowDown' })
    fireEvent.keyDown(input, { key: 'ArrowUp' })
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(onSelect).toHaveBeenCalledWith(available)
    unmount()

    const onUnavailableSelect = vi.fn()
    render(
      <BuildInputBar
        {...baseProps}
        modelSelectors={[{
          commandName: 'model', models: [unavailable], selectedModelId: null, onSelect: onUnavailableSelect,
        }]}
      />,
    )
    const unavailableInput = screen.getByPlaceholderText('Enter directive...')
    fireEvent.change(unavailableInput, { target: { value: '/model' } })
    fireEvent.keyDown(unavailableInput, { key: 'Enter' })
    fireEvent.keyDown(unavailableInput, { key: 'Enter' })
    expect(onUnavailableSelect).not.toHaveBeenCalled()
  })

  it('supports command list navigation, completion, execution, and cancellation', () => {
    const onExecuteCommand = vi.fn()
    render(
      <BuildInputBar
        {...baseProps}
        onExecuteCommand={onExecuteCommand}
        commands={[
          { name: 'help', description: 'Show help' },
          { name: 'rename', description: 'Rename agent', requiresArgs: true },
        ]}
      />,
    )
    const input = screen.getByPlaceholderText('Enter directive...')

    fireEvent.change(input, { target: { value: '/' } })
    fireEvent.keyDown(input, { key: 'ArrowDown' })
    fireEvent.keyDown(input, { key: 'ArrowUp' })
    fireEvent.keyDown(input, { key: 'ArrowDown' })
    fireEvent.keyDown(input, { key: 'Tab' })
    expect(input).toHaveValue('rename ')

    fireEvent.change(input, { target: { value: '' } })
    fireEvent.keyDown(input, { key: 'Backspace' })
    expect(input).toHaveValue('')

    fireEvent.change(input, { target: { value: '/help' } })
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(onExecuteCommand).toHaveBeenCalledWith(
      expect.objectContaining({ name: 'help' }),
      '',
    )
  })

  it('handles attachment escape, large paste attachment, focus-up, and disabled submit boundaries', async () => {
    const seededAttachment: Attachment = {
      type: 'artifact',
      artifactId: 'artifact-1',
      artifactName: 'metrics.json',
      contentHash: 'abcdef1234567890', // pragma: allowlist secret
      sizeBytes: 1024,
      nodeId: 'eval',
      runId: 'run-1',
    }
    const onFocusUp = vi.fn()
    const onSubmit = vi.fn()
    renderWithAttachments(
      <BuildInputBar
        {...baseProps}
        onSubmit={onSubmit}
        onFocusUp={onFocusUp}
      />,
      seededAttachment,
    )
    const input = screen.getByPlaceholderText('Enter directive...') as HTMLTextAreaElement
    fireEvent.change(input, { target: { value: 'first line\nsecond line' } })
    expect(await screen.findByText('metrics.json')).toBeInTheDocument()
    fireEvent.keyDown(input, { key: 'Escape' })
    await waitFor(() => expect(screen.queryByText('metrics.json')).not.toBeInTheDocument())

    input.setSelectionRange(0, 0)
    fireEvent.keyDown(input, { key: 'ArrowUp' })
    expect(onFocusUp).toHaveBeenCalledOnce()

    const pasted = 'line\n'.repeat(120)
    fireEvent.paste(input, { clipboardData: { getData: () => pasted } })
    expect(await screen.findByLabelText('pasted attachment')).toBeInTheDocument()
    expect(screen.getByText('600 chars')).toBeInTheDocument()

    fireEvent.keyDown(input, { key: 'Enter' })
    expect(onSubmit).toHaveBeenCalledOnce()
  })

  it('blocks submit while disabled and projects model fallback labels', () => {
    const onSubmit = vi.fn()
    const { rerender } = render(
      <BuildInputBar
        {...baseProps}
        disabledHint={{ title: 'Daemon disconnected', detail: 'Reconnect first' }}
        onSubmit={onSubmit}
        availableModels={[]}
        selectedModel="missing-route"
      />,
    )
    const input = screen.getByPlaceholderText('Enter directive...')
    fireEvent.change(input, { target: { value: 'do work' } })
    rerender(
      <BuildInputBar
        {...baseProps}
        disabled
        disabledHint={{ title: 'Daemon disconnected', detail: 'Reconnect first' }}
        onSubmit={onSubmit}
        availableModels={[]}
        selectedModel="missing-route"
      />,
    )
    expect(input).toBeDisabled()
    expect(input).toHaveValue('do work')
    fireEvent.keyDown(input, { key: 'Enter' })
    expect(onSubmit).not.toHaveBeenCalled()
    expect(screen.getByText('Selected model')).toBeInTheDocument()

    rerender(
      <BuildInputBar
        {...baseProps}
        availableModels={[modelRoute('fallback', 'Fallback')]}
      />,
    )
    expect(screen.getByText('Fallback via Connection')).toBeInTheDocument()
  })
})
