import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import ReactMarkdown from 'react-markdown'

import BuildOutputStream from '../BuildOutputStream'
import type { AgentOutput } from '../types'

vi.mock('react-markdown', { spy: true })

const baseOutputs: AgentOutput[] = [
  {
    type: 'text',
    content: 'User message',
    metadata: { role: 'user' },
  },
  {
    type: 'text',
    content: 'Agent response',
    metadata: { role: 'assistant' },
  },
]

function completedTools(toolNames: string[], offset = 0): AgentOutput[] {
  return toolNames.map((toolName, index) => {
    const ordinal = offset + index + 1
    const callId = `tool-${ordinal}`
    return [
      {
        type: 'tool_call' as const,
        content: `Using tool: ${toolName}`,
        metadata: {
          role: 'assistant' as const,
          tool_name: toolName,
          turn_call_id: callId,
          input: { ordinal },
        },
      },
      {
        type: 'tool_result' as const,
        content: `result ${ordinal}`,
        metadata: { turn_call_id: callId, is_error: false },
      },
    ]
  }).flat()
}

const originalScrollHeight = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'scrollHeight')
const originalClientHeight = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'clientHeight')

describe('BuildOutputStream', () => {
  it('stops interrupted polls across later turns while preserving completed results', () => {
    const poll: AgentOutput = {
      type: 'tool_call', content: 'Using tool: write_stdin',
      metadata: { tool_name: 'write_stdin', turn_call_id: 'poll', state: 'running', input: { action: 'poll', process_session_id: 'pip' } },
    }
    const stopped: AgentOutput = {
      type: 'agent_interaction', content: 'Agent stopped.',
      interaction: { kind: 'interrupt' },
    }
    const { rerender } = render(<BuildOutputStream outputs={[poll]} isRunning />)
    expect(screen.getByLabelText('Tool running')).toBeInTheDocument()
    const abandoned: AgentOutput = { ...poll, metadata: { ...poll.metadata, state: 'abandoned' } }
    rerender(<BuildOutputStream outputs={[...completedTools(['exec_command']), abandoned, stopped]} />)
    expect(screen.getByText('Stopped')).toBeInTheDocument()
    expect(screen.queryByLabelText('Tool running')).not.toBeInTheDocument()

    const nextPoll: AgentOutput = { ...poll, metadata: { ...poll.metadata, turn_call_id: 'new-poll' } }
    const resumed = [...completedTools(['exec_command']), abandoned, stopped, nextPoll]
    rerender(<BuildOutputStream outputs={resumed} isRunning />)
    expect(screen.getByText('Stopped')).toBeInTheDocument()
    expect(screen.getAllByLabelText('Tool running')).toHaveLength(1)

    // A fresh mount from durable history has the same status as live delivery.
    rerender(<BuildOutputStream key="reload" outputs={resumed} isRunning />)
    expect(screen.getByText('Stopped')).toBeInTheDocument()
    expect(screen.getAllByLabelText('Tool running')).toHaveLength(1)
  })

  beforeEach(() => {
    vi.mocked(ReactMarkdown).mockClear()
    Object.defineProperty(HTMLElement.prototype, 'scrollHeight', {
      configurable: true,
      get() {
        return this.hasAttribute('data-output-scroll') ? 1000 : 0
      },
    })

    Object.defineProperty(HTMLElement.prototype, 'clientHeight', {
      configurable: true,
      get() {
        return this.hasAttribute('data-output-scroll') ? 200 : 0
      },
    })
  })

  afterEach(() => {
    if (originalScrollHeight) {
      Object.defineProperty(HTMLElement.prototype, 'scrollHeight', originalScrollHeight)
    } else {
      delete (HTMLElement.prototype as { scrollHeight?: number }).scrollHeight
    }

    if (originalClientHeight) {
      Object.defineProperty(HTMLElement.prototype, 'clientHeight', originalClientHeight)
    } else {
      delete (HTMLElement.prototype as { clientHeight?: number }).clientHeight
    }
  })

  it('pins an existing transcript to the latest message on first render', () => {
    const { container } = render(<BuildOutputStream outputs={baseOutputs} />)

    const outputEl = container.querySelector<HTMLElement>('[data-output-scroll]')
    expect(outputEl).not.toBeNull()
    expect(outputEl?.scrollTop).toBe(1000)
  })

  it('only reparses changed Markdown while a response streams', () => {
    const history: AgentOutput = {
      type: 'text',
      content: 'Earlier **response**',
      metadata: { role: 'assistant', entry_id: 'history' },
    }
    const live: AgentOutput = {
      type: 'text',
      content: 'Current response',
      metadata: { role: 'assistant', streaming: true, stream_id: 'live' },
    }
    const { rerender } = render(<BuildOutputStream outputs={[history, live]} isRunning />)
    vi.mocked(ReactMarkdown).mockClear()

    const updatedOutputs = [
      { ...history, metadata: { ...history.metadata } },
      { ...live, content: 'Current response continues' },
    ]
    rerender(<BuildOutputStream outputs={updatedOutputs} isRunning />)

    expect(vi.mocked(ReactMarkdown).mock.calls.map(([props]) => props.children))
      .toEqual(['Current response continues'])
    expect(screen.getByText('response', { selector: 'strong' })).toBeInTheDocument()
    expect(screen.getByText('Current response continues')).toBeInTheDocument()

    vi.mocked(ReactMarkdown).mockClear()
    rerender(<BuildOutputStream outputs={updatedOutputs} />)
    expect(ReactMarkdown).not.toHaveBeenCalled()
  })

  it('preserves expansion controls across stream updates and expands the latest message', () => {
    const history: AgentOutput = {
      type: 'text',
      content: Array.from({ length: 14 }, (_, index) => `- Line ${index + 1}`).join('\n'),
      metadata: { role: 'assistant', entry_id: 'history' },
    }
    const live: AgentOutput = {
      type: 'text',
      content: 'Current response',
      metadata: { role: 'assistant', stream_id: 'live' },
    }
    const { rerender } = render(<BuildOutputStream outputs={[history, live]} />)
    expect(screen.queryByText('Line 14')).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: 'Show more' }))
    expect(screen.getByText('Line 14')).toBeInTheDocument()

    rerender(<BuildOutputStream outputs={[history, { ...live, content: 'Updated response' }]} />)
    expect(screen.getByText('Line 14')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Show less' }))
    expect(screen.queryByText('Line 14')).not.toBeInTheDocument()

    rerender(<BuildOutputStream outputs={[history]} />)
    expect(screen.getByText('Line 14')).toBeInTheDocument()
  })

  it('keys durable entries by entry identity when historical stream ids collide', () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    try {
      render(
        <BuildOutputStream
          outputs={[
            {
              type: 'text',
              content: 'First committed response',
              metadata: {
                role: 'assistant',
                entry_id: 'entry-1',
                stream_id: 'legacy-shared-stream',
              },
            },
            {
              type: 'text',
              content: 'Second committed response',
              metadata: {
                role: 'assistant',
                entry_id: 'entry-2',
                stream_id: 'legacy-shared-stream',
              },
            },
          ]}
        />,
      )

      expect(screen.getByText('First committed response')).toBeInTheDocument()
      expect(screen.getByText('Second committed response')).toBeInTheDocument()
      expect(consoleError.mock.calls.flat().join(' ')).not.toContain('same key')
    } finally {
      consoleError.mockRestore()
    }
  })

  it('renders inline and display LaTeX with KaTeX', () => {
    const { container } = render(
      <BuildOutputStream
        outputs={[{
          type: 'text',
          content: 'Inline $x^2$ and display:\n\n$$\n\\text{2 islands} \\times 4 = \\mathbf{8}\n$$',
          metadata: { role: 'assistant' },
        }]}
      />,
    )

    expect(container.querySelectorAll('.katex')).toHaveLength(2)
    expect(container.querySelector('.katex-display')).not.toBeNull()
    expect(container).not.toHaveTextContent('$$')
  })

  it('renders compact double-dollar LaTeX emitted by models', () => {
    const { container } = render(
      <BuildOutputStream
        outputs={[{
          type: 'text',
          content: '$$\\text{1 generation} \\times \\text{2 islands}\n\\times \\text{4 candidates} = \\mathbf{8}$$',
          metadata: { role: 'assistant' },
        }]}
      />,
    )

    expect(container.querySelector('.katex-display')).not.toBeNull()
    expect(container).not.toHaveTextContent('$$')
  })

  it('preserves valid Markdown tables containing hyphenated prose and colons', () => {
    render(
      <BuildOutputStream
        outputs={[{
          type: 'text',
          content: [
            '| Run | Run Name | Config Override |',
            '| --- | --- | --- |',
            '| **1** | `FWI Sweep - smoke/baseline` | `prepare_fwi_experiment: { survey_design: "baseline" }` |',
            '| **2** | `FWI Sweep - smoke/centered` | `prepare_fwi_experiment: { survey_design: "centered" }` |',
          ].join('\n'),
          metadata: { role: 'assistant' },
        }]}
      />,
    )

    const table = screen.getByRole('table')
    expect(table.querySelectorAll('tbody tr')).toHaveLength(2)
    expect(table).toHaveTextContent('FWI Sweep - smoke/baseline')
    expect(table).toHaveTextContent('prepare_fwi_experiment: { survey_design: "centered" }')
  })

  it('keeps bold-label content attached to Markdown list markers', () => {
    const { container } = render(
      <BuildOutputStream
        outputs={[{
          type: 'text',
          content: [
            '* **Objective:** Beat the incumbent.',
            '* **Strict Code Scope:** Edit only strategy values.',
            '',
            '1. **Isolated Execution:** Create a fresh branch.',
            '2. **Parallel Evaluation:** Evaluate each candidate.',
            '3. **Selection:** Keep the best candidate.',
          ].join('\n'),
          metadata: { role: 'assistant' },
        }]}
      />,
    )

    const bulletItems = Array.from(container.querySelectorAll('ul > li'))
    expect(bulletItems).toHaveLength(2)
    expect(bulletItems.map((item) => item.textContent)).toEqual([
      'Objective: Beat the incumbent.',
      'Strict Code Scope: Edit only strategy values.',
    ])

    const numberedItems = Array.from(container.querySelectorAll('ol > li'))
    expect(numberedItems).toHaveLength(3)
    expect(numberedItems.map((item) => item.textContent)).toEqual([
      'Isolated Execution: Create a fresh branch.',
      'Parallel Evaluation: Evaluate each candidate.',
      'Selection: Keep the best candidate.',
    ])
  })

  it('keeps auto-follow enabled when the viewer is already near the bottom', async () => {
    const { container, rerender } = render(<BuildOutputStream outputs={baseOutputs} />)

    const outputEl = container.querySelector<HTMLElement>('[data-output-scroll]')
    expect(outputEl).not.toBeNull()
    if (!outputEl) return

    outputEl.scrollTop = 710
    fireEvent.scroll(outputEl)

    rerender(
      <BuildOutputStream
        outputs={[
          ...baseOutputs,
          { type: 'text', content: 'Next streamed chunk', metadata: { role: 'assistant' } },
        ]}
      />,
    )

    await waitFor(() => {
      expect(outputEl.scrollTop).toBe(1000)
    })
  })

  it('preserves the viewer position when they have scrolled away from the bottom', async () => {
    const { container, rerender } = render(<BuildOutputStream outputs={baseOutputs} />)

    const outputEl = container.querySelector<HTMLElement>('[data-output-scroll]')
    expect(outputEl).not.toBeNull()
    if (!outputEl) return

    outputEl.scrollTop = 300
    fireEvent.scroll(outputEl)

    rerender(
      <BuildOutputStream
        outputs={[
          ...baseOutputs,
          { type: 'text', content: 'Later streamed chunk', metadata: { role: 'assistant' } },
        ]}
      />,
    )

    await waitFor(() => {
      expect(outputEl.scrollTop).toBe(300)
    })
  })

  it('loads older messages when the viewer scrolls near the top', () => {
    const onLoadOlderOutputs = vi.fn()
    const { container } = render(
      <BuildOutputStream
        outputs={baseOutputs}
        hasOlderOutputs
        onLoadOlderOutputs={onLoadOlderOutputs}
      />,
    )

    const outputEl = container.querySelector<HTMLElement>('[data-output-scroll]')
    expect(outputEl).not.toBeNull()
    if (!outputEl) return

    outputEl.scrollTop = 40
    fireEvent.scroll(outputEl)

    expect(onLoadOlderOutputs).toHaveBeenCalledTimes(1)
  })

  it('loads older messages without scrolling when collapsed tools fit the viewport', async () => {
    Object.defineProperty(HTMLElement.prototype, 'scrollHeight', {
      configurable: true,
      get() { return this.clientHeight },
    })
    let finishLoad!: () => void
    const onLoadOlderOutputs = vi.fn(() => new Promise<void>((resolve) => { finishLoad = resolve }))
    const outputs = completedTools(Array.from({ length: 50 }, () => 'exec_command'))
    const { container, rerender } = render(
      <BuildOutputStream outputs={outputs} hasOlderOutputs onLoadOlderOutputs={onLoadOlderOutputs} />,
    )
    const outputEl = container.querySelector<HTMLElement>('[data-output-scroll]')!
    expect(outputEl.scrollHeight).toBe(outputEl.clientHeight)
    expect(screen.getByRole('button', { name: '50 tool calls' })).toBeInTheDocument()
    const loadButton = screen.getByRole('button', { name: 'Load older messages' })
    fireEvent.click(loadButton)
    fireEvent.click(loadButton)
    fireEvent.scroll(outputEl)
    expect(onLoadOlderOutputs).toHaveBeenCalledTimes(1)

    rerender(<BuildOutputStream outputs={outputs} hasOlderOutputs isLoadingOlderOutputs onLoadOlderOutputs={onLoadOlderOutputs} />)
    expect(screen.queryByRole('button', { name: 'Load older messages' })).not.toBeInTheDocument()
    expect(screen.getByLabelText('Loading older messages')).toBeInTheDocument()
    finishLoad()
    await waitFor(() => expect(onLoadOlderOutputs).toHaveResolved())
    rerender(<BuildOutputStream outputs={outputs} onLoadOlderOutputs={onLoadOlderOutputs} />)
    expect(screen.queryByRole('button', { name: 'Load older messages' })).not.toBeInTheDocument()
  })

  it('allows retrying an older-history load after failure', async () => {
    const onLoadOlderOutputs = vi.fn().mockRejectedValueOnce(new Error('offline')).mockResolvedValue(undefined)
    render(<BuildOutputStream outputs={baseOutputs} hasOlderOutputs onLoadOlderOutputs={onLoadOlderOutputs} />)
    fireEvent.click(screen.getByRole('button', { name: 'Load older messages' }))
    await expect(onLoadOlderOutputs.mock.results[0].value).rejects.toThrow('offline')
    fireEvent.click(screen.getByRole('button', { name: 'Load older messages' }))
    expect(onLoadOlderOutputs).toHaveBeenCalledTimes(2)
  })

  it('keeps the current viewport stable when older messages prepend', async () => {
    let outputScrollHeight = 1000
    Object.defineProperty(HTMLElement.prototype, 'scrollHeight', {
      configurable: true,
      get() {
        return this.hasAttribute('data-output-scroll') ? outputScrollHeight : 0
      },
    })

    const onLoadOlderOutputs = vi.fn().mockResolvedValue(undefined)
    const { container, rerender } = render(
      <BuildOutputStream
        outputs={baseOutputs}
        hasOlderOutputs
        onLoadOlderOutputs={onLoadOlderOutputs}
      />,
    )

    const outputEl = container.querySelector<HTMLElement>('[data-output-scroll]')
    expect(outputEl).not.toBeNull()
    if (!outputEl) return

    outputEl.scrollTop = 40
    fireEvent.scroll(outputEl)

    outputScrollHeight = 1300
    rerender(
      <BuildOutputStream
        outputs={[
          { type: 'text', content: 'Older user message', metadata: { role: 'user' } },
          ...baseOutputs,
        ]}
        hasOlderOutputs
        onLoadOlderOutputs={onLoadOlderOutputs}
      />,
    )

    await waitFor(() => {
      expect(outputEl.scrollTop).toBe(340)
    })
  })

  it('shows activity inside the transcript only when no assistant text is streaming', () => {
    const { rerender } = render(<BuildOutputStream outputs={baseOutputs} isRunning />)

    expect(screen.getByRole('status', { name: 'Agent activity' })).toBeInTheDocument()

    rerender(
      <BuildOutputStream
        outputs={[
          ...baseOutputs,
          {
            type: 'text',
            content: 'Live response',
            metadata: { role: 'assistant', streaming: true, stream_id: 'stream-1' },
          },
        ]}
        isRunning
      />,
    )

    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
  })

  it('identifies the sending Agent and Session on explicit messages', () => {
    render(
      <BuildOutputStream
        outputs={[{
          type: 'text',
          content: 'Review the optimizer',
          metadata: {
            role: 'user',
            sender: { agent_id: '12345678-agent', session_id: 'abcdef12-session' },
          },
        }]}
      />,
    )

    expect(screen.getByText('Agent 12345678 · Session abcdef12')).toHaveAttribute(
      'title', 'Agent 12345678-agent · Session abcdef12-session',
    )
  })

  it('renders queued delivery state on the stable user bubble', () => {
    render(
      <BuildOutputStream
        outputs={[{
          type: 'text',
          content: 'Queued user message',
          metadata: {
            role: 'user',
            receipt_id: 'receipt-1',
            delivery_state: 'queued',
          },
        }]}
      />,
    )

    expect(screen.getByText('Queued user message')).toBeInTheDocument()
    expect(screen.getByText('Queued')).toBeInTheDocument()
  })

  it('shows unresolved tool calls instead of the generic activity indicator', () => {
    render(
      <BuildOutputStream
        outputs={[
          ...baseOutputs,
          {
            type: 'tool_call',
            content: 'Using tool: athena_run_get',
            metadata: { tool_name: 'athena_run_get', role: 'assistant', tool_use_id: 'call-1', input: { action: 'list' } },
          },
        ]}
        isRunning
      />,
    )

    expect(screen.getByText('Run Get')).toBeInTheDocument()
    expect(screen.getByText('Running')).toBeInTheDocument()
    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
  })

  it('pairs tool results by stable turn call identity and formats exact integers', () => {
    render(
      <BuildOutputStream
        outputs={[
          {
            type: 'tool_call',
            content: 'Display wording is independent of identity',
            metadata: { tool_name: 'evaluate',
              role: 'assistant',
              turn_call_id: 'stable-call',
              tool_use_id: 'provider-call-a',
              input: { integer: 9007199254740993n },
            },
          },
          {
            type: 'tool_result',
            content: 'complete',
            metadata: {
              turn_call_id: 'stable-call',
              tool_use_id: 'provider-call-b',
              is_error: false,
            },
          },
        ]}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: /Evaluate/i }))
    expect(screen.getByText(/9007199254740993/)).toBeInTheDocument()
    expect(screen.getByText('complete')).toBeInTheDocument()
    expect(screen.queryByText('Running...')).not.toBeInTheDocument()
  })

  it('collapses a standalone result and merges it into its call when the older page loads', () => {
    const result: AgentOutput = {
      type: 'tool_result',
      content: 'result retained across the page boundary',
      metadata: { entry_id: 'result-entry', turn_call_id: 'older-call', is_error: false, state: 'completed' },
    }
    const { rerender } = render(<BuildOutputStream outputs={[result]} />)
    expect(screen.queryByText(result.content)).not.toBeInTheDocument()
    expect(screen.queryByText('Running')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Tool result', expanded: false }))
    expect(screen.getByText('result retained across the page boundary')).toBeInTheDocument()

    const call: AgentOutput = {
      type: 'tool_call',
      content: 'Using tool: exec_command',
      metadata: { entry_id: 'call-entry', turn_call_id: 'older-call', tool_name: 'exec_command', input: { cmd: 'pwd' } },
    }
    rerender(<BuildOutputStream outputs={[call, result]} />)
    expect(screen.queryByRole('button', { name: 'Tool result' })).not.toBeInTheDocument()
    expect(screen.queryByText(result.content)).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Exec Command' }))
    expect(screen.getAllByText(result.content)).toHaveLength(1)
    expect(screen.getByText(/pwd/)).toBeInTheDocument()
  })

  it('preserves error details in a standalone result card', () => {
    render(<BuildOutputStream outputs={[{
      type: 'tool_result', content: 'Command failed', metadata: { is_error: true },
    }]} />)
    expect(screen.queryByText('Command failed')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Tool error' }))
    expect(screen.getByText('Error')).toBeInTheDocument()
    expect(screen.getByText('Command failed')).toBeInTheDocument()
  })

  it('keeps an outcome-unknown result truthful across a later Stop boundary', () => {
    render(
      <BuildOutputStream
        outputs={[
          {
            type: 'tool_call',
            content: 'Using tool: apply_patch',
            metadata: { tool_name: 'apply_patch', turn_call_id: 'mutation-call', state: 'running' },
          },
          {
            type: 'tool_result',
            content: 'The external side-effect outcome is unknown.',
            metadata: {
              turn_call_id: 'mutation-call',
              is_error: true,
              state: 'outcome_unknown',
            },
          },
          {
            type: 'agent_interaction',
            content: 'Agent stopped.',
            interaction: { kind: 'interrupt' },
          },
        ]}
      />,
    )

    expect(screen.queryByText('Stopped')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /Apply Patch/i }))
    expect(screen.getByText('The external side-effect outcome is unknown.')).toBeInTheDocument()
  })

  it('folds four mixed completed tools into a one-way reveal that resets on remount', () => {
    const outputs = completedTools(['exec_command', 'apply_patch', 'athena_run_get', 'sleep'])
    const { unmount } = render(<BuildOutputStream outputs={outputs} />)

    expect(screen.getByRole('button', { name: '4 tool calls' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Exec Command' })).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: '4 tool calls' }))

    expect(screen.queryByRole('button', { name: '4 tool calls' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Exec Command' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Apply Patch' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run Get' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Sleep' })).toBeInTheDocument()

    unmount()
    render(<BuildOutputStream outputs={outputs} />)
    expect(screen.getByRole('button', { name: '4 tool calls' })).toBeInTheDocument()
  })

  it('keeps a running fourth tool separate until it completes', () => {
    const completed = completedTools(['exec_command', 'apply_patch', 'athena_run_get'])
    const runningCall: AgentOutput = {
      type: 'tool_call',
      content: 'Using tool: sleep',
      metadata: { tool_name: 'sleep',
        role: 'assistant',
        turn_call_id: 'tool-4',
        input: { ordinal: 4 },
      },
    }
    const { rerender } = render(
      <BuildOutputStream outputs={[...completed, runningCall]} isRunning />,
    )

    expect(screen.queryByRole('button', { name: '3 tool calls' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^Sleep.*Running/ })).toBeInTheDocument()
    expect(screen.getByText('Running')).toBeInTheDocument()

    rerender(
      <BuildOutputStream
        outputs={[
          ...completed,
          runningCall,
          {
            type: 'tool_result',
            content: 'result 4',
            metadata: { turn_call_id: 'tool-4', is_error: false },
          },
        ]}
      />,
    )

    expect(screen.getByRole('button', { name: '4 tool calls' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /^Sleep/ })).not.toBeInTheDocument()
  })

  it('keeps an active tool separate from an existing completed-tool fold', () => {
    const runningCall: AgentOutput = {
      type: 'tool_call',
      content: 'Using tool: exa_search',
      metadata: { tool_name: 'exa_search',
        role: 'assistant',
        turn_call_id: 'tool-5',
        input: { ordinal: 5 },
      },
    }
    const completed = completedTools(['exec_command', 'apply_patch', 'athena_run_get', 'sleep'])
    const { rerender } = render(
      <BuildOutputStream outputs={[...completed, runningCall]} isRunning />,
    )

    expect(screen.getByRole('button', { name: '4 tool calls' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^Exa Search.*Running/ })).toBeInTheDocument()

    rerender(
      <BuildOutputStream
        outputs={[
          ...completed,
          runningCall,
          {
            type: 'tool_result',
            content: 'result 5',
            metadata: { turn_call_id: 'tool-5', is_error: false },
          },
        ]}
      />,
    )

    expect(screen.getByRole('button', { name: '5 tool calls' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /^Exa Search/ })).not.toBeInTheDocument()
  })

  it('keeps a revealed tool fold open when the adjacent active tool completes', () => {
    const runningCall: AgentOutput = {
      type: 'tool_call',
      content: 'Using tool: exa_search',
      metadata: { tool_name: 'exa_search',
        role: 'assistant',
        turn_call_id: 'tool-5',
        input: { ordinal: 5 },
      },
    }
    const completed = completedTools(['exec_command', 'apply_patch', 'athena_run_get', 'sleep'])
    const { rerender } = render(
      <BuildOutputStream outputs={[...completed, runningCall]} isRunning />,
    )

    fireEvent.click(screen.getByRole('button', { name: '4 tool calls' }))
    expect(screen.getByRole('button', { name: 'Exec Command' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /^Exa Search.*Running/ })).toBeInTheDocument()

    rerender(
      <BuildOutputStream
        outputs={[
          ...completed,
          runningCall,
          {
            type: 'tool_result',
            content: 'result 5',
            metadata: { turn_call_id: 'tool-5', is_error: false },
          },
        ]}
      />,
    )

    expect(screen.queryByRole('button', { name: '5 tool calls' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Exec Command' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Apply Patch' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run Get' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Sleep' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Exa Search' })).toBeInTheDocument()
  })

  it('uses non-tool transcript items as tool-fold boundaries', () => {
    render(
      <BuildOutputStream
        outputs={[
          ...completedTools(['exec_command', 'apply_patch']),
          {
            type: 'text',
            content: 'Checking the next source.',
            metadata: { role: 'assistant' },
          },
          ...completedTools(['athena_run_get', 'sleep'], 2),
        ]}
      />,
    )

    expect(screen.queryByRole('button', { name: /tool calls/ })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Exec Command' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Apply Patch' })).toBeInTheDocument()
    expect(screen.getByText('Checking the next source.')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Run Get' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Sleep' })).toBeInTheDocument()
  })

  it('renders canonical transcript attachments without hydrated client ids', () => {
    render(
      <BuildOutputStream
        outputs={[
          {
            type: 'text',
            content: 'Please check this run',
            metadata: {
              role: 'user',
              attachments: [
                {
                  type: 'run',
                  runId: 'run-1',
                  runName: 'Baseline',
                  runNumber: 1,
                  status: 'failed',
                  nodeCount: 4,
                },
              ],
            },
          },
        ]}
      />,
    )

    expect(screen.getByText('Baseline')).toBeInTheDocument()
    expect(screen.getByText('Please check this run')).toBeInTheDocument()
  })

  function approvalPair(id: string, state = 'waiting_approval'): [AgentOutput, AgentOutput] {
    return [
      {
        type: 'tool_call', content: 'Using tool: exec_command',
        metadata: { turn_call_id: id, tool_name: 'exec_command', state: 'planned', input: { cmd: id } },
      },
      {
        type: 'agent_interaction', content: 'Allow command?',
        metadata: { turn_call_id: id, state },
        interaction: {
          kind: 'approval_request', request_id: 'request-' + id, approval_kind: 'tool',
          summary: 'Allow command?', tool_name: 'exec_command', parameters: { cmd: id },
          command: [], file_changes: [], ordinal: 1, total: 1,
        },
      },
    ]
  }

  it('shows one stopped call before the interrupt and one pending call after it', () => {
    const stop: AgentOutput = { type: 'agent_interaction', content: '', interaction: { kind: 'interrupt' } }
    const outputs = [...approvalPair('old', 'abandoned'), stop, ...approvalPair('new')]
    const { rerender } = render(<BuildOutputStream outputs={outputs} />)
    expect(screen.getAllByRole('button', { name: /Exec Command/ })).toHaveLength(2)
    expect(screen.getByRole('button', { name: /Exec Command.*Stopped/ })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /Exec Command.*Awaiting approval/ })).toBeInTheDocument()
    expect(screen.queryByText('Queued')).not.toBeInTheDocument()
    rerender(<BuildOutputStream outputs={[approvalPair('old', 'abandoned')[1]]} />)
    expect(screen.getByText('Stopped')).toBeInTheDocument()
    expect(screen.queryByText('Awaiting approval')).not.toBeInTheDocument()
  })

  it('folds approval and result by call ID across page boundaries without merging parallel calls', () => {
    const [call, request] = approvalPair('one')
    const response: AgentOutput = {
      type: 'agent_interaction', content: 'Approved',
      interaction: { kind: 'approval_response', request_id: 'request-one', approved: true },
      metadata: { turn_call_id: 'one', state: 'ready' },
    }
    const result: AgentOutput = {
      type: 'tool_result', content: 'done',
      metadata: { turn_call_id: 'one', tool_name: 'exec_command', is_error: false },
    }
    const { rerender } = render(<BuildOutputStream outputs={[request, response, result]} />)
    expect(screen.getAllByRole('button', { name: /Exec Command/ })).toHaveLength(1)
    rerender(<BuildOutputStream outputs={[call, ...approvalPair('two'), request, response, result]} />)
    const buttons = screen.getAllByRole('button', { name: /Exec Command/ })
    expect(buttons).toHaveLength(2)
    expect(buttons[1]).toHaveTextContent('Awaiting approval')
    fireEvent.click(buttons[0])
    expect(screen.getByText('Approval · Approved')).toBeInTheDocument()
    expect(screen.getByText('done')).toBeInTheDocument()
    expect(screen.getByText(/"cmd": "one"/)).toBeInTheDocument()
  })

  it('renders governed Agent interactions in durable output order', () => {
    render(
      <BuildOutputStream
        outputs={[
          {
            type: 'agent_interaction',
            content: 'Approval needed',
            interaction: {
              kind: 'approval_request',
              request_id: 'approval-1',
              approval_kind: 'command',
              summary: 'Approval needed',
              command: ['git', 'status'],
              file_changes: [],
              ordinal: 1,
              total: 1,
            },
            metadata: { entry_id: 'item-1', seq: 1 },
          },
          {
            type: 'agent_interaction',
            content: 'Approved',
            interaction: {
              kind: 'approval_response',
              request_id: 'approval-1',
              approved: true,
            },
            metadata: { entry_id: 'item-2', seq: 2 },
          },
          {
            type: 'agent_interaction',
            content: 'Choose a target',
            interaction: {
              kind: 'question_request',
              request_id: 'question-1',
              questions: [{
                question_id: 'target',
                question: 'Choose a target',
                header: 'Target',
                options: [{ label: 'Staging', description: 'Test environment' }],
                multi_select: false,
                allow_other: false,
                secret: false,
              }],
              ordinal: 1,
              total: 1,
            },
            metadata: { entry_id: 'item-3', seq: 3, questionResolution: 'Answered' },
          },
          {
            type: 'agent_interaction',
            content: '- Target: Staging',
            interaction: {
              kind: 'question_response',
              request_id: 'question-1',
              answers: [{ question_id: 'target', answer: 'Staging' }],
              redacted_question_ids: [],
              public_text: '- Target: Staging',
            },
            metadata: { entry_id: 'item-4', seq: 4 },
          },
          {
            type: 'agent_interaction',
            content: 'Stopped by user',
            interaction: { kind: 'interrupt', reason: 'Stopped by user' },
            metadata: { entry_id: 'item-5', seq: 5 },
          },
        ]}
      />,
    )

    const approval = screen.getByText('Approval needed')
    const approved = screen.getByText('Approved')
    const question = screen.getByText('Choose a target')
    const answer = screen.getByText('- Target: Staging')
    const stopped = screen.getByText('Agent stopped: Stopped by user')
    expect(screen.getByText('Answered')).toBeVisible()
    expect(screen.queryByText('Cancelled')).not.toBeInTheDocument()
    expect(question).not.toBeVisible()
    expect(answer).toBeVisible()
    fireEvent.click(screen.getByText('Input requested'))
    expect(question).toBeVisible()
    expect(screen.getByText('Staging')).toBeVisible()
    expect(screen.queryByText('Target')).not.toBeInTheDocument()
    expect(screen.queryByText(/Single selection/)).not.toBeInTheDocument()
    expect(approval.compareDocumentPosition(approved) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(approved.compareDocumentPosition(question) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(question.compareDocumentPosition(answer) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(answer.compareDocumentPosition(stopped) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it('renders tool approvals with the same expandable input as tool calls', () => {
    render(<BuildOutputStream outputs={[{
      type: 'agent_interaction',
      content: 'Session wants to use athena_run_control.',
      interaction: {
        kind: 'approval_request', request_id: 'tool-approval', approval_kind: 'tool',
        summary: 'Session wants to use athena_run_control.',
        reason: 'This tool is waiting for approval before it can run.',
        tool_name: 'athena_run_control', parameters: { action: 'kill', run_number: 8 },
        command: [], file_changes: [], ordinal: 1, total: 1,
      },
    }]} />)

    const row = screen.getByRole('button', { name: /Run Control.*Awaiting approval/ })
    expect(row).toHaveAttribute('aria-expanded', 'false')
    fireEvent.click(row)
    expect(row).toHaveAttribute('aria-expanded', 'true')
    expect(screen.getByText('athena_run_control')).toBeInTheDocument()
    expect(screen.getByText('Input')).toBeInTheDocument()
    expect(screen.getByText(/"run_number": 8/)).toBeInTheDocument()
    expect(screen.queryByText('Session wants to use athena_run_control.')).not.toBeInTheDocument()
    expect(screen.queryByText('This tool is waiting for approval before it can run.')).not.toBeInTheDocument()
  })

  it('keeps an unresolved durable approval static in history', () => {
    render(
      <BuildOutputStream
        outputs={[{
          type: 'agent_interaction',
          content: 'Allow command?',
          interaction: {
            kind: 'approval_request',
            request_id: 'approval-active',
            approval_kind: 'command',
            summary: 'Allow command?',
            command: ['git', 'status'],
            file_changes: [],
            ordinal: 2,
            total: 3,
          },
          metadata: { entry_id: 'item-active', seq: 9 },
        }]}
      />,
    )

    expect(screen.queryByRole('button', { name: 'Accept (y)' })).not.toBeInTheDocument()
    expect(screen.getByText('Allow command?')).toBeInTheDocument()
    expect(screen.getByText('Pending')).toBeInTheDocument()
    expect(screen.getByText('2 of 3')).toBeInTheDocument()
  })

  it('keeps an approval response visible when its older request is not loaded', () => {
    render(
      <BuildOutputStream
        outputs={[{
          type: 'agent_interaction',
          content: 'Approved',
          interaction: {
            kind: 'approval_response',
            request_id: 'approval-from-older-page',
            approved: true,
          },
          metadata: { entry_id: 'response-only', seq: 12 },
        }]}
      />,
    )

    expect(screen.getByText('Approved request.')).toBeInTheDocument()
  })

  it('replaces only the successful input call with its matching question card', () => {
    const call: AgentOutput = {
      type: 'tool_call', content: 'Request input',
      metadata: { tool_name: 'request_user_input', turn_call_id: 'ask-1' },
    }
    const result: AgentOutput = {
      type: 'tool_result', content: 'Question sent',
      metadata: {
        ...call.metadata, is_error: false,
        output: { request_id: 'view', waiting_for_user: true, summary: 'Choose a view' },
      },
    }
    const question: AgentOutput = {
      type: 'agent_interaction', content: 'Which view?',
      metadata: { turn_call_id: 'ask-1' },
      interaction: {
        kind: 'question_request', request_id: 'view', ordinal: 1, total: 1,
        questions: [{
          question_id: 'choice', question: 'Which view?', header: 'View', options: [],
          multi_select: false, allow_other: true, secret: false,
        }],
      },
    }
    const { rerender } = render(<BuildOutputStream outputs={[call, result]} />)
    expect(screen.getByText('Request User Input')).toBeVisible()
    rerender(<BuildOutputStream outputs={[call, question]} />)
    expect(screen.getByText('Request User Input')).toBeVisible()
    rerender(<BuildOutputStream outputs={[call, result, {
      ...question, metadata: { turn_call_id: 'different-call' },
    }]} />)
    expect(screen.getByText('Request User Input')).toBeVisible()
    rerender(<BuildOutputStream outputs={[call, result, question]} />)
    expect(screen.queryByText('Request User Input')).not.toBeInTheDocument()
    expect(screen.getByText('Input requested')).toBeVisible()
    rerender(<BuildOutputStream outputs={[result, question]} />)
    expect(screen.queryByText('Request User Input')).not.toBeInTheDocument()
    rerender(<BuildOutputStream outputs={[call, {
      ...result, metadata: { ...result.metadata, is_error: true },
    }, question]} />)
    expect(screen.getByText('Request User Input')).toBeVisible()
  })

  it('only marks unanswered questions before a stop as cancelled, including after a reload', () => {
    const question = (id: string): AgentOutput => ({
      type: 'agent_interaction', content: id,
      interaction: {
        kind: 'question_request', request_id: id, ordinal: 1, total: 1,
        questions: [{
          question_id: 'purpose', question: id, header: 'Purpose',
          options: [{ label: 'Testing', description: 'Test the change' }],
          multi_select: false, allow_other: false, secret: false,
        }],
      },
      metadata: { entry_id: id },
    })
    const first = question('Which task?')
    const { rerender } = render(<BuildOutputStream outputs={[first]} />)
    expect(screen.queryByText('Cancelled')).not.toBeInTheDocument()
    const history: AgentOutput[] = [
      { ...first, metadata: { ...first.metadata, questionResolution: 'Cancelled' } },
      { type: 'agent_interaction', interaction: { kind: 'interrupt' }, content: 'Stopped' },
      question('Which task next?'),
    ]
    for (const key of ['live', 'reload']) {
      rerender(<BuildOutputStream key={key} outputs={history} />)
      expect(screen.getByText('Cancelled')).toBeVisible()
      expect(screen.queryByText('Answered')).not.toBeInTheDocument()
      expect(screen.queryByRole('button', { name: /Testing/ })).not.toBeInTheDocument()
      expect(screen.getByText('Which task?')).not.toBeVisible()
      fireEvent.click(screen.getByText('Cancelled'))
      expect(screen.getByText('Which task?')).toBeVisible()
      expect(screen.getByText('Which task next?')).not.toBeVisible()
    }
  })

  it('answers an active typed question from its durable request content', () => {
    const onQuestionResponse = vi.fn()
    render(
      <BuildOutputStream
        outputs={[{
          type: 'agent_interaction',
          content: 'Which environment?',
          interaction: {
            kind: 'question_request',
            request_id: 'question-active',
            questions: [{
              question_id: 'environment',
              question: 'Which environment?',
              header: 'Environment',
              options: [{ label: 'Staging', description: 'Test environment' }],
              multi_select: false,
              allow_other: false,
              secret: false,
            }],
            ordinal: 1,
            total: 1,
          },
          metadata: { entry_id: 'question-active-item', seq: 10 },
        }]}
        pendingQuestion={{
          request_id: 'question-active',
          questions: [{
            id: 'wrong',
            question: 'stale active question',
            header: 'Stale',
            options: [],
            multi_select: false,
            allow_other: false,
            secret: false,
          }],
        }}
        onQuestionResponse={onQuestionResponse}
      />,
    )

    expect(screen.getByText('Which environment?')).toBeInTheDocument()
    expect(screen.queryByText('stale active question')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /Staging/i }))
    expect(onQuestionResponse).toHaveBeenCalledWith({ environment: 'Staging' })
  })
})
