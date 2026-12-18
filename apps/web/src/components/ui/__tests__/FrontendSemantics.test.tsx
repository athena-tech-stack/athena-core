import { act, fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import McpSetupCard from '@/components/McpSetupCard'
import { CliCommandCard } from '@/components/CliCommandCard'
import { WorkflowInputsForm } from '@/components/lab/WorkflowInputsForm'

afterEach(() => { vi.useRealTimers(); vi.unstubAllGlobals() })

it('manually activates MCP tabs with one Tab entry and stable panel associations', async () => {
  const fetch = vi.fn().mockResolvedValue({ ok: true, json: async () => ({ resource: 'https://athena.test/mcp' }) })
  vi.stubGlobal('fetch', fetch)
  const user = userEvent.setup()
  render(<McpSetupCard label="MCP" />)
  await screen.findByText('claude mcp add --transport http athenalabs https://athena.test/mcp')
  await user.tab()
  expect(screen.getByRole('tab', { name: 'Claude Code' })).toHaveFocus()
  await user.keyboard('{ArrowRight}')
  expect(screen.getByRole('tab', { name: 'Codex' })).toHaveFocus()
  expect(screen.getByRole('tabpanel')).toHaveAccessibleName('Claude Code')
  expect(screen.getByRole('tabpanel')).toHaveTextContent(/^claude mcp/)
  expect(fetch).toHaveBeenCalledTimes(1)
  await user.keyboard('{Enter}')
  const selected = screen.getByRole('tab', { name: 'Codex' })
  expect(selected).toHaveAttribute('aria-selected', 'true')
  expect(screen.getByRole('tabpanel')).toHaveAttribute('id', selected.getAttribute('aria-controls'))
  await user.keyboard('{End}{ArrowRight}')
  expect(screen.getByRole('tab', { name: 'Claude Code' })).toHaveFocus()
  await user.keyboard('{Home}{ArrowLeft} ')
  expect(screen.getByRole('tabpanel')).toHaveAccessibleName('OpenCode')
  expect(screen.getAllByRole('tab').filter((tab) => tab.tabIndex === 0)).toHaveLength(1)
  await user.tab()
  expect(screen.getByRole('button', { name: 'Copy to clipboard' })).toHaveFocus()
})

it('associates workflow names, required meaning, descriptions and timed errors across mounted forms', async () => {
  const user = userEvent.setup()
  const props = { inputs: [{ name: 'seed', type: 'control_value', required: true, description: 'Random seed', json_schema: { type: 'integer' } }], values: {}, errors: { seed: 'Use an integer' }, onChange: vi.fn() }
  const view = render(<><WorkflowInputsForm {...props} workflowResetKey="a" /><WorkflowInputsForm {...props} workflowResetKey="b" /></>)
  const fields = screen.getAllByRole('textbox', { name: 'seed' })
  expect(fields[0].id).not.toBe(fields[1].id)
  expect(fields[0]).toHaveAttribute('aria-required', 'true')
  expect(fields[0]).toHaveAccessibleDescription('Random seed')
  expect(fields[0]).not.toHaveAttribute('aria-invalid')
  await user.click(screen.getAllByText('seed')[0])
  expect(fields[0]).toHaveFocus()
  await user.tab()
  expect(fields[0]).toHaveAttribute('aria-invalid', 'true')
  expect(fields[0]).toHaveAccessibleDescription('Random seed Use an integer')
  expect(fields[1]).not.toHaveAttribute('aria-invalid')
  view.rerender(<><WorkflowInputsForm {...props} errors={{}} workflowResetKey="a" /><WorkflowInputsForm {...props} workflowResetKey="b" /></>)
  expect(fields[0]).not.toHaveAttribute('aria-invalid')
  expect(fields[0]).toHaveAccessibleDescription('Random seed')
})

function pending() {
  let resolve!: () => void
  let reject!: (reason: Error) => void
  const promise = new Promise<void>((yes, no) => { resolve = yes; reject = no })
  return { promise, resolve, reject }
}
const card = (value = 'athena sync') => <CliCommandCard segments={[{ text: value, tone: 'cmd' }]} />

describe('clipboard settlement in the existing icon slot', () => {
  it('keeps pending idle, shows failure, permits retry and resets successful feedback', async () => {
    vi.useFakeTimers()
    const first = pending()
    const writeText = vi.fn().mockReturnValueOnce(first.promise).mockResolvedValue(undefined)
    vi.stubGlobal('navigator', { clipboard: { writeText } })
    render(card())
    const button = screen.getByRole('button', { name: 'Copy to clipboard' })
    fireEvent.click(button)
    expect(button.querySelector('.lucide-copy')).not.toBeNull()
    expect(button.querySelector('.lucide-check')).toBeNull()
    await act(async () => first.reject(new Error('Denied')))
    expect(button).toHaveAccessibleName('Copy failed—try again')
    expect(button.querySelector('.lucide-x')).toHaveClass('text-error')
    fireEvent.click(button)
    await act(async () => {})
    expect(writeText).toHaveBeenLastCalledWith('athena sync')
    expect(button.querySelector('.lucide-check')).toHaveClass('text-success')
    act(() => vi.advanceTimersByTime(2000))
    expect(button.querySelector('.lucide-copy')).not.toBeNull()
  })

  it('fences old attempts, value replacement, timers and pending unmount', async () => {
    vi.useFakeTimers()
    const first = pending()
    const second = pending()
    const third = pending()
    const writeText = vi.fn().mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise).mockReturnValueOnce(third.promise)
    vi.stubGlobal('navigator', { clipboard: { writeText } })
    const view = render(card())
    const button = screen.getByRole('button')
    fireEvent.click(button)
    fireEvent.click(button)
    await act(async () => second.reject(new Error('New attempt denied')))
    await act(async () => first.resolve())
    expect(button).toHaveAccessibleName('Copy failed—try again')
    act(() => vi.advanceTimersByTime(1500))
    view.rerender(card('athena status'))
    expect(button.querySelector('.lucide-copy')).not.toBeNull()
    fireEvent.click(button)
    await act(async () => third.resolve())
    act(() => vi.advanceTimersByTime(500))
    expect(button.querySelector('.lucide-check')).not.toBeNull()
    const last = pending()
    writeText.mockReturnValueOnce(last.promise)
    fireEvent.click(button)
    view.rerender(card('athena logout'))
    await act(async () => last.resolve())
    expect(button.querySelector('.lucide-copy')).not.toBeNull()
    const unmounted = pending()
    writeText.mockReturnValueOnce(unmounted.promise)
    fireEvent.click(button)
    view.unmount()
    await act(async () => unmounted.resolve())
    expect(vi.getTimerCount()).toBe(0)
  })

  it('reports unavailable clipboard support in the same slot', () => {
    vi.stubGlobal('navigator', {})
    render(card())
    fireEvent.click(screen.getByRole('button'))
    expect(screen.getByRole('button', { name: 'Copy failed—try again' }).querySelector('.lucide-x')).not.toBeNull()
  })
})
