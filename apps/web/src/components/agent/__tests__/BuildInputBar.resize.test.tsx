import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import BuildInputBar from '../BuildInputBar'

const observers: ControlledResizeObserver[] = []

class ControlledResizeObserver implements ResizeObserver {
  observe = vi.fn<(target: Element) => void>()
  unobserve = vi.fn()
  disconnect = vi.fn()

  constructor(private callback: ResizeObserverCallback) {
    observers.push(this)
  }

  notify(width: number, height = 24) {
    const target = this.observe.mock.calls[0][0]
    const size = [{ inlineSize: width, blockSize: height }]
    this.callback([{
      target,
      contentRect: new DOMRectReadOnly(0, 0, width, height),
      contentBoxSize: size,
      borderBoxSize: size,
      devicePixelContentBoxSize: size,
    }], this)
  }
}

const baseProps = {
  isRunning: false,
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

function resize(observer: ControlledResizeObserver, width: number, height = 24) {
  act(() => {
    observer.notify(width, height)
    vi.advanceTimersByTime(20)
  })
}

describe('BuildInputBar autosizing', () => {
  beforeEach(() => {
    observers.length = 0
    vi.useFakeTimers()
    vi.stubGlobal('ResizeObserver', ControlledResizeObserver)
  })

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
    vi.useRealTimers()
  })

  it('grows and shrinks with width without changing the draft, selection, or focus', () => {
    const height = vi.spyOn(HTMLTextAreaElement.prototype, 'scrollHeight', 'get').mockReturnValue(24)
    const draft = 'Inspect this run and explain what changed.\nKeep the full draft visible.'
    render(<BuildInputBar {...baseProps} />)
    const input = screen.getByRole<HTMLTextAreaElement>('textbox')
    fireEvent.change(input, { target: { value: draft } })
    expect(input.style.height).toBe('24px')
    expect(observers).toHaveLength(1)
    expect(observers[0].observe).toHaveBeenCalledWith(input)
    act(() => input.focus())
    input.setSelectionRange(5, 12, 'backward')

    resize(observers[0], 600)
    height.mockReturnValue(80)
    resize(observers[0], 300)
    expect(input.style.height).toBe('80px')

    height.mockClear()
    resize(observers[0], 300, 80)
    expect(height).not.toHaveBeenCalled()

    height.mockReturnValue(24)
    resize(observers[0], 600, 80)
    expect(input.style.height).toBe('24px')
    expect(input).toHaveValue(draft)
    expect(input).toHaveFocus()
    expect(input.selectionStart).toBe(5)
    expect(input.selectionEnd).toBe(12)
    expect(input.selectionDirection).toBe('backward')

    height.mockReturnValue(48)
    fireEvent.change(input, { target: { value: `${draft}\nAnother line.` } })
    expect(input.style.height).toBe('48px')
    expect(observers).toHaveLength(1)
  })

  it('cancels pending sizing when hidden and observes the new textarea when it returns', () => {
    const height = vi.spyOn(HTMLTextAreaElement.prototype, 'scrollHeight', 'get').mockReturnValue(48)
    const draft = 'A draft that survives an approval.'
    const props = baseProps
    const { rerender, unmount } = render(<BuildInputBar {...props} />)
    const originalInput = screen.getByRole('textbox')
    fireEvent.change(originalInput, { target: { value: draft } })
    expect(observers).toHaveLength(1)
    act(() => observers[0].notify(300))

    rerender(<BuildInputBar {...props} pendingRequestRenderedInHistory />)
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument()
    expect(observers[0].disconnect).toHaveBeenCalledOnce()
    height.mockClear()
    act(() => vi.advanceTimersByTime(20))
    expect(height).not.toHaveBeenCalled()

    height.mockReturnValue(72)
    rerender(<BuildInputBar {...props} />)
    const input = screen.getByRole<HTMLTextAreaElement>('textbox')
    expect(input).not.toBe(originalInput)
    expect(input).toHaveValue(draft)
    expect(input.style.height).toBe('72px')
    expect(observers).toHaveLength(2)
    expect(observers[1].observe).toHaveBeenCalledWith(input)
    height.mockReturnValue(96)
    resize(observers[1], 240)
    expect(input.style.height).toBe('96px')

    unmount()
    expect(observers[1].disconnect).toHaveBeenCalledOnce()
  })

  it('keeps empty prose and slash-command inputs at their intrinsic single-line height', () => {
    const height = vi.spyOn(HTMLTextAreaElement.prototype, 'scrollHeight', 'get').mockReturnValue(80)
    render(<BuildInputBar {...baseProps} />)
    const input = screen.getByRole<HTMLTextAreaElement>('textbox')
    expect(observers).toHaveLength(1)
    resize(observers[0], 300)
    expect(input.style.height).toBe('')

    fireEvent.change(input, { target: { value: '/' } })
    resize(observers[0], 200)
    expect(input).toHaveValue('')
    expect(input.style.height).toBe('')
    expect(height).not.toHaveBeenCalled()
  })
})
