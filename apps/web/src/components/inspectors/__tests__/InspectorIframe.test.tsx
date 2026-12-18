import { LabTabPanel } from '@/pages/lab/LabTabPanel'
import { act, fireEvent, renderHook, screen, waitFor } from '@testing-library/react'
import { render } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { useInspectorIframe } from '../InspectorIframe'

const mocks = vi.hoisted(() => ({
  bridge: {} as Record<string, unknown>,
  discovery: null as null | { sources: Record<string, string>[]; surfaceInspectors: Record<string, string>[] },
  buildUrl: vi.fn<() => string | null>(() => '/inspector/bundle'),
  resetBridge: vi.fn(),
  reloadBridge: vi.fn(),
  reportFailure: vi.fn(),
  retryBridge: vi.fn(async () => undefined),
}))

vi.mock('@/context/DiscoveryContext', () => ({ useDiscoveryOptional: () => mocks.discovery }))

vi.mock('@/hooks/useInspectorBridge', () => ({
  useInspectorBridge: () => ({
    isReady: false,
    bundleVersion: 'bundle-1',
    bundleUrl: 'https://inspector.example/index.html?grant=scoped',
    sessionBootstrap: null,
    sessionError: null,
    sessionLoading: false,
    resetBridge: mocks.resetBridge,
    reloadBridge: mocks.reloadBridge,
    reportFailure: mocks.reportFailure,
    failure: null,
    retryBridge: mocks.retryBridge,
    ...mocks.bridge,
  }),
  buildInspectorBundleUrl: mocks.buildUrl,
}))

const baseProps = {
  inspectorId: 'inspector-1',
  packageName: 'metrics',
  labId: 'lab-1',
  runIds: ['run-1'],
}

describe('useInspectorIframe', () => {
  afterEach(() => vi.useRealTimers())
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.discovery = null
    mocks.bridge = {}
    mocks.buildUrl.mockImplementation(() => '/inspector/bundle')
  })

  it('preserves the admitted iframe and bridge across lab tab round trips', () => {
    mocks.bridge = { isReady: true, sessionBootstrap: { session_key: 'session-key' } }
    function Inspector() {
      return useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }).element
    }
    const panel = (active: boolean) => (
      <LabTabPanel active={active} identity="lab-1/session-1"><Inspector /></LabTabPanel>
    )
    const { rerender } = render(panel(true))
    const frame = screen.getByTitle('metrics')
    const resetCount = mocks.resetBridge.mock.calls.length
    rerender(panel(false))
    expect(frame).not.toBeVisible()
    rerender(panel(true))
    expect(screen.getByTitle('metrics')).toBe(frame)
    expect(frame).toBeVisible()
    expect(mocks.resetBridge).toHaveBeenCalledTimes(resetCount)
  })

  it('does not apply an old retry after the inspector target changes', async () => {
    let finish!: () => void
    mocks.retryBridge.mockImplementationOnce(() => new Promise<void>(resolve => { finish = resolve }))
    const { result, rerender } = renderHook(
      ({ packageName }) => useInspectorIframe({ ...baseProps, packageName }),
      { initialProps: { packageName: 'metrics' } },
    )
    let retry!: Promise<void>
    act(() => { retry = result.current.retry() })
    rerender({ packageName: 'different-inspector' })
    await act(async () => { finish(); await retry })
    expect(mocks.buildUrl).toHaveBeenLastCalledWith(expect.objectContaining({ bundleVersion: 'bundle-1' }))
  })

  it('builds and renders a direct bundle iframe with the authenticated source', () => {
    const { result } = renderHook(() => useInspectorIframe(baseProps))
    render(<>{result.current.element}</>)

    expect(screen.getByTitle('metrics')).toHaveAttribute('src', '/inspector/bundle')
    expect(mocks.buildUrl).toHaveBeenCalledWith({
      bundleVersion: 'bundle-1',
      bundleUrl: 'https://inspector.example/index.html?grant=scoped',
    })
    expect(result.current).toMatchObject({
      isReady: false,
      hasError: false,
      bundleUrl: 'https://inspector.example/index.html?grant=scoped',
      sessionBootstrap: null,
      sessionError: null,
      sessionLoading: false,
    })
  })

  it('holds attachment inspectors behind exact run scope and retries failed session admission', async () => {
    const { result, rerender } = renderHook(
      ({ runIds }) => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1', runIds }),
      { initialProps: { runIds: [] as string[] } },
    )
    render(<>{result.current.element}</>)
    expect(screen.getByText('Select runs to compare')).toBeInTheDocument()
    expect(mocks.buildUrl).not.toHaveBeenCalled()

    rerender({ runIds: ['run-1'] })
    const pending = render(<>{result.current.element}</>)
    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Preparing inspector session...')).not.toBeInTheDocument()
    pending.unmount()

    mocks.bridge = { sessionError: 'Attachment is offline', failure: { kind: 'bootstrap', recoverable: false, message: 'Attachment is offline' } }
    rerender({ runIds: ['run-1'] })
    render(<>{result.current.element}</>)
    expect(screen.getByText('Inspector session unavailable')).toBeInTheDocument()
    expect(screen.queryByText('Attachment is offline')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await waitFor(() => expect(mocks.retryBridge).toHaveBeenCalledOnce())
  })

  it('uses admitted attachment bootstrap and exposes bridge state', async () => {
    vi.useFakeTimers()
    const bootstrap = { session_id: 'session-1' }
    mocks.bridge = {
      isReady: true,
      sessionBootstrap: bootstrap,
      sessionLoading: false,
    }
    const { result, rerender } = renderHook(() => useInspectorIframe({
      ...baseProps,
      attachmentId: 'attachment-1',
      title: 'Run metrics',
      className: 'custom-frame',
    }))
    const view = render(<>{result.current.element}</>)

    const frame = screen.getByTitle('Run metrics')
    expect(frame).toHaveClass('custom-frame')
    mocks.bridge = { ...mocks.bridge, sessionLoading: true }
    rerender()
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('Run metrics')).toBe(frame)
    expect(result.current).toMatchObject({
      isReady: true,
      sessionBootstrap: bootstrap,
      sessionLoading: true,
    })
    expect(mocks.buildUrl).toHaveBeenCalledWith({
      bundleVersion: 'bundle-1',
      bundleUrl: 'https://inspector.example/index.html?grant=scoped',
    })
    await act(async () => { await vi.advanceTimersByTimeAsync(90_000) })
    expect(screen.getByTitle('Run metrics')).toBe(frame)
    expect(mocks.reloadBridge).not.toHaveBeenCalled()
    expect(mocks.reportFailure).not.toHaveBeenCalled()
  })

  it('starts the readiness deadline at frame mount and keeps it through grant rotation', async () => {
    vi.useFakeTimers()
    mocks.bridge = { sessionLoading: true }
    function Inspector() {
      return useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }).element
    }
    const view = render(<Inspector />)
    await act(async () => { await vi.advanceTimersByTimeAsync(90_000) })
    expect(mocks.reloadBridge).not.toHaveBeenCalled()
    mocks.bridge = { sessionBootstrap: { session_key: 'scope' } }
    view.rerender(<Inspector />)
    const frame = screen.getByTitle('metrics')
    await act(async () => { await vi.advanceTimersByTimeAsync(25_000) })
    mocks.bridge = { ...mocks.bridge, bundleUrl: 'https://inspector.example/index.html?grant=renewed' }
    view.rerender(<Inspector />)
    await act(async () => { await vi.advanceTimersByTimeAsync(5_000) })
    expect(screen.getByTitle('metrics')).toBe(frame)
    expect(mocks.reloadBridge).toHaveBeenCalledOnce()
    expect(mocks.retryBridge).not.toHaveBeenCalled()
  })

  it.each(['unmount', 'target-change'])('cancels the departing frame deadline on %s', async transition => {
    vi.useFakeTimers()
    function Inspector({ packageName }: { packageName: string }) {
      return useInspectorIframe({ ...baseProps, packageName }).element
    }
    const view = render(<Inspector packageName="metrics" />)
    await act(async () => { await vi.advanceTimersByTimeAsync(29_000) })
    if (transition === 'unmount') view.unmount()
    else {
      mocks.buildUrl.mockReturnValue('/inspector/other-bundle')
      view.rerender(<Inspector packageName="other" />)
    }
    await act(async () => { await vi.advanceTimersByTimeAsync(1_000) })
    expect(mocks.reloadBridge).not.toHaveBeenCalled()
    expect(mocks.reportFailure).not.toHaveBeenCalled()
    await act(async () => { await vi.advanceTimersByTimeAsync(29_000) })
    expect(mocks.reloadBridge).toHaveBeenCalledTimes(transition === 'unmount' ? 0 : 1)
  })

  it('keeps the loaded iframe while a changed run scope is admitted', () => {
    mocks.bridge = {
      isReady: true,
      bundleUrl: '/inspector/bundle?grant=first',
      sessionBootstrap: { session_key: 'first' },
    }
    mocks.buildUrl.mockImplementation(() => mocks.bridge.bundleUrl as string | null)
    const { result, rerender } = renderHook(
      ({ runIds }) => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1', runIds }),
      { initialProps: { runIds: ['run-1'] } },
    )
    const view = render(<>{result.current.element}</>)
    const frame = screen.getByTitle('metrics')
    expect(frame).toHaveAttribute('src', '/inspector/bundle?grant=first')

    mocks.bridge = { isReady: true, bundleUrl: null, sessionBootstrap: null, sessionLoading: true }
    rerender({ runIds: ['run-1', 'run-2'] })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(frame)
    expect(result.current.isLoading).toBe(true)

    mocks.bridge = {
      isReady: true,
      bundleUrl: '/inspector/bundle?grant=second',
      sessionBootstrap: { session_key: 'second' },
    }
    rerender({ runIds: ['run-1', 'run-2'] })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(frame)
    expect(frame).toHaveAttribute('src', '/inspector/bundle?grant=first')
    expect(mocks.resetBridge).toHaveBeenCalledOnce()
  })

  it('discards the old grant URL when the run scope becomes empty', () => {
    mocks.bridge = {
      bundleUrl: '/inspector/bundle?grant=first',
      sessionBootstrap: { session_key: 'first' },
    }
    mocks.buildUrl.mockImplementation(() => mocks.bridge.bundleUrl as string | null)
    const { result, rerender } = renderHook(
      ({ runIds }) => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1', runIds }),
      { initialProps: { runIds: ['run-1'] } },
    )
    const view = render(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toHaveAttribute('src', '/inspector/bundle?grant=first')

    mocks.bridge = { bundleUrl: null, sessionBootstrap: null, sessionLoading: true }
    rerender({ runIds: [] })
    view.rerender(<>{result.current.element}</>)
    expect(screen.queryByTitle('metrics')).not.toBeInTheDocument()

    rerender({ runIds: ['run-1'] })
    view.rerender(<>{result.current.element}</>)
    expect(screen.queryByTitle('metrics')).not.toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()

    mocks.bridge = {
      bundleUrl: '/inspector/bundle?grant=second',
      sessionBootstrap: { session_key: 'second' },
      sessionLoading: false,
    }
    rerender({ runIds: ['run-1'] })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toHaveAttribute('src', '/inspector/bundle?grant=second')
  })

  it('loads a fresh iframe when the inspector bundle changes', () => {
    mocks.bridge = {
      bundleVersion: 'bundle-1',
      bundleUrl: '/inspector/bundle?grant=first',
      sessionBootstrap: { session_key: 'first' },
    }
    mocks.buildUrl.mockImplementation(() => mocks.bridge.bundleUrl as string | null)
    const { result, rerender } = renderHook(() => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }))
    const view = render(<>{result.current.element}</>)
    const firstFrame = screen.getByTitle('metrics')

    mocks.bridge = {
      bundleVersion: 'bundle-2',
      bundleUrl: '/inspector/bundle?grant=second',
      sessionBootstrap: { session_key: 'second' },
    }
    rerender()
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).not.toBe(firstFrame)
    expect(screen.getByTitle('metrics')).toHaveAttribute('src', '/inspector/bundle?grant=second')
  })

  it('keeps the previous iframe visible through an endpoint outage', () => {
    mocks.bridge = {
      isReady: true,
      bundleUrl: '/inspector/bundle?grant=first',
      sessionBootstrap: { session_key: 'first' },
    }
    mocks.buildUrl.mockImplementation(() => mocks.bridge.bundleUrl as string | null)
    const { result, rerender } = renderHook(
      ({ sourceAvailable }) => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1', sourceAvailable }),
      { initialProps: { sourceAvailable: true } },
    )
    const view = render(<>{result.current.element}</>)
    const firstFrame = screen.getByTitle('metrics')

    mocks.bridge = { bundleUrl: null, sessionBootstrap: null }
    rerender({ sourceAvailable: false })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByText(/Inspector host unavailable.*Showing the previous successful version/)).toBeInTheDocument()

    mocks.bridge = {
      bundleUrl: '/inspector/bundle?grant=expired',
      sessionBootstrap: { session_key: 'cached' },
      sessionLoading: true,
    }
    rerender({ sourceAvailable: true })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(firstFrame)

    mocks.bridge = {
      bundleUrl: '/inspector/bundle?grant=second',
      sessionBootstrap: { session_key: 'second' },
      sessionLoading: false,
    }
    rerender({ sourceAvailable: true })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(firstFrame)
    expect(screen.getByTitle('metrics')).toHaveAttribute('src', '/inspector/bundle?grant=first')
  })

  it('fails visibly on iframe load error and retries from a fresh bridge generation', async () => {
    const { result, rerender } = renderHook(() => useInspectorIframe(baseProps))
    const view = render(<>{result.current.element}</>)
    act(() => {
      const wrapper = result.current.element as React.ReactElement<{ children: React.ReactNode[] }>
      const frame = wrapper.props.children.find(child => typeof child === 'object' && child && 'type' in child && child.type === 'iframe') as React.ReactElement<{ onError: () => void }>
      frame.props.onError()
    })
    expect(mocks.reportFailure).toHaveBeenCalledWith({ kind: 'load', recoverable: false, message: 'The inspector bundle could not be loaded.' })
    mocks.bridge = { failure: mocks.reportFailure.mock.calls[0][0] }
    rerender()
    view.rerender(<>{result.current.element}</>)

    expect(screen.getByText('Inspector could not be loaded')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await waitFor(() => expect(mocks.retryBridge).toHaveBeenCalledOnce())
    mocks.bridge = { bundleVersion: 'bundle-2' }
    rerender()
    expect(result.current.hasError).toBe(false)
    view.rerender(<>{result.current.element}</>)

    expect(mocks.retryBridge).toHaveBeenCalledOnce()
    expect(mocks.buildUrl).toHaveBeenLastCalledWith(expect.objectContaining({ bundleVersion: 'bundle-2' }))
    expect(screen.getByTitle('metrics')).toBeInTheDocument()
  })

  it('retains the previous frame during build failure and replaces it only after recovery', () => {
    mocks.bridge = { isReady: true, sessionBootstrap: { session_key: 'scope' } }
    const { result, rerender } = renderHook(({ buildStatus }) => useInspectorIframe({ ...baseProps, buildStatus }), {
      initialProps: { buildStatus: 'succeeded' },
    })
    const view = render(<>{result.current.element}</>)
    const first = screen.getByTitle('metrics')
    rerender({ buildStatus: 'building' })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(first)
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    mocks.bridge = { ...mocks.bridge, failure: { kind: 'build', recoverable: true, message: 'Missing APP placeholder' } }
    rerender({ buildStatus: 'failed' })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(first)
    expect(screen.getByRole('alert')).toHaveTextContent('Inspector could not be loaded')
    expect(first).toHaveClass('invisible')
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss' }))
    view.rerender(<>{result.current.element}</>)
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByTitle('metrics')).toBe(first)
    expect(first).not.toHaveClass('invisible')
    expect(result.current.failure).toMatchObject({ kind: 'build', message: 'Missing APP placeholder' })
    expect(result.current.hasError).toBe(true)
    expect(mocks.retryBridge).not.toHaveBeenCalled()
    rerender({ buildStatus: 'failed' })
    view.rerender(<>{result.current.element}</>)
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByTitle('metrics')).toBe(first)
    mocks.bridge = { isReady: false, bundleVersion: 'bundle-2', sessionBootstrap: { session_key: 'scope' } }
    mocks.buildUrl.mockReturnValue('/inspector/revision-two')
    rerender({ buildStatus: 'succeeded' })
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).not.toBe(first)
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('unmounts an inspector removed from a current catalog', () => {
    mocks.discovery = {
      sources: [{ source_id: 'attachment:attachment-1', source_kind: 'attachment', inspector_availability: 'ready', inspector_binding_id: 'binding-1' }],
      surfaceInspectors: [{ source_id: 'attachment:attachment-1', name: 'metrics' }],
    }
    mocks.bridge = { isReady: true, sessionBootstrap: { session_key: 'scope' } }
    const { result, rerender } = renderHook(() => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }))
    const view = render(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBeInTheDocument()
    mocks.discovery = { ...mocks.discovery, surfaceInspectors: [] }
    rerender()
    view.rerender(<>{result.current.element}</>)
    expect(screen.queryByTitle('metrics')).not.toBeInTheDocument()
    expect(screen.getByText('Inspector was removed from this source')).toBeInTheDocument()
  })

  it('does not call an unready frame a previous successful view', () => {
    mocks.bridge = { isReady: false, sessionBootstrap: { session_key: 'scope' } }
    const { result, rerender } = renderHook(() => useInspectorIframe(baseProps))
    const view = render(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBeInTheDocument()
    mocks.bridge = { ...mocks.bridge, failure: { kind: 'build', recoverable: true, message: 'Invalid source' } }
    rerender()
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByRole('alert')).toHaveTextContent('Inspector could not be loaded')
    expect(screen.queryByTitle('metrics')).not.toBeInTheDocument()
    expect(screen.queryByText(/previous successful/)).not.toBeInTheDocument()
  })

  it('shows the actual first-build error when no previous frame exists', () => {
    mocks.bridge = { bundleUrl: null, failure: { kind: 'build', recoverable: true, message: 'Missing APP placeholder' } }
    mocks.buildUrl.mockReturnValue(null)
    const { result } = renderHook(() => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }))
    render(<>{result.current.element}</>)
    expect(screen.getByRole('alert')).toHaveTextContent('Inspector could not be loaded')
    expect(screen.queryByTitle('metrics')).not.toBeInTheDocument()
  })

  it('preserves the same usable iframe on recoverable failures and stops the loading indicator', () => {
    mocks.bridge = { isReady: true, sessionBootstrap: { session_key: 'key' } }
    const { result, rerender } = renderHook(() => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }))
    const view = render(<>{result.current.element}</>)
    const frame = screen.getByTitle('metrics')
    mocks.bridge = { ...mocks.bridge, failure: { kind: 'data', message: 'Metric read failed', recoverable: true } }
    rerender()
    view.rerender(<>{result.current.element}</>)
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.queryByText('Metric read failed')).not.toBeInTheDocument()
    expect(result.current.failure?.message).toBe('Metric read failed')
    expect(screen.getByTitle('metrics')).toBe(frame)
    expect(result.current.isLoading).toBe(false)
    expect(screen.queryByRole('button', { name: 'Retry' })).not.toBeInTheDocument()
  })

  it('does not show loading while refreshing the grant for a ready iframe', () => {
    mocks.bridge = {
      isReady: true,
      bundleUrl: '/inspector/bundle?grant=first',
      sessionBootstrap: { session_key: 'key' },
    }
    const { result, rerender } = renderHook(() => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }))
    const view = render(<>{result.current.element}</>)
    const frame = screen.getByTitle('metrics')
    mocks.bridge = { ...mocks.bridge, sessionLoading: true }
    rerender()
    view.rerender(<>{result.current.element}</>)
    expect(screen.getByTitle('metrics')).toBe(frame)
    expect(result.current.isLoading).toBe(false)
  })

  it('renders terminal errors through Retry even when the iframe has not become ready', () => {
    mocks.bridge = { failure: { kind: 'uncaught_error', message: 'Renderer crashed', recoverable: false } }
    const { result } = renderHook(() => useInspectorIframe({ ...baseProps, attachmentId: 'attachment-1' }))
    render(<>{result.current.element}</>)
    expect(screen.getByRole('alert')).toHaveTextContent('Inspector failed')
    expect(screen.queryByText('Renderer crashed')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
    expect(screen.queryByTitle('metrics')).not.toBeInTheDocument()
    expect(result.current.isLoading).toBe(false)
  })

  it('reports a missing direct bundle source instead of mounting an empty iframe', () => {
    mocks.buildUrl.mockReturnValueOnce(null)
    const { result } = renderHook(() => useInspectorIframe(baseProps))
    render(<>{result.current.element}</>)
    expect(screen.getByText('No attachment source selected')).toBeInTheDocument()
  })
})
