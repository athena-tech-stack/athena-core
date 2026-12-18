import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import InspectorBridgePanel from '../InspectorBridgePanel'

const mockUseInspectorBridge = vi.fn()

vi.mock('@/hooks/useInspectorBridge', () => ({
  useInspectorBridge: (props: unknown) => ({ resetBridge: vi.fn(), retryBridge: vi.fn(async () => undefined), ...mockUseInspectorBridge(props) }),
  buildInspectorBundleUrl: () => 'http://daemon.local/inspectors/metrics',
}))

class ResizeObserverMock {
  observe() {}
  disconnect() {}
}
describe('InspectorBridgePanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockUseInspectorBridge.mockReturnValue({
      isReady: true,
      bundleVersion: 1,
      bundleUrl: null,
      sessionBootstrap: null,
      sessionError: null,
      sessionLoading: false,
      retryBridge: vi.fn(async () => undefined),
    })
    vi.stubGlobal('ResizeObserver', ResizeObserverMock)
  })

  it('opens the canonical standalone inspector URL in a new tab', async () => {
    const user = userEvent.setup()
    const openSpy = vi.spyOn(window, 'open').mockImplementation(() => null)

    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        sourceLabel="Repo A"
        labId="lab-1"
        runIds={['run-1']}
        attachmentId="repo-a"
        inputs={{ preset: 'summary' }}
        onClose={vi.fn()}
      />,
    )

    await user.click(screen.getByTitle('Open in new page'))

    expect(openSpy).toHaveBeenCalledWith(
      '/app/labs/lab-1/inspectors/inspector-1?runIds=run-1&attachmentId=repo-a',
      '_blank',
    )
  })

  it('opens a multi-run inspector with its complete run scope', async () => {
    const user = userEvent.setup()
    const openSpy = vi.spyOn(window, 'open').mockImplementation(() => null)

    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        labId="lab-1"
        runIds={['run-1', 'run-2', 'run-3']}
        attachmentId="repo-a"
      />,
    )

    await user.click(screen.getByTitle('Open in new page'))

    expect(openSpy).toHaveBeenCalledWith(
      '/app/labs/lab-1/inspectors/inspector-1?runIds=run-1%2Crun-2%2Crun-3&attachmentId=repo-a',
      '_blank',
    )
  })

  it('presents attached inspector removal as an explicit delete action', async () => {
    const user = userEvent.setup()
    const onClose = vi.fn()

    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        labId="lab-1"
        runIds={['run-1']}
        attachmentId="repo-a"
        onClose={onClose}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Remove inspector' }))

    expect(onClose).toHaveBeenCalledOnce()
  })

  it('delegates expansion to tabs without moving or remounting the iframe', async () => {
    const user = userEvent.setup()
    const onExpand = vi.fn()
    const props = { inspectorId: 'inspector-1', packageName: 'metrics', labId: 'lab-1', runIds: ['run-1'], onExpand }
    const { rerender } = render(<InspectorBridgePanel {...props} />)
    const iframe = screen.getByTitle('Inspector: metrics')
    await user.click(screen.getByRole('button', { name: 'Expand to tabs' }))
    expect(onExpand).toHaveBeenCalledOnce()
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    rerender(<InspectorBridgePanel {...props} showControls={false} onExpand={undefined} />)
    expect(screen.getByTitle('Inspector: metrics')).toBe(iframe)
    expect(screen.queryByRole('button', { name: 'Expand to tabs' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Open in new page' })).not.toBeInTheDocument()
  })

  it('waits for inspector session bootstrap before mounting the iframe', () => {
    mockUseInspectorBridge.mockReturnValue({
      isReady: false,
      bundleVersion: 1,
      bundleUrl: null,
      sessionBootstrap: null,
      sessionError: null,
      sessionLoading: true,
    })

    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        labId="lab-1"
        runIds={['run-1']}
        attachmentId="repo-a"
      />,
    )

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Preparing inspector session...')).not.toBeInTheDocument()
    expect(screen.queryByTitle('Inspector: metrics')).not.toBeInTheDocument()
  })

  it('keeps the shell and controls while the host is unavailable and recovers in place', async () => {
    const user = userEvent.setup()
    const onRetrySource = vi.fn()
    const onClose = vi.fn()
    const props = {
      inspectorId: 'inspector-1',
      packageName: 'metrics',
      displayName: 'Metrics',
      labId: 'lab-1',
      runIds: ['run-1'],
      attachmentId: 'repo-a',
      onRetrySource,
      onClose,
    }
    mockUseInspectorBridge.mockReturnValue({
      isReady: false,
      sessionBootstrap: null,
      sessionLoading: false,
    })

    const { rerender } = render(<InspectorBridgePanel {...props} sourceAvailable={false} />)

    expect(screen.getByText('Inspector host unavailable')).toBeInTheDocument()
    expect(screen.getByText('Metrics')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Open in new page' })).toBeInTheDocument()
    expect(screen.queryByLabelText('Loading')).not.toBeInTheDocument()
    expect(screen.queryByTitle('Inspector: metrics')).not.toBeInTheDocument()
    expect(mockUseInspectorBridge).toHaveBeenLastCalledWith(expect.objectContaining({ enabled: false }))
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(onRetrySource).toHaveBeenCalledOnce()
    await user.click(screen.getByRole('button', { name: 'Remove inspector' }))
    expect(onClose).toHaveBeenCalledOnce()
    mockUseInspectorBridge.mockReturnValue({
      isReady: true,
      sessionBootstrap: { bundle_url: 'http://daemon.local/inspectors/metrics' },
      sessionLoading: false,
    })
    rerender(<InspectorBridgePanel {...props} sourceAvailable />)

    const iframe = screen.getByTitle('Inspector: metrics')
    expect(iframe).toBeInTheDocument()
    expect(screen.queryByText('Inspector host unavailable')).not.toBeInTheDocument()
    expect(mockUseInspectorBridge).toHaveBeenLastCalledWith(expect.objectContaining({ enabled: true }))

    rerender(<InspectorBridgePanel {...props} sourceAvailable={false} />)
    expect(screen.getByRole('status')).toHaveTextContent('Inspector host unavailable. Showing the previous successful version.')
    expect(screen.getByTitle('Inspector: metrics')).toBe(iframe)
    expect(mockUseInspectorBridge).toHaveBeenLastCalledWith(expect.objectContaining({ enabled: true }))

    rerender(<InspectorBridgePanel {...props} sourceAvailable />)
    expect(screen.getByTitle('Inspector: metrics')).toBe(iframe)
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
  })

  it('retries an unavailable inspector session through the existing bridge action', async () => {
    const user = userEvent.setup()
    const retryBridge = vi.fn(async () => undefined)
    mockUseInspectorBridge.mockReturnValue({
      isReady: false,
      bundleVersion: 1,
      bundleUrl: null,
      sessionBootstrap: null,
      sessionError: 'Attachment is offline',
      failure: { kind: 'bootstrap', recoverable: false, message: 'Attachment is offline' },
      sessionLoading: false,
      retryBridge,
    })

    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        labId="lab-1"
        runIds={['run-1']}
        attachmentId="repo-a"
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Retry' }))

    expect(retryBridge).toHaveBeenCalledOnce()
  })

  it('keeps recoverable failure details on the status dot without replacing the chart', () => {
    const state = {
      isReady: true,
      sessionBootstrap: { bundle_url: 'http://daemon.local/inspectors/metrics' },
      sessionLoading: false,
    }
    mockUseInspectorBridge.mockReturnValue(state)
    const props = { inspectorId: 'inspector-1', packageName: 'metrics', labId: 'lab-1', runIds: ['run-1'], attachmentId: 'repo-a' }
    const { rerender } = render(<InspectorBridgePanel {...props} />)
    const iframe = screen.getByTitle('Inspector: metrics')

    mockUseInspectorBridge.mockReturnValue({ ...state, failure: { kind: 'data', recoverable: true, message: 'Metric refresh failed' } })
    rerender(<InspectorBridgePanel {...props} />)

    expect(screen.getByTitle('Inspector: metrics')).toBe(iframe)
    expect(screen.getByRole('img', { name: 'Metric refresh failed' })).toHaveAttribute('title', 'Metric refresh failed')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.queryByText('Metric refresh failed')).not.toBeInTheDocument()
  })

  it('does not mount an attachment inspector without a run scope', () => {
    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        labId="lab-1"
        runIds={[]}
        attachmentId="repo-a"
      />,
    )

    expect(screen.getByText('Select runs to compare')).toBeInTheDocument()
    expect(screen.queryByTitle('Inspector: metrics')).not.toBeInTheDocument()
  })

  it('shows failed inspector build status instead of an indefinite loading panel', () => {
    mockUseInspectorBridge.mockReturnValue({
      isReady: false,
      failure: { kind: 'build', recoverable: false, message: 'unsupported inspector bridge API' },
      bundleVersion: 1,
      bundleUrl: null,
      sessionBootstrap: null,
      sessionError: null,
      sessionLoading: false,
    })
    render(
      <InspectorBridgePanel
        inspectorId="inspector-1"
        packageName="metrics"
        displayName="Metrics"
        labId="lab-1"
        runIds={['run-1']}
        attachmentId="repo-a"
        buildStatus="failed"
        buildError="unsupported inspector bridge API"
      />,
    )

    expect(screen.getByRole('alert')).toHaveTextContent('Inspector could not be loaded')
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
    expect(screen.getByRole('img', { name: 'unsupported inspector bridge API' })).toBeInTheDocument()
    expect(screen.queryByText('unsupported inspector bridge API')).not.toBeInTheDocument()
    // Build failure shows a failed status, not an indefinite loading spinner.
    expect(screen.queryByLabelText('Loading')).not.toBeInTheDocument()
    expect(screen.queryByText('Loading...')).not.toBeInTheDocument()
    expect(screen.queryByTitle('Inspector: metrics')).not.toBeInTheDocument()
  })
})
