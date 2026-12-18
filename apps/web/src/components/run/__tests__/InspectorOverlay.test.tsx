import type { ComponentProps, ReactNode } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'

import InspectorOverlay from '../InspectorOverlay'
import { buildRuntimeOverlayInspectorId } from '@/utils/overlayInspectorId'
import type { OverlayInspectorRuntimeRow } from '@/types'

const ATTACHMENT_ID = '33333333-3333-3333-3333-333333333333'
const SECOND_ATTACHMENT_ID = '44444444-4444-4444-4444-444444444444'
const WORKSPACE_ID = '11111111-1111-1111-1111-111111111111'
const SECOND_WORKSPACE_ID = '22222222-2222-2222-2222-222222222222'

const mockUseDiscoveryOptional = vi.fn()
const mockUseBindDiscoveryTarget = vi.fn()
const mockUseOverlayInspectors = vi.fn()
const mockCreateOverlayInspector = vi.fn()
const mockDeleteOverlayInspector = vi.fn()
const mockBridgePanel = vi.fn()
const mockRetryInspector = vi.fn()
const mockRefetchDiscovery = vi.fn()
const mockRefetchOverlay = vi.fn()

let runtimeRows: OverlayInspectorRuntimeRow[] = []

const storageMap = new Map<string, string>()

vi.stubGlobal('localStorage', {
  getItem: vi.fn((key: string) => storageMap.get(key) ?? null),
  setItem: vi.fn((key: string, value: string) => { storageMap.set(key, value) }),
  removeItem: vi.fn((key: string) => { storageMap.delete(key) }),
  clear: vi.fn(() => { storageMap.clear() }),
})

vi.mock('@/api/hooks', () => ({
  useOverlayInspectors: (target: unknown) => mockUseOverlayInspectors(target),
  useCreateOverlayInspector: () => ({
    mutateAsync: mockCreateOverlayInspector,
  }),
  useDeleteOverlayInspector: () => ({
    mutateAsync: mockDeleteOverlayInspector,
  }),
}))

vi.mock('@/context/DiscoveryContext', () => ({
  useDiscoveryOptional: () => mockUseDiscoveryOptional(),
  useBindDiscoveryTarget: (target: unknown, options: unknown) => (
    mockUseBindDiscoveryTarget(target, options)
  ),
}))

vi.mock('@/context/AgentAttachmentContext', () => ({
  useAgentAttachmentsOptional: () => null,
}))

vi.mock('@/hooks/useShiftKey', () => ({
  useShiftKey: () => false,
}))

vi.mock('../RunPopupContainer', () => ({
  default: ({
    children,
    ariaLabel,
  }: {
    children: ReactNode
    ariaLabel: string
  }) => (
    <section aria-label={ariaLabel}>
      {children}
    </section>
  ),
}))

vi.mock('../InspectorBridgePanel', async () => {
  const { forwardRef, useImperativeHandle } = await import('react')
  return { default: forwardRef((props: Record<string, unknown>, ref) => {
    useImperativeHandle(ref, () => ({ retry: () => mockRetryInspector(props.inspectorId) }))
    mockBridgePanel(props)
    const onClose = typeof props.onClose === 'function'
      ? props.onClose as () => void
      : null
    return (
      <div>
        <div data-testid={`bridge-panel-${String(props.inspectorId)}`} />
        {typeof props.onExpand === 'function' ? <button onClick={props.onExpand as () => void}>Expand {String(props.inspectorId)}</button> : null}
        {props.canClose && onClose ? (
          <button type="button" onClick={onClose}>
            Close {String(props.inspectorId)}
          </button>
        ) : null}
      </div>
    )
  }) }
})

vi.mock('@/components/panels/AddInspectorModal', () => ({
  default: (props: {
    open?: boolean
    inspectors?: Array<{ catalogKey: string; packageName: string }>
    onSelect?: (inspector: { catalogKey: string; packageName: string }) => void
  }) => {
    if (!props.open) return null
    return (
      <div data-testid="add-inspector-modal">
        {(props.inspectors ?? []).map((inspector) => (
          <button
            key={inspector.catalogKey}
            type="button"
            onClick={() => props.onSelect?.(inspector)}
          >
            {inspector.packageName}
          </button>
        ))}
      </div>
    )
  },
}))

function discovery() {
  const sourceId = `attachment:${ATTACHMENT_ID}`
  return {
    target: {
      kind: 'attachment' as const,
      labId: 'lab-1',
      attachmentId: ATTACHMENT_ID,
    },
    isLoading: false,
    loadError: false,
    refetchDiscovery: mockRefetchDiscovery,
    sources: [{
      source_id: sourceId,
      source_kind: 'attachment',
      workspace_id: WORKSPACE_ID,
      workspace_name: 'Repo A',
      repo_url: null,
      attachment_id: ATTACHMENT_ID,
    }],
    inspectors: [],
    surfaceInspectors: [
      {
        name: 'compare-view',
        display_name: 'Compare View',
        source_id: sourceId,
      },
      {
        name: 'metrics',
        display_name: 'Metrics',
        source_id: sourceId,
      },
    ],
  }
}

function collectionDiscovery() {
  const firstSourceId = `attachment:${ATTACHMENT_ID}`
  const secondSourceId = `attachment:${SECOND_ATTACHMENT_ID}`
  return {
    ...discovery(),
    target: {
      kind: 'attachment_collection' as const,
      labId: 'lab-1',
      attachmentIds: [ATTACHMENT_ID, SECOND_ATTACHMENT_ID],
    },
    sources: [
      {
        ...discovery().sources[0],
        source_id: firstSourceId,
      },
      {
        ...discovery().sources[0],
        source_id: secondSourceId,
        workspace_id: SECOND_WORKSPACE_ID,
        workspace_name: 'Repo B',
        attachment_id: SECOND_ATTACHMENT_ID,
      },
    ],
    surfaceInspectors: [
      ...discovery().surfaceInspectors,
      {
        name: 'timeline',
        display_name: 'Timeline',
        source_id: secondSourceId,
      },
    ],
  }
}

function renderOverlay(
  overrides: Partial<ComponentProps<typeof InspectorOverlay>> = {},
) {
  return render(
    <MemoryRouter>
      <InspectorOverlay
        runIds={['run-1']}
        labId="lab-1"
        attachmentId={ATTACHMENT_ID}
        rightOffset={0}
        {...overrides}
      />
    </MemoryRouter>,
  )
}

describe('InspectorOverlay', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    storageMap.clear()
    runtimeRows = [{
      id: 'runtime-row-1',
      package_name: 'compare-view',
      source_id: `attachment:${ATTACHMENT_ID}`,
      source_kind: 'attachment',
      workspace_id: WORKSPACE_ID,
      attachment_id: ATTACHMENT_ID,
      inputs: { selected: true },
      display_name: 'Compare View',
      created_at: '2026-04-09T00:00:00Z',
      updated_at: null,
    }]
    mockUseOverlayInspectors.mockImplementation(() => ({
      data: { inspectors: runtimeRows, total: runtimeRows.length },
      isLoading: false,
      isError: false,
      error: null,
      refetch: mockRefetchOverlay,
    }))
    mockUseDiscoveryOptional.mockReturnValue(discovery())
    mockCreateOverlayInspector.mockImplementation(async ({ target, data }) => {
      const created = {
        ...runtimeRows[0],
        ...data,
        id: `runtime-row-${runtimeRows.length + 1}`,
        attachment_id: target.attachmentId,
        source_id: `attachment:${target.attachmentId}`,
      }
      runtimeRows = [...runtimeRows, created]
      return created
    })
  })

  it('renders runtime inspectors from the run attachment surface', () => {
    renderOverlay()

    expect(mockUseBindDiscoveryTarget).toHaveBeenCalledWith(
      {
        kind: 'attachment',
        labId: 'lab-1',
        attachmentId: ATTACHMENT_ID,
      },
      { priority: 1 },
    )
    expect(mockUseOverlayInspectors).toHaveBeenCalledWith({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: ATTACHMENT_ID,
    })
    const runtimeId = buildRuntimeOverlayInspectorId('runtime-row-1')
    expect(screen.getByTestId(`bridge-panel-${runtimeId}`)).toBeInTheDocument()
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: runtimeId,
      packageName: 'compare-view',
      inputs: { selected: true },
      canClose: true,
      attachmentId: ATTACHMENT_ID,
    }))
    expect(screen.getByRole('button', { name: 'Add inspector' })).toBeInTheDocument()
    expect(screen.queryByText('to multi-select')).not.toBeInTheDocument()
  })

  it('retries failed first reads without exposing transport text', async () => {
    mockUseDiscoveryOptional.mockReturnValue({
      ...discovery(),
      sources: [],
      surfaceInspectors: [],
      loadError: true,
      refetchDiscovery: mockRefetchDiscovery,
    })
    mockUseOverlayInspectors.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      error: new Error('raw overlay failure'),
      refetch: mockRefetchOverlay,
    })

    renderOverlay()

    expect(screen.getByText('Inspectors are unavailable')).toBeInTheDocument()
    expect(screen.queryByText('raw overlay failure')).not.toBeInTheDocument()
    await userEvent.setup().click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchDiscovery).toHaveBeenCalledOnce()
    expect(mockRefetchOverlay).toHaveBeenCalledOnce()
  })

  it('does not project a partial collection failure as no attached inspectors', () => {
    mockUseDiscoveryOptional.mockReturnValue(collectionDiscovery())
    mockUseOverlayInspectors.mockReturnValue({
      data: { inspectors: [], total: 0 },
      isLoading: false,
      isError: true,
      error: new Error('one attachment failed'),
      refetch: mockRefetchOverlay,
    })

    renderOverlay({
      attachmentId: null,
      attachmentIds: [ATTACHMENT_ID, SECOND_ATTACHMENT_ID],
    })

    expect(screen.getByText('Inspectors are unavailable')).toBeInTheDocument()
    expect(screen.queryByText('No inspectors attached')).not.toBeInTheDocument()
    expect(screen.queryByText('one attachment failed')).not.toBeInTheDocument()
  })

  it('retries only the active tab, or visible panels in grid mode', async () => {
    const user = userEvent.setup()
    runtimeRows = [runtimeRows[0]!, { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' }]
    renderOverlay()
    const firstId = buildRuntimeOverlayInspectorId('runtime-row-1')
    const secondId = buildRuntimeOverlayInspectorId('runtime-row-2')
    await user.click(screen.getByRole('button', { name: 'Retry inspector' }))
    expect(mockRetryInspector.mock.calls).toEqual([[firstId]])
    await user.click(screen.getAllByRole('tab')[1]!)
    await user.click(screen.getByRole('button', { name: 'Retry inspector' }))
    expect(mockRetryInspector.mock.calls).toEqual([[firstId], [secondId]])
    mockRetryInspector.mockClear()
    await user.click(screen.getByRole('button', { name: 'Grid view' }))
    await user.click(screen.getByRole('button', { name: 'Retry visible inspectors' }))
    expect(mockRetryInspector.mock.calls).toEqual([[firstId], [secondId]])
  })

  it('defaults to tabs and preserves panels across tab switches and grid expansion', async () => {
    const user = userEvent.setup()
    runtimeRows = [runtimeRows[0]!, { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' }]
    renderOverlay()
    expect(screen.getByRole('button', { name: 'Tabs view' })).toHaveAttribute('aria-pressed', 'true')
    const firstId = buildRuntimeOverlayInspectorId('runtime-row-1')
    const secondId = buildRuntimeOverlayInspectorId('runtime-row-2')
    const first = screen.getByTestId(`bridge-panel-${firstId}`)
    const second = screen.getByTestId(`bridge-panel-${secondId}`)
    expect(first).toBeVisible()
    expect(second).not.toBeVisible()
    await user.click(screen.getAllByRole('tab')[1]!)
    expect(first).not.toBeVisible()
    expect(second).toBeVisible()
    await user.click(screen.getByRole('button', { name: 'Grid view' }))
    expect(first).toBeVisible()
    expect(second).toBeVisible()
    await user.click(screen.getByRole('button', { name: `Expand ${firstId}` }))
    expect(screen.getAllByRole('tab')[0]).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByTestId(`bridge-panel-${firstId}`)).toBe(first)
    expect(screen.getByTestId(`bridge-panel-${secondId}`)).toBe(second)
    expect(second).not.toBeVisible()
    screen.getAllByRole('tab')[0]!.focus()
    await user.keyboard('{End}')
    expect(screen.getAllByRole('tab')[1]).toHaveFocus()
    expect(second).toBeVisible()
    expect(first).not.toBeVisible()
    await user.keyboard('{Home}')
    expect(screen.getAllByRole('tab')[0]).toHaveFocus()
    expect(first).toBeVisible()
  })

  it('selects the linked Inspector and restores page view for each explicit link', async () => {
    const user = userEvent.setup()
    runtimeRows = [runtimeRows[0]!, { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' }]
    const openRequest = { version: 1, runId: 'run-2', inspector: { id: 'runtime-row-2', attachmentId: ATTACHMENT_ID, runIds: ['run-2', 'run-1'] } }
    const { rerender } = renderOverlay({ runIds: openRequest.inspector.runIds, openRequest })
    expect(screen.getAllByRole('tab')[1]).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('button', { name: 'Tabs view' })).toHaveAttribute('aria-pressed', 'true')
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: buildRuntimeOverlayInspectorId('runtime-row-2'), runIds: ['run-2', 'run-1'],
    }))
    await user.click(screen.getByRole('button', { name: 'Grid view' }))
    rerender(<MemoryRouter><InspectorOverlay labId="lab-1" attachmentId={ATTACHMENT_ID} rightOffset={0} runIds={openRequest.inspector.runIds} openRequest={{ ...openRequest, version: 2 }} /></MemoryRouter>)
    expect(screen.getAllByRole('tab')[1]).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('button', { name: 'Tabs view' })).toHaveAttribute('aria-pressed', 'true')
  })

  it('does not substitute another Inspector when the linked Inspector is unavailable', () => {
    renderOverlay({ openRequest: { version: 1, runId: 'run-1', inspector: { id: 'removed', attachmentId: ATTACHMENT_ID, runIds: ['run-1'] } } })
    expect(screen.getByText('Inspector unavailable')).toBeInTheDocument()
    expect(mockBridgePanel).not.toHaveBeenCalled()
  })

  it('preserves selected tab, layout, and panel identity while hidden', async () => {
    const user = userEvent.setup()
    runtimeRows = [runtimeRows[0]!, { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' }]
    const { rerender } = renderOverlay()
    const setVisible = (visible: boolean) => rerender(
      <MemoryRouter>
        <InspectorOverlay runIds={['run-1']} labId="lab-1" attachmentId={ATTACHMENT_ID} rightOffset={0} visible={visible} />
      </MemoryRouter>,
    )
    const second = screen.getByTestId(`bridge-panel-${buildRuntimeOverlayInspectorId('runtime-row-2')}`)
    await user.click(screen.getAllByRole('tab')[1]!)
    setVisible(false)
    expect(second).not.toBeVisible()
    expect(screen.queryByRole('tab')).not.toBeInTheDocument()
    setVisible(true)
    expect(screen.getAllByRole('tab')[1]).toHaveAttribute('aria-selected', 'true')
    expect(second).toBeVisible()
    await user.click(screen.getByRole('button', { name: 'Grid view' }))
    setVisible(false)
    setVisible(true)
    expect(screen.getByRole('button', { name: 'Grid view' })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByTestId(`bridge-panel-${buildRuntimeOverlayInspectorId('runtime-row-2')}`)).toBe(second)
    expect(second).toBeVisible()
  })

  it('reorders tabs without moving panels or changing the selected inspector', async () => {
    const user = userEvent.setup()
    runtimeRows = [runtimeRows[0]!, { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' }]
    renderOverlay()
    const [firstTab, secondTab] = screen.getAllByRole('tab')
    const panels = screen.getAllByRole('tabpanel', { hidden: true })
    const transfer = { setData: vi.fn(), effectAllowed: '', dropEffect: '' }

    fireEvent.dragStart(firstTab!, { dataTransfer: transfer })
    fireEvent.dragOver(secondTab!, { dataTransfer: transfer })
    fireEvent.drop(secondTab!, { dataTransfer: transfer })
    fireEvent.dragEnd(firstTab!, { dataTransfer: transfer })

    expect(screen.getAllByRole('tab')).toEqual([secondTab, firstTab])
    expect(firstTab).toHaveAttribute('aria-selected', 'true')
    expect(screen.getAllByRole('tabpanel', { hidden: true })).toEqual(panels)
    expect(panels[0]).toBeVisible()
    expect(panels[1]).not.toBeVisible()

    firstTab!.focus()
    await user.keyboard('{ArrowLeft}')
    expect(secondTab).toHaveFocus()
    expect(panels[1]).toBeVisible()
    await user.click(screen.getByRole('button', { name: 'Grid view' }))
    await user.click(screen.getByRole('button', { name: 'Tabs view' }))
    expect(screen.getAllByRole('tab').map((tab) => tab.id)).toEqual([secondTab!.id, firstTab!.id])
    expect(screen.getAllByRole('tabpanel', { hidden: true })).toEqual(panels)
  })

  it('renders same-package rows as independent iframe instances', () => {
    runtimeRows = [
      runtimeRows[0]!,
      {
        ...runtimeRows[0]!,
        id: 'runtime-row-2',
        inputs: { selected: false },
      },
    ]

    renderOverlay()

    expect(screen.getByTestId(
      `bridge-panel-${buildRuntimeOverlayInspectorId('runtime-row-1')}`,
    )).toBeInTheDocument()
    expect(screen.getByTestId(
      `bridge-panel-${buildRuntimeOverlayInspectorId('runtime-row-2')}`,
    )).toBeInTheDocument()
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: buildRuntimeOverlayInspectorId('runtime-row-1'),
      inputs: { selected: true },
    }))
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: buildRuntimeOverlayInspectorId('runtime-row-2'),
      inputs: { selected: false },
    }))
  })

  it('keeps unavailable runtime inspectors removable from the same attachment', async () => {
    const user = userEvent.setup()
    mockUseDiscoveryOptional.mockReturnValue({
      ...discovery(),
      surfaceInspectors: [],
      sources: [],
    })

    renderOverlay()

    const runtimeId = buildRuntimeOverlayInspectorId('runtime-row-1')
    expect(screen.getByTestId(`bridge-panel-${runtimeId}`)).toBeInTheDocument()
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: runtimeId,
      sourceAvailable: false,
    }))
    expect(screen.queryByText(/Some attached inspectors are unavailable/)).not.toBeInTheDocument()
    mockBridgePanel.mock.lastCall?.[0].onRetrySource()
    expect(mockRefetchDiscovery).toHaveBeenCalledOnce()
    expect(mockRefetchOverlay).toHaveBeenCalledOnce()
    await user.click(screen.getByRole('button', { name: `Close ${runtimeId}` }))
    expect(mockDeleteOverlayInspector).toHaveBeenCalledWith({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: ATTACHMENT_ID },
      inspectorId: 'runtime-row-1',
      overlayItemId: buildRuntimeOverlayInspectorId('runtime-row-1'),
    })
  })

  it('keeps available and unavailable inspectors in the same panel layout', () => {
    runtimeRows.push({
      ...runtimeRows[0],
      id: 'runtime-row-2',
      package_name: 'unavailable-inspector',
    })

    renderOverlay()

    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: buildRuntimeOverlayInspectorId('runtime-row-1'),
      sourceAvailable: true,
    }))
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: buildRuntimeOverlayInspectorId('runtime-row-2'),
      sourceAvailable: false,
    }))
    expect(screen.getAllByTestId(/^bridge-panel-/)).toHaveLength(2)
    expect(screen.queryByText(/Some attached inspectors are unavailable/)).not.toBeInTheDocument()
  })

  it('routes a failed discovery build to an attached panel but not the Add catalog', async () => {
    const user = userEvent.setup()
    const failedDiscovery = discovery()
    failedDiscovery.surfaceInspectors[0] = {
      ...failedDiscovery.surfaceInspectors[0],
      build_status: 'failed',
      build_error: 'missing APP placeholder',
    }
    mockUseDiscoveryOptional.mockReturnValue(failedDiscovery)

    renderOverlay()

    const runtimeId = buildRuntimeOverlayInspectorId('runtime-row-1')
    expect(mockBridgePanel).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: runtimeId,
      buildStatus: 'failed',
      buildError: 'missing APP placeholder',
      canClose: true,
    }))
    await user.click(screen.getByRole('button', { name: `Close ${runtimeId}` }))
    expect(mockDeleteOverlayInspector).toHaveBeenCalledWith({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: ATTACHMENT_ID },
      inspectorId: 'runtime-row-1',
      overlayItemId: runtimeId,
    })

    await user.click(screen.getByRole('button', { name: 'Add inspector' }))
    expect(screen.queryByRole('button', { name: 'compare-view' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'metrics' })).toBeInTheDocument()
  })

  it('adds discovered inspectors only to the run attachment', async () => {
    const user = userEvent.setup()
    renderOverlay()

    await user.click(screen.getByRole('button', { name: 'Add inspector' }))
    expect(screen.getByTestId('add-inspector-modal')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'metrics' }))

    expect(screen.getByRole('tab', { name: 'Metrics' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: 'Compare View' })).toHaveAttribute('aria-selected', 'false')

    expect(mockCreateOverlayInspector).toHaveBeenCalledWith({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: ATTACHMENT_ID },
      data: {
        package_name: 'metrics',
        display_name: 'Metrics',
        inputs: {},
      },
    })
  })

  it('keeps an attached package available for another iframe instance', async () => {
    const user = userEvent.setup()
    renderOverlay()

    await user.click(screen.getByRole('button', { name: 'Add inspector' }))
    await user.click(screen.getByRole('button', { name: 'compare-view' }))

    expect(mockCreateOverlayInspector).toHaveBeenCalledWith({
      target: { kind: 'attachment', labId: 'lab-1', attachmentId: ATTACHMENT_ID },
      data: {
        package_name: 'compare-view',
        display_name: 'Compare View',
        inputs: {},
      },
    })
  })

  it('routes collection additions through the discovered inspector attachment', async () => {
    const user = userEvent.setup()
    mockUseDiscoveryOptional.mockReturnValue(collectionDiscovery())

    renderOverlay({
      attachmentId: null,
      attachmentIds: [ATTACHMENT_ID, SECOND_ATTACHMENT_ID],
    })

    expect(mockUseBindDiscoveryTarget).toHaveBeenCalledWith(
      {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: [ATTACHMENT_ID, SECOND_ATTACHMENT_ID],
      },
      { priority: 1 },
    )
    await user.click(screen.getByRole('button', { name: 'Add inspector' }))
    await user.click(screen.getByRole('button', { name: 'timeline' }))

    expect(mockCreateOverlayInspector).toHaveBeenCalledWith({
      target: {
        kind: 'attachment',
        labId: 'lab-1',
        attachmentId: SECOND_ATTACHMENT_ID,
      },
      data: {
        package_name: 'timeline',
        display_name: 'Timeline',
        inputs: {},
      },
    })
  })

  it('routes collection removals through each runtime row attachment', async () => {
    const user = userEvent.setup()
    runtimeRows = [{
      id: 'runtime-row-2',
      package_name: 'missing-package',
      source_id: `attachment:${SECOND_ATTACHMENT_ID}`,
      source_kind: 'attachment',
      workspace_id: SECOND_WORKSPACE_ID,
      attachment_id: SECOND_ATTACHMENT_ID,
      inputs: {},
      display_name: 'Missing package',
      created_at: '2026-04-09T00:00:00Z',
      updated_at: null,
    }]
    mockUseDiscoveryOptional.mockReturnValue(collectionDiscovery())

    renderOverlay({
      attachmentId: null,
      attachmentIds: [ATTACHMENT_ID, SECOND_ATTACHMENT_ID],
    })

    await user.click(screen.getByRole('button', { name: `Close ${buildRuntimeOverlayInspectorId('runtime-row-2')}` }))
    expect(mockDeleteOverlayInspector).toHaveBeenCalledWith({
      target: {
        kind: 'attachment',
        labId: 'lab-1',
        attachmentId: SECOND_ATTACHMENT_ID,
      },
      inspectorId: 'runtime-row-2',
      overlayItemId: buildRuntimeOverlayInspectorId('runtime-row-2'),
    })
  })

  it('centers the add action and shortcut only for an empty single-run overlay', () => {
    runtimeRows = []

    const { rerender } = renderOverlay()

    expect(screen.getByRole('button', { name: 'Attach inspector' })).toBeInTheDocument()
    expect(screen.getByText('to multi-select')).toBeInTheDocument()

    rerender(
      <MemoryRouter>
        <InspectorOverlay
          runIds={['run-1', 'run-2']}
          labId="lab-1"
          attachmentId={ATTACHMENT_ID}
          rightOffset={0}
        />
      </MemoryRouter>,
    )

    expect(screen.queryByText('to multi-select')).not.toBeInTheDocument()
  })

  it('renders terminal states for unresolved and resolved-empty sources', () => {
    runtimeRows = []

    const { rerender } = renderOverlay({ attachmentId: null })
    expect(screen.getByText('Inspector source unavailable')).toBeInTheDocument()
    expect(screen.queryByText('Loading inspectors...')).not.toBeInTheDocument()

    rerender(
      <MemoryRouter>
        <InspectorOverlay
          runIds={['run-1']}
          labId="lab-1"
          attachmentId={null}
          attachmentIds={[]}
          rightOffset={0}
        />
      </MemoryRouter>,
    )

    expect(screen.getByText('No attachment sources')).toBeInTheDocument()
    expect(screen.queryByText('Loading inspectors...')).not.toBeInTheDocument()
  })

  it('persists layout, selected tab, and tab order across remounts and applies tab order in grid view', async () => {
    const user = userEvent.setup()
    runtimeRows = [
      runtimeRows[0]!,
      { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' },
      { ...runtimeRows[0]!, id: 'runtime-row-3', display_name: 'Third inspector' },
    ]
    const firstId = buildRuntimeOverlayInspectorId('runtime-row-1')
    const secondId = buildRuntimeOverlayInspectorId('runtime-row-2')
    const thirdId = buildRuntimeOverlayInspectorId('runtime-row-3')
    const transfer = { setData: vi.fn(), effectAllowed: '', dropEffect: '' }

    const firstRender = renderOverlay()
    const [tab1, tab2, tab3] = screen.getAllByRole('tab')
    // Drag third tab to the front -> [third, first, second]
    fireEvent.dragStart(tab3!, { dataTransfer: transfer })
    fireEvent.dragOver(tab1!, { dataTransfer: transfer })
    fireEvent.drop(tab1!, { dataTransfer: transfer })
    fireEvent.dragEnd(tab3!, { dataTransfer: transfer })

    await user.click(tab2!)
    await user.click(screen.getByRole('button', { name: 'Grid view' }))

    // Grid tiles keep DOM order (no iframe reload) while reflecting tab order via CSS order.
    const tile1 = document.getElementById(`inspector-page-${firstId}`)
    const tile2 = document.getElementById(`inspector-page-${secondId}`)
    const tile3 = document.getElementById(`inspector-page-${thirdId}`)
    expect(tile3?.style.order).toBe('0')
    expect(tile1?.style.order).toBe('1')
    expect(tile2?.style.order).toBe('2')

    firstRender.unmount()

    renderOverlay()
    expect(screen.getByRole('button', { name: 'Grid view' })).toHaveAttribute('aria-pressed', 'true')
    await user.click(screen.getByRole('button', { name: 'Tabs view' }))
    expect(screen.getAllByRole('tab').map((tab) => tab.id)).toEqual([
      `inspector-tab-${thirdId}`,
      `inspector-tab-${firstId}`,
      `inspector-tab-${secondId}`,
    ])
    expect(screen.getByRole('tab', { name: 'Second inspector' })).toHaveAttribute('aria-selected', 'true')
  })

  it('selects the adjacent tab in rearranged order when removing the active inspector', async () => {
    const user = userEvent.setup()
    runtimeRows = [
      runtimeRows[0]!,
      { ...runtimeRows[0]!, id: 'runtime-row-2', display_name: 'Second inspector' },
      { ...runtimeRows[0]!, id: 'runtime-row-3', display_name: 'Third inspector' },
    ]
    mockDeleteOverlayInspector.mockImplementation(async ({ inspectorId }) => {
      runtimeRows = runtimeRows.filter((row) => row.id !== inspectorId)
    })
    const transfer = { setData: vi.fn(), effectAllowed: '', dropEffect: '' }

    const { rerender } = renderOverlay()
    const [tab1, tab2, tab3] = screen.getAllByRole('tab')
    // Reorder to [third, second, first]
    fireEvent.dragStart(tab3!, { dataTransfer: transfer })
    fireEvent.dragOver(tab1!, { dataTransfer: transfer })
    fireEvent.drop(tab1!, { dataTransfer: transfer })
    fireEvent.dragEnd(tab3!, { dataTransfer: transfer })
    fireEvent.dragStart(tab2!, { dataTransfer: transfer })
    fireEvent.dragOver(tab1!, { dataTransfer: transfer })
    fireEvent.drop(tab1!, { dataTransfer: transfer })
    fireEvent.dragEnd(tab2!, { dataTransfer: transfer })

    await user.click(screen.getByRole('tab', { name: 'Third inspector' }))
    await user.click(screen.getByRole('button', { name: 'Remove Third inspector' }))

    rerender(
      <MemoryRouter>
        <InspectorOverlay
          runIds={['run-1']}
          labId="lab-1"
          attachmentId={ATTACHMENT_ID}
          rightOffset={0}
        />
      </MemoryRouter>,
    )

    expect(screen.getByRole('tab', { name: 'Second inspector' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: 'Compare View' })).toHaveAttribute('aria-selected', 'false')
  })

  it('waits for remaining attachment queries instead of jumping initial selection during partial load', () => {
    const firstRow = runtimeRows[0]!
    const secondRow: OverlayInspectorRuntimeRow = {
      ...firstRow,
      id: 'runtime-row-2',
      package_name: 'timeline',
      display_name: 'Timeline',
      source_id: `attachment:${SECOND_ATTACHMENT_ID}`,
      workspace_id: SECOND_WORKSPACE_ID,
      attachment_id: SECOND_ATTACHMENT_ID,
    }
    mockUseDiscoveryOptional.mockReturnValue(collectionDiscovery())
    // Simulate second attachment resolving while first attachment is still loading.
    mockUseOverlayInspectors.mockReturnValue({
      data: { inspectors: [secondRow], total: 1 },
      isLoading: true,
      isError: false,
      error: null,
      refetch: mockRefetchOverlay,
    })

    const { rerender } = renderOverlay({
      attachmentId: null,
      attachmentIds: [ATTACHMENT_ID, SECOND_ATTACHMENT_ID],
    })

    expect(screen.getByRole('status', { name: 'Loading inspectors' })).toBeInTheDocument()
    expect(mockBridgePanel).not.toHaveBeenCalled()

    // Now both attachments have resolved in canonical attachment order.
    mockUseOverlayInspectors.mockReturnValue({
      data: { inspectors: [firstRow, secondRow], total: 2 },
      isLoading: false,
      isError: false,
      error: null,
      refetch: mockRefetchOverlay,
    })

    rerender(
      <MemoryRouter>
        <InspectorOverlay
          runIds={['run-1']}
          labId="lab-1"
          attachmentId={null}
          attachmentIds={[ATTACHMENT_ID, SECOND_ATTACHMENT_ID]}
          rightOffset={0}
        />
      </MemoryRouter>,
    )

    expect(screen.getByRole('tab', { name: 'Compare View' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tab', { name: 'Timeline' })).toHaveAttribute('aria-selected', 'false')
  })

})
