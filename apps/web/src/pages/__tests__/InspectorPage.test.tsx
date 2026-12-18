import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'

import InspectorPage from '../InspectorPage'
import { buildRuntimeOverlayInspectorId } from '@/utils/overlayInspectorId'

const mockSetActiveRunIds = vi.fn()
const mockUseBindDiscoveryTarget = vi.fn()
const mockUseDiscovery = vi.fn()
const mockUseInspectorIframe = vi.fn()
const mockUseOverlayInspectors = vi.fn()
const mockRefetchDiscovery = vi.fn()
const mockRefetchOverlay = vi.fn()

vi.mock('@/api/hooks', () => ({
  useOverlayInspectors: (target: unknown) => mockUseOverlayInspectors(target),
}))

vi.mock('@/context/RealTimeContext', () => ({
  RealTimeProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
  useRealTime: () => ({ setActiveRunIds: mockSetActiveRunIds }),
}))

vi.mock('@/context/DiscoveryContext', () => ({
  useDiscovery: () => mockUseDiscovery(),
  useBindDiscoveryTarget: (target: unknown) => mockUseBindDiscoveryTarget(target),
}))

vi.mock('@/components/inspectors/InspectorIframe', () => ({
  useInspectorIframe: (props: unknown) => mockUseInspectorIframe(props),
}))

vi.mock('@/components/AppShellHeader', () => ({
  default: () => <div data-testid="page-header">Header</div>,
}))

function renderInspectorPage(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route path="/app/labs/:labId/inspectors/:inspectorId" element={<InspectorPage />} />
      </Routes>
    </MemoryRouter>,
  )
}

function baseDiscovery() {
  return {
    isLoading: false,
    loadError: false,
    errors: [],
    refetchDiscovery: mockRefetchDiscovery,
    sources: [
      {
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        source_kind: 'attachment',
        workspace_id: '11111111-1111-1111-1111-111111111111',
        workspace_name: 'Repo A',
        repo_url: null,
        attachment_id: '33333333-3333-3333-3333-333333333333',
      },
    ],
    surfaceInspectors: [
      {
        name: 'image-gallery',
        display_name: 'Image Gallery',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        source_kind: 'attachment',
        workspace_id: '11111111-1111-1111-1111-111111111111',
        workspace_name: 'Repo A',
        attachment_id: '33333333-3333-3333-3333-333333333333',
      },
    ],
  }
}

describe('InspectorPage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    document.title = 'Original Title'
    mockUseDiscovery.mockReturnValue(baseDiscovery())
    mockUseInspectorIframe.mockReturnValue({
      isReady: true,
      hasError: false,
      element: <div data-testid="inspector-iframe">iframe</div>,
      sessionBootstrap: null,
      sessionError: null,
      sessionLoading: false,
    })
    mockUseOverlayInspectors.mockImplementation((target: unknown) => (
      target && typeof target === 'object' && (target as { kind?: string }).kind === 'attachment'
        ? {
          data: {
            inspectors: [
              {
                id: 'row-1',
                package_name: 'image-gallery',
                source_id: 'attachment:33333333-3333-3333-3333-333333333333',
                source_kind: 'attachment',
                workspace_id: '11111111-1111-1111-1111-111111111111',
                attachment_id: '33333333-3333-3333-3333-333333333333',
                inputs: { filter: 'samples' },
                display_name: 'Image Gallery',
                created_at: '2026-04-09T00:00:00Z',
                updated_at: null,
              },
            ],
            total: 1,
          },
          isLoading: false,
          isError: false,
          error: null,
          refetch: mockRefetchOverlay,
        }
        : {
          data: { inspectors: [], total: 0 },
          isLoading: false,
          isError: false,
          error: null,
          refetch: mockRefetchOverlay,
        }
    ))
  })

  afterEach(() => {
    document.title = 'AthenaLabs'
  })

  it('hydrates a runtime standalone tab from the attachment overlay surface', () => {
    const overlayId = buildRuntimeOverlayInspectorId('row-1')

    renderInspectorPage(
      `/app/labs/lab-1/inspectors/${overlayId}?runIds=run-1&attachmentId=33333333-3333-3333-3333-333333333333`,
    )

    expect(screen.getByTestId('page-header')).toBeInTheDocument()
    expect(screen.getByTestId('inspector-iframe')).toBeInTheDocument()
    const dialog = screen.getByRole('region', { name: 'Image Gallery' })
    expect(dialog).not.toHaveAttribute('aria-modal')
    expect(dialog).toHaveClass('!rounded-xl')
    expect(dialog.parentElement).not.toHaveClass('bg-black/60')
    expect(mockUseInspectorIframe).toHaveBeenCalledWith(expect.objectContaining({
      inspectorId: overlayId,
      packageName: 'image-gallery',
      runIds: ['run-1'],
      inputs: { filter: 'samples' },
      attachmentId: '33333333-3333-3333-3333-333333333333',
    }))
    expect(mockUseOverlayInspectors).toHaveBeenCalledWith({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: '33333333-3333-3333-3333-333333333333',
    })
    expect(mockUseBindDiscoveryTarget).toHaveBeenCalledWith({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: '33333333-3333-3333-3333-333333333333',
    })
    expect(mockSetActiveRunIds).toHaveBeenCalledWith(['run-1'])
    expect(document.title).toBe('Image Gallery · AthenaLabs')
  })

  it('shows the canonical discovery build error in a standalone tab', () => {
    const discovery = baseDiscovery()
    discovery.surfaceInspectors[0] = {
      ...discovery.surfaceInspectors[0],
      build_status: 'failed',
      build_error: 'missing APP placeholder',
    }
    mockUseDiscovery.mockReturnValue(discovery)
    const overlayId = buildRuntimeOverlayInspectorId('row-1')

    renderInspectorPage(
      `/app/labs/lab-1/inspectors/${overlayId}?runIds=run-1&attachmentId=33333333-3333-3333-3333-333333333333`,
    )

    expect(mockUseInspectorIframe).toHaveBeenCalledWith(expect.objectContaining({ buildStatus: 'failed', buildError: 'missing APP placeholder' }))
    expect(mockUseInspectorIframe.mock.lastCall?.[0].recordDiagnostics).not.toBe(true)
  })

  it('retries first-load reads instead of projecting a missing inspector', () => {
    mockUseDiscovery.mockReturnValue({
      ...baseDiscovery(),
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
    const overlayId = buildRuntimeOverlayInspectorId('row-1')

    renderInspectorPage(
      `/app/labs/lab-1/inspectors/${overlayId}?runIds=run-1&attachmentId=33333333-3333-3333-3333-333333333333`,
    )

    expect(screen.getByText('Inspector unavailable')).toBeInTheDocument()
    expect(screen.queryByText('Inspector not found')).not.toBeInTheDocument()
    expect(screen.queryByText(/raw .* failure/)).not.toBeInTheDocument()
    screen.getByRole('button', { name: 'Retry' }).click()
    expect(mockRefetchDiscovery).toHaveBeenCalledOnce()
    expect(mockRefetchOverlay).toHaveBeenCalledOnce()
  })

  it('shows a centered spinner while the inspector surface is loading', () => {
    mockUseOverlayInspectors.mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      error: null,
      refetch: mockRefetchOverlay,
    })
    const overlayId = buildRuntimeOverlayInspectorId('row-1')

    renderInspectorPage(
      `/app/labs/lab-1/inspectors/${overlayId}?runIds=run-1&attachmentId=33333333-3333-3333-3333-333333333333`,
    )

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading inspector...')).not.toBeInTheDocument()
    expect(screen.queryByText('Inspector not found')).not.toBeInTheDocument()
  })

  it.each([false, true])('keeps an unavailable inspector in its shell while discovery refreshes or fails (%s)', (loadError) => {
    mockUseDiscovery.mockReturnValue({
      ...baseDiscovery(),
      isLoading: true,
      surfaceInspectors: [],
      loadError,
    })
    const overlayId = buildRuntimeOverlayInspectorId('row-1')

    renderInspectorPage(
      `/app/labs/lab-1/inspectors/${overlayId}?runIds=run-1&attachmentId=33333333-3333-3333-3333-333333333333`,
    )

    expect(screen.getByRole('region', { name: 'Image Gallery' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Close window' })).toBeInTheDocument()
    expect(mockUseInspectorIframe).toHaveBeenCalledWith(expect.objectContaining({
      sourceAvailable: false,
    }))
    mockUseInspectorIframe.mock.lastCall?.[0].onRetrySource()
    expect(mockRefetchDiscovery).toHaveBeenCalledOnce()
    expect(mockRefetchOverlay).toHaveBeenCalledOnce()
    expect(screen.queryByRole('status', { name: 'Loading' })).not.toBeInTheDocument()
  })

})
