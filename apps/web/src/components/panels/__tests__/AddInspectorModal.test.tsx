import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import AddInspectorModal from '../AddInspectorModal'

describe('AddInspectorModal', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('treats same package names from different sources as distinct selections', async () => {
    const user = userEvent.setup()
    const onClose = vi.fn()
    const onSelect = vi.fn()

    render(
      <MemoryRouter>
        <AddInspectorModal
          open
          inspectors={[
            {
              catalogKey: 'attachment:33333333-3333-3333-3333-333333333333:metrics',
              packageName: 'metrics',
              displayName: 'Metrics',
              description: 'Repo A inspector',
              sourceId: 'attachment:33333333-3333-3333-3333-333333333333',
              sourceKind: 'attachment',
              workspaceId: '11111111-1111-1111-1111-111111111111',
              workspaceName: 'Repo A',
              repoUrl: 'https://github.com/test/33333333-3333-3333-3333-333333333333.git',
              sessionId: '55555555-5555-5555-5555-555555555555',
              attachmentId: '33333333-3333-3333-3333-333333333333',
              sourceLabel: 'Repo A',
            },
            {
              catalogKey: 'attachment:44444444-4444-4444-4444-444444444444:metrics',
              packageName: 'metrics',
              displayName: 'Metrics',
              description: 'Repo B inspector',
              sourceId: 'attachment:44444444-4444-4444-4444-444444444444',
              sourceKind: 'attachment',
              workspaceId: 'workspace-b',
              workspaceName: 'Repo B',
              repoUrl: 'https://github.com/test/44444444-4444-4444-4444-444444444444.git',
              sessionId: '55555555-5555-5555-5555-555555555555',
              attachmentId: '44444444-4444-4444-4444-444444444444',
              sourceLabel: 'Repo B',
            },
          ]}
          onClose={onClose}
          onSelect={onSelect}
          runCount={1}
        />
      </MemoryRouter>,
    )

    expect(screen.getByText('Repo A')).toBeInTheDocument()
    expect(screen.getByText('Repo B')).toBeInTheDocument()

    await user.click(screen.getByTestId('inspector-option-attachment:33333333-3333-3333-3333-333333333333:metrics'))
    await user.click(screen.getByTestId('inspector-option-attachment:44444444-4444-4444-4444-444444444444:metrics'))
    await user.click(screen.getByRole('button', { name: /Add Inspectors \(2\)/ }))

    expect(onSelect).toHaveBeenCalledTimes(2)
    expect(onSelect.mock.calls[0][0].catalogKey).toBe('attachment:33333333-3333-3333-3333-333333333333:metrics')
    expect(onSelect.mock.calls[1][0].catalogKey).toBe('attachment:44444444-4444-4444-4444-444444444444:metrics')
    expect(onClose).toHaveBeenCalledTimes(1)
  })

  it('disables single-run-only inspectors when multiple runs are selected', async () => {
    render(
      <MemoryRouter>
        <AddInspectorModal
          open
          inspectors={[
            {
              catalogKey: 'attachment:11111111-1111-1111-1111-111111111111:metrics',
              packageName: 'metrics',
              displayName: 'Metrics',
              description: 'Single-run inspector',
              workspaceId: '11111111-1111-1111-1111-111111111111',
              sourceId: 'attachment:11111111-1111-1111-1111-111111111111',
              sourceKind: 'attachment',
              attachmentId: '11111111-1111-1111-1111-111111111111',
              sourceLabel: 'Repo A',
              multiRun: false,
            },
          ]}
          onClose={() => {}}
          onSelect={() => {}}
          runCount={2}
        />
      </MemoryRouter>,
    )

    expect(screen.getByTitle('This inspector only works with a single run')).toBeDisabled()
  })

  it('shows the empty state when no inspectors are available', () => {
    render(
      <MemoryRouter>
        <AddInspectorModal
          open
          inspectors={[]}
          onClose={() => {}}
          onSelect={() => {}}
        />
      </MemoryRouter>,
    )

    expect(screen.getByText('No attachable inspectors found')).toBeInTheDocument()
  })

  it('retries a catalog read without closing the picker', async () => {
    const user = userEvent.setup()
    const onRetry = vi.fn()
    const onClose = vi.fn()
    render(<AddInspectorModal inspectors={[]} error="The inspector catalog could not be loaded." onRetry={onRetry} onClose={onClose} onSelect={vi.fn()} />)

    await user.click(screen.getByRole('button', { name: 'Retry' }))

    expect(onRetry).toHaveBeenCalledOnce()
    expect(onClose).not.toHaveBeenCalled()
    expect(screen.getByRole('dialog', { name: 'Add Inspector' })).toBeInTheDocument()
  })

  it('uses the canonical compact dialog footer buttons', () => {
    render(
      <MemoryRouter>
        <AddInspectorModal
          open
          inspectors={[]}
          onClose={() => {}}
          onSelect={() => {}}
        />
      </MemoryRouter>,
    )

    expect(screen.getByRole('button', { name: 'Cancel' })).toHaveClass('btn-sm')
    expect(screen.getByRole('button', { name: 'Add Inspector' })).toHaveClass('btn-sm')
  })
})
