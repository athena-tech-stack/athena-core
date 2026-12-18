import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { RunProfilesSection } from '../RunProfilesSection'

const useRunsMock = vi.fn()
const useRunProfilesMock = vi.fn()
const useRunProfileMock = vi.fn()
const useCreateFromRunMock = vi.fn()
const useDeleteProfileMock = vi.fn()
const refetchProfilesMock = vi.fn()

vi.mock('@/api/hooks', () => ({
  useRuns: (...args: unknown[]) => useRunsMock(...args),
}))

vi.mock('@/api/hooks/compute', () => ({
  useRunProfiles: (...args: unknown[]) => useRunProfilesMock(...args),
  useRunProfile: (...args: unknown[]) => useRunProfileMock(...args),
  useCreateRunProfileFromRun: (...args: unknown[]) =>
    useCreateFromRunMock(...args),
  useDeleteRunProfile: (...args: unknown[]) => useDeleteProfileMock(...args),
}))

describe('RunProfilesSection', () => {
  beforeEach(() => {
    useRunProfilesMock.mockReturnValue({
      data: { profiles: [] },
      isLoading: false,
      isError: false,
      refetch: refetchProfilesMock,
    })
    useRunProfileMock.mockReturnValue({ data: null, isLoading: false, isError: false })
    useRunsMock.mockReturnValue({
      data: { pages: [{ runs: [] }] },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    useCreateFromRunMock.mockReturnValue({
      mutate: vi.fn(),
      isPending: false,
      isError: false,
    })
    useDeleteProfileMock.mockReturnValue({
      mutate: vi.fn(),
      isPending: false,
    })
  })

  afterEach(() => {
    vi.clearAllMocks()
  })

  it('uses the runner-style empty panel', () => {
    render(<RunProfilesSection labId="lab-1" />)

    expect(screen.getByText('No run profiles configured.')).toBeInTheDocument()
    expect(
      screen.getByRole('button', { name: 'Create profile' }),
    ).toBeInTheDocument()
  })

  it('shows the shared loading treatment before the first snapshot', () => {
    useRunProfilesMock.mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: refetchProfilesMock,
    })
    render(<RunProfilesSection labId="lab-1" />)

    expect(screen.getByRole('status', { name: 'Loading run profiles' })).toBeInTheDocument()
    expect(screen.queryByText('Loading run profiles…')).not.toBeInTheDocument()
    expect(screen.queryByText('No run profiles configured.')).not.toBeInTheDocument()
  })

  it('shows a retryable error instead of the empty state when loading fails', () => {
    useRunProfilesMock.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch: refetchProfilesMock,
    })
    render(<RunProfilesSection labId="lab-1" />)

    expect(screen.getByRole('alert')).toHaveTextContent(
      'Unable to load run profiles.',
    )
    expect(screen.queryByText('No run profiles configured.')).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetchProfilesMock).toHaveBeenCalledTimes(1)
  })

  it('keeps the run picker unselectable when there are no runs', () => {
    render(<RunProfilesSection labId="lab-1" />)

    fireEvent.click(screen.getByRole('button', { name: 'Create profile' }))

    expect(
      screen.getByRole('dialog', { name: 'Create profile' }),
    ).toBeInTheDocument()
    const runSelect = screen.getByRole('button', { name: 'Run' })
    expect(runSelect).toBeDisabled()
    expect(runSelect).toHaveTextContent('No runs')
    expect(screen.queryByText('OR')).not.toBeInTheDocument()
    expect(screen.queryByText('profiles add', { exact: false })).not.toBeInTheDocument()
  })

  it('uses canonical named and unnamed run labels in the profile picker', async () => {
    useRunsMock.mockReturnValue({
      data: {
        pages: [{
          runs: [
            { id: 'run-50', run_number: 50, name: '  Evaluation  ' },
            { id: 'run-51', run_number: 51, name: '   ' },
          ],
        }],
      },
    })
    render(<RunProfilesSection labId="lab-1" />)

    fireEvent.click(screen.getByRole('button', { name: 'Create profile' }))
    const runSelect = screen.getByRole('button', { name: 'Run' })
    expect(runSelect).toHaveTextContent('#50 · Evaluation')

    fireEvent.click(runSelect)
    expect(await screen.findByRole('option', { name: '#51 · Run' })).toBeInTheDocument()
  })

  it('does not project a failed run read as an empty source-run picker', () => {
    const refetch = vi.fn()
    useRunsMock.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    })
    render(<RunProfilesSection labId="lab-1" />)

    fireEvent.click(screen.getByRole('button', { name: 'Create profile' }))

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load runs.')
    expect(screen.queryByRole('button', { name: 'Run' })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetch).toHaveBeenCalledOnce()
  })

  it('renders the server-owned canonical profile document', () => {
    useRunProfilesMock.mockReturnValue({
      data: {
        profiles: [{
          id: 'profile-1',
          name: 'lab-default-profile',
          created_at: '2026-08-25T17:00:00Z',
        }],
      },
      isLoading: false,
      isError: false,
      refetch: refetchProfilesMock,
    })
    useRunProfileMock.mockReturnValue({
      data: {
        id: 'profile-1',
        name: 'lab-default-profile',
        read_only_yaml:
          '"execution":\n  "defaults":\n    "pool_ref":\n      "scope": "lab"\n      "name": "default"\n',
      },
      isLoading: false,
    })

    render(<RunProfilesSection labId="lab-1" />)
    const createdAt = screen.getByText('Created Aug 25, 2026')
    expect(createdAt).toHaveAttribute(
      'datetime',
      '2026-08-25T17:00:00Z',
    )
    expect(createdAt).toHaveClass('font-mono')
    fireEvent.click(screen.getByRole('button', { name: 'View YAML' }))

    expect(screen.getByText(/"scope": "lab"/)).toBeInTheDocument()
    expect(screen.queryByText(/COMPUTE_POOL_SCOPE_LAB/)).not.toBeInTheDocument()
  })
})
