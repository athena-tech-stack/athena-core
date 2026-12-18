import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { ComputeIdentitiesSection } from '../ComputeIdentitiesSection'
import { WEB_MODAL_EXIT_DURATION_MS } from '../../ui/useModalPresence'
import type {
  ComputeEndpoint,
  ComputeEndpointBackend,
  ComputeIdentity,
  ComputePool,
} from '@/types'

const useComputeIdentitiesMock = vi.fn()
const identitiesRefetchMock = vi.fn()
const createMutateMock = vi.fn()
const createResetMock = vi.fn()
const useCreateComputeIdentityMock = vi.fn()
const createPoolMutateAsyncMock = vi.fn()
const createPoolResetMock = vi.fn()
const useCreateComputePoolMock = vi.fn()
const revokeMutateMock = vi.fn()
const revokeMutateAsyncMock = vi.fn()
const useRevokeComputeIdentityMock = vi.fn()
const rotateMutateMock = vi.fn()
const rotateResetMock = vi.fn()
const useRotateComputeIdentityTokenMock = vi.fn()
const useAuthConfigMock = vi.fn(() => ({
  data: { public_server_url: 'https://athena.example.test' } as { public_server_url: string } | undefined,
  isError: false,
  refetch: vi.fn(),
}))

vi.mock('@/api/hooks/auth', () => ({
  useAuthConfig: () => useAuthConfigMock(),
}))

vi.mock('@/api/hooks/compute', () => ({
  useComputeIdentities: (...args: unknown[]) => useComputeIdentitiesMock(...args),
  useCreateComputeIdentity: (...args: unknown[]) => useCreateComputeIdentityMock(...args),
  useCreateComputePool: (...args: unknown[]) => useCreateComputePoolMock(...args),
  useRevokeComputeIdentity: (...args: unknown[]) => useRevokeComputeIdentityMock(...args),
  useRotateComputeIdentityToken: (...args: unknown[]) => useRotateComputeIdentityTokenMock(...args),
}))

function buildIdentity(overrides: Partial<ComputeIdentity> = {}): ComputeIdentity {
  return {
    id: 'identity-1',
    compute_pool_id: 'pool-1',
    created_by_user_id: 'user-1',
    owner_user_id: 'user-1',
    permissions: { can_rotate_token: true, can_revoke: true },
    name: 'gpu-box',
    status: 'active',
    daemon_enabled: true,
    allowed_backends: ['docker', 'kubernetes'],
    metadata: {},
    revoked_at: null,
    created_at: new Date().toISOString(),
    token: null,
    ...overrides,
  }
}

function buildBackend(
  overrides: Partial<ComputeEndpointBackend> = {},
): ComputeEndpointBackend {
  return {
    id: 'backend-1',
    backend: 'docker',
    status: 'live',
    limit: null,
    active_count: 0,
    running_attempts: [],
    ...overrides,
  }
}

function buildEndpoint(overrides: Partial<ComputeEndpoint> = {}): ComputeEndpoint {
  return {
    id: 'endpoint-1',
    lab_id: 'lab-1',
    pool_id: 'pool-1',
    compute_identity_id: 'identity-1',
    compute_identity_name: 'gpu-box',
    enrolled_by_user_id: null,
    kind: 'runner',
    name: 'gpu-runner',
    status: 'live',
    limit: 2,
    active_count: 0,
    claim_budget: 2,
    connection_generation: 1,
    last_heartbeat_at: new Date().toISOString(),
    created_at: new Date().toISOString(),
    backends: [buildBackend()],
    running_attempts: [],
    ...overrides,
  }
}

function buildPool(overrides: Partial<ComputePool> = {}): ComputePool {
  return {
    id: 'pool-1',
    scope: 'personal',
    name: 'default',
    owner_user_id: 'user-1',
    connected_authoring_daemon_count: 0,
    status: 'live',
    slots: { limit: 4, claim_budget: 2, active_count: 2 },
    waiting_count: 0,
    endpoints: [buildEndpoint()],
    ...overrides,
  }
}

function mockIdentities(identities: ComputeIdentity[]) {
  useComputeIdentitiesMock.mockReturnValue({
    data: { identities, total: identities.length, permissions: { can_create_identity: true } },
    isLoading: false,
    isError: false,
    refetch: identitiesRefetchMock,
  })
}

function mockCreateMutation(overrides: Record<string, unknown> = {}) {
  useCreateComputeIdentityMock.mockReturnValue({
    mutate: createMutateMock,
    reset: createResetMock,
    isPending: false,
    isError: false,
    data: undefined,
    ...overrides,
  })
}

function mockCreatePoolMutation(overrides: Record<string, unknown> = {}) {
  useCreateComputePoolMock.mockReturnValue({
    mutateAsync: createPoolMutateAsyncMock,
    reset: createPoolResetMock,
    isPending: false,
    isError: false,
    ...overrides,
  })
}

function mockRevokeMutation(overrides: Record<string, unknown> = {}) {
  useRevokeComputeIdentityMock.mockReturnValue({
    mutate: revokeMutateMock,
    mutateAsync: revokeMutateAsyncMock,
    isPending: false,
    isError: false,
    ...overrides,
  })
}

function mockRotateMutation(overrides: Record<string, unknown> = {}) {
  useRotateComputeIdentityTokenMock.mockReturnValue({
    mutate: rotateMutateMock,
    reset: rotateResetMock,
    isPending: false,
    isError: false,
    data: undefined,
    ...overrides,
  })
}

function sectionElement(
  pools: ComputePool[] = [buildPool()],
  selectedIdentityId: string | null = null,
  onSelectIdentity?: (identityId: string) => void,
) {
  return (
    <ComputeIdentitiesSection
      labId="lab-1"
      pools={pools}
      selectedIdentityId={selectedIdentityId}
      onSelectIdentity={onSelectIdentity}
    />
  )
}

function renderSection(
  pools: ComputePool[] = [buildPool()],
  selectedIdentityId: string | null = null,
  onSelectIdentity?: (identityId: string) => void,
) {
  return render(sectionElement(pools, selectedIdentityId, onSelectIdentity))
}

function renderedCommands(): string[] {
  return Array.from(document.querySelectorAll('pre code')).map((element) => (
    element.textContent ?? ''
  ))
}

describe('ComputeIdentitiesSection', () => {
  beforeEach(() => {
    mockIdentities([buildIdentity()])
    mockCreateMutation()
    mockCreatePoolMutation()
    mockRevokeMutation()
    mockRotateMutation()
  })

  afterEach(() => {
    vi.clearAllMocks()
  })

  it('uses server permissions for identity actions', () => {
    mockIdentities([buildIdentity({ permissions: { can_rotate_token: false, can_revoke: false } })])
    const { rerender } = render(<ComputeIdentitiesSection labId="lab-1" pools={[buildPool()]} />)
    expect(screen.queryByRole('button', { name: 'Rotate token for gpu-box' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Enroll endpoint with gpu-box' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Revoke compute identity gpu-box' })).not.toBeInTheDocument()
    mockIdentities([buildIdentity({ permissions: { can_rotate_token: true, can_revoke: true } })])
    rerender(<ComputeIdentitiesSection labId="lab-1" pools={[buildPool()]} />)
    expect(screen.getByRole('button', { name: 'Rotate token for gpu-box' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Revoke compute identity gpu-box' })).toBeInTheDocument()
  })

  it('keeps the section shell visible during the first load', () => {
    useComputeIdentitiesMock.mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: identitiesRefetchMock,
    })

    renderSection()

    expect(screen.getByRole('heading', { name: 'Compute identities' })).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Loading compute identities' })).toBeInTheDocument()
    expect(screen.queryByText('Loading compute identities…')).not.toBeInTheDocument()
    expect(screen.queryByText('No compute identities configured.')).not.toBeInTheDocument()
  })

  it('shows a retryable error instead of an empty state when the first load fails', () => {
    useComputeIdentitiesMock.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch: identitiesRefetchMock,
    })

    renderSection()

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load compute identities.')
    expect(screen.queryByText('No compute identities configured.')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(identitiesRefetchMock).toHaveBeenCalledTimes(1)
  })

  it('presents durable identities separately from live endpoints', () => {
    renderSection()

    expect(screen.getByText('Compute identities')).toBeInTheDocument()
    expect(
      screen.getByText('Your private credentials for enrolling endpoints into a compute pool.'),
    ).toBeInTheDocument()
    expect(screen.getByText('gpu-box')).toHaveClass('font-mono')
    expect(screen.getByText('personal / default · daemon · docker · kubernetes · 1 live')).toHaveClass('font-mono')
    expect(screen.getByRole('button', { name: 'Select compute identity gpu-box' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Enroll endpoint with gpu-box' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Rotate token for gpu-box' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Revoke compute identity gpu-box' })).toBeInTheDocument()
  })

  it('counts endpoints once even when each endpoint has multiple backend rows', () => {
    renderSection([
      buildPool({
        endpoints: [
          buildEndpoint({
            id: 'endpoint-1',
            backends: [
              buildBackend({ id: 'backend-docker' }),
              buildBackend({ id: 'backend-k8s', backend: 'kubernetes' }),
            ],
          }),
          buildEndpoint({
            id: 'endpoint-2',
            status: 'disconnected',
            backends: [buildBackend({ id: 'backend-process', backend: 'process' })],
          }),
        ],
      }),
    ])

    expect(screen.getByRole('button', { name: 'Select compute identity gpu-box' })).toHaveTextContent('1 live')
  })

  it('shows daemon and runner commands for an identity with both capabilities', () => {
    renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Enroll endpoint with gpu-box' }))

    expect(screen.getByRole('dialog', { name: 'Enroll with gpu-box' })).toBeInTheDocument()
    expect(renderedCommands()).toEqual([
      'athena sync \\\n'
        + '  --server https://athena.example.test \\\n'
        + "  --compute-token '<compute_token>'",
      'athena runner start \\\n'
        + '  --server https://athena.example.test \\\n'
        + "  --compute-token '<compute_token>' \\\n"
        + '  --backend docker \\\n'
        + '  --backend kubernetes \\\n'
        + '  --limit 1',
    ])
  })

  it.each([false, true])('withholds enrollment commands without the canonical server (error=%s)', (isError) => {
    useAuthConfigMock.mockReturnValueOnce({ data: undefined, isError, refetch: vi.fn() })
    renderSection()
    fireEvent.click(screen.getByRole('button', { name: 'Enroll endpoint with gpu-box' }))
    expect(renderedCommands()).toEqual([])
    expect(isError
      ? screen.getByText('Unable to load enrollment commands.')
      : screen.getByRole('status', { name: 'Loading enrollment commands' }))
      .toBeInTheDocument()
  })

  it('only shows enrollment commands enabled by identity policy', () => {
    mockIdentities([
      buildIdentity({ daemon_enabled: false, allowed_backends: ['docker'] }),
    ])
    renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Enroll endpoint with gpu-box' }))

    expect(screen.queryByText('Repository daemon')).not.toBeInTheDocument()
    expect(screen.getByText('Docker / Kubernetes runner')).toBeInTheDocument()
    expect(renderedCommands()).toHaveLength(1)
    expect(renderedCommands()[0]).toContain('athena runner start')
  })

  it('selects an identity without making its action buttons select it', () => {
    const onSelectIdentity = vi.fn()
    const { rerender } = renderSection([buildPool()], null, onSelectIdentity)

    fireEvent.click(screen.getByRole('button', { name: 'Select compute identity gpu-box' }))
    expect(onSelectIdentity).toHaveBeenCalledWith('identity-1')

    fireEvent.click(screen.getByRole('button', { name: 'Enroll endpoint with gpu-box' }))
    expect(onSelectIdentity).toHaveBeenCalledTimes(1)

    rerender(sectionElement([buildPool()], 'identity-1', onSelectIdentity))
    const row = screen.getByRole('button', { name: 'Deselect compute identity gpu-box' })
      .closest('.rounded-lg')
    expect(row).toHaveClass('border-athena-500/20')
    expect(row).toHaveClass('bg-athena-500/[0.025]')
  })

  it('renders an empty state when no identities exist', () => {
    mockIdentities([])
    renderSection()

    expect(screen.getByText('No compute identities configured.')).toBeInTheDocument()
    expect(screen.getByText('Create an identity to enroll repository daemons or runner endpoints.'))
      .toBeInTheDocument()
  })

  it('revokes an identity after confirming its live endpoint count', () => {
    renderSection([
      buildPool({
        endpoints: [
          buildEndpoint({ id: 'endpoint-1' }),
          buildEndpoint({ id: 'endpoint-2' }),
          buildEndpoint({ id: 'endpoint-3', status: 'disconnected' }),
        ],
      }),
    ])

    fireEvent.click(screen.getByRole('button', { name: 'Revoke compute identity gpu-box' }))

    const dialog = screen.getByRole('alertdialog', { name: 'Revoke compute identity?' })
    expect(within(dialog).getByText(/will stop accepting work/)).toBeInTheDocument()
    expect(within(dialog).getByText('gpu-box')).toBeInTheDocument()
    expect(within(dialog).getByText(/2 live endpoints/)).toBeInTheDocument()

    fireEvent.click(within(dialog).getByRole('button', { name: 'Revoke identity' }))
    expect(revokeMutateAsyncMock).toHaveBeenCalledWith('identity-1')
  })

  it('creates an identity in the selected pool with endpoint and backend policy', () => {
    renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Create identity' }))
    expect(screen.getByRole('dialog', { name: 'Create compute identity' })).toBeInTheDocument()
    expect(screen.getByRole('checkbox', { name: 'docker' })).toBeChecked()
    expect(screen.getByRole('checkbox', { name: 'kubernetes' })).not.toBeChecked()
    expect(screen.getByRole('checkbox', { name: 'Repository daemon (athena sync)' })).toBeChecked()

    fireEvent.change(screen.getByLabelText('Name (optional)'), { target: { value: 'my-runner' } })
    fireEvent.click(screen.getByRole('checkbox', { name: 'kubernetes' }))
    fireEvent.click(screen.getByRole('button', { name: 'Create compute identity' }))

    expect(createMutateMock).toHaveBeenCalledWith({
      name: 'my-runner',
      compute_pool_id: 'pool-1',
      daemon_enabled: true,
      allowed_backends: ['docker', 'kubernetes'],
    })
  })

  it('requires at least one daemon or runner capability', () => {
    renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Create identity' }))
    fireEvent.click(screen.getByRole('checkbox', { name: 'Repository daemon (athena sync)' }))
    fireEvent.click(screen.getByRole('checkbox', { name: 'docker' }))

    expect(screen.getByText('Enable the repository daemon or at least one runner backend.'))
      .toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Create compute identity' })).toBeDisabled()
    expect(createMutateMock).not.toHaveBeenCalled()
  })

  it('creates a selected new pool before creating the identity', async () => {
    createPoolMutateAsyncMock.mockResolvedValue({
      id: 'pool-new',
      lab_id: 'lab-1',
      scope: 'lab',
      owner_user_id: null,
      name: 'gpu',
      metadata: {},
      created_at: new Date().toISOString(),
    })
    renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Create identity' }))
    fireEvent.click(screen.getByLabelText('Pool'))
    fireEvent.click(screen.getByRole('option', { name: 'Create new pool...' }))
    fireEvent.change(screen.getByLabelText('Name (optional)'), { target: { value: 'gpu-runner' } })
    fireEvent.change(screen.getByLabelText('Pool name'), { target: { value: 'gpu' } })
    fireEvent.click(screen.getByLabelText('Scope'))
    fireEvent.click(screen.getByRole('option', { name: 'lab' }))
    fireEvent.click(screen.getByRole('button', { name: 'Create compute identity' }))

    expect(createPoolMutateAsyncMock).toHaveBeenCalledWith({ name: 'gpu', scope: 'lab' })
    await waitFor(() => {
      expect(createMutateMock).toHaveBeenCalledWith({
        name: 'gpu-runner',
        compute_pool_id: 'pool-new',
        daemon_enabled: true,
        allowed_backends: ['docker'],
      })
    })
  })

  it('requires an explicit pool name when the lab has no compute pools', async () => {
    createPoolMutateAsyncMock.mockResolvedValue({
      id: 'pool-new',
      lab_id: 'lab-1',
      scope: 'personal',
      owner_user_id: 'user-1',
      name: 'gpu',
      metadata: {},
      created_at: new Date().toISOString(),
    })
    renderSection([])

    fireEvent.click(screen.getByRole('button', { name: 'Create identity' }))
    expect(screen.getByRole('button', { name: 'Create compute identity' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Pool' })).toHaveTextContent('Create another pool...')
    fireEvent.change(screen.getByLabelText('Pool name'), { target: { value: 'gpu' } })
    fireEvent.click(screen.getByRole('button', { name: 'Create compute identity' }))

    expect(createPoolMutateAsyncMock).toHaveBeenCalledWith({
      name: 'gpu',
      scope: 'personal',
    })
    await waitFor(() => {
      expect(createMutateMock).toHaveBeenCalledWith({
        compute_pool_id: 'pool-new',
        daemon_enabled: true,
        allowed_backends: ['docker'],
      })
    })
  })

  it('reveals the creation token once and resets it after the dialog exits', () => {
    mockCreateMutation({
      data: buildIdentity({ name: 'new-fleet', token: 'compute_secret_123' }),
    })
    renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Create identity' }))
    expect(screen.getAllByText('compute_secret_123')).toHaveLength(3)
    expect(renderedCommands()).toHaveLength(2)
    expect(renderedCommands().every((command) => (
      command.includes('--compute-token compute_secret_123')
    ))).toBe(true)

    vi.useFakeTimers()
    try {
      fireEvent.click(screen.getByRole('button', { name: 'Done' }))
      act(() => {
        vi.advanceTimersByTime(WEB_MODAL_EXIT_DURATION_MS)
      })
      expect(createResetMock).toHaveBeenCalled()
      expect(screen.queryByText('compute_secret_123')).not.toBeInTheDocument()
    } finally {
      vi.useRealTimers()
    }
  })

  it('resets a transient creation token if the section unmounts', () => {
    mockCreateMutation({ data: buildIdentity({ token: 'compute_secret_123' }) })
    const { unmount } = renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Create identity' }))
    unmount()

    expect(createResetMock).toHaveBeenCalled()
  })

  it('rotates an enrollment token without invalidating existing endpoint credentials', () => {
    const { rerender } = renderSection()

    fireEvent.click(screen.getByRole('button', { name: 'Rotate token for gpu-box' }))
    const dialog = screen.getByRole('alertdialog', { name: 'Rotate compute token?' })
    expect(within(dialog).getByText(/Existing endpoint credentials continue to work/))
      .toBeInTheDocument()
    expect(within(dialog).getByText('gpu-box')).toBeInTheDocument()

    fireEvent.click(within(dialog).getByRole('button', { name: 'Rotate token' }))
    expect(rotateMutateMock).toHaveBeenCalledWith('identity-1')

    mockRotateMutation({ data: buildIdentity({ token: 'compute_rotated_456' }) })
    rerender(sectionElement())

    expect(screen.getAllByText('compute_rotated_456')).toHaveLength(3)
    expect(screen.getByText("Copy the new token now. It won't be shown again."))
      .toBeInTheDocument()
    expect(renderedCommands()).toHaveLength(2)
    expect(renderedCommands().every((command) => (
      command.includes('--compute-token compute_rotated_456')
    ))).toBe(true)
  })
})
