import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  useComputeIdentities,
  useComputePoolRetirementReadiness,
  useComputeSummary,
  useCreateComputeIdentity,
  useCreateComputePool,
  useCreateRunProfileFromRun,
  useDeleteComputePool,
  useDeleteRunProfile,
  useRevokeComputeIdentity,
  useRotateComputeIdentityToken,
  useRunProfile,
  useRunProfiles,
} from '../hooks/compute'
import { computeKeys } from '../queryKeys'

const grpcMocks = vi.hoisted(() => ({ unary: vi.fn() }))

vi.mock('../grpcWeb', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../grpcWeb')>()
  return { ...actual, grpcWebUnary: grpcMocks.unary }
})

function harness() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
  return { queryClient, wrapper }
}

describe('compute hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    grpcMocks.unary.mockReset()
  })

  it('loads summary, retirement readiness, and active identities from canonical routes', async () => {
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce({ pools: [] })
      .mockResolvedValueOnce({ can_retire: true })
      .mockResolvedValueOnce({ identities: [] })

    const summary = renderHook(() => useComputeSummary('lab-1'), { wrapper })
    await waitFor(() => expect(summary.result.current.isSuccess).toBe(true))
    const retirement = renderHook(
      () => useComputePoolRetirementReadiness('lab-1', 'pool-1'),
      { wrapper },
    )
    await waitFor(() => expect(retirement.result.current.isSuccess).toBe(true))
    const identities = renderHook(() => useComputeIdentities('lab-1'), { wrapper })
    await waitFor(() => expect(identities.result.current.isSuccess).toBe(true))

    expect(get.mock.calls).toEqual([
      ['/v1/labs/lab-1/compute-summary'],
      ['/labs/lab-1/compute-pools/pool-1/retirement-readiness'],
      ['/labs/lab-1/compute-identities?active_only=true'],
    ])

    renderHook(() => useComputeSummary('', { enabled: true }), { wrapper })
    renderHook(
      () => useComputePoolRetirementReadiness('lab-1', null),
      { wrapper },
    )
    await Promise.resolve()
    expect(get).toHaveBeenCalledTimes(3)
  })

  it('projects run profile protobuf responses and rejects incomplete canonical data', async () => {
    const createdAt = timestampFromDate(new Date('2026-08-25T12:34:56.123456Z'))
    const { wrapper } = harness()
    grpcMocks.unary
      .mockResolvedValueOnce({ profiles: [{
        profileId: 'profile-1',
        name: 'Default',
        createdAt,
      }] })
      .mockResolvedValueOnce({
        profileId: 'profile-1',
        name: 'Default',
        labId: 'lab-1',
        createdAt,
        spec: { execution: {} },
        readOnlyYaml: 'execution: {}',
      })

    const profiles = renderHook(() => useRunProfiles('lab-1'), { wrapper })
    await waitFor(() => expect(profiles.result.current.isSuccess).toBe(true))
    expect(profiles.result.current.data).toEqual({ profiles: [{
      id: 'profile-1',
      name: 'Default',
      created_at: '2026-08-25T12:34:56.123000Z',
    }] })

    const profile = renderHook(() => useRunProfile('lab-1', 'profile-1'), { wrapper })
    await waitFor(() => expect(profile.result.current.isSuccess).toBe(true))
    expect(profile.result.current.data).toEqual(expect.objectContaining({
      id: 'profile-1',
      lab_id: 'lab-1',
      read_only_yaml: 'execution: {}',
    }))

    const missingTimestamp = harness()
    grpcMocks.unary.mockResolvedValueOnce({ profiles: [{
      profileId: 'broken',
      name: 'Broken',
    }] })
    const invalidList = renderHook(() => useRunProfiles('lab-2'), {
      wrapper: missingTimestamp.wrapper,
    })
    await waitFor(() => expect(invalidList.result.current.isError).toBe(true))
    expect(invalidList.result.current.error).toEqual(
      new Error('Canonical Run Profile response omitted created_at'),
    )

    const missingSpec = harness()
    grpcMocks.unary.mockResolvedValueOnce({
      profileId: 'broken',
      name: 'Broken',
      labId: 'lab-3',
      createdAt,
    })
    const invalidProfile = renderHook(() => useRunProfile('lab-3', 'broken'), {
      wrapper: missingSpec.wrapper,
    })
    await waitFor(() => expect(invalidProfile.result.current.isError).toBe(true))
    expect(invalidProfile.result.current.error).toEqual(
      new Error('Canonical Run Profile response omitted spec'),
    )
  })

  it('creates and retires pools while invalidating the affected compute surfaces', async () => {
    const { queryClient, wrapper } = harness()
    const post = vi.spyOn(api, 'post').mockResolvedValue({ id: 'pool-1' })
    const remove = vi.spyOn(api, 'delete').mockResolvedValue(undefined)
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')

    const create = renderHook(() => useCreateComputePool('lab-1'), { wrapper })
    await create.result.current.mutateAsync({ name: 'GPU', scope: 'lab' })
    expect(post).toHaveBeenCalledWith('/labs/lab-1/compute-pools', {
      name: 'GPU',
      scope: 'lab',
      metadata: {},
    })

    const retire = renderHook(() => useDeleteComputePool('lab-1'), { wrapper })
    await retire.result.current.mutateAsync('pool-1')
    expect(remove).toHaveBeenCalledWith('/labs/lab-1/compute-pools/pool-1')
    expect(invalidate).toHaveBeenCalledWith({ queryKey: computeKeys.pools('lab-1') })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: computeKeys.summary('lab-1') })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: computeKeys.identities('lab-1') })
  })

  it('keeps one-time identity secrets mutation-scoped across create, rotate, and revoke', async () => {
    const { queryClient, wrapper } = harness()
    const post = vi.spyOn(api, 'post')
      .mockResolvedValueOnce({ id: 'identity-1', token: 'create-secret' })
      .mockResolvedValueOnce({ id: 'identity-1', token: 'rotate-secret' })
    const remove = vi.spyOn(api, 'delete').mockResolvedValue({ id: 'identity-1' })
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')

    const create = renderHook(() => useCreateComputeIdentity('lab-1'), { wrapper })
    expect(create.result.current.mutationKey).toBeUndefined()
    await expect(create.result.current.mutateAsync({
      name: 'Laptop',
      compute_pool_id: 'pool-1',
      daemon_enabled: true,
      allowed_backends: ['docker'],
    })).resolves.toEqual(expect.objectContaining({ token: 'create-secret' }))
    expect(post).toHaveBeenNthCalledWith(1, '/labs/lab-1/compute-identities', {
      name: 'Laptop',
      compute_pool_id: 'pool-1',
      daemon_enabled: true,
      allowed_backends: ['docker'],
    })

    const rotate = renderHook(() => useRotateComputeIdentityToken('lab-1'), { wrapper })
    await expect(rotate.result.current.mutateAsync('identity-1'))
      .resolves.toEqual(expect.objectContaining({ token: 'rotate-secret' }))
    expect(post).toHaveBeenNthCalledWith(
      2,
      '/labs/lab-1/compute-identities/identity-1/token',
    )

    const revoke = renderHook(() => useRevokeComputeIdentity('lab-1'), { wrapper })
    await revoke.result.current.mutateAsync('identity-1')
    expect(remove).toHaveBeenCalledWith('/labs/lab-1/compute-identities/identity-1')
    expect(invalidate).toHaveBeenCalledWith({ queryKey: computeKeys.identities('lab-1') })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: computeKeys.summary('lab-1') })
  })

  it('creates and deletes run profiles through the typed gRPC boundary', async () => {
    const createdAt = timestampFromDate(new Date('2026-08-25T12:34:56Z'))
    const { queryClient, wrapper } = harness()
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    grpcMocks.unary
      .mockResolvedValueOnce({
        profileId: 'profile-1',
        name: 'From run',
        labId: 'lab-1',
        createdAt,
        spec: { execution: {} },
        readOnlyYaml: 'execution: {}',
      })
      .mockResolvedValueOnce({})

    const create = renderHook(() => useCreateRunProfileFromRun('lab-1'), { wrapper })
    await expect(create.result.current.mutateAsync({ run_id: 'run-1', name: 'From run' }))
      .resolves.toEqual(expect.objectContaining({ id: 'profile-1', name: 'From run' }))
    expect(grpcMocks.unary.mock.calls[0]?.[1]).toEqual({
      labId: 'lab-1',
      runId: 'run-1',
      name: 'From run',
    })

    const remove = renderHook(() => useDeleteRunProfile('lab-1'), { wrapper })
    await remove.result.current.mutateAsync('profile-1')
    expect(grpcMocks.unary.mock.calls[1]?.[1]).toEqual({ profileId: 'profile-1' })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: computeKeys.runProfiles('lab-1') })
  })
})
