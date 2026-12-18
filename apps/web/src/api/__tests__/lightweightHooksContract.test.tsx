import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  useCreateProviderCredential,
  useCreateSecret,
  useCredentials,
  useDeleteCredential,
} from '../hooks/credentials'
import { useLab, useLabs } from '../hooks/labs'
import { useWorkspaces } from '../hooks/workspaces'
import { useRepoBranches } from '../hooks/repos'

const auth = vi.hoisted(() => ({ teamId: 'team-1' }))

vi.mock('../hooks/auth', () => ({
  useActiveTeamId: () => auth.teamId,
}))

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

describe('workspace, lab, and credential hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    auth.teamId = 'team-1'
  })

  it('loads each collection from its canonical scoped route', async () => {
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get')
      .mockResolvedValueOnce({ labs: [], total: 0 })
      .mockResolvedValueOnce({ id: 'lab-1' })
      .mockResolvedValueOnce({ workspaces: [], total: 0 })
      .mockResolvedValueOnce({ credentials: [], total: 0 })

    const labs = renderHook(() => useLabs(), { wrapper })
    await waitFor(() => expect(labs.result.current.isSuccess).toBe(true))
    const lab = renderHook(() => useLab('lab-1'), { wrapper })
    await waitFor(() => expect(lab.result.current.isSuccess).toBe(true))
    const workspaces = renderHook(() => useWorkspaces('lab-1'), { wrapper })
    await waitFor(() => expect(workspaces.result.current.isSuccess).toBe(true))
    const credentials = renderHook(() => useCredentials('lab-1'), { wrapper })
    await waitFor(() => expect(credentials.result.current.isSuccess).toBe(true))

    expect(get.mock.calls).toEqual([
      ['/v1/teams/team-1/labs'],
      ['/v1/labs/lab-1'],
      ['/v1/workspaces', { lab_id: 'lab-1' }, { signal: expect.any(AbortSignal) }],
      ['/v1/labs/lab-1/credentials'],
    ])
  })

  it('does not issue requests before each required scope is available', async () => {
    auth.teamId = ''
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get')

    const labs = renderHook(() => useLabs(), { wrapper })
    const lab = renderHook(() => useLab(''), { wrapper })
    const workspaces = renderHook(() => useWorkspaces(''), { wrapper })
    const branches = renderHook(() => useRepoBranches('lab-1', 'github.com/test/repo'), { wrapper })
    const credentials = renderHook(() => useCredentials(''), { wrapper })
    await Promise.resolve()

    expect(labs.result.current.fetchStatus).toBe('idle')
    expect(lab.result.current.fetchStatus).toBe('idle')
    expect(workspaces.result.current.fetchStatus).toBe('idle')
    expect(branches.result.current.fetchStatus).toBe('idle')
    expect(credentials.result.current.fetchStatus).toBe('idle')
    expect(get).not.toHaveBeenCalled()
  })

  it('creates and deletes credentials and invalidates only the affected lab list', async () => {
    const { queryClient, wrapper } = harness()
    const post = vi.spyOn(api, 'post').mockResolvedValue({ id: 'credential-1' })
    const remove = vi.spyOn(api, 'delete').mockResolvedValue(undefined)
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')

    const secret = renderHook(() => useCreateSecret(), { wrapper })
    await secret.result.current.mutateAsync({
      labId: 'lab-1',
      data: { name: 'API_KEY', value: 'secret', description: 'Service key' },
    })
    expect(post).toHaveBeenNthCalledWith(1, '/v1/labs/lab-1/credentials/secrets', {
      name: 'API_KEY',
      value: 'secret',
      description: 'Service key',
    })

    const provider = renderHook(() => useCreateProviderCredential(), { wrapper })
    await provider.result.current.mutateAsync({
      labId: 'lab-1',
      data: {
        name: 'Gemini',
        provider_type: 'google',
        value: 'provider-secret',
        config: { region: 'us' },
      },
    })
    expect(post).toHaveBeenNthCalledWith(2, '/v1/labs/lab-1/credentials/providers', {
      name: 'Gemini',
      provider_type: 'google',
      value: 'provider-secret',
      config: { region: 'us' },
    })

    const removeCredential = renderHook(() => useDeleteCredential(), { wrapper })
    await removeCredential.result.current.mutateAsync({
      labId: 'lab-1',
      credentialId: 'credential-1',
    })
    expect(remove).toHaveBeenCalledWith('/v1/labs/lab-1/credentials/credential-1')
    expect(invalidate).toHaveBeenCalledTimes(3)
    expect(invalidate).toHaveBeenCalledWith({
      queryKey: ['labs', 'lab-1', 'credentials'],
    })
  })
})
