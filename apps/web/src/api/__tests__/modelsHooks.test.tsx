import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  useCreateInferenceConnection,
  useDeleteInferenceConnection,
  useInferenceConnections,
  useTeamModels,
  useUpdateInferenceConnectionRoutes,
} from '../hooks/models'
import { useSelectTeam } from '../hooks/team'

vi.mock('../hooks/auth', async () => {
  const actual = await vi.importActual<typeof import('../hooks/auth')>('../hooks/auth')
  return {
    ...actual,
    useActiveTeamId: () => 'team-1',
  }
})

function makeWrapper() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  return ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
}

describe('model settings hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('loads the team model catalog including unavailable routes', async () => {
    const response = { models: [] }
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue(response)
    const { result } = renderHook(
      () => useTeamModels({ includeUnavailable: true }),
      { wrapper: makeWrapper() },
    )

    await waitFor(() => expect(result.current.data).toEqual(response))
    expect(getSpy).toHaveBeenCalledWith(
      '/v1/teams/team-1/models',
      { include_unavailable: true },
    )
  })

  it('loads inference connections without exposing credential material', async () => {
    const response = {
      connections: [{
        id: 'connection-1',
        name: 'Athena Anthropic',
        scope: 'installation',
        auth_mode: 'api_key_header',
        auth_header_name: 'x-api-key',
        credential_configured: true,
        is_active: true,
        last_used_at: null,
        read_only: true,
        routes: [],
      }],
    }
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue(response)
    const { result } = renderHook(
      () => useInferenceConnections(),
      { wrapper: makeWrapper() },
    )

    await waitFor(() => expect(result.current.data).toEqual(response))
    expect(getSpy).toHaveBeenCalledWith('/v1/teams/team-1/inference-connections')
    expect(result.current.data?.connections[0]).not.toHaveProperty('credential')
  })

  it('creates a connection and model route with a write-only credential', async () => {
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue({ id: 'connection-1' })
    const { result } = renderHook(
      () => useCreateInferenceConnection(),
      { wrapper: makeWrapper() },
    )
    const request = {
      name: 'Acme Anthropic',
      endpoint_url: 'https://api.anthropic.com/v1/messages',
      auth_mode: 'api_key_header' as const,
      auth_header_name: 'x-api-key',
      credential: 'secret-token',
      routes: [{
        model_id: 'model-1',
        adapter: 'anthropic_messages' as const,
      }, {
        model_id: 'model-2',
        adapter: 'anthropic_messages' as const,
      }],
    }

    await act(async () => {
      await result.current.mutateAsync(request)
    })

    expect(postSpy).toHaveBeenCalledWith(
      '/v1/teams/team-1/inference-connections',
      request,
    )
  })

  it('atomically replaces one connection active route set', async () => {
    const putSpy = vi.spyOn(api, 'put').mockResolvedValue({ id: 'connection-1' })
    const { result } = renderHook(
      () => useUpdateInferenceConnectionRoutes(),
      { wrapper: makeWrapper() },
    )
    const request = {
      routes: [{
        model_id: 'model-2',
        adapter: 'openai_chat_completions' as const,
      }],
    }

    await act(async () => {
      await result.current.mutateAsync({ connectionId: 'connection-1', request })
    })

    expect(putSpy).toHaveBeenCalledWith(
      '/v1/teams/team-1/inference-connections/connection-1/routes',
      request,
    )
  })

  it('deletes one exact team connection', async () => {
    const deleteSpy = vi.spyOn(api, 'delete').mockResolvedValue(undefined)
    const { result } = renderHook(
      () => useDeleteInferenceConnection(),
      { wrapper: makeWrapper() },
    )

    await act(async () => {
      await result.current.mutateAsync('connection-1')
    })

    expect(deleteSpy).toHaveBeenCalledWith(
      '/v1/teams/team-1/inference-connections/connection-1',
    )
  })

  it('updates the selected-team projection before a remediation navigation continues', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    queryClient.setQueryData(['currentUser'], {
      id: 'user-1',
      selected_team_id: 'team-1',
    })
    queryClient.setQueryData(['teams'], [
      { id: 'team-1', is_selected: true },
      { id: 'lab-team', is_selected: false },
    ])
    vi.spyOn(api, 'post').mockResolvedValue({ selected_team_id: 'lab-team' })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useSelectTeam(), { wrapper })

    await act(async () => {
      await result.current.mutateAsync('lab-team')
    })

    expect(queryClient.getQueryData(['currentUser'])).toMatchObject({
      selected_team_id: 'lab-team',
    })
    expect(queryClient.getQueryData(['teams'])).toEqual([
      expect.objectContaining({ id: 'team-1', is_selected: false }),
      expect.objectContaining({ id: 'lab-team', is_selected: true }),
    ])
  })
})
