import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import { useLabModelRoutes } from '../hooks/modelRoutes'

describe('lab model route hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('loads the effective route catalog in Lab scope', async () => {
    const response = {
      routes: [{
        id: 'route-claude',
        model: { id: 'model-claude', name: 'claude-opus', label: 'Claude Opus', description: null },
        connection: { id: 'connection-athena', name: 'Athena Anthropic', scope: 'installation' as const },
        display_label: 'Claude Opus — Athena Anthropic',
        selectable: true,
        unavailable_reason: null,
      }],
      default_route_id: 'route-claude',
      effective_default_route_id: 'route-claude',
    }
    const getSpy = vi.spyOn(api, 'get').mockResolvedValue(response)
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )

    const { result } = renderHook(
      () => useLabModelRoutes('lab-1', { includeUnavailable: true }),
      { wrapper },
    )

    await waitFor(() => expect(result.current.data).toEqual(response))
    expect(getSpy).toHaveBeenCalledWith(
      '/v1/labs/lab-1/model-routes',
      { include_unavailable: true },
    )
  })
})
