import { QueryClient, useQueryClient } from '@tanstack/react-query'
import { act, render, screen } from '@testing-library/react'

const boundary = vi.hoisted(() => ({
  createClient: null as null | (() => QueryClient),
  listener: null as null | (() => void),
  snapshot: null as null | { queryClient: QueryClient; generation: number },
}))

vi.mock('../queryCachePrincipalBoundary', () => ({
  createPrincipalQueryClientBoundary: vi.fn((createClient: () => QueryClient) => {
    boundary.createClient = createClient
    boundary.snapshot = { queryClient: createClient(), generation: 0 }
    return {
      getSnapshot: () => boundary.snapshot,
      subscribe: (listener: () => void) => {
        boundary.listener = listener
        return () => {
          boundary.listener = null
        }
      },
      dispose: vi.fn(),
    }
  }),
}))

import PrincipalQueryClientProvider from '../PrincipalQueryClientProvider'

function ClientIdentity() {
  const client = useQueryClient()
  return <span>{String(client.getQueryData(['identity']) ?? 'empty')}</span>
}

describe('PrincipalQueryClientProvider', () => {
  it('provides the boundary client and remounts on a principal generation change', () => {
    expect(boundary.snapshot).not.toBeNull()
    boundary.snapshot?.queryClient.setQueryData(['identity'], 'first')
    render(
      <PrincipalQueryClientProvider>
        <ClientIdentity />
      </PrincipalQueryClientProvider>,
    )
    expect(screen.getByText('first')).toBeInTheDocument()

    const nextClient = boundary.createClient?.()
    expect(nextClient).toBeDefined()
    nextClient?.setQueryData(['identity'], 'second')
    act(() => {
      boundary.snapshot = { queryClient: nextClient!, generation: 1 }
      boundary.listener?.()
    })
    expect(screen.getByText('second')).toBeInTheDocument()
  })
})
