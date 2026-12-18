import { type PropsWithChildren, useSyncExternalStore } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

import { createPrincipalQueryClientBoundary } from './queryCachePrincipalBoundary'
import { readRetryDelay, retryRead } from './queryRetry'

function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 1000 * 60,
        retry: retryRead,
        retryDelay: readRetryDelay,
      },
    },
  })
}

const principalQueryClientBoundary = createPrincipalQueryClientBoundary(createQueryClient)

export default function PrincipalQueryClientProvider({ children }: PropsWithChildren) {
  const snapshot = useSyncExternalStore(
    principalQueryClientBoundary.subscribe,
    principalQueryClientBoundary.getSnapshot,
    principalQueryClientBoundary.getSnapshot,
  )
  return (
    <QueryClientProvider
      key={snapshot.generation}
      client={snapshot.queryClient}
    >
      {children}
    </QueryClientProvider>
  )
}
