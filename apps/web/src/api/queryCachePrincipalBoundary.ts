import type { QueryClient } from '@tanstack/react-query'

import { useAuthStore } from '@/stores/auth'

const AUTH_STORAGE_KEY = 'athena-auth'
import { principalCacheKeyFromToken } from '@/stores/authIdentity'
export { principalCacheKeyFromToken } from '@/stores/authIdentity'

export interface PrincipalQueryClientSnapshot {
  queryClient: QueryClient
  generation: number
}

export interface PrincipalQueryClientBoundary {
  getSnapshot: () => PrincipalQueryClientSnapshot
  subscribe: (listener: () => void) => () => void
  dispose: () => void
}

/**
 * Owns the process-wide auth boundary for React Query.
 *
 * Every principal transition clears and retires the complete QueryClient,
 * except a normal token rotation whose validated UUID subject is unchanged.
 * Retiring the client is required because an already-running mutation may
 * still execute its captured onSuccess callback after clear(); that callback
 * can write only to the retired client, never the next principal's client.
 */
export function createPrincipalQueryClientBoundary(
  createQueryClient: () => QueryClient,
): PrincipalQueryClientBoundary {
  let previousToken = useAuthStore.getState().token
  let previousPrincipal = principalCacheKeyFromToken(previousToken)
  let snapshot: PrincipalQueryClientSnapshot = {
    queryClient: createQueryClient(),
    generation: 0,
  }
  const listeners = new Set<() => void>()

  const unsubscribe = useAuthStore.subscribe((state) => {
    const nextToken = state.token
    if (nextToken === previousToken) return
    const nextPrincipal = principalCacheKeyFromToken(nextToken)
    const samePrincipalRotation = (
      previousPrincipal !== null
      && nextPrincipal === previousPrincipal
    )
    previousToken = nextToken
    previousPrincipal = nextPrincipal
    if (samePrincipalRotation) return

    const retiredQueryClient = snapshot.queryClient
    snapshot = {
      queryClient: createQueryClient(),
      generation: snapshot.generation + 1,
    }
    retiredQueryClient.clear()
    for (const listener of listeners) listener()
  })

  const handleStorage = (event: StorageEvent) => {
    if (event.key !== AUTH_STORAGE_KEY) return
    // Storage events can be queued behind newer writes. Read the current value
    // without persisting it again, or tabs echo old credentials indefinitely.
    void useAuthStore.persist.rehydrate()
  }
  if (typeof window !== 'undefined') {
    window.addEventListener('storage', handleStorage)
  }

  return {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      listeners.add(listener)
      return () => listeners.delete(listener)
    },
    dispose: () => {
      unsubscribe()
      listeners.clear()
      if (typeof window !== 'undefined') {
        window.removeEventListener('storage', handleStorage)
      }
    },
  }
}
