import { useSurfaceActive } from '@/context/SurfaceActivityContext'
/* eslint-disable react-refresh/only-export-components */
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react'
import { useQuery } from '@tanstack/react-query'

import type { SurfaceDiscoveryResponse } from '@athena/contracts/generated/shared-contracts'
import {
  normalizeDiscoveryTarget,
  serializeDiscoveryTarget,
  type DiscoveryTarget,
} from '@/utils/discoveryTargets'
import { loadDiscoveryPayload } from '@/context/discoveryPayload'
import { buildDiscoveryView, type DiscoveryView } from '@/context/discoveryView'

interface DiscoveryContextValue extends DiscoveryView {
  discoveryVersion: number
  loadError: boolean
  refetchDiscovery: () => Promise<unknown>
  bindTarget: (
    registrationId: string,
    target: DiscoveryTarget | null,
    priority?: number,
  ) => void
  unbindTarget: (registrationId: string) => void
}

interface RegistrationState {
  target: DiscoveryTarget
  priority: number
  version: number
}

const DiscoveryContext = createContext<DiscoveryContextValue | null>(null)

function useDiscoveryPayload(target: DiscoveryTarget | null): {
  payload: SurfaceDiscoveryResponse | null
  isLoading: boolean
  error: Error | null
  refetch: () => Promise<unknown>
} {
  const normalizedTarget = useMemo(() => normalizeDiscoveryTarget(target), [target])
  const query = useQuery({
    queryKey: ['discovery', normalizedTarget],
    queryFn: async (): Promise<SurfaceDiscoveryResponse> => loadDiscoveryPayload(normalizedTarget),
    enabled: normalizedTarget !== null,
    // Discovery reads are durable cache projections. The server owns refresh
    // scheduling; browser updates arrive through scoped projection events.
    refetchOnWindowFocus: true,
  })
  const hasSnapshot = query.data !== undefined

  return {
    payload: query.data ?? null,
    isLoading: normalizedTarget !== null && query.isLoading,
    error: hasSnapshot ? null : query.error,
    refetch: query.refetch,
  }
}

export function DiscoveryProvider({ children }: { children: ReactNode }) {
  const [registrations, setRegistrations] = useState<Record<string, RegistrationState>>({})
  const versionRef = useRef(0)
  const payloadVersionRef = useRef<{
    payload: SurfaceDiscoveryResponse | null
    version: number
  }>({ payload: null, version: 0 })

  const bindTarget = useCallback((
    registrationId: string,
    target: DiscoveryTarget | null,
    priority = 0,
  ) => {
    setRegistrations((current) => {
      const normalizedTarget = normalizeDiscoveryTarget(target)
      if (normalizedTarget === null) {
        if (!(registrationId in current)) return current
        const next = { ...current }
        delete next[registrationId]
        return next
      }
      versionRef.current += 1
      return {
        ...current,
        [registrationId]: {
          target: normalizedTarget,
          priority,
          version: versionRef.current,
        },
      }
    })
  }, [])

  const unbindTarget = useCallback((registrationId: string) => {
    setRegistrations((current) => {
      if (!(registrationId in current)) return current
      const next = { ...current }
      delete next[registrationId]
      return next
    })
  }, [])

  const activeTarget = useMemo(() => {
    const entries = Object.values(registrations)
    if (entries.length === 0) return null
    return [...entries].sort((left, right) => (
      left.priority - right.priority || left.version - right.version
    )).at(-1)?.target ?? null
  }, [registrations])

  const { payload, isLoading, error, refetch } = useDiscoveryPayload(activeTarget)
  if (payloadVersionRef.current.payload !== payload) {
    payloadVersionRef.current = {
      payload,
      version: payload === null
        ? payloadVersionRef.current.version
        : payloadVersionRef.current.version + 1,
    }
  }
  const discoveryVersion = payloadVersionRef.current.version

  const discoveryView = useMemo(
    () => buildDiscoveryView(activeTarget, payload, { isLoading }),
    [activeTarget, isLoading, payload],
  )

  return (
    <DiscoveryContext.Provider
      value={useMemo(() => ({
        ...discoveryView,
        discoveryVersion,
        loadError: error !== null,
        refetchDiscovery: refetch,
        bindTarget,
        unbindTarget,
      }), [
        bindTarget,
        discoveryView,
        discoveryVersion,
        error,
        refetch,
        unbindTarget,
      ])}
    >
      {children}
    </DiscoveryContext.Provider>
  )
}

export function useDiscovery() {
  const context = useContext(DiscoveryContext)
  if (!context) {
    throw new Error('useDiscovery must be used within a DiscoveryProvider')
  }
  return context
}

export function useDiscoveryOptional() {
  return useContext(DiscoveryContext)
}

export type { DiscoveryTarget } from '@/utils/discoveryTargets'
export type { DiscoveryIssue, DiscoveryView } from '@/context/discoveryView'
export { buildDiscoveryView } from '@/context/discoveryView'

export function useBindDiscoveryTarget(
  target: DiscoveryTarget | null,
  options: { priority?: number } = {},
) {
  const context = useContext(DiscoveryContext)
  const surfaceActive = useSurfaceActive()
  const registrationIdRef = useRef(`discovery:${Math.random().toString(36).slice(2, 10)}`)
  const serialized = serializeDiscoveryTarget(target)
  const stableTargetRef = useRef<DiscoveryTarget | null>(normalizeDiscoveryTarget(target))
  const bindTarget = context?.bindTarget
  const unbindTarget = context?.unbindTarget
  const priority = options.priority ?? 0

  useEffect(() => {
    stableTargetRef.current = normalizeDiscoveryTarget(target)
  }, [serialized, target])

  useEffect(() => {
    if (!surfaceActive || !bindTarget || !unbindTarget) return
    const registrationId = registrationIdRef.current
    bindTarget(registrationId, stableTargetRef.current, priority)
    return () => {
      unbindTarget(registrationId)
    }
  }, [surfaceActive, bindTarget, priority, serialized, unbindTarget])
}
