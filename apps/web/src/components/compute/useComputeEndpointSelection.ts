import { useCallback, useEffect, useState } from 'react'

/** Lifted endpoint selection shared by the pool grid and active-run section. */
export function useComputeEndpointSelection(labId: string): {
  selectedEndpointId: string | null
  selectEndpoint: (endpointId: string) => void
  clearEndpoint: () => void
} {
  const [selectedEndpointId, setSelectedEndpointId] = useState<string | null>(null)

  const selectEndpoint = useCallback((endpointId: string) => {
    setSelectedEndpointId((current) => (current === endpointId ? null : endpointId))
  }, [])
  const clearEndpoint = useCallback(() => {
    setSelectedEndpointId(null)
  }, [])

  useEffect(() => {
    setSelectedEndpointId(null)
  }, [labId])

  return { selectedEndpointId, selectEndpoint, clearEndpoint }
}
