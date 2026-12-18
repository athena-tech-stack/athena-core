import { createContext, useContext, type ReactNode } from 'react'

const RunEventHistoryBridgeContext = createContext<ReadonlySet<string> | null>(null)

export function RunEventHistoryBridgeProvider({
  children,
  readyRunIds,
}: {
  children: ReactNode
  readyRunIds: ReadonlySet<string>
}) {
  return (
    <RunEventHistoryBridgeContext.Provider value={readyRunIds}>
      {children}
    </RunEventHistoryBridgeContext.Provider>
  )
}

// eslint-disable-next-line react-refresh/only-export-components
export function useRunEventHistoryReady(runId: string): boolean {
  const readyRunIds = useContext(RunEventHistoryBridgeContext)
  // Query-only tests and deliberately non-live surfaces can use durable
  // history without mounting the live coordinator.
  if (!readyRunIds) return true
  return !!runId && readyRunIds.has(runId)
}
