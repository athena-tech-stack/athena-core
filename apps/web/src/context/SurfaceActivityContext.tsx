/* eslint-disable react-refresh/only-export-components */
import { createContext, useContext, type ReactNode } from 'react'

const SurfaceActivityContext = createContext(true)

/** Activity follows the React tree, including content rendered through portals. */
export function SurfaceActivityProvider({ active, children }: { active: boolean; children: ReactNode }) {
  const parentActive = useContext(SurfaceActivityContext)
  return (
    <SurfaceActivityContext.Provider value={parentActive && active}>
      {children}
    </SurfaceActivityContext.Provider>
  )
}

export function useSurfaceActive() {
  return useContext(SurfaceActivityContext)
}
