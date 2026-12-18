import { useState, type ReactNode } from 'react'
import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'

/** One retained surface, never a cache of previously visited identities. */
export function LabTabPanel({ active, identity, scroll = false, children }: {
  active: boolean
  identity: string
  scroll?: boolean
  children: ReactNode
}) {
  return <RetainedPanel key={identity} active={active} scroll={scroll}>{children}</RetainedPanel>
}

function RetainedPanel({ active, scroll, children }: {
  active: boolean
  scroll: boolean
  children: ReactNode
}) {
  const [visited, setVisited] = useState(active)
  if (active && !visited) setVisited(true)
  if (!active && !visited) return null
  return (
    <SurfaceActivityProvider active={active}>
      <div hidden={!active} className={`h-full min-h-0 bg-bg ${scroll ? 'overflow-y-auto overflow-x-hidden' : 'overflow-hidden'}`}>
        {children}
      </div>
    </SurfaceActivityProvider>
  )
}
