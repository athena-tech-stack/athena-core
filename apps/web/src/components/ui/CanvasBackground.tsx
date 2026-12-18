import { useId } from 'react'
import { Background, ReactFlowProvider } from '@xyflow/react'
import { sharedTheme } from '@athena/frontend/tokens.js'
import '@xyflow/react/dist/style.css'

/** One grid renderer; standalone surfaces use the default unzoomed viewport. */
export default function CanvasBackground({ standalone = false }: { standalone?: boolean }) {
  const id = useId()
  const grid = <Background id={id} color={sharedTheme.colors.line.DEFAULT} gap={24} size={1} />
  return standalone ? <ReactFlowProvider>{grid}</ReactFlowProvider> : grid
}
