import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'
import RunPopupContainer from './RunPopupContainer'
import ArtifactTree from '@/components/panels/ArtifactTree'
import type { RunGraphProjection, RunAttemptProjection, RunRuntimeChildProjection } from '@/types'

interface RunArtifactsPopupProps {
  visible?: boolean
  runId: string
  rightOffset: number
  attempts?: RunAttemptProjection[]
  runGraph?: RunGraphProjection | null
  runtimeChildProjections?: Record<string, RunRuntimeChildProjection>
  labId?: string
  onNavigateToRun?: (runId: string, artifactId?: string) => void
  artifactOpenRequest?: RunOpenRequest | null
}

export default function RunArtifactsPopup({
  visible = true,
  runId,
  rightOffset,
  attempts,
  runGraph,
  runtimeChildProjections,
  labId,
  onNavigateToRun,
  artifactOpenRequest = null,
}: RunArtifactsPopupProps) {
  return (
    <RunPopupContainer
      ariaLabel="Artifacts"
      rightOffset={rightOffset}
    >
      <div className="h-full">
        <ArtifactTree
          visible={visible}
          runId={runId}
          attempts={attempts}
          runGraph={runGraph}
          runtimeChildProjections={runtimeChildProjections}
          labId={labId}
          onNavigateToRun={onNavigateToRun}
          artifactOpenRequest={artifactOpenRequest}
        />
      </div>
    </RunPopupContainer>
  )
}
