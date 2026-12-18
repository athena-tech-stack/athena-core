import { Code2 } from 'lucide-react'
import { useComputeSummary } from '@/api/hooks/compute'
import { ACTIVE_PULSE_DOT_CLASS } from '@/constants/statusDots'
import { EmptyRunsState } from '../run/EmptyRunsState'
import { RunListItem } from '../run/RunListItem'
import { RunsSection } from '../run/RunsSection'
import CenteredLoader from '../ui/CenteredLoader'
import CollectionState from '../ui/CollectionState'
import { findSelectedEndpoint } from './poolEndpoints'

interface SelectedEndpointRunsProps {
  labId: string
  selectedEndpointId: string | null
  onBuildWorkflow?: () => void
}

/** Active runs assigned to the endpoint selected in the existing pool-card grid. */
export function SelectedEndpointRuns({
  labId,
  selectedEndpointId,
  onBuildWorkflow,
}: SelectedEndpointRunsProps) {
  const summaryQuery = useComputeSummary(labId)
  const { data, isLoading, isError } = summaryQuery
  const hasSnapshot = data !== undefined
  const selected = findSelectedEndpoint(data?.pools ?? [], selectedEndpointId)
  const selectedAttempts = selected?.endpoint.running_attempts ?? []
  const selectedEndpointTitle = selected?.endpoint.name ?? null

  const buildWorkflowAction = onBuildWorkflow && (
    <button onClick={onBuildWorkflow} className="btn-secondary btn-sm">
      <Code2 className="w-4 h-4" />
      Build a workflow
    </button>
  )

  return (
    <RunsSection
      title={selectedEndpointTitle ? (
        <>
          Current{' '}
          <span
            className="inline-block max-w-[8rem] truncate align-bottom text-athena-500 sm:max-w-xs md:max-w-sm"
            title={selectedEndpointTitle}
          >
            {selectedEndpointTitle}
          </span>{' '}
          Runs
        </>
      ) : (
        'Current Runs'
      )}
      titleAriaLabel={selectedEndpointTitle ? `Current ${selectedEndpointTitle} Runs` : undefined}
      description={
        selectedEndpointTitle
          ? 'Runs currently assigned to the selected compute endpoint.'
          : 'Select a compute endpoint to inspect its active runs.'
      }
    >
      {selectedEndpointId && isLoading && !hasSnapshot ? (
        <CenteredLoader className="min-h-32" label="Loading compute runs" />
      ) : selectedEndpointId && isError && !hasSnapshot ? (
        <CollectionState
          kind="error"
          title="Unable to load compute runs."
          onRetry={() => summaryQuery.refetch()}
        />
      ) : !selected ? (
        <EmptyRunsState
          title="No endpoint selected"
          description="Select a compute endpoint to see its runs."
          action={buildWorkflowAction}
        />
      ) : selectedAttempts.length === 0 ? (
        <EmptyRunsState
          title="No runs"
          description="This compute endpoint has no active runs."
          action={buildWorkflowAction}
        />
      ) : (
        <div className="space-y-3">
          {selectedAttempts.map((attempt) => (
            <RunListItem
              key={`${attempt.run_id}:${attempt.node_id}`}
              to={`/app/labs/${labId}?tab=runsView&runFilter=all&runId=${attempt.run_id}`}
              runNumber={attempt.run_number}
              runName={attempt.run_name}
              dotClass={ACTIVE_PULSE_DOT_CLASS}
              statusLabel="Running"
              meta={<span className="font-mono">{attempt.node_id}</span>}
              timestamp={attempt.started_at}
            />
          ))}
        </div>
      )}
    </RunsSection>
  )
}
