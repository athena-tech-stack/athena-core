import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import type { ComputeRunnerBackendKind } from '@/types'
import { useAuthConfig } from '@/api/hooks/auth'
import { syncCommand } from '@/utils/cliCommand'
import { CliCommandCard } from '../CliCommandCard'
import CollectionState from '../ui/CollectionState'
import { runnerAttachCommand } from './runnerCommand'

interface ComputeEnrollmentCommandsProps {
  computeToken: string
  daemonEnabled: boolean
  backends: ComputeRunnerBackendKind[]
}

/** Commands supported by one compute identity, rendered from its capability policy. */
export function ComputeEnrollmentCommands({
  computeToken,
  daemonEnabled,
  backends,
}: ComputeEnrollmentCommandsProps) {
  const config = useAuthConfig()
  if (!config.data) {
    return config.isError ? (
      <CollectionState kind="error" title="Unable to load enrollment commands." onRetry={() => config.refetch()} />
    ) : <LoadingSpinner label="Loading enrollment commands" />
  }
  const serverUrl = config.data.public_server_url
  const daemonCommand = daemonEnabled ? syncCommand({ serverUrl, computeToken }) : null
  const runnerCommand = backends.length > 0
    ? runnerAttachCommand({ serverUrl, computeToken, backends })
    : null

  return (
    <div className="space-y-3">
      {daemonCommand && (
        <div className="space-y-1.5">
          <p className="text-xs font-medium text-fg-muted">Repository daemon</p>
          <CliCommandCard segments={daemonCommand.segments} />
        </div>
      )}
      {runnerCommand && (
        <div className="space-y-1.5">
          <p className="text-xs font-medium text-fg-muted">Docker / Kubernetes runner</p>
          <CliCommandCard segments={runnerCommand.segments} />
        </div>
      )}
    </div>
  )
}
