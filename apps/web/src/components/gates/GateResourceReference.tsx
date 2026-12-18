import { useQuery } from '@tanstack/react-query'
import { Bot, Play } from 'lucide-react'
import { useParams } from 'react-router-dom'
import type { ReactNode } from 'react'
import type { GateActionDefinition } from '@/types'
import { resolveAgentLabel } from '@/utils/agentLabel'
import { gateWakeAuthorityLabel, gateWakeModeLabel, gateWakeModelLabel } from '@/utils/gates'

import { runQueryOptions } from '@/api/hooks/runs'
import { useLabRoles } from '@/api/hooks/rbac'
import { useSessionTranscript } from '@/api/hooks/sessionTranscripts'
import { referenceKeys, referencesApi, type ReferenceRequest } from '@/api/references'
import TooltipButton from '@/components/ui/TooltipButton'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'

const referenceClass = 'inline-flex items-center gap-1.5 text-left hover:text-athena-400'

export function GateAgentReference({ agentId, sourceRunId, sourceGateId, details }: { agentId: string; sourceRunId: string; sourceGateId: string; details?: ReactNode }) {
  const { labId } = useParams<{ labId: string }>()
  const active = useSurfaceActive()
  const request: ReferenceRequest = { target: { type: 'agent', id: agentId } }
  const agent = useQuery({
    queryKey: referenceKeys.request(labId ?? '', request),
    queryFn: () => referencesApi.resolve(labId!, request),
    enabled: active && !!labId,
    retry: false,
  })
  const sessionId = agent.data?.session_id ?? null
  const summary = useSessionTranscript(labId ?? '', sessionId, agentId, {
    enabled: active && agent.data?.status === 'available',
  })
  const label = resolveAgentLabel(summary.data, agent.data?.label)
  const search = new URLSearchParams({ tab: 'runsView', runId: sourceRunId, gateId: sourceGateId, runFilter: 'all', agentId })
  if (sessionId) search.set('sessionId', sessionId)
  if (agent.data?.run_id && agent.data.node_id) {
    search.set('sessionContextRunId', agent.data.run_id)
    search.set('sessionContextNodeId', agent.data.node_id)
  }
  return (
    <TooltipButton
      href={labId && sessionId && agent.data?.status === 'available' ? `/app/labs/${labId}?${search}` : undefined}
      className={referenceClass}
      content={
        <dl className="space-y-2">
          <div><dt className="mb-0.5 text-fg-muted">Agent</dt><dd>{label}</dd></div>
          <div><dt className="mb-0.5 text-fg-muted">Agent ID</dt><dd className="break-all font-mono">{agentId}</dd></div>
          {details}
          {agent.isError || (agent.data && agent.data.status !== 'available') ? <div className="text-fg-muted">Agent {agent.data?.status === 'deleted' ? 'deleted' : 'unavailable'}</div> : null}
        </dl>
      }
    >
      <Bot aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-athena-400" />
      <span className="truncate text-xs">{label}</span>
    </TooltipButton>
  )
}

export function GateRunReference({ runId }: { runId: string }) {
  const { labId } = useParams<{ labId: string }>()
  const active = useSurfaceActive()
  const run = useQuery({ ...runQueryOptions(runId), enabled: active && !!labId, retry: false })
  const label = run.data ? `Run ${run.data.run_number}` : `Run ${runId.slice(0, 8)}`
  const search = new URLSearchParams({ tab: 'runsView', runId, runFilter: 'all' })
  return (
    <TooltipButton
      href={labId ? `/app/labs/${labId}?${search}` : undefined}
      className={referenceClass}
      content={
        <dl className="space-y-2">
          <div><dt className="mb-0.5 text-fg-muted">Run</dt><dd>{run.data?.name ?? label}</dd></div>
          <div><dt className="mb-0.5 text-fg-muted">Run ID</dt><dd className="break-all font-mono">{runId}</dd></div>
          {run.isError ? <div className="text-fg-muted">Run unavailable</div> : null}
        </dl>
      }
    >
      <Play aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-athena-400" />
      <span className="truncate text-xs">{label}</span>
    </TooltipButton>
  )
}

export function GateWakeReference({ action, sourceRunId, sourceGateId }: {
  action: Extract<GateActionDefinition, { action: 'wake' }>
  sourceRunId: string
  sourceGateId: string
}) {
  const { labId } = useParams<{ labId: string }>()
  const active = useSurfaceActive()
  const authority = action.action_params.authority
  const customRoleId =
    authority?.kind === 'lab_role' && authority.role.kind === 'custom'
      ? authority.role.role_id
      : null
  const labRoles = useLabRoles(labId ?? '', active && Boolean(labId) && Boolean(customRoleId))
  const customRoleName = customRoleId
    ? labRoles.data?.custom_roles.find((role) => role.id === customRoleId)?.name ?? null
    : null
  const model = gateWakeModelLabel(action)
  const role = gateWakeAuthorityLabel(action, customRoleName)
  const details = <>
    <div><dt className="mb-0.5 text-fg-muted">Mode</dt><dd><code>{action.action_params.agent_mode}</code></dd></div>
    {model ? <div><dt className="mb-0.5 text-fg-muted">Model</dt><dd>{model}</dd></div> : null}
    {action.action_params.approval_mode ? <div><dt className="mb-0.5 text-fg-muted">Permissions</dt><dd>{action.action_params.approval_mode}</dd></div> : null}
    {role ? <div><dt className="mb-0.5 text-fg-muted">Role</dt><dd>{role}</dd></div> : null}
    {action.action_params.memory_namespaces !== undefined ? (
      <div>
        <dt className="mb-0.5 text-fg-muted">Memory</dt>
        <dd>
          {action.action_params.memory_namespaces.length > 0
            ? action.action_params.memory_namespaces.join(', ')
            : 'None (disabled)'}
        </dd>
      </div>
    ) : null}
  </>
  if (action.action_params.agent_id) return <GateAgentReference agentId={action.action_params.agent_id} sourceRunId={sourceRunId} sourceGateId={sourceGateId} details={details} />
  const fallbackLabel =
    action.action_params.agent_mode === 'exact' ? gateWakeModeLabel('exact') : 'New Agent'
  return <TooltipButton className={`${referenceClass} cursor-help`} content={<dl className="space-y-2">{details}</dl>}>
    <Bot aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-athena-400" />
    <span className="truncate text-xs">{fallbackLabel}</span>
  </TooltipButton>
}
