import ReadFailure from '@athena/frontend/ReadFailure'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { AlertCircle, ChevronRight, Shield, ToggleLeft, ToggleRight } from 'lucide-react'

import { useGateFirings } from '@/api/hooks'
import { formatRawJson } from '@/components/gates/formatRawJson'
import GateRule from '@/components/gates/GateRule'
import { GateAgentReference, GateRunReference, GateWakeReference } from '@/components/gates/GateResourceReference'
import GateTarget from '@/components/gates/GateTarget'
import { PredicateTree } from '@/components/gates/PredicateTree'
import { JsonValueView } from '@/components/run/RunIoValueView'
import CenteredLoader from '@/components/ui/CenteredLoader'
import DetailHeader from '@/components/ui/DetailHeader'
import DetailRow from '@/components/ui/DetailRow'
import type {
  Gate,
  GateActionDefinition,
  GateFiringAction,
  GateInspect,
} from '@/types'
import {
  gateActionLabel,
  gateBudgetLabel,
  gateIsEnabled,
} from '@/utils/gates'

interface GateDetailsProps {
  gate: GateInspect | null
  summaryGate: Gate
  gates?: readonly Pick<Gate, 'id' | 'name'>[]
  onSelectGate?: (id: string) => void
  inspectLoading?: boolean
  inspectUnavailable?: boolean
  onRetryInspect?: () => void
  onToggle?: () => void
  toggleDisabled?: boolean
}

function actionTargets(action: GateActionDefinition, gate: Gate) {
  if (action.action === 'wake') return [<GateWakeReference key="agent" action={action} sourceRunId={gate.run_id} sourceGateId={gate.id} />]
  if (action.action === 'webhook') return [<GateTarget key="webhook" label={action.action_params.url} />]
  const params = action.action_params
  const node = 'node' in params && params.node !== undefined ? <GateTarget label={params.node} />
    : 'block' in params && params.block ? <GateTarget label={params.block.block_key} reference={{ block: params.block }} /> : null
  if (params.run_ids) return params.run_ids.map((runId) => (
    <div key={runId} className="flex min-w-0 flex-wrap items-center gap-2"><GateRunReference runId={runId} />{node}</div>
  ))
  return [node ?? <GateTarget key="run" label="run" />]
}

function actionResult(result: GateFiringAction['result']): string | null {
  if (Object.keys(result).length === 0) return null
  return JSON.stringify(result)
}

function RawJsonDisclosure({ raw, summary }: { raw: string; summary: string }) {
  return (
    <details className="group min-w-0">
      <summary className="flex cursor-pointer list-none items-center gap-1.5 text-xs font-medium text-fg-muted hover:text-fg">
        <ChevronRight aria-hidden="true" className="h-3.5 w-3.5 shrink-0 transition-transform group-open:rotate-90" />
        <span>{summary}</span>
      </summary>
      <pre className="mt-1.5 max-h-64 overflow-auto rounded-md border border-line bg-surface-subtle p-2.5 font-mono text-xs leading-relaxed text-fg">
        {formatRawJson(raw)}
      </pre>
    </details>
  )
}

const actionStatusColor: Record<GateFiringAction['status'], string> = {
  pending: 'bg-amber-400',
  succeeded: 'bg-success',
  failed: 'bg-error',
  skipped: 'bg-fg-muted',
}

export default function GateDetails({
  gate,
  summaryGate,
  gates,
  onSelectGate,
  inspectLoading = false,
  inspectUnavailable = false,
  onRetryInspect,
  onToggle,
  toggleDisabled = false,
}: GateDetailsProps) {
  const displayGate = gate ?? summaryGate
  const firingHistory = useGateFirings(displayGate.run_id, displayGate.id)
  const retired = summaryGate.retired_from_sequence !== null
  const enabled = !retired && gateIsEnabled(summaryGate.budget)
  const firings = firingHistory.data?.pages.flatMap((page) => page.firings) ?? []
  const hasFiringSnapshot = firingHistory.data !== undefined
  const sourceLabel = displayGate.source === 'profile' ? 'Profile' : 'Runtime'
  const metadata = [
    ['Budget', gateBudgetLabel(displayGate.budget)],
    ['Source', sourceLabel],
    ['Active from', `Event #${displayGate.active_from_sequence}`],
    ...(displayGate.retired_from_sequence !== null
      ? [['Retired from', `Event #${displayGate.retired_from_sequence}`]]
      : []),
    ['Created', new Date(displayGate.created_at).toLocaleString(undefined, {
      day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit',
    })],
  ]

  return (
    <div className="min-h-0 flex-1 overflow-auto">
      <DetailHeader
        icon={<Shield aria-hidden="true" className="h-5 w-5 shrink-0 text-orange-400" />}
        title={displayGate.name}
        titleTooltip={displayGate.description ?? undefined}
        action={
          <button
            type="button"
            aria-label={retired
              ? `${summaryGate.name} is retired`
              : `Turn ${summaryGate.name} ${enabled ? 'off' : 'on'}`}
            aria-pressed={enabled}
            className="inline-flex shrink-0 items-center gap-1.5 rounded py-0.5 pl-2 text-sm outline-none focus-visible:ring-2 focus-visible:ring-athena-500/50 disabled:cursor-not-allowed"
            disabled={toggleDisabled || retired || !onToggle}
            onClick={onToggle}
          >
            {enabled ? (
              <>
                <ToggleRight aria-hidden="true" className="h-6 w-6 shrink-0 text-success" />
                <span>On</span>
              </>
            ) : (
              <>
                <ToggleLeft aria-hidden="true" className="h-6 w-6 shrink-0 text-fg-subtle" />
                <span className="text-fg-muted">{retired ? 'Retired' : 'Off'}</span>
              </>
            )}
          </button>
        }
      />

      <section className="px-5 py-4" aria-label="Gate metadata">
        {metadata.map(([label, value]) => (
          <DetailRow key={label} label={label}>
            <span className="break-words">{value}</span>
          </DetailRow>
        ))}
      </section>

      <section className="border-t border-line px-5 py-5" aria-label="Gate rules">
        <h3 className="mb-3 text-lg font-medium uppercase tracking-wide text-fg-muted">Rules</h3>
        <DetailRow label="When" align="start">
          {gate?.predicate_display ? (
            <PredicateTree node={gate.predicate_display} gates={gates} onSelectGate={onSelectGate} />
          ) : inspectLoading ? (
            <GateRule target={<LoadingSpinner label="Loading predicate" size="sm" />} />
          ) : (
            <div>
              <div className="text-sm text-fg">{displayGate.predicate_summary}</div>
              {inspectUnavailable ? (
                <ReadFailure
                  layout="inline"
                  size="xs"
                  className="mt-2 font-sans"
                  icon={<AlertCircle aria-hidden="true" className="h-3.5 w-3.5" />}
                  message="Detailed predicate unavailable."
                  onRetry={onRetryInspect}
                />
              ) : null}
            </div>
          )}
        </DetailRow>
        <DetailRow label="Then" align="start">
          <ol className={`min-w-0 space-y-4 ${displayGate.actions.length > 1 ? 'border-l border-line pl-3' : ''}`} aria-label="Gate actions">
            {displayGate.actions.map((action, index) => {
              const targets = actionTargets(action, displayGate)
              return (
                <li
                  key={`${action.action}-${index}`}
                  className="min-w-0"
                >
                  <div className="min-w-0">
                    {targets.map((target, targetIndex) => (
                      <GateRule
                        key={target.key ?? targetIndex}
                        target={target}
                        condition={targetIndex === 0 ? action.action : undefined}
                      />
                    ))}
                    {action.action === 'wake' ? (
                      <p className="mt-1.5 max-w-prose whitespace-pre-wrap break-words text-sm leading-relaxed text-fg-muted">{action.action_params.context}</p>
                    ) : null}
                    {action.action === 'webhook' && action.action_params.secret_ref ? (
                      <p className="mt-1 font-mono text-xs text-fg-muted">secret: {action.action_params.secret_ref}</p>
                    ) : null}
                  </div>
                </li>
              )
            })}
          </ol>
        </DetailRow>
        {displayGate.input_schema_json ? (
          <DetailRow label="Decision schema" align="start">
            <RawJsonDisclosure
              raw={displayGate.input_schema_json}
              summary="JSON schema"
            />
          </DetailRow>
        ) : null}
      </section>

      <section className="border-t border-line px-5 py-5" aria-label="Gate activity">
        <div className="mb-3 flex items-baseline justify-between gap-4 text-fg-muted">
          <h3 className="text-lg font-medium uppercase tracking-wide">Activity</h3>
          {hasFiringSnapshot ? (
            <span className="text-xs">{firings.length === 0 ? 'No firings yet' : `${firings.length}${firingHistory.hasNextPage ? '+' : ''} firing${firings.length === 1 ? '' : 's'}`}</span>
          ) : null}
        </div>
        {firingHistory.isLoading && !hasFiringSnapshot ? (
          <CenteredLoader className="min-h-14" label="Loading firing history" size="sm" />
        ) : firingHistory.isError && !hasFiringSnapshot ? (
          <ReadFailure
            layout="inline"
            size="xs"
            gap={3}
            message="Firing history is unavailable."
            onRetry={() => firingHistory.refetch()}
          />
        ) : firings.length > 0 ? (
          <div className="space-y-5">
            {firings.map((firing) => (
              <div
                key={firing.firing_id}
                className="min-w-0 space-y-2 text-xs"
              >
                {firing.actions.length !== 1 ? (
                  <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1 text-fg-muted">
                    <span className="min-w-0 break-words"><span>Event #{firing.trigger_run_sequence}</span> · {firing.trigger_event.display.summary}</span>
                    <time dateTime={firing.fired_at} title={new Date(firing.fired_at).toLocaleString()} className="shrink-0">
                      {new Date(firing.fired_at).toLocaleTimeString()}
                    </time>
                  </div>
                ) : null}
                {firing.actions.map((action) => {
                  const result = actionResult(action.result)
                  return (
                    <div key={action.action_index}>
                    <details className="group">
                      <summary className="flex cursor-pointer list-none items-center gap-2 rounded py-1 outline-none focus-visible:ring-2 focus-visible:ring-athena-500/50 [&::-webkit-details-marker]:hidden" title={result ?? undefined}>
                        <span aria-hidden="true" className={`h-1.5 w-1.5 shrink-0 rounded-full ${actionStatusColor[action.status]}`} />
                        <span className="min-w-0 text-sm text-fg">{gateActionLabel(action)} <span>{action.status}</span></span>
                        {firing.actions.length === 1 ? (
                          <time dateTime={firing.fired_at} title={new Date(firing.fired_at).toLocaleString()} className="ml-auto shrink-0 text-fg-muted">
                            {new Date(firing.fired_at).toLocaleTimeString()}
                          </time>
                        ) : (
                          <ChevronRight aria-hidden="true" className="ml-auto h-3 w-3 shrink-0 text-fg-subtle transition-transform group-open:rotate-90" />
                        )}
                      </summary>
                      <div className="ml-3.5 mt-1.5 space-y-1 break-words text-xs text-fg-muted">
                        <p>{firing.trigger_event.display.summary}</p>
                        <p>Event #{firing.trigger_run_sequence} · <time dateTime={firing.fired_at}>{new Date(firing.fired_at).toLocaleString()}</time></p>
                        <p>Budget {gateBudgetLabel(firing.budget_before)} → {gateBudgetLabel(firing.budget_after)}</p>
                        {result ? <span className="sr-only">{result}</span> : null}
                      </div>
                    </details>
                    {action.run_results.map((target) => (
                      <div key={target.run_id} className="ml-3.5 mt-2 space-y-2">
                        <div className="flex flex-wrap items-center gap-2">
                          <GateRunReference runId={target.run_id} />
                          <span className="text-xs text-fg-muted">Gate action {target.status}</span>
                        </div>
                        {typeof target.result.reason === 'string' ? <p className="text-xs text-fg-muted">{target.result.reason}</p> : null}
                        {Array.isArray(target.result.node_ids) && target.result.node_ids.length > 0 ? (
                          <JsonValueView
                            value={target.result.node_ids}
                            summary={`${target.result.node_ids.length.toLocaleString()} node${target.result.node_ids.length === 1 ? '' : 's'}`}
                          />
                        ) : null}
                      </div>
                    ))}
                    {action.action === 'wake' && typeof action.result.agent_id === 'string' ? (
                      <div className="ml-3.5 mt-2 flex flex-wrap items-center gap-2">
                        <GateAgentReference agentId={action.result.agent_id} sourceRunId={displayGate.run_id} sourceGateId={displayGate.id} />
                        <span className="text-xs text-fg-muted">Gate action {action.status}</span>
                      </div>
                    ) : null}
                    {action.action === 'wake' && typeof action.result.reason === 'string' ? <p className="ml-3.5 mt-1 text-xs text-fg-muted">{action.result.reason}</p> : null}
                    {action.action === 'webhook' && (typeof action.result.outcome === 'string' || typeof action.result.delivery === 'string' || typeof action.result.reason === 'string') ? (
                      <div className="ml-3.5 mt-1 space-y-0.5 text-xs text-fg-muted">
                        {typeof action.result.outcome === 'string' || typeof action.result.delivery === 'string' ? (
                          <p>
                            {[action.result.outcome, action.result.delivery].filter((part): part is string => typeof part === 'string' && part.length > 0).join(' · ')}
                          </p>
                        ) : null}
                        {typeof action.result.reason === 'string' ? <p>{action.result.reason}</p> : null}
                      </div>
                    ) : null}
                    </div>
                  )
                })}
                {firing.resolved_at ? (
                  <p className="ml-3.5 text-xs text-fg-muted">
                    Resolved <time dateTime={firing.resolved_at} title={new Date(firing.resolved_at).toLocaleString()}>{new Date(firing.resolved_at).toLocaleString()}</time>
                  </p>
                ) : null}
                {firing.decisions.length > 0 ? (
                  <div className="ml-3.5 space-y-2 border-l border-line pl-3" aria-label="Gate decisions">
                    {firing.decisions.map((decision, decisionIndex) => (
                      <div key={`${decision.run_id ?? 'run'}-${decision.resolved_at}-${decisionIndex}`} className="space-y-1 text-xs text-fg-muted">
                        <div className="flex flex-wrap items-center gap-2">
                          {decision.run_id ? <GateRunReference runId={decision.run_id} /> : null}
                          {decision.node_ids.length > 0 ? <span>Nodes: {decision.node_ids.join(', ')}</span> : null}
                          <time dateTime={decision.resolved_at} title={new Date(decision.resolved_at).toLocaleString()}>
                            {new Date(decision.resolved_at).toLocaleTimeString()}
                          </time>
                        </div>
                        {decision.input_json ? (
                          <RawJsonDisclosure raw={decision.input_json} summary="Decision input" />
                        ) : null}
                      </div>
                    ))}
                  </div>
                ) : null}
              </div>
            ))}
            {firingHistory.hasNextPage ? (
              <button
                type="button"
                className="btn-secondary btn-sm w-full"
                disabled={firingHistory.isFetchingNextPage}
                aria-busy={firingHistory.isFetchingNextPage}
                onClick={() => firingHistory.fetchNextPage()}
              >
                {firingHistory.isFetchingNextPage ? <LoadingSpinner label="Loading more gate history" decorative /> : null}
                Load more
              </button>
            ) : null}
          </div>
        ) : null}
      </section>
    </div>
  )
}
