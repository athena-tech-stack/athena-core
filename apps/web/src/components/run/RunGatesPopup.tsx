import { useEffect, useRef, useState } from 'react'
import { Shield, ToggleLeft, ToggleRight } from 'lucide-react'
import { gateMutationIntent, useGateInspect, usePendingGateBudgetIds, useSetGateBudget } from '@/api/hooks'
import GateDetails from '@/components/gates/GateDetails'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StateView from '@/components/ui/StateView'
import RunPopupContainer from './RunPopupContainer'
import type { Gate } from '@/types'
import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'
import { gateIsEnabled } from '@/utils/gates'

interface RunGatesPopupProps {
  gates: Gate[]
  runId: string
  openRequest?: RunOpenRequest | null
  rightOffset: number
  readOnly?: boolean
  isLoading?: boolean
  isUnavailable?: boolean
  onRetry?: () => void
}

export default function RunGatesPopup({
  gates,
  runId,
  openRequest = null,
  rightOffset,
  readOnly,
  isLoading = false,
  isUnavailable = false,
  onRetry,
}: RunGatesPopupProps) {
  const [selectedGateId, setSelectedGateId] = useState<string | null>(
    openRequest?.runId === runId ? openRequest.gateId ?? null : null,
  )
  const handledOpenVersion = useRef<number | null>(null)
  useEffect(() => {
    if (!openRequest || openRequest.runId !== runId || openRequest.version === handledOpenVersion.current) return
    handledOpenVersion.current = openRequest.version
    if (openRequest.gateId) setSelectedGateId(openRequest.gateId)
  }, [openRequest, runId])
  const selectedGate = selectedGateId ? gates.find((gate) => gate.id === selectedGateId) ?? null : gates[0] ?? null
  const selectedGateInspectQuery = useGateInspect(runId, selectedGate?.id, {
    enabled: selectedGate !== null,
  })
  const selectedGateInspect = selectedGateInspectQuery.data
  const setGateBudget = useSetGateBudget()
  const pendingGateBudgetIds = usePendingGateBudgetIds(runId)

  const toggleGate = (gate: Gate) => {
    const retired = gate.retired_from_sequence !== null
    if (readOnly || retired || pendingGateBudgetIds.includes(gate.id)) return
    const enabled = gateIsEnabled(gate.budget)
    setGateBudget.mutate({
      runId,
      gateId: gate.id,
      budget: enabled ? 0 : 1,
      intent: gateMutationIntent(),
    })
  }

  return (
    <RunPopupContainer
      ariaLabel="Gates"
      rightOffset={rightOffset}
    >
      {isLoading && gates.length === 0 ? (
        <CenteredLoader className="min-h-24" label="Loading gates" size="sm" />
      ) : isUnavailable && gates.length === 0 ? (
        <StateView
          scope="pane"
          icon={Shield}
          title="Gates unavailable"
          description="Athena could not load gates for this run."
          role="alert"
          onRetry={onRetry}
        />
      ) : selectedGateId && !selectedGate ? (
        <StateView scope="pane" icon={Shield} title="Gate unavailable" description="The requested gate is no longer available in this run." onRetry={onRetry} />
      ) : !selectedGate ? (
        <StateView kind="empty" scope="pane"
          icon={Shield}
          title="No gates configured"
          description="Add gates through the agent to pause runs at control points."
        />
      ) : (
        <div className="flex h-full min-h-[30rem] overflow-hidden bg-bg">
          <aside
            className="flex min-h-0 w-[38%] min-w-[17rem] max-w-[28rem] flex-col overflow-auto border-r border-line bg-bg-secondary/30"
            aria-label="Run gates"
          >
            {gates.map((gate) => {
              const retired = gate.retired_from_sequence !== null
              const enabled = !retired && gateIsEnabled(gate.budget)
              const toggleDisabled = Boolean(readOnly) || retired || pendingGateBudgetIds.includes(gate.id)
              const selected = gate.id === selectedGate.id
              return (
                <div
                  key={gate.id}
                  className={`flex h-12 items-center gap-1 border-l-2 pl-3 pr-1 text-sm transition-colors ${
                    selected
                      ? 'border-orange-400 bg-orange-500/10'
                      : 'border-transparent hover:bg-bg-elevated'
                  } ${!enabled ? 'opacity-50' : ''}`}
                >
                  <button
                    type="button"
                    className="flex h-full min-w-0 flex-1 items-center text-left"
                    onClick={() => setSelectedGateId(gate.id)}
                  >
                    <Shield className={`mr-2 h-4 w-4 shrink-0 ${selected ? 'text-orange-300' : 'text-orange-400'}`} />
                    <span className="min-w-0 flex-1">
                      <span className={`block truncate text-xs ${selected ? 'text-orange-300' : 'text-fg'}`}>
                        {gate.name}
                      </span>
                      <span className="mt-0.5 block text-[10px] text-fg-subtle">{gate.source}</span>
                    </span>
                  </button>
                  <button
                    type="button"
                    aria-label={retired
                      ? `${gate.name} is retired`
                      : `Turn ${gate.name} ${enabled ? 'off' : 'on'}`}
                    onClick={() => {
                      if (toggleDisabled) return
                      toggleGate(gate)
                    }}
                    disabled={toggleDisabled}
                    className={`btn-ghost btn-icon btn-xs shrink-0 ${toggleDisabled ? 'cursor-not-allowed opacity-50' : ''}`}
                  >
                    {enabled ? (
                      <ToggleRight className="h-5 w-5 text-success" />
                    ) : (
                      <ToggleLeft className="h-5 w-5 text-fg-subtle" />
                    )}
                  </button>
                </div>
              )
            })}
          </aside>

          <main className="flex min-h-0 min-w-0 flex-1 flex-col" aria-label="Selected gate">
            <GateDetails
              gate={selectedGateInspect ?? null}
              summaryGate={selectedGate}
              gates={gates}
              onSelectGate={setSelectedGateId}
              inspectLoading={selectedGateInspectQuery.isPending && selectedGateInspect === undefined}
              inspectUnavailable={selectedGateInspectQuery.isError && selectedGateInspect === undefined}
              onRetryInspect={() => selectedGateInspectQuery.refetch()}
              onToggle={() => toggleGate(selectedGate)}
              toggleDisabled={Boolean(readOnly) || pendingGateBudgetIds.includes(selectedGate.id)}
            />
          </main>
        </div>
      )}
    </RunPopupContainer>
  )
}
