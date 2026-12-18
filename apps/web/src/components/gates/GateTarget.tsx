import { FileCode, Shield } from 'lucide-react'

import TooltipButton from '@/components/ui/TooltipButton'
import type { Gate, GatePredicateDisplayNode } from '@/types'

export default function GateTarget({
  label,
  reference,
  gates = [],
  onSelectGate,
}: {
  label: string
  reference?: GatePredicateDisplayNode['reference']
  gates?: readonly Pick<Gate, 'id' | 'name'>[]
  onSelectGate?: (id: string) => void
}) {
  if (!reference) return <code className="min-w-0 font-mono text-xs">{label}</code>

  if ('block' in reference) {
    const { repo_url: repo, block_key: key } = reference.block
    return (
      <TooltipButton
        className="inline-flex cursor-help items-center gap-1.5 text-left"
        content={
          <dl className="space-y-2">
            <div>
              <dt className="mb-0.5 text-fg-muted">Repository</dt>
              <dd className="break-all font-mono">{repo}</dd>
            </div>
            <div>
              <dt className="mb-0.5 text-fg-muted">Block</dt>
              <dd className="break-all font-mono">{key}</dd>
            </div>
          </dl>
        }
      >
        <FileCode aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-fg-muted" />
        <code className="truncate font-mono text-xs">{key.slice(key.lastIndexOf(':') + 1)}</code>
      </TooltipButton>
    )
  }

  const gate = gates.find((candidate) => candidate.id === reference.gate_id)
  return (
    <TooltipButton
      className={`inline-flex items-center gap-1.5 text-left ${onSelectGate ? 'hover:text-orange-300' : 'cursor-help'}`}
      onClick={gate && onSelectGate ? () => onSelectGate(reference.gate_id) : undefined}
      content={
        <div className="space-y-2">
          {gate ? <div>{gate.name}</div> : null}
          <dl>
            <dt className="mb-0.5 text-fg-muted">Gate ID</dt>
            <dd className="break-all font-mono">{reference.gate_id}</dd>
          </dl>
        </div>
      }
    >
      <Shield aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-orange-400" />
      <span className="truncate text-xs">{gate?.name ?? reference.gate_id.slice(0, 8)}</span>
    </TooltipButton>
  )
}
