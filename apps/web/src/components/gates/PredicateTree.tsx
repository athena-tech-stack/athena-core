import type { Gate, GatePredicateDisplayNode } from '@/types'
import GateRule from './GateRule'
import GateTarget from './GateTarget'

export function PredicateTree({ node, gates, onSelectGate }: { node: GatePredicateDisplayNode; gates?: readonly Pick<Gate, 'id' | 'name'>[]; onSelectGate?: (id: string) => void }) {
  const grouped = node.children.length > 0
  return (
    <div className="min-w-0 break-words">
      {grouped ? (
        <>
          <div className="min-h-6 text-xs leading-6 text-fg-muted">{node.label}{node.detail ? `: ${node.detail}` : ''}</div>
          <div className="mt-2 space-y-2 border-l border-line pl-3">
            {node.children.map((child, index) => (
              <PredicateTree key={index} node={child} gates={gates} onSelectGate={onSelectGate} />
            ))}
          </div>
        </>
      ) : (
        <GateRule
          target={<GateTarget label={node.label} reference={node.reference} gates={gates} onSelectGate={onSelectGate} />}
          condition={node.detail}
        />
      )}
    </div>
  )
}
