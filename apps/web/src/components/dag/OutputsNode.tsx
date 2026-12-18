import { memo } from 'react'
import { Handle, Position, NodeProps } from '@xyflow/react'
import { LogOut } from 'lucide-react'
import type { OutputsNodeData } from './inputsNodeData'
import { OUTPUTS_MAX_VISIBLE_ROWS } from './inputsNodeData'

function OutputRow({ output }: { output: string }) {
  return (
    <div className="text-[11px] leading-[18px]" title={output}>
      <span className="font-mono text-emerald-300 truncate">{output}</span>
    </div>
  )
}

function OutputsNode({ data }: NodeProps) {
  const nodeData = data as unknown as OutputsNodeData
  const { outputs } = nodeData
  const visible = outputs.slice(0, OUTPUTS_MAX_VISIBLE_ROWS)
  const overflow = outputs.length - visible.length

  return (
    <div className="px-3 py-2 rounded-lg border border-emerald-500/50 bg-bg-secondary min-w-[180px] max-w-[260px]">
      {/* Target handle only — workflow outputs flow in from producing nodes. */}
      <Handle
        type="target"
        position={Position.Top}
        className="!w-0 !h-0 !min-w-0 !min-h-0 !border-0 !bg-transparent"
      />

      <div className="flex items-center gap-2 mb-1.5">
        <LogOut className="w-3.5 h-3.5 flex-shrink-0 text-emerald-400" />
        <span className="text-xs font-semibold uppercase tracking-wider text-fg-subtle">Outputs</span>
      </div>
      <div className="space-y-0.5">
        {visible.map((output) => (
          <OutputRow key={output} output={output} />
        ))}
        {overflow > 0 && (
          <div className="text-[10px] text-fg-subtle/70">+{overflow} more</div>
        )}
      </div>
    </div>
  )
}

export default memo(OutputsNode)
