import { memo } from 'react'
import { Handle, Position, NodeProps } from '@xyflow/react'
import { SlidersHorizontal } from 'lucide-react'
import type { InputsNodeData, SyntheticInput } from './inputsNodeData'
import { INPUTS_MAX_VISIBLE_ROWS } from './inputsNodeData'
import type { RunIoInputValue } from '@/types'
import { formatProjectedValue } from '@/utils/workflowInputs'

function compactValue(value: RunIoInputValue | undefined): string {
  if (!value) return '—'
  switch (value.kind) {
    case 'json':
      return formatProjectedValue(value.value)
    case 'stored_list':
      return formatProjectedValue(value)
    case 'data':
      return value.codec === 'pickle' ? 'Python pickle' : 'Binary data'
    case 'artifact':
      return value.name ?? 'Artifact'
    case 'list':
      return `[${value.items.length} ${value.items.length === 1 ? 'item' : 'items'}]`
    case 'object':
      return `{${value.fields.length} ${value.fields.length === 1 ? 'field' : 'fields'}}`
  }
}

function truncate(text: string, max = 24): string {
  return text.length > max ? `${text.slice(0, max - 1)}…` : text
}

function InputRow({ input, mode }: { input: SyntheticInput; mode: 'run' | 'build' }) {
  const detail = mode === 'run'
    ? input.hasValue ? compactValue(input.value) : '—'
    : input.type ?? 'Any'
  return (
    <div className="flex items-center gap-1.5 text-[11px] leading-[18px]" title={`${input.name}${mode === 'run' && input.hasValue ? `: ${compactValue(input.value)}` : ''}`}>
      <span className="font-mono text-athena-400 truncate">{input.name}</span>
      {mode === 'build' && input.required && (
        <span className="text-warning" title="Required">*</span>
      )}
      <span className="text-fg-subtle/50">:</span>
      <span className="font-mono text-fg-muted truncate">{truncate(detail)}</span>
    </div>
  )
}

function InputsNode({ data }: NodeProps) {
  const nodeData = data as unknown as InputsNodeData
  const { inputs, mode } = nodeData
  const visible = inputs.slice(0, INPUTS_MAX_VISIBLE_ROWS)
  const overflow = inputs.length - visible.length

  return (
    <div className="px-3 py-2 rounded-lg border border-athena-500/50 bg-bg-secondary min-w-[180px] max-w-[260px]">
      <div className="flex items-center gap-2 mb-1.5">
        <SlidersHorizontal className="w-3.5 h-3.5 flex-shrink-0 text-athena-400" />
        <span className="text-xs font-semibold uppercase tracking-wider text-fg-subtle">Inputs</span>
      </div>
      <div className="space-y-0.5">
        {visible.map((input) => (
          <InputRow key={input.name} input={input} mode={mode} />
        ))}
        {overflow > 0 && (
          <div className="text-[10px] text-fg-subtle/70">+{overflow} more</div>
        )}
      </div>

      {/* Source handle only — inputs flow downstream into consumers. */}
      <Handle
        type="source"
        position={Position.Bottom}
        className="!w-0 !h-0 !min-w-0 !min-h-0 !border-0 !bg-transparent"
      />
    </div>
  )
}

export default memo(InputsNode)
