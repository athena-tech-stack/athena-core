import type { LucideIcon } from 'lucide-react'
import { Box, GitBranch, List, Repeat, Workflow } from 'lucide-react'
import type { WorkflowGraphNode } from '@athena/contracts/generated/shared-contracts'

/** Synthetic node id for the workflow Inputs source node. */
export const INPUTS_NODE_ID = '__inputs__'

/** Synthetic node id for the workflow Outputs sink node. */
export const OUTPUTS_NODE_ID = '__outputs__'

export type WorkflowNodeVisualKindType = NonNullable<WorkflowGraphNode['visual_kind']>
export type WorkflowNodeRole = NonNullable<WorkflowGraphNode['role']>

export interface KindVisual {
  /** Lucide icon shown in the node's leading slot (expanders only). */
  Icon: LucideIcon
  /** Short human label for the kind. */
  label: string
  /** Hover tooltip describing the kind. */
  tooltip: string
  /** Extra container classes layered onto the node (border/accent). Empty for leaves. */
  accentClass: string
  /** Icon color class. */
  iconClass: string
  /** True for expander kinds. */
  isExpander: boolean
}

const LEAF_VISUAL: KindVisual = {
  Icon: Box,
  label: 'Block',
  tooltip: 'Block',
  accentClass: '',
  iconClass: 'text-fg-muted',
  isExpander: false,
}

const EXPANDER_VISUALS: Record<WorkflowNodeVisualKindType, KindVisual> = {
  call: {
    Icon: Workflow,
    label: 'Call',
    tooltip: 'Calls another workflow',
    accentClass: 'border-athena-500/40',
    iconClass: 'text-athena-400',
    isExpander: true,
  },
  branch: {
    Icon: GitBranch,
    label: 'Branch',
    tooltip: 'Branches on a condition at runtime',
    accentClass: 'border-dashed',
    iconClass: 'text-fg-muted',
    isExpander: true,
  },
  map: {
    Icon: List,
    label: 'Map',
    tooltip: 'Fans out over a collection at runtime',
    accentClass: 'border-dashed',
    iconClass: 'text-fg-muted',
    isExpander: true,
  },
  loop: {
    Icon: Repeat,
    label: 'Loop',
    tooltip: 'Iterates with bounded state at runtime',
    accentClass: 'border-dashed',
    iconClass: 'text-fg-muted',
    isExpander: true,
  },
}

interface KindVisualOptions {
  role?: WorkflowNodeRole | null
  visualKind?: WorkflowNodeVisualKindType | null
}

function resolvedVisualKind(options?: KindVisualOptions): WorkflowNodeVisualKindType | null {
  return options?.visualKind ?? null
}

/** Resolve display treatment from server-projected workflow graph metadata. */
export function kindVisual(options?: KindVisualOptions): KindVisual {
  if (options?.role === 'leaf') return LEAF_VISUAL
  const visualKind = resolvedVisualKind(options)
  return visualKind ? EXPANDER_VISUALS[visualKind] : LEAF_VISUAL
}
