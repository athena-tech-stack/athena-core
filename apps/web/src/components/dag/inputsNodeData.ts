import type { WorkflowInputSpec } from '@athena/contracts/generated/shared-contracts'
import type { RunIoInputValue } from '@/types'
import { workflowInputTypeLabel } from '@/utils/workflowInputs'

/** One row in the synthetic Inputs node. */
export interface SyntheticInput {
  name: string
  type?: string | null
  required?: boolean
  default?: unknown
  /** Resolved value (run mode only). */
  value?: RunIoInputValue
  hasValue?: boolean
}

export interface InputsNodeData {
  mode: 'run' | 'build'
  inputs: SyntheticInput[]
  /** Layout height hint consumed by dagre. */
  layoutHeight: number
}

const ROW_HEIGHT = 18
const HEADER_HEIGHT = 30
const MAX_VISIBLE_ROWS = 6

/** Approximate rendered height so dagre spaces the node correctly. */
export function inputsNodeHeight(count: number): number {
  const rows = Math.min(count, MAX_VISIBLE_ROWS) + (count > MAX_VISIBLE_ROWS ? 1 : 0)
  return HEADER_HEIGHT + rows * ROW_HEIGHT
}

export const INPUTS_MAX_VISIBLE_ROWS = MAX_VISIBLE_ROWS

/**
 * Build the synthetic-input rows for the canvas Inputs node. In run mode the
 * declared inputs are zipped with their resolved values; in build mode only the
 * declared shape is shown. Returns an empty array when the workflow has no
 * declared inputs (callers should then omit the node entirely).
 */
export function buildSyntheticInputs(
  declared: WorkflowInputSpec[] | null | undefined,
  values: Record<string, RunIoInputValue> | null | undefined,
  mode: 'run' | 'build',
): SyntheticInput[] {
  const specs = declared ?? []
  return specs.map((spec) => {
    const row: SyntheticInput = {
      name: spec.name,
      type: workflowInputTypeLabel(spec),
      required: spec.required ?? false,
      default: spec.default,
    }
    if (mode === 'run' && values && Object.prototype.hasOwnProperty.call(values, spec.name)) {
      row.value = values[spec.name]
      row.hasValue = true
    }
    return row
  })
}

export interface OutputsNodeData {
  mode: 'run' | 'build'
  outputs: string[]
  /** Layout height hint consumed by dagre. */
  layoutHeight: number
}

/** One declared workflow output name. */
export type SyntheticOutput = string

export const OUTPUTS_MAX_VISIBLE_ROWS = MAX_VISIBLE_ROWS

/**
 * Build the synthetic-output rows for the canvas Outputs node from the declared
 * workflow output interface. Returns an empty array when the workflow declares
 * no outputs (callers should then omit the node entirely).
 */
export function buildSyntheticOutputs(
  declared: string[] | null | undefined,
): string[] {
  return declared ?? []
}
