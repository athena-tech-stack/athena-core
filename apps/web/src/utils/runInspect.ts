import type {
  ResolvedDagNode,
  ResolvedDagSpec,
  RunExecutionPlanNode,
  RunInspect,
} from '@/types'

export interface RunInspectProvenanceNode {
  id: string
  label: string
  block_key: string | null
  entrypoint: string | null
  file_path: string | null
  code_ref: RunExecutionPlanNode['code_ref'] | null
}

function toResolvedDagNode(nodeId: string, node: RunExecutionPlanNode): ResolvedDagNode | null {
  if (node.role !== 'leaf' || !node.environment || !node.block_key || !node.entrypoint || !node.file_path) {
    return null
  }

  return {
    id: nodeId,
    block_key: node.block_key,
    label: node.label?.trim() ? node.label : nodeId,
    file_path: node.file_path,
    entrypoint: node.entrypoint,
    code_ref: node.code_ref ?? null,
    config: node.config ?? {},
    environment: node.environment,
    ...(node.secrets.length > 0 ? { secrets: node.secrets } : {}),
  }
}

function toProvenanceNode(nodeId: string, node: RunExecutionPlanNode): RunInspectProvenanceNode {
  return {
    id: nodeId,
    block_key: node.block_key ?? null,
    label: node.label?.trim() ? node.label : nodeId,
    entrypoint: node.entrypoint ?? null,
    file_path: node.file_path ?? null,
    code_ref: node.code_ref ?? null,
  }
}

function executionPlanDagSpec(
  execution: Record<string, RunExecutionPlanNode> | null | undefined,
): ResolvedDagSpec | null {
  if (!execution) return null

  return {
    nodes: Object.entries(execution)
      .map(([nodeId, node]) => toResolvedDagNode(nodeId, node))
      .filter((node): node is ResolvedDagNode => node !== null),
    edges: [],
  }
}

export function getRunInspectDagSpec(
  runInspect: RunInspect | null | undefined,
): ResolvedDagSpec | null {
  return executionPlanDagSpec(runInspect?.execution_plan_payload?.execution)
}

export function getRunInspectProvenanceNodes(
  runInspect: RunInspect | null | undefined,
): RunInspectProvenanceNode[] {
  const execution = runInspect?.execution_plan_payload?.execution
  if (!execution) return []

  return Object.entries(execution).map(([nodeId, node]) => toProvenanceNode(nodeId, node))
}
