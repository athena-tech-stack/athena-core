import type {
  Artifact,
  DeletedExecutionOutput,
  RunGraphProjection,
  RunAttemptProjection,
  RunRuntimeChildProjection,
} from '@/types'

export interface ArtifactCallFolder {
  id: string
  nodeId: string
  attempt: Artifact['producer_attempt']
  label: string
  artifacts: Artifact[]
  deletedOutputs: DeletedExecutionOutput[]
  children: ArtifactCallFolder[]
  loadedItemCount: number
}

interface CallLocation {
  label: string
  parentNodeId: string | null
  order: number
}

export function buildArtifactCallTree(
  artifacts: Artifact[],
  attempts: RunAttemptProjection[] | undefined,
  graph: RunGraphProjection | null | undefined,
  runtimeChildren: Record<string, RunRuntimeChildProjection> | undefined,
  runId: string,
): { roots: ArtifactCallFolder[]; folders: ArtifactCallFolder[] } {
  const locations = new Map<string, CallLocation>()
  graph?.nodes?.forEach((node, order) => {
    locations.set(node.id, {
      label: node.label || node.id,
      parentNodeId: null,
      order,
    })
  })
  Object.entries(runtimeChildren ?? {}).forEach(([parentNodeId, projection]) => {
    projection.children.forEach((child, order) => {
      locations.set(child.node_id, {
        label: child.label || child.node_id,
        parentNodeId,
        order,
      })
    })
  })

  const byNode = new Map<string, ArtifactCallFolder>()
  const attemptByNode = new Map<string, RunAttemptProjection>()
  const attemptOrder = new Map<string, number>()
  const seenDeletedOutputIds = new Set<string>()
  const ensureFolder = (nodeId: string) => {
    let folder = byNode.get(nodeId)
    if (!folder) {
      folder = {
        id: `producer-${nodeId}`,
        nodeId,
        attempt: null,
        label: nodeId === '_root'
          ? 'Run outputs'
          : (locations.get(nodeId)?.label ?? nodeId),
        artifacts: [],
        deletedOutputs: [],
        children: [],
        loadedItemCount: 0,
      }
      byNode.set(nodeId, folder)
    }
    return folder
  }

  attempts?.forEach((attempt, index) => {
    if (attempt.node_id === '__workflow__') return
    attemptByNode.set(attempt.node_id, attempt)
    attemptOrder.set(attempt.node_id, index)
    Object.values(attempt.deleted_outputs ?? {}).forEach((output) => {
      if (seenDeletedOutputIds.has(output.id)) return
      seenDeletedOutputIds.add(output.id)
      ensureFolder(attempt.node_id || '_root').deletedOutputs.push(output)
    })
  })
  artifacts.forEach((artifact) => {
    // Workflow return references belong to run I/O, not another producer folder.
    if ((artifact.output_node_id ?? artifact.node_id) === '__workflow__') return
    ensureFolder(artifact.output_node_id ?? artifact.node_id ?? '_root').artifacts.push(artifact)
  })

  // Materialize only ancestors of visible items. The run projection owns the
  // call hierarchy; the artifact list owns which folders appear in this pane.
  for (const folder of [...byNode.values()]) {
    let parentNodeId = locations.get(folder.nodeId)?.parentNodeId
    while (parentNodeId) {
      ensureFolder(parentNodeId)
      parentNodeId = locations.get(parentNodeId)?.parentNodeId
    }
  }

  const roots: ArtifactCallFolder[] = []
  for (const folder of byNode.values()) {
    const parentNodeId = locations.get(folder.nodeId)?.parentNodeId
    const parent = parentNodeId ? byNode.get(parentNodeId) : undefined
    if (parent) parent.children.push(folder)
    else roots.push(folder)
  }

  // Attempts add a level only when more than one has visible artifacts.
  for (const folder of byNode.values()) {
    const byAttempt = new Map<string, Artifact[]>()
    for (const artifact of folder.artifacts) {
      if (!artifact.producer_attempt || artifact.run_id !== runId) continue
      const id = artifact.producer_attempt.id
      const items = byAttempt.get(id) ?? []
      items.push(artifact)
      byAttempt.set(id, items)
    }
    if (byAttempt.size < 2) continue
    folder.artifacts = folder.artifacts.filter((artifact) => !artifact.producer_attempt || artifact.run_id !== runId)
    for (const [id, items] of byAttempt) {
      const attempt = items[0].producer_attempt!
      folder.children.push({
        id: `${folder.id}-attempt-${id}`,
        nodeId: folder.nodeId,
        attempt,
        label: `Attempt #${attempt.number}`,
        artifacts: items,
        deletedOutputs: [],
        children: [],
        loadedItemCount: items.length,
      })
    }
  }

  const compareFolders = (
    left: ArtifactCallFolder,
    right: ArtifactCallFolder,
  ) => {
    if (left.attempt && right.attempt) return right.attempt.number - left.attempt.number
    const leftLocation = locations.get(left.nodeId)
    const rightLocation = locations.get(right.nodeId)
    const leftAttempt = attemptByNode.get(left.nodeId)
    const rightAttempt = attemptByNode.get(right.nodeId)
    if (
      leftLocation?.parentNodeId && rightLocation?.parentNodeId
      && leftAttempt && rightAttempt
    ) {
      const byCallTime = leftAttempt.created_at.localeCompare(rightAttempt.created_at)
      if (byCallTime) return byCallTime
    }
    if (leftLocation && rightLocation) return leftLocation.order - rightLocation.order
    if (leftLocation) return -1
    if (rightLocation) return 1
    if (leftAttempt && rightAttempt) {
      const byCallTime = leftAttempt.created_at.localeCompare(rightAttempt.created_at)
      if (byCallTime) return byCallTime
      return (attemptOrder.get(left.nodeId) ?? 0)
        - (attemptOrder.get(right.nodeId) ?? 0)
    }
    if (leftAttempt) return -1
    if (rightAttempt) return 1
    return 0
  }
  const countAndSort = (folder: ArtifactCallFolder): number => {
    folder.children.sort(compareFolders)
    folder.loadedItemCount = folder.artifacts.length
      + folder.deletedOutputs.length
      + folder.children.reduce((count, child) => count + countAndSort(child), 0)
    return folder.loadedItemCount
  }
  roots.sort(compareFolders)
  roots.forEach(countAndSort)

  const folders: ArtifactCallFolder[] = []
  const collectFolders = (folder: ArtifactCallFolder) => {
    folders.push(folder)
    folder.children.forEach(collectFolders)
  }
  roots.forEach(collectFolders)

  return { roots, folders }
}
