import type { MessageAttachment } from './generated/proto/athena/session/v1/message_pb'
import { attemptStatus, runStatus } from './runEventAdapter'

function exactNumber(value: bigint): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER) || value < BigInt(Number.MIN_SAFE_INTEGER)) {
    throw new Error('Attachment size or number exceeds the browser exact integer range')
  }
  return Number(value)
}

export function messageAttachment(message: MessageAttachment) {
  const attachment = message.attachment
  switch (attachment.case) {
    case 'pastedContent': {
      const value = attachment.value
      return { type: 'pasted_content' as const, content: value.content, preview: value.preview,
        lineCount: value.lineCount, charCount: value.charCount }
    }
    case 'node': {
      const value = attachment.value
      return { type: 'node' as const, attachmentId: value.attachmentId, workflowKey: value.workflowKey,
        nodeId: value.nodeId, label: value.label, blockKey: value.blockKey ?? null,
        ...(value.status !== undefined ? { status: attemptStatus(value.status) } : {}) }
    }
    case 'runNode': {
      const value = attachment.value
      return { type: 'run_node' as const, runId: value.runId, nodeId: value.nodeId,
        label: value.label ?? null, blockKey: value.blockKey ?? null,
        status: value.status !== undefined ? attemptStatus(value.status) : null }
    }
    case 'run': {
      const value = attachment.value
      return { type: 'run' as const, runId: value.runId, runName: value.runName ?? null,
        runNumber: exactNumber(value.runNumber), status: runStatus(value.status), nodeCount: value.nodeCount ?? null,
        ...(value.errorMessage !== undefined ? { errorMessage: value.errorMessage } : {}),
        ...(value.failedNode !== undefined ? { failedNode: value.failedNode } : {}) }
    }
    case 'artifact': {
      const value = attachment.value
      return { type: 'artifact' as const, artifactId: value.artifactId, artifactName: value.artifactName,
        contentHash: value.contentHash ?? null, sizeBytes: value.sizeBytes !== undefined ? exactNumber(value.sizeBytes) : null,
        nodeId: value.nodeId ?? null, runId: value.runId ?? null }
    }
    case 'workflow': {
      const value = attachment.value
      return { type: 'workflow' as const, attachmentId: value.attachmentId, workflowKey: value.workflowKey,
        workflowName: value.workflowName, nodeCount: value.nodeCount }
    }
    default: throw new Error('Message attachment omitted its variant')
  }
}
