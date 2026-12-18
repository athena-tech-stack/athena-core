import { create, toJson } from '@bufbuild/protobuf'
import { MessageAttachmentInputSchema, type MessageAttachmentInputJson } from '@/api/generated/proto/athena/session/v1/message_pb'
import type { messageAttachment } from '@/api/messageAttachmentAdapter'

export type Attachment = ReturnType<typeof messageAttachment>
type SessionMessageNodeAttachment = Extract<Attachment, { type: 'node' }>
type SessionMessageRunNodeAttachment = Extract<Attachment, { type: 'run_node' }>
export type AttachmentType = Attachment['type']

/** Submit identities only. The server projects the accepted message's metadata. */
export function messageAttachmentInput(attachment: Attachment): MessageAttachmentInputJson {
  switch (attachment.type) {
    case 'pasted_content': return toJson(MessageAttachmentInputSchema, create(MessageAttachmentInputSchema, { attachment: { case: 'pastedContent', value: { content: attachment.content } } }))
    case 'run': return toJson(MessageAttachmentInputSchema, create(MessageAttachmentInputSchema, { attachment: { case: 'run', value: { runId: attachment.runId } } }))
    case 'run_node': return toJson(MessageAttachmentInputSchema, create(MessageAttachmentInputSchema, { attachment: { case: 'runNode', value: { runId: attachment.runId, nodeId: attachment.nodeId } } }))
    case 'artifact': return toJson(MessageAttachmentInputSchema, create(MessageAttachmentInputSchema, { attachment: { case: 'artifact', value: { artifactId: attachment.artifactId } } }))
    case 'workflow': return toJson(MessageAttachmentInputSchema, create(MessageAttachmentInputSchema, { attachment: { case: 'workflow', value: { attachmentId: attachment.attachmentId, workflowKey: attachment.workflowKey } } }))
    case 'node': return toJson(MessageAttachmentInputSchema, create(MessageAttachmentInputSchema, { attachment: { case: 'node', value: { attachmentId: attachment.attachmentId, workflowKey: attachment.workflowKey, nodeId: attachment.nodeId } } }))
  }
}

/** The canonical client-side display for one message attachment. */
interface AttachmentDisplay {
  kind: string
  primary: string
  secondary?: string
  mono?: boolean
}

export function attachmentDisplay(attachment: Attachment): AttachmentDisplay {
  switch (attachment.type) {
    case 'pasted_content':
      return {
        kind: 'pasted',
        primary: `"${attachment.preview}"`,
        secondary: `${attachment.charCount.toLocaleString()} chars`,
        mono: true,
      }
    case 'node':
      return { kind: 'node', primary: attachment.label, secondary: attachment.nodeId }
    case 'run_node':
      return { kind: 'node', primary: attachment.label ?? attachment.nodeId, secondary: attachment.nodeId }
    case 'run':
      return {
        kind: 'run',
        primary: attachment.runName || `#${attachment.runNumber}`,
      }
    case 'artifact':
      return {
        kind: 'artifact',
        primary: attachment.artifactName,
      }
    case 'workflow':
      return {
        kind: 'workflow',
        primary: attachment.workflowName,
      }
  }
}

interface AttachmentNodeTarget {
  id: string
  label?: string | null
  block_key?: string | null
}

export function attachmentIdFromDiscoverySource(sourceId: string): string | null {
  const prefix = 'attachment:'
  return sourceId.startsWith(prefix) && sourceId.length > prefix.length
    ? sourceId.slice(prefix.length)
    : null
}

function readRequiredString(value: unknown): string | null {
  return typeof value === 'string' && value.length > 0 ? value : null
}

export function attachmentIdentityKey(attachment: Attachment): string {
  switch (attachment.type) {
    case 'pasted_content':
      return JSON.stringify([attachment.type, attachment.content])
    case 'node':
      return JSON.stringify([
        attachment.type,
        attachment.attachmentId,
        attachment.workflowKey,
        attachment.nodeId,
      ])
    case 'run':
      return JSON.stringify([attachment.type, attachment.runId])
    case 'run_node':
      return JSON.stringify([attachment.type, attachment.runId, attachment.nodeId])
    case 'artifact':
      return JSON.stringify([attachment.type, attachment.artifactId])
    case 'workflow':
      return JSON.stringify([
        attachment.type,
        attachment.attachmentId,
        attachment.workflowKey,
      ])
  }
}

function requiredNodeAttachmentFields(
  node: AttachmentNodeTarget,
): { nodeId: string; label: string; blockKey: string | null } | null {
  const nodeId = readRequiredString(node.id)
  if (!nodeId) return null
  return { nodeId, label: readRequiredString(node.label) ?? nodeId, blockKey: node.block_key ?? null }
}

export function buildNodeAttachment(
  node: AttachmentNodeTarget,
  context: {
    attachmentId: string
    workflowKey: string
    status?: string | null
  },
): SessionMessageNodeAttachment | null {
  const fields = requiredNodeAttachmentFields(node)
  const attachmentId = readRequiredString(context.attachmentId)
  const workflowKey = readRequiredString(context.workflowKey)
  const status = readRequiredString(context.status)
  if (!fields || !attachmentId || !workflowKey) return null
  return {
    type: 'node',
    attachmentId,
    workflowKey,
    ...fields,
    ...(status ? { status } : {}),
  }
}

export function buildRunNodeAttachment(
  node: AttachmentNodeTarget,
  context: { runId: string; status?: string | null },
): SessionMessageRunNodeAttachment | null {
  const fields = requiredNodeAttachmentFields(node)
  const runId = readRequiredString(context.runId)
  if (!fields || !runId) return null
  return { type: 'run_node', runId, ...fields, status: readRequiredString(context.status) }
}
