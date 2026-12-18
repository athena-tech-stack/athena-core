import { protoTimestampIso } from './protoTimestamp'

import {
  AgentApprovalRequestKind,
  type AgentItem,
} from './generated/proto/athena/session/v1/agent_pb'
import type { Value } from './generated/proto/athena/value/v1/value_pb'
import { messageAttachment } from './messageAttachmentAdapter'
import type {
  ExactObject,
  ExactValue,
  SessionEntry,
  SessionEntrySignal,
  SessionOutput,
} from '@/types'


function requiredValue(value: Value | undefined, field: string): Value {
  if (!value) throw new Error(`Canonical Agent item omitted ${field}`)
  return value
}

function safeInteger(value: bigint, field: string): number | bigint {
  if (value <= BigInt(Number.MAX_SAFE_INTEGER) && value >= BigInt(Number.MIN_SAFE_INTEGER)) {
    return Number(value)
  }
  if (field === 'Agent item sequence') {
    throw new Error(`${field} exceeds the browser's exact sortable range`)
  }
  return value
}

function integerDecimal(value: string): number | bigint {
  if (!/^(?:0|[1-9][0-9]*|-[1-9][0-9]*)$/.test(value)) {
    throw new Error('Canonical Value contains a non-canonical integer')
  }
  return safeInteger(BigInt(value), 'Value integer')
}

function blobRef(value: Extract<Value['kind'], { case: 'blobRef' }>['value']): ExactValue {
  return {
    $athenaValue: 'blob_ref',
    blobId: value.blobId,
    contentDigest: value.contentDigest,
    sizeBytes: safeInteger(value.sizeBytes, 'Blob size'),
    ...(value.mediaType !== undefined ? { mediaType: value.mediaType } : {}),
    ...(value.codec !== undefined ? { codec: value.codec } : {}),
  }
}

/**
 * Closed conversion from the canonical Value oneof. Arbitrary-size integers
 * remain bigint when a JavaScript number could not represent them exactly.
 */
export function exactValue(value: Value): ExactValue {
  switch (value.kind.case) {
    case 'nullValue':
      return null
    case 'boolValue':
    case 'stringValue':
      return value.kind.value
    case 'integerDecimal':
      return integerDecimal(value.kind.value)
    case 'floatValue':
      if (!Number.isFinite(value.kind.value)) {
        throw new Error('Canonical Value contains a non-finite float')
      }
      return value.kind.value
    case 'inlineBytes':
      return {
        $athenaValue: 'inline_bytes',
        data: value.kind.value.data,
        ...(value.kind.value.mediaType !== undefined
          ? { mediaType: value.kind.value.mediaType }
          : {}),
      }
    case 'blobRef':
      return blobRef(value.kind.value)
    case 'artifactRef':
      return {
        $athenaValue: 'artifact_ref',
        artifactId: value.kind.value.artifactId,
        ...(value.kind.value.name !== undefined ? { name: value.kind.value.name } : {}),
        ...(value.kind.value.externalUri !== undefined
          ? { externalUri: value.kind.value.externalUri }
          : {}),
        ...(value.kind.value.content !== undefined
          ? {
              content: {
                $athenaValue: 'blob_ref',
                blobId: value.kind.value.content.blobId,
                contentDigest: value.kind.value.content.contentDigest,
                sizeBytes: safeInteger(value.kind.value.content.sizeBytes, 'Blob size'),
                ...(value.kind.value.content.mediaType !== undefined
                  ? { mediaType: value.kind.value.content.mediaType }
                  : {}),
                ...(value.kind.value.content.codec !== undefined
                  ? { codec: value.kind.value.content.codec }
                  : {}),
              },
            }
          : {}),
      }
    case 'listRef':
      return { $athenaValue: 'list_ref', executionOutputId: value.kind.value.executionOutputId, itemCount: safeInteger(value.kind.value.itemCount, 'List length') }
    case 'listValue':
      return value.kind.value.items.map(exactValue)
    case 'objectValue': {
      const result = Object.create(null) as ExactObject
      for (const field of value.kind.value.fields) {
        if (Object.prototype.hasOwnProperty.call(result, field.name)) {
          throw new Error(`Canonical Value object repeats field ${JSON.stringify(field.name)}`)
        }
        Object.defineProperty(result, field.name, {
          configurable: true,
          enumerable: true,
          value: exactValue(requiredValue(field.value, `object field ${field.name}`)),
          writable: true,
        })
      }
      return result
    }
    case 'encodedValue': {
      const encoded = value.kind.value
      let body: Uint8Array | ExactValue
      switch (encoded.body.case) {
        case 'inlineBytes':
          body = encoded.body.value
          break
        case 'blob':
          body = {
            $athenaValue: 'blob_ref',
            blobId: encoded.body.value.blobId,
            contentDigest: encoded.body.value.contentDigest,
            sizeBytes: safeInteger(encoded.body.value.sizeBytes, 'Blob size'),
            ...(encoded.body.value.mediaType !== undefined
              ? { mediaType: encoded.body.value.mediaType }
              : {}),
            ...(encoded.body.value.codec !== undefined
              ? { codec: encoded.body.value.codec }
              : {}),
          }
          break
        default:
          throw new Error('Canonical encoded Value omitted its body')
      }
      return {
        $athenaValue: 'encoded',
        codec: encoded.codec,
        body,
        ...(encoded.mediaType !== undefined ? { mediaType: encoded.mediaType } : {}),
        ...(encoded.schemaUri !== undefined ? { schemaUri: encoded.schemaUri } : {}),
      }
    }
    default:
      throw new Error('Canonical Agent item contains an unset Value')
  }
}


function sequenceNumber(sequence: bigint): number {
  return safeInteger(sequence, 'Agent item sequence') as number
}

function requiredTimestamp(item: AgentItem): string {
  if (!item.createdAt) throw new Error('Canonical Agent item omitted created_at')
  return protoTimestampIso(item.createdAt)
}

function metadata(item: AgentItem) {
  return {
    entry_id: item.id,
    seq: sequenceNumber(item.sequence),
  }
}

export function approvalKind(kind: AgentApprovalRequestKind): 'command' | 'file_change' | 'tool' {
  switch (kind) {
    case AgentApprovalRequestKind.COMMAND:
      return 'command'
    case AgentApprovalRequestKind.FILE_CHANGE:
      return 'file_change'
    case AgentApprovalRequestKind.TOOL:
      return 'tool'
    default:
      throw new Error('Canonical Agent approval request contains an unspecified kind')
  }
}

function questionAnswer(
  answer: Extract<
    Extract<AgentItem['content'], { case: 'input' }>['value']['interaction'],
    { case: 'response' }
  >['value']['answers'][number],
) {
  switch (answer.answer.case) {
    case 'single':
      return { question_id: answer.questionId, answer: answer.answer.value }
    case 'multiple':
      return { question_id: answer.questionId, answer: [...answer.answer.value.values] }
    default:
      throw new Error('Canonical Agent question response omitted an answer value')
  }
}

/**
 * Map the governed AgentItem oneof into the browser's closed presentation
 * model. This module, not components, owns transport interpretation.
 */
export function agentItemEntry(item: AgentItem): SessionEntry {
  const seq = sequenceNumber(item.sequence)
  const base = {
    id: item.id,
    transcript_id: item.agentId,
    seq,
    signals: [] as SessionEntrySignal[],
    created_at: requiredTimestamp(item),
  }
  switch (item.content.case) {
    case 'userMessage': {
      const attachments = item.content.value.attachments.map(messageAttachment)
      const output: SessionOutput = {
        type: 'text',
        content: item.content.value.text,
        metadata: {
          ...metadata(item),
          role: 'user',
          kind: 'user_message',
          ...(item.content.value.sender && {
            sender: {
              agent_id: item.content.value.sender.agentId,
              session_id: item.content.value.sender.sessionId,
              display_name: item.content.value.sender.displayName,
            },
          }),
          receipt_id: item.content.value.receiptId,
          idempotency_key: item.content.value.idempotencyKey,
          ...(attachments.length > 0 ? { attachments } : {}),
        },
      }
      return {
        ...base,
        kind: 'user_message',
        display_text: item.content.value.text,
        output,
      }
    }
    case 'assistantMessage':
      return {
        ...base,
        kind: 'assistant_text',
        display_text: item.content.value.text,
        output: {
          type: 'text',
          content: item.content.value.text,
          metadata: {
            ...metadata(item), role: 'assistant', kind: 'assistant_text',
            ...(item.content.value.streamId !== undefined ? { stream_id: item.content.value.streamId } : {}),
          },
        },
      }
    case 'toolCall': {
      const input = exactValue(requiredValue(item.content.value.input, 'tool-call input'))
      return {
        ...base,
        kind: 'tool_call',
        display_text: null,
        output: {
          type: 'tool_call',
          content: `Using tool: ${item.content.value.toolName}`,
          metadata: {
            ...metadata(item),
            role: 'assistant',
            tool_name: item.content.value.toolName,
            ...(item.content.value.state !== undefined ? { state: item.content.value.state } : {}),
            turn_call_id: item.content.value.callId,
            ...(item.content.value.providerCallId !== undefined
              ? { tool_use_id: item.content.value.providerCallId }
              : {}),
            input,
          },
        },
      }
    }
    case 'toolResult': {
      const output = exactValue(requiredValue(item.content.value.output, 'tool-result output'))
      return {
        ...base,
        kind: 'tool_result',
        signals: item.content.value.runTargetId ? [{ kind: 'run_target', run_id: item.content.value.runTargetId }] : [],
        display_text: null,
        output: {
          type: 'tool_result',
          content: item.content.value.content,
          metadata: {
            ...metadata(item),
            turn_call_id: item.content.value.callId,
            ...(item.content.value.providerCallId !== undefined
              ? { tool_use_id: item.content.value.providerCallId }
              : {}),
            tool_name: item.content.value.toolName,
            output,
            is_error: item.content.value.isError,
            state: item.content.value.status,
          },
        },
      }
    }
    case 'approval':
      switch (item.content.value.interaction.case) {
        case 'request': {
          const request = item.content.value.interaction.value
          const interaction = {
            kind: 'approval_request' as const,
            request_id: request.requestId,
            approval_kind: approvalKind(request.kind),
            summary: request.summary,
            ...(request.reason !== undefined ? { reason: request.reason } : {}),
            ...(request.toolName !== undefined ? { tool_name: request.toolName } : {}),
            ...(request.parameters !== undefined
              ? { parameters: exactValue(request.parameters) }
              : {}),
            command: [...request.command],
            ...(request.cwd !== undefined ? { cwd: request.cwd } : {}),
            file_changes: request.fileChanges.map((change) => ({
              path: change.path,
              kind: change.kind,
            })),
            ordinal: request.ordinal,
            total: request.total,
          }
          return {
            ...base,
            kind: 'permission_request',
            display_text: request.summary,
            output: {
              type: 'agent_interaction',
              content: request.summary,
              interaction,
              metadata: {
                ...metadata(item),
                kind: 'permission_request',
                turn_call_id: item.content.value.callId,
                state: item.content.value.callState,
              },
            },
          }
        }
        case 'response': {
          const response = item.content.value.interaction.value
          const content = response.approved
            ? 'Approved session permission request.'
            : 'Rejected session permission request.'
          return {
            ...base,
            kind: 'manual_response',
            display_text: content,
            output: {
              type: 'agent_interaction',
              content,
              interaction: {
                kind: 'approval_response',
                request_id: response.requestId,
                approved: response.approved,
              },
              metadata: {
                ...metadata(item),
                kind: 'manual_response',
                turn_call_id: item.content.value.callId,
                state: item.content.value.callState,
              },
            },
          }
        }
        default:
          throw new Error('Canonical Agent approval item omitted its interaction')
      }
    case 'input':
      switch (item.content.value.interaction.case) {
        case 'request': {
          const request = item.content.value.interaction.value
          const interaction = {
            kind: 'question_request' as const,
            request_id: request.requestId,
            questions: request.questions.map((question) => ({
              question_id: question.questionId,
              question: question.question,
              header: question.header,
              options: question.options.map((option) => ({
                label: option.label,
                description: option.description,
              })),
              multi_select: question.multiSelect,
              allow_other: question.allowOther,
              secret: question.secret,
            })),
            ordinal: request.ordinal,
            total: request.total,
          }
          return {
            ...base,
            kind: 'session_question',
            display_text: request.questions.map((question) => question.question).join('\n'),
            output: {
              type: 'agent_interaction',
              content: interaction.questions.map((question) => question.question).join('\n'),
              interaction,
              metadata: {
                ...metadata(item),
                ...(item.content.value.callId ? { turn_call_id: item.content.value.callId } : {}),
                kind: 'session_question',
                questionResolution: item.content.value.requestState === 'cancelled'
                  ? 'Cancelled'
                  : item.content.value.requestState === 'resolved' ? 'Answered' : undefined,
              },
            },
          }
        }
        case 'response': {
          const response = item.content.value.interaction.value
          const content = response.publicText
          return {
            ...base,
            kind: 'manual_response',
            display_text: content,
            output: {
              type: 'agent_interaction',
              content,
              interaction: {
                kind: 'question_response',
                request_id: response.requestId,
                answers: response.answers.map(questionAnswer),
                redacted_question_ids: [...response.redactedQuestionIds],
                public_text: response.publicText,
              },
              metadata: {
                ...metadata(item),
                ...(item.content.value.callId ? { turn_call_id: item.content.value.callId } : {}),
                kind: 'manual_response',
              },
            },
          }
        }
        default:
          throw new Error('Canonical Agent input item omitted its interaction')
      }
    case 'systemMessage':
      return {
        ...base,
        kind: 'system_notice',
        display_text: item.content.value.text,
        output: {
          type: 'text',
          content: item.content.value.text,
          metadata: { ...metadata(item), role: 'assistant', kind: 'system_notice' },
        },
      }
    case 'interrupt':
      return {
        ...base,
        kind: 'interrupt_requested',
        display_text: item.content.value.reason ?? 'Agent stopped.',
        output: {
          type: 'agent_interaction',
          content: item.content.value.reason ?? 'Agent stopped.',
          interaction: {
            kind: 'interrupt',
            ...(item.content.value.reason !== undefined
              ? { reason: item.content.value.reason }
              : {}),
          },
          metadata: { ...metadata(item), kind: 'interrupt_requested' },
        },
      }
    default:
      throw new Error('Canonical Agent item omitted its content')
  }
}
