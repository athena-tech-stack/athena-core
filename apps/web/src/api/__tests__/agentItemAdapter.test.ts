import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { describe, expect, it } from 'vitest'

import {
  agentItemEntry,
  exactValue,
} from '../agentItemAdapter'
import {
  AgentApprovalRequestKind,
  AgentItemSchema,
  type AgentItem,
} from '../generated/proto/athena/session/v1/agent_pb'
import { sessionStream } from '../sessionAdapter'
import { SessionStreamPayloadSchema, type SessionStreamPayload } from '../generated/proto/athena/session/v1/stream_pb'
import { ValueSchema } from '../generated/proto/athena/value/v1/value_pb'

const CREATED_AT = timestampFromDate(new Date('2026-03-22T09:00:00.123Z'))

function streamMessage(item: AgentItem) {
  return create(SessionStreamPayloadSchema, { payload: { case: 'entry', value: item } })
}

function streamEntry(message: SessionStreamPayload) {
  const event = sessionStream(message)
  if (event.type !== 'entry') throw new Error('expected entry event')
  return event.entry
}

function wireEntry(item: AgentItem) {
  const history = agentItemEntry(item)
  expect(streamEntry(streamMessage(item))).toEqual(history)
  return history
}

describe('canonical Agent item browser projection', () => {
  it('preserves arbitrary-size integers and rejects duplicate object fields', () => {
    const integer = create(ValueSchema, {
      kind: {
        case: 'integerDecimal',
        value: '1234567890123456789012345678901234567890',
      },
    })
    expect(exactValue(integer)).toBe(1234567890123456789012345678901234567890n)

    const duplicate = create(ValueSchema, {
      kind: {
        case: 'objectValue',
        value: {
          fields: [
            { name: 'same', value: integer },
            { name: 'same', value: integer },
          ],
        },
      },
    })
    expect(() => exactValue(duplicate)).toThrow('repeats field')
  })

  it('maps typed tool calls and results by Athena call_id', () => {
    const input = create(ValueSchema, {
      kind: {
        case: 'objectValue',
        value: {
          fields: [{
            name: 'count',
            value: create(ValueSchema, {
              kind: { case: 'integerDecimal', value: '9007199254740993' },
            }),
          }],
        },
      },
    })
    const call = wireEntry(create(AgentItemSchema, {
      id: 'item-call',
      agentId: 'agent-1',
      sequence: 4n,
      createdAt: CREATED_AT,
      content: {
        case: 'toolCall',
        value: {
          callId: 'stable-call',
          providerCallId: 'provider-call',
          toolName: 'evaluate',
          input,
        },
      },
    }))
    const result = wireEntry(create(AgentItemSchema, {
      id: 'item-result',
      agentId: 'agent-1',
      sequence: 5n,
      createdAt: CREATED_AT,
      content: {
        case: 'toolResult',
        value: {
          callId: 'stable-call',
          toolName: 'evaluate',
          content: 'done',
          isError: false,
          status: 'completed',
          output: create(ValueSchema, {
            kind: {
              case: 'objectValue',
              value: {
                fields: [{
                  name: 'exact_count',
                  value: create(ValueSchema, {
                    kind: { case: 'integerDecimal', value: '9007199254740993' },
                  }),
                }],
              },
            },
          }),
        },
      },
    }))

    expect(call.output?.metadata).toMatchObject({
      turn_call_id: 'stable-call',
      tool_use_id: 'provider-call',
      input: { count: 9007199254740993n },
    })
    expect(result.output?.metadata).toMatchObject({
      turn_call_id: 'stable-call',
      tool_name: 'evaluate',
      output: { exact_count: 9007199254740993n },
      is_error: false,
      state: 'completed',
    })
  })

  it('retains outcome-unknown tool result facts across typed and live projections', () => {
    const result = wireEntry(create(AgentItemSchema, {
      id: 'item-result',
      agentId: 'agent-1',
      sequence: 5n,
      createdAt: CREATED_AT,
      content: {
        case: 'toolResult',
        value: {
          callId: 'stable-call',
          toolName: 'apply_patch',
          content: 'The external side-effect outcome is unknown.',
          isError: true,
          status: 'outcome_unknown',
          output: create(ValueSchema, {
            kind: {
              case: 'objectValue',
              value: {
                fields: [{
                  name: 'value',
                  value: create(ValueSchema, {
                    kind: { case: 'stringValue', value: 'outcome unknown' },
                  }),
                }],
              },
            },
          }),
        },
      },
    }))
    const live = streamEntry(streamMessage(create(AgentItemSchema, {
      id: 'item-live-result', agentId: 'agent-1', sequence: 6n, createdAt: CREATED_AT,
      content: { case: 'toolResult', value: {
        callId: 'stable-call', toolName: 'apply_patch',
        content: 'The external side-effect outcome is unknown.', isError: true,
        status: 'outcome_unknown', output: create(ValueSchema, { kind: { case: 'objectValue', value: {
          fields: [{ name: 'value', value: create(ValueSchema, { kind: { case: 'stringValue', value: 'outcome unknown' } }) }],
        } } }),
      } },
    })))

    expect(result.output?.metadata).toMatchObject({
      turn_call_id: 'stable-call',
      tool_name: 'apply_patch',
      output: { value: 'outcome unknown' },
      is_error: true,
      state: 'outcome_unknown',
    })
    expect(live.output?.metadata).toMatchObject({
      turn_call_id: 'stable-call',
      tool_name: 'apply_patch',
      output: { value: 'outcome unknown' },
      is_error: true,
      state: 'outcome_unknown',
    })
  })

  it('preserves receipt and operation identity on typed and live user messages', () => {
    const sent = create(AgentItemSchema, {
      id: 'item-user',
      agentId: 'agent-1',
      sequence: 3n,
      createdAt: CREATED_AT,
      content: {
        case: 'userMessage',
        value: {
          text: 'queued',
          receiptId: 'receipt-typed',
          idempotencyKey: 'operation-typed',
          sender: { agentId: 'sender', sessionId: 'origin' },
        },
      },
    })
    const typed = wireEntry(sent)
    const live = streamEntry(streamMessage(create(AgentItemSchema, {
      id: 'item-live-user', agentId: 'agent-1', sequence: 4n, createdAt: CREATED_AT,
      content: { case: 'userMessage', value: {
        text: 'queued live', receiptId: 'receipt-live', idempotencyKey: 'operation-live',
      } },
    })))

    expect(typed.output?.metadata.sender).toEqual({ agent_id: 'sender', session_id: 'origin' })
    expect(streamEntry(streamMessage(sent)).output?.metadata.sender).toEqual(typed.output?.metadata.sender)
    expect(live.output?.metadata.sender).toBeUndefined()
    expect(typed.output?.metadata.receipt_id).toBe('receipt-typed')
    expect(typed.output?.metadata.idempotency_key).toBe('operation-typed')
    expect(live.output?.metadata.receipt_id).toBe('receipt-live')
    expect(live.output?.metadata.idempotency_key).toBe('operation-live')
    expect(live).not.toHaveProperty('directive_id')
    expect(live).not.toHaveProperty('source_event_id')
  })

  it('uses only the server-redacted public question response text', () => {
    const entry = wireEntry(create(AgentItemSchema, {
      id: 'item-answer',
      agentId: 'agent-1',
      sequence: 6n,
      createdAt: CREATED_AT,
      content: {
        case: 'input',
        value: {
          callId: 'question-call',
          interaction: {
            case: 'response',
            value: {
              requestId: 'request-1',
              answers: [{
                questionId: 'environment',
                answer: { case: 'single', value: 'Staging' },
              }],
              redactedQuestionIds: ['secret'],
              publicText: '- API token: [redacted]',
            },
          },
        },
      },
    }))

    expect(entry.display_text).toBe('- API token: [redacted]')
    expect(entry.output?.content).toBe('- API token: [redacted]')
    expect(entry.output).toMatchObject({
      type: 'agent_interaction',
      metadata: { turn_call_id: 'question-call' },
      interaction: {
        kind: 'question_response',
        request_id: 'request-1',
        answers: [{ question_id: 'environment', answer: 'Staging' }],
        redacted_question_ids: ['secret'],
        public_text: '- API token: [redacted]',
      },
    })
    expect(entry).not.toHaveProperty('payload')
  })

  it('maps approval requests and responses as one correlated typed family', () => {
    const request = wireEntry(create(AgentItemSchema, {
      id: 'approval-request',
      agentId: 'agent-1',
      sequence: 7n,
      createdAt: CREATED_AT,
      content: {
        case: 'approval',
        value: {
          callId: 'approval-call',
          callState: 'waiting_approval',
          interaction: {
            case: 'request',
            value: {
              requestId: 'permission-1',
              kind: AgentApprovalRequestKind.TOOL,
              summary: 'Run the formatter?',
              reason: 'Files will change',
              toolName: 'format_repo',
              parameters: create(ValueSchema, {
                kind: { case: 'integerDecimal', value: '9007199254740993' },
              }),
              command: ['ruff', 'format'],
              cwd: '/repo',
              fileChanges: [{ path: 'main.py', kind: 'modify' }],
              ordinal: 2,
              total: 3,
            },
          },
        },
      },
    }))
    const response = wireEntry(create(AgentItemSchema, {
      id: 'approval-response',
      agentId: 'agent-1',
      sequence: 8n,
      createdAt: CREATED_AT,
      content: {
        case: 'approval',
        value: {
          callId: 'approval-call',
          callState: 'ready',
          interaction: {
            case: 'response',
            value: { requestId: 'permission-1', approved: true },
          },
        },
      },
    }))

    expect(request.output).toMatchObject({
      type: 'agent_interaction',
      metadata: { turn_call_id: 'approval-call', state: 'waiting_approval' },
      interaction: {
        kind: 'approval_request',
        request_id: 'permission-1',
        approval_kind: 'tool',
        parameters: 9007199254740993n,
        ordinal: 2,
        total: 3,
      },
    })
    expect(response.output).toMatchObject({
      type: 'agent_interaction',
      metadata: { turn_call_id: 'approval-call', state: 'ready' },
      interaction: {
        kind: 'approval_response',
        request_id: 'permission-1',
        approved: true,
      },
    })
  })

  it('maps typed questions and interrupts without consulting live JSON', () => {
    const question = wireEntry(create(AgentItemSchema, {
      id: 'question-request',
      agentId: 'agent-1',
      sequence: 9n,
      createdAt: CREATED_AT,
      content: {
        case: 'input',
        value: {
          callId: 'question-call',
          requestState: 'cancelled',
          interaction: {
            case: 'request',
            value: {
              requestId: 'question-1',
              questions: [{
                questionId: 'token',
                question: 'Which token?',
                header: 'Credential',
                options: [{ label: 'Personal', description: 'Use your token' }],
                multiSelect: false,
                allowOther: true,
                secret: true,
              }],
              ordinal: 1,
              total: 1,
            },
          },
        },
      },
    }))
    const interrupted = wireEntry(create(AgentItemSchema, {
      id: 'interrupt',
      agentId: 'agent-1',
      sequence: 10n,
      createdAt: CREATED_AT,
      content: { case: 'interrupt', value: { reason: 'Stopped by user' } },
    }))

    expect(question.output).toMatchObject({
      type: 'agent_interaction',
      metadata: { turn_call_id: 'question-call', questionResolution: 'Cancelled' },
      interaction: {
        kind: 'question_request',
        request_id: 'question-1',
        questions: [{
          question_id: 'token',
          question: 'Which token?',
          secret: true,
        }],
      },
    })
    expect(interrupted.output).toMatchObject({
      type: 'agent_interaction',
      interaction: { kind: 'interrupt', reason: 'Stopped by user' },
    })
  })

  it('rejects an unspecified governed approval kind', () => {
    expect(() => wireEntry(create(AgentItemSchema, {
      id: 'bad-approval',
      agentId: 'agent-1',
      sequence: 11n,
      createdAt: CREATED_AT,
      content: {
        case: 'approval',
        value: {
          interaction: {
            case: 'request',
            value: {
              requestId: 'permission-2',
              kind: AgentApprovalRequestKind.UNSPECIFIED,
              summary: 'Unknown',
            },
          },
        },
      },
    }))).toThrow('unspecified kind')
  })

  it('preserves the canonical stream identity without a raw payload escape hatch', () => {
    const entry = wireEntry(create(AgentItemSchema, {
      id: 'item-live', agentId: 'agent-1', sequence: 7n, createdAt: CREATED_AT,
      content: { case: 'assistantMessage', value: { text: 'hello', streamId: 'stream-1' } },
    }))
    expect(entry.output?.metadata.stream_id).toBe('stream-1')
    expect(entry.output?.metadata.receipt_id).toBeUndefined()
    expect(entry).not.toHaveProperty('payload')
    expect(entry).not.toHaveProperty('directive_id')
    expect(entry).not.toHaveProperty('source_event_id')
  })

  it('rejects unset live payloads and canonical content', () => {
    expect(() => streamEntry(create(SessionStreamPayloadSchema))).toThrow()
    expect(() => streamEntry(streamMessage(create(AgentItemSchema, {
      id: 'empty', agentId: 'agent-1', sequence: 1n, createdAt: CREATED_AT,
    })))).toThrow('omitted its content')
  })

})
