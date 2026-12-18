import { toJson } from '@bufbuild/protobuf'
import { describe, expect, it } from 'vitest'

import { RuntimeInputSchema } from '@/api/generated/proto/athena/execution/v1/output_pb'
import type { WorkflowInputSpec } from '@athena/contracts/generated/shared-contracts'
import {
  formatProjectedValue,
  hasDeclaredDefault,
  projectedDefaultValue,
  jsonWorkflowInputDraft,
  seedWorkflowInputDraft,
  workflowInputCommands,
  workflowInputErrors,
} from '../workflowInputs'

describe('workflow input drafts', () => {
  it('distinguishes no default from an explicit null default', () => {
    const missing: WorkflowInputSpec = {
      name: 'missing',
      type: 'control_value',
      required: true,
      json_schema: { type: 'string' },
    }
    const explicitNull: WorkflowInputSpec = {
      name: 'nullable',
      type: 'control_value',
      required: false,
      default: null,
      json_schema: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    }
    expect(hasDeclaredDefault(missing)).toBe(false)
    expect(hasDeclaredDefault(explicitNull)).toBe(true)
    expect(workflowInputErrors(
      [missing, explicitNull],
      {
        missing: seedWorkflowInputDraft(missing),
        nullable: seedWorkflowInputDraft(explicitNull),
      },
    )).toEqual({ missing: 'Required' })
  })

  it('omits untouched defaults and sends only explicit overrides', () => {
    const spec: WorkflowInputSpec = {
      name: 'count',
      type: 'control_value',
      required: false,
      default: { kind: 'integer', decimal: '26' },
      json_schema: { type: 'integer' },
    }
    const pristine = seedWorkflowInputDraft(spec)
    expect(pristine.text).toBe('26')
    expect(workflowInputCommands({ count: pristine })).toEqual({})

    const edited = jsonWorkflowInputDraft('27')
    expect(workflowInputCommands({ count: edited })).toEqual({ count: edited.input })
  })

  it('parses nested arbitrary integers without precision loss and preserves field order', () => {
    const draft = jsonWorkflowInputDraft(
      '{"small":1,"huge":9007199254740993123456789,"items":[-7,null]}',
    )
    expect(draft.error).toBeUndefined()
    expect(draft.input && toJson(RuntimeInputSchema, draft.input)).toEqual({
      object: {
        fields: [
          { name: 'small', value: { newValue: { integerDecimal: '1' } } },
          {
            name: 'huge',
            value: { newValue: { integerDecimal: '9007199254740993123456789' } },
          },
          {
            name: 'items',
            value: {
              list: {
                items: [
                  { newValue: { integerDecimal: '-7' } },
                  { newValue: { nullValue: {} } },
                ],
              },
            },
          },
        ],
      },
    })
  })

  it('displays stored lists without inventing an inline launch value', () => {
    const value = { kind: 'stored_list' as const, item_count: '18446744073709551615' }
    expect(formatProjectedValue(value)).toBe('List · 18446744073709551615 items')
    expect(projectedDefaultValue(value)).toBeUndefined()
  })

  it('reports malformed JSON and duplicate object fields', () => {
    expect(jsonWorkflowInputDraft('{').error).toContain('Expected')
    expect(jsonWorkflowInputDraft('{"a":1,"a":2}').error).toContain('Duplicate')
  })
})
