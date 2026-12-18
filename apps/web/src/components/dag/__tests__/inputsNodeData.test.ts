import { describe, it, expect } from 'vitest'
import type { WorkflowInputSpec } from '@athena/contracts/generated/shared-contracts'
import { buildSyntheticInputs, buildSyntheticOutputs } from '../inputsNodeData'

const specs: WorkflowInputSpec[] = [
  {
    name: 'seed',
    type: 'control_value',
    required: true,
    default: 42,
    json_schema: { type: 'integer' },
  },
  {
    name: 'label',
    type: 'control_value',
    required: false,
    json_schema: { type: 'string' },
  },
]

describe('buildSyntheticInputs', () => {
  it('build mode shows declared shape without values', () => {
    const rows = buildSyntheticInputs(specs, null, 'build')
    expect(rows).toHaveLength(2)
    expect(rows[0]).toMatchObject({ name: 'seed', type: 'integer', required: true, default: 42 })
    expect(rows[1]).toMatchObject({ name: 'label', type: 'string', required: false })
    expect(rows[0].hasValue).toBeUndefined()
  })

  it('run mode zips resolved values', () => {
    const rows = buildSyntheticInputs(specs, {
      seed: { kind: 'json', value: { kind: 'integer', decimal: '7' } },
    }, 'run')
    expect(rows[0]).toMatchObject({
      name: 'seed',
      value: { kind: 'json', value: { kind: 'integer', decimal: '7' } },
      hasValue: true,
    })
    expect(rows[1].hasValue).toBeUndefined()
  })

  it('returns empty for no declared inputs', () => {
    expect(buildSyntheticInputs([], {}, 'build')).toEqual([])
    expect(buildSyntheticInputs(null, null, 'run')).toEqual([])
  })
})

describe('buildSyntheticOutputs', () => {
  const outputs = ['image', 'metrics']

  it('preserves declared output names', () => {
    expect(buildSyntheticOutputs(outputs)).toEqual(['image', 'metrics'])
  })

  it('returns empty for no declared outputs', () => {
    expect(buildSyntheticOutputs([])).toEqual([])
    expect(buildSyntheticOutputs(null)).toEqual([])
  })
})
