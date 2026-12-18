import { describe, it, expect } from 'vitest'
import type { ValueExpr } from '@athena/contracts/generated/shared-contracts'
import { formatValueExpr, valueExprColor } from '../valueExpr'

describe('formatValueExpr', () => {
  it('formats literals', () => {
    expect(formatValueExpr({ type: 'literal', value: 5 })).toBe('5')
    expect(formatValueExpr({ type: 'literal', value: 'hi' })).toBe('"hi"')
    expect(formatValueExpr({ type: 'literal', value: true })).toBe('true')
    expect(formatValueExpr({
      type: 'literal',
      value: {
        kind: 'object',
        fields: [
          { name: 'zeta', value: { kind: 'integer', decimal: '100000000000000000001' } },
          { name: 'alpha', value: 1 },
        ],
      },
    })).toBe('{zeta: 100000000000000000001, alpha: 1}')
  })

  it('formats input_ref and output_ref', () => {
    expect(formatValueExpr({ type: 'input_ref', name: 'seed' })).toBe('inputs.seed')
    expect(formatValueExpr({ type: 'output_ref', node_id: 'train', output_name: 'model' }))
      .toBe('train.model')
  })

  it('formats nested expr', () => {
    const expr: ValueExpr = {
      type: 'expr',
      op: 'eq',
      args: [
        { type: 'input_ref', name: 'x' },
        { type: 'literal', value: 1 },
      ],
    }
    expect(formatValueExpr(expr)).toBe('eq(inputs.x, 1)')
  })

  it('formats nested collection expressions', () => {
    expect(formatValueExpr({
      type: 'object',
      items: [
        {
          name: 'zeta',
          value: {
            type: 'literal',
            value: 2,
          },
        },
        {
          name: 'values',
          value: {
            type: 'list',
            items: [
              { type: 'output_ref', node_id: 'train', output_name: 'model' },
              { type: 'literal', value: 1 },
            ],
          },
        },
      ],
    })).toBe('{zeta: 2, values: [train.model, 1]}')
  })

  it('handles null/undefined', () => {
    expect(formatValueExpr(null)).toBe('—')
    expect(formatValueExpr(undefined)).toBe('—')
  })
})

describe('valueExprColor', () => {
  it('colors references amber and literals by type', () => {
    expect(valueExprColor({ type: 'input_ref', name: 'x' })).toBe('text-amber-400')
    expect(valueExprColor({ type: 'literal', value: 1 })).toBe('text-blue-400')
    expect(valueExprColor({ type: 'literal', value: 'x' })).toBe('text-green-400')
    expect(valueExprColor({ type: 'literal', value: true })).toBe('text-purple-400')
  })
})
