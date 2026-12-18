import type { ValueExpr } from '@athena/contracts/generated/shared-contracts'

/**
 * Human-readable rendering of a workflow `ValueExpr` binding. Mirrors the
 * compact value styling used in ConfigValue (literals stringified, references
 * shown as `node.output` / `inputs.name`).
 */
export function formatValueExpr(expr: ValueExpr | null | undefined): string {
  if (!expr || typeof expr !== 'object') return '—'
  switch (expr.type) {
    case 'literal':
      return formatLiteral(expr.value)
    case 'input_ref':
      return `inputs.${expr.name}`
    case 'output_ref': {
      return `${expr.node_id}.${expr.output_name}`
    }
    case 'expr':
      return `${expr.op}(${expr.args.map(formatValueExpr).join(', ')})`
    case 'list':
      return `[${expr.items.map(formatValueExpr).join(', ')}]`
    case 'object':
      return `{${expr.items
        .map(({ name, value }) => `${name}: ${formatValueExpr(value)}`)
        .join(', ')}}`
    default:
      return '—'
  }
}

function formatLiteral(value: unknown): string {
  if (value === null) return 'null'
  if (value === undefined) return 'undefined'
  if (typeof value === 'string') return `"${value}"`
  if (typeof value === 'boolean' || typeof value === 'number') return String(value)
  if (Array.isArray(value)) return `[${value.map(formatLiteral).join(', ')}]`
  if (isRecord(value) && value.kind === 'integer' && typeof value.decimal === 'string') {
    return value.decimal
  }
  if (isRecord(value) && value.kind === 'object' && Array.isArray(value.fields)) {
    return `{${value.fields
      .filter(isNamedLogicalValue)
      .map(({ name, value: fieldValue }) => `${name}: ${formatLiteral(fieldValue)}`)
      .join(', ')}}`
  }
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function isNamedLogicalValue(value: unknown): value is { name: string; value: unknown } {
  return isRecord(value) && typeof value.name === 'string' && 'value' in value
}

/** Tailwind text color for a ValueExpr, matching ConfigValue's value palette. */
export function valueExprColor(expr: ValueExpr | null | undefined): string {
  if (!expr || typeof expr !== 'object') return 'text-fg-muted'
  if (expr.type === 'input_ref' || expr.type === 'output_ref') return 'text-amber-400'
  if (expr.type === 'expr' || expr.type === 'list' || expr.type === 'object') return 'text-fg-muted'
  // literal
  const value = expr.value
  if (value === null) return 'text-fg-subtle/50'
  if (typeof value === 'boolean') return 'text-purple-400'
  if (typeof value === 'number') return 'text-blue-400'
  if (typeof value === 'string') return 'text-green-400'
  return 'text-fg-muted'
}
