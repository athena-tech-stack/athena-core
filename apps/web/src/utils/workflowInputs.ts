import { create, toJson } from '@bufbuild/protobuf'

import {
  RuntimeInputSchema,
  RuntimeInputListSchema,
  RuntimeInputObjectSchema,
  type RuntimeInput,
} from '@/api/generated/proto/athena/execution/v1/output_pb'
import {
  ListValueSchema,
  NullValueSchema,
  ObjectValueSchema,
  ValueSchema,
  type Value,
} from '@/api/generated/proto/athena/value/v1/value_pb'
import type {
  BrowserLogicalValue,
  BrowserObjectValue,
  WorkflowInputSpec,
} from '@athena/contracts/generated/shared-contracts'

export type WorkflowInputControl = 'boolean' | 'integer' | 'number' | 'string' | 'enum' | 'json'

export interface WorkflowInputDraft {
  /** Canonical command value. It is absent when the field is missing or invalid. */
  input?: RuntimeInput
  /** Lossless editor text. In particular, integers are never routed through Number. */
  text: string
  dirty: boolean
  error?: string
  readOnly?: boolean
}

export interface WorkflowInputEnumOption {
  key: string
  label: string
  input: RuntimeInput
}

const CANONICAL_INTEGER = /^(?:0|-?[1-9][0-9]*)$/

function newValue(value: Value): RuntimeInput {
  return create(RuntimeInputSchema, {
    source: { case: 'newValue', value },
  })
}

function nullValue(): Value {
  return create(ValueSchema, {
    kind: {
      case: 'nullValue',
      value: create(NullValueSchema),
    },
  })
}

function scalarValue(value: null | boolean | string | number): Value {
  if (value === null) return nullValue()
  if (typeof value === 'boolean') {
    return create(ValueSchema, { kind: { case: 'boolValue', value } })
  }
  if (typeof value === 'string') {
    return create(ValueSchema, { kind: { case: 'stringValue', value } })
  }
  if (!Number.isFinite(value)) throw new Error('Numbers must be finite')
  return create(ValueSchema, { kind: { case: 'floatValue', value } })
}

function integerValue(decimal: string): Value {
  if (!CANONICAL_INTEGER.test(decimal)) {
    throw new Error('Enter a canonical integer')
  }
  return create(ValueSchema, { kind: { case: 'integerDecimal', value: decimal } })
}

function isBrowserObject(value: BrowserLogicalValue): value is BrowserObjectValue {
  return value != null
    && typeof value === 'object'
    && !Array.isArray(value)
    && value.kind === 'object'
}

/**
 * Convert a discovery presentation value back to the canonical Value only
 * when the projection contains the complete logical value. Encoded values are
 * deliberately display-only because their projection omits the encoded body.
 */
export function projectedDefaultValue(value: BrowserLogicalValue): Value | undefined {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {
    return scalarValue(value)
  }
  if (typeof value === 'number') return scalarValue(value)
  if (Array.isArray(value)) {
    const items: Value[] = []
    for (const item of value) {
      const converted = projectedDefaultValue(item)
      if (!converted) return undefined
      items.push(converted)
    }
    return create(ValueSchema, {
      kind: {
        case: 'listValue',
        value: create(ListValueSchema, { items }),
      },
    })
  }
  if (value.kind === 'integer') return integerValue(value.decimal)
  if (isBrowserObject(value)) {
    const seen = new Set<string>()
    const fields = []
    for (const field of value.fields) {
      if (seen.has(field.name)) return undefined
      seen.add(field.name)
      const converted = projectedDefaultValue(field.value)
      if (!converted) return undefined
      fields.push({ name: field.name, value: converted })
    }
    return create(ValueSchema, {
      kind: {
        case: 'objectValue',
        value: create(ObjectValueSchema, { fields }),
      },
    })
  }
  // Inline bytes, BlobRefs, ArtifactRefs, and EncodedValue presentations are
  // not free-form launch editors. Keep their declared default server-owned.
  return undefined
}

function quote(value: string): string {
  return JSON.stringify(value)
}

/** Render a discovery value as ordinary, lossless JSON rather than its wire envelope. */
export function formatProjectedValue(value: BrowserLogicalValue): string {
  if (value === null) return 'null'
  if (typeof value === 'boolean' || typeof value === 'number') return String(value)
  if (typeof value === 'string') return quote(value)
  if (Array.isArray(value)) return `[${value.map(formatProjectedValue).join(',')}]`
  if (value.kind === 'integer') return value.decimal
  if (value.kind === 'stored_list') {
    return `List · ${value.item_count} ${value.item_count === '1' ? 'item' : 'items'}`
  }
  if (isBrowserObject(value)) {
    return `{${value.fields
      .map((field) => `${quote(field.name)}:${formatProjectedValue(field.value)}`)
      .join(',')}}`
  }
  return JSON.stringify(value)
}

export function hasDeclaredDefault(spec: WorkflowInputSpec): boolean {
  return Object.prototype.hasOwnProperty.call(spec, 'default')
}

export function seedWorkflowInputDraft(spec: WorkflowInputSpec): WorkflowInputDraft {
  if (!hasDeclaredDefault(spec)) return { text: '', dirty: false }
  const projected = spec.default as BrowserLogicalValue
  const value = projectedDefaultValue(projected)
  const control = workflowInputControl(spec)
  const text = control === 'string' && typeof projected === 'string'
    ? projected
    : control === 'boolean' && typeof projected === 'boolean'
      ? String(projected)
      : control === 'number' && typeof projected === 'number'
        ? String(projected)
        : control === 'integer'
          && projected != null
          && typeof projected === 'object'
          && !Array.isArray(projected)
          && projected.kind === 'integer'
          ? projected.decimal
          : formatProjectedValue(projected)
  return {
    ...(value ? { input: newValue(value) } : {}),
    text,
    dirty: false,
    ...(value ? {} : { readOnly: true }),
  }
}

function schemaTypes(schema: Record<string, unknown>): string[] {
  const raw = schema.type
  if (typeof raw === 'string') return [raw]
  if (Array.isArray(raw)) return raw.filter((entry): entry is string => typeof entry === 'string')
  for (const key of ['anyOf', 'oneOf'] as const) {
    const branches = schema[key]
    if (!Array.isArray(branches)) continue
    const types = branches.flatMap((branch) => (
      branch != null && typeof branch === 'object' && !Array.isArray(branch)
        ? schemaTypes(branch as Record<string, unknown>)
        : []
    ))
    if (types.length > 0) return types
  }
  return []
}

function editorSchema(schema: Record<string, unknown>): Record<string, unknown> {
  if (Array.isArray(schema.enum) && schema.enum.length > 0) return schema
  for (const key of ['anyOf', 'oneOf'] as const) {
    const branches = schema[key]
    if (!Array.isArray(branches)) continue
    const nonNull = branches.filter((branch): branch is Record<string, unknown> => {
      if (branch == null || typeof branch !== 'object' || Array.isArray(branch)) return false
      const types = schemaTypes(branch as Record<string, unknown>)
      return !(types.length === 1 && types[0] === 'null')
    })
    if (nonNull.length === 1) return editorSchema(nonNull[0])
  }
  return schema
}

function schemaAllowsNull(schema: Record<string, unknown>): boolean {
  if (schemaTypes(schema).includes('null')) return true
  if (Array.isArray(schema.enum) && schema.enum.includes(null)) return true
  return false
}

export function workflowInputControl(spec: WorkflowInputSpec): WorkflowInputControl {
  const declaredSchema = spec.json_schema
  const schema = declaredSchema ? editorSchema(declaredSchema) : null
  if (schema && Array.isArray(schema.enum) && schema.enum.length > 0) {
    if (!declaredSchema || !schemaAllowsNull(declaredSchema) || schema.enum.includes(null)) {
      return 'enum'
    }
  }
  // A primitive widget cannot faithfully distinguish an absent value from an
  // explicit null. Nullable inputs therefore use the exact JSON editor unless
  // one enum exposes null as an explicit option.
  if (declaredSchema && schemaAllowsNull(declaredSchema)) return 'json'
  const types = schema ? schemaTypes(schema).filter((type) => type !== 'null') : []
  const type = types.length === 1 ? types[0] : undefined
  if (type === 'boolean') return 'boolean'
  if (type === 'integer') return 'integer'
  if (type === 'number') return 'number'
  if (type === 'string') return 'string'

  // A declared schema owns the allowed types. Its default must not narrow a
  // union or unconstrained value to a single primitive editor.
  if (schema) return 'json'

  if (hasDeclaredDefault(spec)) {
    const value = spec.default as BrowserLogicalValue
    if (typeof value === 'boolean') return 'boolean'
    if (typeof value === 'string') return 'string'
    if (typeof value === 'number') return 'number'
    if (value != null && typeof value === 'object' && !Array.isArray(value) && value.kind === 'integer') {
      return 'integer'
    }
  }
  return 'json'
}

export function workflowInputTypeLabel(spec: WorkflowInputSpec): string | undefined {
  const control = workflowInputControl(spec)
  if (control !== 'json' && control !== 'enum') return control
  const schema = spec.json_schema ? editorSchema(spec.json_schema) : null
  const types = schema ? schemaTypes(schema).filter((type) => type !== 'null') : []
  if (types.length === 1) return types[0]
  return spec.type === 'any' || spec.type === 'control_value' ? undefined : spec.type
}

function jsonValue(value: unknown, integer: boolean): Value | undefined {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {
    return scalarValue(value)
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) return undefined
    if (integer) {
      if (!Number.isSafeInteger(value)) return undefined
      return integerValue(String(value))
    }
    return scalarValue(value)
  }
  if (Array.isArray(value)) {
    const items = value.map((entry) => jsonValue(entry, false))
    if (items.some((entry) => entry === undefined)) return undefined
    return create(ValueSchema, {
      kind: {
        case: 'listValue',
        value: create(ListValueSchema, { items: items as Value[] }),
      },
    })
  }
  if (value != null && typeof value === 'object') {
    const fields = Object.entries(value).map(([name, entry]) => ({
      name,
      value: jsonValue(entry, false),
    }))
    if (fields.some((field) => field.value === undefined)) return undefined
    return create(ValueSchema, {
      kind: {
        case: 'objectValue',
        value: create(ObjectValueSchema, {
          fields: fields as Array<{ name: string; value: Value }>,
        }),
      },
    })
  }
  return undefined
}

export function workflowInputEnumOptions(spec: WorkflowInputSpec): WorkflowInputEnumOption[] {
  const schema = spec.json_schema ? editorSchema(spec.json_schema) : null
  const values = schema?.enum
  if (!Array.isArray(values)) return []
  const integer = schemaTypes(schema ?? {}).includes('integer')
  return values.flatMap((value, index) => {
    const canonical = jsonValue(value, integer)
    if (!canonical) return []
    return [{
      key: String(index),
      label: typeof value === 'string' ? value : JSON.stringify(value),
      input: newValue(canonical),
    }]
  })
}

export function runtimeInputKey(input: RuntimeInput | undefined): string {
  return input ? JSON.stringify(toJson(RuntimeInputSchema, input)) : ''
}

export function draftWithInput(input: RuntimeInput, text: string): WorkflowInputDraft {
  return { input, text, dirty: true }
}

function missingWorkflowInputDraft(): WorkflowInputDraft {
  return { text: '', dirty: true }
}

function invalidWorkflowInputDraft(text: string, error: string): WorkflowInputDraft {
  return { text, dirty: true, error }
}

export function booleanWorkflowInputDraft(value: boolean): WorkflowInputDraft {
  return draftWithInput(newValue(scalarValue(value)), String(value))
}

export function stringWorkflowInputDraft(value: string): WorkflowInputDraft {
  return draftWithInput(newValue(scalarValue(value)), value)
}

export function integerWorkflowInputDraft(text: string): WorkflowInputDraft {
  if (text === '') return missingWorkflowInputDraft()
  try {
    return draftWithInput(newValue(integerValue(text)), text)
  } catch (error) {
    return invalidWorkflowInputDraft(text, error instanceof Error ? error.message : 'Invalid integer')
  }
}

export function numberWorkflowInputDraft(text: string): WorkflowInputDraft {
  if (text === '') return missingWorkflowInputDraft()
  const value = Number(text)
  if (!Number.isFinite(value)) return invalidWorkflowInputDraft(text, 'Enter a finite number')
  return draftWithInput(newValue(scalarValue(value)), text)
}

class ExactJsonParser {
  private offset = 0

  constructor(private readonly source: string) {}

  parse(): RuntimeInput {
    const value = this.value()
    this.space()
    if (this.offset !== this.source.length) this.fail('Unexpected trailing input')
    return value
  }

  private value(): RuntimeInput {
    this.space()
    const char = this.source[this.offset]
    if (char === '"') return newValue(scalarValue(this.string()))
    if (char === '[') return this.list()
    if (char === '{') return this.object()
    if (char === 't' && this.literal('true')) return newValue(scalarValue(true))
    if (char === 'f' && this.literal('false')) return newValue(scalarValue(false))
    if (char === 'n' && this.literal('null')) return newValue(nullValue())
    if (char === '-' || (char != null && char >= '0' && char <= '9')) return this.number()
    return this.fail('Expected a JSON value')
  }

  private list(): RuntimeInput {
    this.offset += 1
    const items: RuntimeInput[] = []
    this.space()
    if (this.consume(']')) return listRuntimeInput(items)
    while (true) {
      items.push(this.value())
      this.space()
      if (this.consume(']')) break
      if (!this.consume(',')) this.fail('Expected , or ]')
    }
    return listRuntimeInput(items)
  }

  private object(): RuntimeInput {
    this.offset += 1
    const fields: Array<{ name: string; value: RuntimeInput }> = []
    const names = new Set<string>()
    this.space()
    if (this.consume('}')) return objectRuntimeInput(fields)
    while (true) {
      this.space()
      if (this.source[this.offset] !== '"') this.fail('Expected an object field name')
      const name = this.string()
      if (names.has(name)) this.fail(`Duplicate object field ${quote(name)}`)
      names.add(name)
      this.space()
      if (!this.consume(':')) this.fail('Expected :')
      fields.push({ name, value: this.value() })
      this.space()
      if (this.consume('}')) break
      if (!this.consume(',')) this.fail('Expected , or }')
    }
    return objectRuntimeInput(fields)
  }

  private number(): RuntimeInput {
    const rest = this.source.slice(this.offset)
    const match = rest.match(/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?/)
    if (!match) return this.fail('Invalid number')
    const token = match[0]
    this.offset += token.length
    if (!token.includes('.') && !/[eE]/.test(token)) return newValue(integerValue(token))
    const value = Number(token)
    if (!Number.isFinite(value)) return this.fail('Number must be finite')
    return newValue(scalarValue(value))
  }

  private string(): string {
    const start = this.offset
    this.offset += 1
    let escaped = false
    while (this.offset < this.source.length) {
      const char = this.source[this.offset]
      if (!escaped && char === '"') {
        this.offset += 1
        try {
          return JSON.parse(this.source.slice(start, this.offset)) as string
        } catch {
          return this.fail('Invalid string')
        }
      }
      if (!escaped && char != null && char.charCodeAt(0) < 0x20) this.fail('Invalid control character')
      if (!escaped && char === '\\') {
        escaped = true
      } else {
        escaped = false
      }
      this.offset += 1
    }
    return this.fail('Unterminated string')
  }

  private literal(value: string): boolean {
    if (!this.source.startsWith(value, this.offset)) return false
    this.offset += value.length
    return true
  }

  private consume(value: string): boolean {
    if (this.source[this.offset] !== value) return false
    this.offset += 1
    return true
  }

  private space(): void {
    while (/\s/.test(this.source[this.offset] ?? '')) this.offset += 1
  }

  private fail(message: string): never {
    throw new Error(`${message} at character ${this.offset + 1}`)
  }
}

export function jsonWorkflowInputDraft(text: string): WorkflowInputDraft {
  if (text === '') return missingWorkflowInputDraft()
  try {
    return draftWithInput(new ExactJsonParser(text).parse(), text)
  } catch (error) {
    return invalidWorkflowInputDraft(
      text,
      error instanceof Error ? error.message : 'Invalid JSON value',
    )
  }
}

function listRuntimeInput(items: RuntimeInput[]): RuntimeInput {
  return create(RuntimeInputSchema, {
    source: {
      case: 'list',
      value: create(RuntimeInputListSchema, { items }),
    },
  })
}

function objectRuntimeInput(fields: Array<{ name: string; value: RuntimeInput }>): RuntimeInput {
  return create(RuntimeInputSchema, {
    source: {
      case: 'object',
      value: create(RuntimeInputObjectSchema, { fields }),
    },
  })
}

export function workflowInputCommands(
  drafts: Record<string, WorkflowInputDraft>,
): Record<string, RuntimeInput> {
  return Object.fromEntries(
    Object.entries(drafts).flatMap(([name, draft]) => (
      draft.dirty && draft.input ? [[name, draft.input] as const] : []
    )),
  )
}

export function workflowInputErrors(
  specs: WorkflowInputSpec[],
  drafts: Record<string, WorkflowInputDraft>,
): Record<string, string> {
  const errors: Record<string, string> = {}
  for (const spec of specs) {
    const draft = drafts[spec.name]
    if (draft?.error) {
      errors[spec.name] = draft.error
    } else if (spec.required && !hasDeclaredDefault(spec) && !draft?.input) {
      errors[spec.name] = 'Required'
    }
  }
  return errors
}
