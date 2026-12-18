export type RunIoUnavailableReason = 'not_readable' | 'not_produced' | 'deleted'

export type RunIoJsonValue =
  | null
  | boolean
  | string
  | number
  | RunIoJsonValue[]
  | { kind: 'integer'; decimal: string }
  | {
      kind: 'object'
      fields: Array<{ name: string; value: RunIoJsonValue }>
    }

/** One persisted execution output as projected by the attempt-I/O endpoint. */
export type RunIoOutputValue =
  | { kind: 'json'; value: RunIoJsonValue }
  | { kind: 'stored_list'; item_count: string }
  | {
      kind: 'data'
      codec: string
      media_type: string | null
      size_bytes: number
    }
  | {
      kind: 'artifact'
      artifact_id: string
      name: string | null
      media_type: string | null
      size_bytes: number | null
    }

/**
 * One resolved input value. Input expressions may compose durable references
 * inside lists and objects; persisted execution outputs remain top-level.
 */
export type RunIoInputValue =
  | RunIoOutputValue
  | { kind: 'list'; items: RunIoInputValue[] }
  | {
      kind: 'object'
      fields: Array<{ name: string; value: RunIoInputValue }>
    }

type RunIoEntry<TValue> =
  | { name: string; state: 'resolved'; value: TValue }
  | { name: string; state: 'unresolved' }
  | {
      name: string
      state: 'unavailable'
      reason: RunIoUnavailableReason
    }

export type RunIoInputEntry = RunIoEntry<RunIoInputValue>
export type RunIoOutputEntry = RunIoEntry<RunIoOutputValue>

export interface RunAttemptIo {
  run_id: string
  attempt_id: string
  inputs: RunIoInputEntry[]
  outputs: RunIoOutputEntry[]
}
