import { toJson, type JsonValue } from '@bufbuild/protobuf'
import { RunProfileSpecSchema, type RunProfileSpec } from '@/api/generated/proto/athena/run/v1/profile_pb'

import {
  RuntimeInputSchema,
  type RuntimeInput,
} from '@/api/generated/proto/athena/execution/v1/output_pb'

export type RunProfileDocument = RunProfileSpec

export type RunProfileSelection =
  | { source: 'saved'; profile_id: string }
  | { source: 'inline'; document: RunProfileDocument }

export type RunProfileSelectionValue = RunProfileSelection | null | undefined

export function serializeRunProfileSelection(value: RunProfileSelection | null): JsonValue {
  if (value === null || value.source === 'saved') return value
  return { source: 'inline', document: toJson(RunProfileSpecSchema, value.document) }
}

/** Omission delegates profile synthesis to canonical run admission. */
export const DEFAULT_RUN_PROFILE_SELECTION: undefined = undefined

export type RunWorkflowSelector =
  | {
      workflow_key: string
      source_id: string
      repo_url?: never
      branch_name?: never
      commit_sha?: never
    }
  | {
      workflow_key: string
      repo_url: string
      branch_name: string
      source_id?: never
      commit_sha?: never
    }
  | {
      workflow_key: string
      repo_url: string
      commit_sha: string
      source_id?: never
      branch_name?: never
    }

export interface RunRequestOptions {
  inputs?: Record<string, RuntimeInput>
  run_profile?: RunProfileSelection | null
}

/** Serialize the canonical RuntimeInput command only at the browser REST edge. */
export function serializeRunInputs(
  inputs: Record<string, RuntimeInput>,
): Record<string, JsonValue> {
  return Object.fromEntries(
    Object.entries(inputs).map(([name, input]) => [
      name,
      toJson(RuntimeInputSchema, input),
    ]),
  )
}

export interface PrepareAndStartRunRequest extends RunRequestOptions {
  upload_code_bundle?: boolean
  idempotency_key: string
  lab_id: string
  launch_transcript_id?: string
  name?: string
  workflow: RunWorkflowSelector
}

export interface RunPreviewRequest extends RunRequestOptions {
  lab_id: string
  workflow: RunWorkflowSelector
}
