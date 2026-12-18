import type { ComputePoolRefJson } from '@/api/generated/proto/athena/execution/v1/attempt_pb'

// Compute summary types mirror the server payloads in
// packages/athena-runtime-plane/src/compute_summary.rs, served by
// packages/athena-control-api/src/compute/.
export type ComputeResourceStatus = 'live' | 'disconnected'
export type ComputePoolScope = 'personal' | 'lab'
export type ComputeDiagnosis =
  | 'no_endpoint'
  | 'endpoints_offline'
  | 'awaiting_claim'
  | 'at_capacity'
export type ComputeEndpointKind = 'daemon' | 'runner'
export type ComputeBackendKind = 'process' | 'docker' | 'kubernetes'
export type ComputeRunnerBackendKind = 'docker' | 'kubernetes'
export type ComputeIdentityStatus = 'active' | 'revoked'

export interface ComputeRunningAttempt {
  run_id: string
  run_number: number
  run_name: string | null
  node_id: string
  started_at: string | null
}

export interface DockerGpuCapability {
  id: string
  accelerator_class: string
  memory_bytes: number
}

export interface DockerRunnerCapabilities {
  version: 1
  kind: 'docker'
  cpu_millicores: number
  memory_bytes: number
  gpus: DockerGpuCapability[]
}

export interface KubernetesAcceleratorProfile {
  name: string
  accelerator_class: string
  gpu_memory_bytes: number
  default: boolean
}

export interface KubernetesRunnerCapabilities {
  version: 1
  kind: 'kubernetes'
  accelerator_profiles: KubernetesAcceleratorProfile[]
}

export interface ProcessRunnerCapabilities {
  version: 1
  kind: 'process'
}

export type RunnerCapabilities =
  | DockerRunnerCapabilities
  | KubernetesRunnerCapabilities
  | ProcessRunnerCapabilities

export interface ComputeEndpointBackend {
  id: string
  backend: ComputeBackendKind
  status: ComputeResourceStatus
  /** Optional backend-specific ceiling; endpoint capacity remains authoritative. */
  limit: number | null
  active_count: number
  /** Current endpoint-generation matcher capabilities, or null when unavailable. */
  capabilities: RunnerCapabilities | null
  running_attempts: ComputeRunningAttempt[]
}

export interface ComputeEndpoint {
  id: string
  lab_id: string
  pool_id: string
  compute_identity_id: string | null
  compute_identity_name: string | null
  enrolled_by_user_id: string | null
  kind: ComputeEndpointKind
  name: string
  status: ComputeResourceStatus
  /** Shared concurrency ceiling across every backend; null means unbounded. */
  limit: number | null
  active_count: number
  claim_budget: number | null
  connection_generation: number
  last_heartbeat_at: string | null
  created_at: string | null
  backends: ComputeEndpointBackend[]
  running_attempts: ComputeRunningAttempt[]
}

export interface ComputePoolSlots {
  limit: number | null
  active_count: number
  claim_budget: number | null
}

export interface ComputePool {
  id: string
  scope: ComputePoolScope
  name: string
  owner_user_id: string | null
  connected_authoring_daemon_count: number
  status: ComputeResourceStatus
  slots: ComputePoolSlots
  waiting_count: number
  endpoints: ComputeEndpoint[]
}

export interface ComputePoolRecord {
  id: string
  lab_id: string
  scope: ComputePoolScope
  owner_user_id: string | null
  name: string
  metadata: Record<string, unknown>
  created_at: string
}

export interface ComputePoolRetirementReadiness {
  can_retire: boolean
  active_or_queued_attempt_count: number
  active_endpoint_count: number
}

export interface ComputeOfflineEndpoint {
  name: string
  last_seen_at: string | null
}

export interface ComputeWaitingRun {
  run_id: string
  run_number: number
  run_name: string | null
  node_id: string
  pool_id: string
  pool_ref: ComputePoolRefJson
  wanted_backends: string[]
  unmet_backend: string | null
  diagnosis: ComputeDiagnosis
  queue_position: number | null
  offline_endpoint: ComputeOfflineEndpoint | null
  enqueued_at: string | null
}

export interface ComputeFreshness {
  live_threshold_seconds: number
  offline_retention_seconds: number
  computed_at: string
}

export interface ComputeSummary {
  pools: ComputePool[]
  waiting_runs: ComputeWaitingRun[]
  waiting_runs_total: number
  waiting_runs_truncated: boolean
  freshness: ComputeFreshness
}

export interface ComputeIdentity {
  id: string
  compute_pool_id: string
  created_by_user_id: string | null
  owner_user_id: string
  permissions: { can_rotate_token: boolean; can_revoke: boolean }
  name: string
  status: ComputeIdentityStatus
  /** Runner enrollment is always supported; this additionally permits daemon enrollment. */
  daemon_enabled: boolean
  allowed_backends: ComputeRunnerBackendKind[]
  metadata: Record<string, unknown>
  revoked_at: string | null
  created_at: string
  /** Populated exactly once by the create/rotate endpoints — never retrievable later. */
  token?: string | null
}

export interface ComputeIdentityListResponse {
  permissions: { can_create_identity: boolean }
  identities: ComputeIdentity[]
  total: number
}
