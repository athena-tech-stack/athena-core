import type { RouteThinking } from './modelRouting'
import type { LiveNotification, workspaceStatus, workspaceConnectionStatus } from '@/api/notificationAdapter'
import type {
  SessionActivePendingRequestSummary,
  SessionActiveRuntimeSummary,
  SessionActiveToolCallSummary,
  SessionClearResponse,
  SessionMessageAttachment,
  SessionMutationStateResponse,
  SessionPermissionFileChangePayload,
  SessionPermissionPayload,
  SessionQuestionItemPayload,
  SessionQuestionOptionPayload,
  SessionQuestionPayload,
  SessionQueueDirectivePreview,
  SessionQueueGroupSummary,
  SessionQueueSummary,
  SessionStatus,
  SessionSummary,
  SessionTranscriptSummary as SharedSessionTranscriptSummary,
} from './session'
import type {
  AttemptRecoveryProjection,
  AuthoredCodeSelector,
  BlockEnvironment,
  CodeRef,
  ConfigRef,
  DagEdge,
  DagNode,
  WorkflowGraphNode,
  WorkflowGraphProjection,
} from '@athena/contracts/generated/shared-contracts'
import type {
  NodeLaunchPolicyJson,
  WorkflowLaunchPolicyJson,
  ComputePoolRefJson,
} from '@/api/generated/proto/athena/execution/v1/attempt_pb'
import type { BlockRef as ProtoBlockRef } from '@/api/generated/proto/athena/workflow/v1/workflow_pb'
import type { RunProfileSpec as ProtoRunProfileSpec } from '@/api/generated/proto/athena/run/v1/profile_pb'
import type { decodeGateFirings, decodeGateInspect, gateProjection } from '@/api/gateAdapter'
import type { gateAction, gateSource, wakeMode } from '@/api/runEventAdapter'
import type { RunIoInputValue } from './runIo'

export type {
  RunAttemptIo,
  RunIoInputEntry,
  RunIoInputValue,
  RunIoJsonValue,
  RunIoOutputEntry,
  RunIoOutputValue,
  RunIoUnavailableReason,
} from './runIo'
export type {
  ComputeBackendKind,
  ComputeDiagnosis,
  ComputeEndpoint,
  ComputeEndpointBackend,
  ComputeEndpointKind,
  ComputeFreshness,
  ComputeIdentity,
  ComputeIdentityListResponse,
  ComputeIdentityStatus,
  ComputeOfflineEndpoint,
  ComputePool,
  ComputePoolRecord,
  ComputePoolRetirementReadiness,
  ComputePoolScope,
  ComputePoolSlots,
  ComputeResourceStatus,
  ComputeRunnerBackendKind,
  ComputeRunningAttempt,
  ComputeSummary,
  ComputeWaitingRun,
} from './compute'

// User types
export interface User {
  id: string
  email: string
  display_name: string | null
  email_verified: boolean
  selected_team_id: string
  created_at: string
}

export interface TeamCapabilities {
  can_update_team: boolean
  can_list_members: boolean
  can_manage_members: boolean
  can_list_invites: boolean
  can_manage_invites: boolean
  can_list_labs: boolean
  can_create_lab: boolean
  can_view_team_usage: boolean
  can_view_team_storage: boolean
  can_view_model_catalog: boolean
  can_manage_model_catalog: boolean
  can_view_model_connections: boolean
  can_manage_model_connections: boolean
  can_view_api_credentials: boolean
  can_manage_api_credentials: boolean
  can_manage_roles: boolean
}

export type TeamRole = 'admin' | 'member'

export type TeamRoleRef =
  | { kind: 'built_in'; role: TeamRole }
  | { kind: 'custom'; role_id: string }

export interface TeamActionCatalogItem {
  id: string
  group: string
  label: string
  is_read_only: boolean
}

export interface BuiltInTeamRoleProjection {
  role: TeamRole
  name: string
  description: string
  actions: string[]
}

export interface CustomTeamRoleRecord {
  id: string
  team_id: string
  name: string
  description: string | null
  actions: string[]
  usage_count: number
  created_at: string
  updated_at: string
}

export interface TeamRolesResponse {
  built_in_roles: BuiltInTeamRoleProjection[]
  custom_roles: CustomTeamRoleRecord[]
  action_catalog: TeamActionCatalogItem[]
}

export interface TeamSummary {
  id: string
  name: string
  slug: string
  role: TeamRole
  role_name: string
  capabilities: TeamCapabilities
  is_selected: boolean
  max_seats: number | null
  occupied_seats: number
  created_at: string
}

export type InviteStatus =
  | {
    state: 'ready'
    team_name: string
    role: TeamRole
    expires_at: string
  }
  | {
    state: 'already_member'
    team_name: string
  }
  | {
    state: 'blocked_email_mismatch'
  }
  | {
    state: 'unavailable'
  }

// Lab / workspace liveness types
export type WorkspaceConnectionStatus = ReturnType<typeof workspaceConnectionStatus>

// Lab types
export interface Lab {
  id: string
  team_id: string
  name: string
  description: string | null
  default_branch: string
  creator_id: string
  created_at: string
  daemon_status: WorkspaceConnectionStatus
  capabilities: {
    can_manage_sessions: boolean
    can_manage_notes: boolean
    can_update_lab: boolean
    can_delete_lab: boolean
    can_view_access: boolean
    can_view_roles: boolean
    can_view_api_credentials: boolean
    can_manage_access: boolean
    can_manage_roles: boolean
    can_manage_api_credentials: boolean
  }
}

export type BuiltInLabRoleName = 'admin' | 'editor' | 'viewer'

export type LabRoleRef =
  | { kind: 'built_in'; role: BuiltInLabRoleName }
  | { kind: 'custom'; role_id: string }

export type AgentAuthority =
  | { kind: 'owner' }
  | { kind: 'lab_role'; role: LabRoleRef }

export interface LabActionCatalogItem {
  id: string
  group: string
  label: string
  is_read_only: boolean
}

export interface BuiltInLabRoleProjection {
  role: BuiltInLabRoleName
  name: string
  description: string
  actions: string[]
  mcp_tools: string[]
}

export interface CustomLabRoleRecord {
  id: string
  lab_id: string
  name: string
  description: string | null
  actions: string[]
  usage_count: number
  mcp_tools?: string[]
  created_at: string
  updated_at: string
}

export interface LabRolesResponse {
  built_in_roles: BuiltInLabRoleProjection[]
  custom_roles: CustomLabRoleRecord[]
  action_catalog: LabActionCatalogItem[]
}

export interface AssignableLabRoleItem {
  role: LabRoleRef
  name: string
  action_count: number
  assignable: boolean
}

export interface AssignableLabRolesResponse {
  caller_role_name: string
  caller_role: LabRoleRef
  roles: AssignableLabRoleItem[]
}

export interface LabMemberAccessRecord {
  user_id: string
  email: string
  display_name: string | null
  role: LabRoleRef
  role_name: string
  created_at: string
}

export interface TeamUserSummary {
  user_id: string
  email: string
  display_name: string | null
  team_role: TeamRoleRef
  team_role_name: string
  has_implicit_lab_access: boolean
}

export interface LabAccessProjection {
  lab_id: string
  team_id: string
  default_team_role: LabRoleRef | null
  default_team_role_name: string | null
  explicit_members: LabMemberAccessRecord[]
  team_members: TeamUserSummary[]
}

export type ApiCredentialKind = 'team_api_key' | 'lab_api_key' | 'lab_mcp'

export interface ApiCredentialRecord {
  id: string
  kind: ApiCredentialKind
  team_id: string
  lab_id: string | null
  name: string
  token_prefix: string
  team_role_ref: TeamRoleRef | null
  team_role_name: string | null
  lab_role: LabRoleRef | null
  lab_role_name: string | null
  created_by_user_id: string
  expires_at: string | null
  revoked_at: string | null
  last_used_at: string | null
  created_at: string
}

export interface CreatedApiCredential {
  credential: ApiCredentialRecord
  token: string
}

export interface LabModelRouteModel {
  id: string
  name: string
  label: string
  description: string | null
}

export interface LabModelRouteConnection {
  id: string
  name: string
  scope: 'installation' | 'team'
}

export type LabModelRouteUnavailableCode = 'credential_missing' | 'connection_invalid'

export type LabModelRouteRequiredAction = 'configure_connection' | 'contact_installation_admin'

export interface LabModelRouteUnavailableReason {
  code: LabModelRouteUnavailableCode
  short_label: string
  detail: string
  required_action: LabModelRouteRequiredAction | null
}

/** One exact inference path that is effective for a Lab. */
export interface LabModelRoute {
  thinking_options: RouteThinking[]
  id: string
  model: LabModelRouteModel
  connection: LabModelRouteConnection
  display_label: string
  selectable: boolean
  unavailable_reason: LabModelRouteUnavailableReason | null
}

export interface LabModelRoutesResponse {
  unrouted_models: LabModelRouteModel[]
  routes: LabModelRoute[]
  default_route_id: string | null
  effective_default_route_id: string | null
}

export interface TeamModelRoute {
  id: string
  display_label: string
  selectable: boolean
  unavailable_reason: LabModelRouteUnavailableReason | null
  connection: LabModelRouteConnection
}

export interface TeamModel {
  id: string
  model_key: string
  name: string
  label: string
  description: string | null
  context_window_tokens: number
  auto_compact_input_tokens: number
  scope: 'installation' | 'team'
  provenance: string
  routes: TeamModelRoute[]
}

export interface TeamModelsResponse {
  models: TeamModel[]
}

export interface CreateTeamModelRequest {
  model_key: string
  label: string
  description?: string
  context_window_tokens: number
  auto_compact_input_tokens: number
}

export interface UpdateTeamModelRequest {
  label: string
  description?: string
  context_window_tokens: number
  auto_compact_input_tokens: number
}

export * from './modelRouting'

export type SessionTranscriptSummary = SharedSessionTranscriptSummary

// Run types
export type RunStatus = 'preparing' | 'created' | 'running' | 'paused' | 'killing' | 'succeeded' | 'failed' | 'killed'
export type RunDisplayStatus = RunStatus | 'held' | 'waiting'
export type RunDisplayTone = 'muted' | 'active' | 'attention' | 'waiting' | 'success' | 'error'

export interface RunLifecycleCapabilities {
  can_start: boolean
  can_pause: boolean
  can_resume: boolean
  can_kill: boolean
}

export interface RunLifecycleProjection {
  display_status: RunDisplayStatus
  display_label: string
  display_tone: RunDisplayTone
  capabilities: RunLifecycleCapabilities
  blocked_reason: string | null
}

export interface ResolvedDagNode extends DagNode {
  config: Record<string, unknown>
  environment: BlockEnvironment
}

export interface ResolvedDagSpec {
  nodes: ResolvedDagNode[]
  edges: DagEdge[]
}

export type RunGraphNode = WorkflowGraphNode

export type RunGraphProjection = WorkflowGraphProjection

export type AnyDagNode = DagNode | ResolvedDagNode | RunGraphNode

export type AttemptResolution = 'executed' | 'cached' | 'seeded' | 'skipped' | 'dep_failed'

export interface NodePreview {
  node_id: string
  resolution: Exclude<AttemptResolution, 'dep_failed'> | 'indeterminate'
  reason?: string | null
  source?: Record<string, unknown> | null
}

export interface DeletedExecutionOutput {
  id: string
  output_name: string
  delivery_kind: string
  name?: string | null
  size_bytes?: number | null
  deleted_at: string
  deleted_reason?: string | null
}

export type { AttemptRecoveryProjection } from '@athena/contracts/generated/shared-contracts'

export interface RunNodeState {
  id: string
  node_id: string
  parent_node_id?: string | null
  attempt_number: number
  recovery: AttemptRecoveryProjection
  status: string
  execution_node: RunExecutionPlanNode | null
  workspace_id: string | null
  compute_pool_id: string | null
  started_at: string | null
  completed_at: string | null
  error_message: string | null
  created_at: string
  resolution: AttemptResolution
  source_run_id: string | null
  deleted_outputs?: Record<string, DeletedExecutionOutput> | null
  placement_failure_count?: number
  last_placement_failure?: Record<string, unknown> | null
  // Placement trail (from the node's durable execution attempt)
  execution_backend?: string | null
  compute_endpoint_id?: string | null
  compute_endpoint_backend_id?: string | null
  claimed_connection_generation?: number | null
  compute_pool_name?: string | null
  compute_endpoint_name?: string | null
}

export interface RunAttemptProjection {
  id: string
  node_id: string
  parent_node_id?: string | null
  attempt_number: number
  recovery: AttemptRecoveryProjection
  status: string
  started_at: string | null
  completed_at: string | null
  error_message: string | null
  created_at: string
  resolution: AttemptResolution
  source_run_id: string | null
  deleted_outputs?: Record<string, DeletedExecutionOutput> | null
}

export interface RunRuntimeChildNode {
  attempt_id: string
  recovery: AttemptRecoveryProjection
  node_id: string
  role: 'leaf' | 'expander'
  status: string
  label: string
  execution_node: RunExecutionPlanNode
}

export interface RunRuntimeChildProjection {
  graph: RunGraphProjection
  children: RunRuntimeChildNode[]
}

/** Run-level placement trail computed server-side (RunDetailResponse.placement). */
export interface RunPlacementSummary {
  compute_pool_name?: string | null
  compute_endpoint_name?: string | null
  execution_backend?: string | null
  mixed: boolean
}

export interface RunReadinessIssue {
  code: string
  blocking: boolean
  node_id: string | null
  file_path: string | null
  message: string
  hint: string | null
}

export interface RunReadiness {
  issues: RunReadinessIssue[]
}

export interface RunPreviewPinning {
  create_allowed: boolean
  reason_code:
    | 'pinned'
    | 'dirty_live_source'
    | 'unpublished_live_source'
    | 'offline_newer_unpublished_head'
    | 'missing_published_snapshot'
    | 'preview_source_unavailable'
  message: string | null
}

export interface RunPreviewPublishedCompileSource {
  kind: 'published_snapshot'
  repo_url: string
  commit_sha: string
  source_kind: 'published_ref'
  branch_name: string | null
  availability: string | null
}

export interface RunPreviewAttachmentCompileSource {
  kind: 'published_snapshot' | 'live_projection' | 'live_refresh'
  source_id: string
  repo_url: string
  commit_sha: string
  source_kind: 'attachment'
  branch_name: string | null
  availability: string | null
  workspace_id: string
  attachment_id: string
}

export type RunPreviewCompileSource =
  | RunPreviewPublishedCompileSource
  | RunPreviewAttachmentCompileSource

export interface RunPreviewPreparation {
  requires_publish: boolean
  blocked_reason: string | null
  action_label: string
  description: string
  tooltip: string
  repo_rows: RunPreviewPreparationRepoRow[]
}

export interface RunPreviewPreparationRepoRow {
  key: string
  repo_url: string
  branch_name: string
  commit_sha: string
  is_dirty: boolean
}

export interface RunExecutionPlanPreview {
  payload: {
    execution: Record<string, RunExecutionPlanNode>
  }
}

export interface RunPreview {
  execution_plan_preview: RunExecutionPlanPreview
  nodes: NodePreview[]
  readiness: RunReadiness
  pinning: RunPreviewPinning
  compile_source: RunPreviewCompileSource
  preparation: RunPreviewPreparation
  warnings: string[]
}

export interface HoldInfo {
  review_id: string
  input_schema_json?: string | null
  gate_id?: string
  gate_name: string
  held_at: string
}

export interface PauseGateInfo {
  gate_id: string
  gate_name: string
  paused_at: string
}

export type RunPublishedRefSelector =
  | {
    kind: 'branch'
    branch_name: string
  }
  | {
    kind: 'commit'
    commit_sha: string
  }

export type RunAttachmentSourceRevision =
  | {
    state: 'preparing'
    observed_head_sha: string
    is_dirty: boolean
  }
  | {
    state: 'published'
    commit_sha: string
  }

export type RunLaunchSource =
  | {
    kind: 'published_ref'
    repo_id: string
    repo_url: string
    requested_ref: RunPublishedRefSelector
    commit_sha: string
  }
  | {
    kind: 'attachment'
    attachment_id: string
    workspace_id: string
    authoring_context_id: string
    repo_id: string
    repo_url: string
    branch_name: string
    revision: RunAttachmentSourceRevision
  }

import type { Failure } from '@athena/frontend/failure'
export type { Failure }

export interface RunSummary {
  id: string
  lab_id: string
  launch_source: RunLaunchSource
  launch_session_id: string | null
  principal_user_id: string | null
  principal_display_name: string | null
  name: string | null
  run_number: number
  workflow_key: string
  node_count: number | null
  preparation_failed?: boolean
  status: RunStatus
  is_terminal: boolean
  started_at: string | null
  completed_at: string | null
  failure: Failure | null
  created_at: string
  lifecycle: RunLifecycleProjection
}

export interface Run extends RunSummary {
  graph: RunGraphProjection | null
  attempts: RunAttemptProjection[]
  placement: RunPlacementSummary | null
  held_nodes: Record<string, HoldInfo> | null
  pause_gate: PauseGateInfo | null
  pause_review_id?: string | null
  pause_input_schema_json?: string | null
  run_profile?: Record<string, unknown> | null
  run_profile_yaml?: string | null
}

export type RunLaunchReceipt = Omit<Run, 'graph' | 'attempts'>

export type RunControlReceipt = Pick<Run,
  'status' | 'is_terminal' | 'held_nodes' | 'pause_gate' | 'pause_review_id'
  | 'pause_input_schema_json' | 'lifecycle' | 'started_at' | 'completed_at' | 'failure'
> & { run_id: string }

export interface RunNodeAgent {
  id: string
  ordinal: number
  display_name: string
  starter_preview: string
  is_open: boolean
  created_at: string
}

export interface RunNodeSession {
  id: string
  title: string
  created_at: string
  last_activity: string
  agent_count: number
  agents: RunNodeAgent[]
}

export interface RunNodeSessions {
  sessions: RunNodeSession[]
}

export interface LinkedSessionSurfaceContext {
  runId: string
  nodeId: string
  sessionId: string
}

export interface SessionSurfaceTarget {
  sessionId: string
}

export interface AgentSurfaceTarget extends SessionSurfaceTarget {
  agentId: string
  controller?: { runId: string; nodeId: string }
}

export interface RunLaunchSurface {
  session_id: string
  agent_id: string | null
}

export interface RunProfileSummary {
  id: string
  name: string
  created_at: string
}

export interface RunProfile extends RunProfileSummary {
  lab_id: string
  spec: ProtoRunProfileSpec
  read_only_yaml: string
}

export type RunExecutionPlanNode = RunExecutionPlanNodeBase & (
  | { role: 'leaf'; config_ref: ConfigRef | null }
  | { role: 'expander'; config_ref?: never }
)

interface RunExecutionPlanNodeBase {
  block_key?: string | null
  kind?: RunExecutionPlanKindPayload['type']
  label: string
  entrypoint?: string
  file_path?: string
  code_ref: CodeRef
  authored_code_selector?: AuthoredCodeSelector | null
  environment: BlockEnvironment | null
  config?: Record<string, unknown>
  secrets: string[]
  policy: NodeLaunchPolicyJson
  input_names?: string[]
  output_names?: string[]
  kind_payload?: RunExecutionPlanKindPayload
  expansion_ancestry?: RunExecutionExpansionIdentity[]
}

export interface RunExecutionExpansionIdentity {
  kind: 'workflow' | 'block'
  repo_url: string
  commit_sha: string
  resource_key: string
}

interface LoweredGraphStaticCallNodeKind {
  type: 'call'
  source: {
    kind: 'graph_static'
    workflow_key: string
  }
}

interface LoweredStructuredNodeKind {
  type: 'branch' | 'map' | 'loop'
  [field: string]: unknown
}

export type RunExecutionPlanKindPayload =
  | LoweredGraphStaticCallNodeKind
  | LoweredStructuredNodeKind

export interface RunExecutionPlanPayload {
  input_values: Record<string, RunIoInputValue>
  root_code_ref: CodeRef
  execution_policies: WorkflowLaunchPolicyJson
  execution: Record<string, RunExecutionPlanNode>
}

export interface RunInspect extends Run {
  execution_plan_id: string | null
  execution_plan_payload: RunExecutionPlanPayload | null
  effective_policies_yaml: string | null
  source_branch_seed_name: string | null
  runtime_child_projections: Record<string, RunRuntimeChildProjection>
  execution_attempts: RunNodeState[]
}

export interface RunDeleteResult {
  deleted_runs: number
  deleted_events: number
  deleted_artifacts: number
  deleted_execution_attempts: number
  deleted_gates: number
}

export type {
  ComputePoolRefJson as ComputePoolRef,
  SessionActivePendingRequestSummary,
  SessionActiveRuntimeSummary,
  SessionActiveToolCallSummary,
  SessionMessageAttachment,
  SessionMutationStateResponse,
  SessionQueueDirectivePreview,
  SessionQueueGroupSummary,
  SessionQueueSummary,
  SessionStatus,
  SessionSummary,
}

export type AgentQuestionOptionPayload = SessionQuestionOptionPayload
export type AgentQuestionItemPayload = SessionQuestionItemPayload
export type AgentQuestionPayload = SessionQuestionPayload
export type AgentPermissionFileChangePayload = SessionPermissionFileChangePayload
export type AgentPermissionPayload = SessionPermissionPayload

export interface SessionDeletePreview {
  session_id: string
  archived_session: boolean
  can_archive_now: boolean
}

export interface SessionDeleteResult {
  session_id: string
  archived_session: boolean
}

export type SessionClearResult = SessionClearResponse

export interface SessionAttachmentSummary {
  attachment_id: string
  position: number
  version: number
  workspace_id: string
  branch_name: string
  is_dirty: boolean
  head_sha: string | null
  published_head_sha: string | null
  state: string
  host_compute_endpoint_id: string | null
  worktree_path: string | null
  workspace_sync_root: string | null
  checkout_status_label: string
  preparation_failure?: Failure | null
  checkout_unavailable: boolean
  spawn_default_seed_branch_name: string
  spawn_offline_helper_text: string
  run_allowed: boolean
  run_warning: string | null
  run_block_reason: string | null
  publish_allowed: boolean
  publish_block_reason: string | null
}

export type SessionEntryKind =
  | 'user_message'
  | 'assistant_text'
  | 'tool_call'
  | 'tool_result'
  | 'permission_request'
  | 'session_question'
  | 'manual_response'
  | 'system_notice'
  | 'interrupt_requested'

/**
 * Browser-owned presentation metadata. Durable history is projected from the
 * governed AgentItem oneof shared by committed live delivery and history.
 */
export interface SessionOutputMetadata {
  questionResolution?: 'Answered' | 'Cancelled'
  sender?: { agent_id: string; session_id: string; display_name?: string }
  entry_id: string
  seq: number
  role?: string | null
  kind?: SessionEntryKind | null
  turn_call_id?: string | null
  tool_index?: number | null
  tool_use_id?: string | null
  state?: string | null
  input?: unknown
  tool_name?: string | null
  /** Exact tool result decoded from the canonical Value contract. */
  output?: unknown
  is_error?: boolean | null
  stream_id?: string | null
  receipt_id?: string | null
  idempotency_key?: string | null
  delivery_state?: 'queued'
  attachments?: SessionMessageAttachment[] | null
}

export type SessionAgentApprovalKind = 'command' | 'file_change' | 'tool'

export interface ExactObject {
  [key: string]: ExactValue
}

/** Exact browser projection of the canonical athena.value.v1.Value oneof. */
export type ExactValue =
  | null
  | boolean
  | string
  | number
  | bigint
  | ExactValue[]
  | ExactObject
  | {
      $athenaValue: 'inline_bytes'
      data: Uint8Array
      mediaType?: string
    }
  | {
      $athenaValue: 'blob_ref'
      blobId: string
      contentDigest: string
      sizeBytes: number | bigint
      mediaType?: string
      codec?: string
    }
  | { $athenaValue: 'list_ref'; executionOutputId: string; itemCount: number | bigint }
  | {
      $athenaValue: 'artifact_ref'
      artifactId: string
      name?: string
      externalUri?: string
      content?: ExactValue
    }
  | {
      $athenaValue: 'encoded'
      codec: string
      body: Uint8Array | ExactValue
      mediaType?: string
      schemaUri?: string
    }

export interface SessionAgentQuestionOption {
  label: string
  description: string
}

export interface SessionAgentQuestion {
  question_id: string
  question: string
  header: string
  options: SessionAgentQuestionOption[]
  multi_select: boolean
  allow_other: boolean
  secret: boolean
}

export interface SessionAgentQuestionAnswer {
  question_id: string
  answer: string | string[]
}

/**
 * Closed browser presentation of the governed Agent interaction oneofs. These
 * values are converted only from generated athena.session.v1 AgentItem values;
 * live JSON never manufactures them.
 */
export type SessionAgentInteraction =
  | {
      kind: 'approval_request'
      request_id: string
      approval_kind: SessionAgentApprovalKind
      summary: string
      reason?: string
      tool_name?: string
      parameters?: ExactValue
      command: string[]
      cwd?: string
      file_changes: Array<{ path: string; kind: string }>
      ordinal: number
      total: number
    }
  | {
      kind: 'approval_response'
      request_id: string
      approved: boolean
    }
  | {
      kind: 'question_request'
      request_id: string
      questions: SessionAgentQuestion[]
      ordinal: number
      total: number
    }
  | {
      kind: 'question_response'
      request_id: string
      answers: SessionAgentQuestionAnswer[]
      redacted_question_ids: string[]
      public_text: string
    }
  | {
      kind: 'interrupt'
      reason?: string
    }

interface SessionStandardOutput {
  type: 'text' | 'tool_call' | 'tool_result'
  content: string
  metadata: SessionOutputMetadata
}

interface SessionAgentInteractionOutput {
  type: 'agent_interaction'
  content: string
  interaction: SessionAgentInteraction
  metadata: SessionOutputMetadata
}

export type SessionOutput = SessionStandardOutput | SessionAgentInteractionOutput

/**
 * Closed browser presentation of one durable or live Agent occurrence. Raw
 * transcript payloads and database/event identities never cross this layer.
 */
export interface SessionEntry {
  id: string
  transcript_id: string
  seq: number
  kind: SessionEntryKind
  display_text: string | null
  output: SessionOutput | null
  signals: SessionEntrySignal[]
  created_at: string
}

export type SessionEntrySignal = { kind: 'run_target'; run_id: string }

// Lab-level live notification types (ephemeral, not persisted in event store)
export const LabNotificationType = {
  WORKSPACE_STATUS: 'workspace_status',
  WORKSPACE_STATUS_INVALIDATED: 'workspace_status_invalidated',
  NOTES_INVALIDATED: 'notes_invalidated',
  SESSION_COLLECTION_INVALIDATED: 'session_collection_invalidated',
  DISCOVERY_PROJECTION_UPDATED: 'discovery_projection_updated',
  RUN_CREATED: 'run_created',
  RUN_STATUS: 'run_status',
  RUN_DELETED: 'run_deleted',
  COMPUTE_STATUS: 'compute_status',
} as const

export type EventType =
  | 'metric'
  | 'progress'
  | 'artifact_written'
  | 'attempt_status'
  | 'run_status'
  | 'log'
  | 'gate'
  | 'placement_queue_depth'
  | 'nodes_held'
  | 'nodes_released'

export interface RunEventDisplayProjection {
  category: string
  severity: 'debug' | 'info' | 'success' | 'warning' | 'error'
  summary: string
  detail: string | null
}

export type LogicalValue =
  | { kind: 'null' }
  | { kind: 'bool'; value: boolean }
  | { kind: 'string'; value: string }
  | { kind: 'integer'; value: bigint }
  | { kind: 'float'; value: number }
  | { kind: 'inline_bytes'; data: Uint8Array; media_type: string | null }
  | {
      kind: 'blob'
      blob_id: string
      content_digest: string
      size_bytes: bigint
      media_type: string | null
      codec: string | null
    }
  | {
      kind: 'artifact'
      artifact_id: string
      name: string | null
      external_uri: string | null
    }
  | { kind: 'list_ref'; execution_output_id: string; item_count: bigint }
  | { kind: 'list'; items: LogicalValue[] }
  | { kind: 'object'; fields: Array<{ name: string; value: LogicalValue }> }
  | {
      kind: 'encoded'
      codec: string
      body:
        | { kind: 'inline_bytes'; data: Uint8Array }
        | { kind: 'blob'; blob_id: string }
      media_type: string | null
      schema_uri: string | null
    }

interface EventBase {
  /** Canonical decimal string; never coerce durable event IDs through Number. */
  id: string
  run_id: string
  /** Per-run durable journal position, encoded as a decimal string. */
  run_sequence: string
  execution_attempt_id: string | null
  node_id: string | null
  event_name: string | null
  created_at: string
  display: RunEventDisplayProjection
}

export type GateEventPayload =
  | {
      change: 'fired'
      gate_id: string
      gate_firing_id: string
      gate_name: string
      trigger_event_id: string
      trigger_run_sequence: string
      budget_before: bigint | null
      budget_after: bigint | null
      actions: Array<{
        action: GateActionDefinition['action']
        status: 'pending' | 'succeeded' | 'skipped' | 'failed'
        outcome: string | null
        delivery: string | null
        agent_id: string | null
        target_count: number | null
        reason: string | null
        node_ids: string[]
      }>
    }
  | {
      change: 'created'
      gate_id: string
      gate_name: string
      source: GateSource
      budget: bigint | null
      actions: GateActionDefinition[]
    }
  | {
      change: 'budget_set'
      gate_id: string
      gate_name: string
      budget_before: bigint | null
      budget_after: bigint | null
      active_from_sequence: string
    }
  | {
      change: 'retired'
      gate_id: string
      gate_name: string
      effective_through_sequence: string
      retired_from_sequence: string
    }
  | {
      change: 'error'
      gate_ids: string[]
      trigger_event_id: string
      failure: Failure
    }
  | {
      change: 'resolved'
      gate_id: string
      gate_firing_id: string
      gate_name: string
      payload_json: string
    }

export type Event = EventBase & (
  | {
      event_type: 'metric'
      payload: {
        value: number
        step: number | null
      }
    }
  | {
      event_type: 'progress'
      payload: { current: number; total: number; message: string | null }
    }
  | {
      event_type: 'artifact_written'
      payload: { artifact_id: string; tags: string[] }
    }
  | {
      event_type: 'attempt_status'
      payload: {
        status: string
        message: string | null
        resolution: AttemptResolution | 'run_projection' | null
        effective_cache_key: string | null
        outputs: Array<{
          output_name: string
          execution_output_id: string
          value_kind: 'blob' | 'artifact'
        }>
      }
    }
  | {
      event_type: 'run_status'
      payload: {
        status: RunStatus
        message: string | null
        is_terminal: boolean
        held_node_ids: string[]
        pause_review_id?: string | null
        pause_input_schema_json?: string | null
        pause_gate: {
          gate_id: string
          gate_firing_id: string | null
        } | null
        capabilities: RunLifecycleCapabilities
      }
    }
  | {
      event_type: 'log'
      payload: {
        message: string
        level: 'debug' | 'info' | 'warning' | 'error'
        source: string | null
        traceback: string | null
      }
    }
  | { event_type: 'gate'; payload: GateEventPayload }
  | {
      event_type: 'placement_queue_depth'
      payload: {
        compute_pool_id: string
        attempt_id: string | null
        resource_class: string
        backends: string[]
        queue_depth: number
        pool_depth: number
        depth_by_backend: Record<string, number>
        enqueued_at: string | null
        queue_expires_at: string | null
      }
    }
  | {
      event_type: 'nodes_held'
      payload: {
        node_ids: string[]
        gate_id: string
        gate_firing_id: string
        gate_name: string
      }
    }
  | {
      event_type: 'nodes_released'
      payload: {
        node_ids: string[]
        released_by_user_id: string | null
        source: string
      }
    }
)

export interface LatestProgress {
  event_id: string
  current: number
  total: number
  message: string | null
  created_at: string
}

export type {
  Artifact,
  ArtifactDataDescriptor,
  ArtifactLineage,
  ArtifactLineageNode,
} from './artifacts'

export type GateWakeMode = ReturnType<typeof wakeMode>
export type GateActionDefinition = ReturnType<typeof gateAction>
export type GateSource = ReturnType<typeof gateSource>
export type Gate = ReturnType<typeof gateProjection>

export interface GatePredicateDisplayNode {
  /** Target for a leaf; logical operator for a group. */
  label: string
  /** Display-ready condition for a leaf. */
  detail?: string
  /** Typed identity for reference presentation; never inferred from the label. */
  reference?: { block: { repo_url: ProtoBlockRef['repoUrl']; block_key: ProtoBlockRef['blockKey'] } } | { gate_id: string }
  children: GatePredicateDisplayNode[]
}

export type GateInspect = ReturnType<typeof decodeGateInspect>
export type GateFiringPage = ReturnType<typeof decodeGateFirings>
export type GateFiring = GateFiringPage['firings'][number]
export type GateFiringAction = GateFiring['actions'][number]
export type GateTriggerEvent = GateFiring['trigger_event']

export interface OverlayInspectorRuntimeRow {
  id: string
  package_name: string
  source_id: string
  source_kind: 'attachment'
  workspace_id: string
  attachment_id: string
  inputs: Record<string, unknown>
  display_name: string | null
  created_at: string
  updated_at: string | null
}

// RunOverlay
export interface RunOverlay {
  run_id: string
  gates: Gate[]
}

// Workspace types
export interface ConnectedDaemon {
  compute_endpoint_id: string
  compute_pool_id: string
  connection_generation: number
  name: string
  machine_id: string
  local_path: string | null
  current_branch: string | null
  is_selected_surface: boolean
  is_preferred_host: boolean
  is_active_host: boolean
}

export interface Workspace {
  id: string
  lab_id: string
  name: string
  repo_url: string | null
  repo_id: string | null
  last_seen_at: string | null
  last_commit_sha: string | null
  is_dirty: boolean
  current_branch: string | null
  status: WorkspaceConnectionStatus
  connected_daemon_count: number
  connected_daemons: ConnectedDaemon[]
  readiness: WorkspaceReadinessProjection
  created_at: string
}

export interface WorkspaceReadinessProjection {
  has_active_host: boolean
  status_label: string
}

export type WorkspaceStatusPayload = ReturnType<typeof workspaceStatus>
export type WorkspaceStatusInvalidationPayload = Extract<LiveNotification, { type: 'workspace_status_invalidated' }>
export type ComputeStatusPayload = Extract<LiveNotification, { type: 'compute_status' }>

// Block configs loaded from configs/blocks/ directory (one per block)
export type BlockConfigs = Record<string, Record<string, unknown>>

export type RegistryTab = 'workflows' | 'blocks' | 'inspectors'

export interface RegistryCounts {
  workflows: number
  blocks: number
  inspectors: number
}

// Registry inspector with source info and package availability
export interface RegistryInspector {
  name: string
  description?: string
  sources: string[]
  hasPackage: boolean // whether it exists in inspectors/ directory
  buildStatus?: string
  buildError?: string
  source_id?: string
  source_kind?: 'attachment'
  repo_url?: string | null
  workspace_name?: string | null
}

// Credential types
export interface Credential {
  id: string
  lab_id: string
  credential_type: string
  provider_type: string | null
  is_active: boolean
  name: string
  description: string | null
  config: Record<string, unknown> | null
  last_accessed_at: string | null
  created_by: string | null
  created_at: string
  updated_at: string
}

export interface CreateSecretRequest {
  name: string
  value: string
  description?: string
}

export interface CreateProviderCredentialRequest {
  name: string
  provider_type: string
  value?: string | null
  config?: Record<string, unknown>
  description?: string
}

export interface UpdateCredentialRequest {
  name?: string
  description?: string
  value?: string
}

export interface CredentialListResponse {
  credentials: Credential[]
  total: number
}
