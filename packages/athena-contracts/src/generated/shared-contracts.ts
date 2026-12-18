// AUTO-GENERATED — do not edit manually.
// Source of truth: schemas/*.json
//
// Regenerate with: make generate-types


export interface ConfigRef {
  search_path: string
  config_name: string
  overrides?: string[]
}


export interface ResourceSpec {
  cpu?: string | null
  memory?: string | null
  shared_memory?: string | null
  ephemeral_storage?: string | null
  gpu?: number
  gpu_memory?: string | null
  accelerator_class?: string | null
}


export interface BlockEnvironment {
  image?: string | null
  image_spec?: ImageSpec | null
  executable?: string[]
  resources?: ResourceSpec
  backends?: ("process" | "docker" | "kubernetes")[]
  env?: Record<string, string>
}


export interface ImageSpec {
  kind?: "dockerfile"
  dockerfile?: string
  context?: string
  target?: string | null
  platform?: string
  build_args?: Record<string, string>
  fingerprint_mode?: "context_digest" | "commit"
  context_digest?: string | null
}


export type WorkflowValueType = "any" | "control_value" | "artifact_ref" | "blob_ref"


export interface WorkflowInputSpec {
  name: string
  type: WorkflowValueType
  required?: boolean
  default?: BrowserLogicalValue
  description?: string | null
  json_schema?: Record<string, unknown> | null
}


export interface BrowserIntegerValue {
  kind: "integer"
  decimal: string
}


export interface BrowserInlineBytesValue {
  kind: "inline_bytes"
  data_base64: string
  media_type: string | null
}


export interface BrowserBlobMetadata {
  blob_id: string
  content_digest: string
  size_bytes: number
  media_type: string | null
  codec: string | null
}


export interface BrowserBlobRefValue {
  kind: "blob_ref"
  blob_id: string
  content_digest: string
  size_bytes: number
  media_type: string | null
  codec: string | null
}


export interface BrowserArtifactRefValue {
  kind: "artifact_ref"
  artifact_id: string
  name: string | null
  external_uri: string | null
  content: BrowserBlobMetadata | null
}


export interface BrowserEncodedValue {
  kind: "encoded"
  codec: string
  media_type: string | null
  schema_uri: string | null
}


export interface NamedBrowserLogicalValue {
  name: string
  value: BrowserLogicalValue
}


export interface BrowserObjectValue {
  kind: "object"
  fields: NamedBrowserLogicalValue[]
}


export type BrowserLogicalValue = null | boolean | string | number | BrowserLogicalValue[] | BrowserIntegerValue | BrowserObjectValue | BrowserInlineBytesValue | BrowserBlobRefValue | BrowserArtifactRefValue | BrowserEncodedValue | BrowserStoredListValue


export interface LiteralValueExpr {
  type: "literal"
  value: BrowserLogicalValue
}


export interface InputValueExpr {
  type: "input_ref"
  name: string
}


export interface OutputValueExpr {
  type: "output_ref"
  node_id: string
  output_name: string
}


export type WorkflowExprOp = "eq" | "ne" | "lt" | "le" | "gt" | "ge"


export interface ExprValueExpr {
  type: "expr"
  op: WorkflowExprOp
  args: ValueExpr[]
}


export interface ListValueExpr {
  type: "list"
  items: ValueExpr[]
}


export interface NamedValueExpr {
  name: string
  value: ValueExpr
}


export interface ObjectValueExpr {
  type: "object"
  items: NamedValueExpr[]
}


export type ValueExpr = LiteralValueExpr | InputValueExpr | OutputValueExpr | ExprValueExpr | ListValueExpr | ObjectValueExpr


export interface MapLimits {
  max_items: number
}


export interface LoopLimits {
  max_iterations: number
}


export interface DagNode {
  id: string
  file_path: string
  entrypoint: string
  code_ref?: CodeRef | null
  label: string
  secrets?: string[]
  outputs?: string[]
  environment: BlockEnvironment
  config: Record<string, unknown>
  block_key: string
}


export interface DagEdge {
  from_node: string
  from_output?: string | null
  to_node: string
  to_input?: string | null
}


export interface DagSpec {
  nodes: DagNode[]
  edges?: DagEdge[]
}


export interface CodeRef {
  repo_url: string
  commit_sha: string
}


export interface InputSpec {
  name: string
  type: string
  required?: boolean
}


export interface WorkflowExpanderProjection {
  workflow_key?: string | null
  item_arg?: string | null
  condition?: ValueExpr | null
  collection?: ValueExpr | null
  continue_condition?: ValueExpr | null
  state?: NamedValueExpr[] | null
  next_state?: NamedValueExpr[] | null
  limits?: MapLimits | LoopLimits | null
}


export interface WorkflowGraphNode {
  id: string
  label?: string | null
  entrypoint?: string | null
  file_path?: string | null
  code_ref?: CodeRef | null
  input_exprs?: NamedValueExpr[] | null
  role?: "leaf" | "expander" | null | null
  kind?: string | null
  visual_kind?: "call" | "branch" | "map" | "loop" | null | null
  child_count?: number | null
  expander?: WorkflowExpanderProjection | null
  inline_bodies?: WorkflowInlineBodyProjection[] | null
  authored_code_selector?: AuthoredCodeSelector | null
  block_key?: string | null
}


export interface WorkflowInlineBodyProjection {
  label: string
  graph: WorkflowGraphProjection
}


export interface WorkflowGraphProjection {
  scope_inputs?: string[]
  interface_inputs?: WorkflowInputSpec[]
  interface_outputs?: string[]
  nodes?: WorkflowGraphNode[]
  edges?: DagEdge[]
}


export type DiscoverySourceId = string


export type DiscoverySource = AttachmentDiscoverySource | PublishedDiscoverySource


export interface AttachmentDiscoverySource {
  source_id: DiscoverySourceId
  source_kind: "attachment"
  workspace_id: string
  workspace_name?: string | null
  repo_url?: string | null
  attachment_id: string
  branch_name?: string | null
  commit_sha?: string | null
  is_dirty?: boolean
  availability: string
  availability_label: string
  availability_tone: string
  is_active: boolean
  can_edit_config: boolean
  sdk_versions: Record<string, string>
  inspector_availability?: "ready" | "pending" | "unavailable" | "error"
  inspector_binding_id?: string | null
  inspector_error?: string | null
}


export interface PublishedDiscoverySource {
  source_id: DiscoverySourceId
  source_kind: "published_ref"
  workspace_name?: string | null
  repo_url: string
  branch_name?: string | null
  commit_sha: string
  is_dirty: false
  availability: "effective_published"
  availability_label: string
  availability_tone: string
  is_active: boolean
  can_edit_config: false
  sdk_versions: Record<string, string>
}


export interface SurfaceDiscoveredBlock {
  name: string
  file_path: string
  entrypoint: string
  inputs?: InputSpec[]
  outputs?: string[]
  config?: ConfigRef | null
  secrets?: string[]
  environment?: BlockEnvironment
  description?: string | null
  language?: string
  source_id: DiscoverySourceId
  block_key: string
}


export interface SurfaceDiscoveredWorkflow {
  name: string
  file_path: string
  workflow_key: string
  graph: WorkflowGraphProjection
  description?: string | null
  language?: string
  source_id: DiscoverySourceId
}


export interface BlockConfigEntry {
  block_key: string
  config: Record<string, unknown>
  config_ref?: ConfigRef | null
  is_composed?: boolean
  source_id: DiscoverySourceId
}


export interface SurfaceInspector {
  name: string
  display_name?: string | null
  description?: string | null
  path?: string | null
  url?: string | null
  entry?: string | null
  multi_run?: boolean | null
  build_status?: string | null
  build_error?: string | null
  build_log?: string | null
  source_id: DiscoverySourceId
  bundle_revision?: string | null
}


export interface SurfaceDiscoveryIssue {
  stage?: string | null
  severity?: string | null
  message: string
  error_code?: string | null
  hint?: string | null
  recoverable?: boolean
  language?: string | null
  interpreter?: string | null
  file?: string | null
  function?: string | null
  functions?: string[] | null
  traceback?: string | null
  source_id: DiscoverySourceId
}


export interface SurfaceBlockRegistry {
  version?: string
  language?: string
  workspace: string
  blocks?: SurfaceDiscoveredBlock[]
  workflows?: SurfaceDiscoveredWorkflow[]
}


export interface SurfaceDiscoveryResponse {
  sources?: DiscoverySource[]
  registry: SurfaceBlockRegistry
  block_configs?: BlockConfigEntry[]
  inspectors?: SurfaceInspector[]
  errors?: SurfaceDiscoveryIssue[]
}


export type AuthoredCodeSelector = AuthoredBranchCodeSelector | AuthoredCommitCodeSelector


export interface AuthoredBranchCodeSelector {
  repo_url: string
  branch_name: string
}


export interface AuthoredCommitCodeSelector {
  repo_url: string
  commit_sha: string
}


export interface BrowserStoredListValue {
  kind: "stored_list"
  item_count: string
}


export type InspectorDiagnosticKind = "runtime" | "uncaught_error" | "unhandled_rejection" | "bridge" | "data" | "build" | "bootstrap" | "load"


export interface InspectorRuntimeFailure {
  kind: InspectorDiagnosticKind
  recoverable: boolean
  message: string
  stack?: string | null
  request_context?: InspectorRequestContext
  run_ids?: string[]
}


export interface InspectorDiagnosticInput {
  kind: InspectorDiagnosticKind
  recoverable: boolean
  message: string
  stack?: string | null
  bundle_fingerprint?: string | null
  run_ids: string[]
  request_context?: InspectorRequestContext
}


export interface InspectorDiagnostic {
  kind: InspectorDiagnosticKind
  recoverable: boolean
  message: string
  stack?: string | null
  bundle_fingerprint?: string | null
  run_ids: string[]
  received_at: string
  request_context?: InspectorRequestContext
}


export type InspectorRequestPhase = "handoff" | "request" | "authentication" | "response_body" | "unknown"


export interface InspectorDiagnosticFilters {
  node_id?: string
  tags?: string[]
  name_pattern?: string
  mime_type?: string
  metric_names?: string[]
  event_types?: string[]
  event_name?: string
  mode?: "raw" | "sampled"
  direction?: "forward" | "backward"
  limit?: number
  max_points?: number
  has_cursor?: boolean
  truncated: boolean
}


export interface InspectorRequestContext {
  failure_id: string
  operation: "query_events" | "list_metric_series" | "read_metric_points" | "search_artifacts" | "get_artifact_meta" | "fetch_artifact" | "get_run_profile"
  bridge_request_id?: string
  subscription_id?: string
  artifact_id?: string
  filters?: InspectorDiagnosticFilters
  request_id?: string
  route?: string
  phase: InspectorRequestPhase
  deadline_ms?: number
  queue_elapsed_ms?: number
  active_elapsed_ms?: number
  attempt?: number
}


export interface InspectorRunContext {
  id: string
  run_number: number
  name: string
  branch: string | null
  status: string
}


export interface MetricSeriesKey {
  run_id: string
  node_id: string | null
  name: string
}


export interface MetricPoint {
  event_id: string
  run_sequence: string
  execution_attempt_id: string | null
  value: number
  step: number | null
  created_at: string
}


export interface MetricSeriesSummary {
  key: MetricSeriesKey
  point_count: number
  first: MetricPoint
  latest: MetricPoint
}


export interface MetricSeriesListResult {
  series: MetricSeriesSummary[]
  next_cursor: string | null
}


export interface MetricPointPage {
  series: MetricSeriesKey
  points: MetricPoint[]
  snapshot_upper_sequence: string
  source_point_count: number
  sampled: boolean
  has_more: boolean
  next_cursor: string | null
}


export interface AttemptRecoveryProjection {
  retry_count: number
  system_retry_count: number
  block_retry_count: number
  history_complete: boolean
  retries: ExecutionRetry[]
}


export type ExecutionRetryCategory = "system" | "block"


export interface ExecutionRetry {
  number: number
  at: string
  reason: string
  backend: string | null
  details: unknown
  category: ExecutionRetryCategory
}
