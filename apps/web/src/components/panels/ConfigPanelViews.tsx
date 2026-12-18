import ReadFailure from '@athena/frontend/ReadFailure'
import {
  AlertCircle,
  ChevronDown,
  ChevronRight,
  ExternalLink,
  Maximize2,
  MessageSquare,
} from 'lucide-react'
import { useEffect, useState, type ReactNode } from 'react'

import ConfigValue from './ConfigValue'
import PanelDetailRow from './PanelDetailRow'
import {
  kindVisual,
  type WorkflowNodeRole,
  type WorkflowNodeVisualKindType,
} from '@/components/dag/nodeKinds'
import type { DrillPage } from '@/components/dag/WorkflowDrillOverlay'
import { RunIoEntryValueView } from '@/components/run/RunIoValueView'
import CenteredLoader from '@/components/ui/CenteredLoader'
import { projectAgentLabel } from '@/utils/agentLabel'
import { formatValueExpr, valueExprColor } from '@/utils/valueExpr'
import type {
  RunAttemptIo,
  RunExecutionPlanNode,
  RunGraphNode,
  RunIoInputEntry,
  RunIoOutputEntry,
  AgentSurfaceTarget,
  SessionSurfaceTarget,
} from '@/types'
import { useRunAttemptIo, useRunNodeSessions } from '@/api/hooks'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { repoDisplayName } from '@/utils/repository'
import {
  buildRepoBranchLink,
  buildRepoCompareLink,
  buildRepoPullRequestLink,
} from '@/utils/repoReview'
import type {
  BlockEnvironment,
  CodeRef,
  ImageSpec,
  ResourceSpec,
  ValueExpr,
  WorkflowGraphProjection,
} from '@athena/contracts/generated/shared-contracts'

type DisplayMode = 'source_readonly' | 'resolved' | 'blocked'
type InputSpec = { type?: string; required?: boolean }

export interface RuntimeCodeSource {
  codeRef: CodeRef
  sourceBranch: string | null
  targetBranch: string | null
  targetCommitSha: string | null
}

interface ConfigTabProps {
  configDisplayMode: DisplayMode
  blockedConfigMessage: string
  configEntries: Array<[string, unknown]>
  configSourcePath?: string | null
  configSourceIncludes?: string[]
  nodeInputNames: string[]
  nodeOutputs: string[]
  getInputSpec: (inputName: string) => InputSpec | undefined
  /** Compiled execution-plan node (run view) for kind + binding details. */
  executionPlanNode?: RunExecutionPlanNode | null
  /** Selected graph node, including projected static inline bodies when present. */
  selectedGraphNode?: RunGraphNode | null
  /** Selected node id, used for runtime drill-in. */
  selectedNodeId?: string | null
  /** Display label for the selected node (used in drill-in breadcrumbs). */
  selectedNodeLabel?: string | null
  /** Materialized runtime child count for the selected node (run view); gates "Expand". */
  runtimeChildCount?: number | null
  /** Runtime status of the selected expander, used to explain an empty fan-out. */
  runtimeNodeStatus?: string | null
  /** Open a nested canvas page for an expander (static body or runtime fan-out). */
  onDrillInto?: (page: DrillPage) => void
  /** Canonical authored/compiled execution environment for the selected block. */
  runtimeEnvironment?: BlockEnvironment | null
  /** Required secret names. Secret values are never part of this projection. */
  runtimeSecrets?: string[]
  /** Exact executed code plus the Run branch for this repository, when known. */
  runtimeCodeSource?: RuntimeCodeSource | null
  runId?: string | null
  /** Undefined for authored bindings; null while a Run node awaits its first attempt. */
  runAttemptId?: string | null
  runIsTerminal?: boolean
  onOpenArtifact?: (artifactId: string) => void
  runSessionTargetId?: string | null
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
}

export function ConfigPanelConfigTab({
  configDisplayMode,
  blockedConfigMessage,
  configEntries,
  configSourcePath = null,
  configSourceIncludes = [],
  nodeInputNames,
  nodeOutputs,
  getInputSpec,
  executionPlanNode,
  selectedGraphNode,
  selectedNodeId,
  selectedNodeLabel,
  runtimeChildCount,
  runtimeNodeStatus,
  onDrillInto,
  runtimeEnvironment = null,
  runtimeSecrets = [],
  runtimeCodeSource = null,
  runId = null,
  runAttemptId,
  runIsTerminal = false,
  onOpenArtifact,
  runSessionTargetId = null,
  onOpenSessionSurface,
  onOpenAgentSurface,
}: ConfigTabProps) {
  const surfaceActive = useSurfaceActive()
  // The immutable execution role owns Run presentation; the graph role is
  // the authored/build fallback. Runtime children add a Body surface to an
  // adaptive leaf without turning that leaf into a structural expander.
  const nodeRole = executionPlanNode?.role ?? selectedGraphNode?.role ?? null
  const isRoleExpander = nodeRole === 'expander'
  const hasBodySurface = isRoleExpander || runtimeChildCount != null
  // Adaptive leaves share the Body drill surface once the server has a
  // runtime-child projection for them.
  const canLoadSessions = Boolean(runId && selectedNodeId && onOpenSessionSurface && onOpenAgentSurface)
  const sessionsQuery = useRunNodeSessions(runId ?? '', selectedNodeId ?? '', {
    enabled: surfaceActive && canLoadSessions,
    refetchInterval: runIsTerminal ? false : 3000,
  })
  const sessionCount = sessionsQuery.data?.sessions.length ?? null
  const showSessionsTab = canLoadSessions && sessionCount != null && sessionCount > 0
  const tabs: Array<{
    id: 'runtime' | 'inputs' | 'config' | 'body' | 'sessions'
    label: string
    count: number | null
    countNoun?: string
  }> = [
    { id: 'runtime', label: 'Runtime', count: null },
    { id: 'inputs', label: 'I/O', count: null },
    ...(!isRoleExpander ? [{ id: 'config' as const, label: 'Config', count: null }] : []),
    ...(hasBodySurface ? [{
      id: 'body' as const,
      label: 'Body',
      count: runtimeChildCount ?? null,
      countNoun: 'materialized child node',
    }] : []),
    ...(showSessionsTab ? [{
      id: 'sessions' as const,
      label: 'Sessions',
      count: sessionCount,
      countNoun: 'session',
    }] : []),
  ]
  const [activeTab, setActiveTab] = useState<'runtime' | 'inputs' | 'config' | 'body' | 'sessions'>('runtime')
  const displayedTab = tabs.some((tab) => tab.id === activeTab) ? activeTab : 'runtime'
  const showsAttemptIo = runAttemptId !== undefined
  const attemptIoQuery = useRunAttemptIo(runId ?? '', runAttemptId ?? '', {
    enabled: surfaceActive && displayedTab === 'inputs' && showsAttemptIo && Boolean(runId && runAttemptId),
    refetchInterval: runIsTerminal ? false : 2_000,
  })
  useEffect(() => {
    if (activeTab !== displayedTab) setActiveTab(displayedTab)
  }, [activeTab, displayedTab])

  // Authored bindings belong only to build graphs; Run nodes use attempt I/O.
  const bindings: Array<[string, ValueExpr]> = (selectedGraphNode?.input_exprs ?? [])
    .map(({ name, value }) => [name, value])

  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex shrink-0 items-center gap-1 border-b border-line/50 px-3">
        {tabs.map((tab) => (
          <button
            key={tab.id}
            aria-label={tab.count == null
              ? undefined
              : `${tab.label}, ${tab.count} ${tab.countNoun}${tab.count === 1 ? '' : 's'}`}
            onClick={() => setActiveTab(tab.id)}
            className={`relative inline-flex items-center gap-1.5 px-2.5 py-2 text-xs font-medium transition-colors ${
              displayedTab === tab.id
                ? 'text-fg after:absolute after:inset-x-2 after:-bottom-px after:h-0.5 after:rounded-full after:bg-athena-500'
                : 'text-fg-muted hover:text-fg'
            }`}
          >
            <span>{tab.label}</span>
            {tab.count != null ? (
              <span className="rounded bg-bg-tertiary/50 px-1.5 py-0.5 font-mono text-[10px] text-fg-subtle/70">
                {tab.count}
              </span>
            ) : null}
          </button>
        ))}
      </div>

      <div className="min-h-0 flex-1 overflow-auto" data-testid="config-panel-tab-body">
        {displayedTab === 'runtime' && (
          <NodeRuntimeTab
            environment={runtimeEnvironment}
            secrets={runtimeSecrets}
            codeSource={runtimeCodeSource}
          />
        )}

        {displayedTab === 'inputs' && (
          showsAttemptIo ? (
            <RunAttemptIoTab
              attemptId={runAttemptId ?? null}
              data={attemptIoQuery.data}
              isError={attemptIoQuery.isError}
              onRetry={() => attemptIoQuery.refetch()}
              pendingInputNames={nodeInputNames.length > 0
                ? nodeInputNames
                : bindings.map(([name]) => name)}
              pendingOutputNames={nodeOutputs}
              getInputSpec={getInputSpec}
              onOpenArtifact={onOpenArtifact}
            />
          ) : (
            <NodeBindingsTab
              bindings={bindings}
              nodeOutputs={nodeOutputs}
              getInputSpec={getInputSpec}
            />
          )
        )}

        {displayedTab === 'body' && hasBodySurface && (
          <ExpanderBodyTab
            executionPlanNode={executionPlanNode ?? null}
            selectedGraphNode={selectedGraphNode ?? null}
            graphVisualKind={selectedGraphNode?.visual_kind ?? null}
            nodeLabel={selectedNodeLabel ?? selectedNodeId ?? 'node'}
            staticBodies={projectedInlineBodies(selectedGraphNode)}
            nodeId={selectedNodeId ?? null}
            runtimeChildCount={runtimeChildCount}
            runtimeNodeStatus={runtimeNodeStatus}
            onDrillInto={onDrillInto}
          />
        )}

        {displayedTab === 'sessions' && showSessionsTab && runId && selectedNodeId && onOpenSessionSurface && onOpenAgentSurface && (
          <RunNodeSessionsTab
            runId={runId}
            nodeId={selectedNodeId}
            sessionsQuery={sessionsQuery}
            runIsTerminal={runIsTerminal}
            runSessionTargetId={runSessionTargetId}
            onOpenSessionSurface={onOpenSessionSurface}
            onOpenAgentSurface={onOpenAgentSurface}
          />
        )}

        {displayedTab === 'config' && (
          <div className="space-y-5 p-4">
            {(!runId || executionPlanNode) && (
              <section>
                <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
                  Source config
                </h4>
                {configSourcePath ? (
                  <dl>
                    <PanelDetailRow label="File" align="center">
                      <code className="block truncate font-mono text-xs" title={configSourcePath}>
                        {configSourcePath}
                      </code>
                    </PanelDetailRow>
                    {configSourceIncludes.length > 0 && (
                      <PanelDetailRow label="Includes" align="center">
                        <span className="text-xs text-fg-muted">
                          {configSourceIncludes.length} included file{configSourceIncludes.length === 1 ? '' : 's'}
                        </span>
                      </PanelDetailRow>
                    )}
                  </dl>
                ) : (
                  <p className="text-sm text-fg-subtle/70">No Hydra config ref set in @block()</p>
                )}
              </section>
            )}

            <section>
              <h4 className="mb-3 font-semibold text-fg-subtle uppercase tracking-wider text-base">Configuration</h4>

              {configDisplayMode === 'blocked' ? (
                <div
                  role="status"
                  className="flex items-start gap-2 rounded-lg border border-line/50 bg-bg-tertiary/40 px-3 py-3 text-[11px] text-fg-muted"
                >
                  <AlertCircle className="mt-0.5 h-3.5 w-3.5 flex-shrink-0" />
                  <span>{blockedConfigMessage}</span>
                </div>
              ) : configEntries.length > 0 ? (
                <dl>
                  {configEntries.map(([key, value]) => (
                    <ConfigValue
                      key={key}
                      name={key}
                      value={value}
                      depth={0}
                      defaultExpanded={false}
                    />
                  ))}
                </dl>
              ) : (
                <p className="text-sm italic text-fg-subtle/70">No configuration parameters</p>
              )}
            </section>
          </div>
        )}
      </div>
    </div>
  )
}

function RuntimeSourceLink({
  href,
  label,
  ariaLabel,
}: {
  href: string
  label: string
  ariaLabel: string
}) {
  return (
    <a
      href={href}
      target="_blank"
      rel="noreferrer"
      aria-label={ariaLabel}
      title={ariaLabel}
      className="flex flex-shrink-0 items-center gap-1 text-[10px] text-athena-400 transition-colors hover:text-athena-300"
    >
      <ExternalLink aria-hidden="true" className="h-3 w-3" />
      <span>{label}</span>
    </a>
  )
}

function displayArgv(argv: string[]): string {
  return argv
    .map((part) => (/^[a-zA-Z0-9_@%+=:,./-]+$/.test(part) ? part : JSON.stringify(part)))
    .join(' ')
}

function backendLabel(backend: NonNullable<BlockEnvironment['backends']>[number]): string {
  if (backend === 'kubernetes') return 'Kubernetes'
  if (backend === 'docker') return 'Docker'
  return 'Process'
}

function resourceRows(resources: ResourceSpec | null | undefined): Array<[string, string]> {
  if (!resources) return []

  const rows: Array<[string, string]> = []
  const addText = (label: string, value: string | null | undefined) => {
    if (value?.trim()) rows.push([label, value])
  }

  addText('CPU', resources.cpu)
  addText('Memory', resources.memory)
  addText('Shared memory', resources.shared_memory)
  addText('Ephemeral storage', resources.ephemeral_storage)
  if ((resources.gpu ?? 0) > 0) rows.push(['GPUs', String(resources.gpu)])
  addText('GPU memory', resources.gpu_memory)
  addText('Accelerator', resources.accelerator_class)
  return rows
}

function ImageBuildDetails({ imageSpec }: { imageSpec: ImageSpec }) {
  const buildArgs = Object.entries(imageSpec.build_args ?? {})
  return (
    <>
      {imageSpec.dockerfile && (
        <PanelDetailRow label="Dockerfile">
          <code className="break-all font-mono text-xs">{imageSpec.dockerfile}</code>
        </PanelDetailRow>
      )}
      {imageSpec.context && (
        <PanelDetailRow label="Build context">
          <code className="break-all font-mono text-xs">{imageSpec.context}</code>
        </PanelDetailRow>
      )}
      {imageSpec.target && (
        <PanelDetailRow label="Build target">
          <code className="font-mono text-xs">{imageSpec.target}</code>
        </PanelDetailRow>
      )}
      {imageSpec.platform && (
        <PanelDetailRow label="Platform">
          <code className="font-mono text-xs">{imageSpec.platform}</code>
        </PanelDetailRow>
      )}
      {buildArgs.length > 0 && (
        <PanelDetailRow label="Build args">
          <ul className="space-y-1">
            {buildArgs.map(([name, value]) => (
              <li key={name} className="min-w-0 font-mono text-xs">
                <span>{name}</span>
                <span className="text-fg-subtle/50">=</span>
                <span className="break-all">{value}</span>
              </li>
            ))}
          </ul>
        </PanelDetailRow>
      )}
    </>
  )
}

/** Authored execution intent. Concrete endpoint placement remains server-owned and attempt-time. */
function NodeRuntimeTab({
  environment,
  secrets,
  codeSource,
}: {
  environment: BlockEnvironment | null
  secrets: string[]
  codeSource: RuntimeCodeSource | null
}) {
  if (!environment && secrets.length === 0 && !codeSource) {
    return (
      <div className="p-4">
        <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
          Runtime
        </h4>
        <p className="text-sm italic text-fg-subtle/70">Runtime details unavailable</p>
      </div>
    )
  }

  const executable = environment?.executable ?? []
  const backends = environment?.backends ?? []
  const resources = resourceRows(environment?.resources)
  const environmentVariables = Object.entries(environment?.env ?? {})
  const showEnvironment = environmentVariables.length > 0 || secrets.length > 0
  const compareLink = codeSource?.targetCommitSha
    && codeSource.targetCommitSha !== codeSource.codeRef.commit_sha
    ? buildRepoCompareLink({
        repoUrl: codeSource.codeRef.repo_url,
        baseRef: codeSource.targetCommitSha,
        headRef: codeSource.codeRef.commit_sha,
      })
    : null
  const pullRequestLink = codeSource?.sourceBranch !== codeSource?.targetBranch
    ? buildRepoPullRequestLink({
        repoUrl: codeSource?.codeRef.repo_url,
        baseBranch: codeSource?.targetBranch,
        headBranch: codeSource?.sourceBranch,
      })
    : null
  const branchLink = buildRepoBranchLink({
    repoUrl: codeSource?.codeRef.repo_url,
    branch: codeSource?.sourceBranch,
  })

  return (
    <div className="space-y-5 p-4">
      {codeSource && (
        <section>
          <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
            Source
          </h4>
          <dl>
            <PanelDetailRow label="Repository" align="center">
              <span className="block truncate text-xs text-fg" title={codeSource.codeRef.repo_url}>
                {repoDisplayName(codeSource.codeRef.repo_url)}
              </span>
            </PanelDetailRow>
            {codeSource.sourceBranch && (
              <PanelDetailRow label="Branch" align="center">
                <div className="flex min-w-0 items-center gap-3">
                  {branchLink ? (
                    <a
                      href={branchLink.url}
                      target="_blank"
                      rel="noreferrer"
                      aria-label={`Open branch ${codeSource.sourceBranch}`}
                      title={codeSource.sourceBranch}
                      className="block min-w-0 truncate rounded font-mono text-xs text-athena-400 outline-none transition-colors hover:text-athena-300 focus-visible:ring-2 focus-visible:ring-athena-500/40"
                    >
                      {codeSource.sourceBranch}
                    </a>
                  ) : (
                    <code className="block min-w-0 truncate font-mono text-xs" title={codeSource.sourceBranch}>
                      {codeSource.sourceBranch}
                    </code>
                  )}
                  {pullRequestLink && (
                    <RuntimeSourceLink
                      href={pullRequestLink.url}
                      label="Create PR"
                      ariaLabel={`Create pull request from ${codeSource.sourceBranch} into ${codeSource.targetBranch}`}
                    />
                  )}
                </div>
              </PanelDetailRow>
            )}
            <PanelDetailRow label="Executed commit" align="center">
              <div className="flex min-w-0 items-center gap-3">
                <code className="font-mono text-xs" title={codeSource.codeRef.commit_sha}>
                  {codeSource.codeRef.commit_sha.slice(0, 12)}
                </code>
                {compareLink && codeSource.targetCommitSha && (
                  <RuntimeSourceLink
                    href={compareLink.url}
                    label="Compare"
                    ariaLabel={`Compare commit ${codeSource.codeRef.commit_sha.slice(0, 12)} against root commit ${codeSource.targetCommitSha.slice(0, 12)}`}
                  />
                )}
              </div>
            </PanelDetailRow>
          </dl>
        </section>
      )}

      <section>
        <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
          Execution
        </h4>
        <dl>
          <PanelDetailRow label="Executable">
            {executable.length > 0 ? (
              <code className="block break-words font-mono text-xs leading-relaxed">
                {displayArgv(executable)}
              </code>
            ) : (
              <span className="text-xs italic text-fg-subtle/70">Not declared</span>
            )}
          </PanelDetailRow>
          <PanelDetailRow label="Backends">
            {backends.length > 0 ? (
              <div className="flex flex-wrap gap-1.5">
                {backends.map((backend) => (
                  <span
                    key={backend}
                    className="rounded bg-bg-tertiary/60 px-1.5 py-0.5 font-mono text-[10px] text-fg-muted"
                  >
                    {backendLabel(backend)}
                  </span>
                ))}
              </div>
            ) : (
              <span className="text-xs italic text-fg-subtle/70">Not declared</span>
            )}
          </PanelDetailRow>
          {environment?.image && (
            <PanelDetailRow label="Image">
              <code className="break-all font-mono text-xs">{environment.image}</code>
            </PanelDetailRow>
          )}
          {environment?.image_spec && <ImageBuildDetails imageSpec={environment.image_spec} />}
        </dl>
      </section>

      <section>
        <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
          Resource request
        </h4>
        {resources.length > 0 ? (
          <dl>
            {resources.map(([label, value]) => (
              <PanelDetailRow key={label} label={label}>
                <code className="font-mono text-xs">{value}</code>
              </PanelDetailRow>
            ))}
          </dl>
        ) : (
          <p className="text-sm italic text-fg-subtle/70">No explicit resource requirements</p>
        )}
      </section>

      {showEnvironment && (
        <section>
          <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
            Environment
          </h4>
          <dl>
            {environmentVariables.length > 0 && (
              <PanelDetailRow label="Variables">
                <ul className="space-y-1">
                  {environmentVariables.map(([name, value]) => (
                    <li key={name} className="min-w-0 font-mono text-xs">
                      <span>{name}</span>
                      <span className="text-fg-subtle/50">=</span>
                      <span className="break-all">{value}</span>
                    </li>
                  ))}
                </ul>
              </PanelDetailRow>
            )}
            {secrets.length > 0 && (
              <PanelDetailRow label="Secrets">
                <div className="flex flex-wrap gap-1.5">
                  {secrets.map((secret) => (
                    <code
                      key={secret}
                      className="rounded bg-bg-tertiary/60 px-1.5 py-0.5 font-mono text-[10px] text-fg-muted"
                    >
                      {secret}
                    </code>
                  ))}
                </div>
              </PanelDetailRow>
            )}
          </dl>
        </section>
      )}
    </div>
  )
}

interface RunNodeSessionsTabProps {
  runId: string
  nodeId: string
  sessionsQuery: ReturnType<typeof useRunNodeSessions>
  runIsTerminal: boolean
  runSessionTargetId: string | null
  onOpenSessionSurface: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface: (target: AgentSurfaceTarget) => void
}

interface DrillActionButtonProps {
  label: string
  title: string
  onClick?: () => void
  ariaLabel?: string
}

/** Shared drill-in affordance for nested canvases and exact linked surfaces. */
function DrillActionButton({
  label,
  title,
  onClick,
  ariaLabel,
}: DrillActionButtonProps) {
  const className = 'flex items-center gap-1 rounded px-2 py-1 text-[10px] font-medium transition-colors'

  if (!onClick) {
    return (
      <span
        aria-disabled="true"
        className={`${className} cursor-not-allowed bg-bg-tertiary/30 text-fg-subtle/40`}
        title={title}
      >
        <Maximize2 className="h-3 w-3" />
        {label}
      </span>
    )
  }

  return (
    <button
      type="button"
      aria-label={ariaLabel}
      className={`${className} bg-athena-500/15 text-athena-400 hover:bg-athena-500/25`}
      onClick={onClick}
      title={title}
    >
      <Maximize2 className="h-3 w-3" />
      {label}
    </button>
  )
}

interface SessionSurfaceActionProps {
  label: string
  title: string
  ariaLabel: string
  onClick: () => void
}

function SessionSurfaceAction({
  label,
  title,
  ariaLabel,
  onClick,
}: SessionSurfaceActionProps) {
  return (
    <button
      type="button"
      aria-label={ariaLabel}
      className="flex flex-shrink-0 items-center gap-1 text-[10px] text-athena-400 transition-colors hover:text-athena-300"
      onClick={onClick}
      title={title}
    >
      <ExternalLink aria-hidden="true" className="h-3 w-3" />
      <span>{label}</span>
    </button>
  )
}

function RunNodeSessionsFrame({
  sessionCount,
  headerAction,
  children,
}: {
  sessionCount?: number
  headerAction?: ReactNode
  children: ReactNode
}) {
  return (
    <div className="flex min-h-full flex-col p-4">
      <div className="mb-3 flex shrink-0 items-center gap-2">
        <h4 className="font-semibold uppercase tracking-wider text-fg-subtle text-base">Sessions</h4>
        {sessionCount != null ? (
          <span className="rounded bg-bg-tertiary/50 px-1.5 py-0.5 font-mono text-[10px] text-fg-subtle/70">
            {sessionCount}
          </span>
        ) : null}
        {headerAction}
      </div>
      <div className="min-h-0 flex-1">{children}</div>
    </div>
  )
}

function RunNodeSessionsTab({
  runId,
  nodeId,
  sessionsQuery,
  runIsTerminal,
  runSessionTargetId,
  onOpenSessionSurface,
  onOpenAgentSurface,
}: RunNodeSessionsTabProps) {
  const [expandedSessionIds, setExpandedSessionIds] = useState<Set<string>>(() => new Set())
  const sessions = sessionsQuery.data?.sessions ?? []
  const hasSessionSnapshot = sessionsQuery.data !== undefined
  const runSessionAction = runSessionTargetId ? (
    <SessionSurfaceAction
      label="Run session"
      ariaLabel="Open run session"
      title="Open the session that launched this run"
      onClick={() => onOpenSessionSurface({ sessionId: runSessionTargetId })}
    />
  ) : null

  if (!hasSessionSnapshot) {
    if (runIsTerminal && sessionsQuery.isError) {
      return (
        <RunNodeSessionsFrame headerAction={runSessionAction}>
          <ReadFailure
            gap={2}
            message="Sessions unavailable."
            onRetry={() => sessionsQuery.refetch()}
          />
        </RunNodeSessionsFrame>
      )
    }
    return (
      <RunNodeSessionsFrame headerAction={runSessionAction}>
        <CenteredLoader className="h-full min-h-48" label="Loading sessions" />
      </RunNodeSessionsFrame>
    )
  }

  if (sessions.length === 0) {
    return (
      <RunNodeSessionsFrame sessionCount={0} headerAction={runSessionAction}>
        <p className="text-sm italic text-fg-subtle/70">No sessions yet</p>
      </RunNodeSessionsFrame>
    )
  }

  return (
    <RunNodeSessionsFrame sessionCount={sessions.length} headerAction={runSessionAction}>
      <ul className="space-y-1">
        {sessions.map((session) => {
          const expanded = expandedSessionIds.has(session.id)
          const hasAgents = session.agents.length > 0
          const title = session.title.trim() || 'Untitled session'
          const agentListId = `run-node-session-agents-${session.id}`
          const rowContent = (
            <>
              <span className="flex min-w-0 items-center gap-2">
                {hasAgents ? (
                  expanded ? (
                    <ChevronDown className="h-3 w-3 flex-shrink-0 text-athena-500" />
                  ) : (
                    <ChevronRight className="h-3 w-3 flex-shrink-0 text-fg-subtle group-hover:text-fg-muted" />
                  )
                ) : (
                  <span className="h-3 w-3 flex-shrink-0" aria-hidden="true" />
                )}
                <span
                  className={`min-w-0 truncate text-sm transition-colors group-hover:text-athena-300 ${
                    expanded ? 'text-athena-400' : 'text-fg-muted'
                  }`}
                >
                  {title}
                </span>
              </span>
              <span
                className="ml-3 flex-shrink-0 rounded bg-bg-tertiary/30 px-2 py-0.5 font-mono text-xs text-fg-subtle/50"
                aria-hidden="true"
              >
                {session.agent_count} {session.agent_count === 1 ? 'agent' : 'agents'}
              </span>
            </>
          )
          return (
            <li key={session.id}>
              <div className="group -mx-2 flex items-center gap-1 rounded-lg px-2 py-1.5 hover:bg-white/[0.02]">
                {hasAgents ? (
                  <button
                    type="button"
                    aria-label={`${expanded ? 'Collapse' : 'Expand'} ${title}`}
                    aria-expanded={expanded}
                    aria-controls={agentListId}
                    title={title}
                    onClick={() => {
                      setExpandedSessionIds((current) => {
                        const next = new Set(current)
                        if (next.has(session.id)) next.delete(session.id)
                        else next.add(session.id)
                        return next
                      })
                    }}
                    className="flex min-w-0 flex-1 items-center justify-between text-left"
                  >
                    {rowContent}
                  </button>
                ) : (
                  <div className="flex min-w-0 flex-1 items-center justify-between" title={title}>
                    {rowContent}
                  </div>
                )}
                <SessionSurfaceAction
                  label="Session"
                  ariaLabel={`Open session ${title}`}
                  title={`Open ${title}`}
                  onClick={() => onOpenSessionSurface({ sessionId: session.id })}
                />
              </div>
              {expanded && hasAgents ? (
                <ul id={agentListId} className="ml-3 border-l border-line/20 pl-3">
                  {session.agents.map((agent) => {
                    const projected = projectAgentLabel(agent)
                    const showPreview = projected.isCustomTitle && Boolean(projected.preview)
                    return (
                      <li key={agent.id}>
                        <button
                          type="button"
                          onClick={() => onOpenAgentSurface({
                            sessionId: session.id,
                            agentId: agent.id,
                            controller: { runId, nodeId },
                          })}
                          className="-mx-2 flex w-full min-w-0 items-center gap-2 rounded-lg px-2 py-1.5 text-left hover:bg-white/[0.02]"
                        >
                          <MessageSquare className="h-3 w-3 flex-shrink-0 text-fg-subtle" />
                          <span className="flex min-w-0 flex-1 items-baseline gap-2">
                            <span
                              className={`min-w-0 truncate text-sm text-fg-muted ${
                                showPreview ? 'max-w-[60%] flex-shrink-0' : ''
                              }`}
                              title={projected.label}
                            >
                              {projected.label}
                            </span>
                            {showPreview ? (
                              <span
                                className="min-w-0 flex-1 truncate font-mono text-xs text-fg-subtle/50"
                                title={projected.preview ?? undefined}
                              >
                                {projected.preview}
                              </span>
                            ) : null}
                          </span>
                        </button>
                      </li>
                    )
                  })}
                </ul>
              ) : null}
            </li>
          )
        })}
      </ul>
    </RunNodeSessionsFrame>
  )
}

interface NodeBindingsTabProps {
  bindings: Array<[string, ValueExpr]>
  nodeOutputs: string[]
  getInputSpec: (inputName: string) => InputSpec | undefined
}

/** Authored input bindings and declared output names. */
function NodeBindingsTab({ bindings, nodeOutputs, getInputSpec }: NodeBindingsTabProps) {
  return (
    <div className="space-y-5 p-4">
      <section>
        <h4 className="font-semibold text-fg-subtle uppercase tracking-wider mb-2 text-base">Inputs</h4>
        {bindings.length > 0 ? (
          <dl>
            {bindings.map(([name, expr]) => {
              const spec = getInputSpec(name)
              return (
                <PanelDetailRow key={name} label={name} align="center">
                  <div className="flex min-w-0 items-center gap-2">
                    {spec?.type && <span className="min-w-0 truncate text-xs text-fg-muted" title={spec.type}>{spec.type}</span>}
                    {spec?.required && (
                      <span className="shrink-0 text-[10px] text-warning bg-warning/10 px-1 rounded">req</span>
                    )}
                    <span className={`min-w-0 truncate font-mono text-xs ${valueExprColor(expr)}`} title={formatValueExpr(expr)}>
                      {formatValueExpr(expr)}
                    </span>
                  </div>
                </PanelDetailRow>
              )
            })}
          </dl>
        ) : (
          <p className="text-sm text-fg-subtle/50 italic">No inputs</p>
        )}
      </section>

      <section>
        <h4 className="font-semibold text-fg-subtle uppercase tracking-wider mb-2 text-base">Outputs</h4>
        {nodeOutputs.length > 0 ? (
          <dl>
            {nodeOutputs.map((output) => (
              <PanelDetailRow key={output} label={output} align="center" />
            ))}
          </dl>
        ) : (
          <p className="text-sm text-fg-subtle/50 italic">No outputs</p>
        )}
      </section>
    </div>
  )
}

interface RunAttemptIoTabProps {
  attemptId: string | null
  data: RunAttemptIo | undefined
  isError: boolean
  onRetry: () => void
  pendingInputNames: string[]
  pendingOutputNames: string[]
  getInputSpec: (inputName: string) => InputSpec | undefined
  onOpenArtifact?: (artifactId: string) => void
}

function unresolvedEntries(names: string[]): Array<{ name: string; state: 'unresolved' }> {
  return names.map((name) => ({ name, state: 'unresolved' }))
}

function RunAttemptIoTab({
  attemptId,
  data,
  isError,
  onRetry,
  pendingInputNames,
  pendingOutputNames,
  getInputSpec,
  onOpenArtifact,
}: RunAttemptIoTabProps) {
  if (attemptId && data === undefined && isError) {
    return (
      <ReadFailure
        className="p-4"
        gap={2}
        message="Run I/O unavailable."
        onRetry={onRetry}
      />
    )
  }

  if (attemptId && data === undefined) {
    return (
      <CenteredLoader className="min-h-24" label="Loading run I/O" size="sm" />
    )
  }

  const inputs = data?.inputs ?? unresolvedEntries(pendingInputNames)
  const outputs = data?.outputs ?? unresolvedEntries(pendingOutputNames)

  return (
    <div className="space-y-5 p-4">
      <RunIoSection
        title="Inputs"
        entries={inputs}
        getInputSpec={getInputSpec}
        onOpenArtifact={onOpenArtifact}
      />
      <RunIoSection
        title="Outputs"
        entries={outputs}
        onOpenArtifact={onOpenArtifact}
      />
    </div>
  )
}

function RunIoSection({
  title,
  entries,
  getInputSpec,
  onOpenArtifact,
}: {
  title: 'Inputs' | 'Outputs'
  entries: ReadonlyArray<RunIoInputEntry | RunIoOutputEntry>
  getInputSpec?: (inputName: string) => InputSpec | undefined
  onOpenArtifact?: (artifactId: string) => void
}) {
  return (
    <section>
      <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
        {title}
      </h4>
      {entries.length > 0 ? (
        <dl>
          {entries.map((entry) => {
            const spec = getInputSpec?.(entry.name)
            return (
              <PanelDetailRow key={entry.name} label={entry.name}>
                <div className="min-w-0 space-y-1">
                  {(spec?.type || spec?.required) ? (
                    <div className="flex items-center gap-2">
                      {spec?.type ? <span className="min-w-0 truncate text-xs text-fg-muted" title={spec.type}>{spec.type}</span> : null}
                      {spec?.required ? (
                        <span className="shrink-0 rounded bg-warning/10 px-1 text-[10px] text-warning">req</span>
                      ) : null}
                    </div>
                  ) : null}
                  <RunIoEntryValueView
                    entry={entry}
                    direction={title === 'Outputs' ? 'output' : 'input'}
                    onOpenArtifact={onOpenArtifact}
                  />
                </div>
              </PanelDetailRow>
            )
          })}
        </dl>
      ) : (
        <p className="text-sm italic text-fg-subtle/50">No {title.toLowerCase()}</p>
      )}
    </section>
  )
}

/** Kind-specific expander metadata keys worth surfacing, in display order. */
const EXPANDER_EXPR_KEYS = ['condition', 'collection', 'continue_condition'] as const

function expanderStringMeta(
  expander: RunGraphNode['expander'] | null | undefined,
): Array<{ key: string; value: string }> {
  const entries: Array<{ key: string; value: string }> = []
  const itemArg = typeof expander?.item_arg === 'string' ? expander.item_arg.trim() : ''
  if (itemArg) {
    entries.push({ key: 'item_arg', value: itemArg })
  }
  const workflowKey =
    typeof expander?.workflow_key === 'string' ? expander.workflow_key.trim() : ''
  if (workflowKey) {
    entries.push({ key: 'workflow_key', value: workflowKey })
  }
  return entries
}

function expanderLimits(expander: RunGraphNode['expander'] | null | undefined): unknown {
  return expander?.limits
}

function noStaticBodyMessage(visualKind?: WorkflowNodeVisualKindType | null): string {
  if (visualKind === 'call') {
    return 'No inline body (this node calls another workflow).'
  }
  return 'No static body.'
}

type StaticInlineBody = {
  label: string
  graph: WorkflowGraphProjection
}

function projectedInlineBodies(node: RunGraphNode | null | undefined): StaticInlineBody[] {
  return Array.isArray(node?.inline_bodies) ? node.inline_bodies : []
}

/** Recursively render a projected nested body — each nested expander is itself expandable. */
function NestedBody({ graph, depth }: { graph: WorkflowGraphProjection; depth: number }) {
  const nodes = graph.nodes ?? []
  if (nodes.length === 0) {
    return <p className="text-xs text-fg-subtle/50 italic">empty</p>
  }
  return (
    <ul className={depth > 0 ? 'border-l border-line/30 pl-2' : undefined}>
      {nodes.map((node) => {
        const role: WorkflowNodeRole = node.role ?? 'leaf'
        const visual = kindVisual({ role, visualKind: node.visual_kind ?? null })
        const bodies = projectedInlineBodies(node)
        return (
          <li key={String(node.id)} className="py-0.5">
            <div className="flex items-center gap-1.5 text-xs">
              <visual.Icon className={`w-3 h-3 flex-shrink-0 ${visual.iconClass}`} />
              <span className="font-mono text-fg-muted truncate">
                {String(node.label ?? node.id ?? 'node')}
              </span>
            </div>
            {bodies.map((body) => (
              <div key={body.label} className="ml-4 mt-0.5">
                <span className="text-[10px] uppercase tracking-wide text-fg-subtle/60">{body.label}</span>
                <NestedBody graph={body.graph} depth={depth + 1} />
              </div>
            ))}
          </li>
        )
      })}
    </ul>
  )
}

interface ExpanderBodyTabProps {
  executionPlanNode: RunExecutionPlanNode | null
  selectedGraphNode: RunGraphNode | null
  graphVisualKind?: WorkflowNodeVisualKindType | null
  nodeLabel: string
  staticBodies: StaticInlineBody[]
  nodeId: string | null
  /** Materialized runtime child count for this expander (run view). null when unknown. */
  runtimeChildCount?: number | null
  /** This expander's runtime status, used to explain why it has no children. */
  runtimeNodeStatus?: string | null
  onDrillInto?: (page: DrillPage) => void
}

/** Body tab for expanders: kind metadata + "Expand into canvas" (runtime fan-out in run view, static body in build). */
function ExpanderBodyTab({
  executionPlanNode,
  selectedGraphNode,
  graphVisualKind = null,
  nodeLabel,
  staticBodies,
  nodeId,
  runtimeChildCount,
  runtimeNodeStatus,
  onDrillInto,
}: ExpanderBodyTabProps) {
  const isRun = !!executionPlanNode
  const kindType = executionPlanNode?.kind ?? selectedGraphNode?.kind ?? null
  const role = (executionPlanNode?.role ?? selectedGraphNode?.role ?? 'expander') as WorkflowNodeRole
  const expander = selectedGraphNode?.expander ?? null
  const visual = kindVisual({ role, visualKind: graphVisualKind })
  const kindLabel = kindType ?? 'call'
  const bodyLabel = runtimeChildCount == null
    ? visual.label
    : `${runtimeChildCount} child node${runtimeChildCount === 1 ? '' : 's'}`

  // Disable the runtime drill when nothing materialized, and explain why instead.
  const noRuntimeChildren = isRun && runtimeChildCount === 0
  const runEmptyNote = runtimeNodeStatus === 'skipped'
    ? 'Skipped — an upstream step failed or its branch wasn’t taken, so its body never ran.'
    : runtimeNodeStatus === 'running' || runtimeNodeStatus === 'pending' || runtimeNodeStatus === 'pending_placement'
      ? 'Hasn’t finished expanding yet.'
      : 'No child nodes were materialized.'
  const expandRunAction = isRun && (noRuntimeChildren || (nodeId && onDrillInto)) ? (
    <DrillActionButton
      label="Expand"
      title={noRuntimeChildren ? runEmptyNote : 'Open the runtime fan-out as a canvas'}
      onClick={!noRuntimeChildren && nodeId && onDrillInto
        ? () => onDrillInto({ kind: 'runtime', parentNodeId: nodeId, label: nodeLabel })
        : undefined}
    />
  ) : null

  const exprMeta = EXPANDER_EXPR_KEYS
    .map((key) => ({ key, expr: expander?.[key] ?? null }))
    .filter(
      (entry): entry is { key: (typeof EXPANDER_EXPR_KEYS)[number]; expr: ValueExpr } =>
        entry.expr != null,
    )
  const stringMeta = expanderStringMeta(expander)
  const limits = expanderLimits(expander)
  const bodies = staticBodies

  return (
    <div className="p-4">
      {/* Runtime bodies summarize their children beside Expand; static bodies
          retain their kind metadata. */}
      <div className="flex items-center justify-between gap-2 mb-3">
        <div className="flex items-center gap-2 text-sm min-w-0">
          <visual.Icon className={`w-3.5 h-3.5 flex-shrink-0 ${visual.iconClass}`} />
          <span className="text-fg">{bodyLabel}</span>
          {runtimeChildCount == null && (
            <>
              <span className="text-[10px] text-fg-subtle bg-bg-tertiary/50 px-1.5 py-0.5 rounded">{role}</span>
              <span className="text-xs font-mono text-fg-muted truncate">{kindLabel}</span>
            </>
          )}
        </div>
        {expandRunAction}
      </div>
      {noRuntimeChildren && (
        <p className="text-xs text-fg-subtle/60 italic mb-3">{runEmptyNote}</p>
      )}

      {(exprMeta.length > 0 || stringMeta.length > 0 || limits != null) && (
        <ul className="space-y-2 mb-3">
          {exprMeta.map(({ key, expr }) => (
            <li key={key} className="flex items-center gap-2 text-sm">
              <span className="font-mono text-fg-muted">{key}</span>
              <span className="text-fg-subtle/50">=</span>
              <span className={`font-mono ${valueExprColor(expr)}`}>{formatValueExpr(expr)}</span>
            </li>
          ))}
          {stringMeta.map(({ key, value }) => (
            <li key={key} className="flex items-center gap-2 text-sm">
              <span className="font-mono text-fg-muted">{key}</span>
              <span className="text-fg-subtle/50">=</span>
              <span className="font-mono text-green-400">{value}</span>
            </li>
          ))}
          {limits != null && (
            <li className="flex items-center gap-2 text-sm">
              <span className="font-mono text-fg-muted">limits</span>
              <span className="text-fg-subtle/50">=</span>
              <span className="font-mono text-fg-muted">{safeJson(limits)}</span>
            </li>
          )}
        </ul>
      )}

      {bodies.length > 0 ? (
        <div className="space-y-3">
          {bodies.map((body) => {
            const bodyNodeCount = body.graph.nodes?.length ?? 0
            const isEmpty = bodyNodeCount === 0
            return (
              <div key={body.label}>
                <div className="flex items-center justify-between mb-1.5">
                  <h4 className="font-semibold text-fg-subtle uppercase tracking-wider text-base">{body.label}</h4>
                  {/* Build view: per-body Expand into the static body canvas. (Run view's
                      runtime fan-out lives on the kind header above.) */}
                  {!isRun && onDrillInto && !isEmpty && (
                    <DrillActionButton
                      label="Expand"
                      title="Open this body as a canvas"
                      onClick={() =>
                        onDrillInto({
                          kind: 'static',
                          graph: body.graph,
                          label: `${nodeLabel}${bodies.length > 1 ? ` · ${body.label}` : ''}`,
                        })
                      }
                    />
                  )}
                </div>
                {isEmpty ? (
                  <p className="text-xs text-fg-subtle/50 italic">empty</p>
                ) : (
                  <NestedBody graph={body.graph} depth={0} />
                )}
              </div>
            )
          })}
        </div>
      ) : !isRun ? (
        <p className="text-sm text-fg-subtle/50 italic">
          {noStaticBodyMessage(graphVisualKind)}
        </p>
      ) : null}
    </div>
  )
}

function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}
