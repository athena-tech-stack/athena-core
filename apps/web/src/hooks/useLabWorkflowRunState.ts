import { useCallback, useEffect, useMemo, useRef, useState } from 'react'

import {
  usePrepareAndStartRun,
  usePreviewRun,
  useSessionAttachments,
} from '@/api/hooks'
import {
  useBindDiscoveryTarget,
  useDiscovery,
} from '@/context/DiscoveryContext'
import {
  attachmentCollectionDiscoveryTarget,
} from '@/utils/discoveryTargets'
import type {
  SurfaceDiscoveredWorkflow,
  WorkflowGraphProjection,
  WorkflowInputSpec,
} from '@athena/contracts/generated/shared-contracts'
import {
  DEFAULT_RUN_PROFILE_SELECTION,
  serializeRunInputs,
  type RunProfileSelectionValue,
} from '@/api/runRequests'
import {
  buildSyntheticInputs,
  buildSyntheticOutputs,
  type SyntheticInput,
  type SyntheticOutput,
} from '@/components/dag/inputsNodeData'
import {
  EMPTY_GRAPH,
  type RunPreparationStatus,
  type UseLabWorkflowRunStateOptions,
} from './labWorkflowRunStateSupport'
import type {
  RunPreview,
  RunReadinessIssue,
} from '@/types'
import { formatApiErrorMessage, isAmbiguousMutationOutcome } from '@/api/client'
import {
  seedWorkflowInputDraft,
  workflowInputCommands,
  workflowInputErrors as validateWorkflowInputs,
  type WorkflowInputDraft,
} from '@/utils/workflowInputs'

function canonicalIntentValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalIntentValue)
  if (value != null && typeof value === 'object') {
    return Object.fromEntries(
      Object.entries(value)
        .filter(([, child]) => child !== undefined)
        .sort(([left], [right]) => left.localeCompare(right))
        .map(([key, child]) => [key, canonicalIntentValue(child)]),
    )
  }
  return value
}

function launchIntentSignature(value: unknown): string {
  return JSON.stringify(canonicalIntentValue(value)) ?? 'undefined'
}

function formatReadinessDisabledReason(issues: RunReadinessIssue[]): string | undefined {
  const blocking = issues.filter((issue) => issue.blocking)
  if (blocking.length === 0) return undefined
  const first = blocking[0]
  if (blocking.length === 1) return first.message
  return `${first.message} ${blocking.length - 1} more readiness blockers remain.`
}

function workflowId(workflow: SurfaceDiscoveredWorkflow): string {
  return `${workflow.source_id}\u0000${workflow.workflow_key}`
}

export function useLabWorkflowRunState({
  labId,
  sessionsLoading,
  activeSession,
  activeTranscriptId,
  beginRunNavigation,
}: UseLabWorkflowRunStateOptions) {
  const [activeWorkflowId, setActiveWorkflowId] = useState<string | null>(null)
  const [runPreparationStatus, setRunPreparationStatus] = useState<RunPreparationStatus>(null)
  const [uploadCodeBundle, setUploadCodeBundle] = useState(false)
  const [runPreparationError, setRunPreparationError] = useState<string | null>(null)
  const [settledRunPreview, setSettledRunPreview] = useState<{
    requestSignature: string
    data: RunPreview | undefined
    error: Error | null
  } | null>(null)
  const [runError, setRunError] = useState<string | null>(null)
  const [isRunningPipeline, setIsRunningPipeline] = useState(false)
  const [selectedRunProfile, setSelectedRunProfile] = useState<RunProfileSelectionValue>(
    DEFAULT_RUN_PROFILE_SELECTION,
  )
  // Browser-local editor state. Canonical RuntimeInput commands are derived
  // from dirty drafts only; untouched defaults remain server-owned.
  const [workflowInputValues, setWorkflowInputValues] = useState<
    Record<string, WorkflowInputDraft>
  >({})
  const pendingLaunchIntent = useRef<{ signature: string; idempotencyKey: string } | null>(null)
  const launchInFlightRef = useRef(false)

  const prepareAndStartRun = usePrepareAndStartRun()
  const discovery = useDiscovery()
  const discoveredWorkflows = discovery.workflows
  const workflows = discoveredWorkflows

  const activeDiscoveredWorkflow = useMemo(
    () => discoveredWorkflows.find((workflow) => workflowId(workflow) === activeWorkflowId) ?? null,
    [activeWorkflowId, discoveredWorkflows],
  )
  const dagSpec: WorkflowGraphProjection = useMemo(
    () => activeDiscoveredWorkflow?.graph ?? EMPTY_GRAPH,
    [activeDiscoveredWorkflow],
  )
  const dagNodes = useMemo(() => dagSpec.nodes ?? [], [dagSpec.nodes])

  // Declared workflow inputs (the public interface) for the inputs form + Inputs node.
  const workflowInputSpecs: WorkflowInputSpec[] = useMemo(
    () => dagSpec.interface_inputs ?? [],
    [dagSpec.interface_inputs],
  )
  const workflowInputSignature = useMemo(
    () => JSON.stringify(
      workflowInputSpecs.map((spec) => ({
        name: spec.name,
        type: spec.type,
        required: spec.required,
        default: spec.default,
        json_schema: spec.json_schema,
      })),
    ),
    [workflowInputSpecs],
  )

  // Display declared defaults whenever the active workflow changes. A default
  // stays pristine until edited, so preview and launch omit it and canonical
  // run admission applies it.
  useEffect(() => {
    const seed: Record<string, WorkflowInputDraft> = {}
    for (const spec of workflowInputSpecs) {
      seed[spec.name] = seedWorkflowInputDraft(spec)
    }
    setWorkflowInputValues(seed)
    // Keyed on the workflow identity, not the spec array ref, to avoid churn.
  }, [activeWorkflowId, workflowInputSignature]) // eslint-disable-line react-hooks/exhaustive-deps

  const setWorkflowInputValue = useCallback((name: string, value: WorkflowInputDraft) => {
    setWorkflowInputValues((prev) => ({ ...prev, [name]: value }))
  }, [])

  const workflowInputErrors = useMemo(
    () => validateWorkflowInputs(workflowInputSpecs, workflowInputValues),
    [workflowInputSpecs, workflowInputValues],
  )
  const workflowInputCommandValues = useMemo(
    () => workflowInputCommands(workflowInputValues),
    [workflowInputValues],
  )

  const workflowInputsValid = Object.keys(workflowInputErrors).length === 0

  // Synthetic Inputs node rows for the static workflow Inputs source node.
  const inputsNodeInputs: SyntheticInput[] = useMemo(
    () => buildSyntheticInputs(workflowInputSpecs, null, 'build'),
    [workflowInputSpecs],
  )
  const outputsNodeOutputs: SyntheticOutput[] = useMemo(
    () => buildSyntheticOutputs(dagSpec.interface_outputs),
    [dagSpec.interface_outputs],
  )

  const activeSessionAttachmentsQuery = useSessionAttachments(
    labId,
    activeSession?.id ?? null,
    {
      enabled: !sessionsLoading
        && !!activeSession?.id,
    },
  )
  const activeSessionAttachments = useMemo(
    () => activeSessionAttachmentsQuery.data ?? [],
    [activeSessionAttachmentsQuery.data],
  )
  const hasActiveSessionAttachmentsSnapshot = activeSessionAttachmentsQuery.data !== undefined
  const activeSessionAttachmentsUnavailable = Boolean(
    activeSession
    && activeSessionAttachmentsQuery.error
    && !hasActiveSessionAttachmentsSnapshot,
  )
  const activeSessionAttachmentsLoading = Boolean(
    activeSession
    && !hasActiveSessionAttachmentsSnapshot
    && !activeSessionAttachmentsUnavailable,
  )

  const surfaceDiscoveryTarget = useMemo(() => {
    if (!activeSession?.id) return null
    if (!hasActiveSessionAttachmentsSnapshot) return null
    return attachmentCollectionDiscoveryTarget(
      labId,
      activeSessionAttachments.map((attachment) => attachment.attachment_id),
    )
  }, [
    activeSession,
    activeSessionAttachments,
    hasActiveSessionAttachmentsSnapshot,
    labId,
  ])
  useBindDiscoveryTarget(surfaceDiscoveryTarget)

  const runPreparationBusyLabel = useMemo(() => {
    if (runPreparationStatus === 'preparing') return 'Preparing run...'
    return null
  }, [runPreparationStatus])

  const activeWorkflowKey = useMemo<string | null>(
    () => activeDiscoveredWorkflow?.workflow_key ?? null,
    [activeDiscoveredWorkflow],
  )
  const activeWorkflowSourceId = activeDiscoveredWorkflow?.source_id ?? null
  const staticRunDisabledReason = useMemo(() => {
    if (!activeSession) return 'Create or select a session'
    if (!activeDiscoveredWorkflow) return 'Select a workflow'
    if (dagNodes.length === 0) return 'Workflow has no nodes'
    return undefined
  }, [
    activeDiscoveredWorkflow,
    activeSession,
    dagNodes.length,
  ])

  useEffect(() => {
    if (
      workflows.length > 0
      && (!activeWorkflowId || !workflows.some((workflow) => workflowId(workflow) === activeWorkflowId))
    ) {
      setActiveWorkflowId(workflowId(workflows[0]))
      return
    }
    if (workflows.length === 0 && activeWorkflowId) {
      setActiveWorkflowId(null)
    }
  }, [
    activeWorkflowId,
    workflows,
  ])

  const runPreviewRequest = useMemo(
    () => (
      activeWorkflowKey
      && activeWorkflowSourceId
      && dagNodes.length > 0
        ? {
          lab_id: labId,
          workflow: {
            source_id: activeWorkflowSourceId,
            workflow_key: activeWorkflowKey,
          },
          inputs: workflowInputCommandValues,
          ...(selectedRunProfile !== undefined
            ? { run_profile: selectedRunProfile }
            : {}),
        }
        : null
    ),
    [
      activeWorkflowKey,
      activeWorkflowSourceId,
      dagNodes.length,
      labId,
      selectedRunProfile,
      workflowInputCommandValues,
    ],
  )
  const runPreviewQuery = usePreviewRun(runPreviewRequest, {
    enabled: runPreparationStatus !== null
      && !staticRunDisabledReason
      && workflowInputsValid,
  })
  const {
    data: latestRunPreview,
    error: latestRunPreviewError,
    fetchStatus: runPreviewFetchStatus,
    refetch: refetchRunPreview,
  } = runPreviewQuery
  const runPreviewRequestSignature = useMemo(
    () => launchIntentSignature(runPreviewRequest && {
      ...runPreviewRequest,
      inputs: serializeRunInputs(runPreviewRequest.inputs),
    }),
    [runPreviewRequest],
  )
  const runPreparationOpen = runPreparationStatus !== null

  // Workspace notifications recheck the same launch intent in the background.
  // Keep its last completed result visible so refreshes neither flash errors
  // nor toggle Run. Opening the dialog resets this result; a different request
  // must use its own preview. Final launch admission still checks readiness.
  useEffect(() => {
    if (!runPreparationOpen || runPreviewFetchStatus !== 'idle') return
    setSettledRunPreview({
      requestSignature: runPreviewRequestSignature,
      data: latestRunPreview,
      error: latestRunPreviewError,
    })
  }, [
    latestRunPreview,
    latestRunPreviewError,
    runPreparationOpen,
    runPreviewFetchStatus,
    runPreviewRequestSignature,
  ])
  const currentRunPreview = settledRunPreview?.requestSignature === runPreviewRequestSignature
    ? settledRunPreview
    : null
  const runPreview = currentRunPreview?.data
  const runPreviewError = currentRunPreview?.error
  const workflowDiscovery = discovery
  const {
    blocks,
    sources,
    inspectors,
    isLoading: isDiscoveryLoading,
  } = workflowDiscovery
  const previewPreparation = runPreview?.preparation ?? null
  const previewRequiresPublish = previewPreparation?.requires_publish ?? false
  const preparationBlockedReason = previewPreparation?.blocked_reason ?? null
  const runPreparationActionLabel = previewPreparation?.action_label ?? 'Run'
  const readinessDisabledReason = useMemo(() => {
    if (previewRequiresPublish) return undefined
    if (!runPreview || runPreview.readiness.issues.length === 0) return undefined
    return formatReadinessDisabledReason(runPreview.readiness.issues)
  }, [
    previewRequiresPublish,
    runPreview,
  ])
  const runPreparationReadError = runPreviewError != null
    ? formatApiErrorMessage(runPreviewError, 'Could not check run requirements.')
    : null
  const runPreparationReady = (
    runPreparationStatus !== null
    && !staticRunDisabledReason
    && workflowInputsValid
    && runPreview != null
    && runPreviewError == null
    && preparationBlockedReason == null
    && readinessDisabledReason == null
    && runPreparationError == null
  )
  const showsRunPreparationDialog = activeDiscoveredWorkflow != null
  const runPreparationInlineError = runPreparationStatus === null
    ? null
    : runPreparationError
      ?? runPreparationReadError
      ?? preparationBlockedReason
      ?? readinessDisabledReason
      ?? null
  // The outer action opens the dialog; input and readiness blockers belong to
  // its launch button so the dialog remains accessible after a failed check.
  const actionRunDisabledReason = staticRunDisabledReason
  const launchTranscriptId = activeTranscriptId ?? activeSession?.open_transcript_id ?? null

  const executeRun = useCallback(async () => {
    if (launchInFlightRef.current) return
    if (
      !activeSession
      || dagNodes.length === 0
      || !activeWorkflowKey
      || !activeWorkflowSourceId
    ) return
    if (!workflowInputsValid) return

    const launchRequest = {
      lab_id: labId,
      ...(launchTranscriptId
        ? { launch_transcript_id: launchTranscriptId }
        : {}),
      workflow: {
        source_id: activeWorkflowSourceId,
        workflow_key: activeWorkflowKey,
      },
      inputs: workflowInputCommandValues,
      ...(uploadCodeBundle ? { upload_code_bundle: true } : {}),
      ...(selectedRunProfile !== undefined
        ? { run_profile: selectedRunProfile }
        : {}),
    }
    const signature = launchIntentSignature({
      ...launchRequest,
      inputs: serializeRunInputs(workflowInputCommandValues),
    })
    let intent = pendingLaunchIntent.current
    if (intent?.signature !== signature) {
      intent = {
        signature,
        idempotencyKey: crypto.randomUUID(),
      }
      pendingLaunchIntent.current = intent
    }
    const idempotencyKey = intent.idempotencyKey

    const completeNavigation = beginRunNavigation()
    launchInFlightRef.current = true
    setRunPreparationError(null)
    setRunError(null)
    setIsRunningPipeline(true)
    try {
      const run = await prepareAndStartRun.mutateAsync({
        ...launchRequest,
        idempotency_key: idempotencyKey,
      })
      if (pendingLaunchIntent.current?.signature === signature) {
        pendingLaunchIntent.current = null
      }
      setSelectedRunProfile(DEFAULT_RUN_PROFILE_SELECTION)
      setUploadCodeBundle(false)
      setRunPreparationStatus(null)
      completeNavigation(run.id, {
        sessionId: activeSession.id,
      })
    } catch (error) {
      if (
        pendingLaunchIntent.current?.signature === signature
        && !isAmbiguousMutationOutcome(error)
      ) {
        pendingLaunchIntent.current = null
      }
      const message = formatApiErrorMessage(error, 'Failed to start run')
      if (showsRunPreparationDialog) {
        setRunPreparationError(message)
        setRunPreparationStatus('idle')
      } else {
        setRunError(message)
      }
    } finally {
      launchInFlightRef.current = false
      setIsRunningPipeline(false)
    }
  }, [
    activeSession,
    activeWorkflowKey,
    activeWorkflowSourceId,
    dagNodes.length,
    labId,
    launchTranscriptId,
    beginRunNavigation,
    prepareAndStartRun,
    selectedRunProfile,
    uploadCodeBundle,
    showsRunPreparationDialog,
    workflowInputCommandValues,
    workflowInputsValid,
  ])

  const handleRunPipeline = useCallback(async () => {
    if (dagNodes.length === 0 || !activeWorkflowKey || !activeWorkflowSourceId) return
    if (actionRunDisabledReason) {
      setRunError(actionRunDisabledReason)
      return
    }

    // Preview is scoped to the open preparation dialog. Opening with valid
    // inputs explicitly refreshes launchability; invalid inputs wait until
    // local form validation enables the query.
    if (showsRunPreparationDialog) {
      setSettledRunPreview(null)
      setRunPreparationStatus('idle')
      setRunPreparationError(null)
      // Opening the dialog also retries its requirements check. Reuse an
      // in-flight check, and wait for required inputs before requesting one.
      if (workflowInputsValid) void refetchRunPreview({ cancelRefetch: false })
    } else {
      void executeRun()
    }
  }, [
    actionRunDisabledReason,
    activeWorkflowKey,
    activeWorkflowSourceId,
    dagNodes.length,
    executeRun,
    refetchRunPreview,
    showsRunPreparationDialog,
    workflowInputsValid,
  ])

  const updateRunPreparationStatus = useCallback((status: RunPreparationStatus) => {
    if (status === null) pendingLaunchIntent.current = null
    setRunPreparationStatus(status)
  }, [])

  return {
    actionRunDisabledReason,
    activeWorkflowId,
    activeWorkflowKey,
    activeWorkflowSourceId,
    blocks,
    resetRunPreparationDialog: () => {
      // The preparation dialog has fully closed. Reset browser-local launch
      // choices; final admission remains authoritative on the server.
      setSelectedRunProfile(DEFAULT_RUN_PROFILE_SELECTION)
      setUploadCodeBundle(false)
      pendingLaunchIntent.current = null
    },
    dagSpec,
    inputsNodeInputs,
    outputsNodeOutputs,
    workflowInputSpecs,
    workflowInputValues,
    workflowInputErrors,
    workflowInputsValid,
    setWorkflowInputValue,
    executeRun,
    handleRunPipeline,
    inspectors,
    isDiscoveryLoading,
    isRunningPipeline,
    sessionAttachments: activeSessionAttachments,
    sessionAttachmentsLoading: activeSessionAttachmentsLoading,
    sessionAttachmentsUnavailable: activeSessionAttachmentsUnavailable,
    refetchSessionAttachments: activeSessionAttachmentsQuery.refetch,
    runError,
    runPreparationActionLabel,
    runPreparationBusyLabel,
    runPreparationInlineError,
    runPreparationReady,
    runPreparationStatus,
    selectedRunProfile,
    setActiveWorkflowId,
    setSelectedRunProfile,
    uploadCodeBundle,
    setUploadCodeBundle,
    setRunError,
    setRunPreparationStatus: updateRunPreparationStatus,
    sources,
    staticRunDisabledReason,
    workflowDiscovery,
    workflows,
  }
}
