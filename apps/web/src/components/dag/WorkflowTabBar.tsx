import { useRef, type WheelEvent } from 'react'
import { Play } from 'lucide-react'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import { useShiftKey } from '@/hooks/useShiftKey'
import type { SurfaceDiscoveredWorkflow } from '@athena/contracts/generated/shared-contracts'
import { cn } from '@/utils/cn'
import {
  attachmentIdFromDiscoverySource,
  type Attachment,
} from '@/types/attachments'

function workflowAttachment(workflow: SurfaceDiscoveredWorkflow): Attachment | null {
  const attachmentId = attachmentIdFromDiscoverySource(workflow.source_id)
  if (!attachmentId) return null
  return {
    type: 'workflow',
    attachmentId,
    workflowKey: workflow.workflow_key,
    workflowName: workflow.name,
    nodeCount: workflow.graph.nodes?.length ?? 0,
  }
}

interface WorkflowTabBarProps {
  workflows: SurfaceDiscoveredWorkflow[]
  activeWorkflowId: string | null
  onSelectWorkflow: (id: string) => void
  onRunPipeline?: () => void
  canRun?: boolean
  isRunning?: boolean
  disabledReason?: string
  rightOffset?: number
}

export default function WorkflowTabBar({
  workflows,
  activeWorkflowId,
  onSelectWorkflow,
  onRunPipeline,
  canRun = false,
  isRunning = false,
  disabledReason,
  rightOffset = 0,
}: WorkflowTabBarProps) {
  const attachmentsContext = useAgentAttachmentsOptional()
  const canAttach = attachmentsContext?.canAttach ?? false
  const shiftPressed = useShiftKey()
  const scrollRef = useRef<HTMLDivElement | null>(null)

  const handleWorkflowShiftClick = (workflow: SurfaceDiscoveredWorkflow) => {
    if (!attachmentsContext || !canAttach) return
    const attachment = workflowAttachment(workflow)
    if (!attachment) return
    if (attachmentsContext.isAttached(attachment)) {
      attachmentsContext.removeAttachment(attachment)
    } else {
      attachmentsContext.addAttachment(attachment)
    }
  }

  if (workflows.length === 0) return null

  const getTooltip = () => {
    if (isRunning) return 'Starting...'
    if (!activeWorkflowId) return 'Select a workflow'
    if (!canRun) return disabledReason ?? 'Cannot run'
    return 'Run pipeline'
  }

  const isDisabled = !canRun || isRunning

  const handleWorkflowWheel = (event: WheelEvent<HTMLDivElement>) => {
    const container = scrollRef.current
    if (!container) return
    if (container.scrollWidth <= container.clientWidth) return

    const dominantDelta = Math.abs(event.deltaY) >= Math.abs(event.deltaX)
      ? event.deltaY
      : event.deltaX
    if (dominantDelta === 0) return

    container.scrollLeft += dominantDelta
    event.preventDefault()
  }

  return (
    <div className="shrink-0 border-t border-line/50 bg-bg/80 backdrop-blur-sm">
      <div
        className="agent-panel-motion flex items-center gap-3 px-4 py-2"
        style={{ paddingRight: rightOffset ? rightOffset + 16 : 16 }}
      >
        <div
          ref={scrollRef}
          data-testid="workflow-tab-scroll"
          onWheel={handleWorkflowWheel}
          className="scrollbar-hidden flex min-w-0 flex-1 items-center gap-2 overflow-x-auto pr-4"
        >
          {workflows.map((workflow) => {
            const id = `${workflow.source_id}\u0000${workflow.workflow_key}`
            const isActive = id === activeWorkflowId
            const attachment = workflowAttachment(workflow)
            const isWorkflowAttached = attachment
              ? attachmentsContext?.isAttached(attachment) ?? false
              : false
            return (
              <button
                key={id}
                onClick={(e) => {
                  if (e.shiftKey && canAttach) {
                    handleWorkflowShiftClick(workflow)
                  } else {
                    onSelectWorkflow(id)
                  }
                }}
                className={cn(
                  'px-3 py-1 text-xs font-mono rounded-full transition-colors whitespace-nowrap',
                  isActive
                    ? 'bg-athena-500/20 text-athena-400 border border-athena-500/30'
                    : 'text-fg-muted border border-transparent hover:text-fg hover:bg-bg-tertiary',
                  shiftPressed && canAttach && 'hover:shadow-glow-sm',
                  isWorkflowAttached && 'ring-2 ring-athena-400/50'
                )}
                title={
                  canAttach
                    ? `${workflow.name} (Shift+click to ${isWorkflowAttached ? 'detach' : 'attach'})`
                    : workflow.name
                }
              >
                {workflow.name}
              </button>
            )
          })}
        </div>
        <div className="flex shrink-0 items-center gap-2 pl-1">
          {onRunPipeline && (
            <button
              onClick={onRunPipeline}
              disabled={isDisabled}
              className={`relative flex items-center justify-center w-7 h-7 rounded-full transition-all ${
                isDisabled
                  ? 'bg-bg-tertiary text-fg-subtle cursor-not-allowed opacity-50'
                  : 'bg-athena-500/20 text-athena-400 hover:bg-athena-500/30 border border-athena-500/30'
              }`}
              title={getTooltip()}
            >
              <Play className={`w-3.5 h-3.5 ${isRunning ? 'animate-pulse' : ''}`} />
            </button>
          )}
        </div>
      </div>
    </div>
  )
}
