import MarkdownContent from '@/components/MarkdownContent'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { memo, useRef, useEffect, useLayoutEffect, useState, useMemo, useCallback } from 'react'
import { Bot, Terminal, ChevronRight } from 'lucide-react'
import { ThinkingSpinner } from './ThinkingSpinner'
import type {
  AgentOutput,
  AgentOutputMetadata,
  AgentQuestion,
} from './types'
import AttachmentCard from './AttachmentCard'
import AgentInteractionHistoryCard from './AgentInteractionHistoryCard'
import { formatToolName } from './formatToolName'
import ToolCallCardView from './ToolCallCardView'
import { describeToolCallStatus, projectToolHistory } from './toolHistory'
import { attachmentIdentityKey } from '@/types/attachments'

const TOOL_FOLD_MIN_SIZE = 4
const TOOL_CARD_CLASS = 'ml-6 bg-bg-secondary border border-line rounded-lg overflow-hidden'
const TOOL_CARD_BUTTON_CLASS = 'w-full flex items-center gap-2 px-3 py-2 text-xs text-fg-muted hover:bg-bg-tertiary/50 transition-colors'

type MessageItem = {
  type: 'message'
  output: AgentOutput
  index: number
  key: string
}

type ToolCallItem = {
  type: 'tool_group'
  toolCall: AgentOutput
  toolResult?: AgentOutput
  key: string
}

type BaseStreamItem = MessageItem | ToolCallItem

type StreamItem = BaseStreamItem | {
  type: 'tool_fold'
  toolCalls: ToolCallItem[]
  key: string
}

// Normalize common model-authored Markdown before parsing.
function preprocessMarkdown(content: string): string {
  let processed = content
  // remark-math requires display delimiters on their own lines, while models
  // commonly emit the equivalent compact form at the start of a line.
  processed = processed.replace(
    /^[ \t]*\$\$(?![ \t]*$)([\s\S]*?)\$\$[ \t]*$/gm,
    (_match, expression: string) => `$$\n${expression}\n$$`,
  )
  processed = processed.replace(/\s+-\s+`/g, '\n- `')
  return processed
}

// Streaming updates must not reparse unchanged message bodies.
const CollapsibleContent = memo(function CollapsibleContent({ content, defaultExpanded = false }: { content: string; defaultExpanded?: boolean }) {
  const [expanded, setExpanded] = useState(defaultExpanded)

  // Sync: when this becomes the last bot message, expand it
  useEffect(() => {
    if (defaultExpanded) setExpanded(true)
  }, [defaultExpanded])

  const processedContent = preprocessMarkdown(content)
  const lines = processedContent.split('\n')
  const shouldTruncate = lines.length > 12

  const displayContent = shouldTruncate && !expanded
    ? lines.slice(0, 12).join('\n')
    : processedContent

  return (
    <div className="flex-1 min-w-0">
      <MarkdownContent content={displayContent} />
      {shouldTruncate && (
        <button
          onClick={() => setExpanded(!expanded)}
          className="text-xs text-athena-400 hover:text-athena-300 mt-1"
        >
          {expanded ? 'Show less' : 'Show more'}
        </button>
      )}
    </div>
  )
})

type ToolCardProps =
  | { toolCall: AgentOutput; toolResult?: AgentOutput }
  | { toolCall?: never; toolResult: AgentOutput }

// Calls and results share one card, including results loaded before their call.
function ToolCard({ toolCall, toolResult }: ToolCardProps) {
  const path = toolCall?.metadata?.path
  const rawName = toolCall?.metadata?.tool_name ?? toolResult?.metadata?.tool_name
  const isError = toolResult?.metadata?.is_error === true
  const unnamedLabel = toolCall ? 'Tool' : (isError ? 'Tool error' : 'Tool result')
  const displayName = rawName ? formatToolName(rawName) : unnamedLabel
  const input = toolCall?.metadata?.input
  const isRunning = !toolResult
  const pendingStatus = isRunning && toolCall ? describeToolCallStatus(toolCall) : null

  return (
    <ToolCallCardView rawName={rawName} displayName={displayName} path={path} input={input}
      approval={toolCall?.metadata?.approval ?? toolResult?.metadata?.approval}
      pendingStatus={pendingStatus} toolResult={toolResult} />
  )
}

function isCompletedToolCall(item: BaseStreamItem): item is ToolCallItem {
  return item.type === 'tool_group'
    && item.toolResult !== undefined
}

function foldCompletedToolCalls(items: BaseStreamItem[]): StreamItem[] {
  const folded: StreamItem[] = []
  let index = 0

  while (index < items.length) {
    const item = items[index]
    if (!isCompletedToolCall(item)) {
      folded.push(item)
      index += 1
      continue
    }

    const toolCalls: ToolCallItem[] = [item]
    let nextIndex = index + 1
    while (nextIndex < items.length) {
      const nextItem = items[nextIndex]
      if (!isCompletedToolCall(nextItem)) break
      toolCalls.push(nextItem)
      nextIndex += 1
    }

    if (toolCalls.length >= TOOL_FOLD_MIN_SIZE) {
      folded.push({
        type: 'tool_fold',
        toolCalls,
        key: `tool-fold:${toolCalls[0].key}`,
      })
    } else {
      folded.push(...toolCalls)
    }
    index = nextIndex
  }

  return folded
}

function CompletedToolFold({ toolCalls }: { toolCalls: ToolCallItem[] }) {
  const [revealed, setRevealed] = useState(false)

  if (revealed) {
    return (
      <>
        {toolCalls.map((toolCall) => (
          <ToolCard
            key={toolCall.key}
            toolCall={toolCall.toolCall}
            toolResult={toolCall.toolResult}
          />
        ))}
      </>
    )
  }

  return (
    <div className={TOOL_CARD_CLASS}>
      <button
        type="button"
        onClick={() => setRevealed(true)}
        className={TOOL_CARD_BUTTON_CLASS}
      >
        <Terminal className="w-3.5 h-3.5 flex-shrink-0" />
        <span className="font-medium">{toolCalls.length} tool calls</span>
        <ChevronRight className="ml-auto w-3.5 h-3.5 flex-shrink-0" />
      </button>
    </div>
  )
}

// Streaming indicator — asterisk spinner
export function StreamingIndicator() {
  return (
    <div className="flex items-center text-sm text-fg-muted" role="status" aria-label="Agent activity">
      <ThinkingSpinner />
    </div>
  )
}

interface BuildOutputStreamProps {
  outputs: AgentOutput[]
  isRunning?: boolean
  hasOlderOutputs?: boolean
  isLoadingOlderOutputs?: boolean
  onLoadOlderOutputs?: () => void | Promise<unknown>
  pendingQuestion?: AgentQuestion
  onQuestionResponse?: (answers: Record<string, string | string[]>) => void
}

function outputMetadataString(
  output: AgentOutput,
  key: 'stream_id' | 'entry_id' | 'turn_call_id' | 'tool_use_id' | 'local_id',
): string | null {
  const value = output.metadata?.[key]
  return typeof value === 'string' && value.trim().length > 0 ? value : null
}

function outputMetadataNumber(output: AgentOutput, key: 'seq'): number | null {
  const value = output.metadata?.[key]
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

function outputMetadataAttachments(
  output: AgentOutput,
): NonNullable<AgentOutputMetadata['attachments']> | null {
  const attachments = output.metadata?.attachments
  return Array.isArray(attachments) ? attachments : null
}

function outputKey(output: AgentOutput, index: number): string {
  const localId = outputMetadataString(output, 'local_id')
  if (localId) return `local:${localId}`
  const entryId = outputMetadataString(output, 'entry_id')
  if (entryId) return `entry:${entryId}`
  const streamId = outputMetadataString(output, 'stream_id')
  if (streamId) return `stream:${streamId}`
  const callId = outputMetadataString(output, 'turn_call_id')
  if (callId) return `${output.type}:tool:${callId}`
  const seq = outputMetadataNumber(output, 'seq')
  if (seq !== null) return `seq:${seq}:${output.type}`
  return `${output.type}:${index}`
}

function isStreamingAssistantText(output: AgentOutput): boolean {
  return output.type === 'text'
    && output.metadata?.role !== 'user'
    && output.metadata?.streaming === true
}

export default function BuildOutputStream({
  outputs: rawOutputs,
  isRunning = false,
  hasOlderOutputs = false,
  isLoadingOlderOutputs = false,
  onLoadOlderOutputs,
  pendingQuestion,
  onQuestionResponse,
}: BuildOutputStreamProps) {
  const { entries, hasPendingToolCall } = useMemo(() => projectToolHistory(rawOutputs), [rawOutputs])
  const containerRef = useRef<HTMLDivElement>(null)
  const isNearBottom = useRef(true)
  const hasInitialPosition = useRef(false)
  const olderLoadInFlight = useRef(false)
  const preOlderLoadScrollHeight = useRef<number | null>(null)
  const hasStreamingAssistantText = entries.some(({ output }) => isStreamingAssistantText(output))
  const showActivityIndicator = isRunning && !hasStreamingAssistantText && !hasPendingToolCall
  const hasVisibleItems = entries.length > 0 || showActivityIndicator

  const scrollToBottom = useCallback(() => {
    if (!containerRef.current) return
    containerRef.current.scrollTop = containerRef.current.scrollHeight
  }, [])

  const requestOlderOutputs = useCallback(() => {
    const container = containerRef.current
    if (!container || !hasOlderOutputs || isLoadingOlderOutputs || !onLoadOlderOutputs) return
    if (olderLoadInFlight.current) return

    olderLoadInFlight.current = true
    preOlderLoadScrollHeight.current = container.scrollHeight
    void Promise.resolve(onLoadOlderOutputs())
      .catch(() => undefined)
      .finally(() => {
        olderLoadInFlight.current = false
      })
  }, [hasOlderOutputs, isLoadingOlderOutputs, onLoadOlderOutputs])

  useLayoutEffect(() => {
    if (preOlderLoadScrollHeight.current !== null && containerRef.current) {
      const previousScrollHeight = preOlderLoadScrollHeight.current
      preOlderLoadScrollHeight.current = null
      containerRef.current.scrollTop += containerRef.current.scrollHeight - previousScrollHeight
      isNearBottom.current = false
      return
    }

    if (!hasVisibleItems) {
      hasInitialPosition.current = false
      isNearBottom.current = true
      return
    }
    if (!hasInitialPosition.current) {
      scrollToBottom()
      hasInitialPosition.current = true
    }
  }, [hasVisibleItems, entries, scrollToBottom])

  const handleScroll = useCallback(() => {
    if (!containerRef.current) return
    const { scrollTop, scrollHeight, clientHeight } = containerRef.current
    isNearBottom.current = scrollHeight - scrollTop - clientHeight < 100
    if (scrollTop < 96) {
      requestOlderOutputs()
    }
  }, [requestOlderOutputs])

  useEffect(() => {
    if (hasInitialPosition.current && isNearBottom.current) {
      scrollToBottom()
    }
  }, [entries, scrollToBottom, showActivityIndicator])

  // Find index of last bot message for default-expanded
  const lastBotMessageIndex = entries.reduceRight((found, { output }, i) => {
    if (found !== -1) return found
    if (output.type === 'text' && output.metadata?.role !== 'user') return i
    return -1
  }, -1)

  const items = useMemo(() => foldCompletedToolCalls(
    entries.map(({ output, result }, index): BaseStreamItem => {
      const key = outputKey(output, index)
      return output.type === 'tool_call'
        ? { type: 'tool_group', toolCall: output, toolResult: result, key }
        : { type: 'message', output, index, key }
    }),
  ), [entries])

  if (!hasVisibleItems) {
    return (
      <div ref={containerRef} className="flex h-full min-h-0 flex-1 items-center justify-center bg-bg px-6 text-center">
        <p className="font-mono text-[13px] text-fg-subtle">What would you like to cook?</p>
      </div>
    )
  }

  return (
    <div ref={containerRef} onScroll={handleScroll} data-output-scroll tabIndex={-1} className="h-full min-h-0 flex-1 overflow-y-auto overflow-x-hidden p-4 text-sm bg-bg outline-none">
      <div className="space-y-3">
        {(hasOlderOutputs || isLoadingOlderOutputs) ? (
          <div className="flex items-center justify-center py-1 text-[11px] text-fg-subtle">
            {isLoadingOlderOutputs ? (
              <LoadingSpinner label="Loading older messages" />
            ) : (
              <button
                type="button"
                onClick={requestOlderOutputs}
                disabled={!onLoadOlderOutputs}
                className="text-athena-400 hover:text-athena-300 disabled:text-fg-subtle"
              >
                Load older messages
              </button>
            )}
          </div>
        ) : null}
        {items.map((item) => {
          if (item.type === 'tool_fold') {
            return <CompletedToolFold key={item.key} toolCalls={item.toolCalls} />
          }

          if (item.type === 'tool_group') {
            return <ToolCard key={item.key} toolCall={item.toolCall} toolResult={item.toolResult} />
          }

          const output = item.output
          const originalIndex = item.index

          switch (output.type) {
            case 'agent_interaction':
              return (
                <AgentInteractionHistoryCard
                  key={item.key}
                  output={output}
                  pendingQuestion={pendingQuestion}
                  onQuestionResponse={onQuestionResponse}
                />
              )
            case 'text':
              if (output.metadata?.role === 'user') {
                const sender = output.metadata.sender
                const attachments = outputMetadataAttachments(output)
                return (
                  <div key={item.key} className="flex justify-end">
                    <div className="max-w-[80%] space-y-1">
                      {attachments && attachments.length > 0 && (
                        <div className="flex flex-wrap justify-end gap-1">
                          {attachments.map((attachment, index) => (
                            <AttachmentCard
                              key={`${attachmentIdentityKey(attachment)}:${index}`}
                              attachment={attachment}
                            />
                          ))}
                        </div>
                      )}
                      <div className="text-fg-muted bg-fg/[0.06] border border-line rounded-lg px-3 py-2">
                        {sender && (
                          <div className="mb-1 text-xs text-fg-muted" title={`Agent ${sender.agent_id} · Session ${sender.session_id}`}>
                            {sender.display_name ?? ('Agent ' + sender.agent_id.slice(0, 8))} · Session {sender.session_id.slice(0, 8)}
                          </div>
                        )}
                        <p className="text-sm text-fg whitespace-pre-wrap">{output.content}</p>
                        {output.metadata?.delivery_state === 'queued' ? (
                          <span className="mt-1 block text-right font-mono text-[10px] uppercase tracking-wide text-athena-300">
                            Queued
                          </span>
                        ) : null}
                      </div>
                    </div>
                  </div>
                )
              }
              return (
                <div key={item.key} className="text-fg leading-relaxed">
                  <div className="flex items-start gap-2">
                    <Bot className="w-4 h-4 text-athena-400 mt-0.5 flex-shrink-0" />
                    <CollapsibleContent
                      content={output.content}
                      defaultExpanded={originalIndex === lastBotMessageIndex}
                    />
                  </div>
                </div>
              )
            case 'thinking':
              return (
                <div key={item.key} className="text-fg-subtle text-xs italic">
                  <span className="text-athena-500">*</span> {output.content}
                </div>
              )
            case 'error':
              return null
            case 'tool_result':
              return (
                <ToolCard key={item.key} toolResult={output} />
              )
            default:
              return (
                <div key={item.key} className="text-fg whitespace-pre-wrap">{output.content}</div>
              )
          }
        })}
        {showActivityIndicator ? (
          <StreamingIndicator key="activity-indicator" />
        ) : null}
      </div>
    </div>
  )
}
