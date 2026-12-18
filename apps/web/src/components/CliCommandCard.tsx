import { useClipboard } from '@athena/frontend/useClipboard'
import { X, Check, Copy, Terminal } from 'lucide-react'
import { commandFromSegments, type CommandSegment } from '@/utils/cliCommand'

export type { CommandSegment }

const TONE_CLASSES: Record<CommandSegment['tone'], string> = {
  cmd: 'text-athena-400',
  plain: 'text-fg',
  flag: 'text-fg-subtle',
  value: 'text-success',
}

interface CliCommandCardProps {
  segments: CommandSegment[]
  className?: string
}

export function CliCommandCard({ segments, className }: CliCommandCardProps) {
  const command = commandFromSegments(segments)
  const { copied, failed, copy: copyCommand, label: copyLabel } = useClipboard(command)

  return (
    <div className={`overflow-hidden rounded-xl border border-line text-left ${className ?? ''}`}>
      <div className="flex items-center justify-between border-b border-line bg-bg-secondary px-4 py-2">
        <div className="flex items-center gap-2">
          <Terminal className="h-3.5 w-3.5 text-fg-subtle" />
          <span className="font-mono text-xs text-fg-muted">terminal</span>
        </div>
        <button
          type="button"
          onClick={copyCommand}
          className="text-fg-muted transition-colors hover:text-fg"
          title={copyLabel('Copy to clipboard')}
          aria-label={copyLabel('Copy to clipboard')}
        >
          {copied ? (
            <Check className="h-3.5 w-3.5 text-success" />
          ) : failed ? (
            <X className="h-3.5 w-3.5 text-error" />
          ) : (
            <Copy className="h-3.5 w-3.5" />
          )}
        </button>
      </div>
      {/* pre-wrap + break-all so long token/uuid flags wrap instead of clipping. */}
      <pre className="bg-bg px-4 py-3 text-sm font-mono whitespace-pre-wrap break-all">
        <code>
          {segments.map((segment, index) => (
            <span key={index} className={TONE_CLASSES[segment.tone]}>
              {segment.text}
            </span>
          ))}
        </code>
      </pre>
    </div>
  )
}
