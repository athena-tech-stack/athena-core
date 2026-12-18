import { useClipboard } from '@athena/frontend/useClipboard'
import { X, Check, Copy, Terminal } from 'lucide-react'

interface InlineCommandHintProps {
  /** Muted lead-in text, e.g. "Add another lab with". */
  label: string
  /** Short command shown inside the pill, e.g. `athena sync`. */
  displayCommand: string
  /** Full command copied to the clipboard (may carry flags the pill omits). */
  copyCommand: string
  size?: 'md' | 'sm'
  className?: string
}

/**
 * Compact one-line CLI hint: a `>_` terminal glyph, a muted label, and a small
 * rounded pill with the gold mono command plus a copy button. Mirrors the
 * "Add another lab with `athena sync`" hint on the Labs page; the big-card
 * counterpart is CliCommandCard.
 */
export function InlineCommandHint({
  label,
  displayCommand,
  copyCommand,
  size = 'md',
  className,
}: InlineCommandHintProps) {
  const { copied, failed, copy: handleCopy, label: copyLabel } = useClipboard(copyCommand, 2000)
  const [commandHead, ...commandRest] = displayCommand.split(' ')

  const compact = size === 'sm'

  return (
    <div
      className={`flex items-center justify-center ${compact ? 'gap-1.5 text-[11px]' : 'gap-2 text-xs'} text-fg-subtle ${className ?? ''}`}
    >
      <Terminal className={compact ? 'w-3 h-3' : 'w-3.5 h-3.5'} />
      <span>{label}</span>
      <code
        className={`inline-flex items-center whitespace-nowrap font-mono text-fg-muted ${compact ? 'gap-1.5' : 'gap-2'}`}
      >
        <span className="underline decoration-line underline-offset-2">
          <span className="text-athena-400">{commandHead}</span>
          {commandRest.length > 0 ? ` ${commandRest.join(' ')}` : null}
        </span>
        <button
          type="button"
          onClick={handleCopy}
          className="flex items-center text-fg-subtle hover:text-fg transition-colors"
          title={copyLabel('Copy to clipboard')}
          aria-label={copyLabel(`Copy command: ${copyCommand}`)}
        >
          {copied ? (
            <Check className={`${compact ? 'w-2.5 h-2.5' : 'w-3 h-3'} text-success`} />
          ) : failed ? (
            <X className={`${compact ? 'w-2.5 h-2.5' : 'w-3 h-3'} text-error`} />
          ) : (
            <Copy className={compact ? 'w-2.5 h-2.5' : 'w-3 h-3'} />
          )}
        </button>
      </code>
    </div>
  )
}
