import { useClipboard } from '@athena/frontend/useClipboard'
import { X, Check, Copy } from 'lucide-react'

/**
 * Copy-only display for a one-time compute identity token. The token lives only in
 * the create/rotate mutation's transient state — it is never persisted or
 * refetchable.
 */
export function OneTimeTokenBlock({
  token,
  label = 'Copy token',
  tone = 'success',
}: {
  token: string
  label?: string
  tone?: 'success' | 'default'
}) {
  const { copied, failed, copy: copyToken, label: copyLabel } = useClipboard(token, 2000)

  return (
    <div className="flex items-center gap-2 overflow-hidden rounded-xl border border-line bg-bg px-3 py-2">
      <code
        className={`min-w-0 flex-1 break-all font-mono text-sm ${
          tone === 'success' ? 'text-success' : 'text-fg'
        }`}
      >
        {token}
      </code>
      <button
        type="button"
        onClick={copyToken}
        className="shrink-0 text-fg-muted transition-colors hover:text-fg"
        title={copyLabel(label)}
        aria-label={copyLabel(label)}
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
  )
}
