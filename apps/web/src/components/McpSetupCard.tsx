import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useClipboard } from '@athena/frontend/useClipboard'
import { useLocalTabs } from '@athena/frontend/useLocalTabs'
import { useEffect, useState } from 'react'
import { Check, Copy, X } from 'lucide-react'

type McpClientId = 'claude' | 'codex' | 'cursor' | 'opencode'

interface McpSetupCardProps {
  label: string
  labelClassName?: string
}

async function loadMcpServerUrl(signal: AbortSignal) {
  const response = await fetch('/.well-known/oauth-protected-resource/mcp', { signal })
  if (!response.ok) throw new Error('MCP resource metadata is unavailable')
  const metadata = await response.json() as { resource?: unknown }
  if (typeof metadata.resource !== 'string') {
    throw new Error('MCP resource metadata has no resource URL')
  }
  return new URL(metadata.resource).toString()
}

function clientSetups(url: string): Array<{
  id: McpClientId
  label: string
  setup: string
}> {
  return [
    {
      id: 'claude',
      label: 'Claude Code',
      setup: `claude mcp add --transport http athenalabs ${url}`,
    },
    {
      id: 'codex',
      label: 'Codex',
      setup: `codex mcp add athenalabs --url ${url}`,
    },
    {
      id: 'cursor',
      label: 'Cursor',
      setup: `{"mcpServers":{"athenalabs":{"url":"${url}"}}}`,
    },
    {
      id: 'opencode',
      label: 'OpenCode',
      setup: `opencode mcp add athenalabs --url ${url}`,
    },
  ]
}

export default function McpSetupCard({ label, labelClassName = '' }: McpSetupCardProps) {
  const [selectedClient, setSelectedClient] = useState<McpClientId>('claude')
  const tabs = useLocalTabs(selectedClient, setSelectedClient)
  const [mcpUrl, setMcpUrl] = useState<string | null>(null)
  const [loadFailed, setLoadFailed] = useState(false)
  const clients = clientSetups(mcpUrl ?? '')
  const selectedSetup = clients.find((candidate) => candidate.id === selectedClient)?.setup ?? ''

  useEffect(() => {
    const controller = new AbortController()
    void loadMcpServerUrl(controller.signal)
      .then(setMcpUrl)
      .catch((error: unknown) => {
        if (!(error instanceof DOMException && error.name === 'AbortError')) setLoadFailed(true)
      })
    return () => controller.abort()
  }, [])

  const { copied, failed, copy: copySetup, label: copyLabel } = useClipboard(selectedSetup)

  return (
    <div className="overflow-hidden rounded-xl border border-line">
      <div className="relative h-9 bg-bg-secondary px-4 border-b border-line flex items-center justify-between">
        <span className={`shrink-0 text-sm text-fg-muted font-mono ${labelClassName}`}>{label}</span>
        <div className="ml-auto flex min-w-0 items-center">
          <div
            className="flex min-w-0 items-center justify-end"
            {...tabs.listProps}
            aria-label="Coding agent"
          >
            {clients.map((candidate) => {
              const selected = candidate.id === selectedClient
              return (
                <button
                  key={candidate.id}
                  {...tabs.tabProps(candidate.id)}
                  className={`relative min-w-0 px-3 text-sm font-mono transition-colors after:absolute after:-bottom-2 after:left-3 after:right-3 after:z-10 after:h-0.5 ${
                    selected
                      ? 'text-fg after:bg-athena-400'
                      : 'text-fg-muted hover:text-fg after:bg-transparent'
                  }`}
                >
                  <span className="block truncate">{candidate.label}</span>
                </button>
              )
            })}
          </div>
          <button
            type="button"
            onClick={copySetup}
            disabled={!mcpUrl}
            className="ml-3 shrink-0 text-fg-muted transition-colors hover:text-fg disabled:cursor-not-allowed disabled:opacity-40"
            title={copyLabel()}
            aria-label={copyLabel()}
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
      </div>
      <pre {...tabs.panelProps(selectedClient)} className="flex h-[52px] items-center overflow-x-auto px-4 text-sm font-mono">
        {mcpUrl ? (
          <code className="text-athena-400">{selectedSetup}</code>
        ) : loadFailed ? (
          <span className="text-fg-subtle" aria-live="polite">
            MCP URL unavailable
          </span>
        ) : (
          <LoadingSpinner label="Loading MCP configuration" />
        )}
      </pre>
    </div>
  )
}
