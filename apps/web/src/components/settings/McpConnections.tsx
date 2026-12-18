import { useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { Bot, Cable, Plus, Trash2 } from 'lucide-react'

import { api } from '@/api/client'
import McpSetupCard from '@/components/McpSetupCard'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import { PanelItemRow } from '@/components/ui/PanelItemRow'
import StandardDialog from '@/components/ui/StandardDialog'

type Grant = { id: string; client_name: string; expires_at: string }

export default function McpConnections() {
  const client = useQueryClient()
  const [setupOpen, setSetupOpen] = useState(false)
  const grants = useQuery({
    queryKey: ['mcp-grants'],
    queryFn: () => api.get<{ grants: Grant[] }>('/mcp/oauth/grants'),
  })
  const revoke = useMutation({
    mutationFn: (id: string) => api.delete(`/mcp/oauth/grants/${id}`),
    onSuccess: () => client.invalidateQueries({ queryKey: ['mcp-grants'] }),
  })
  return (
    <section className="space-y-5">
      <div className="flex items-start justify-between gap-4">
        <div>
          <h2 className="flex items-center gap-2 font-medium text-fg-muted text-xl">
            <Cable className="h-4 w-4" />
            MCP
          </h2>
          <p className="mt-1 text-xs text-fg-subtle">
            External agents authorized to use Athena through MCP across your teams.
          </p>
        </div>
        <button
          type="button"
          className="btn-primary btn-sm flex shrink-0 items-center gap-1.5"
          onClick={() => setSetupOpen(true)}
        >
          <Plus className="h-3.5 w-3.5" />
          Add agent
        </button>
      </div>

      {grants.isPending ? (
        <CenteredLoader className="min-h-40" />
      ) : grants.isLoadingError ? (
        <CollectionState
          kind="error"
          title="Unable to load connected agents."
          onRetry={() => grants.refetch()}
        />
      ) : grants.data.grants.length === 0 ? (
        <CollectionState
          kind="empty"
          icon={Bot}
          title="No agents connected."
          description="Add Athena as an MCP server in Codex, Claude Code, or another compatible client."
        />
      ) : (
        <div className="space-y-2">
          {grants.data.grants.map((grant) => (
            <PanelItemRow
              key={grant.id}
              icon={<Bot className="h-4 w-4 text-fg-muted" />}
              title={grant.client_name}
              metadata={`Expires ${new Date(grant.expires_at).toLocaleDateString()}`}
              actions={(
                <button
                  type="button"
                  className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
                  title={`Delete connection ${grant.client_name}`}
                  aria-label={`Delete connection ${grant.client_name}`}
                  disabled={revoke.isPending}
                  onClick={() => revoke.mutate(grant.id)}
                >
                  <Trash2 className="h-4 w-4" />
                </button>
              )}
            />
          ))}
        </div>
      )}

      {revoke.isError ? (
        <p role="alert" className="text-sm text-error">Could not revoke access. Try again.</p>
      ) : null}

      <StandardDialog
        open={setupOpen}
        title="Connect an agent"
        description="Add Athena as a remote MCP server."
        icon={<Cable className="h-4 w-4" />}
        size="lg"
        onClose={() => setSetupOpen(false)}
        footer={(
          <button type="button" className="btn-secondary btn-sm" onClick={() => setSetupOpen(false)}>
            Close
          </button>
        )}
      >
        <McpSetupCard label="Add to your coding agent" />
      </StandardDialog>
    </section>
  )
}
