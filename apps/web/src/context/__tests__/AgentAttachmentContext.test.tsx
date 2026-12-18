import { useState } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import { AgentAttachmentProvider, useAgentAttachments } from '../AgentAttachmentContext'

function AttachmentControls() {
  const {
    attachments,
    canAttach,
    addAttachment,
    clearAttachmentsForScope,
  } = useAgentAttachments()

  return (
    <div>
      <div data-testid="can-attach">{String(canAttach)}</div>
      <div data-testid="attachment-count">{attachments.length}</div>
      <div data-testid="attachment-names">
        {attachments
          .filter((attachment) => attachment.type === 'artifact')
          .map((attachment) => attachment.artifactName)
          .join(',')}
      </div>
      <button
        type="button"
        onClick={() => {
          addAttachment({
            type: 'artifact',
            artifactId: `artifact-${attachments.length + 1}`,
            artifactName: `artifact-${attachments.length + 1}.json`,
            contentHash: 'abcdef1234567890',
            sizeBytes: 1024,
            nodeId: null,
            runId: null,
          })
        }}
      >
        Add attachment
      </button>
      <button
        type="button"
        onClick={() => {
          clearAttachmentsForScope('session-1', 'transcript-1')
        }}
      >
        Clear first scope
      </button>
    </div>
  )
}

function ScopedProviderHarness() {
  const [scope, setScope] = useState<{ sessionId: string | null; transcriptId: string | null }>({
    sessionId: 'session-1',
    transcriptId: 'transcript-1',
  })

  return (
    <div>
      <button type="button" onClick={() => setScope({ sessionId: 'session-1', transcriptId: 'transcript-1' })}>
        Scope one
      </button>
      <button type="button" onClick={() => setScope({ sessionId: 'session-1', transcriptId: 'transcript-2' })}>
        Scope two
      </button>
      <button type="button" onClick={() => setScope({ sessionId: null, transcriptId: null })}>
        No scope
      </button>
      <AgentAttachmentProvider sessionId={scope.sessionId} transcriptId={scope.transcriptId}>
        <AttachmentControls />
      </AgentAttachmentProvider>
    </div>
  )
}

describe('AgentAttachmentContext', () => {
  it('isolates attachment drafts per session/transcript scope and restores them on switch', () => {
    render(<ScopedProviderHarness />)

    fireEvent.click(screen.getByRole('button', { name: 'Add attachment' }))
    expect(screen.getByTestId('attachment-names')).toHaveTextContent('artifact-1.json')

    fireEvent.click(screen.getByRole('button', { name: 'Scope two' }))
    expect(screen.getByTestId('attachment-count')).toHaveTextContent('0')

    fireEvent.click(screen.getByRole('button', { name: 'Add attachment' }))
    expect(screen.getByTestId('attachment-names')).toHaveTextContent('artifact-1.json')

    fireEvent.click(screen.getByRole('button', { name: 'Scope one' }))
    expect(screen.getByTestId('attachment-count')).toHaveTextContent('1')
    expect(screen.getByTestId('attachment-names')).toHaveTextContent('artifact-1.json')
  })

  it('can evict a specific scope explicitly and disables attachment writes without a scope', () => {
    render(<ScopedProviderHarness />)

    fireEvent.click(screen.getByRole('button', { name: 'Add attachment' }))
    fireEvent.click(screen.getByRole('button', { name: 'Scope two' }))
    fireEvent.click(screen.getByRole('button', { name: 'Add attachment' }))
    fireEvent.click(screen.getByRole('button', { name: 'Clear first scope' }))
    fireEvent.click(screen.getByRole('button', { name: 'Scope one' }))

    expect(screen.getByTestId('attachment-count')).toHaveTextContent('0')

    fireEvent.click(screen.getByRole('button', { name: 'No scope' }))
    expect(screen.getByTestId('can-attach')).toHaveTextContent('false')
    fireEvent.click(screen.getByRole('button', { name: 'Add attachment' }))
    expect(screen.getByTestId('attachment-count')).toHaveTextContent('0')
  })
})
