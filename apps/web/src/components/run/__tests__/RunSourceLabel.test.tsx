import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import type { RunAttachmentSourceRevision, RunPublishedRefSelector, RunSummary } from '@/types'
import RunSourceLabel from '../RunSourceLabel'

const COMMIT_SHA = 'ae12f868289be998c28cac1d66c982bfbd9cd036'
const SESSION_BRANCH = 'session/8524b764/athena-test-0011'

describe('RunSourceLabel', () => {
  it.each<{
    ref: RunPublishedRefSelector
    label: string
    title: string
    icon: string
  }>([
    {
      ref: { kind: 'branch', branch_name: 'main' },
      label: 'main',
      title: 'Branch: main',
      icon: 'lucide-git-branch',
    },
    {
      ref: { kind: 'commit', commit_sha: COMMIT_SHA },
      label: 'ae12f86',
      title: `Commit: ${COMMIT_SHA}`,
      icon: 'lucide-git-commit-horizontal',
    },
  ])('renders the published $ref.kind selector, not just its pinned commit', ({ ref, label, title, icon }) => {
    render(<RunSourceLabel run={{
      launch_source: {
        kind: 'published_ref',
        repo_id: 'github.com/acme/repo',
        repo_url: 'https://github.com/acme/repo.git',
        requested_ref: ref,
        commit_sha: COMMIT_SHA,
      },
    }} />)

    const sourceLabel = screen.getByLabelText(title)
    expect(sourceLabel).toHaveTextContent(label)
    expect(sourceLabel).toHaveAttribute('title', title)
    expect(sourceLabel.querySelector('svg')).toHaveClass(icon)
    expect(screen.queryByText('detached')).not.toBeInTheDocument()
  })

  it.each<RunAttachmentSourceRevision>([
    { state: 'preparing', observed_head_sha: COMMIT_SHA, is_dirty: true },
    { state: 'published', commit_sha: COMMIT_SHA },
  ])('preserves the attachment branch for a $state revision', (revision) => {
    const run: Pick<RunSummary, 'launch_source'> = {
      launch_source: {
        kind: 'attachment',
        attachment_id: 'attachment-1',
        workspace_id: 'workspace-1',
        authoring_context_id: 'context-1',
        repo_id: 'github.com/acme/repo',
        repo_url: 'https://github.com/acme/repo.git',
        branch_name: SESSION_BRANCH,
        revision,
      },
    }
    const { rerender } = render(<RunSourceLabel run={run} />)

    expect(screen.getByText(SESSION_BRANCH)).toBeInTheDocument()
    expect(screen.getByLabelText(`Branch: ${SESSION_BRANCH}`).querySelector('svg'))
      .toHaveClass('lucide-git-branch')

    rerender(<RunSourceLabel run={run} compactBranch />)

    expect(screen.getByText('session/8524b')).toBeInTheDocument()
    expect(screen.getByLabelText(`Branch: ${SESSION_BRANCH}`))
      .toHaveAttribute('title', `Branch: ${SESSION_BRANCH}`)
    expect(screen.queryByText(COMMIT_SHA.slice(0, 7))).not.toBeInTheDocument()
  })
})
