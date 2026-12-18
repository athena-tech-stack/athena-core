import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  usePrepareSession,
  useReconcileSessionAttachment,
  useSelectSessionAttachmentBranch,
  useSessionAttachments,
} from '../hooks/sessionAttachments'
import { runKeys } from '../queryKeys'
import { sessionKeys } from '../sessionKeys'
import type { SessionAttachmentSummary } from '@/types'

function attachment(
  id: string,
  overrides: Partial<SessionAttachmentSummary> = {},
): SessionAttachmentSummary {
  return {
    attachment_id: id,
    position: 0,
    version: 1,
    workspace_id: `workspace-${id}`,
    branch_name: 'main',
    is_dirty: false,
    head_sha: 'head-1',
    published_head_sha: 'published-1',
    state: 'ready',
    host_compute_endpoint_id: 'endpoint-1',
    worktree_path: '/tmp/worktree',
    workspace_sync_root: '/tmp/workspace',
    checkout_status_label: 'Ready',
    checkout_unavailable: false,
    spawn_default_seed_branch_name: 'main',
    spawn_offline_helper_text: '',
    run_allowed: true,
    run_warning: null,
    run_block_reason: null,
    publish_allowed: true,
    publish_block_reason: null,
    ...overrides,
  }
}

function harness() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
  return { queryClient, wrapper }
}

describe('session attachment hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('loads attachments only when both lab and session scopes are available', async () => {
    const { wrapper } = harness()
    const get = vi.spyOn(api, 'get').mockResolvedValue([attachment('attachment-1')])

    const enabled = renderHook(() => useSessionAttachments('lab-1', 'session-1'), { wrapper })
    await waitFor(() => expect(enabled.result.current.isSuccess).toBe(true))
    expect(get).toHaveBeenCalledWith('/labs/lab-1/sessions/session-1/attachments', undefined, { signal: expect.any(AbortSignal) })

    const missingLab = renderHook(() => useSessionAttachments('', 'session-1'), { wrapper })
    const missingSession = renderHook(() => useSessionAttachments('lab-1', null), { wrapper })
    const disabled = renderHook(
      () => useSessionAttachments('lab-1', 'session-2', { enabled: false }),
      { wrapper },
    )
    await Promise.resolve()
    expect(missingLab.result.current.fetchStatus).toBe('idle')
    expect(missingSession.result.current.fetchStatus).toBe('idle')
    expect(disabled.result.current.fetchStatus).toBe('idle')
    expect(get).toHaveBeenCalledTimes(1)
  })

  it('prepares and selects branches while reconciling the exact cached attachment', async () => {
    const { queryClient, wrapper } = harness()
    const initial = [attachment('attachment-1'), attachment('attachment-2')]
    const previewKey = runKeys.preview({ lab_id: 'lab-1' } as never)
    queryClient.setQueryData(sessionKeys.sessionAttachments('lab-1', 'session-1'), initial)
    queryClient.setQueryData(previewKey, { run: null })
    const prepared = [attachment('attachment-1', { state: 'prepared' })]
    const selected = attachment('attachment-1', {
      branch_name: 'feature',
      version: 2,
    })
    const post = vi.spyOn(api, 'post').mockResolvedValue(prepared)
    const put = vi.spyOn(api, 'put').mockResolvedValue(selected)
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')

    const prepare = renderHook(() => usePrepareSession(), { wrapper })
    await prepare.result.current.mutateAsync({ labId: 'lab-1', sessionId: 'session-1' })
    expect(post).toHaveBeenCalledWith('/labs/lab-1/sessions/session-1/prepare', {})
    expect(queryClient.getQueryData(sessionKeys.sessionAttachments('lab-1', 'session-1')))
      .toEqual(prepared)

    queryClient.setQueryData(sessionKeys.sessionAttachments('lab-1', 'session-1'), initial)
    const select = renderHook(() => useSelectSessionAttachmentBranch(), { wrapper })
    await select.result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: 'session-1',
      attachmentId: 'attachment-1',
      branchName: 'feature',
      expectedVersion: 1,
    })
    expect(put).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/session-1/attachments/attachment-1/selection',
      { branch_name: 'feature', expected_version: 1 },
    )
    expect(queryClient.getQueryData(sessionKeys.sessionAttachments('lab-1', 'session-1')))
      .toEqual([selected, initial[1]])
    expect(queryClient.getQueryState(previewKey)?.isInvalidated).toBe(true)
    expect(invalidate).toHaveBeenCalledTimes(3)
  })

  it('reconciles with canonical payload defaults and updates the exact cached attachment', async () => {
    const { queryClient, wrapper } = harness()
    const initial = [attachment('attachment-1'), attachment('attachment-2')]
    queryClient.setQueryData(sessionKeys.sessionAttachments('lab-1', 'session-1'), initial)
    const reconciled = attachment('attachment-1', {
      head_sha: 'head-2',
      published_head_sha: 'published-2',
    })
    const post = vi.spyOn(api, 'post').mockResolvedValue(reconciled)

    const reconcile = renderHook(() => useReconcileSessionAttachment(), { wrapper })
    await reconcile.result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: 'session-1',
      attachmentId: 'attachment-1',
      expectedVersion: 1,
      mode: 'rebase',
    })
    expect(post).toHaveBeenNthCalledWith(
      1,
      '/labs/lab-1/sessions/session-1/attachments/attachment-1/reconcile',
      { expected_selection_version: 1, mode: 'rebase', expected_remote_head_sha: null },
    )
    expect(queryClient.getQueryData(sessionKeys.sessionAttachments('lab-1', 'session-1')))
      .toEqual([reconciled, initial[1]])
  })
})
