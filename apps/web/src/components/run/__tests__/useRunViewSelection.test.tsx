import { useLayoutEffect, type ReactNode } from 'react'
import { act, renderHook } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { describe, expect, it, vi } from 'vitest'
import { useRunViewSelection, type RunInteractionOptions } from '../useRunViewSelection'
import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'

const orderedRunIds = ['run-5', 'run-4', 'run-3', 'run-2', 'run-1']

function interaction(overrides: Partial<RunInteractionOptions> = {}): RunInteractionOptions {
  return { shiftKey: false, metaKey: false, ctrlKey: false, orderedRunIds, ...overrides }
}

function setup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const onRunSelected = vi.fn()
  const hook = renderHook(() => useRunViewSelection({
    initialRunId: 'run-1',
    labId: 'lab-1',
    sessionId: null,
    sidebarScope: 'all',
    onRunSelected,
  }), {
    wrapper: ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    ),
  })
  return { ...hook, onRunSelected }
}

describe('run comparison selection', () => {
  it('opens an Inspector link with its exact ordered Runs and replaces an existing exclusive panel', () => {
    const client = new QueryClient()
    const { result, rerender } = renderHook(({ openRequest }: { openRequest: RunOpenRequest }) => useRunViewSelection({
      openRequest, initialRunId: openRequest.runId, labId: 'lab-1', sessionId: 'owner-session', sidebarScope: 'all',
    }), {
      initialProps: { openRequest: { version: 1, runId: 'run-1', gateId: 'gate-1' } as RunOpenRequest },
      wrapper: ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    })
    expect(result.current.activeExclusive?.type).toBe('gates')
    rerender({ openRequest: {
      version: 2, runId: 'run-3',
      inspector: { id: 'inspector-1', attachmentId: 'attachment-1', runIds: ['run-3', 'run-2'] },
    } })
    expect(result.current.selectedRunId).toBe('run-3')
    expect(result.current.selectedRunIds).toEqual(['run-3', 'run-2'])
    expect([...result.current.eyeRunIds]).toEqual(['run-3', 'run-2'])
    expect(result.current.activeExclusive).toBeNull()
  })

  it('lets an incoming exact run replace retained comparison and overlay selection', () => {
    const client = new QueryClient()
    const { result, rerender } = renderHook(({ runId, version }) => useRunViewSelection({
      openRequest: { runId, version, artifactId: null },
      initialRunId: runId, labId: 'lab-1', sessionId: null, sidebarScope: 'all',
    }), {
      initialProps: { runId: 'run-1', version: 1 },
      wrapper: ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    })
    act(() => result.current.handleToggleEye('run-2', interaction()))
    rerender({ runId: 'run-3', version: 2 })
    expect(result.current.selectedRunIds).toEqual(['run-3'])
    expect(result.current.eyeRunIds.size).toBe(0)
    act(() => result.current.handleToggleExclusive('artifacts', 'run-3'))
    rerender({ runId: 'run-4', version: 3 })
    expect(result.current.selectedRunId).toBe('run-4')
    expect(result.current.activeExclusive).toBeNull()
  })

  it('does not let a newly available sidebar list overwrite an incoming exact link', () => {
    const client = new QueryClient()
    const onRunSelected = vi.fn()
    const openRequest = { version: 1, runId: 'exact-run', artifactId: null }
    const { result } = renderHook(() => {
      const selection = useRunViewSelection({
        initialRunId: null, labId: 'lab-1', sessionId: null, sidebarScope: 'all', onRunSelected,
        openRequest,
      })
      const { handleAvailableRunIdsChange } = selection
      useLayoutEffect(() => {
        handleAvailableRunIdsChange(['newest-run'])
      }, [handleAvailableRunIdsChange])
      return selection
    }, { wrapper: ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> })
    expect(result.current.selectedRunId).toBe('exact-run')
    expect(onRunSelected).not.toHaveBeenCalled()
  })

  it('focuses a same-run exact link but retains overlays when the request is unchanged', () => {
    const client = new QueryClient()
    const { result, rerender } = renderHook(({ version, artifactId }) => useRunViewSelection({
      initialRunId: 'run-1', labId: 'lab-1', sessionId: null, sidebarScope: 'all',
      openRequest: { version, runId: 'run-1', artifactId },
    }), {
      initialProps: { version: 1, artifactId: null as string | null },
      wrapper: ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    })
    act(() => result.current.handleToggleEye('run-2', interaction()))
    rerender({ version: 1, artifactId: null })
    expect(result.current.eyeRunIds).toEqual(new Set(['run-2']))
    rerender({ version: 2, artifactId: null })
    expect(result.current.eyeRunIds.size).toBe(0)
    act(() => result.current.handleToggleEye('run-2', interaction()))
    rerender({ version: 3, artifactId: 'artifact-1' })
    expect(result.current.activeExclusive).toEqual({
      type: 'artifacts', runId: 'run-1',
      openRequest: { version: 3, runId: 'run-1', artifactId: 'artifact-1' },
    })
    expect(result.current.eyeRunIds.size).toBe(0)
    act(() => result.current.handleSelectRun('run-2'))
    act(() => result.current.handleSelectRun('run-1'))
    expect(result.current.activeExclusive).toEqual({ type: 'artifacts', runId: 'run-1' })
    rerender({ version: 3, artifactId: 'artifact-1' })
    expect(result.current.activeExclusive?.openRequest).toBeUndefined()
  })

  it('reconciles a pending deletion against the latest selection and ignores it after unmount', () => {
    const { result, onRunSelected, unmount } = setup()
    const completeDeletion = result.current.applyRunRemoval
    act(() => result.current.handleSelectRun('run-2'))
    onRunSelected.mockClear()
    act(() => completeDeletion(new Set(['run-1'])))
    expect(result.current.selectedRunId).toBe('run-2')
    expect(onRunSelected).not.toHaveBeenCalled()
    unmount()
    act(() => completeDeletion(new Set(['run-2'])))
    expect(onRunSelected).not.toHaveBeenCalled()
  })

  it.each(['metaKey', 'ctrlKey'] as const)('%s toggles row selection when closed and comparison when open', (modifier) => {
    const { result, onRunSelected } = setup()
    const toggle = interaction({ [modifier]: true })
    act(() => result.current.handleInteractRun('run-2', toggle))
    expect(result.current.selectedRunIdSet).toEqual(new Set(['run-1', 'run-2']))
    expect(result.current.eyeRunIds.size).toBe(0)

    act(() => result.current.handleToggleEye('run-1', interaction()))
    onRunSelected.mockClear()
    act(() => result.current.handleInteractRun('run-4', toggle))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-1', 'run-4']))
    expect(result.current.selectedRunId).toBe('run-2')
    expect(result.current.selectedRunIdSet).toEqual(new Set(['run-1', 'run-2']))
    expect(onRunSelected).not.toHaveBeenCalled()
    act(() => result.current.handleInteractRun('run-4', toggle))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-1']))

    act(() => result.current.handleToggleEye('run-3', toggle))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-1', 'run-3']))
    act(() => result.current.handleToggleEye('run-3', toggle))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-1']))
  })

  it.each([
    ['eye', 'run-2', 'run-4', 'metaKey'],
    ['eye', 'run-4', 'run-2', 'ctrlKey'],
    ['row', 'run-2', 'run-4', 'ctrlKey'],
    ['row', 'run-4', 'run-2', 'metaKey'],
  ] as const)('%s range from %s to %s preserves existing comparison and deletion selection', (target, anchor, end, modifier) => {
    const { result, onRunSelected } = setup()
    act(() => result.current.handleToggleEye('run-1', interaction()))
    act(() => result.current.handleToggleEye(anchor, interaction({ [modifier]: true })))
    act(() => {
      const handler = target === 'eye' ? result.current.handleToggleEye : result.current.handleInteractRun
      handler(end, interaction({ [modifier]: true, shiftKey: true }))
    })
    expect(result.current.eyeRunIds).toEqual(new Set(['run-1', 'run-2', 'run-3', 'run-4']))
    expect(result.current.selectedRunIds).toEqual(['run-1'])
    expect(onRunSelected).not.toHaveBeenCalled()
  })

  it('uses displayed order for ranges and selects only the target when the anchor is filtered out', () => {
    const { result } = setup()
    act(() => result.current.handleToggleEye('run-4', interaction()))
    act(() => result.current.handleToggleEye('run-1', interaction({
      metaKey: true, shiftKey: true, orderedRunIds: ['run-4', 'run-2', 'run-1'],
    })))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-4', 'run-2', 'run-1']))
    act(() => result.current.handleToggleEye('run-5', interaction({
      metaKey: true, shiftKey: true, orderedRunIds: ['run-5', 'run-3'],
    })))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-4', 'run-2', 'run-1', 'run-5']))
  })

  it('preserves deletion range selection when inspectors are closed', () => {
    const { result } = setup()
    act(() => result.current.handleInteractRun('run-4', interaction({ metaKey: true, shiftKey: true })))
    expect(result.current.selectedRunIds).toEqual(['run-4', 'run-3', 'run-2', 'run-1'])
    expect(result.current.eyeRunIds.size).toBe(0)
  })

  it('plain eye clicks select one or close it; Shift alone no longer toggles comparison', () => {
    const { result } = setup()
    act(() => result.current.handleToggleEye('run-1', interaction()))
    act(() => result.current.handleToggleEye('run-3', interaction({ shiftKey: true })))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-3']))
    act(() => result.current.handleToggleEye('run-3', interaction()))
    expect(result.current.eyeRunIds.size).toBe(0)
  })

  it('ordinary run navigation resets the comparison anchor to the displayed run', () => {
    const { result } = setup()
    act(() => result.current.handleToggleEye('run-1', interaction()))
    act(() => result.current.handleSelectRun('run-3'))
    act(() => result.current.handleInteractRun('run-5', interaction({ metaKey: true, shiftKey: true })))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-3', 'run-4', 'run-5']))
    expect(result.current.selectedRunIds).toEqual(['run-3'])
  })

  it('does not retain a deleted comparison anchor', () => {
    const { result } = setup()
    act(() => result.current.handleToggleEye('run-3', interaction()))
    act(() => result.current.applyRunRemoval(new Set(['run-3'])))
    act(() => result.current.handleToggleEye('run-5', interaction({ metaKey: true, shiftKey: true })))
    expect(result.current.eyeRunIds).toEqual(new Set(['run-5']))
  })
})
