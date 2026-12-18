import { QueryClient } from '@tanstack/react-query'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createRunStatusInvalidator } from '@/api/runCache'

import type { Event, Run, RunAttemptProjection } from '@/types'
import { artifactKeys, inspectorSessionKeys, runKeys } from '@/api/queryKeys'
import {
  applyRunRealtimeCacheEvent,
  type RunRealtimeCacheContext,
  type RunRealtimeEvent,
} from '../runRealtimeReducers'

const mockInvalidateRunListQueries = vi.fn()

vi.mock('@/api/runCache', async importOriginal => ({
  ...await importOriginal<typeof import('@/api/runCache')>(),
  invalidateRunListQueries: (...args: unknown[]) => mockInvalidateRunListQueries(...args),
}))

function buildContext(queryClient: QueryClient): RunRealtimeCacheContext {
  return {
    queryClient,
    stepDebounceTimers: new Map(),
    stepMaxWaitTimers: new Map(),
    scheduleRunStatusInvalidation: createRunStatusInvalidator(queryClient).schedule,
  }
}

function event(overrides: Partial<RunRealtimeEvent>): RunRealtimeEvent {
  return {
    id: '1',
    run_id: 'run-1',
    run_sequence: '1',
    execution_attempt_id: null,
    node_id: null,
    event_type: 'metric',
    event_name: 'metric',
    payload: {
      value: 0,
      step: null,
    },
    created_at: '2026-03-12T10:00:00Z',
    display: {
      category: 'metric',
      summary: 'Metric',
      severity: 'info',
      detail: null,
    },
    ...overrides,
  }
}

function attempt(overrides: Partial<RunAttemptProjection> = {}): RunAttemptProjection {
  return {
    id: 'attempt-1',
    node_id: 'step-1',
    attempt_number: 1,
    status: 'running',
    started_at: null,
    completed_at: null,
    error_message: null,
    created_at: '2026-03-12T10:00:00Z',
    resolution: 'executed',
    source_run_id: null,
    ...overrides,
  }
}

function lifecycle(overrides: Partial<Run['lifecycle']> = {}): Run['lifecycle'] {
  return {
    display_status: 'running',
    display_label: 'Running',
    display_tone: 'active',
    capabilities: {
      can_start: false,
      can_pause: true,
      can_resume: false,
      can_kill: true,
    },
    blocked_reason: null,
    ...overrides,
  }
}

function runWithAttempts(attempts: RunAttemptProjection[]): Run {
  return {
    id: 'run-1',
    status: 'running',
    is_terminal: false,
    attempts: attempts,
    lifecycle: lifecycle(),
  } as Run
}

function clearStepTimers(context: RunRealtimeCacheContext): void {
  context.stepDebounceTimers.forEach((timer) => clearTimeout(timer))
  context.stepMaxWaitTimers.forEach((timer) => clearTimeout(timer))
  context.stepDebounceTimers.clear()
  context.stepMaxWaitTimers.clear()
}

describe('run realtime cache reducers', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    vi.useFakeTimers()
  })
  afterEach(() => vi.useRealTimers())

  it('appends live events without duplicating replayed ids', () => {
    const queryClient = new QueryClient()
    const context = buildContext(queryClient)
    const metricEvent = event({
      id: '7',
      event_type: 'metric',
      event_name: 'train/loss',
      payload: { value: 0.42, step: null },
    })

    applyRunRealtimeCacheEvent(metricEvent, 'run-1', context)
    applyRunRealtimeCacheEvent(metricEvent, 'run-1', context)

    expect(queryClient.getQueryData<Event[]>(runKeys.liveEvents('run-1'))).toEqual([
      metricEvent,
    ])
  })

  it('does not evict uncovered durable events after the old 500-event boundary', () => {
    const queryClient = new QueryClient()
    const context = buildContext(queryClient)
    for (let id = 1; id <= 600; id += 1) {
      applyRunRealtimeCacheEvent(
        event({ id: id.toString(), run_sequence: id.toString() }),
        'run-1',
        context,
      )
    }

    const events = queryClient.getQueryData<Event[]>(runKeys.liveEvents('run-1'))
    expect(events).toHaveLength(600)
    expect(events?.[0]?.id).toBe('1')
    expect(events?.at(-1)?.id).toBe('600')
  })

  it('keeps artifact events visible while invalidating every artifact projection', () => {
    const queryClient = new QueryClient()
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const context = buildContext(queryClient)
    const inputLineageKey = artifactKeys.lineage('input-artifact')
    queryClient.setQueryData(inputLineageKey, {
      artifact_id: 'input-artifact',
      artifact_name: 'input',
      inputs: [],
      outputs: [],
    })
    const artifactEvent = event({
      id: '8',
      event_type: 'artifact_written',
      event_name: 'artifact',
      payload: { artifact_id: 'artifact-1', tags: [] },
    })

    applyRunRealtimeCacheEvent(artifactEvent, 'run-1', context)

    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: artifactKeys.root() })
    expect(queryClient.getQueryState(inputLineageKey)?.isInvalidated).toBe(true)
    expect(queryClient.getQueryData<Event[]>(runKeys.liveEvents('run-1'))).toEqual([
      artifactEvent,
    ])
  })

  it('refetches the detailed projection for typed terminal run status events', () => {
    const queryClient = new QueryClient()
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const context = buildContext(queryClient)
    const inspector = inspectorSessionKeys.session(1, 'binding', 'attachment', 'inspector', ['run-1'])
    const unrelatedInspector = inspectorSessionKeys.session(1, 'binding', 'attachment', 'inspector', ['run-2'])
    queryClient.setQueryData(inspector, { runs: [] })
    queryClient.setQueryData(unrelatedInspector, { runs: [] })

    applyRunRealtimeCacheEvent(
      event({
        id: '9',
        event_type: 'run_status',
        event_name: 'run_status',
        payload: {
          status: 'failed',
          message: null,
          is_terminal: true,
          held_node_ids: [],
          pause_gate: null,
          capabilities: {
            can_start: false,
            can_pause: false,
            can_resume: false,
            can_kill: false,
          },
        },
      }),
      'run-1',
      context,
    )

    expect(queryClient.getQueryData<Event[]>(runKeys.liveEvents('run-1'))).toHaveLength(1)
    vi.advanceTimersByTime(500)
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: runKeys.detail('run-1'), exact: true })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: runKeys.latestProgress('run-1'),
    })
    expect(queryClient.getQueryState(inspector)?.isInvalidated).toBe(true)
    expect(queryClient.getQueryState(unrelatedInspector)?.isInvalidated).toBe(false)
  })

  it('does not refresh terminal progress for a nonterminal run status event', () => {
    const queryClient = new QueryClient()
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const context = buildContext(queryClient)

    applyRunRealtimeCacheEvent(
      event({
        id: '11',
        event_type: 'run_status',
        event_name: 'run_status',
        payload: {
          status: 'running',
          message: null,
          is_terminal: false,
          held_node_ids: [],
          pause_gate: null,
          capabilities: lifecycle().capabilities,
        },
      }),
      'run-1',
      context,
    )

    vi.advanceTimersByTime(500)
    expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: runKeys.detail('run-1'), exact: true })
    expect(invalidateSpy).not.toHaveBeenCalledWith({
      queryKey: runKeys.latestProgress('run-1'),
    })
  })

  it.each(['nodes_held', 'nodes_released'] as const)('invalidates instead of patching a newer snapshot for %s', (eventType) => {
    vi.useFakeTimers()
    try {
      const queryClient = new QueryClient()
      const context = buildContext(queryClient)
      const snapshot = { ...runWithAttempts([]), held_nodes: null }
      queryClient.setQueryData(runKeys.detail('run-1'), snapshot)
      applyRunRealtimeCacheEvent(event({
        event_type: eventType,
        payload: { gate_id: 'gate-1', gate_firing_id: 'firing-1', gate_name: 'review', node_ids: ['step-1'] },
      }), 'run-1', context)
      expect(queryClient.getQueryData(runKeys.detail('run-1'))).toBe(snapshot)
      vi.advanceTimersByTime(300)
      expect(queryClient.getQueryState(runKeys.detail('run-1'))?.isInvalidated).toBe(true)
    } finally {
      vi.useRealTimers()
    }
  })

  it('does not let a delayed step event overwrite a newer complete snapshot', () => {
    const queryClient = new QueryClient()
    const context = buildContext(queryClient)
    const olderAttempt = attempt({
      id: 'attempt-older',
      attempt_number: 1,
      status: 'failed',
      error_message: 'old failure',
    })
    const latestAttempt = attempt({
      id: 'attempt-latest',
      attempt_number: 2,
      status: 'running',
    })
    const run = runWithAttempts([olderAttempt, latestAttempt])
    queryClient.setQueryData(runKeys.detail('run-1'), run)

    applyRunRealtimeCacheEvent(
      event({
        id: '10',
        execution_attempt_id: 'attempt-older',
        event_type: 'attempt_status',
        event_name: 'node/step-1',
        node_id: 'step-1',
        payload: {
          status: 'succeeded',
          message: null,
          resolution: 'executed',
          effective_cache_key: null,
          outputs: [],
        },
      }),
      'run-1',
      context,
    )

    const nextRun = queryClient.getQueryData<Run>(runKeys.detail('run-1'))

    expect(nextRun).toBe(run)
    expect(nextRun!.attempts[0]).toBe(olderAttempt)
    expect(nextRun!.attempts[1]).toBe(latestAttempt)
    expect(queryClient.getQueryData<Event[]>(runKeys.liveEvents('run-1'))).toHaveLength(1)

    clearStepTimers(context)
  })

  it('refreshes run summaries after a step status changes the displayed lifecycle', () => {
    vi.useFakeTimers()
    try {
      const queryClient = new QueryClient()
      const context = buildContext(queryClient)

      applyRunRealtimeCacheEvent(
        event({
          id: '12',
          execution_attempt_id: 'attempt-1',
          event_type: 'attempt_status',
          event_name: 'node/step-1',
          node_id: 'step-1',
          payload: {
            status: 'running',
            message: null,
            resolution: null,
            effective_cache_key: null,
            outputs: [],
          },
        }),
        'run-1',
        context,
      )

      expect(mockInvalidateRunListQueries).not.toHaveBeenCalled()

      vi.advanceTimersByTime(300)

      expect(mockInvalidateRunListQueries).toHaveBeenCalledOnce()
      expect(mockInvalidateRunListQueries).toHaveBeenCalledWith(queryClient)
      clearStepTimers(context)
    } finally {
      vi.useRealTimers()
    }
  })

  it('does not infer an execution attempt from a node or attempt ordering', () => {
    const queryClient = new QueryClient()
    const context = buildContext(queryClient)
    const olderAttempt = attempt({ id: 'attempt-older', attempt_number: 1 })
    const latestAttempt = attempt({ id: 'attempt-latest', attempt_number: 2 })
    const run = runWithAttempts([olderAttempt, latestAttempt])
    queryClient.setQueryData(runKeys.detail('run-1'), run)

    applyRunRealtimeCacheEvent(
      event({
        id: '11',
        execution_attempt_id: null,
        event_type: 'attempt_status',
        event_name: 'node/step-1',
        node_id: 'step-1',
        payload: {
          status: 'failed',
          message: 'late failure',
          resolution: null,
          effective_cache_key: null,
          outputs: [],
        },
      }),
      'run-1',
      context,
    )

    expect(queryClient.getQueryData<Run>(runKeys.detail('run-1'))).toBe(run)
    clearStepTimers(context)
  })
})
