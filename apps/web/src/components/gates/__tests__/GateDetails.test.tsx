import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '@/api/client'
import GateDetails from '../GateDetails'
import type { GateInspect } from '@/types'
import { create, fromJson, toJson, type MessageInitShape } from '@bufbuild/protobuf'
import { GateFiringSchema, GateFiringListSchema } from '@/api/generated/proto/athena/run/v1/gate_pb'
import { GateActionKind, GatePredicateSchema } from '@/api/generated/proto/athena/run/v1/profile_pb'
import { GateActionStatus, RunEventDisplaySeverity, RunEventSchema } from '@/api/generated/proto/athena/run/v1/event_pb'
import { RunStatus } from '@/api/generated/proto/athena/run/v1/run_pb'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'

const gate: GateInspect = {
  id: 'gate-1',
  run_id: 'run-1',
  name: 'wake_on-failure',
  description: 'Wake when the run fails.',
  predicate_kind: 'run_status',
  predicate_summary: 'run failed',
  actions: [
    { action: 'pause', action_params: {} },
    {
      action: 'wake',
      action_params: {
        context: 'Inspect the failed run.',
        agent_mode: 'new_once',
        approval_mode: 'ask',
        model_selector: {
          model_key: 'gemini-3.6-flash',
          connection: 'Google AI',
        },
      },
    },
  ],
  budget: null,
  source: 'profile',
  active_from_sequence: '8',
  retired_from_sequence: null,
  created_at: '2026-07-28T00:00:00Z',
  updated_at: '2026-07-28T00:01:00Z',
  created_by: null,
  predicate: fromJson(GatePredicateSchema, { attemptStatus: { node: 'train', status: 'ATTEMPT_STATUS_FAILED' } }),
  predicate_display: {
    label: 'train',
    detail: 'failed',
    children: [],
  },
}

function wrapper({ children }: { children: ReactNode }) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
    },
  })
  return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
}

function event(overrides: MessageInitShape<typeof RunEventSchema> = {}): MessageInitShape<typeof RunEventSchema> {
  return {
    eventId: 42n, runId: gate.run_id, runSequence: 42n, nodeId: 'score',
    eventName: 'velocity_rmse', payload: { case: 'metric', value: { value: 0.15 } },
    display: { category: 'metric', severity: RunEventDisplaySeverity.INFO, summary: 'velocity_rmse: 0.15' },
    createdAt: timestampFromDate(new Date('2026-07-28T00:01:00Z')),
    ...overrides,
  }
}

function firing(overrides: MessageInitShape<typeof GateFiringSchema> = {}) {
  return create(GateFiringSchema, {
    firingId: 'firing-1', gateId: gate.id,
    triggerEvent: event(),
    budgetBefore: { budget: { case: 'remaining', value: 1n } },
    budgetAfter: { budget: { case: 'remaining', value: 0n } },
    firedAt: timestampFromDate(new Date('2026-07-28T00:01:01Z')),
    actions: [{ actionIndex: 0, result: { action: GateActionKind.WAKE, status: GateActionStatus.SUCCEEDED } }],
    ...overrides,
  })
}

function page(firings: ReturnType<typeof firing>[] = [], hasMore = false, nextBeforeSequence?: bigint) {
  return toJson(GateFiringListSchema, create(GateFiringListSchema, { firings, hasMore, nextBeforeSequence }))
}

describe('GateDetails', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('renders canonical actions, wake mode, lifecycle, and firing history', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(page([firing({
      triggerEvent: {
        ...event(), eventId: 9007199254741000n, runSequence: 9007199254740993n,
        payload: { case: 'runStatus', value: { status: RunStatus.FAILED, isTerminal: true, capabilities: {} } },
        display: { category: 'run_status', severity: RunEventDisplaySeverity.ERROR, summary: 'run_status: failed' },
      },
      budgetBefore: { budget: { case: 'unlimited', value: {} } },
      budgetAfter: { budget: { case: 'unlimited', value: {} } },
      actions: [{ actionIndex: 0, result: { action: GateActionKind.WAKE, status: GateActionStatus.SKIPPED, reason: 'launch_session_unavailable' } }],
    })]))

    render(
      <GateDetails
        gate={gate}
        summaryGate={gate}
      />,
      { wrapper },
    )

    expect(screen.getByText('Unlimited')).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: 'wake_on-failure' })).toBeInTheDocument()
    expect(screen.queryByText('Wake when the run fails.')).not.toBeInTheDocument()
    expect(screen.getByText('pause')).toBeInTheDocument()
    expect(screen.getByText('wake')).toBeInTheDocument()
    expect(screen.getByText('Inspect the failed run.')).toBeInTheDocument()
    expect(screen.queryByText('new_once')).not.toBeInTheDocument()
    await userEvent.hover(screen.getByRole('button', { name: 'New Agent' }))
    expect(screen.getByRole('tooltip')).toHaveTextContent('new_once')
    expect(screen.getByRole('tooltip')).toHaveTextContent('Permissionsask')
    expect(screen.getByText('gemini-3.6-flash · Google AI')).toBeInTheDocument()
    expect(screen.getByText('Profile')).toBeInTheDocument()
    expect(within(screen.getByLabelText('Gate metadata')).getByText('Event #8')).toBeInTheDocument()
    expect(screen.queryByText(/revision/i)).not.toBeInTheDocument()
    expect(screen.queryByText(/human only/i)).not.toBeInTheDocument()

    const actionStatus = await screen.findByText('skipped')
    expect(screen.getByText('run_status: failed')).not.toBeVisible()
    await userEvent.click(actionStatus.closest('summary')!)
    expect(screen.getByText(/Event #9007199254740993/)).toBeVisible()
    expect(screen.getByText('run_status: failed')).toBeVisible()
    expect(screen.getByText('{"reason":"launch_session_unavailable"}')).toBeInTheDocument()
    expect(screen.queryByText(/transcript_id/i)).not.toBeInTheDocument()
  })

  it('keeps firing history visible when a background refresh fails', async () => {
    vi.spyOn(api, 'get')
      .mockResolvedValueOnce(page([firing({ actions: [] })]))
      .mockRejectedValueOnce(new Error('temporary refresh failure'))
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })

    render(
      <QueryClientProvider client={queryClient}>
        <GateDetails gate={gate} summaryGate={gate} />
      </QueryClientProvider>,
    )

    expect(await screen.findByText('Event #42')).toBeInTheDocument()
    await queryClient.invalidateQueries()
    await waitFor(() => expect(api.get).toHaveBeenCalledTimes(2))

    expect(screen.getByText('Event #42')).toBeInTheDocument()
    expect(screen.queryByText('Firing history is unavailable.')).not.toBeInTheDocument()
  })

  it('offers a local retry when firing history has no snapshot', async () => {
    const request = vi.spyOn(api, 'get').mockRejectedValue(new Error('temporary failure'))

    render(
      <GateDetails gate={gate} summaryGate={gate} />,
      { wrapper },
    )

    const alert = await screen.findByRole('alert')
    expect(alert).toHaveTextContent('Firing history is unavailable.')
    screen.getByRole('button', { name: 'Retry' }).click()
    await waitFor(() => expect(request).toHaveBeenCalledTimes(2))
  })

  it('keeps the summary visible and retries a failed detail request', async () => {
    const retryInspect = vi.fn()
    const user = userEvent.setup()
    vi.spyOn(api, 'get').mockResolvedValue(page())

    render(
      <GateDetails
        gate={null}
        summaryGate={gate}
        inspectUnavailable
        onRetryInspect={retryInspect}
      />,
      { wrapper },
    )

    expect(screen.getByText('run failed')).toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent('Detailed predicate unavailable.')
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(retryInspect).toHaveBeenCalledOnce()
  })

  it('shows a loading indicator instead of the summary while predicate detail loads', () => {
    vi.spyOn(api, 'get').mockResolvedValue(page())

    render(
      <GateDetails
        gate={null}
        summaryGate={gate}
        inspectLoading
      />,
      { wrapper },
    )

    expect(screen.getByRole('status', { name: 'Loading predicate' })).toBeInTheDocument()
    expect(screen.queryByText('Loading predicate…')).not.toBeInTheDocument()
    expect(screen.queryByText('run failed')).not.toBeInTheDocument()
  })

  it('shows uniform sequence metadata and preserves toggle and retirement controls', async () => {
    vi.spyOn(api, 'get').mockResolvedValue(page())
    const user = userEvent.setup()
    const onToggle = vi.fn()
    const activeGate = { ...gate, active_from_sequence: '1', budget: 1 }
    const view = render(<GateDetails gate={activeGate} summaryGate={activeGate} onToggle={onToggle} />, { wrapper })

    const metadata = screen.getByLabelText('Gate metadata')
    expect(within(metadata).getByText('Active from')).toBeVisible()
    expect(within(metadata).getByText('Event #1')).toBeVisible()
    expect(screen.queryByText(/run start/)).not.toBeInTheDocument()
    const toggle = screen.getByRole('button', { name: 'Turn wake_on-failure off' })
    expect(toggle).toHaveAttribute('aria-pressed', 'true')
    await user.click(toggle)
    expect(onToggle).toHaveBeenCalledOnce()

    const retiredGate = { ...activeGate, budget: 0, retired_from_sequence: '9007199254740993' }
    view.rerender(<GateDetails gate={retiredGate} summaryGate={retiredGate} onToggle={onToggle} />)
    expect(screen.getByText('Retired from')).toBeVisible()
    expect(screen.getByText('Event #9007199254740993')).toBeVisible()
    const retiredToggle = screen.getByRole('button', { name: 'wake_on-failure is retired' })
    expect(retiredToggle).toBeDisabled()
    expect(retiredToggle).toHaveAttribute('aria-pressed', 'false')
    await user.click(retiredToggle)
    expect(onToggle).toHaveBeenCalledOnce()
  })

  it.each([
    ['pending', 'bg-amber-400'],
    ['succeeded', 'bg-success'],
    ['failed', 'bg-error'],
    ['skipped', 'bg-fg-muted'],
  ] as const)('places the %s result color beside its action, with projected details on expansion', async (status, color) => {
    vi.spyOn(api, 'get').mockResolvedValue(page([firing({ actions: [{ actionIndex: 0, result: { action: GateActionKind.WAKE, status: GateActionStatus[status.toUpperCase() as keyof typeof GateActionStatus] } }] })]))
    const user = userEvent.setup()
    render(<GateDetails gate={gate} summaryGate={gate} />, { wrapper })

    const resultLabel = await within(screen.getByRole('region', { name: 'Gate activity' })).findByText(status)
    const summary = resultLabel.closest('summary')!
    expect(summary).toHaveTextContent(`Wake agent ${status}`)
    expect(summary.querySelector('[aria-hidden="true"]')).toHaveClass(color)
    expect(screen.getByText('velocity_rmse: 0.15')).not.toBeVisible()
    await user.click(summary)
    expect(screen.getByText('velocity_rmse: 0.15')).toBeVisible()
    expect(screen.getByText(/Event #42/)).toBeVisible()
    expect(screen.getByText('Budget 1 firing remaining → Off')).toBeVisible()
    expect(screen.queryByText(/was queued|remain held|wake was skipped/)).not.toBeInTheDocument()
  })

  it('keeps multiple actions ordered and their different outcomes separate', async () => {
    const multiGate: GateInspect = {
      ...gate,
      actions: [
        { action: 'hold', action_params: { node: 'checkpoint' } },
        { action: 'wake', action_params: { agent_mode: 'exact', agent_id: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', context: 'Review the models.' } },
      ],
    }
    vi.spyOn(api, 'get').mockResolvedValue(page([firing({ actions: [
      { actionIndex: 0, result: { action: GateActionKind.HOLD, status: GateActionStatus.SUCCEEDED, nodeIds: ['checkpoint'] } },
      { actionIndex: 1, result: { action: GateActionKind.WAKE, status: GateActionStatus.SKIPPED, reason: 'transcript_unavailable' } },
    ] })]))
    render(<GateDetails gate={multiGate} summaryGate={multiGate} />, { wrapper })

    const items = within(screen.getByRole('list', { name: 'Gate actions' })).getAllByRole('listitem')
    expect(items).toHaveLength(2)
    expect(items[0]).toHaveTextContent('checkpointhold')
    expect(items[1]).toHaveTextContent('AgentwakeReview the models.')
    expect(await screen.findByText('1 firing')).toBeVisible()
    const succeeded = screen.getByText('succeeded').closest('summary')!
    const skipped = screen.getByText('skipped').closest('summary')!
    expect(succeeded).toHaveTextContent('Hold nodes succeeded')
    expect(skipped).toHaveTextContent('Wake agent skipped')
    expect(succeeded.querySelector('[aria-hidden="true"]')).toHaveClass('bg-success')
    expect(skipped.querySelector('[aria-hidden="true"]')).toHaveClass('bg-fg-muted')
    expect(screen.getByText('Review the models.')).toBeVisible()
  })

  it('loads older firings using the exact server cursor without replacing current activity', async () => {
    const cursor = '9007199254740993'
    const request = vi.spyOn(api, 'get')
      .mockResolvedValueOnce(page([firing({ actions: [] })], true, BigInt(cursor)))
      .mockResolvedValueOnce(page([firing({ firingId: 'firing-2', triggerEvent: { ...event(), runSequence: 37n }, actions: [] })]))
    const user = userEvent.setup()
    render(<GateDetails gate={gate} summaryGate={gate} />, { wrapper })

    await user.click(await screen.findByRole('button', { name: 'Load more' }))
    expect(await screen.findByText('Event #37')).toBeVisible()
    expect(screen.getByText('Event #42')).toBeVisible()
    expect(request).toHaveBeenLastCalledWith('/v1/runs/run-1/overlay/gates/gate-1/firings', { limit: 25, before_sequence: cursor })
    expect(screen.getByText('2 firings')).toBeVisible()
    expect(screen.queryByRole('button', { name: 'Load more' })).not.toBeInTheDocument()
  })

  it('uses the same compact block reference for predicate and action targets', async () => {
    const user = userEvent.setup()
    const block = {
      repo_url: 'github.com/athena-tech-stack/TL-FWPI.jl',
      block_key: 'athenalabs/blocks/workflow.py:inversion',
    }
    const blockGate: GateInspect = {
      ...gate,
      predicate: fromJson(GatePredicateSchema, { attemptStatus: { block: { repoUrl: block.repo_url, blockKey: block.block_key }, status: 'ATTEMPT_STATUS_FAILED' } }),
      predicate_display: {
        label: `${block.repo_url}:${block.block_key}`,
        detail: 'failed',
        reference: { block },
        children: [],
      },
      actions: [{ action: 'hold', action_params: { block } }],
    }
    vi.spyOn(api, 'get').mockResolvedValue(page())
    render(<GateDetails gate={blockGate} summaryGate={blockGate} />, { wrapper })

    const behavior = within(screen.getByRole('region', { name: 'Gate rules' }))
    const targets = behavior.getAllByRole('button', { name: 'inversion' })
    expect(targets).toHaveLength(2)
    for (const target of targets) {
      await user.hover(target)
      const tooltip = screen.getByRole('tooltip')
      expect(within(tooltip).getByText(block.repo_url)).toBeVisible()
      expect(within(tooltip).getByText(block.block_key)).toBeVisible()
      await user.unhover(target)
    }
    expect(behavior.queryByText(blockGate.predicate_display.label)).not.toBeInTheDocument()
    expect(behavior.getByText('hold')).toBeInTheDocument()
    await waitFor(() => expect(screen.queryByLabelText('Loading firing history')).not.toBeInTheDocument())
  })

  it('renders decision schema, webhook secret ref, visible webhook outcomes, and firing decisions', async () => {
    const user = userEvent.setup()
    const webhookGate: GateInspect = {
      ...gate,
      input_schema_json: '{"type":"object","properties":{"approved":{"type":"boolean"},"limit":{"const":9007199254740992.25}}}',
      actions: [
        {
          action: 'webhook',
          action_params: { url: 'https://hooks.example.test/gate', secret_ref: 'HOOK_SECRET' },
        },
      ],
    }
    vi.spyOn(api, 'get').mockResolvedValue(
      page([
        firing({
          resolvedAt: { seconds: 1_760_000_060n, nanos: 0 },
          decisions: [
            {
              runId: 'run-1',
              nodeIds: ['checkpoint'],
              inputJson: '{"approved":true,"limit":9007199254740992.25}',
              resolvedAt: { seconds: 1_760_000_060n, nanos: 0 },
            },
          ],
          actions: [
            {
              actionIndex: 0,
              result: {
                action: GateActionKind.WEBHOOK,
                status: GateActionStatus.FAILED,
                outcome: 'delivery_failed',
                delivery: 'http_502',
                reason: 'upstream gateway timeout',
              },
            },
          ],
        }),
      ]),
    )
    render(<GateDetails gate={webhookGate} summaryGate={webhookGate} />, { wrapper })

    const rules = within(screen.getByRole('region', { name: 'Gate rules' }))
    expect(rules.getByText('https://hooks.example.test/gate')).toBeVisible()
    expect(rules.getByText('secret: HOOK_SECRET')).toBeVisible()
    expect(rules.getByText('Decision schema')).toBeVisible()
    await user.click(rules.getByText('JSON schema'))
    expect(rules.getByText(/9007199254740992\.25/)).toBeVisible()

    const activity = within(screen.getByRole('region', { name: 'Gate activity' }))
    expect(await activity.findByText('delivery_failed · http_502')).toBeVisible()
    expect(activity.getByText('upstream gateway timeout')).toBeVisible()
    expect(activity.getByText(/^Resolved/)).toBeVisible()
    expect(activity.getByText('Nodes: checkpoint')).toBeVisible()
    await user.click(activity.getByText('Decision input'))
    expect(activity.getByText(/"approved": true/)).toBeVisible()
    expect(activity.getByText(/9007199254740992\.25/)).toBeVisible()
  })
})
