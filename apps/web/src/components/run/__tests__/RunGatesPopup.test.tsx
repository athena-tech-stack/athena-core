import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactElement, ReactNode } from 'react'
import { render as rtlRender, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import RunGatesPopup from '../RunGatesPopup'
import type { Gate } from '@/types'
import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'

function render(ui: ReactElement) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return rtlRender(ui, { wrapper: ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider> })
}

const { mutate, gateMutationIntent, pendingGateBudgetIds } = vi.hoisted(() => ({
  mutate: vi.fn(),
  gateMutationIntent: vi.fn(),
  pendingGateBudgetIds: { current: [] as string[] },
}))

vi.mock('@/api/hooks', () => ({
  gateMutationIntent,
  useGateInspect: () => ({
    data: undefined,
    isError: false,
    refetch: vi.fn(),
  }),
  useSetGateBudget: () => ({ mutate, isPending: pendingGateBudgetIds.current.length > 0 }),
  usePendingGateBudgetIds: () => pendingGateBudgetIds.current,
  useGateFirings: () => ({
    data: { pages: [] },
    isLoading: false,
    isError: false,
    hasNextPage: false,
    isFetchingNextPage: false,
    fetchNextPage: vi.fn(),
  }),
}))

vi.mock('@/context/AgentAttachmentContext', () => ({
  useAgentAttachmentsOptional: () => null,
}))

vi.mock('@/hooks/useShiftKey', () => ({
  useShiftKey: () => false,
}))

function gate(name: string, budget: number | null): Gate {
  return {
    id: `gate-${name}`,
    run_id: 'run-1',
    name,
    description: null,
    predicate_kind: 'run_status',
    predicate_summary: 'run failed',
    actions: [
      { action: 'pause', action_params: {} },
      {
        action: 'wake',
        action_params: {
          context: 'Inspect the failed run.',
          agent_mode: 'exact',
          agent_id: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',
        },
      },
    ],
    budget,
    source: 'profile',
    active_from_sequence: '1',
    retired_from_sequence: null,
    created_at: '2026-07-28T00:00:00Z',
    updated_at: '2026-07-28T00:00:00Z',
  }
}

function lazyWakeGate(): Gate {
  return {
    ...gate('lazy', 1),
    actions: [{
      action: 'wake',
      action_params: {
        context: 'Inspect the failed run.',
        agent_mode: 'new_once',
        model_selector: {
          model_key: 'gemini-3.6-flash',
          connection: null,
        },
      },
    }],
  }
}

describe('RunGatesPopup', () => {
  it('does not substitute the first Gate when an explicitly linked Gate is missing', () => {
    render(<RunGatesPopup gates={[gate('different', 1)]} openRequest={{ version: 1, runId: 'run-1', artifactId: null, gateId: 'missing' }} runId="run-1" rightOffset={0} />)
    expect(screen.getByText('Gate unavailable')).toBeInTheDocument()
    expect(screen.queryByRole('main', { name: 'Selected gate' })).toBeNull()
  })

  it('consumes each exact open once, including repeated links to the same gate', async () => {
    const user = userEvent.setup()
    const openRequest: RunOpenRequest = { version: 1, runId: 'run-1', artifactId: null, gateId: 'gate-first' }
    const view = (request: RunOpenRequest) => <RunGatesPopup
      gates={[gate('first', 1), gate('second', 1)]}
      runId="run-1" rightOffset={0} openRequest={request}
    />
    const { rerender } = render(view(openRequest))
    const details = () => within(screen.getByRole('main', { name: 'Selected gate' }))
    expect(details().getByRole('heading', { name: 'first' })).toBeInTheDocument()

    await user.click(within(screen.getByRole('complementary', { name: 'Run gates' })).getByText('second'))
    rerender(view({ ...openRequest }))
    expect(details().getByRole('heading', { name: 'second' })).toBeInTheDocument()

    rerender(view({ ...openRequest, version: 2 }))
    expect(details().getByRole('heading', { name: 'first' })).toBeInTheDocument()
  })

  it('ignores exact gate requests belonging to another run', () => {
    const openRequest: RunOpenRequest = { version: 1, runId: 'other-run', artifactId: null, gateId: 'other-gate' }
    const { rerender } = render(<RunGatesPopup gates={[gate('first', 1)]} runId="run-1" rightOffset={0} openRequest={openRequest} />)
    expect(within(screen.getByRole('main', { name: 'Selected gate' })).getByRole('heading', { name: 'first' })).toBeInTheDocument()
    rerender(<RunGatesPopup gates={[gate('first', 1)]} runId="run-1" rightOffset={0} openRequest={{ ...openRequest, version: 2 }} />)
    expect(screen.queryByText('Gate unavailable')).not.toBeInTheDocument()
  })
  beforeEach(() => {
    mutate.mockReset()
    gateMutationIntent.mockReset()
      .mockReturnValueOnce({ idempotencyKey: 'budget-intent-1' })
      .mockReturnValueOnce({ idempotencyKey: 'budget-intent-2' })
    pendingGateBudgetIds.current = []
  })

  it('uses the shared compact empty state', () => {
    render(
      <RunGatesPopup
        gates={[]}
        runId="run-1"
        rightOffset={0}
      />,
    )

    expect(screen.getByRole('heading', { name: 'No gates configured', level: 3 })).toBeInTheDocument()
    expect(
      screen.getByText('Add gates through the agent to pause runs at control points.'),
    ).toBeInTheDocument()
  })

  it('does not present a pending overlay as an empty gate list', () => {
    render(
      <RunGatesPopup
        gates={[]}
        runId="run-1"
        rightOffset={0}
        isLoading
      />,
    )

    expect(screen.getByRole('status', { name: 'Loading gates' })).toBeInTheDocument()
    expect(screen.queryByText('Loading gates…')).not.toBeInTheDocument()
    expect(screen.queryByText('No gates configured')).not.toBeInTheDocument()
  })

  it('presents an unavailable overlay with a local retry', async () => {
    const retry = vi.fn()
    const user = userEvent.setup()
    render(
      <RunGatesPopup
        gates={[]}
        runId="run-1"
        rightOffset={0}
        isUnavailable
        onRetry={retry}
      />,
    )

    expect(screen.getByRole('heading', { name: 'Gates unavailable' })).toBeInTheDocument()
    expect(screen.queryByText('No gates configured')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(retry).toHaveBeenCalledOnce()
  })

  it('keeps compact rows minimal while showing the selected gate details', async () => {
    const user = userEvent.setup()
    render(
      <RunGatesPopup
        gates={[gate('finite', 3), gate('unlimited', null)]}
        runId="run-1"
        rightOffset={0}
      />,
    )

    const gateList = screen.getByRole('complementary', { name: 'Run gates' })
    expect(screen.getByText('3 firings remaining')).toBeInTheDocument()
    expect(screen.queryByText('exact')).not.toBeInTheDocument()
    expect(screen.getAllByText('profile')).toHaveLength(2)
    expect(screen.getByText('Profile')).toBeInTheDocument()
    expect(screen.queryByText('Profile gate')).not.toBeInTheDocument()
    const behavior = screen.getByRole('region', { name: 'Gate rules' })
    expect(within(behavior).getByText('When')).toBeInTheDocument()
    expect(within(behavior).getByText('Then')).toBeInTheDocument()
    expect(screen.queryByText('Review the gate predicate, remaining budget, and configured actions.')).not.toBeInTheDocument()
    expect(within(gateList).queryByText('exact')).not.toBeInTheDocument()
    expect(within(gateList).queryByText('run failed')).not.toBeInTheDocument()

    await user.click(within(gateList).getByText('unlimited'))
    expect(screen.getByText('Unlimited')).toBeInTheDocument()
  })

  it('shows the authored model selection for a lazy wake on hover', async () => {
    render(
      <RunGatesPopup
        gates={[lazyWakeGate()]}
        runId="run-1"
        rightOffset={0}
      />,
    )

    expect(screen.queryByText('gemini-3.6-flash · Platform connection')).not.toBeInTheDocument()
    await userEvent.hover(screen.getByRole('button', { name: 'New Agent' }))
    expect(screen.getByRole('tooltip')).toHaveTextContent('gemini-3.6-flash · Platform connection')
  })

  it('uses a master-detail surface without opening a dialog', async () => {
    const user = userEvent.setup()
    render(
      <RunGatesPopup
        gates={[gate('first', 3), gate('second', 2)]}
        runId="run-1"
        rightOffset={0}
      />,
    )

    expect(screen.getByRole('complementary', { name: 'Run gates' })).toBeInTheDocument()
    expect(screen.getByRole('main', { name: 'Selected gate' })).toHaveTextContent('first')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()

    await user.click(screen.getByText('second'))
    expect(screen.getByRole('main', { name: 'Selected gate' })).toHaveTextContent('second')
  })

  it('turns gates off and on by updating budget', async () => {
    const user = userEvent.setup()
    render(
      <RunGatesPopup
        gates={[gate('enabled', 5), gate('disabled', 0)]}
        runId="run-1"
        rightOffset={0}
      />,
    )

    await user.click(within(screen.getByRole('main', { name: 'Selected gate' })).getByRole(
      'button',
      { name: 'Turn enabled off' },
    ))
    await user.click(within(screen.getByRole('complementary', { name: 'Run gates' })).getByRole(
      'button',
      { name: 'Turn disabled on' },
    ))

    expect(mutate).toHaveBeenNthCalledWith(1, {
      runId: 'run-1',
      gateId: 'gate-enabled',
      budget: 0,
      intent: { idempotencyKey: 'budget-intent-1' },
    })
    expect(mutate).toHaveBeenNthCalledWith(2, {
      runId: 'run-1',
      gateId: 'gate-disabled',
      budget: 1,
      intent: { idempotencyKey: 'budget-intent-2' },
    })
  })

  it('disables only pending gates in both the list and selected details', async () => {
    const user = userEvent.setup()
    const gates = [gate('first', 1), gate('second', 1), gate('third', 0)]
    const view = <RunGatesPopup gates={gates} runId="run-1" rightOffset={0} />
    const { rerender } = render(view)
    const list = within(screen.getByRole('complementary', { name: 'Run gates' }))
    const details = within(screen.getByRole('main', { name: 'Selected gate' }))

    await user.click(list.getByRole('button', { name: 'Turn first off' }))
    pendingGateBudgetIds.current = ['gate-first']
    rerender(<RunGatesPopup gates={gates} runId="run-1" rightOffset={0} />)

    expect(list.getByRole('button', { name: 'Turn first off' })).toBeDisabled()
    expect(details.getByRole('button', { name: 'Turn first off' })).toBeDisabled()
    for (const name of ['Turn second off', 'Turn third on']) {
      expect(list.getByRole('button', { name })).toBeEnabled()
      expect(list.getByRole('button', { name })).not.toHaveClass('opacity-50')
    }
    await user.click(details.getByRole('button', { name: 'Turn first off' }))
    expect(mutate).toHaveBeenCalledTimes(1)

    await user.click(list.getByText('second'))
    expect(details.getByRole('button', { name: 'Turn second off' })).toBeEnabled()
    await user.click(details.getByRole('button', { name: 'Turn second off' }))
    expect(mutate).toHaveBeenCalledTimes(2)
    pendingGateBudgetIds.current = ['gate-first', 'gate-second']
    rerender(<RunGatesPopup gates={gates} runId="run-1" rightOffset={0} />)

    expect(details.getByRole('button', { name: 'Turn second off' })).toBeDisabled()
    expect(list.getByRole('button', { name: 'Turn first off' })).toBeDisabled()
    expect(list.getByRole('button', { name: 'Turn third on' })).toBeEnabled()

    pendingGateBudgetIds.current = ['gate-first']
    rerender(<RunGatesPopup gates={gates} runId="run-1" rightOffset={0} />)
    expect(details.getByRole('button', { name: 'Turn second off' })).toBeEnabled()
    expect(list.getByRole('button', { name: 'Turn second off' })).toBeEnabled()
    expect(list.getByRole('button', { name: 'Turn first off' })).toBeDisabled()
  })

  it('keeps all toggles disabled in read-only mode', () => {
    render(
      <RunGatesPopup
        gates={[gate('first', 1), gate('second', 0)]}
        runId="run-1"
        rightOffset={0}
        readOnly
      />,
    )

    for (const toggle of screen.getAllByRole('button', { name: /^Turn / })) {
      expect(toggle).toBeDisabled()
    }
  })

  it('does not offer a reversible toggle for a retired gate', () => {
    const retired = {
      ...gate('retired', 0),
      retired_from_sequence: '12',
    }
    render(
      <RunGatesPopup
        gates={[retired]}
        runId="run-1"
        rightOffset={0}
      />,
    )

    expect(screen.getAllByRole('button', { name: 'retired is retired' })).toHaveLength(2)
    for (const toggle of screen.getAllByRole('button', { name: 'retired is retired' })) {
      expect(toggle).toBeDisabled()
    }
    expect(mutate).not.toHaveBeenCalled()
  })
})
