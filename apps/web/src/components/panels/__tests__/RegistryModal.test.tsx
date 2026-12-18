import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import RegistryModal from '../RegistryModal'

const LONG_DESCRIPTION = 'This block estimates a posterior distribution from observed samples while also emitting summary statistics, diagnostics, and uncertainty metadata for downstream analysis views.'

const mockUseDiscoveryOptional = vi.fn()

vi.mock('@/context/DiscoveryContext', () => ({
  useDiscoveryOptional: () => mockUseDiscoveryOptional(),
}))

vi.mock('@/components/ui/useModalPresence', () => ({
  useModalPresence: () => ({ isMounted: true, isClosing: false }),
  useBodyScrollLock: () => undefined,
}))

function buildDiscovery(description = LONG_DESCRIPTION) {
  return {
    isLoading: false,
    sources: [
      {
        source_id: 'attachment:11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        workspace_id: '11111111-1111-1111-1111-111111111111',
        workspace_name: 'Repo A',
        repo_url: 'github.com/athena/33333333-3333-3333-3333-333333333333',
        attachment_id: '11111111-1111-1111-1111-111111111111',
        branch_name: 'main',
        commit_sha: 'test-commit-sha',
        is_dirty: false,
        availability: 'effective_published',
        availability_label: 'verified snapshot',
        availability_tone: 'waiting',
        is_active: true,
        can_edit_config: false,
        sdk_versions: {},
      },
    ],
    workflows: [
      {
        name: 'SamplePosteriorFlow',
        file_path: 'athena/labs/workflows/sample_posterior_flow.py',
        workflow_key: 'sample-posterior-flow',
        description: 'Coordinate posterior sampling, diagnostics, and reporting.',
        language: 'python',
        source_id: 'attachment:11111111-1111-1111-1111-111111111111',
        spec: {
          interface: {
            inputs: [],
            outputs: [],
          },
        },
        graph: {
          interface_inputs: [
            { name: 'samples', type: 'array', required: true },
            { name: 'prior', type: 'dict', required: false },
          ],
          interface_outputs: ['report'],
          nodes: [
            { id: 'sample' },
            { id: 'diagnose' },
            { id: 'report' },
          ],
          edges: [],
        },
      },
    ],
    blocks: [
      { block_key: "athena/labs/blocks/sample_posterior.py:sample-posterior",
        name: 'SamplePosterior',
        file_path: 'athena/labs/blocks/sample_posterior.py',
        entrypoint: 'sample-posterior',
        inputs: [{ name: 'samples', type: 'array', required: true }],
        outputs: ['stats'],
        config: null,
        description,
        language: 'python',
        workspace_name: 'Repo A',
        repo_url: 'github.com/athena/33333333-3333-3333-3333-333333333333',
        source_id: 'attachment:11111111-1111-1111-1111-111111111111',
      },
    ],
    inspectors: [
      {
        name: 'metrics',
        description: 'Compare metrics across runs.',
        version: '1.2.3',
        sources: ['inspectors/metrics'],
        hasPackage: true,
        workspace_name: 'Repo A',
        repo_url: 'github.com/athena/33333333-3333-3333-3333-333333333333',
        source_id: 'attachment:11111111-1111-1111-1111-111111111111',
      },
    ],
  }
}

function mockOverflow(marker: string) {
  vi.spyOn(Element.prototype, 'clientHeight', 'get').mockImplementation(function clientHeight(this: Element) {
    return String(this.className).includes('line-clamp-2') && this.textContent?.includes(marker) ? 32 : 20
  })
  vi.spyOn(Element.prototype, 'scrollHeight', 'get').mockImplementation(function scrollHeight(this: Element) {
    return String(this.className).includes('line-clamp-2') && this.textContent?.includes(marker) ? 72 : 20
  })
}

describe('RegistryModal', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockUseDiscoveryOptional.mockReturnValue(buildDiscovery())
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('collapses long descriptions and allows expanding them', async () => {
    mockOverflow(LONG_DESCRIPTION)
    const user = userEvent.setup()

    render(<RegistryModal onClose={vi.fn()} />)

    const description = screen.getByText(LONG_DESCRIPTION)
    expect(description).toHaveClass('line-clamp-2')

    const showMore = await screen.findByRole('button', { name: 'Show more' })
    expect(showMore).toHaveAttribute('aria-expanded', 'false')

    await user.click(showMore)

    expect(screen.getByRole('button', { name: 'Show less' })).toHaveAttribute('aria-expanded', 'true')
    expect(description).not.toHaveClass('line-clamp-2')

    await user.click(screen.getByRole('button', { name: 'Show less' }))

    expect(screen.getByRole('button', { name: 'Show more' })).toHaveAttribute('aria-expanded', 'false')
    expect(description).toHaveClass('line-clamp-2')
  })

  it('omits expand controls when a description does not overflow', () => {
    mockUseDiscoveryOptional.mockReturnValue(buildDiscovery('Short description.'))
    mockOverflow(LONG_DESCRIPTION)

    render(<RegistryModal onClose={vi.fn()} />)

    expect(screen.getByText('Short description.')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Show more' })).not.toBeInTheDocument()
  })

  it('pins the dialog height while keeping the results region scrollable across tabs', async () => {
    const user = userEvent.setup()

    render(<RegistryModal onClose={vi.fn()} />)

    const dialog = screen.getByRole('dialog', { name: 'Lab Registry' })
    expect(dialog).toHaveClass('h-[56vh]')
    expect(dialog).toHaveClass('max-w-3xl')

    const results = screen.getByTestId('registry-results')
    expect(results).toHaveClass('overflow-auto')

    await user.click(screen.getByRole('button', { name: /Inspectors/ }))

    expect(screen.getByRole('dialog', { name: 'Lab Registry' })).toHaveClass('h-[56vh]')
    expect(screen.getByTestId('registry-results')).toHaveClass('overflow-auto')
    expect(screen.getByPlaceholderText('Search inspectors...')).toBeInTheDocument()
    expect(
      screen.getByText('Inspectors are discovered from manifest.json files in the configured inspectors path'),
    ).toBeInTheDocument()
  })

  it('vertically centers empty registry states inside the results pane', () => {
    mockUseDiscoveryOptional.mockReturnValue({
      ...buildDiscovery(),
      inspectors: [],
    })

    render(<RegistryModal onClose={vi.fn()} initialTab="inspectors" />)

    expect(screen.getByText('No inspectors found in active repos for this context')).toBeInTheDocument()
    expect(screen.getByTestId('registry-results').firstElementChild).toHaveClass('grid')
    expect(screen.getByTestId('registry-results').firstElementChild).toHaveClass('min-h-full')
    expect(screen.getByTestId('registry-results').firstElementChild).toHaveClass('place-items-center')
  })

  it('renders only the active registry category in the results pane', async () => {
    const user = userEvent.setup()

    render(<RegistryModal onClose={vi.fn()} />)

    expect(screen.getByText('SamplePosterior')).toBeInTheDocument()
    expect(screen.getByText((_, element) => element?.textContent === 'Inputs: samples')).toBeInTheDocument()
    expect(screen.getByText((_, element) => element?.textContent === 'Outputs: stats')).toBeInTheDocument()
    expect(screen.queryByText('metrics')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /Inspectors/ }))

    expect(screen.getByText('metrics')).toBeInTheDocument()
    expect(screen.queryByText('SamplePosterior')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: /Blocks/ }))

    expect(screen.getByText('SamplePosterior')).toBeInTheDocument()
    expect(screen.queryByText('metrics')).not.toBeInTheDocument()
  })

  it('shows canonical discovery build failures in the inspector registry', () => {
    const discovery = buildDiscovery()
    discovery.inspectors[0] = {
      ...discovery.inspectors[0],
      buildStatus: 'failed',
      buildError: 'missing APP placeholder',
    }
    mockUseDiscoveryOptional.mockReturnValue(discovery)

    render(<RegistryModal onClose={vi.fn()} initialTab="inspectors" />)

    expect(screen.getByText('Build failed')).toBeInTheDocument()
    expect(screen.getByText('missing APP placeholder')).toBeInTheDocument()
  })

  it('renders workflows in a dedicated registry tab with workflow metadata', () => {
    render(<RegistryModal onClose={vi.fn()} initialTab="workflows" />)

    expect(screen.getByText('SamplePosteriorFlow')).toBeInTheDocument()
    expect(screen.getByText('athena/labs/workflows/sample_posterior_flow.py')).toBeInTheDocument()
    expect(screen.getByText((_, element) => element?.textContent === 'Inputs: samples, prior')).toBeInTheDocument()
    expect(screen.getByText((_, element) => element?.textContent === 'Outputs: report')).toBeInTheDocument()
    expect(screen.getByText((_, element) => element?.textContent === 'Nodes: 3')).toBeInTheDocument()
    expect(screen.getByPlaceholderText('Search workflows...')).toBeInTheDocument()
    expect(
      screen.getByText('Workflows are discovered from @workflow decorators in Python files'),
    ).toBeInTheDocument()
  })

  it('filters workflows independently of other registry categories', async () => {
    const user = userEvent.setup()

    render(<RegistryModal onClose={vi.fn()} initialTab="workflows" />)

    await user.type(screen.getByPlaceholderText('Search workflows...'), 'diagnostics')
    expect(screen.getByText('SamplePosteriorFlow')).toBeInTheDocument()

    await user.clear(screen.getByPlaceholderText('Search workflows...'))
    await user.type(screen.getByPlaceholderText('Search workflows...'), 'missing-flow')
    expect(screen.getByText('No workflows found matching "missing-flow"')).toBeInTheDocument()
  })

  it('uses compact run-search chrome with the active registry color and clear affordance', async () => {
    const user = userEvent.setup()
    render(<RegistryModal onClose={vi.fn()} initialTab="workflows" />)

    const search = screen.getByPlaceholderText('Search workflows...')
    expect(search).toHaveClass('py-1.5')
    expect(search).toHaveClass('pl-8')
    expect(search).toHaveClass('text-xs')
    expect(search).toHaveClass('focus:ring-athena-500')

    await user.click(screen.getByRole('button', { name: /Blocks/ }))
    expect(screen.getByPlaceholderText('Search blocks...')).toHaveClass('focus:ring-emerald-400')

    await user.click(screen.getByRole('button', { name: /Inspectors/ }))
    expect(screen.getByPlaceholderText('Search inspectors...')).toHaveClass('focus:ring-purple-400')

    await user.click(screen.getByRole('button', { name: /Workflows/ }))

    await user.type(search, 'missing-flow')
    expect(screen.getByRole('button', { name: 'Clear search' })).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Clear search' }))

    expect(search).toHaveValue('')
    expect(screen.getByText('SamplePosteriorFlow')).toBeInTheDocument()
  })

  it('shows a workflow-specific empty state when no workflows are discovered', () => {
    mockUseDiscoveryOptional.mockReturnValue({
      ...buildDiscovery(),
      workflows: [],
    })

    render(<RegistryModal onClose={vi.fn()} initialTab="workflows" />)

    expect(screen.getByText('No workflows discovered in active repos for this context')).toBeInTheDocument()
    expect(screen.getByText('@workflow')).toBeInTheDocument()
    expect(screen.getByText('decorator to create workflows', { exact: false })).toBeInTheDocument()
  })

  it('shows source commits instead of inspector package readiness badges', async () => {
    const user = userEvent.setup()

    render(<RegistryModal onClose={vi.fn()} />)

    expect(screen.getByText('SamplePosterior')).toBeInTheDocument()
    const sourceBadge = screen.getByText('test-co')
    expect(sourceBadge).toBeInTheDocument()
    expect(sourceBadge).toHaveAttribute('title', 'verified snapshot at test-commit-sha')

    await user.click(screen.getByRole('button', { name: /Inspectors/ }))

    expect(screen.getByText('metrics')).toBeInTheDocument()
    expect(screen.getByText('test-co')).toHaveAttribute('title', 'verified snapshot at test-commit-sha')
    expect(screen.queryByText('ready')).not.toBeInTheDocument()
  })
})
