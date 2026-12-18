import userEvent from '@testing-library/user-event'
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useRef, useState, type ComponentType, type ReactNode } from 'react'
import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import { useDismissibleSurface } from '@/components/ui/useDismissibleSurface'
import { NotesPanel } from '../NotesPanel'
import { api, ApiError } from '@/api/client'
import { noteKeys, notesApi } from '@/api/notes'
import { referencesApi, type ReferenceTarget } from '@/api/references'

vi.mock('@/api/hooks/auth', () => ({ useCurrentUser: () => ({ data: { id: 'u' } }) }))
vi.mock('@/api/client', async importOriginal => ({ ...await importOriginal<typeof import('@/api/client')>(), api: { get: vi.fn().mockResolvedValue({ people: [], next_offset: null }) } }))
vi.mock('@/api/notes', async importOriginal => ({
  ...await importOriginal<typeof import('@/api/notes')>(),
  notesApi: { list: vi.fn(), get: vi.fn(), save: vi.fn(), delete: vi.fn(), graph: vi.fn(), namespaces: vi.fn(), memoryAccess: vi.fn(), setMemoryAccess: vi.fn() },
}))
vi.mock('@/api/references', async importOriginal => ({ ...await importOriginal<typeof import('@/api/references')>(), referencesApi: { resolve: vi.fn() } }))
let mockViewportChange: ((viewport: { x: number; y: number; zoom: number }) => void) | undefined
vi.mock('@xyflow/react', () => ({
  ReactFlow: ({ nodes, nodeTypes, onViewportChange, onNodeClick, onNodeMouseEnter, onNodeMouseMove, onNodeMouseLeave, onPaneClick, children }: { nodes: { id: string; position: { x: number; y: number }; width: number; height: number; data: { title: string; expanded: boolean; radius: number; content?: ReactNode } }[]; nodeTypes: { note: ComponentType<{ data: unknown }> }; onViewportChange?: (viewport: { x: number; y: number; zoom: number }) => void; onNodeClick: (event: unknown, node: unknown) => void; onNodeMouseEnter: (event: unknown, node: unknown) => void; onNodeMouseMove: (event: unknown, node: unknown) => void; onNodeMouseLeave: (event: unknown, node: unknown) => void; onPaneClick: () => void; children: ReactNode }) => {
    mockViewportChange = onViewportChange
    const Bubble = nodeTypes.note
    return <div><button onClick={onPaneClick}>Canvas background</button>{children}{nodes.map(node => <div key={node.id} data-testid={`bubble-${node.id}`} data-radius={node.data.radius} data-center-x={node.position.x + node.width / 2} data-center-y={node.position.y + node.height / 2}><button onMouseEnter={() => onNodeMouseEnter(null, node)} onMouseMove={() => onNodeMouseMove(null, node)} onMouseLeave={() => onNodeMouseLeave(null, node)} onClick={() => onNodeClick(null, node)}>{node.data.title}</button><Bubble data={node.data} /></div>)}</div>
  },
  Background: () => null, Controls: () => null, Handle: () => null, Panel: ({ children }: { children: ReactNode }) => <div>{children}</div>, Position: { Left: 'left', Right: 'right' }, MarkerType: { ArrowClosed: 'arrowclosed' },
}))
const note = { id: 'n1', lab_id: 'lab', title: 'Local attention', body: 'Qualified finding', namespace: 'default', targets: [], revision: 2, created_by_user_id: 'u', edited_by_user_id: 'u', created_at: '2026-10-01T00:00:00Z', updated_at: '2026-10-02T00:00:00Z' }
const referenceUrl = (target: ReferenceTarget) => `${window.location.origin}/app/labs/lab/open/${target.type}/${target.id}`
const linkedBody = (targets: ReferenceTarget[]) => `${note.body}\n\n${targets.map(target => `[reference](${referenceUrl(target)})`).join(' ')} `
const projectedLinks = () => within(screen.getByRole('group', { name: 'Note links' }))
async function findReference(name: string | RegExp) {
  return within(await screen.findByRole('group', { name: 'Note links' })).findByRole(name === 'Retry' ? 'button' : 'link', { name })
}
const beginNavigation = () => (commit: () => void) => { commit(); return true }
function mount(canManage = true, onOpenRun = vi.fn()) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  return render(<QueryClientProvider client={client}><MemoryRouter><NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} beginNavigation={beginNavigation} labId="lab" canManage={canManage} onOpenRun={onOpenRun} /></MemoryRouter></QueryClientProvider>)
}
function ChatSurface() {
  const surface = useRef<HTMLDivElement>(null)
  const [open, setOpen] = useState(true)
  useDismissibleSurface({ surface, enabled: open, onDismiss: () => setOpen(false) })
  return <><button onClick={() => setOpen(true)}>Open chat</button>{open && <div ref={surface}>Chat content</div>}</>
}
beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(api.get).mockResolvedValue({ people: [], next_offset: null })
  vi.mocked(notesApi.get).mockResolvedValue({ note })
  vi.mocked(notesApi.save).mockResolvedValue({ note: { ...note, revision: 3 } })
  vi.mocked(notesApi.graph).mockResolvedValue({ nodes: [{ id: 'n1', title: 'Local attention', namespace: 'default' }], edges: [], partial: false })
  vi.mocked(notesApi.namespaces).mockResolvedValue({ namespaces: [] })
  vi.mocked(notesApi.memoryAccess).mockResolvedValue({ memory_access_disabled: false })
  vi.mocked(notesApi.setMemoryAccess).mockResolvedValue({ memory_access_disabled: true })
})
describe('maximized note hover dismissal', () => {
  let frames: Map<number, FrameRequestCallback>
  beforeEach(() => {
    frames = new Map()
    let nextFrame = 0
    vi.spyOn(window, 'requestAnimationFrame').mockImplementation(callback => {
      frames.set(++nextFrame, callback)
      return nextFrame
    })
    vi.spyOn(window, 'cancelAnimationFrame').mockImplementation(id => { frames.delete(id) })
  })
  afterEach(() => vi.restoreAllMocks())

  function advanceAnimation(elapsed = 1000) {
    act(() => {
      const pending = [...frames.values()]
      frames.clear()
      pending.forEach(callback => callback(performance.now() + elapsed))
    })
  }

  async function openNote() {
    mount()
    const dot = await screen.findByRole('button', { name: note.title })
    fireEvent.click(dot)
    advanceAnimation()
    await screen.findByRole('button', { name: 'Expand note' })
    advanceAnimation()
    return dot
  }

  it('keeps a maximized note centered across programmatic viewport updates and hidden tab collapses', async () => {
    const resizeCallbacks: ResizeObserverCallback[] = []
    const OriginalResizeObserver = globalThis.ResizeObserver
    globalThis.ResizeObserver = class {
      constructor(cb: ResizeObserverCallback) { resizeCallbacks.push(cb) }
      observe() {}
      unobserve() {}
      disconnect() {}
    } as typeof ResizeObserver
    try {
      await openNote()
      act(() => {
        resizeCallbacks.forEach(cb => cb([{ contentRect: { width: 1200, height: 800 } } as ResizeObserverEntry], {} as ResizeObserver))
        mockViewportChange?.({ x: 300, y: 100, zoom: 0.5 })
      })
      fireEvent.click(screen.getByRole('button', { name: 'Expand note' }))
      advanceAnimation()
      const bubble = screen.getByTestId('bubble-n1')
      // Center in flow coordinates: ((1200/2 - 300)/0.5, (800/2 - 100)/0.5) = (600, 600)
      expect(Number(bubble.dataset.centerX)).toBeCloseTo(600, 1)
      expect(Number(bubble.dataset.centerY)).toBeCloseTo(600, 1)

      // Switching to another tab hides the canvas (0x0 ResizeObserver entry); center must not collapse to top-left.
      act(() => {
        resizeCallbacks.forEach(cb => cb([{ contentRect: { width: 0, height: 0 } } as ResizeObserverEntry], {} as ResizeObserver))
      })
      advanceAnimation()
      expect(Number(screen.getByTestId('bubble-n1').dataset.centerX)).toBeCloseTo(600, 1)
      expect(Number(screen.getByTestId('bubble-n1').dataset.centerY)).toBeCloseTo(600, 1)
    } finally {
      globalThis.ResizeObserver = OriginalResizeObserver
    }
  })

  it('keeps a collapsing bubble from displaying the next selected note loading state', async () => {
    vi.mocked(notesApi.graph).mockResolvedValue({ nodes: [{ id: 'n1', title: note.title, namespace: 'default' }, { id: 'n2', title: 'Second note', namespace: 'default' }], edges: [], partial: false })
    vi.mocked(notesApi.get).mockImplementation((_lab, id) => id === 'n1' ? Promise.resolve({ note }) : new Promise(() => {}))
    mount()
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    advanceAnimation()
    await screen.findByText(note.body)
    const first = screen.getByTestId('bubble-n1')
    advanceAnimation()
    expect(Number(first.dataset.radius)).toBeGreaterThan(210)
    fireEvent.click(screen.getByRole('button', { name: 'Second note' }))
    expect(Number(first.dataset.radius)).toBeGreaterThan(20)
    expect(within(first).queryByRole('status', { name: 'Loading note' })).toBeNull()
    advanceAnimation()
    expect(await within(screen.getByTestId('bubble-n2')).findByRole('status', { name: 'Loading note' })).toBeInTheDocument()
  })

  it.each([false, true])('requires movement inside the settled note before hover dismissal (reduced motion: %s)', async reduced => {
    const media = window.matchMedia('(prefers-reduced-motion: reduce)')
    vi.spyOn(window, 'matchMedia').mockReturnValue({ ...media, matches: reduced })
    const dot = await openNote()
    fireEvent.click(screen.getByRole('button', { name: 'Expand note' }))
    if (!reduced) {
      fireEvent.mouseMove(dot)
      fireEvent.mouseLeave(dot)
      advanceAnimation(100)
      expect(screen.getByText(note.body)).toBeInTheDocument()
      fireEvent.mouseMove(dot)
      fireEvent.mouseLeave(dot)
      advanceAnimation()
    }
    // Neither animation completion nor a layout-generated enter arms dismissal.
    fireEvent.mouseLeave(dot)
    fireEvent.mouseEnter(dot)
    fireEvent.mouseLeave(dot)
    expect(screen.getByText(note.body)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Expand note' })).toBeNull()
    fireEvent.mouseMove(dot)
    fireEvent.mouseLeave(dot)
    expect(screen.queryByText(note.body)).toBeNull()
  })

  it('resets hover dismissal each time the note is maximized', async () => {
    const dot = await openNote()
    fireEvent.click(screen.getByRole('button', { name: 'Expand note' }))
    advanceAnimation()
    fireEvent.mouseMove(dot)
    fireEvent.keyDown(window, { key: 'Escape' })
    fireEvent.click(screen.getByRole('button', { name: 'Expand note' }))
    advanceAnimation()
    fireEvent.mouseLeave(dot)
    expect(screen.getByText(note.body)).toBeInTheDocument()
    fireEvent.mouseMove(dot)
    fireEvent.mouseLeave(dot)
    expect(screen.queryByText(note.body)).toBeNull()
  })

  it.each(['Escape', 'background'])('allows explicit %s dismissal during expansion', async dismissal => {
    await openNote()
    fireEvent.click(screen.getByRole('button', { name: 'Expand note' }))
    if (dismissal === 'Escape') {
      fireEvent.keyDown(window, { key: 'Escape' })
      expect(screen.getByRole('button', { name: 'Expand note' })).toBeInTheDocument()
      fireEvent.keyDown(window, { key: 'Escape' })
    } else fireEvent.click(screen.getByRole('button', { name: 'Canvas background' }))
    advanceAnimation()
    expect(screen.queryByText(note.body)).toBeNull()
  })

  it('ignores neighboring hover while maximized and restores ordinary hover after dismissal', async () => {
    vi.mocked(notesApi.graph).mockResolvedValue({ nodes: [{ id: note.id, title: note.title, namespace: 'default' }, { id: 'n2', title: 'Second note', namespace: 'default' }], edges: [], partial: false })
    vi.mocked(notesApi.get).mockImplementation(async (_lab, id) => ({ note: { ...note, id, body: id === note.id ? note.body : 'Second body' } }))
    const dot = await openNote()
    const neighbor = screen.getByRole('button', { name: 'Second note' })
    fireEvent.click(screen.getByRole('button', { name: 'Expand note' }))
    fireEvent.mouseLeave(dot)
    fireEvent.mouseEnter(neighbor)
    advanceAnimation()
    fireEvent.mouseMove(neighbor)
    fireEvent.mouseLeave(neighbor)
    expect(screen.getByText(note.body)).toBeInTheDocument()
    expect(notesApi.get).not.toHaveBeenCalledWith('lab', 'n2')
    fireEvent.mouseMove(dot)
    fireEvent.mouseLeave(dot)
    fireEvent.mouseEnter(neighbor)
    advanceAnimation()
    expect(await screen.findByText('Second body')).toBeInTheDocument()
    fireEvent.mouseLeave(neighbor)
    expect(screen.queryByText('Second body')).toBeNull()
  })
})

describe('notes canvas', () => {
  beforeEach(() => {
    // These cases exercise note interactions; the animation suite above owns frame timing.
    const media = window.matchMedia('(prefers-reduced-motion: reduce)')
    vi.spyOn(window, 'matchMedia').mockReturnValue({ ...media, matches: true })
  })
  afterEach(() => vi.restoreAllMocks())

  it('routes Escape to the last used chat or note, restoring the enlarged note one step at a time', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(<QueryClientProvider client={client}><MemoryRouter>
      <NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} beginNavigation={beginNavigation} labId="lab" canManage onOpenRun={vi.fn()} />
      <ChatSurface />
    </MemoryRouter></QueryClientProvider>)
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    fireEvent.click(await screen.findByRole('button', { name: 'Expand note' }))
    fireEvent.pointerDown(screen.getByText('Chat content'))
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.queryByText('Chat content')).toBeNull()
    expect(screen.getByText(note.body)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Expand note' })).toBeNull()

    fireEvent.click(screen.getByRole('button', { name: 'Open chat' }))
    fireEvent.pointerDown(screen.getByText(note.body))
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.getByText('Chat content')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Expand note' })).toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.queryByText(note.body)).toBeNull()
    expect(screen.getByText('Chat content')).toBeInTheDocument()
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.queryByText('Chat content')).toBeNull()
  })

  it('shows initial loading without claiming there are zero notes', () => {
    vi.mocked(notesApi.graph).mockReturnValue(new Promise(() => {}))
    mount()
    expect(screen.getByRole('status', { name: 'Loading notes' })).toBeInTheDocument()
    expect(screen.queryByText('0 notes')).toBeNull()
    expect(screen.queryByText('No notes yet')).toBeNull()
  })

  it('shows an out-of-graph linked note failure and lets the reader retry', async () => {
    const target = { type: 'note' as const, id: 'n2' }
    vi.mocked(notesApi.get).mockImplementation((_lab, id) => id === 'n1' ? Promise.resolve({ note: { ...note, body: linkedBody([target]), targets: [target] } }) : Promise.reject(new Error('Unavailable')))
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available' as const, target, label: 'Linked note', run_id: null, session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    mount()
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    fireEvent.click(await findReference(/Linked note/))
    const linked = await screen.findByTestId('bubble-n2')
    expect(await within(linked).findByText('Unable to load note')).toBeInTheDocument()
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, id: 'n2', title: 'Recovered note', body: 'Recovered content' } })
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(await screen.findByText('Recovered content')).toBeInTheDocument()
  })

  it('renders authored Markdown while preserving its source in the editor', async () => {
    const body = '## Results\n\n| Model | Score |\n| --- | --- |\n| Baseline | 0.82 |\n\n- [x] Reviewed\n\n```python\nx = 1\n```\n\n$E = mc^2$'
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body } })
    mount()
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    expect(await screen.findByRole('heading', { name: 'Results' })).toBeInTheDocument()
    expect(screen.getByRole('table')).toHaveTextContent('Baseline')
    expect(screen.getByRole('checkbox')).toBeChecked()
    expect(screen.getByText('x = 1')).toBeInTheDocument()
    expect(document.querySelector('.katex')).not.toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Edit' }))
    expect(screen.getByLabelText('Body')).toHaveValue(body)
  })

  it('applies Unicode character limits to note inputs without native UTF-16 truncation', async () => {
    mount()
    fireEvent.click(screen.getByRole('button', { name: 'New note' }))
    for (const [label, maximum] of [['Title', 255], ['Body', 1000000], ['Search notes', 500]] as const) {
      const input = screen.getByLabelText(label)
      const text = '🧪'.repeat(maximum)
      expect(input).not.toHaveAttribute('maxlength')
      fireEvent.change(input, { target: { value: text + 'x' } })
      expect(input).toHaveValue(text)
    }
  })

  it('shows inline links and the separate read-only projection while keeping web links and code distinct', async () => {
    const target = { type: 'note' as const, id: 'n2' }
    const body = `Before [evidence](${referenceUrl(target)}) after. Again: [same evidence](${referenceUrl(target)}).\n\n[Web](https://example.test)\n\n\`[example](${referenceUrl(target)})\``
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body, targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available', target, label: 'Evidence', session_id: null, run_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    mount()
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    await findReference(/Evidence/)
    const inline = within(document.querySelector('article .agent-prose')! as HTMLElement)
    expect(inline.getByRole('link', { name: 'evidence', exact: true })).toHaveAttribute('title', 'Evidence')
    expect(inline.getByRole('link', { name: 'same evidence', exact: true })).toHaveAttribute('title', 'Evidence')
    expect(projectedLinks().getAllByRole('link', { name: /Evidence/ })).toHaveLength(1)
    expect(projectedLinks().queryByRole('button', { name: /Remove/ })).toBeNull()
    expect(screen.getByRole('link', { name: 'Web' })).toHaveAttribute('href', 'https://example.test')
    expect(screen.getByText(`[example](${referenceUrl(target)})`).tagName).toBe('CODE')
    expect(referencesApi.resolve).toHaveBeenCalledTimes(1)
    expect(referencesApi.resolve).toHaveBeenCalledWith('lab', { url: referenceUrl(target) })
  })

  it('retains the first authored Inspector view in the Links projection and opens it in the Run panel', async () => {
    const target = { type: 'inspector' as const, id: 'comparison' }
    const url = `${referenceUrl(target)}?run_ids=run-2%2Crun-1`
    const otherView = `${referenceUrl(target)}?run_ids=run-3`
    const body = `\`[code](${otherView})\`\n\n![image](${otherView})\n\n[Compare][view]\n\n[Again](${otherView})\n\n[view]: ${url}`
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body, targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available', target, label: 'Comparison', session_id: 'owner-session', run_id: null, node_id: null, attachment_id: 'attachment-1', lab_id: 'lab', url, view: { run_ids: ['run-2', 'run-1'] } })
    const onOpenRun = vi.fn()
    mount(true, onOpenRun)
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    const link = await findReference(/Comparison/)
    expect(projectedLinks().getAllByRole('link')).toHaveLength(1)
    expect(link).toHaveAttribute('href', url)
    fireEvent.click(link)
    await waitFor(() => expect(onOpenRun).toHaveBeenCalledWith('run-2', {
      sessionId: 'owner-session',
      inspector: { id: target.id, attachmentId: 'attachment-1', runIds: ['run-2', 'run-1'] },
    }))
    expect(referencesApi.resolve).toHaveBeenLastCalledWith('lab', { url })
  })

  it('opens an exact note requested by an Agent reply even outside the canvas result set', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const requested = { ...note, id: 'linked-note', title: 'Linked from the Agent' }
    vi.mocked(notesApi.get).mockResolvedValue({ note: requested })
    const view = (version: number) => <QueryClientProvider client={client}><MemoryRouter><NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} labId="lab" canManage onOpenRun={vi.fn()} beginNavigation={beginNavigation} openNoteRequest={{ id: requested.id, version }} /></MemoryRouter></QueryClientProvider>
    const { rerender } = render(view(1))
    expect(await screen.findByRole('heading', { name: requested.title })).toBeInTheDocument()
    expect(notesApi.get).toHaveBeenCalledWith('lab', requested.id)
    fireEvent.keyDown(window, { key: 'Escape' })
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.queryByRole('heading', { name: requested.title })).toBeNull()
    rerender(view(2))
    expect(await screen.findByRole('heading', { name: requested.title })).toBeInTheDocument()
  })

  it('preserves the current expansion across tabs without restoring a collapsed note', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    function Tabs() {
      const [active, setActive] = useState(true)
      return <><button onClick={() => setActive(value => !value)}>Switch tab</button><SurfaceActivityProvider active={active}><NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} beginNavigation={beginNavigation} labId="lab" canManage onOpenRun={vi.fn()} /></SurfaceActivityProvider></>
    }
    render(<QueryClientProvider client={client}><MemoryRouter><Tabs /></MemoryRouter></QueryClientProvider>)
    const dot = await screen.findByRole('button', { name: 'Local attention' })
    fireEvent.click(dot)
    await screen.findByRole('button', { name: 'Edit' })
    fireEvent.click(screen.getByRole('button', { name: 'Switch tab' }))
    fireEvent.mouseLeave(dot)
    fireEvent.click(screen.getByRole('button', { name: 'Switch tab' }))
    expect(screen.getByRole('button', { name: 'Edit' })).toBeInTheDocument()
    fireEvent.mouseLeave(dot)
    expect(screen.queryByRole('button', { name: 'Edit' })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Switch tab' }))
    fireEvent.click(screen.getByRole('button', { name: 'Switch tab' }))
    expect(screen.queryByRole('button', { name: 'Edit' })).toBeNull()
    fireEvent.click(dot)
    await screen.findByRole('button', { name: 'Edit' })
    fireEvent.click(screen.getByRole('button', { name: 'Canvas background' }))
    fireEvent.click(screen.getByRole('button', { name: 'Switch tab' }))
    fireEvent.click(screen.getByRole('button', { name: 'Switch tab' }))
    expect(screen.queryByRole('button', { name: 'Edit' })).toBeNull()
  })
  it('keeps an open draft when live invalidation refreshes the canonical note', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(<QueryClientProvider client={client}><MemoryRouter><NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} beginNavigation={beginNavigation} labId="lab" canManage onOpenRun={vi.fn()} /></MemoryRouter></QueryClientProvider>)
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
    fireEvent.change(screen.getByLabelText('Body'), { target: { value: 'Unsaved draft' } })
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: 'Agent update', targets: [{ type: 'agent', id: 'private-agent' }], revision: 3 } })
    await act(async () => { await client.invalidateQueries({ queryKey: noteKeys.lab('lab') }) })
    expect(screen.getByLabelText('Body')).toHaveValue('Unsaved draft')
    expect(screen.getByRole('dialog', { name: 'Edit note' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(notesApi.save).toHaveBeenCalledWith('lab', { note_id: note.id, title: note.title, body: 'Unsaved draft', namespace: 'default' }))
  })
  it.each(['leave', 'dismiss', 'new', 'unmount'] as const)('ignores a reference resolved after %s', async action => {
    const target = { type: 'run' as const, id: 'r1' }
    const location = { status: 'available' as const, target, label: 'Linked run', run_id: 'r1', session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue(location)
    vi.mocked(api.get).mockImplementation(async path => path.includes('/runs/') ? { id: 'r1', run_number: 1, name: 'Linked run', launch_session_id: null } : { people: [], next_offset: null })
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const onOpenRun = vi.fn()
    const view = (active: boolean) => <QueryClientProvider client={client}><MemoryRouter><SurfaceActivityProvider active={active}><NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} beginNavigation={beginNavigation} labId="lab" canManage onOpenRun={onOpenRun} /></SurfaceActivityProvider></MemoryRouter></QueryClientProvider>
    const rendered = render(view(true))
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    const link = await findReference(/Linked run/)
    let finish!: (value: typeof location) => void
    const pending = new Promise<typeof location>(resolve => { finish = resolve })
    vi.mocked(referencesApi.resolve).mockReturnValueOnce(pending)
    fireEvent.click(link)
    await waitFor(() => expect(referencesApi.resolve).toHaveBeenCalledTimes(2))
    if (action === 'leave') rendered.rerender(view(false))
    if (action === 'dismiss') fireEvent.click(screen.getByRole('button', { name: 'Canvas background' }))
    if (action === 'new') fireEvent.click(screen.getByRole('button', { name: 'New note' }))
    if (action === 'unmount') rendered.unmount()
    await act(async () => { finish(location); await pending })
    expect(onOpenRun).not.toHaveBeenCalled()
  })

  it('only navigates for the latest reference when lookups finish out of order', async () => {
    const targets = [{ type: 'run' as const, id: 'r1' }, { type: 'run' as const, id: 'r2' }]
    const locations = targets.map(target => ({ status: 'available' as const, target, label: `Linked ${target.id}`, run_id: target.id, session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) }))
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody(targets), targets } })
    vi.mocked(referencesApi.resolve).mockImplementation(async (_lab, request) => locations.find(location => 'url' in request ? referenceUrl(location.target) === request.url : location.target.id === request.target.id)!)
    vi.mocked(api.get).mockImplementation(async path => path.includes('/runs/') ? { id: path.includes('r2') ? 'r2' : 'r1', run_number: path.includes('r2') ? 2 : 1, name: path.includes('r2') ? 'Linked r2' : 'Linked r1', launch_session_id: null } : { people: [], next_offset: null })
    const onOpenRun = vi.fn()
    mount(true, onOpenRun)
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    const first = await findReference(/Linked r1/)
    const second = await findReference(/Linked r2/)
    let finish!: (value: typeof locations[0]) => void
    const pending = new Promise<typeof locations[0]>(resolve => { finish = resolve })
    vi.mocked(referencesApi.resolve).mockReturnValueOnce(pending)
    fireEvent.click(first)
    await waitFor(() => expect(referencesApi.resolve).toHaveBeenCalledTimes(3))
    fireEvent.click(second)
    await waitFor(() => expect(onOpenRun).toHaveBeenCalledWith('r2', { targetLaunchSessionId: null }))
    await act(async () => { finish(locations[0]); await pending })
    expect(onOpenRun).toHaveBeenCalledTimes(1)
  })

  it('filters the canonical graph by text and original creator', async () => {
    mount()
    fireEvent.change(screen.getByLabelText('Search notes'), { target: { value: ' attention ' } })
    fireEvent.submit(screen.getByLabelText('Search notes').closest('form')!)
    fireEvent.click(screen.getByLabelText('Note creator'))
    fireEvent.click(screen.getByRole('option', { name: 'Me' }))
    await waitFor(() => expect(notesApi.graph).toHaveBeenCalledWith('lab', { query: 'attention', principal_user_id: 'u' }))
    expect(notesApi.list).not.toHaveBeenCalled()
  })
  it('expands the selected note inline and saves a revision', async () => {
    mount()
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
    expect(screen.getByRole('dialog', { name: 'Edit note' })).toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Body'), { target: { value: 'Conflicting evidence' } })
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(notesApi.save).toHaveBeenCalledWith('lab', { note_id: 'n1', title: note.title, body: 'Conflicting evidence', namespace: 'default' }))
  })
  it.each(['agent', 'artifact'] as const)('saves body edits without a separate %s target input', async type => {
    const target = { type, id: 'unavailable' }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockRejectedValue(new Error('Reference unavailable'))
    mount()
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
    fireEvent.change(screen.getByLabelText('Title'), { target: { value: 'Updated title' } })
    fireEvent.change(screen.getByLabelText('Body'), { target: { value: 'Updated body' } })
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(notesApi.save).toHaveBeenCalledWith('lab', { note_id: note.id, title: 'Updated title', body: 'Updated body', namespace: 'default' }))
    await waitFor(() => expect(screen.queryByRole('dialog', { name: 'Edit note' })).toBeNull())
  })
  it.each([false, true])('edits links in Markdown and restores canceled changes (cancel: %s)', async cancel => {
    const target = { type: 'agent' as const, id: 'private-agent' }
    const body = linkedBody([target])
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body, targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'unavailable', target, label: 'Unavailable', session_id: null, run_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    mount()
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
    expect(screen.queryByRole('button', { name: /Remove agent/ })).toBeNull()
    fireEvent.change(screen.getByLabelText('Body'), { target: { value: note.body } })
    if (cancel) {
      fireEvent.click(screen.getByRole('button', { name: 'Cancel' }))
      fireEvent.click(screen.getByRole('button', { name: 'Edit' }))
      expect(screen.getByLabelText('Body')).toHaveValue(body)
    }
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(notesApi.save).toHaveBeenCalledWith('lab', {
      note_id: note.id, title: note.title, body: cancel ? body : note.body, namespace: 'default',
    }))
  })

  it('keeps the human canvas usable while agent memory is disabled', async () => {
    mount()
    const toggle = await screen.findByRole('switch', { name: 'Lobotomize' })
    await waitFor(() => expect(toggle).toBeEnabled())
    fireEvent.click(toggle)
    await waitFor(() => expect(toggle).toHaveAttribute('aria-checked', 'true'))
    expect(notesApi.setMemoryAccess).toHaveBeenCalledWith('lab', true)
    fireEvent.click(screen.getByRole('button', { name: 'Local attention' }))
    expect(await screen.findByRole('button', { name: 'Edit' })).toBeEnabled()
  })
  it('allows memory changes with no notes or a failed graph request', async () => {
    vi.mocked(notesApi.graph).mockRejectedValue(new Error('Not Found'))
    mount()
    await screen.findByText('Unable to load notes')
    const toggle = screen.getByRole('switch', { name: 'Lobotomize' })
    expect(toggle).toBeEnabled()
    fireEvent.click(toggle)
    await waitFor(() => expect(notesApi.setMemoryAccess).toHaveBeenCalledWith('lab', true))
  })
  it('keeps the memory switch disabled without a load error or retry control', async () => {
    vi.mocked(notesApi.graph).mockResolvedValue({ nodes: [], edges: [], partial: false })
    vi.mocked(notesApi.memoryAccess).mockRejectedValueOnce(new Error('Not Found'))
    mount()
    await screen.findByText('No notes yet')
    const toggle = screen.getByRole('switch', { name: 'Lobotomize' })
    expect(toggle).toBeDisabled()
    expect(screen.queryByText('Could not load memory settings.')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry' })).not.toBeInTheDocument()
    fireEvent.click(toggle)
    expect(notesApi.setMemoryAccess).not.toHaveBeenCalled()
  })
  it('recovers notes and memory settings together through the canvas retry', async () => {
    vi.mocked(notesApi.graph).mockRejectedValueOnce(new Error('Unavailable'))
    vi.mocked(notesApi.memoryAccess).mockRejectedValueOnce(new Error('Unavailable'))
    mount()
    await screen.findByText('Unable to load notes')
    const toggle = screen.getByRole('switch', { name: 'Lobotomize' })
    expect(toggle).toBeDisabled()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await screen.findByRole('button', { name: note.title })
    await waitFor(() => expect(toggle).toBeEnabled())
    expect(screen.queryByText('Unable to load notes')).not.toBeInTheDocument()
  })
  it('retries the intended memory change after a failed save', async () => {
    vi.mocked(notesApi.setMemoryAccess).mockRejectedValueOnce(new Error('Unavailable'))
    mount()
    const toggle = screen.getByRole('switch', { name: 'Lobotomize' })
    await waitFor(() => expect(toggle).toBeEnabled())
    fireEvent.click(toggle)
    await screen.findByText('Could not save memory settings.')
    expect(toggle).toHaveAttribute('aria-checked', 'false')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    await waitFor(() => expect(notesApi.setMemoryAccess).toHaveBeenCalledTimes(2))
    expect(notesApi.setMemoryAccess).toHaveBeenNthCalledWith(2, 'lab', true)
    await waitFor(() => expect(screen.getByText('Agent memory is off for you in this lab.')).toBeInTheDocument())
    expect(screen.queryByText('Could not save memory settings.')).not.toBeInTheDocument()
  })
  it('keeps loaded notes usable after a failed refresh without adding a retry control', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    render(<QueryClientProvider client={client}><MemoryRouter><NotesPanel onOpenSession={vi.fn()} onOpenAgent={vi.fn()} beginNavigation={beginNavigation} labId="lab" canManage onOpenRun={vi.fn()} /></MemoryRouter></QueryClientProvider>)
    await screen.findByRole('button', { name: note.title })
    vi.mocked(notesApi.graph).mockRejectedValueOnce(new Error('Unavailable'))
    await act(() => client.invalidateQueries({ queryKey: [...noteKeys.lab('lab'), 'graph'] }))
    expect(screen.queryByText('Could not refresh notes.')).not.toBeInTheDocument()
    expect(screen.queryByText('Unable to load notes')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Retry/ })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: note.title }))
    expect(await screen.findByRole('button', { name: 'Edit' })).toBeEnabled()
    await act(() => client.invalidateQueries({ queryKey: [...noteKeys.lab('lab'), 'graph'] }))
    expect(screen.getByRole('button', { name: note.title })).toBeInTheDocument()
  })
  it('confirms deletion in the standard dialog', async () => {
    mount()
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Delete', exact: true }))
    expect(screen.getByRole('alertdialog', { name: 'Delete note' })).toBeInTheDocument()
    expect(notesApi.delete).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }))
    expect(notesApi.delete).not.toHaveBeenCalled()
  })
  it.each(['available', 'none', 'deleted'] as const)('opens an artifact with %s producer state', async sourceState => {
    const onOpenRun = vi.fn()
    const target = { type: 'artifact' as const, id: 'a1' }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available' as const, target, label: 'Checkpoint', run_id: null, session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    const artifact = { id: 'a1', name: 'Checkpoint', source_state: sourceState, run_id: sourceState === 'none' ? null : 'producer', tags: [], metadata: {}, created_at: note.created_at }
    vi.mocked(api.get).mockImplementation(async path => path.endsWith('/lineage') ? { inputs: [], outputs: [], availability: 'no_producer' } : path.includes('/artifacts/') ? artifact : path.includes('/runs/') ? { id: 'producer', launch_session_id: 'origin-session' } : { people: [], next_offset: null })
    mount(true, onOpenRun)
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    fireEvent.click(await findReference(/Checkpoint/))
    if (sourceState === 'available') {
      await waitFor(() => expect(onOpenRun).toHaveBeenCalledWith('producer', { targetLaunchSessionId: 'origin-session', artifactId: 'a1' }))
    } else {
      expect(await screen.findByRole('dialog', { name: 'Artifact' })).toBeInTheDocument()
      expect(onOpenRun).not.toHaveBeenCalled()
    }
  })
  it.each(['deleted', 'unavailable'] as const)('keeps a %s reference disabled without offering Retry', async status => {
    const target = { type: 'run' as const, id: 'r1' }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status, target, label: 'Retained run name', run_id: null, session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    const onOpenRun = vi.fn()
    mount(true, onOpenRun)
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    const reference = await findReference(/Retained run name/)
    expect(reference).toHaveAttribute('aria-disabled', 'true')
    expect(reference).toHaveTextContent(status === 'deleted' ? 'Deleted' : 'Unavailable')
    fireEvent.click(reference)
    expect(onOpenRun).not.toHaveBeenCalled()
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull()
    expect(api.get).not.toHaveBeenCalledWith(expect.stringContaining('/runs/'))
  })

  it('updates a previously working reference when its target is deleted before opening', async () => {
    const target = { type: 'run' as const, id: 'r1' }
    const location = { status: 'available' as const, target, label: 'Run before deletion', run_id: 'r1', session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue(location)
    vi.mocked(api.get).mockImplementation(async path => path.includes('/runs/') ? { id: 'r1', run_number: 1 } : { people: [], next_offset: null })
    const onOpenRun = vi.fn()
    mount(true, onOpenRun)
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    const reference = await findReference(/Run before deletion/)
    vi.mocked(referencesApi.resolve).mockResolvedValue({ ...location, status: 'deleted', run_id: null })
    fireEvent.click(reference)
    await waitFor(() => expect(reference).toHaveAttribute('aria-disabled', 'true'))
    expect(reference).toHaveTextContent('Deleted')
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull()
    expect(onOpenRun).not.toHaveBeenCalled()
  })

  it('does not call a permission failure deleted or offer Retry', async () => {
    const target = { type: 'agent' as const, id: 'private' }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockRejectedValue(new ApiError(403, 'Forbidden', { failure: { kind: 'permission_denied', code: 'forbidden', message: 'Not allowed', retryable: false, certainty: 'known' } }))
    mount()
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    expect(await within(await screen.findByRole('group', { name: 'Note links' })).findByText('Unavailable')).toBeInTheDocument()
    expect(screen.queryByText('Deleted')).toBeNull()
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull()
  })

  it('retries an initial transient lookup failure and restores the working reference', async () => {
    const target = { type: 'note' as const, id: 'n2' }
    vi.mocked(notesApi.get).mockImplementation(async (_lab, id) => ({ note: id === 'n1' ? { ...note, body: linkedBody([target]), targets: [target] } : { ...note, id: 'n2', title: 'Recovered note' } }))
    vi.mocked(referencesApi.resolve).mockRejectedValue(new TypeError('Network unavailable'))
    mount()
    fireEvent.click(await screen.findByRole('button', { name: note.title }))
    const retry = await findReference('Retry')
    expect(screen.queryByText('Deleted')).toBeNull()
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available', target, label: 'Recovered note', run_id: null, session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    fireEvent.click(retry)
    expect(await screen.findByRole('heading', { name: 'Recovered note' })).toBeInTheDocument()
  })

  it('retries the failed reference without reloading the graph', async () => {
    const target = { type: 'session' as const, id: 's1' }
    const location = { status: 'available' as const, target, label: 'Research session', run_id: null, session_id: 's1', node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue(location)
    mount()
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    const reference = await findReference(/Research session/)
    vi.mocked(referencesApi.resolve).mockRejectedValueOnce(new TypeError('Network unavailable'))
    fireEvent.click(reference)
    await projectedLinks().findByTitle('Unable to open reference')
    const graphCalls = vi.mocked(notesApi.graph).mock.calls.length
    const resolveCalls = vi.mocked(referencesApi.resolve).mock.calls.length
    fireEvent.click(projectedLinks().getByRole('button', { name: 'Retry' }))
    await waitFor(() => expect(referencesApi.resolve).toHaveBeenCalledTimes(resolveCalls + 1))
    expect(referencesApi.resolve).toHaveBeenLastCalledWith('lab', { url: referenceUrl(target) })
    expect(notesApi.graph).toHaveBeenCalledTimes(graphCalls)
    await waitFor(() => expect(projectedLinks().queryByTitle('Unable to open reference')).toBeNull())
  })
  it('prevents reference edits while a save is in flight', async () => {
    const target = { type: 'note' as const, id: 'n2' }
    vi.mocked(notesApi.get).mockResolvedValue({ note: { ...note, body: linkedBody([target]), targets: [target] } })
    vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available' as const, target, label: 'Evidence', run_id: null, session_id: null, node_id: null, attachment_id: null, lab_id: 'lab', url: referenceUrl(target) })
    let finish!: (result: { note: typeof note }) => void
    vi.mocked(notesApi.save).mockImplementation(() => new Promise(resolve => { finish = resolve }))
    mount()
    fireEvent.click(await screen.findByRole('button', { name: 'Local attention' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(screen.getByLabelText('Body')).toBeDisabled())
    expect(screen.getByRole('button', { name: 'Saving…' })).toHaveAttribute('aria-busy', 'true')
    finish({ note })
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Saving…' })).toBeNull())
  })
  it('hides edit controls from viewers and signals a bounded graph', async () => {
    vi.mocked(notesApi.graph).mockResolvedValue({ nodes: [{ id: 'n1', title: 'Local attention', namespace: 'default' }], edges: [], partial: true })
    mount(false)
    await screen.findByText(/newest 200 matching/)
    expect(screen.queryByRole('button', { name: 'New note' })).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Local attention' }))
    await screen.findByText(/Revision 2/)
    expect(screen.queryByRole('button', { name: 'Edit' })).toBeNull()
  })

  it('filters the graph by namespace from the toolbar dropdown to the left of creator', async () => {
    vi.mocked(notesApi.namespaces).mockResolvedValue({ namespaces: ['evals/v2', 'training'] })
    mount()
    const namespaceSelect = await screen.findByLabelText('Note namespace')
    const creatorSelect = screen.getByLabelText('Note creator')
    expect(namespaceSelect.compareDocumentPosition(creatorSelect) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()

    await waitFor(() => expect(notesApi.namespaces).toHaveBeenCalledWith('lab'))
    fireEvent.click(namespaceSelect)
    fireEvent.click(await screen.findByRole('option', { name: 'evals/v2' }))
    await waitFor(() => expect(notesApi.graph).toHaveBeenCalledWith('lab', {
      query: undefined, principal_user_id: undefined, namespaces: ['evals/v2'],
    }))

    fireEvent.click(namespaceSelect)
    fireEvent.click(screen.getByRole('option', { name: 'All namespaces' }))
    await waitFor(() => expect(notesApi.graph).toHaveBeenLastCalledWith('lab', {
      query: undefined, principal_user_id: undefined,
    }))
  })

  it('treats __none__ as an ordinary namespace', async () => {
    vi.mocked(notesApi.namespaces).mockResolvedValue({ namespaces: ['__none__', 'evals/v2'] })
    mount()
    const namespaceSelect = await screen.findByLabelText('Note namespace')
    await waitFor(() => expect(notesApi.namespaces).toHaveBeenCalledWith('lab'))

    fireEvent.click(namespaceSelect)
    expect(screen.queryByRole('option', { name: 'No namespace' })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('option', { name: '__none__' }))
    await waitFor(() => expect(notesApi.graph).toHaveBeenLastCalledWith('lab', {
      query: undefined, principal_user_id: undefined, namespaces: ['__none__'],
    }))

  })

  it('limits the note namespace editor input to 100 characters', async () => {
    mount()
    fireEvent.click(screen.getByRole('button', { name: 'New note' }))
    const input = screen.getByLabelText('Namespace')
    const user = userEvent.setup()
    const maxNamespace = '🧪'.repeat(100)
    expect(input).toHaveValue('default')
    fireEvent.change(screen.getByLabelText('Title'), { target: { value: 'New' } })
    await user.clear(input)
    expect(screen.getByRole('button', { name: 'Save note' })).toBeDisabled()
    await user.click(input)
    await user.paste(`${maxNamespace}xyz`)
    expect(input).toHaveValue(maxNamespace)
  })

  it('creates and edits a note namespace and invalidates namespaces on save and delete', async () => {
    const saved = { ...note, id: 'n2', title: 'Eval note', body: 'Scores', namespace: 'evals/v2', revision: 1 }
    vi.mocked(notesApi.namespaces).mockResolvedValue({ namespaces: ['evals/v2'] })
    vi.mocked(notesApi.save).mockResolvedValue({ note: saved })
    vi.mocked(notesApi.get).mockResolvedValue({ note: saved })
    vi.mocked(notesApi.delete).mockResolvedValue({ note_id: 'n2', deleted: true })
    mount()
    await waitFor(() => expect(notesApi.namespaces).toHaveBeenCalledTimes(1))

    fireEvent.click(screen.getByRole('button', { name: 'New note' }))
    fireEvent.change(screen.getByLabelText('Title'), { target: { value: 'Eval note' } })
    fireEvent.change(screen.getByLabelText('Namespace'), { target: { value: '  evals/v2  ' } })
    fireEvent.change(screen.getByLabelText('Body'), { target: { value: 'Scores' } })
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(notesApi.save).toHaveBeenCalledWith('lab', {
      note_id: undefined, title: 'Eval note', body: 'Scores', namespace: 'evals/v2',
    }))
    await waitFor(() => expect(notesApi.namespaces).toHaveBeenCalledTimes(2))

    fireEvent.click(await screen.findByRole('button', { name: 'Edit' }))
    expect(screen.getByLabelText('Namespace')).toHaveValue('evals/v2')
    fireEvent.change(screen.getByLabelText('Namespace'), { target: { value: 'default' } })
    fireEvent.click(screen.getByRole('button', { name: 'Save note' }))
    await waitFor(() => expect(notesApi.save).toHaveBeenLastCalledWith('lab', {
      note_id: 'n2', title: 'Eval note', body: 'Scores', namespace: 'default',
    }))
    await waitFor(() => expect(notesApi.namespaces).toHaveBeenCalledTimes(3))

    fireEvent.click(await screen.findByRole('button', { name: 'Delete' }))
    fireEvent.click(screen.getByRole('button', { name: 'Delete note' }))
    await waitFor(() => expect(notesApi.delete).toHaveBeenCalledWith('lab', 'n2'))
    await waitFor(() => expect(notesApi.namespaces).toHaveBeenCalledTimes(4))
  })
})
