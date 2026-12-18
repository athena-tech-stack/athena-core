import CanvasEmptyState from '@/components/ui/CanvasEmptyState'
import CanvasBackground from '@/components/ui/CanvasBackground'
import MarkdownContent, { MarkdownReferenceLinks } from '@/components/MarkdownContent'
import { ReferenceProvider } from '@/components/references/ReferenceProvider'
import { limitTextCharacters } from '@/utils/text'
import LoadingSpinner, { CenteredLoader } from '@athena/frontend/LoadingSpinner'
import { useCallback, useEffect, useLayoutEffect, useId, useMemo, useRef, useState, type ReactNode } from 'react'
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { BaseEdge, Controls, Handle, MarkerType, Panel, Position, ReactFlow, getStraightPath, useInternalNode, type EdgeProps, type Node, type NodeProps, type NodeChange, type Viewport } from '@xyflow/react'
import { BrainCircuit, Plus, Search, FileText, AlertCircle, Pencil, Trash2, Check, Maximize2 } from 'lucide-react'
import { forceSimulation, forceLink, forceManyBody, forceCenter, forceX, forceY, forceCollide, type SimulationNodeDatum } from 'd3-force'
import { relativeTime } from '@/utils/time'
import { api } from '@/api/client'
import { useCurrentUser } from '@/api/hooks/auth'
import StandardDialog from '@/components/ui/StandardDialog'
import StateView from '@/components/ui/StateView'
import DialogSelect from '@/components/ui/DialogSelect'
import { noteKeys, notesApi, type Note } from '@/api/notes'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import type { BeginSurfaceNavigation, RunOpenOptions } from './runsViewSurface'
import '@xyflow/react/dist/style.css'
import { noteCircleRadius, noteNodeSize, noteEdgeEndpoints } from './noteCircleGeometry'
import { useDismissibleSurface } from '@/components/ui/useDismissibleSurface'
import type { AgentSurfaceTarget, SessionSurfaceTarget } from '@/types'

const CANVAS_EDGE_MARGIN = 24

const control = 'w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400 disabled:cursor-not-allowed disabled:opacity-60'
type BubbleNode = Node<{ title: string; expanded: boolean; maximized: boolean; radius: number; degree: number; dimmed: boolean; highlighted: boolean; content?: ReactNode }, 'note'>

type NoteCenters = Record<string, { x: number; y: number; radius: number }>

function useAnimatedCenters(targets: NoteCenters, dragging: boolean) {
  const [centers, setCenters] = useState(targets)
  const current = useRef(targets)
  useEffect(() => {
    if (dragging || window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
      current.current = targets
      setCenters(targets)
      return
    }
    const from = current.current
    const started = performance.now()
    let frame: number
    const tick = (now: number) => {
      const progress = Math.min((now - started) / 300, 1)
      const eased = 1 - Math.pow(1 - progress, 3)
      const next = progress === 1 ? targets : Object.fromEntries(Object.entries(targets).map(([id, target]) => {
        const start = from[id] ?? target
        return [id, { x: start.x + (target.x - start.x) * eased, y: start.y + (target.y - start.y) * eased, radius: start.radius + (target.radius - start.radius) * eased }]
      }))
      current.current = next
      setCenters(next)
      if (progress < 1) frame = requestAnimationFrame(tick)
    }
    frame = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(frame)
  }, [targets, dragging])
  return { centers: dragging ? targets : centers, animating: !dragging && centers !== targets }
}

function NoteBubble({ data }: NodeProps<BubbleNode>) {
  const diameter = noteCircleRadius(data) * 2
  return <div className={`relative flex h-full w-full items-center justify-center transition-opacity duration-200 ${data.dimmed ? 'opacity-25' : ''}`}>
    <Handle type="target" position={Position.Left} className="!left-1/2 !top-1/2 !h-px !w-px !border-0 !opacity-0 !-translate-x-1/2 !-translate-y-1/2" />
    {data.radius > 20 ? <div className="nodrag nopan nowheel flex h-full w-full items-center justify-center rounded-full border border-pink-400/40 bg-bg-secondary shadow-[0_0_60px_rgba(244,114,182,0.04)]" onClick={event => event.stopPropagation()}>
      <div className="flex flex-col" style={{ width: Math.max(0, diameter / Math.SQRT2 - 32), maxHeight: Math.max(0, diameter / Math.SQRT2 - 32) }}>
        <div className="min-h-0 overflow-y-auto px-1">{data.content}</div>
      </div>
    </div> : <>
      <span style={{ width: diameter, height: diameter }} className={`absolute shrink-0 rounded-full transition-colors duration-200 ${data.highlighted ? 'bg-pink-400 shadow-[0_0_14px_rgba(244,114,182,0.2)]' : 'bg-fg-muted/70'}`} />
      <span className={`absolute top-full mt-2 w-40 text-center text-xs leading-relaxed ${data.highlighted ? 'text-fg' : 'text-fg-muted'}`}>{data.title}</span>
    </>}
    <Handle type="source" position={Position.Right} className="!left-1/2 !right-auto !top-1/2 !h-px !w-px !border-0 !opacity-0 !-translate-x-1/2 !-translate-y-1/2" />
  </div>
}
function NoteEdge(props: EdgeProps) {
  const source = useInternalNode<BubbleNode>(props.source)
  const target = useInternalNode<BubbleNode>(props.target)
  if (!source || !target) return null
  const center = (node: typeof source) => ({
    x: node.internals.positionAbsolute.x + noteNodeSize(node.data) / 2,
    y: node.internals.positionAbsolute.y + noteNodeSize(node.data) / 2,
  })
  const endpoints = noteEdgeEndpoints(
    center(source), center(target), noteCircleRadius(source.data), noteCircleRadius(target.data),
  )
  if (!endpoints) return null
  const [path] = getStraightPath(endpoints)
  return <BaseEdge id={props.id} path={path} style={props.style} markerEnd={props.markerEnd} />
}

const edgeTypes = { note: NoteEdge }

const nodeTypes = { note: NoteBubble }

export function NotesPanel({ labId, canManage, onOpenRun, onOpenAgent, onOpenSession, beginNavigation, openNoteRequest }: {
  openNoteRequest?: { id: string; version: number } | null
  labId: string; canManage: boolean; onOpenRun: (runId: string, options?: RunOpenOptions) => void; beginNavigation: BeginSurfaceNavigation
  onOpenAgent: (target: AgentSurfaceTarget) => void
  onOpenSession: (target: SessionSurfaceTarget) => void
}) {
  const active = useSurfaceActive()
  const cache = useQueryClient()
  const { data: user } = useCurrentUser()
  const [search, setSearch] = useState('')
  const [query, setQuery] = useState('')
  const [namespace, setNamespace] = useState('')
  const [creator, setCreator] = useState('')
  const [hovered, setHovered] = useState<string | null>(null)
  const [selected, setSelected] = useState<string | null>(null)
  const canvasRef = useRef<HTMLElement>(null)
  const [canvasSize, setCanvasSize] = useState({ width: 0, height: 0 })
  const [viewport, setViewport] = useState<Viewport>({ x: 0, y: 0, zoom: 1 })
  useLayoutEffect(() => {
    const element = canvasRef.current
    if (!element) return
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect
      if (width > 0 && height > 0) setCanvasSize({ width, height })
    })
    observer.observe(element)
    return () => observer.disconnect()
  }, [])
  const maximizedRadius = Math.max(220, (Math.min(canvasSize.width, canvasSize.height) - 2 * CANVAS_EDGE_MARGIN) / (2 * viewport.zoom))
  const [maximizedNoteId, setMaximizedNoteId] = useState<string | null>(null)
  const maximizedHoverArmed = useRef(false)
  const maximize = (id: string) => { maximizedHoverArmed.current = false; setMaximizedNoteId(id) }
  useEffect(() => {
    if (!active) setHovered(null)
  }, [active])
  const [creating, setCreating] = useState(false)
  const [editingNote, setEditingNote] = useState(false)

  const [dragging, setDragging] = useState(false)
  const [positions, setPositions] = useState<Record<string, { x: number; y: number }>>({})
  const filters = {
    query: query || undefined,
    principal_user_id: creator || undefined,
    ...(namespace ? { namespaces: [namespace] } : {}),
  }
  const graph = useQuery({ queryKey: [...noteKeys.lab(labId), 'graph', query, creator, namespace], queryFn: () => notesApi.graph(labId, filters), enabled: active })
  const namespaces = useQuery({ queryKey: noteKeys.namespaces(labId), queryFn: () => notesApi.namespaces(labId), enabled: active })
  const detail = useQuery({ queryKey: [...noteKeys.lab(labId), 'get', selected], queryFn: () => notesApi.get(labId, selected!), enabled: active && !!selected })
  const people = useInfiniteQuery({ queryKey: ['note-creators', labId], initialPageParam: 0, queryFn: ({ pageParam }) => api.get<{ people: { user_id: string; display_name: string | null }[]; next_offset: number | null }>(`/labs/${labId}/people`, { limit: 100, offset: pageParam }), getNextPageParam: page => page.next_offset ?? undefined, enabled: active })
  const accessKey = [...noteKeys.lab(labId), 'memory-access']
  const access = useQuery({ queryKey: accessKey, queryFn: () => notesApi.memoryAccess(labId), enabled: active })
  const toggle = useMutation({ mutationFn: (disabled: boolean) => notesApi.setMemoryAccess(labId, disabled), onSuccess: result => cache.setQueryData(accessKey, result) })
  const memoryDisabled = toggle.isPending ? toggle.variables : access.data?.memory_access_disabled
  const select = (id: string) => { if (id !== selected) setMaximizedNoteId(null); setSelected(id); setCreating(false) }
  const refresh = () => cache.invalidateQueries({ queryKey: noteKeys.lab(labId) })
  useEffect(() => {
    if (!openNoteRequest) return
    setMaximizedNoteId(openNoteRequest.id)
    setSelected(openNoteRequest.id)
    setCreating(false)
  }, [openNoteRequest])
  const close = useCallback(() => { setMaximizedNoteId(null); setEditingNote(false); setHovered(null); setSelected(null); setCreating(false) }, [])
  useDismissibleSurface({
    surface: canvasRef,
    enabled: !!selected && !creating && !editingNote,
    activationKey: openNoteRequest?.version,
    onDismiss: () => {
      if (maximizedNoteId) setMaximizedNoteId(null)
      else close()
    },
  })
  const rows = useMemo(() => {
    const result = [...(graph.data?.nodes ?? [])]
    if (selected && !result.some(n => n.id === selected)) result.push({ id: selected, title: detail.data?.note.title ?? 'Note', namespace: detail.data?.note.namespace ?? 'default' })
    if (creating) result.unshift({ id: '__new__', title: 'New note', namespace: 'default' })
    return result
  }, [graph.data, detail.data, selected, creating])
  const connections = useMemo(() => {
    const neighbors = new Map(rows.map(row => [row.id, new Set<string>()]))
    graph.data?.edges.forEach(({ source, target }) => {
      neighbors.get(source)?.add(target)
      neighbors.get(target)?.add(source)
    })
    return neighbors
  }, [rows, graph.data])
  const focus = hovered ?? selected
  const layout = useMemo(() => {
    const points: (SimulationNodeDatum & { id: string })[] = [...rows].sort((a, b) => a.id.localeCompare(b.id)).map(row => ({ id: row.id }))
    const ids = new Set(points.map(point => point.id))
    const links = (graph.data?.edges ?? []).filter(edge => edge.source !== edge.target && ids.has(edge.source) && ids.has(edge.target)).map(edge => ({ ...edge }))
    const simulation = forceSimulation(points)
      .force('link', forceLink(links).id(node => (node as SimulationNodeDatum & { id: string }).id).distance(180).strength(0.35))
      .force('charge', forceManyBody().strength(-500))
      .force('center', forceCenter(0, 0))
      .force('x', forceX(0).strength(0.035))
      .force('y', forceY(0).strength(0.035))
      .force('collision', forceCollide(90))
      .stop()
    simulation.tick(300)
    const left = Math.min(0, ...points.map(point => point.x ?? 0))
    const top = Math.min(0, ...points.map(point => point.y ?? 0))
    return Object.fromEntries(points.map(point => [point.id, { x: (point.x ?? 0) - left + 240, y: (point.y ?? 0) - top + 240 }]))
  }, [rows, graph.data])
  const targetCenters = useMemo(() => Object.fromEntries(rows.map(row => {
    const expandedId = creating ? '__new__' : selected
    const expanded = row.id === expandedId
    const base = positions[row.id] ?? layout[row.id]
    const expandedCenter = expandedId === maximizedNoteId && expandedId
      ? { x: (canvasSize.width / 2 - viewport.x) / viewport.zoom, y: (canvasSize.height / 2 - viewport.y) / viewport.zoom }
      : expandedId ? positions[expandedId] ?? layout[expandedId] : undefined
    let center = expanded && expandedCenter ? expandedCenter : base
    // Push neighbors away from the expanded note, bounded by the visible canvas.
    if (!expanded && expandedCenter) {
      const dx = base.x - expandedCenter.x
      const dy = base.y - expandedCenter.y
      const distance = Math.hypot(dx, dy)
      const clearance = (expandedId === maximizedNoteId ? maximizedRadius : 220) + 110
      if (distance < clearance) {
        const angle = distance > 0 ? Math.atan2(dy, dx) : rows.findIndex(item => item.id === row.id) * 2.39996
        center = { x: expandedCenter.x + Math.cos(angle) * clearance, y: expandedCenter.y + Math.sin(angle) * clearance }
        if (canvasSize.width > 0 && canvasSize.height > 0) {
          // Constrain automatic displacement in screen space, including the dot's radius.
          const radius = noteCircleRadius({ expanded: false, degree: connections.get(row.id)?.size ?? 0 }) * viewport.zoom
          const inset = CANVAS_EDGE_MARGIN + radius
          const marginX = Math.min(inset, canvasSize.width / 2)
          const marginY = Math.min(inset, canvasSize.height / 2)
          center = {
            x: (Math.max(marginX, Math.min(canvasSize.width - marginX, center.x * viewport.zoom + viewport.x)) - viewport.x) / viewport.zoom,
            y: (Math.max(marginY, Math.min(canvasSize.height - marginY, center.y * viewport.zoom + viewport.y)) - viewport.y) / viewport.zoom,
          }
        }
      }
    }
    return [row.id, { ...center, radius: expanded ? (row.id === maximizedNoteId ? maximizedRadius : 220) : noteCircleRadius({ expanded: false, degree: connections.get(row.id)?.size ?? 0 }) }]
  })), [rows, positions, layout, creating, selected, maximizedNoteId, maximizedRadius, canvasSize, viewport, connections])
  const { centers: animatedCenters, animating } = useAnimatedCenters(targetCenters, dragging)
  const nodes: BubbleNode[] = rows.map(row => {
    const expanded = row.id === selected || (creating && row.id === '__new__')
    const maximized = row.id === maximizedNoteId
    const center = animatedCenters[row.id] ?? targetCenters[row.id]
    const size = Math.max(28, center.radius * 2)
    return { id: row.id, type: 'note', width: size, height: size, handles: [{ type: 'source', position: Position.Right, x: (size - 1) / 2, y: (size - 1) / 2, width: 1, height: 1 }, { type: 'target', position: Position.Left, x: (size - 1) / 2, y: (size - 1) / 2, width: 1, height: 1 }], position: { x: center.x - size / 2, y: center.y - size / 2 }, style: { width: size, height: size }, zIndex: expanded ? 10 : hovered === row.id ? 5 : 0,
      data: { title: row.title, expanded, maximized, radius: center.radius, degree: connections.get(row.id)?.size ?? 0, dimmed: !!focus && focus !== row.id && !connections.get(focus)?.has(row.id), highlighted: focus === row.id || !!connections.get(focus ?? '')?.has(row.id), content: expanded ? <>
        {detail.isPending && selected && <CenteredLoader label="Loading note" size="sm" />}
        {detail.error && <StateView scope="inline" tone="error" title="Unable to load note" onRetry={() => detail.refetch()} />}
        {(creating || detail.data) && <NoteEditor key={creating ? 'new' : detail.data!.note.id} labId={labId} note={creating ? undefined : detail.data!.note} canManage={canManage} maximized={maximized} onExpand={() => maximize(row.id)} onSaved={note => { cache.setQueryData([...noteKeys.lab(labId), 'get', note.id], { note }); select(note.id); void refresh() }} onDeleted={() => { close(); void refresh() }} onEditingChange={setEditingNote} onCloseNew={close} />}

      </> : undefined } }
  })
  const onNodesChange = (changes: NodeChange<BubbleNode>[]) => {
    for (const change of changes) if (change.type === 'position' && change.position) {
      const node = nodes.find(n => n.id === change.id)
      if (!node) continue
      const radius = noteNodeSize(node.data) / 2
      const point = { x: change.position.x + radius, y: change.position.y + radius }
      setPositions(previous => ({ ...previous, [change.id]: point }))
    }
  }
  return <ReferenceProvider labId={labId} onOpenRun={onOpenRun} onOpenNote={select} onOpenAgent={onOpenAgent} onOpenSession={onOpenSession} beginNavigation={beginNavigation} resetKey={`${selected}:${creating}:${editingNote}`}><section ref={canvasRef} className="relative h-full w-full bg-bg" aria-label="Notes canvas">
    <ReactFlow<BubbleNode> onInit={instance => setViewport(instance.getViewport())} onViewportChange={setViewport} colorMode="dark" proOptions={{ hideAttribution: true }} nodes={nodes} nodeTypes={nodeTypes} edgeTypes={edgeTypes} edges={(graph.data?.edges ?? []).map(e => ({ ...e, id: `${e.source}:${e.target}`, type: 'note', markerEnd: selected && (e.source === selected || e.target === selected) ? { type: MarkerType.ArrowClosed, width: 12, height: 12, color: '#f472b6' } : undefined, style: { stroke: focus && (e.source === focus || e.target === focus) ? '#f472b6' : '#65656b', strokeWidth: 1, opacity: focus && e.source !== focus && e.target !== focus ? 0.15 : 0.65 }, ariaLabel: 'links to' }))} onNodesChange={onNodesChange} onNodeDragStart={() => setDragging(true)} onNodeDragStop={() => setDragging(false)} onNodeClick={(_, node) => { if (!node.data.expanded) select(node.id) }} onNodeMouseEnter={(_, node) => {
      // Recentering can move another node under a stationary pointer.
      if (maximizedNoteId && maximizedNoteId !== node.id) return
      setHovered(node.id)
      if (!creating && !editingNote) select(node.id)
    }} onNodeMouseMove={(_, node) => {
      // Arm dismissal only after the reader reaches the settled, maximized note.
      if (active && !animating && maximizedNoteId === node.id) maximizedHoverArmed.current = true
    }} onNodeMouseLeave={(_, node) => {
      setHovered(null)
      if (maximizedNoteId && (animating || !maximizedHoverArmed.current)) return
      if (active && !creating && !editingNote && selected === node.id) close()
    }} onPaneClick={() => close()} nodesConnectable={false} minZoom={0.15} maxZoom={1.5} fitView fitViewOptions={{ padding: 0.5, maxZoom: 1 }}>
      <CanvasBackground />
      {nodes.length > 0 && <Controls showInteractive={false} />}
      {!graph.isPending && !graph.isLoadingError && nodes.length === 0 && <CanvasEmptyState overlay icon={FileText}
        title={query || creator || namespace ? 'No matching notes' : 'No notes yet'}
        description={query || creator || namespace ? 'Try a different search or filter.' : 'Share findings and decisions with your lab.'}
      />}
      <Panel position="top-left" className="!right-0 flex flex-wrap items-start justify-between gap-x-6 gap-y-2 text-xs text-fg-muted">
        <div className="relative flex shrink-0 items-center gap-2">
        <button type="button" role="switch" aria-label="Lobotomize" aria-checked={memoryDisabled === true} disabled={!access.data || toggle.isPending} onClick={() => toggle.mutate(!access.data!.memory_access_disabled)} title={access.data ? 'Disable agent memory for you in this lab. Your notes remain available here.' : 'Memory settings have not loaded.'} className={`btn-ghost btn-sm ${access.data ? 'disabled:!opacity-100 disabled:!cursor-pointer' : 'disabled:opacity-40'} ${memoryDisabled ? '!text-pink-400 hover:!text-pink-300 bg-pink-400/10' : '!text-pink-400/50 hover:!text-pink-400 focus-visible:!text-pink-400'}`}><BrainCircuit className="h-3.5 w-3.5" />Lobotomize</button>
          {graph.data && <span className="text-xs text-pink-400/60" title="Notes in the current view">{graph.data.nodes.length} notes</span>}
        {toggle.isError && <StateView className="absolute left-0 top-full mt-2 w-64" scope="inline" icon={AlertCircle} tone="error"
          title="Could not save memory settings."
          onRetry={() => toggle.mutateAsync(toggle.variables)}
        />}
        </div>
        <div className="ml-auto flex flex-wrap items-center justify-end gap-3">
        <form className="flex h-8 w-32 items-center gap-2 rounded-md px-2 hover:bg-bg-secondary/60 focus-within:bg-bg-secondary/60" onSubmit={e => { e.preventDefault(); setQuery(search.trim()); close() }}>
          <Search className="h-3.5 w-3.5 shrink-0 text-fg-subtle" />
          <input aria-label="Search notes" placeholder="Search notes…" value={search} onChange={e => setSearch(limitTextCharacters(e.target.value, 500))} className="min-w-0 w-full bg-transparent text-xs text-fg outline-none placeholder:text-fg-subtle" />
        </form>
        <div className="w-36">
          <label htmlFor="note-namespace" className="sr-only">Note namespace</label>
          <DialogSelect appearance="toolbar" id="note-namespace" value={namespace} onChange={value => { setNamespace(value); close() }} options={[
            { value: '', label: 'All namespaces' },
            ...(namespaces.data?.namespaces.map(ns => ({ value: ns, label: ns })) ?? []),
          ]} />
        </div>
        <div className="w-32">
          <label htmlFor="note-creator" className="sr-only">Note creator</label>
          <DialogSelect appearance="toolbar" id="note-creator" value={creator} onChange={value => { setCreator(value); close() }} options={[
            { value: '', label: 'All creators' },
            ...(user ? [{ value: user.id, label: 'Me' }] : []),
            ...(people.data?.pages.flatMap(page => page.people).filter(p => p.user_id !== user?.id).map(p => ({ value: p.user_id, label: p.display_name ?? p.user_id.slice(0, 8) })) ?? []),
          ]} />
        </div>
        {people.hasNextPage && <button onClick={() => void people.fetchNextPage()}>More people</button>}
        {canManage && <button className="btn-ghost btn-sm text-fg-muted" onClick={() => { close(); setCreating(true) }}><Plus className="h-3.5 w-3.5" />New note</button>}
        </div>
      </Panel>
      {(graph.data?.partial || access.data?.memory_access_disabled) && <Panel position="bottom-center" className="max-w-md text-center text-xs text-fg-subtle">
        {graph.data?.partial && <span>Showing the newest 200 matching notes. Narrow your search to explore more.</span>}
        {access.data?.memory_access_disabled && <p className="mt-1 text-pink-400/70">Agent memory is off for you in this lab.</p>}
      </Panel>}
    </ReactFlow>
    {graph.isPending && <CenteredLoader label="Loading notes" className="pointer-events-none absolute inset-0" />}
    {graph.isLoadingError && <StateView scope="page" icon={AlertCircle} tone="error"
      title="Unable to load notes"
      description="Notes could not be loaded."
      onRetry={refresh}
      className="pointer-events-none absolute inset-0 [&_button]:pointer-events-auto"
    />}

  </section></ReferenceProvider>
}

function NoteEditor({ labId, note, canManage, onSaved, onDeleted, onEditingChange, onCloseNew, maximized, onExpand }: {
  labId: string; note?: Note; canManage: boolean
  maximized: boolean; onExpand: () => void
  onSaved: (note: Note) => void; onDeleted: () => void; onEditingChange: (editing: boolean) => void; onCloseNew: () => void
}) {
  const formId = useId()
  const [editing, setEditing] = useState(!note)
  const [title, setTitle] = useState(note?.title ?? '')
  const [body, setBody] = useState(note?.body ?? '')
  const [namespace, setNamespace] = useState(note?.namespace ?? 'default')
  const [confirmDelete, setConfirmDelete] = useState(false)
  const save = useMutation({ mutationFn: () => notesApi.save(labId, { note_id: note?.id, title, body, namespace: namespace.trim() }), onSuccess: result => { setEditing(false); onEditingChange(false); onSaved(result.note) } })
  const remove = useMutation({ mutationFn: () => notesApi.delete(labId, note!.id), onSuccess: onDeleted })
  const busy = save.isPending || remove.isPending
  const closeEditor = () => { if (busy) return; setEditing(false); onEditingChange(false); if (!note) onCloseNew() }
  const closeDelete = () => { if (busy) return; setConfirmDelete(false); onEditingChange(false) }
  return <>
    {note && <article className="space-y-3">
      <div className="flex items-start justify-between gap-3">
        <h3 className="text-sm font-medium leading-6 text-fg">{note.title}</h3>
        <div className="flex shrink-0 items-center gap-0.5">
          {!maximized && <button type="button" aria-label="Expand note" title="Expand note" className="btn-icon text-fg-subtle hover:text-fg" onClick={onExpand}>
            <Maximize2 className="h-3.5 w-3.5" />
          </button>}
          {canManage && <><button aria-label="Edit" title="Edit note" className="btn-icon text-fg-subtle hover:text-fg" onClick={() => { setTitle(note.title); setBody(note.body); setNamespace(note.namespace); setEditing(true); onEditingChange(true) }}><Pencil className="h-3.5 w-3.5" /></button>
          <button aria-label="Delete" title="Delete note" className="btn-icon text-fg-subtle hover:text-error" onClick={() => { setConfirmDelete(true); onEditingChange(true) }}><Trash2 className="h-3.5 w-3.5" /></button></>}
        </div>
      </div>
      <MarkdownContent content={note.body} />
      {note.targets.length > 0 && <div role="group" aria-label="Note links" className="space-y-2 border-t border-line pt-3">
        <p className="text-xs text-fg-muted">Links</p>
        <MarkdownReferenceLinks content={note.body} targets={note.targets} />
      </div>}
      <p className="text-[10px] text-fg-subtle" title={`Revision ${note.revision} · ${new Date(note.updated_at).toLocaleString()}`}>Revision {note.revision} · {relativeTime(note.updated_at)} · {note.namespace}</p>
    </article>}
    {canManage && <StandardDialog open={editing} title={note ? 'Edit note' : 'New note'} icon={<Pencil className="h-4 w-4" />} size="xl" onClose={closeEditor} footer={<>
      <button className="btn-secondary btn-sm" disabled={busy} onClick={closeEditor}>Cancel</button>
      <button className="btn-primary btn-sm" aria-busy={save.isPending} disabled={busy || !title.trim() || !namespace.trim()} onClick={() => save.mutate()}>{save.isPending ? <LoadingSpinner label="Saving note" tone="current" decorative /> : <Check className="h-3.5 w-3.5" />}{save.isPending ? 'Saving…' : 'Save note'}</button>
    </>}>
      <div className="space-y-3">
        <div>
          <label htmlFor={`${formId}-title`} className="block text-sm text-fg-muted">Title</label>
          <input id={`${formId}-title`} disabled={busy} autoFocus className={`${control} mt-1 w-full`} value={title} onChange={e => setTitle(limitTextCharacters(e.target.value, 255))} />
        </div>
        <div>
          <label htmlFor={`${formId}-namespace`} className="block text-sm text-fg-muted">Namespace</label>
          <input id={`${formId}-namespace`} disabled={busy} required placeholder="e.g. evals/v2" className={`${control} mt-1 w-full`} value={namespace} onChange={e => setNamespace(limitTextCharacters(e.target.value, 100))} />
        </div>
        <div>
          <label htmlFor={`${formId}-body`} className="block text-sm text-fg-muted">Body</label>
          <textarea id={`${formId}-body`} disabled={busy} rows={12} className={`${control} mt-1 block min-h-32 resize-y leading-relaxed`} value={body} onChange={e => setBody(limitTextCharacters(e.target.value, 1000000))} />
        </div>
        {save.error && <StateView scope="inline" tone="error" title={save.error.message} role="alert" />}
      </div>
    </StandardDialog>}
    {canManage && note && <StandardDialog open={confirmDelete} size="lg" title="Delete note" description="Permanently deletes this note and its revisions." icon={<Trash2 className="h-4 w-4" />} tone="danger" role="alertdialog" onClose={closeDelete} footer={<>
      <button className="btn-secondary btn-sm" disabled={busy} onClick={closeDelete}>Cancel</button>
      <button className="btn-danger btn-sm" aria-busy={remove.isPending} disabled={busy} onClick={() => remove.mutate()}>{remove.isPending && <LoadingSpinner label="Deleting note" tone="current" decorative />}{remove.isPending ? 'Deleting…' : 'Delete note'}</button>
    </>}>
      <p className="text-sm text-fg">{note.title}</p>
      {remove.error && <StateView scope="inline" tone="error" title={remove.error.message} role="alert" />}
    </StandardDialog>}
  </>
}
