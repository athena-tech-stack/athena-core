import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import coreSource from '@athena/inspector-assets/lib/core.js?raw'
import bridgeSource from '@athena/inspector-assets/lib/bridge.js?raw'
import uiSource from '@athena/inspector-assets/lib/ui.js?raw'

type Props = Record<string, unknown>
type Core = { h: (component: unknown, props: Props) => unknown; render: (node: unknown, element: HTMLElement) => void }
let cleanup: () => void
const previews: Array<{ onload: (() => void) | null; onerror: (() => void) | null; src: string }> = []
beforeEach(() => {
  vi.useFakeTimers()
  previews.length = 0
  vi.stubGlobal('Image', class {
    onload = null
    onerror = null
    src = ''
    constructor() { previews.push(this) }
  })
  vi.stubGlobal('URL', { createObjectURL: vi.fn(() => 'blob:frame-' + previews.length), revokeObjectURL: vi.fn() })
})
afterEach(() => { cleanup?.(); vi.useRealTimers(); vi.unstubAllGlobals() })
const flush = () => vi.advanceTimersByTimeAsync(250)
function mount() {
  const frame = { athena: {} as Core }
  new Function('window', coreSource)(frame)
  const Figure = new Function('athena', 'THEME', bridgeSource + '\n' + uiSource + '\nreturn ArtifactFigure;')(frame.athena, {})
  const pending = new Map<string, { resolve: (data: unknown) => void; reject: (error: Error) => void }>()
  const bridge = {
    on: vi.fn(),
    off: vi.fn(),
    fetchArtifact: vi.fn((id: string) => new Promise((resolve, reject) => { pending.set(id, { resolve, reject }) })),
    reportError: vi.fn(),
  }
  const element = document.createElement('div')
  document.body.append(element)
  const render = (id: string, scopeKey = 'run-A:permeability') => frame.athena.render(frame.athena.h(Figure, {
    bridge, scopeKey, artifact: id ? { id } : undefined, caption: id,
  }), element)
  cleanup = () => { frame.athena.render(null, element); element.remove() }
  async function deliver(id: string) {
    pending.get(id)!.resolve({ artifact: { id, mime_type: 'image/png' }, data: new ArrayBuffer(3) })
    await flush()
  }
  async function decoded(id: string) { await deliver(id); previews.at(-1)!.onload!(); await flush() }
  return { render, element, bridge, pending, deliver, decoded }
}

it('retains a labeled previous frame until the replacement decodes, then releases it', async () => {
  const view = mount()
  view.render('first'); await flush(); await view.decoded('first')
  expect(view.element.querySelector('img')?.src).toBe('blob:frame-0')
  view.render('second'); await flush()
  expect(view.element.textContent).toContain('previous data shown')
  expect(view.element.querySelector('img')?.dataset.previous).toBe('true')
  await view.deliver('second')
  expect(view.element.querySelector('img')?.src).toBe('blob:frame-0')
  previews.at(-1)!.onload!(); await flush()
  expect(view.element.querySelector('img')?.src).toBe('blob:frame-1')
  expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:frame-0')
  cleanup(); await flush()
  expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:frame-1')
})

it('clears frames immediately across run/view scopes and ignores late image completion', async () => {
  const view = mount()
  view.render('first'); await flush(); await view.decoded('first')
  view.render('second'); await flush(); await view.deliver('second')
  const late = previews.at(-1)!.onload!
  view.render('third', 'run-B:plume')
  expect(view.element.querySelector('img')).toBeNull()
  late(); await flush()
  expect(view.element.querySelector('img')).toBeNull()
  expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:frame-0')
  expect(URL.revokeObjectURL).toHaveBeenCalledWith('blob:frame-1')
})

it('shows fetch and decode failures explicitly without presenting the previous frame as current', async () => {
  const view = mount()
  view.render('first'); await flush(); await view.decoded('first')
  view.render('broken'); await flush()
  view.pending.get('broken')!.reject(new Error('Access denied')); await flush()
  expect(view.element.querySelector('[role="status"] details')?.textContent).toContain('Access denied')
  view.render('invalid'); await flush(); await view.deliver('invalid')
  previews.at(-1)!.onerror!(); await flush()
  expect(view.element.querySelector('[role="status"] details')?.textContent).toContain('Could not decode selected image')
  expect(view.element.querySelector('img')?.dataset.previous).toBe('true')
})
