import { describe, expect, it, vi } from 'vitest'

import chartsSource from '@athena/inspector-assets/lib/charts.js?raw'

type ChartName = 'LineChart' | 'BarChart' | 'ScatterPlot' | 'Heatmap' | 'SparkLine'
type Cleanup = () => void

const chartData: Record<ChartName, Record<string, unknown>> = {
  LineChart: { series: [{ values: [1, 2, 3] }], colors: ['red'] },
  BarChart: { labels: ['A', 'B', 'C'], values: [1, 2, 3] },
  ScatterPlot: { points: [{ x: 1, y: 2 }, { x: 3, y: 4 }] },
  Heatmap: { matrix: [[1, 0.5], [0.5, 1]], rowLabels: ['A', 'B'], colLabels: ['A', 'B'] },
  SparkLine: { values: [1, 2, 3] },
}

function mountChart(name: ChartName, props: Record<string, unknown> = {}) {
  let bounds = { width: 900, height: 600 }
  let notifyResize: Cleanup = () => {}
  let notifyTheme: Cleanup = () => {}
  const theme = { seriesColors: ['red'], accent: 'gold', grid: 'grid', font: 'monospace', tinySize: '10px', compactSize: '8px' }
  let nextFrame = 0
  const frames = new Map<number, Cleanup>()
  const listeners = new Map<string, Cleanup>()
  const observe = vi.fn()
  const disconnect = vi.fn()
  const parent = {
    getBoundingClientRect: () => bounds,
    get offsetWidth() { return bounds.width },
  }
  const canvas = {
    width: 0,
    height: 0,
    style: {} as Record<string, string>,
    parentElement: parent,
    getContext: () => ctx,
  }
  const ctx = {
    canvas,
    scale: vi.fn(),
    clearRect: vi.fn(),
    beginPath: vi.fn(),
    moveTo: vi.fn(),
    lineTo: vi.fn(),
    stroke: vi.fn(),
    fillText: vi.fn(),
    fillRect: vi.fn(),
    fill: vi.fn(),
    arc: vi.fn(),
    arcTo: vi.fn(),
    closePath: vi.fn(),
    save: vi.fn(),
    restore: vi.fn(),
    translate: vi.fn(),
    rotate: vi.fn(),
    measureText: (text: string) => ({ width: text.length * 6 }),
  }
  const browser = {
    devicePixelRatio: 1,
    ResizeObserver: class {
      constructor(callback: Cleanup) { notifyResize = callback }
      observe = observe
      disconnect = disconnect
    },
    MutationObserver: class {
      constructor(callback: Cleanup) { notifyTheme = callback }
      observe() {}
      disconnect() {}
    },
    requestAnimationFrame: (callback: Cleanup) => {
      frames.set(++nextFrame, callback)
      return nextFrame
    },
    cancelAnimationFrame: (id: number) => { frames.delete(id) },
    addEventListener: (event: string, callback: Cleanup) => { listeners.set(event, callback) },
    removeEventListener: (event: string) => { listeners.delete(event) },
  }
  const effects: Array<() => Cleanup | void> = []
  const athena = {
    useRef: () => ({ current: canvas }),
    useState: () => [null, vi.fn()],
    useEffect: (effect: () => Cleanup | void) => effects.push(effect),
    html: vi.fn(),
  }
  const components = new Function('window', 'athena', 'readTheme', 'useMetricSeries',
    `${chartsSource}\nreturn {LineChart, BarChart, ScatterPlot, Heatmap, SparkLine};`)(
    browser,
    athena,
    () => theme,
    () => [[], false],
  ) as Record<ChartName, (props: Record<string, unknown>) => void>
  components[name]({ ...chartData[name], ...props })
  const cleanups = effects.map(effect => effect())
  return {
    canvas, ctx, browser, frames, listeners, observe, disconnect, parent, theme, notifyTheme,
    resize(width: number, height: number) {
      bounds = { width, height }
      notifyResize()
    },
    flushFrames() {
      const pending = [...frames.values()]
      frames.clear()
      pending.forEach(callback => callback())
    },
    unmount() { cleanups.forEach(cleanup => cleanup?.()) },
  }
}

describe('shared inspector chart resizing', () => {
  it.each(Object.keys(chartData) as ChartName[])('%s redraws when its parent resizes without new data', (name) => {
    const chart = mountChart(name)
    expect(chart.observe).toHaveBeenCalledWith(chart.parent)
    expect(chart.canvas.width).toBe(900)
    chart.resize(450, 300)
    chart.flushFrames()
    expect(chart.canvas.width).toBe(450)
    expect(chart.canvas.style.width).toBe('450px')
    expect(chart.canvas.height).toBe(name === 'SparkLine' ? 24 : 300)
    expect(chart.ctx.scale).toHaveBeenCalledTimes(2)

    chart.browser.devicePixelRatio = 2
    chart.listeners.get('resize')?.()
    chart.flushFrames()
    expect(chart.canvas.width).toBe(900)
    expect(chart.canvas.style.width).toBe('450px')
    expect(chart.canvas.height).toBe(name === 'SparkLine' ? 48 : 600)
    expect(chart.ctx.scale).toHaveBeenLastCalledWith(2, 2)
  })

  it('combines rapid size changes and stops drawing after unmount', () => {
    const chart = mountChart('BarChart')
    chart.resize(600, 400)
    chart.resize(450, 300)
    expect(chart.frames.size).toBe(1)
    chart.flushFrames()
    expect(chart.canvas.width).toBe(450)
    expect(chart.ctx.scale).toHaveBeenCalledTimes(2)

    chart.resize(450, 300)
    chart.flushFrames()
    expect(chart.ctx.scale).toHaveBeenCalledTimes(2)

    chart.resize(300, 200)
    chart.unmount()
    chart.flushFrames()
    expect(chart.disconnect).toHaveBeenCalledOnce()
    expect(chart.listeners.size).toBe(0)
    expect(chart.frames.size).toBe(0)
    expect(chart.canvas.width).toBe(450)
  })

  it.each(Object.keys(chartData) as ChartName[])('%s redraws after a scoped theme change without resizing', name => {
    const chart = mountChart(name)
    const draws = chart.ctx.scale.mock.calls.length
    chart.theme.accent = 'purple'
    chart.notifyTheme()
    chart.flushFrames()
    expect(chart.canvas.width).toBe(900)
    expect(chart.ctx.scale).toHaveBeenCalledTimes(draws + 1)
    chart.unmount()
  })

  it('preserves an explicitly sized sparkline as its parent changes', () => {
    const chart = mountChart('SparkLine', { width: 120, height: 44 })
    chart.resize(450, 300)
    chart.flushFrames()
    expect(chart.canvas.width).toBe(120)
    expect(chart.canvas.height).toBe(44)
  })
})
