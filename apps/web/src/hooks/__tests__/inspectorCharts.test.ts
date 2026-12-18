import { describe, expect, it, vi } from 'vitest'

import chartsSource from '@athena/inspector-assets/lib/charts.js?raw'

type ChartState = {
  xMin: number
  xMax: number
  xLabel: string
  xTicks: number[]
  toX: (coordinate: number) => number
  allSeries: Array<{ runId: string; coordinates: number[]; values: number[] }>
}

function renderChart(series: unknown[], extra: Record<string, unknown> = {}) {
  const paths: Array<{ color: string; points: number[][] }> = []
  let points: number[][] = []
  const canvas = {
    width: 0,
    height: 0,
    style: {},
    parentElement: { getBoundingClientRect: () => ({ width: 700, height: 300 }) },
    getContext: () => ctx,
    _chartState: null as ChartState | null,
  }
  const ctx = {
    canvas,
    strokeStyle: '',
    scale: vi.fn(),
    clearRect: vi.fn(),
    beginPath: () => { points = [] },
    moveTo: (x: number, y: number) => { points.push([x, y]) },
    lineTo: (x: number, y: number) => { points.push([x, y]) },
    stroke: () => { paths.push({ color: ctx.strokeStyle, points }) },
    fillText: vi.fn(),
    fillRect: vi.fn(),
    fill: vi.fn(),
    arc: vi.fn(),
    save: vi.fn(),
    restore: vi.fn(),
    rect: vi.fn(),
    clip: vi.fn(),
    setLineDash: vi.fn(),
    closePath: vi.fn(),
    createLinearGradient: vi.fn(() => ({ addColorStop: vi.fn() })),
    measureText: (text: string) => ({ width: text.length * 6 }),
  }
  const effects: Array<() => void> = []
  const athena = {
    useRef: () => ({ current: canvas }),
    useState: () => [null, vi.fn()],
    useEffect: (effect: () => void) => effects.push(effect),
    html: vi.fn(),
  }
  const LineChart = new Function('window', 'athena', 'readTheme', 'useMetricSeries',
    `${chartsSource}\nreturn LineChart;`)(
    {
      devicePixelRatio: 1,
      ResizeObserver: class { observe() {} disconnect() {} },
      MutationObserver: class { observe() {} disconnect() {} },
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    }, athena, () => ({ grid: 'grid', font: 'monospace', tinySize: '10px', compactSize: '8px' }), () => [[], false],
  ) as (props: Record<string, unknown>) => void
  LineChart({ series, colors: ['red', 'blue', 'green'], ...extra })
  effects.forEach(effect => effect())
  return { canvas, ctx, state: canvas._chartState, paths: paths.filter(path => path.color !== 'grid') }
}

function series(runId: string, steps: number[]) {
  return { key: { run_id: runId, name: 'loss' }, points: steps.map((step, index) => ({ step, value: index + 1 })) }
}

describe('shared inspector LineChart coordinates', () => {
  it('supports unframed metric plots with a fixed scale and area fill', () => {
    const chart = renderChart([{ name: 'Loss', points: [{step: 0, value: 1}, {step: 12000, value: 0.1}] }], {
      showLegend: false, fill: true, yDomain: [0, 1], xTicks: [0, 4000, 8000, 12000], xLabel: '',
    })
    expect(chart.state?.xTicks).toEqual([0, 4000, 8000, 12000])
    expect(chart.paths[0].points).toEqual([[50, 8], [680, 252.8]])
    expect(chart.ctx.clip).toHaveBeenCalledOnce()
    expect(chart.ctx.fill).toHaveBeenCalledTimes(2)
    expect(chart.ctx.fillText.mock.calls.some(([text]) => text === 'Loss')).toBe(false)
  })

  it('rejects a degenerate fixed scale rather than drawing invalid coordinates', () => {
    expect(() => renderChart([series('a', [0, 1])], { yDomain: [1, 1] })).toThrow('increasing finite numbers')
  })

  it('keeps normalized quarter-step ticks and anchors area shading to the series', () => {
    const chart = renderChart([{points: [{step: 0, value: 0.8}, {step: 12000, value: 0.1}]}], {
      showLegend: false, fill: true, yDomain: [0, 1], yTicks: [0, 0.25, 0.5, 0.75, 1], yTickFormat: (v: number) => v.toFixed(2), xLabel: '',
    })
    expect(chart.ctx.fillText.mock.calls.filter(([text]) => ['0.00', '0.25', '0.50', '0.75', '1.00'].includes(text)))
      .toHaveLength(5)
    const gradient = chart.ctx.createLinearGradient.mock.calls[0]
    expect(gradient[1]).toBeCloseTo(62.4)
    expect(gradient[3]).toBe(280)
    expect(chart.ctx.setLineDash).toHaveBeenNthCalledWith(1, [2, 5])
    expect(chart.ctx.setLineDash).toHaveBeenLastCalledWith([])
  })

  it('retains the sample-index explanation when a metric heading hides the step label', () => {
    const chart = renderChart([{values: [1, 2, 3]}], {xLabel: '', showLegend: false})
    expect(chart.ctx.fillText.mock.calls.some(([text]) => text === 'Sample index')).toBe(true)
  })

  it('plots simultaneous runs and irregular intervals against one numeric step domain', () => {
    const chart = renderChart([
      series('short', [0, 100, 200]),
      series('long', [0, 1000, 2000]),
      series('irregular', [0, 10, 1000]),
    ])
    expect(chart.state).toMatchObject({ xMin: 0, xMax: 2000, xLabel: 'Step' })
    expect(chart.paths.map(path => path.points.map(point => point[0])))
      .toEqual([[50, 81.5, 113], [50, 365, 680], [50, 53.15, 365]])
    expect(chart.paths.map(path => path.color)).toEqual(['red', 'blue', 'green'])
    expect(chart.state?.allSeries.map(entry => entry.runId)).toEqual(['short', 'long', 'irregular'])
    expect(chart.state?.xTicks).toEqual([0, 200, 400, 600, 800, 1000, 1200, 1400, 1600, 1800, 2000])
    expect(chart.ctx.fillText).toHaveBeenCalledWith('1000', 365, 272)
    expect(chart.ctx.fillText).toHaveBeenCalledWith('Step', 365, 296)
  })

  it('smooths values without changing coordinates or supplied restart order', () => {
    const input = [series('a', [20, 20, 5, 100]), series('b', [50, 60])]
    const raw = renderChart(input)
    const smooth = renderChart(input, { smoothing: 0.5 })
    expect(smooth.state?.allSeries[0].values).toEqual([1, 1.5, 2.25, 3.125])
    expect(smooth.state?.allSeries[0].coordinates).toEqual([20, 20, 5, 100])
    expect(smooth.paths.map(path => path.points.map(point => point[0])))
      .toEqual(raw.paths.map(path => path.points.map(point => point[0])))
    expect(smooth.state).toMatchObject({ xMin: 5, xMax: 100 })
  })

  it.each([
    [{ values: [4, 5, 6] }],
    [{ points: [{ step: 10, value: 4 }, { step: null, value: 5 }] }],
    [series('stepped', [100, 200]), { values: [4, 5] }],
    [{ points: [{ step: 10, value: 4 }, { value: 5 }] }],
  ])('uses an honestly labeled index axis for all series when steps are missing: %j', (...input) => {
    const chart = renderChart(input, { xLabel: 'Step' })
    expect(chart.state?.xLabel).toBe('Sample index')
    chart.state?.allSeries.forEach(entry => {
      expect(entry.coordinates).toEqual(entry.values.map((_, index) => index))
    })
    expect(chart.ctx.fillText.mock.calls.some(([text]) => text === 'Step')).toBe(false)
  })

  it('clears empty data and renders a single point at its actual coordinate', () => {
    const empty = renderChart([series('empty', [])])
    expect(empty.ctx.clearRect).toHaveBeenCalled()
    expect(empty.state).toBeNull()
    const single = renderChart([series('single', [123])])
    expect(single.state).toMatchObject({ xMin: 122.5, xMax: 123.5, xLabel: 'Step' })
    expect(single.state?.toX(123)).toBe(365)
    expect(single.ctx.arc).toHaveBeenCalledWith(365, expect.any(Number), 3, 0, Math.PI * 2)
  })
})

describe('shared chart label spacing', () => {
  const axes = new Function('readTheme', `${chartsSource}\nreturn {drawYAxis, drawXAxis};`)(() => ({
    font: 'sans-serif', tinySize: '11px', compactSize: '9px',
  })) as {
    drawYAxis: (ctx: unknown, pad: unknown, height: number, ticks: number[], scale: (value: number) => number, options?: {minGap: number}) => void
    drawXAxis: (ctx: unknown, pad: unknown, width: number, height: number, ticks: number[], scale: (index: number) => number, label: string, options?: {minGap: number}) => void
  }

  it.each([24, 48, 92, 245])('keeps Y labels separated in a %dpx plot', height => {
    const ctx = { fillText: vi.fn() }
    axes.drawYAxis(ctx, { left: 30 }, height, [0, 0.2, 0.4, 0.6, 0.8, 1], value => height * (1 - value), {minGap: 8})
    const positions = ctx.fillText.mock.calls.map(([, , y]) => y as number)
    expect(positions[0]).toBe(height)
    expect(positions.at(-1)).toBe(0)
    positions.slice(1).forEach((y, i) => expect(Math.abs(y - positions[i])).toBeGreaterThanOrEqual(17))
  })

  it('does not duplicate or overlap X labels at compact widths', () => {
    const ctx = { fillText: vi.fn(), measureText: (text: string) => ({width: text.length * 6}) }
    axes.drawXAxis(ctx, { left: 30, right: 8, bottom: 20 }, 150, 92, [0, 4000, 8000, 12000], index => 30 + index * 34, '', {minGap: 8})
    const labels = ctx.fillText.mock.calls
    expect(new Set(labels.map(([text]) => text)).size).toBe(labels.length)
    labels.slice(1).forEach(([text, x], i) => {
      const [previous, previousX] = labels[i]
      expect(x - String(text).length * 3 - (previousX + String(previous).length * 3)).toBeGreaterThanOrEqual(8)
    })
  })
})
