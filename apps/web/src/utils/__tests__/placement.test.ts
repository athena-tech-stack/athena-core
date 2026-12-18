import { describe, expect, it } from 'vitest'
import type { RunPlacementSummary } from '@/types'
import { formatPlacementTrail } from '../placement'

const placement: RunPlacementSummary = {
  compute_pool_name: 'default',
  compute_endpoint_name: 'gpu-box-1',
  execution_backend: 'docker',
  mixed: false,
}

describe('formatPlacementTrail', () => {
  it.each<[string, RunPlacementSummary | null, string | null]>([
    ['endpoint', placement, 'pool default ▸ gpu-box-1 ▸ docker'],
    ['process', { ...placement, execution_backend: 'process' }, 'pool default ▸ gpu-box-1'],
    ['mixed', { ...placement, mixed: true }, 'pool default · mixed'],
    ['mixed pools', { ...placement, compute_pool_name: null, mixed: true }, 'mixed'],
    ['no pool', { ...placement, compute_pool_name: null }, 'gpu-box-1 ▸ docker'],
    ['cache-only pool', { ...placement, compute_endpoint_name: null, execution_backend: null }, 'pool default'],
    ['backend only', { ...placement, compute_pool_name: null, compute_endpoint_name: null }, 'docker'],
    ['empty', { compute_pool_name: null, compute_endpoint_name: null, execution_backend: null, mixed: false }, null],
    ['absent', null, null],
  ])('formats %s', (_name, value, expected) => {
    expect(formatPlacementTrail(value)).toBe(expected)
  })
})
