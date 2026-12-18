import { describe, expect, it } from 'vitest'

import {
  buildInspectorTabUrl,
  parseInspectorTabRunIds,
} from '@/utils/inspectorTabUrl'

describe('inspectorTabUrl', () => {
  it('builds canonical attachment-backed standalone inspector URLs', () => {
    expect(
      buildInspectorTabUrl({
        labId: 'lab-1',
        inspectorId: 'runtime:1',
        runIds: [' run-1 ', 'run-2', 'run-1'],
        attachmentId: 'attachment-a',
      }),
    ).toBe(
      '/app/labs/lab-1/inspectors/runtime:1?runIds=run-1%2Crun-2&attachmentId=attachment-a',
    )
  })

  it('does not add an implicit source when no attachment is provided', () => {
    expect(
      buildInspectorTabUrl({
        labId: 'lab-1',
        inspectorId: 'runtime:1',
        runIds: ['run-1'],
        attachmentId: null,
      }),
    ).toBe(
      '/app/labs/lab-1/inspectors/runtime:1?runIds=run-1',
    )
  })

  it('parses canonical run id lists without preserving duplicates or blanks', () => {
    expect(parseInspectorTabRunIds('run-1, run-2,,run-1')).toEqual(['run-1', 'run-2'])
    expect(parseInspectorTabRunIds(null)).toEqual([])
  })
})
