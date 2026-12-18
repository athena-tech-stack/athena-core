import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import { runColorForNumber } from '@/constants/runColors'
import type { Attachment } from '@/types/attachments'
import AttachmentCard from '../AttachmentCard'

describe('AttachmentCard', () => {
  it('uses the canonical workflow and node colors without visible type labels', () => {
    const workflow: Attachment = {
      type: 'workflow',
      attachmentId: 'attachment-1',
      workflowKey: 'workflows/train.py:train',
      workflowName: 'Train',
      nodeCount: 2,
    }
    const node: Attachment = {
      type: 'node',
      attachmentId: 'attachment-1',
      workflowKey: 'workflows/train.py:train',
      nodeId: 'fit',
      label: 'Fit',
      blockKey: 'blocks/fit.py:fit',
    }

    const { rerender } = render(<AttachmentCard attachment={workflow} />)
    expect(screen.getByLabelText('workflow attachment')).toHaveClass('text-athena-400')
    expect(screen.queryByText('WORKFLOW')).not.toBeInTheDocument()

    rerender(<AttachmentCard attachment={node} />)
    expect(screen.getByLabelText('node attachment')).toHaveClass('text-emerald-400')
    expect(screen.queryByText('NODE')).not.toBeInTheDocument()
  })

  it('uses the run identity color', () => {
    const run: Attachment = {
      type: 'run',
      runId: 'run-7',
      runNumber: 7,
      runName: 'baseline',
    }

    render(<AttachmentCard attachment={run} />)

    expect(screen.getByLabelText('run attachment')).toHaveStyle({
      color: runColorForNumber(7),
    })
  })
})
