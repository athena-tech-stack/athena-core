import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import type { Attachment } from '@/types/attachments'
import AttachmentBar from '../AttachmentBar'

const attachments: Attachment[] = [
  {
    type: 'pasted_content',
    content: 'alpha',
    preview: 'alpha',
    lineCount: 1,
    charCount: 5,
  },
  {
    type: 'pasted_content',
    content: 'beta',
    preview: 'beta',
    lineCount: 1,
    charCount: 4,
  },
  {
    type: 'pasted_content',
    content: 'gamma',
    preview: 'gamma',
    lineCount: 1,
    charCount: 5,
  },
  {
    type: 'pasted_content',
    content: 'delta',
    preview: 'delta',
    lineCount: 1,
    charCount: 5,
  },
  {
    type: 'pasted_content',
    content: 'epsilon',
    preview: 'epsilon',
    lineCount: 1,
    charCount: 7,
  },
]

describe('AttachmentBar', () => {
  it('collapses after three attachments and lets the hidden attachments be managed', () => {
    render(<AttachmentBar attachments={attachments} onRemove={vi.fn()} />)

    expect(screen.getAllByTitle('Remove attachment')).toHaveLength(3)
    expect(screen.getByRole('button', { name: '+2 more' })).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByText('"delta"')).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: '+2 more' }))

    expect(screen.getAllByTitle('Remove attachment')).toHaveLength(5)
    expect(screen.getByText('"delta"')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Show less' })).toHaveAttribute('aria-expanded', 'true')
  })
})
