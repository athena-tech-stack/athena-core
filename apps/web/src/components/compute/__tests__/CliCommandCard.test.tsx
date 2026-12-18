import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { CliCommandCard, type CommandSegment } from '../../CliCommandCard'

const SEGMENTS: CommandSegment[] = [
  { text: 'athena', tone: 'cmd' },
  { text: ' runner start ', tone: 'plain' },
  { text: '--lab ', tone: 'flag' },
  { text: 'demo-lab', tone: 'value' },
]

describe('CliCommandCard', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('renders all segments as the full command text', () => {
    const { container } = render(<CliCommandCard segments={SEGMENTS} />)
    expect(container.querySelector('pre code')?.textContent).toBe(
      'athena runner start --lab demo-lab',
    )
    expect(screen.getByText('terminal')).toBeInTheDocument()
  })

  it('copies the derived command to the clipboard', () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', {
      value: { writeText },
      configurable: true,
    })

    render(<CliCommandCard segments={SEGMENTS} />)
    fireEvent.click(screen.getByTitle('Copy to clipboard'))

    expect(writeText).toHaveBeenCalledWith('athena runner start --lab demo-lab')
  })
})
