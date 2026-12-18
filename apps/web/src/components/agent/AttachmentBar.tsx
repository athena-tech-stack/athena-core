import { useState } from 'react'
import AttachmentCard from './AttachmentCard'
import { attachmentIdentityKey, type Attachment } from '@/types/attachments'

const COLLAPSED_ATTACHMENT_COUNT = 3

interface AttachmentBarProps {
  attachments: Attachment[]
  onRemove: (attachment: Attachment) => void
}

export default function AttachmentBar({ attachments, onRemove }: AttachmentBarProps) {
  const [expanded, setExpanded] = useState(false)
  if (attachments.length === 0) return null

  const hasOverflow = attachments.length > COLLAPSED_ATTACHMENT_COUNT
  const visibleAttachments = expanded
    ? attachments
    : attachments.slice(0, COLLAPSED_ATTACHMENT_COUNT)
  const hiddenCount = attachments.length - visibleAttachments.length

  return (
    <div className="px-3 pt-2 pb-1.5 flex flex-wrap gap-1.5">
      {visibleAttachments.map(attachment => (
        <AttachmentCard
          key={attachmentIdentityKey(attachment)}
          attachment={attachment}
          onRemove={() => onRemove(attachment)}
        />
      ))}
      {hasOverflow ? (
        <button
          type="button"
          className="rounded-md border border-line bg-bg-tertiary px-2 py-1 text-xs text-fg-muted transition-colors hover:text-fg"
          aria-expanded={expanded}
          onClick={() => setExpanded((current) => !current)}
        >
          {expanded ? 'Show less' : `+${hiddenCount} more`}
        </button>
      ) : null}
    </div>
  )
}
