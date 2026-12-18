import type { CSSProperties, ReactNode } from 'react'
import { X, FileText, Box, Play, Package, Workflow, Layers, Bot, Shield, Eye } from 'lucide-react'
import { runColorForNumber } from '@/constants/runColors'
import type { Attachment, AttachmentType } from '@/types/attachments'
import { attachmentDisplay } from '@/types/attachments'

interface AttachmentCardProps {
  attachment: Attachment
  onRemove?: () => void
}

// Presentation for each attachment category. The frontend owns icons and
// colors; attachmentDisplay() owns user-facing identity text.
type ReferenceCategory = AttachmentType | 'note' | 'session' | 'agent' | 'gate' | 'inspector'

const CATEGORY_ICON: Record<ReferenceCategory, ReactNode> = {
  gate: <Shield className="h-3.5 w-3.5" />,
  inspector: <Eye className="h-3.5 w-3.5" />,
  note: <FileText className="h-3.5 w-3.5" />,
  session: <Layers className="h-3.5 w-3.5" />,
  agent: <Bot className="h-3.5 w-3.5" />,
  pasted_content: <FileText className="h-3.5 w-3.5" />,
  node: <Box className="h-3.5 w-3.5" />,
  run_node: <Box className="h-3.5 w-3.5" />,
  run: <Play className="h-3.5 w-3.5" />,
  artifact: <Package className="h-3.5 w-3.5" />,
  workflow: <Workflow className="h-3.5 w-3.5" />,
}

const STATIC_CATEGORY_COLOR: Record<Exclude<ReferenceCategory, 'run'>, string> = {
  gate: 'text-orange-400',
  inspector: 'text-purple-400',
  note: 'text-pink-400',
  session: 'text-athena-400',
  agent: 'text-athena-400',
  pasted_content: 'text-blue-400',
  node: 'text-emerald-400',
  run_node: 'text-emerald-400',
  artifact: 'text-green-400',
  workflow: 'text-athena-400',
}

function referenceColor(category: ReferenceCategory, runNumber?: number, muted = false) {
  if (muted) return { className: 'text-fg-muted', style: undefined }
  return {
    className: category === 'run' ? (runNumber === undefined ? 'text-fg-subtle' : undefined) : STATIC_CATEGORY_COLOR[category],
    style: category === 'run' && runNumber !== undefined ? { color: runColorForNumber(runNumber) } : undefined,
  }
}

interface CardLayoutProps {
  icon: ReactNode
  iconLabel: string
  iconColor?: string
  iconStyle?: CSSProperties
  primary: string
  secondary?: string
  mono?: boolean
  muted?: boolean
  onRemove?: () => void
}

export function AttachmentPill({ icon, iconLabel, iconColor, iconStyle, primary, secondary, mono, muted, onRemove }: CardLayoutProps) {
  return (
    <span className="inline-flex min-w-0 max-w-[240px] items-center gap-1.5 rounded-md border border-line bg-bg-tertiary px-2 py-1">
      <span
        className={['inline-flex shrink-0 items-center', iconColor].filter(Boolean).join(' ')}
        style={iconStyle}
        role="img"
        aria-label={iconLabel}
      >
        {icon}
      </span>
      <span className={`text-xs ${muted ? 'text-fg-muted' : 'text-fg'} truncate ${mono ? 'font-mono' : 'font-medium'} leading-none`}>
        {primary}
      </span>
      {secondary && (
        <span className="text-[10px] text-fg-muted truncate leading-none">
          {secondary}
        </span>
      )}
      {onRemove && (
        <button
          onClick={onRemove}
          className="flex-shrink-0 text-fg-subtle hover:text-fg transition-colors ml-0.5"
          title="Remove attachment"
        >
          <X className="w-3 h-3" />
        </button>
      )}
    </span>
  )
}


/** Shared category presentation for agent attachments and canonical object references. */
export function TypedAttachmentPill({ category, runNumber, muted, ...props }: Omit<CardLayoutProps, 'icon' | 'iconColor' | 'iconStyle'> & { category: ReferenceCategory; runNumber?: number }) {
  const color = referenceColor(category, runNumber, muted)
  return <AttachmentPill {...props} muted={muted}
    icon={CATEGORY_ICON[category]}
    iconColor={color.className}
    iconStyle={color.style}
  />
}

/** Reference presentation that flows with the surrounding prose. */
export function TypedAttachmentText({ category, runNumber, muted, children, secondary }: { category: ReferenceCategory; runNumber?: number; muted?: boolean; children: ReactNode; secondary?: string }) {
  const color = referenceColor(category, runNumber, muted)
  return <span className={color.className} style={color.style}>
    <span aria-hidden="true" className="mr-1 inline-block align-[-0.125em] [&>svg]:h-[0.9em] [&>svg]:w-[0.9em]">{CATEGORY_ICON[category]}</span>
    <span className="underline-offset-2 group-hover/native-reference:underline">{children}</span>
    {secondary && <span className={`text-[0.85em] ${muted ? '' : 'text-fg-subtle'}`}> · {secondary}</span>}
  </span>
}

export default function AttachmentCard({ attachment, onRemove }: AttachmentCardProps) {
  const display = attachmentDisplay(attachment)
  return (
    <TypedAttachmentPill
      category={attachment.type}
      runNumber={attachment.type === 'run' ? attachment.runNumber : undefined}
      iconLabel={`${display.kind} attachment`}
      primary={display.primary}
      secondary={display.secondary}
      mono={display.mono}
      onRemove={onRemove}
    />
  )
}
