import { Plus } from 'lucide-react'

interface SessionAddTileProps {
  onCreateSession?: (() => void) | undefined
}

interface HomePanelAddTileProps {
  label: string
  onClick?: (() => void) | undefined
}

function HomePanelAddTileContent({ label }: { label: string }) {
  return (
    <>
      <div aria-hidden className="h-[15px]" />
      <div aria-hidden className="mt-1 h-4" />
      <span className="absolute inset-0 flex min-w-0 items-center justify-center gap-2 px-2.5 py-2">
        <Plus className="h-3.5 w-3.5 shrink-0" />
        <span className="font-mono">{label}</span>
      </span>
    </>
  )
}

export function HomePanelAddTile({
  label,
  onClick,
}: HomePanelAddTileProps) {
  return (
    <button
      type="button"
      onClick={onClick}
      className="relative cursor-pointer rounded-md border border-dashed border-line bg-bg/50 px-2.5 py-2 text-xs text-fg-muted transition hover:border-line-hover hover:bg-bg/70 hover:text-fg"
      aria-label={label}
      title={label}
    >
      <HomePanelAddTileContent label={label} />
    </button>
  )
}

export function SessionAddTile({ onCreateSession }: SessionAddTileProps) {
  return <HomePanelAddTile label="New session" onClick={onCreateSession} />
}
