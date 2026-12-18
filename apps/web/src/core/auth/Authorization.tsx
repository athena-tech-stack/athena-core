import type { ReactNode } from 'react'
import { AlertCircle, Bot, Check, Terminal, XCircle } from 'lucide-react'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import StateView, { type StateTone } from '@/components/ui/StateView'
import LabsLink from '@/components/ui/LabsLink'

export type AuthorizationDecision = 'approve' | 'deny'
export type AuthorizationOutcome =
  | 'invalid-request'
  | 'approved'
  | 'declined'
  | 'approve-failed'
  | 'deny-failed'
  | 'unverified-request'

const outcomes = {
  'invalid-request': {
    icon: AlertCircle,
    tone: 'error',
    title: 'Invalid authorization request',
    description: 'Start a new sign-in request from your terminal.',
  },
  approved: {
    icon: Check,
    tone: 'success',
    title: 'CLI authorized',
    description: 'Return to your terminal to continue. You can close this page.',
  },
  declined: {
    icon: AlertCircle,
    tone: 'warning',
    title: 'Request declined',
    description: 'This request did not grant CLI access. You can close this page. To connect later, run athena login again.',
  },
  'approve-failed': {
    icon: XCircle,
    tone: 'error',
    title: 'Could not confirm authorization',
    description: 'Check your terminal for the result before trying again.',
  },
  'deny-failed': {
    icon: XCircle,
    tone: 'error',
    title: 'Could not confirm cancellation',
    description: 'Check your terminal for the result before trying again.',
  },
  'unverified-request': {
    icon: AlertCircle,
    tone: 'neutral',
    title: 'Could not verify this request',
    description: 'Return to your client and start the connection again.',
  },
} satisfies Record<AuthorizationOutcome, { icon: typeof AlertCircle; tone: StateTone; title: string; description: string }>

export function AuthorizationResult({ outcome }: { outcome: AuthorizationOutcome }) {
  return (
    <StateView
      {...outcomes[outcome]}
      titleLevel={1}
      action={<LabsLink />}
      role={outcome === 'approved' || outcome === 'declined' ? 'status' : 'alert'}
      className="px-0"
    />
  )
}

export function AuthorizationRequest({ kind, title, description, children, actions, footer }: {
  kind: 'cli' | 'mcp'
  title: ReactNode
  description: ReactNode
  children?: ReactNode
  actions?: ReactNode
  footer?: ReactNode
}) {
  const Icon = kind === 'cli' ? Terminal : Bot
  return (
    <div className="w-full text-left">
      <div className="mb-5 flex items-center gap-2.5 text-xs text-fg-muted">
        <span className="flex h-9 w-9 items-center justify-center rounded-xl bg-fg-subtle/10">
          <Icon aria-hidden="true" className="h-5 w-5" />
        </span>
        {kind === 'cli' ? 'Terminal sign-in' : 'App connection'}
      </div>
      <h1 className="text-2xl font-semibold text-fg">{title}</h1>
      <div className="mt-2 text-sm leading-6 text-fg-muted">{description}</div>
      {children ? <div className="mt-6">{children}</div> : null}
      {actions ? <div className="mt-6">{actions}</div> : null}
      {footer ? <div className="mt-4 text-xs leading-5 text-fg-subtle">{footer}</div> : null}
    </div>
  )
}

export function AuthorizationActions({ onDecide, pending, disabled = false, approveLabel = 'Authorize' }: {
  onDecide: (decision: AuthorizationDecision) => void | Promise<void>
  pending: AuthorizationDecision | null
  disabled?: boolean
  approveLabel?: string
}) {
  return (
    <div className="flex gap-3">
      <button
        type="button"
        className="btn-secondary flex-1"
        aria-label="Cancel"
        aria-busy={pending === 'deny'}
        disabled={pending !== null}
        onClick={() => { void onDecide('deny') }}
      >
        {pending === 'deny' ? <LoadingSpinner label="Cancelling authorization" tone="current" /> : null}
        Cancel
      </button>
      <button
        type="button"
        className="btn-primary flex-1"
        aria-label={approveLabel}
        aria-busy={pending === 'approve'}
        disabled={pending !== null || disabled}
        onClick={() => { void onDecide('approve') }}
      >
        {pending === 'approve' ? <LoadingSpinner label="Authorizing" tone="current" /> : null}
        {approveLabel}
      </button>
    </div>
  )
}

export function AuthorizationSummary({ children }: { children: ReactNode }) {
  return <dl className="divide-y divide-line/50 border-y border-line">{children}</dl>
}

export function AuthorizationDetail({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="grid grid-cols-[5rem_minmax(0,1fr)] items-center gap-3 py-3 text-xs">
      <dt className="text-fg-subtle">{label}</dt>
      <dd className="min-w-0 break-words text-fg-muted">{children}</dd>
    </div>
  )
}
