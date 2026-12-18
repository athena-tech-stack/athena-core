import { useId, type ReactNode, type MouseEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { apiFailure } from '@/api/client'
import { referenceKeys, referencesApi, type ReferenceRequest } from '@/api/references'
import { runQueryOptions } from '@/api/hooks/runs'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { TypedAttachmentPill, TypedAttachmentText } from '@/components/agent/AttachmentCard'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import RetryButton from '@athena/frontend/RetryButton'
import { useReferenceContext } from './ReferenceContext'
import { formatRunTitle } from '@/utils/runTitle'

type ReferenceLinkProps = { href: string; inline?: boolean; children?: ReactNode }

export function ReferenceLink(props: ReferenceLinkProps) {
  const context = useReferenceContext()
  return context ? <ResolvedReferenceLink {...props} context={context} /> : <a href={props.href}>{props.children}</a>
}

function ResolvedReferenceLink({ href, inline = true, children, context }: ReferenceLinkProps & { context: NonNullable<ReturnType<typeof useReferenceContext>> }) {
  const linkId = useId()
  const active = useSurfaceActive()
  const request: ReferenceRequest = { url: href }
  const identity = JSON.stringify(request)
  const reference = useQuery({ queryKey: referenceKeys.request(context.labId, request), queryFn: () => referencesApi.resolve(context.labId, request), enabled: active, retry: false })
  const target = reference.data?.target
  const run = useQuery({ ...runQueryOptions(target?.type === 'run' ? target.id : ''), enabled: active && target?.type === 'run' && reference.data?.status === 'available', retry: false })
  const error = (context.failedRequest?.linkId === linkId && JSON.stringify(context.failedRequest.request) === identity ? context.error : null) ?? reference.error
  const deleted = reference.data?.status === 'deleted'
  const unavailable = reference.data?.status === 'unavailable'
  const retryable = !!error && !deleted && !unavailable && (apiFailure(error)?.retryable ?? error instanceof TypeError)
  const pending = context.pendingRequest?.linkId === linkId && JSON.stringify(context.pendingRequest.request) === identity
  const available = reference.data?.status === 'available' && !error
  const disabled = !available || pending
  const status = deleted ? 'Deleted' : unavailable || (error && !retryable) ? 'Unavailable' : error ? 'Could not load' : undefined
  const label = !inline && target?.type === 'run' && run.data
    ? formatRunTitle(run.data.run_number, run.data.name)
    : reference.data?.label ?? (error ? 'Link' : 'Loading link')
  const open = (event: MouseEvent<HTMLAnchorElement>) => {
    if (disabled) { event.preventDefault(); return }
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return
    event.preventDefault()
    context.open(request, linkId)
  }
  return <span className={inline ? 'inline' : 'inline-flex max-w-full items-center gap-2'}>
    <a data-native-reference href={available ? reference.data?.url : undefined} role="link" aria-disabled={disabled || undefined} onClick={open} title={status ? `${label} · ${status}` : label} aria-busy={pending || reference.isLoading} className={`max-w-full text-left ${inline ? 'inline align-baseline focus-visible:rounded-sm focus-visible:outline focus-visible:outline-1 focus-visible:outline-offset-2 focus-visible:outline-athena-400' : ''} ${disabled ? 'cursor-default' : 'group/native-reference'}`}>
      {target ? inline
        ? <TypedAttachmentText category={target.type} runNumber={run.data?.run_number} muted={!available} secondary={status}>{children ?? label}</TypedAttachmentText>
        : <TypedAttachmentPill category={target.type} runNumber={run.data?.run_number} muted={!available} iconLabel={`${target.type} attachment`} primary={label} secondary={status} />
        : <span className="text-fg-muted">{children ?? label}{status && <span className="text-xs"> · <span>{status}</span></span>}</span>}
    </a>
    {pending && <LoadingSpinner label="Opening link" className="ml-1 inline-block h-3 w-3" />}
    {retryable && <RetryButton type="button" onClick={() => context.open(request, linkId)} title="Unable to open reference" className={`shrink-0 text-xs ${inline ? 'ml-2' : ''}`}>Retry</RetryButton>}
  </span>
}
