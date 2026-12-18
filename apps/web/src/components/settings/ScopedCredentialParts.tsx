import type { DialogSelectOption } from '@/components/ui/DialogSelect'

export const CREDENTIAL_EXPIRY_OPTIONS: DialogSelectOption[] = [
  { value: '30', label: '30 days' },
  { value: '90', label: '90 days' },
  { value: '365', label: '1 year' },
  { value: 'never', label: 'No expiration' },
]

export function credentialExpiryDateFromPreset(preset: string): string | null {
  if (preset === 'never') return null
  const days = Number(preset)
  if (!Number.isFinite(days) || days <= 0) return null
  return new Date(Date.now() + days * 24 * 60 * 60 * 1000).toISOString()
}

export function formatCredentialMetadata(cred: {
  token_prefix: string
  expires_at: string | null
  last_used_at: string | null
}): string {
  const expiry = cred.expires_at
    ? `Expires ${new Date(cred.expires_at).toLocaleDateString()}`
    : 'No expiration'
  const used = cred.last_used_at
    ? `Last used ${new Date(cred.last_used_at).toLocaleDateString()}`
    : 'Never used'
  return `${cred.token_prefix}... · ${expiry} · ${used}`
}
