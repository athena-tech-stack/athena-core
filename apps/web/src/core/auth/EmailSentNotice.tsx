import { Check } from 'lucide-react'

const messages = {
  'password-reset': 'If an account with that email exists, we sent a password reset link.',
  verification: 'If an account with that email exists and is unverified, we sent a new verification link.',
}

/** Conditional wording preserves the same response for unknown accounts. */
export default function EmailSentNotice({ kind }: { kind: keyof typeof messages }) {
  return (
    <div role="status" className="flex items-start gap-2.5 text-sm text-fg-muted">
      <Check aria-hidden="true" className="mt-0.5 h-4 w-4 shrink-0 text-success" />
      <span>{messages[kind]}</span>
    </div>
  )
}
