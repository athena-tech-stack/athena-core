import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useState } from 'react'
import { useForgotPassword } from '@/api/hooks'
import RecoveryLink from '@/components/ui/RecoveryLink'
import { ProductAuthLayout } from '@product/surfaces/auth'
import EmailSentNotice from '@/core/auth/EmailSentNotice'

export default function ForgotPasswordPage() {
  const forgotPassword = useForgotPassword()

  const [email, setEmail] = useState('')
  const [submitted, setSubmitted] = useState(false)

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()

    try {
      await forgotPassword.mutateAsync({ email })
      setSubmitted(true)
    } catch {
      // Still show success to avoid email enumeration
      setSubmitted(true)
    }
  }

  return (
    <ProductAuthLayout>
      <div className="mb-8">
        <h1 className="font-semibold text-fg mb-2 text-2xl">Forgot password?</h1>
        <p className="text-fg-muted text-sm">Enter your email and we'll send you a reset link.</p>
      </div>

      {submitted ? (
        <EmailSentNotice kind="password-reset" />
      ) : (
        <form onSubmit={handleSubmit} className="space-y-4">
          <div>
            <label htmlFor="email" className="block text-sm text-fg-muted mb-2">
              Email
            </label>
            <input
              id="email"
              type="email"
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
              placeholder="you@example.com"
              required
              autoComplete="email"
            />
          </div>

          <button
            type="submit"
            disabled={forgotPassword.isPending}
            className="btn-primary w-full mt-2"
            aria-busy={forgotPassword.isPending}
          >
            {forgotPassword.isPending ? (
              <span className="flex items-center justify-center gap-2">
                <LoadingSpinner label="Sending reset link" tone="current" decorative />
                Sending...
              </span>
            ) : (
              'Send reset link'
            )}
          </button>
        </form>
      )}

      <div className="mt-6 text-center">
        <RecoveryLink to="/login">Sign in</RecoveryLink>
      </div>
    </ProductAuthLayout>
  )
}
