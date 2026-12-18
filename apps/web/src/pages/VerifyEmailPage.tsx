import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { Check, XCircle } from 'lucide-react'
import { useVerifyEmail, useResendVerification } from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import RecoveryLink from '@/components/ui/RecoveryLink'
import StateView from '@/components/ui/StateView'
import { ProductAuthLayout } from '@product/surfaces/auth'
import EmailSentNotice from '@/core/auth/EmailSentNotice'
import { safeReturnTo } from '@/utils/authReturnTo'

export default function VerifyEmailPage() {
  const [searchParams] = useSearchParams()
  const token = searchParams.get('token')
  const returnTo = safeReturnTo(searchParams.get('return_to'))
  const loginHref = `/login?return_to=${encodeURIComponent(returnTo)}`
  const verifyEmail = useVerifyEmail()
  const resendVerification = useResendVerification()

  const [resendEmail, setResendEmail] = useState('')
  const [resendSent, setResendSent] = useState(false)

  useEffect(() => {
    if (token && !verifyEmail.isSuccess && !verifyEmail.isError && !verifyEmail.isPending) {
      verifyEmail.mutate({ token })
    }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [token])

  const handleResend = async (e: React.FormEvent) => {
    e.preventDefault()
    try {
      await resendVerification.mutateAsync({ email: resendEmail, return_to: returnTo })
      setResendSent(true)
    } catch {
      // Still show success (anti-enumeration on backend)
      setResendSent(true)
    }
  }

  return (
    <ProductAuthLayout>
      {token ? (
        // Verification mode — processing the token
        <>
          {!verifyEmail.isSuccess && !verifyEmail.isError && (
            <CenteredLoader className="py-12" />
          )}

          {verifyEmail.isSuccess && (
            <StateView
              icon={Check}
              tone="success"
              titleLevel={1}
              title="Email verified"
              description="Your email is verified and you can now sign in."
              action={<RecoveryLink to={loginHref}>Sign in</RecoveryLink>}
              role="status"
              className="px-0"
            />
          )}

          {verifyEmail.isError && (
            <StateView
              icon={XCircle}
              tone="error"
              titleLevel={1}
              title="Verification failed"
              description="Your email could not be verified."
              action={<RecoveryLink to={loginHref}>Sign in</RecoveryLink>}
              role="alert"
              className="px-0"
            />
          )}
        </>
      ) : (
        // No token — show resend form
        <>
          <div className="mb-8">
            <h1 className="font-semibold text-fg mb-2 text-2xl">Check your email</h1>
            <p className="text-fg-muted text-sm">
              We sent a verification link to your email address. Click the link to activate your account.
            </p>
          </div>

          {resendSent ? (
            <EmailSentNotice kind="verification" />
          ) : (
            <form onSubmit={handleResend} className="space-y-4">
              <p className="text-fg-muted text-sm">
                Didn't receive the email? Enter your address to resend.
              </p>
              <div>
                <input
                  type="email"
                  value={resendEmail}
                  onChange={(e) => setResendEmail(e.target.value)}
                  className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
                  placeholder="you@example.com"
                  required
                />
              </div>
              <button
                type="submit"
                disabled={resendVerification.isPending}
                className="btn-primary w-full"
                aria-busy={resendVerification.isPending}
              >
                {resendVerification.isPending ? <LoadingSpinner label="Sending verification email" tone="current" decorative /> : null}
                {resendVerification.isPending ? 'Sending...' : 'Resend verification email'}
              </button>
            </form>
          )}

          <div className="mt-6 text-center">
            <RecoveryLink to={loginHref}>Sign in</RecoveryLink>
          </div>
        </>
      )}
    </ProductAuthLayout>
  )
}
