import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useState } from 'react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { TriangleAlert } from 'lucide-react'
import { useResetPassword } from '@/api/hooks'
import RecoveryLink from '@/components/ui/RecoveryLink'
import StateView from '@/components/ui/StateView'
import { ProductAuthLayout } from '@product/surfaces/auth'

export default function ResetPasswordPage() {
  const navigate = useNavigate()
  const [searchParams] = useSearchParams()
  const token = searchParams.get('token')
  const resetPassword = useResetPassword()

  const [password, setPassword] = useState('')
  const [confirmPassword, setConfirmPassword] = useState('')
  const [error, setError] = useState('')

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    setError('')
    if (!token) return

    if (password.length < 8) {
      setError('Password must be at least 8 characters.')
      return
    }

    if (password !== confirmPassword) {
      setError('Passwords do not match.')
      return
    }

    try {
      await resetPassword.mutateAsync({ token, new_password: password })
      navigate('/login', { state: { passwordReset: true } })
    } catch {
      setError('Failed to reset password. The link may have expired.')
    }
  }

  if (!token) {
    return (
      <ProductAuthLayout>
        <StateView
          icon={TriangleAlert}
          tone="warning"
          titleLevel={1}
          title="Reset link unavailable"
          description="Open a valid password reset link to continue."
          action={<RecoveryLink to="/forgot-password">Request a reset link</RecoveryLink>}
          role="alert"
          className="px-0"
        />
      </ProductAuthLayout>
    )
  }

  return (
    <ProductAuthLayout>
      <div className="mb-8">
        <h1 className="font-semibold text-fg mb-2 text-2xl">Reset password</h1>
        <p className="text-fg-muted text-sm">Enter your new password.</p>
      </div>

      <form onSubmit={handleSubmit} className="space-y-4">
        {error && (
          <div className="bg-error/10 border border-error/30 text-error px-4 py-3 rounded-lg text-sm">
            {error}
          </div>
        )}

        <div>
          <label htmlFor="password" className="block text-sm text-fg-muted mb-2">
            New password
          </label>
          <input
            id="password"
            type="password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
            placeholder="Min 8 characters"
            required
            minLength={8}
            autoComplete="new-password"
          />
        </div>

        <div>
          <label htmlFor="confirmPassword" className="block text-sm text-fg-muted mb-2">
            Confirm password
          </label>
          <input
            id="confirmPassword"
            type="password"
            value={confirmPassword}
            onChange={(e) => setConfirmPassword(e.target.value)}
            className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
            placeholder="Re-enter your password"
            required
            minLength={8}
            autoComplete="new-password"
          />
        </div>

        <button
          type="submit"
          disabled={resetPassword.isPending}
          className="btn-primary w-full mt-2"
          aria-busy={resetPassword.isPending}
        >
          {resetPassword.isPending ? (
            <span className="flex items-center justify-center gap-2">
              <LoadingSpinner label="Resetting password" tone="current" decorative />
              Resetting...
            </span>
          ) : (
            'Reset password'
          )}
        </button>
      </form>

      <div className="mt-6 text-center">
        <RecoveryLink to="/login">Sign in</RecoveryLink>
      </div>
    </ProductAuthLayout>
  )
}
