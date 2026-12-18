import type { AuthOIDCProvider } from '@/api/hooks'

interface OidcProviderButtonsProps {
  providers: AuthOIDCProvider[]
  mode: 'signin' | 'signup'
  returnTo: string
}

function buildProviderStartUrl(provider: AuthOIDCProvider, returnTo: string): string {
  const params = new URLSearchParams({ return_to: returnTo })
  return `${provider.start_url}?${params.toString()}`
}

function isGoogleProvider(provider: AuthOIDCProvider): boolean {
  const label = provider.label.trim().toLowerCase()
  const id = provider.id.trim().toLowerCase()
  return label === 'google' || id.includes('google')
}

function GoogleProviderIcon() {
  return (
    <svg
      aria-hidden="true"
      className="h-4 w-4 shrink-0"
      viewBox="0 0 18 18"
      xmlns="http://www.w3.org/2000/svg"
    >
      <path
        fill="#4285F4"
        d="M17.64 9.2c0-.64-.06-1.25-.16-1.84H9v3.48h4.84a4.14 4.14 0 0 1-1.8 2.72v2.26h2.92c1.7-1.57 2.68-3.88 2.68-6.62z"
      />
      <path
        fill="#34A853"
        d="M9 18c2.43 0 4.47-.8 5.96-2.18l-2.92-2.26c-.8.54-1.84.86-3.04.86a5.35 5.35 0 0 1-5.03-3.7H.96v2.33A9 9 0 0 0 9 18z"
      />
      <path
        fill="#FBBC05"
        d="M3.97 10.72a5.4 5.4 0 0 1 0-3.44V4.95H.96a9 9 0 0 0 0 8.1l3.01-2.33z"
      />
      <path
        fill="#EA4335"
        d="M9 3.58c1.32 0 2.5.45 3.43 1.35l2.59-2.59A8.66 8.66 0 0 0 9 0 9 9 0 0 0 .96 4.95l3.01 2.33A5.35 5.35 0 0 1 9 3.58z"
      />
    </svg>
  )
}

export default function OidcProviderButtons({ providers, mode, returnTo }: OidcProviderButtonsProps) {
  if (providers.length === 0) return null

  return (
    <div className="space-y-3">
      {providers.map((provider) => {
        const showGoogleIcon = isGoogleProvider(provider)
        return (
          <button
            key={provider.id}
            type="button"
            onClick={() => window.location.assign(buildProviderStartUrl(provider, returnTo))}
            className="flex w-full items-center justify-center gap-2 rounded-lg border border-line bg-bg-secondary px-4 py-2.5 text-sm font-medium text-fg transition-colors hover:border-fg-subtle hover:bg-bg-tertiary"
          >
            {showGoogleIcon ? <GoogleProviderIcon /> : null}
            <span>{mode === 'signin' ? 'Sign in' : 'Sign up'} with {provider.label}</span>
          </button>
        )
      })}
    </div>
  )
}
