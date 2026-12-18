import { create } from 'zustand'
import { persist } from 'zustand/middleware'

interface AuthState {
  logoutVersion: number
  token: string | null
  setToken: (token: string | null) => void
  logout: () => void
}

export const useAuthStore = create<AuthState>()(
  persist(
    (set) => ({
      logoutVersion: 0,
      token: null,
      setToken: (token) => set({ token }),
      logout: () => {
        set((state) => ({ token: null, logoutVersion: state.logoutVersion + 1 }))
        // Clear the httpOnly refresh cookie server-side (fire-and-forget)
        fetch('/api/auth/logout', { method: 'POST', credentials: 'include' })
          .catch((e) => console.warn('[Auth] Server-side logout failed:', e))
      },
    }),
    {
      name: 'athena-auth',
      partialize: (state) => ({ token: state.token }),
      merge: (persisted, current) => {
        const token = persisted && typeof persisted === 'object'
          ? Reflect.get(persisted, 'token') : null
        return { ...current, token: typeof token === 'string' ? token : null }
      },
    }
  )
)
