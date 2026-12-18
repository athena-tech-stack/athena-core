import { createContext, useContext } from 'react'
import type { ReferenceRequest } from '@/api/references'

export interface ReferenceOpenRequest {
  request: ReferenceRequest
  linkId?: string
}
interface ReferenceContextValue {
  labId: string
  open: (request: ReferenceRequest, linkId: string) => void
  failedRequest?: ReferenceOpenRequest
  error: Error | null
  pendingRequest?: ReferenceOpenRequest
}
export const ReferenceContext = createContext<ReferenceContextValue | null>(null)
export const useReferenceContext = () => useContext(ReferenceContext)
