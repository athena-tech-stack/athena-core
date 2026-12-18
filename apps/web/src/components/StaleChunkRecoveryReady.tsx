import { useEffect } from 'react'

import { markStaleChunkRecoverySucceeded } from '@/utils/staleChunkReload'

export default function StaleChunkRecoveryReady() {
  useEffect(() => {
    markStaleChunkRecoverySucceeded()
  }, [])

  return null
}
