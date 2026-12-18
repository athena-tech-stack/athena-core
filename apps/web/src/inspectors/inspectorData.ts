import { useAuthStore } from '@/stores/auth'
import { captureAuth } from '@/stores/authSession'
import { InspectorDataCoordinator } from './InspectorDataCoordinator'

// Initialize the shared auth observer before subscribing to its session changes.
let authorityRevision = captureAuth().session
let coordinator = new InspectorDataCoordinator()
// Credentials never share in-flight work or retained bytes across a change in authority.
useAuthStore.subscribe(() => {
  const session = captureAuth().session
  if (session !== authorityRevision) {
    authorityRevision = session
    coordinator.dispose()
    coordinator = new InspectorDataCoordinator()
  }
})

export function inspectorData(): InspectorDataCoordinator { return coordinator }

export function inspectorAuthorityRevision(): number { return authorityRevision }
