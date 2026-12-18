import type { Lab } from '@/types'

export function labSettingsSections(capabilities: Lab['capabilities']) {
  return {
    general: capabilities.can_update_lab,
    access: capabilities.can_view_access,
    roles: capabilities.can_view_roles,
    credentials: capabilities.can_view_api_credentials,
    deletion: capabilities.can_delete_lab,
  }
}
