import { fromJson, toJson } from '@bufbuild/protobuf'
import { LiveNotificationSchema } from '@/api/generated/proto/athena/notification/v1/notification_pb'
import type { WorkspaceStatusPayload } from '@/types'

export function workspaceStatusWire(value: WorkspaceStatusPayload) {
  const { type: _type, connected_daemon_count: _count, ...fields } = value
  void _type
  void _count
  return toJson(LiveNotificationSchema, fromJson(LiveNotificationSchema, {
    workspaceStatus: { ...fields, status: `WORKSPACE_CONNECTION_STATUS_${fields.status.toUpperCase()}` },
  }))
}
