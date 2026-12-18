import { create, toJson } from '@bufbuild/protobuf'
import { WorkflowLaunchPolicySchema } from '@/api/generated/proto/athena/execution/v1/attempt_pb'

export const defaultExecutionPolicies = toJson(WorkflowLaunchPolicySchema, create(WorkflowLaunchPolicySchema, {
  defaults: {},
}))
