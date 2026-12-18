export type RouteThinking = { effort: string } | { budget_tokens: number }

export type InferenceConnectionAuthMode =
  | 'none'
  | 'bearer'
  | 'api_key_header'

export type InferenceAdapter =
  | 'anthropic_messages'
  | 'openai_responses'
  | 'openai_chat_completions'

export interface InferenceConnectionRouteInput {
  model_id: string
  adapter: InferenceAdapter
  thinking_options?: RouteThinking[]
}

export interface InferenceConnectionRoute {
  id: string
  model: {
    id: string
    model_key: string
    label: string
  }
  adapter: InferenceAdapter
  thinking_options: RouteThinking[]
}

export interface InferenceConnection {
  id: string
  name: string
  scope: 'installation' | 'team'
  endpoint_url?: string
  auth_mode: InferenceConnectionAuthMode
  auth_header_name: string | null
  credential_configured: boolean
  is_active: boolean
  last_used_at: string | null
  read_only: boolean
  routes: InferenceConnectionRoute[]
}

export interface InferenceConnectionsResponse {
  connections: InferenceConnection[]
}

export interface CreateInferenceConnectionRequest {
  name: string
  endpoint_url: string
  auth_mode: InferenceConnectionAuthMode
  auth_header_name?: string
  credential?: string
  routes: InferenceConnectionRouteInput[]
}

export interface UpdateInferenceConnectionRoutesRequest {
  routes: InferenceConnectionRouteInput[]
}
