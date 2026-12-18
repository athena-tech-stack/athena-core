export interface SimulatorPlayback {
  duration_ms: number
  speed: number
  loop: boolean
  loop_pause_ms: number
  initial_offset_ms?: number
}

export interface SimulatorRun {
  id: string
  name: string
  status: string
  color: string
}

export interface SimulatorArtifact {
  id?: string
  name?: string
  run_id?: string
  content_type: string
  data_base64?: string
  data_json?: unknown
  tags?: string[]
  metadata?: Record<string, unknown>
  t: number
}

export interface SimulatorEvent {
  id?: string
  event_type: string
  event_name?: string
  node_id: string
  payload: Record<string, unknown>
  created_at?: string
  t: number
}

export interface SimulatorData {
  version: number
  playback: SimulatorPlayback
  runs: SimulatorRun[]
  artifact_ids: string[]
  metric_series: { name: string; node_id: string; latest_value: number }[]
  metric_data: Record<string, Record<string, { value: number; step: number; t: number }[]>>
  artifacts: Record<string, SimulatorArtifact>
  events: SimulatorEvent[]
}
