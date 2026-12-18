export interface ArtifactReuse {
  kind: 'cached' | 'seeded'
  source_run_id: string | null
  source_artifact_id: string | null
}

export interface ArtifactAttempt {
  id: string
  number: number
  status: string
}

export interface Artifact {
  id: string
  content_hash: string | null
  lab_id: string
  run_id: string | null
  source_state: 'none' | 'available' | 'deleted'
  node_id: string | null
  producer_attempt: ArtifactAttempt | null
  output_node_id: string | null
  created_by: string | null
  name: string
  format: string | null
  mime_type: string | null
  size_bytes: number | null
  tags: string[]
  metadata: Record<string, unknown>
  source_kind: string
  external_uri: string | null
  provider_connection_id: string | null
  provider_connection_name: string | null
  data_access_kind: 'direct_url' | 'reference_only'
  data_access_reason: string
  params_hash: string | null
  code_sha: string | null
  reuse: ArtifactReuse | null
  created_at: string
}

export interface ArtifactLineageNode {
  id: string
  name: string
  run_id: string | null
  node_id: string | null
  created_at: string
}

export interface ArtifactLineage {
  artifact_id: string
  artifact_name: string
  availability: 'available' | 'no_producer' | 'producer_history_deleted'
  inputs: ArtifactLineageNode[]
  outputs: ArtifactLineageNode[]
}

export interface ArtifactDataDescriptor {
  artifact_id: string
  delivery_kind: 'signed_url'
  access_url: string
  expires_at: string
  content_hash: string | null
  size_bytes: number | null
}
