export const AGENT_ITEM_PAGE_SIZE = 100

export const sessionKeys = {
  root(labId: string) {
    return ['labs', labId, 'session'] as const
  },

  sessions(labId: string) {
    return [...sessionKeys.root(labId), 'sessions'] as const
  },

  session(labId: string, sessionId: string | null) {
    return [...sessionKeys.sessions(labId), sessionId] as const
  },

  transcripts(labId: string, sessionId: string | null) {
    return [...sessionKeys.session(labId, sessionId), 'transcripts'] as const
  },

  transcript(
    labId: string,
    sessionId: string | null,
    transcriptId: string | null,
  ) {
    return [...sessionKeys.transcripts(labId, sessionId), 'exact', transcriptId] as const
  },

  deletePreview(labId: string, sessionId: string | null) {
    return [...sessionKeys.session(labId, sessionId), 'delete-preview'] as const
  },

  isDeletePreviewKey(
    queryKey: readonly unknown[],
    labId?: string,
    sessionId?: string | null,
  ) {
    return queryKey.length >= 6
      && queryKey[0] === 'labs'
      && (labId === undefined || queryKey[1] === labId)
      && queryKey[2] === 'session'
      && queryKey[3] === 'sessions'
      && (sessionId === undefined || queryKey[4] === sessionId)
      && queryKey[5] === 'delete-preview'
  },

  entries(
    labId: string,
    sessionId: string | null,
    transcriptId: string | null,
  ) {
    return [...sessionKeys.session(labId, sessionId), 'transcripts', transcriptId, 'entries'] as const
  },

  entriesInfiniteRoot(
    labId: string,
    sessionId: string | null,
    transcriptId: string | null,
  ) {
    return [...sessionKeys.entries(labId, sessionId, transcriptId), 'infinite'] as const
  },

  entriesInfinite(
    labId: string,
    sessionId: string | null,
    transcriptId: string | null,
    limit = AGENT_ITEM_PAGE_SIZE,
  ) {
    return [...sessionKeys.entriesInfiniteRoot(labId, sessionId, transcriptId), limit] as const
  },

  liveEntries(
    labId: string,
    sessionId: string | null,
    transcriptId: string | null,
  ) {
    return [...sessionKeys.entries(labId, sessionId, transcriptId), 'live'] as const
  },

  queue(
    labId: string,
    sessionId: string | null,
    transcriptId: string | null,
  ) {
    return [...sessionKeys.session(labId, sessionId), 'transcripts', transcriptId, 'queue'] as const
  },

  sessionAttachmentsRoot(labId: string, sessionId: string | null) {
    return [...sessionKeys.session(labId, sessionId), 'attachments'] as const
  },

  isSessionAttachmentsKey(
    queryKey: readonly unknown[],
    labId?: string,
    sessionId?: string | null,
  ) {
    return queryKey.length >= 6
      && queryKey[0] === 'labs'
      && (labId === undefined || queryKey[1] === labId)
      && queryKey[2] === 'session'
      && queryKey[3] === 'sessions'
      && (sessionId === undefined || queryKey[4] === sessionId)
      && queryKey[5] === 'attachments'
  },

  sessionAttachments(
    labId: string,
    sessionId: string | null,
  ) {
    return sessionKeys.sessionAttachmentsRoot(labId, sessionId)
  },

} as const
