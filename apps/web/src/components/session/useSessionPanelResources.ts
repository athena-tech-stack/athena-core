import { useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'

import { noteKeys, notesApi } from '@/api/notes'
import {
  useClearSession,
  useCloseSessionTranscript,
  useCreateSessionTranscript,
  usePatchSessionTranscriptModel,
  usePostSessionMessage,
  useRenameSessionTranscript,
  useRespondToSessionPermissionRequest,
  useRespondToSessionUserInputRequest,
  useResumeSessionTranscript,
  useCurrentUser,
  useLab,
  useLabModelRoutes,
  useMyTeams,
  useSelectTeam,
  useSetSessionTranscriptApprovalMode,
  useSetSessionTranscriptMemoryNamespaces,
  useStopSessionTranscript,
} from '@/api/hooks'

export function useSessionPanelResources(labId: string) {
  const { data: lab } = useLab(labId)
  const { data: currentUser } = useCurrentUser()
  const sessionModelRoutesQuery = useLabModelRoutes(labId, {
    includeUnavailable: true,
  })
  const labNoteNamespacesQuery = useQuery({
    queryKey: noteKeys.namespaces(labId),
    queryFn: () => notesApi.namespaces(labId),
    enabled: Boolean(labId),
  })
  const labMemoryNamespaces = useMemo(
    () => labNoteNamespacesQuery.data?.namespaces ?? [],
    [labNoteNamespacesQuery.data?.namespaces],
  )
  const teamsQuery = useMyTeams()
  const teams = teamsQuery.data ?? []
  const selectModelSettingsTeam = useSelectTeam()
  const sessionModelRoutes = useMemo(
    () => sessionModelRoutesQuery.data?.routes ?? [],
    [sessionModelRoutesQuery.data?.routes],
  )
  const effectiveDefaultModelRouteId = sessionModelRoutesQuery.data?.effective_default_route_id ?? null
  const canManageModelConnections =
    teams.find((team) => team.id === lab?.team_id)?.capabilities.can_manage_model_connections ?? false

  return {
    labMemoryNamespaces,
    sessionModelRoutes,
    unroutedModels: sessionModelRoutesQuery.data?.unrouted_models,
    hasSessionModelRoutesSnapshot: sessionModelRoutesQuery.data !== undefined,
    effectiveDefaultModelRouteId,
    sessionModelRoutesError:
      Boolean(sessionModelRoutesQuery.error) && sessionModelRoutesQuery.data === undefined,
    sessionModelRoutesLoading: sessionModelRoutesQuery.isLoading,
    sessionModelRoutesRefetching: sessionModelRoutesQuery.isFetching,
    sessionModelRoutesUpdatedAt: sessionModelRoutesQuery.dataUpdatedAt,
    refetchSessionModelRoutes: sessionModelRoutesQuery.refetch,
    canManageModelConnections,
    modelSettingsAccessReady: teamsQuery.data !== undefined,
    modelSettingsAccessLoading: teamsQuery.data === undefined && !teamsQuery.error,
    modelSettingsAccessUnavailable: teamsQuery.data === undefined && Boolean(teamsQuery.error),
    modelSettingsAccessRefetching: teamsQuery.isFetching,
    refetchModelSettingsAccess: teamsQuery.refetch,
    modelSettingsTeamId: lab?.team_id ?? null,
    selectedModelSettingsTeamId: currentUser?.selected_team_id
      ?? teams.find((team) => team.is_selected)?.id
      ?? null,
    selectModelSettingsTeam,
    createSessionTranscript: useCreateSessionTranscript(),
    resumeSessionTranscript: useResumeSessionTranscript(),
    closeSessionTranscript: useCloseSessionTranscript(),
    clearSessionMutation: useClearSession(),
    patchSessionTranscriptModel: usePatchSessionTranscriptModel(),
    renameSessionTranscript: useRenameSessionTranscript(),
    setSessionTranscriptApprovalMode: useSetSessionTranscriptApprovalMode(),
    setSessionTranscriptMemoryNamespaces: useSetSessionTranscriptMemoryNamespaces(),
    postSessionMessage: usePostSessionMessage(),
    respondToSessionPermission: useRespondToSessionPermissionRequest(),
    respondToSessionUserInput: useRespondToSessionUserInputRequest(),
    stopSessionTranscript: useStopSessionTranscript(),
  }
}
