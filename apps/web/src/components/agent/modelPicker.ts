import type { LabModelRoute, LabModelRouteModel, RouteThinking } from '@/types'

export type ModelPickerStage =
  | { kind: 'model' }
  | { kind: 'connection'; modelId: string }
  | { kind: 'thinking'; routeId: string }

export interface ModelPickerOption {
  id: string
  label: string
  description?: string
  detail?: string
  selectable: boolean
  current: boolean
}

export function thinkingLabel(value: RouteThinking): string {
  return 'effort' in value ? value.effort : `${value.budget_tokens} tokens`
}

export function pickerOptions(
  routes: LabModelRoute[], stage: ModelPickerStage, selectedRouteId: string | null,
  selectedThinking?: RouteThinking, unroutedModels: LabModelRouteModel[] = [],
): ModelPickerOption[] {
  const current = routes.find(route => route.id === selectedRouteId)
  if (stage.kind === 'thinking') {
    const route = routes.find(candidate => candidate.id === stage.routeId && candidate.selectable)
    return (route?.thinking_options ?? []).map((choice, index) => ({
      id: String(index), label: thinkingLabel(choice), selectable: true,
      current: route?.id === selectedRouteId && selectedThinking !== undefined
        && JSON.stringify(choice) === JSON.stringify(selectedThinking),
    }))
  }
  if (stage.kind === 'connection') {
    return routes.filter(route => route.model.id === stage.modelId && route.selectable).map(route => ({
      id: route.id, label: route.connection.name,
      selectable: true, current: route.id === selectedRouteId,
    }))
  }
  const models = new Map<string, LabModelRoute>()
  for (const route of routes) {
    const representative = models.get(route.model.id)
    if (!representative || (!representative.selectable && route.selectable)) models.set(route.model.id, route)
  }
  const options: ModelPickerOption[] = Array.from(models.values(), route => ({
    id: route.model.id, label: route.model.label, selectable: route.selectable,
    current: route.model.id === current?.model.id,
    description: route.selectable ? route.model.description?.trim() : route.unavailable_reason?.short_label || 'Unavailable',
    detail: route.selectable ? undefined : route.unavailable_reason?.detail,
  }))
  return options.concat(unroutedModels.map(model => ({
    id: model.id, label: model.label, description: 'No configured connection', selectable: false, current: false,
  })))
}
