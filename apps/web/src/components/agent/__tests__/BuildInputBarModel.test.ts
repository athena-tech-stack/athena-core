import { describe, expect, it, vi } from 'vitest'

import type { LabModelRoute } from '@/types'
import {
  consumeKeyboardEvent,
  firstSelectableModelIndex,
  focusElementWithoutScroll,
  focusElementWithoutScrollAndReveal,
  hasSelectedText,
  isSelectableModel,
  isStopShortcutEvent,
  matchingModelRoutes,
  nextSelectableModelIndex,
  targetIsEditable,
} from '../BuildInputBarModel'

function modelRoute(
  id: string,
  name: string,
  label: string,
  selectable = true,
): LabModelRoute {
  return {
    id,
    model: { id: name, name, label, description: null },
    connection: { id: `connection-${id}`, name: 'Connection', scope: 'team' },
    display_label: `${label} via Connection`,
    selectable,
    unavailable_reason: selectable
      ? null
      : { short_label: 'Unavailable', detail: 'Route is offline' },
  }
}

describe('BuildInputBarModel', () => {
  it('recognizes stop shortcuts and selected text', () => {
    expect(isStopShortcutEvent({ ctrlKey: true, metaKey: false, key: 'C' } as KeyboardEvent)).toBe(true)
    expect(isStopShortcutEvent({ ctrlKey: false, metaKey: true, key: 'c' } as KeyboardEvent)).toBe(true)
    expect(isStopShortcutEvent({ ctrlKey: false, metaKey: false, key: 'c' } as KeyboardEvent)).toBe(false)

    const getSelection = vi.spyOn(window, 'getSelection')
    getSelection.mockReturnValue({ toString: () => 'selected' } as Selection)
    expect(hasSelectedText()).toBe(true)
    getSelection.mockReturnValue(null)
    expect(hasSelectedText()).toBe(false)
  })

  it('only treats form controls and contenteditable elements as editable', () => {
    const div = document.createElement('div')
    const editable = document.createElement('div')
    Object.defineProperty(editable, 'isContentEditable', { value: true })

    expect(targetIsEditable(null)).toBe(false)
    expect(targetIsEditable(new Event('click'))).toBe(false)
    expect(targetIsEditable(div)).toBeFalsy()
    expect(targetIsEditable(document.createElement('input'))).toBe(true)
    expect(targetIsEditable(document.createElement('textarea'))).toBe(true)
    expect(targetIsEditable(editable)).toBe(true)
  })

  it('focuses without scrolling, falls back for older focus APIs, and can reveal', () => {
    expect(focusElementWithoutScroll(null)).toBe(false)
    expect(focusElementWithoutScrollAndReveal(null)).toBe(false)

    const element = document.createElement('button')
    const focus = vi.spyOn(element, 'focus')
    expect(focusElementWithoutScroll(element)).toBe(true)
    expect(focus).toHaveBeenCalledWith({ preventScroll: true })

    const legacyElement = document.createElement('button')
    const legacyFocus = vi.spyOn(legacyElement, 'focus')
      .mockImplementationOnce(() => {
        throw new TypeError('focus options unsupported')
      })
      .mockImplementationOnce(() => undefined)
    expect(focusElementWithoutScroll(legacyElement)).toBe(true)
    expect(legacyFocus).toHaveBeenNthCalledWith(1, { preventScroll: true })
    expect(legacyFocus).toHaveBeenNthCalledWith(2)

    const revealElement = document.createElement('button')
    const scrollIntoView = vi.fn()
    revealElement.scrollIntoView = scrollIntoView
    expect(focusElementWithoutScrollAndReveal(revealElement)).toBe(true)
    expect(scrollIntoView).toHaveBeenCalledWith({ block: 'nearest', inline: 'nearest' })
  })

  it('consumes handled keyboard events', () => {
    const event = { preventDefault: vi.fn(), stopPropagation: vi.fn() }
    consumeKeyboardEvent(event)
    expect(event.preventDefault).toHaveBeenCalledOnce()
    expect(event.stopPropagation).toHaveBeenCalledOnce()
  })

  it('navigates selectable models while preserving wraparound behavior', () => {
    const unavailable = modelRoute('offline', 'offline', 'Offline', false)
    const first = modelRoute('first', 'first', 'First')
    const second = modelRoute('second', 'second', 'Second')

    expect(isSelectableModel(first)).toBe(true)
    expect(isSelectableModel(unavailable)).toBe(false)
    expect(firstSelectableModelIndex([unavailable, first])).toBe(1)
    expect(firstSelectableModelIndex([unavailable])).toBe(0)
    expect(nextSelectableModelIndex([], 4, 1)).toBe(0)
    expect(nextSelectableModelIndex([unavailable, unavailable], 0, 1)).toBe(1)
    expect(nextSelectableModelIndex([unavailable, unavailable], 0, -1)).toBe(1)
    expect(nextSelectableModelIndex([first, unavailable, second], 0, 1)).toBe(2)
    expect(nextSelectableModelIndex([first, unavailable, second], 2, 1)).toBe(0)
    expect(nextSelectableModelIndex([first, unavailable, second], 0, -1)).toBe(2)
  })

  it('matches model routes by exact route id or human-facing identity', () => {
    const routeA = modelRoute('route-a', 'shared', 'Shared')
    const routeB = modelRoute('route-b', 'shared', 'Alias')

    expect(matchingModelRoutes([routeA, routeB], '   ')).toEqual([])
    expect(matchingModelRoutes([routeA, routeB], ' ROUTE-B ')).toEqual([routeB])
    expect(matchingModelRoutes([routeA, routeB], 'shared')).toEqual([routeA, routeB])
    expect(matchingModelRoutes([routeA, routeB], 'alias')).toEqual([routeB])
    expect(matchingModelRoutes([routeA, routeB], 'Shared via Connection')).toEqual([routeA])
    expect(matchingModelRoutes([routeA, routeB], 'missing')).toEqual([])
  })
})
