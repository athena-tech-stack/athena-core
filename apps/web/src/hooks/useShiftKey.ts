import { useState, useEffect } from 'react'

/**
 * Hook to track global shift key state.
 * Returns true when shift is pressed, false otherwise.
 * Resets on window blur (e.g., user switches tabs while holding shift).
 */
export function useShiftKey(): boolean {
  const [shiftPressed, setShiftPressed] = useState(false)

  useEffect(() => {
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Shift') setShiftPressed(true)
    }
    const handleKeyUp = (e: KeyboardEvent) => {
      if (e.key === 'Shift') setShiftPressed(false)
    }
    // Reset on window blur (user switches tabs while holding shift)
    const handleBlur = () => setShiftPressed(false)

    window.addEventListener('keydown', handleKeyDown)
    window.addEventListener('keyup', handleKeyUp)
    window.addEventListener('blur', handleBlur)

    return () => {
      window.removeEventListener('keydown', handleKeyDown)
      window.removeEventListener('keyup', handleKeyUp)
      window.removeEventListener('blur', handleBlur)
    }
  }, [])

  return shiftPressed
}
