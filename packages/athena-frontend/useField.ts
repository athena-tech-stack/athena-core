import { useId } from 'react'

// Associations only. Validation, error timing, controls and layout stay local.
export function useField({ description = false, error = false, required = false } = {}) {
  const id = useId()
  return {
    labelProps: { id: `${id}-label`, htmlFor: id },
    controlProps: {
      id,
      'aria-labelledby': `${id}-label`,
      'aria-describedby': [description && `${id}-description`, error && `${id}-error`].filter(Boolean).join(' ') || undefined,
      'aria-invalid': error || undefined,
      'aria-required': required || undefined,
    },
    descriptionProps: { id: `${id}-description` },
    errorProps: { id: `${id}-error` },
  }
}
