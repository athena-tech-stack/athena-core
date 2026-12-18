import type { Run, RunDisplayTone } from '@/types'
import {
  ACTIVE_PULSE_DOT_CLASS,
  ATTENTION_PULSE_DOT_CLASS,
  ERROR_DOT_CLASS,
  MUTED_DOT_CLASS,
  SUCCESS_DOT_CLASS,
  WAITING_PULSE_DOT_CLASS,
} from '@/constants/statusDots'

const RUN_TONE_DOT_CLASS: Record<RunDisplayTone, string> = {
  muted: MUTED_DOT_CLASS,
  active: ACTIVE_PULSE_DOT_CLASS,
  attention: ATTENTION_PULSE_DOT_CLASS,
  waiting: WAITING_PULSE_DOT_CLASS,
  success: SUCCESS_DOT_CLASS,
  error: ERROR_DOT_CLASS,
}

export function getRunDotConfig(run: Pick<Run, 'lifecycle' | 'status'>) {
  return {
    label: run.lifecycle.display_label,
    dot: RUN_TONE_DOT_CLASS[run.lifecycle.display_tone],
  }
}
