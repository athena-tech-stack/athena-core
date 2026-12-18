const RUN_COLOR_SEED_HUE = 211
const GOLDEN_ANGLE_DEGREES = 137.50776405003785
const RUN_COLOR_SATURATIONS = [72, 80, 68, 76] as const
const RUN_COLOR_LIGHTNESSES = [58, 65, 71] as const

function hslToHex(hue: number, saturation: number, lightness: number): string {
  const normalizedHue = ((hue % 360) + 360) % 360
  const normalizedSaturation = saturation / 100
  const normalizedLightness = lightness / 100
  const chroma = (1 - Math.abs(2 * normalizedLightness - 1)) * normalizedSaturation
  const segment = normalizedHue / 60
  const intermediate = chroma * (1 - Math.abs((segment % 2) - 1))
  const [red, green, blue] = segment < 1
    ? [chroma, intermediate, 0]
    : segment < 2
      ? [intermediate, chroma, 0]
      : segment < 3
        ? [0, chroma, intermediate]
        : segment < 4
          ? [0, intermediate, chroma]
          : segment < 5
            ? [intermediate, 0, chroma]
            : [chroma, 0, intermediate]
  const offset = normalizedLightness - chroma / 2
  const channel = (value: number) => Math.round((value + offset) * 255)
    .toString(16)
    .padStart(2, '0')

  return `#${channel(red)}${channel(green)}${channel(blue)}`
}

/**
 * Return the canonical presentation color for a Run number.
 *
 * Run numbers advance directly through a seeded golden-angle sequence, so
 * nearby Runs receive deliberately separated hues. The saturation and
 * lightness cycles add separation when later hues approach earlier ones.
 * A Run therefore keeps one color across lists, reloads, comparison sets,
 * and inspector surfaces without stored presentation state.
 */
export function runColorForNumber(runNumber: number): string {
  if (!Number.isSafeInteger(runNumber) || runNumber < 1) {
    throw new RangeError('Run number must be a positive safe integer')
  }

  const sequenceIndex = runNumber - 1
  const hue = (
    RUN_COLOR_SEED_HUE
    + sequenceIndex * GOLDEN_ANGLE_DEGREES
  ) % 360
  const saturation = RUN_COLOR_SATURATIONS[
    sequenceIndex % RUN_COLOR_SATURATIONS.length
  ]
  const lightness = RUN_COLOR_LIGHTNESSES[
    sequenceIndex % RUN_COLOR_LIGHTNESSES.length
  ]

  return hslToHex(hue, saturation, lightness)
}
