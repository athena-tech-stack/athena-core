import { useEffect, useLayoutEffect, useRef, useState } from 'react'

export const ROTATING_TITLE_INTERVAL_MS = 4500

const ROTATING_TITLES = [
  'Build workflows that build workflows.',
  'Multi {Agent. Repo. Machine. Language.}',
  'Your code. Your models. Your machines.',
]

const FACE_COUNT = 4
const TITLE_VERTICAL_BUFFER_PX = 8

export default function RotatingTitle() {
  const [step, setStep] = useState(0)
  const faceTitlesRef = useRef<string[]>([
    ROTATING_TITLES[0],
    ROTATING_TITLES[1 % ROTATING_TITLES.length],
    ROTATING_TITLES[2 % ROTATING_TITLES.length],
    ROTATING_TITLES[3 % ROTATING_TITLES.length],
  ])
  const measureRefs = useRef<Array<HTMLHeadingElement | null>>([])
  const timeoutRef = useRef<number | null>(null)
  const [halfHeight, setHalfHeight] = useState(48)

  useLayoutEffect(() => {
    const measure = () => {
      const tallestTitle = measureRefs.current.reduce((height, element) => (
        Math.max(height, element?.offsetHeight ?? 0)
      ), 0)

      if (tallestTitle > 0) {
        setHalfHeight((tallestTitle + TITLE_VERTICAL_BUFFER_PX) / 2)
      }
    }

    measure()
    window.addEventListener('resize', measure)
    return () => window.removeEventListener('resize', measure)
  }, [])

  useEffect(() => {
    const clearRotationTimeout = () => {
      if (timeoutRef.current !== null) {
        clearTimeout(timeoutRef.current)
        timeoutRef.current = null
      }
    }

    const scheduleNextRotation = () => {
      clearRotationTimeout()

      if (document.visibilityState === 'hidden') {
        return
      }

      timeoutRef.current = window.setTimeout(() => {
        timeoutRef.current = null
        setStep((currentStep) => {
          const nextStep = currentStep + 1
          const backFaceIndex = (nextStep + 2) % FACE_COUNT
          faceTitlesRef.current[backFaceIndex] =
            ROTATING_TITLES[(nextStep + 2) % ROTATING_TITLES.length]
          return nextStep
        })
        scheduleNextRotation()
      }, ROTATING_TITLE_INTERVAL_MS)
    }

    const handleVisibilityChange = () => {
      if (document.visibilityState === 'hidden') {
        clearRotationTimeout()
        return
      }

      scheduleNextRotation()
    }

    scheduleNextRotation()
    document.addEventListener('visibilitychange', handleVisibilityChange)

    return () => {
      clearRotationTimeout()
      document.removeEventListener('visibilitychange', handleVisibilityChange)
    }
  }, [])

  const rotateX = step * 90

  return (
    <div
      className="relative"
      style={{ perspective: '1000px', perspectiveOrigin: 'left center', height: halfHeight * 2, clipPath: 'inset(0 -5%)', marginLeft: 1 }}
    >
      <div
        aria-hidden="true"
        className="pointer-events-none absolute inset-x-0 top-0 -z-10 opacity-0"
        style={{ visibility: 'hidden' }}
      >
        {ROTATING_TITLES.map((title, index) => (
          <h1
            key={`measure-${title}`}
            ref={(node) => {
              measureRefs.current[index] = node
            }}
            className="font-semibold text-fg max-w-2xl tracking-[-0.03em] text-2xl"
            style={{ textWrap: 'balance' }}
          >
            {title}
          </h1>
        ))}
      </div>

      <div
        data-testid="rotating-title-cube"
        style={{
          transformStyle: 'preserve-3d',
          transform: `rotateX(${rotateX}deg)`,
          transition: step === 0 ? 'none' : 'transform 600ms cubic-bezier(0.4, 0, 0.2, 1)',
          height: halfHeight * 2,
          position: 'relative',
        }}
      >
        {[0, 1, 2, 3].map((faceIndex) => {
          const faceRotation = faceIndex * -90
          return (
            <h1
              key={faceIndex}
              className="font-semibold text-fg max-w-2xl tracking-[-0.03em] text-2xl"
              style={{
                position: 'absolute',
                top: 0,
                left: 0,
                width: '100%',
                height: '100%',
                backfaceVisibility: 'hidden',
                transform: `rotateX(${faceRotation}deg) translateZ(${halfHeight}px)`,
                textWrap: 'balance',
              }}
            >
              {faceTitlesRef.current[faceIndex]}
            </h1>
          )
        })}
      </div>
    </div>
  )
}
