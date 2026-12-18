import { useState, useEffect, useCallback, useRef } from 'react'

import { desktopHeroCommands } from './desktopHeroCommands'

interface TerminalTypewriterProps {
  commands?: string[]
  typingSpeed?: number
  deleteSpeed?: number
  pauseDuration?: number
  variant?: 'gold' | 'purple'
  loop?: boolean
  startOnView?: boolean
}

export default function TerminalTypewriter({
  commands = desktopHeroCommands,
  typingSpeed = 25,
  deleteSpeed = 15,
  pauseDuration = 2000,
  variant = 'gold',
  loop = true,
  startOnView = false,
}: TerminalTypewriterProps) {
  const prefixColor = variant === 'purple' ? 'text-purple-400' : 'text-athena-500'
  const cursorColor = variant === 'purple' ? 'bg-purple-400' : 'bg-athena-400'
  const [displayText, setDisplayText] = useState('')
  const [commandIndex, setCommandIndex] = useState(0)
  const [isDeleting, setIsDeleting] = useState(false)
  const [isPaused, setIsPaused] = useState(false)
  const [done, setDone] = useState(false)
  const [started, setStarted] = useState(!startOnView)
  const containerRef = useRef<HTMLDivElement>(null)
  const pauseTimeoutRef = useRef<number | null>(null)

  useEffect(() => {
    if (!startOnView) return
    const el = containerRef.current
    if (!el) return
    const observer = new IntersectionObserver(
      ([entry]) => {
        if (entry.isIntersecting) {
          setStarted(true)
          observer.unobserve(el)
        }
      },
      { threshold: 0.3 },
    )
    observer.observe(el)
    return () => observer.disconnect()
  }, [startOnView])

  const currentCommand = commands[commandIndex] ?? ''
  const longestCommand = commands.reduce(
    (longest, command) => (command.length > longest.length ? command : longest),
    '',
  )

  const tick = useCallback(() => {
    if (isPaused || done || !started) return

    if (!isDeleting) {
      // Typing
      if (displayText.length < currentCommand.length) {
        setDisplayText(currentCommand.slice(0, displayText.length + 1))
      } else if (!loop && commandIndex === commands.length - 1) {
        // Last command in non-loop mode — stop with cursor blinking
        setDone(true)
      } else {
        // Finished typing, pause before deleting
        setIsPaused(true)
        if (pauseTimeoutRef.current !== null) {
          clearTimeout(pauseTimeoutRef.current)
        }
        pauseTimeoutRef.current = window.setTimeout(() => {
          pauseTimeoutRef.current = null
          setIsPaused(false)
          setIsDeleting(true)
        }, pauseDuration)
      }
    } else {
      // Deleting
      if (displayText.length > 0) {
        setDisplayText(displayText.slice(0, -1))
      } else {
        // Finished deleting, move to next command
        setIsDeleting(false)
        setCommandIndex((prev) => (prev + 1) % commands.length)
      }
    }
  }, [displayText, isDeleting, isPaused, done, started, currentCommand, commands.length, commandIndex, loop, pauseDuration])

  useEffect(() => {
    if (done || !started) return
    const speed = isDeleting ? deleteSpeed : typingSpeed
    const timer = setTimeout(tick, speed)
    return () => clearTimeout(timer)
  }, [tick, isDeleting, deleteSpeed, typingSpeed, done, started])

  useEffect(() => {
    return () => {
      if (pauseTimeoutRef.current !== null) {
        clearTimeout(pauseTimeoutRef.current)
      }
    }
  }, [])

  return (
    <div ref={containerRef} className="bg-bg-secondary border border-line rounded-xl px-4 py-3 font-mono text-sm overflow-hidden">
      <div className="grid grid-cols-[auto,minmax(0,1fr)] items-start gap-x-2">
        <span className={`${prefixColor} select-none`}>athena&gt;</span>
        <div className="relative min-w-0">
          <span
            data-testid="terminal-typewriter-sizer"
            aria-hidden="true"
            className="invisible block whitespace-pre-wrap break-words"
          >
            {longestCommand}
            <span className="inline-block w-2 h-4 ml-0.5 align-[-0.125em]" />
          </span>
          <span className="absolute inset-0 block text-fg whitespace-pre-wrap break-words">
            <span data-testid="terminal-typewriter-live-text">{displayText}</span>
            <span
              className={`inline-block w-2 h-4 ${cursorColor} ml-0.5 align-[-0.125em]`}
              style={{
                animation: 'blink 1s step-end infinite',
              }}
            />
          </span>
        </div>
      </div>
      <style>{`
        @keyframes blink {
          0%, 100% { opacity: 1; }
          50% { opacity: 0; }
        }
      `}</style>
    </div>
  )
}
