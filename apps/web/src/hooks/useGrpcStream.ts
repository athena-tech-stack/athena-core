import { useCallback, useEffect, useRef, useState } from 'react'
import type { DescMethodServerStreaming, MessageInitShape, MessageShape } from '@bufbuild/protobuf'
import { GrpcWebError, grpcWebServerStream } from '@/api/grpcWeb'
import { streamRetryDelay, waitForStreamRetry } from '@/api/streamRetry'

export interface UseGrpcStreamOptions<Method extends DescMethodServerStreaming> {
  method: Method
  scopeKey: string | null
  enabled?: boolean
  request: (scopeKey: string) => MessageInitShape<Method['input']>
  onMessage: (message: MessageShape<Method['output']>, scopeKey: string) => void | Promise<void>
  /** Runs after the server admits the subscription, before its first message. */
  onOpen?: (scopeKey: string) => void
  onError?: (error: unknown, scopeKey: string) => void
  initialRetryDelay?: number
  maxRetryDelay?: number
}

/** Connection lifecycle only; domain hooks own cursors, recovery, and cache updates. */
export function useGrpcStream<Method extends DescMethodServerStreaming>({
  method, scopeKey, enabled = true, request, onMessage, onOpen, onError,
  initialRetryDelay = 1000, maxRetryDelay = 30000,
}: UseGrpcStreamOptions<Method>) {
  const callbacks = useRef({ request, onMessage, onOpen, onError })
  const activeScope = useRef(scopeKey)
  activeScope.current = scopeKey
  const [generation, setGeneration] = useState(0)
  const [isConnected, setIsConnected] = useState(false)
  const [isConnecting, setIsConnecting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [retryCount, setRetryCount] = useState(0)
  const controllerRef = useRef<AbortController | null>(null)

  useEffect(() => {
    callbacks.current = { request, onMessage, onOpen, onError }
  }, [request, onMessage, onOpen, onError])

  useEffect(() => {
    setIsConnected(false)
    setIsConnecting(false)
    setError(null)
    setRetryCount(0)
    if (!scopeKey || !enabled) return
    const scope = scopeKey
    const controller = new AbortController()
    controllerRef.current = controller
    const current = () => !controller.signal.aborted && activeScope.current === scope

    const watch = async () => {
      let retries = 0
      while (current()) {
        setIsConnecting(true)
        let opened = false
        try {
          for await (const message of grpcWebServerStream(
            method, callbacks.current.request(scope), { signal: controller.signal },
          )) {
            if (!current()) return
            if (!opened) {
              opened = true
              retries = 0
              setRetryCount(0)
              setError(null)
              setIsConnected(true)
              setIsConnecting(false)
              callbacks.current.onOpen?.(scope)
            }
            // Await cache writes so a slower earlier message cannot overwrite a later one.
            await callbacks.current.onMessage(message, scope)
            if (!current()) return
          }
        } catch (failure) {
          if (!current()) return
          callbacks.current.onError?.(failure, scope)
          if (failure instanceof GrpcWebError && !failure.failure.retryable) {
            setIsConnected(false)
            setIsConnecting(false)
            setError(failure.message)
            return
          }
        }
        if (!current()) return
        setIsConnected(false)
        setIsConnecting(false)
        retries += 1
        setRetryCount(retries)
        await waitForStreamRetry(streamRetryDelay(retries, initialRetryDelay, maxRetryDelay), controller.signal)
      }
    }
    void watch()
    return () => {
      controller.abort()
      if (controllerRef.current === controller) controllerRef.current = null
    }
  }, [method, scopeKey, enabled, generation, initialRetryDelay, maxRetryDelay])

  const reconnect = useCallback(() => {
    controllerRef.current?.abort()
    setGeneration((value) => value + 1)
  }, [])

  return { isConnected, isConnecting, error, retryCount, reconnect }
}
