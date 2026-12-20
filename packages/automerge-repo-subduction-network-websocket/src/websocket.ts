import type * as N from "@automerge/subduction/slim"

export interface Fallback {
  open(): Promise<N.Transport>
  timeoutMs: number
}

class SocketFailure extends Error {}

/** One fresh wire per native attempt. Aborting an unfinished open closes its socket. */
export async function openTransport(
  url: URL,
  signal: AbortSignal,
  fallback?: Fallback
): Promise<N.Transport> {
  signal.throwIfAborted()
  const socket = new WebSocket(url)
  socket.binaryType = "arraybuffer"
  const frames: Uint8Array[] = []
  const receivers: {
    resolve(bytes: Uint8Array): void
    reject(cause: unknown): void
  }[] = []
  const callbacks = new Set<() => void>()
  let ended = false
  let failure: unknown
  let resolveOpen!: () => void
  let rejectOpen!: (cause: unknown) => void
  const opened = new Promise<void>((resolve, reject) => {
    resolveOpen = resolve
    rejectOpen = reject
  })
  const finish = (cause: unknown) => {
    if (ended) return
    ended = true
    failure = cause
    signal.removeEventListener("abort", abort)
    socket.onopen = socket.onmessage = socket.onerror = socket.onclose = null
    socket.close()
    frames.length = 0
    rejectOpen(cause)
    for (const receiver of receivers.splice(0)) receiver.reject(cause)
    for (const callback of callbacks) callback()
    callbacks.clear()
  }
  const abort = () => finish(signal.reason)
  signal.addEventListener("abort", abort, { once: true })
  socket.onopen = resolveOpen
  socket.onclose = () =>
    finish(new SocketFailure("Subduction WebSocket closed"))
  socket.onerror = () =>
    finish(new SocketFailure("Subduction WebSocket failed"))
  socket.onmessage = event => {
    if (!(event.data instanceof ArrayBuffer)) {
      finish(new Error("Expected a binary Subduction WebSocket frame"))
      return
    }
    const bytes = new Uint8Array(event.data)
    const receiver = receivers.shift()
    if (receiver) receiver.resolve(bytes)
    else frames.push(bytes)
  }
  const transport: N.Transport = {
    async sendBytes(bytes) {
      if (ended) throw failure
      socket.send(new Uint8Array(bytes))
    },
    async recvBytes() {
      if (ended) throw failure
      const frame = frames.shift()
      if (frame) return frame
      return new Promise((resolve, reject) =>
        receivers.push({ resolve, reject })
      )
    },
    async disconnect() {
      finish(new Error("Subduction transport disconnected"))
    },
    onDisconnect(callback) {
      if (ended) callback()
      else callbacks.add(callback)
    },
  }
  // Only the open is eligible for fallback. Authentication belongs to the dial.
  const timer =
    fallback &&
    setTimeout(
      () => finish(new SocketFailure("Subduction WebSocket open timed out")),
      fallback.timeoutMs
    )
  try {
    await opened
    return transport
  } catch (cause) {
    signal.throwIfAborted()
    if (fallback && cause instanceof SocketFailure) return fallback.open()
    throw cause
  } finally {
    clearTimeout(timer)
  }
}
