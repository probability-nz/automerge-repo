import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { openTransport } from "../src/websocket.js"

class TestWebSocket {
  static sockets: TestWebSocket[] = []
  binaryType = "blob"
  onopen: (() => void) | null = null
  onmessage: ((event: { data: unknown }) => void) | null = null
  onerror: (() => void) | null = null
  onclose: (() => void) | null = null
  close = vi.fn()
  send = vi.fn()
  constructor(readonly url: URL) {
    TestWebSocket.sockets.push(this)
  }
}

describe("owned WebSocket transport", () => {
  let abort: AbortController
  beforeEach(() => {
    vi.stubGlobal("WebSocket", TestWebSocket)
    TestWebSocket.sockets = []
    abort = new AbortController()
  })
  afterEach(() => {
    abort.abort()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })
  function open() {
    return openTransport(new URL("ws://localhost:8080"), abort.signal)
  }

  it("resolves after open, buffers ordered binary frames, and disconnects once", async () => {
    const opening = open()
    const socket = TestWebSocket.sockets[0]
    expect(socket.binaryType).toBe("arraybuffer")
    socket.onmessage!({ data: new Uint8Array([1]).buffer })
    socket.onopen!()
    const transport = await opening
    expect(await transport.recvBytes()).toEqual(new Uint8Array([1]))
    const next = transport.recvBytes()
    socket.onmessage!({ data: new Uint8Array([2]).buffer })
    expect(await next).toEqual(new Uint8Array([2]))
    await transport.sendBytes(new Uint8Array([3]))
    expect(socket.send).toHaveBeenCalledWith(new Uint8Array([3]))
    const callback = vi.fn()
    transport.onDisconnect(callback)
    const pending = expect(transport.recvBytes()).rejects.toThrow(
      "disconnected"
    )
    await transport.disconnect()
    await pending
    await transport.disconnect()
    abort.abort()
    expect(socket.close).toHaveBeenCalledOnce()
    expect(callback).toHaveBeenCalledOnce()
    await expect(transport.sendBytes(new Uint8Array())).rejects.toThrow(
      "disconnected"
    )
  })

  it("cancels while the socket is still opening", async () => {
    const opening = open()
    abort.abort(new Error("cancelled"))
    await expect(opening).rejects.toThrow("cancelled")
    expect(TestWebSocket.sockets[0].close).toHaveBeenCalledOnce()
  })

  it("cancels a stalled handshake by rejecting pending receives", async () => {
    const opening = open()
    TestWebSocket.sockets[0].onopen!()
    const transport = await opening
    const pending = expect(transport.recvBytes()).rejects.toThrow("cancelled")
    abort.abort(new Error("cancelled"))
    await pending
    expect(TestWebSocket.sockets[0].close).toHaveBeenCalledOnce()
  })

  it("rejects a server close before open", async () => {
    const opening = open()
    TestWebSocket.sockets[0].onclose!()
    await expect(opening).rejects.toThrow("closed")
  })

  it("rejects non-binary frames and clears socket handlers", async () => {
    const opening = open()
    const socket = TestWebSocket.sockets[0]
    socket.onopen!()
    const transport = await opening
    const pending = expect(transport.recvBytes()).rejects.toThrow("binary")
    socket.onmessage!({ data: "unexpected text" })
    await pending
    expect(socket.close).toHaveBeenCalledOnce()
    expect(socket.onmessage).toBeNull()
    expect(socket.onclose).toBeNull()
  })

  it.each(["error", "close", "timeout"])(
    "switches only a failed open to HTTPS (%s)",
    async event => {
      vi.useFakeTimers()
      try {
        const fallback = { open: vi.fn(), timeoutMs: 40 }
        const opening = openTransport(
          new URL("wss://relay.test"),
          abort.signal,
          fallback
        )
        const socket = TestWebSocket.sockets[0]
        if (event === "error") socket.onerror!()
        if (event === "close") socket.onclose!()
        if (event === "timeout") await vi.advanceTimersByTimeAsync(40)
        await opening
        expect(socket.close).toHaveBeenCalledOnce()
        expect(fallback.open).toHaveBeenCalledOnce()
        expect(vi.getTimerCount()).toBe(0)
      } finally {
        vi.useRealTimers()
      }
    }
  )

  it("does not fall back after opening, on invalid frames or cancellation", async () => {
    const fallback = { open: vi.fn(), timeoutMs: 100 }
    const connect = () =>
      openTransport(new URL("wss://relay.test"), abort.signal, fallback)
    const first = connect()
    TestWebSocket.sockets[0].onopen!()
    const transport = await first
    TestWebSocket.sockets[0].onerror!()
    await expect(transport.recvBytes()).rejects.toThrow("failed")
    const invalid = connect()
    TestWebSocket.sockets[1].onmessage!({ data: "text" })
    await expect(invalid).rejects.toThrow("binary")
    const cancelled = connect()
    TestWebSocket.sockets[2].onerror!()
    abort.abort()
    await expect(cancelled).rejects.toBe(abort.signal.reason)
    expect(fallback.open).not.toHaveBeenCalled()
  })
})
