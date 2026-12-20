import { expect, it, vi } from "vitest"
import { WebSocketNetworkAdapter } from "../src/index.js"

it.each([
  ["ws://relay.test", "https://relay.test"],
  ["wss://relay.test", "http://relay.test"],
  ["wss://relay.test", "https://user@relay.test"],
  ["wss://relay.test", "https://relay.test/?key"],
  ["wss://relay.test", "https://relay.test/#fragment"],
])("rejects unsafe fallback configuration %s → %s", (url, longPollFallback) => {
  expect(() => new WebSocketNetworkAdapter(url, { longPollFallback })).toThrow(
    TypeError
  )
})

const open = vi.hoisted(() => vi.fn())
vi.mock("@automerge/subduction/slim", () => ({ openLongPollTransport: open }))

it("keeps the native audience and retries WSS first on the same dial", async () => {
  const adapter = new WebSocketNetworkAdapter(
    { url: "wss://example.test", serviceName: "relay" },
    {
      longPollFallback: "https://example.test/relay",
      connectTimeoutMilliseconds: 400,
    }
  )
  const dial = vi.fn<
    import("@automerge/automerge-repo-subduction/slim").SubductionDial
  >(() => ({
    status: { state: "connecting", blocksLookupSettlement: false },
    subscribe: vi.fn(),
    retryNow: vi.fn(),
    close: vi.fn(),
  }))
  adapter.start({ dial, accept: vi.fn() })
  const [dialer, options] = dial.mock.calls[0]
  expect(options.audience).toEqual({ serviceName: "relay" })
  const sockets: { onopen?: () => void }[] = []
  vi.stubGlobal(
    "WebSocket",
    class {
      onopen?: () => void
      close() {}
      constructor() {
        sockets.push(this)
      }
    }
  )
  vi.useFakeTimers()
  try {
    const first = dialer.connect(new AbortController().signal)
    await vi.advanceTimersByTimeAsync(200)
    await first
    expect(open).toHaveBeenCalledExactlyOnceWith("https://example.test/relay")
    const next = dialer.connect(new AbortController().signal)
    sockets[1].onopen!()
    const wire = await next
    await vi.advanceTimersByTimeAsync(500)
    expect(open).toHaveBeenCalledOnce()
    expect(dial).toHaveBeenCalledOnce()
    await wire.disconnect()
  } finally {
    vi.useRealTimers()
    vi.unstubAllGlobals()
    await adapter.stop()
  }
})
