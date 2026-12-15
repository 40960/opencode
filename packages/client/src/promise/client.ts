export * as OpenCode from "./client.js"

import { SharedEvents } from "../shared-events.js"
import { OpenCode } from "./generated/index.js"
import type { ClientOptions } from "./generated/client.js"
import { makeRpc } from "./rpc.js"

export type { ClientOptions, RequestOptions } from "./generated/client.js"

// Declared errors are decoded from the body alone. Callers that need the wire status
// can opt in with a per-request signal, without consuming or rewriting the response.
const observers = new WeakMap<AbortSignal, (status: number) => void>()

export function observeStatus(signal: AbortSignal) {
  let status: number | undefined
  observers.set(signal, (value) => (status = value))
  return () => status
}

export function make(options: ClientOptions) {
  const fetch = options.fetch ?? globalThis.fetch
  const raw = OpenCode.make({
    ...options,
    fetch: Object.assign((input: Parameters<typeof fetch>[0], init?: RequestInit) => {
      const observe = init?.signal && observers.get(init.signal)
      const response = fetch(input, init)
      if (!observe) return response
      return response.then((value) => {
        observe(value.status)
        return value
      })
    }, fetch),
  })
  const events = SharedEvents.make((signal, onActivity) => raw.event.subscribe(undefined, { signal, onActivity }))
  return {
    ...raw,
    rpc: Object.assign(makeRpc(raw, events), raw.rpc),
    event: events,
  }
}
