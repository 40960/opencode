import { AcpHistoryEntry, type AcpHistorySnapshot } from "@opencode/schema/acp-history"
import { Schema } from "effect"
import { canonicalPath, shutdownProcess, spawnProcess } from "#acp-connection"
import type { AcpBackend } from "./backend.js"
import type { ExternalBinding } from "./mapping.js"

const MAX_BYTES = 8 * 1024 * 1024
const MAX_UPDATES = 10_000
const DRAIN_TIMEOUT_MS = 250

const roles = {
  user_message_chunk: "user",
  agent_message_chunk: "assistant",
  agent_thought_chunk: "thought",
} as const

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
}

function supportsRead(meta: Record<string, unknown> | undefined, key: string) {
  const capability = meta?.[key]
  if (capability === undefined) return false
  if (!record(capability) || ("supported" in capability && typeof capability.supported !== "boolean"))
    throw new Error("Invalid ACP session read capability")
  return capability.supported === true
}

function checkScope(value: Record<string, unknown>, binding: ExternalBinding, accountContext: string) {
  if (
    ("sessionId" in value && value.sessionId !== binding.sessionId) ||
    ("cwd" in value && (typeof value.cwd !== "string" || !value.cwd || canonicalPath(value.cwd) !== binding.cwd)) ||
    ("workspaceID" in value && value.workspaceID !== binding.workspaceID) ||
    ("accountContext" in value && value.accountContext !== accountContext)
  )
    throw new Error("ACP history scope mismatch")
}

function stage() {
  const entries: AcpHistoryEntry[] = []
  const calls = new Map<string, number>()
  let count = 0
  const append = (update: Record<string, unknown>) => {
    if (++count > MAX_UPDATES) throw new Error("ACP history exceeds update limit")
    const kind = update.sessionUpdate
    switch (kind) {
      case "user_message_chunk":
      case "agent_message_chunk":
      case "agent_thought_chunk": {
        const content = update.content
        if (!record(content) || content.type !== "text" || typeof content.text !== "string")
          throw new Error("Invalid or unsupported ACP history chunk")
        entries.push({ type: roles[kind], text: content.text })
        return
      }
      case "tool_call":
      case "tool_call_update": {
        const id = update.toolCallId
        if (typeof id !== "string" || !id) throw new Error("Invalid ACP history tool ID")
        const index = calls.get(id)
        if ((kind === "tool_call") !== (index === undefined)) throw new Error("Out-of-order ACP tool update")
        const previous = index === undefined ? undefined : entries[index]
        const entry = {
          ...previous,
          type: "tool_call",
          toolCallId: id,
          ...(update.title != null ? { title: update.title } : {}),
          ...(update.status != null ? { status: update.status } : {}),
        }
        if (!Schema.is(AcpHistoryEntry)(entry)) throw new Error("Invalid ACP history tool update")
        calls.set(id, index ?? entries.length)
        entries[index ?? entries.length] = entry
        return
      }
      // Non-transcript notifications from a full replay.
      case "session_info_update":
        if (update.title != null && typeof update.title !== "string") throw new Error("Invalid ACP session title")
        return
      case "usage_update":
        if (typeof update.used !== "number" || typeof update.size !== "number") throw new Error("Invalid ACP usage")
        return
      case "current_mode_update":
        if (typeof update.currentModeId !== "string") throw new Error("Invalid ACP mode")
        return
      case "config_option_update":
        if (!Array.isArray(update.configOptions)) throw new Error("Invalid ACP options")
        return
      case "available_commands_update":
        if (!Array.isArray(update.availableCommands)) throw new Error("Invalid ACP commands")
        return
      case "plan":
        if (!Array.isArray(update.entries)) throw new Error("Invalid ACP plan")
        return
      default:
        throw new Error("Unknown ACP history update")
    }
  }
  return { entries, append }
}

// The SDK's notification dispatch and NDJSON decoder can continue after an error.
// Read the two responses and intervening notifications in wire order instead:
// no unawaited handlers, no client requests, and no successful partial replay.
export async function readHistory(options: {
  readonly backend: AcpBackend.Descriptor
  readonly binding: ExternalBinding
  readonly account?: AcpBackend.Account
  readonly accountContext: string
  readonly verify: () => Promise<void>
  readonly onSpawn?: (pid: number) => Promise<void>
  readonly signal: AbortSignal
}): Promise<AcpHistorySnapshot | null> {
  const { backend, binding, account, accountContext, signal } = options
  const { child, exited, reaped, stop } = spawnProcess(backend.command, binding.cwd, signal, account?.env)
  const staged = stage()
  const send = (id: number, method: string, params: object) => {
    signal.throwIfAborted()
    child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n")
  }
  const failed = Promise.withResolvers<never>()
  // Exit or cancellation can precede the asynchronous child identity write.
  // Join that write before teardown, then observe this failure in the RPC race.
  void failed.promise.catch(() => {})
  const interrupt = () => failed.reject(signal.reason)
  signal.addEventListener("abort", interrupt, { once: true })
  child.stdin.on("error", failed.reject)
  // A normal exit can precede the last stdout data event. Only EOF ends the
  // stream, and only a matching response completes the corresponding RPC.
  void exited.promise.catch((cause) => {
    if (child.exitCode !== 0) failed.reject(cause)
  })
  const initialized = Promise.withResolvers<boolean>()
  const drained = Promise.withResolvers<void>()
  let timer: ReturnType<typeof setTimeout> | undefined
  let active: 1 | 2 | undefined = 1
  let snapshot: AcpHistorySnapshot | null | undefined
  let pending = ""
  let startedBeforeRead = false
  const decoder = new TextDecoder("utf-8", { fatal: true })
  const complete = (result: AcpHistorySnapshot | null) => {
    snapshot = result
    // Ask the peer to finish, then validate through stdout EOF. A peer that
    // stays alive on stdin EOF still gets the usual bounded process teardown.
    child.stdin.end()
    timer = setTimeout(drained.resolve, DRAIN_TIMEOUT_MS)
  }
  const consume = async () => {
    let bytes = 0
    for await (const chunk of child.stdout) {
      signal.throwIfAborted()
      bytes += chunk.byteLength
      if (bytes > MAX_BYTES) throw new Error("ACP history exceeds byte limit")
      const lines = (pending + decoder.decode(chunk, { stream: true })).split("\n")
      pending = lines.pop()!
      for (const line of lines) {
        const request = startedBeforeRead ? undefined : active
        startedBeforeRead = false
        const frame: unknown = JSON.parse(line)
        if (!record(frame) || frame.jsonrpc !== "2.0" || "error" in frame) throw new Error("ACP history protocol error")
        if ("method" in frame) {
          const params = frame.params
          if (
            typeof frame.method !== "string" ||
            !frame.method ||
            "id" in frame ||
            "result" in frame ||
            ("params" in frame && !record(params) && !Array.isArray(params))
          )
            throw new Error("Invalid ACP notification")
          if (frame.method !== "session/update") continue
          if (request !== 2 || !record(params) || params.sessionId !== binding.sessionId || !record(params.update))
            throw new Error("Invalid ACP history notification")
          checkScope(params, binding, accountContext)
          checkScope(params.update, binding, accountContext)
          for (const meta of [params._meta, params.update._meta]) {
            if (meta === undefined) continue
            if (!record(meta)) throw new Error("Invalid ACP history metadata")
            checkScope(meta, binding, accountContext)
          }
          staged.append(params.update)
          continue
        }
        const result = frame.result
        if (request === undefined || frame.id !== request || !record(result) || "params" in frame || "error" in result)
          throw new Error("Invalid ACP history response")
        active = undefined
        checkScope(result, binding, accountContext)
        const meta = result._meta
        if (meta !== undefined && !record(meta)) throw new Error("Invalid ACP response metadata")
        if (meta) checkScope(meta, binding, accountContext)
        if (frame.id === 2) {
          complete({ version: 1, entries: staged.entries })
          continue
        }
        if (result.protocolVersion !== 1) throw new Error("Unsupported ACP protocol version")
        const supported = supportsRead(meta, backend.sessionReadCapability ?? "sessionRead")
        if (!supported) complete(null)
        initialized.resolve(supported)
      }
    }
    if (snapshot === undefined) throw new Error("ACP history ended before the response")
    drained.resolve()
  }
  try {
    void consume().catch(failed.reject)
    if (child.pid && options.onSpawn) await options.onSpawn(child.pid)
    send(1, "initialize", { protocolVersion: 1, clientCapabilities: {} })
    if (await Promise.race([initialized.promise, failed.promise])) {
      await Promise.race([failed.promise, options.verify()])
      // A fragmented notification begun before dispatch can be connection
      // traffic, but it cannot belong to the read that hasn't been sent yet.
      startedBeforeRead = pending.length > 0
      active = 2
      send(2, "_session/read", { sessionId: binding.sessionId, cwd: binding.cwd })
    }
    await Promise.race([failed.promise, drained.promise])
    if (pending || decoder.decode()) throw new Error("Incomplete ACP history frame")
    if (snapshot === undefined) throw new Error("ACP history ended before the response")
    return snapshot
  } finally {
    clearTimeout(timer)
    signal.removeEventListener("abort", interrupt)
    await shutdownProcess(reaped, stop)
    signal.throwIfAborted()
  }
}
