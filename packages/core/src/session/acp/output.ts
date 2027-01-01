import type {
  RequestPermissionRequest,
  RequestPermissionResponse,
  SessionUpdate,
  ToolCallUpdate,
} from "@agentclientprotocol/sdk"
import { StreamEvent, ToolResultValue } from "@opencode/ai/effect"
import { isDeepStrictEqual } from "node:util"
import { PathAlias } from "../../path-alias.js"
import {
  extractText,
  isRecord,
  parseTodos,
  type NormalizedTool,
  type ToolAdapter,
  type ToolPermission,
  type ToolResult,
} from "./tool.js"
import { TodoTool } from "../../tool/plugin/todo.js"

export type PermissionDenial =
  | { readonly kind: "blocked"; readonly message: string }
  | { readonly kind: "declined" }
  | { readonly kind: "corrected"; readonly feedback: string }
  | { readonly kind: "unsupported" }
  | { readonly kind: "unknown-mcp"; readonly message: string }
  | { readonly kind: "routed"; readonly message: string }
  | { readonly kind: "error"; readonly message: string }

export type ToolFailure = {
  readonly type: "permission.rejected" | "aborted" | "tool.execution"
  readonly message: string
}

export type PermissionRejection = Extract<PermissionDenial, { readonly kind: "declined" | "corrected" }>

/** Adds readable error text from a failed bridge result when metadata only carries `error: true`. */
export function bridgeResultMetadata(
  metadata: Record<string, unknown> | undefined,
  content: ReadonlyArray<{ readonly type: string; readonly text?: string }> | undefined,
): Record<string, unknown> | undefined {
  if (metadata?.error !== true) return metadata
  const text = (content ?? [])
    .flatMap((part) => (part.type === "text" && typeof part.text === "string" ? [part.text] : []))
    .join("\n")
    .trim()
  return { ...metadata, error: text || "Tool execution failed without returning an error message." }
}

export type AskDecision =
  | boolean
  | { readonly allowed: true }
  | { readonly allowed: false; readonly denial?: PermissionDenial }

/** Called only for an operation that maps to a concrete OpenCode permission. */
type Ask = (
  permission: ToolPermission,
  tool: ToolCallUpdate,
  toolID: string,
  signal: AbortSignal,
) => Promise<AskDecision>
type Complete = (id: string, name: string, result: ToolResult) => void
type Fail = (id: string, name: string, result: ToolResult, failure: ToolFailure) => void

export const cancelled = () => ({ outcome: { outcome: "cancelled" as const } })

const pathFields = new Set([
  "path",
  "paths",
  "file",
  "targetfile",
  "target_file",
  "filepath",
  "file_path",
  "absolutepath",
  "searchpath",
  "searchdirectory",
  "directorypath",
  "directory",
  "directories",
  "folder",
  "folders",
  "root",
  "roots",
  "source",
  "destination",
  "target",
  "oldpath",
  "old_path",
  "newpath",
  "new_path",
  "sourcepath",
  "source_path",
  "destinationpath",
  "destination_path",
  "cwd",
  "workdir",
])

function sameValue(key: string | undefined, left: unknown, right: unknown, cwd: string): boolean {
  if (left === right) return true
  if (key && pathFields.has(key.toLowerCase()) && typeof left === "string" && typeof right === "string")
    return PathAlias.same(left, right, cwd)
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false
    const lowerKey = key?.toLowerCase()
    const itemKey =
      lowerKey === "locations" ? "path" : lowerKey !== undefined && pathFields.has(lowerKey) ? lowerKey : undefined
    return left.every((value, index) => sameValue(itemKey, value, right[index], cwd))
  }
  if (isRecord(left) && isRecord(right)) {
    const leftKeys = Object.keys(left)
    if (leftKeys.length !== Object.keys(right).length) return false
    return leftKeys.every((item) => Object.hasOwn(right, item) && sameValue(item, left[item], right[item], cwd))
  }
  return isDeepStrictEqual(left, right)
}

function sameStringList(left: readonly string[], right: readonly string[], cwd: string) {
  return left.length === right.length && left.every((value, index) => PathAlias.same(value, right[index], cwd))
}

function sameOptionalPath(left: string | undefined, right: string | undefined, cwd: string) {
  if (left === undefined || right === undefined) return left === right
  return PathAlias.same(left, right, cwd)
}

function samePermissionTarget(expected: ToolPermission, actual: ToolPermission | undefined, cwd: string) {
  if (!actual || expected.action !== actual.action) return false
  if (expected.action === "edit" && actual.action === "edit") {
    if (!sameStringList(expected.paths, actual.paths, cwd)) return false
    return expected.files.length === 0 || sameValue(undefined, expected.files, actual.files, cwd)
  }
  if (expected.action === "read" && actual.action === "read")
    return sameStringList(expected.paths, actual.paths, cwd)
  if (expected.action === "grep" && actual.action === "grep")
    return expected.pattern === actual.pattern && sameStringList(expected.paths, actual.paths, cwd)
  if (expected.action === "glob" && actual.action === "glob")
    return expected.pattern === actual.pattern && sameStringList(expected.paths, actual.paths, cwd)
  if (expected.action === "websearch" && actual.action === "websearch")
    return expected.query === actual.query
  if (expected.action === "shell" && actual.action === "shell")
    return expected.command === actual.command && sameOptionalPath(expected.cwd, actual.cwd, cwd)
  return isDeepStrictEqual(expected, actual)
}

function sameNormalizedTool(expected: NormalizedTool, actual: NormalizedTool, cwd: string) {
  if (expected.name !== actual.name) return false
  if (!sameValue(undefined, expected.input, actual.input, cwd)) return false
  if (expected.rejection !== undefined || actual.rejection !== undefined) {
    if (expected.rejection?.kind !== actual.rejection?.kind) return false
    if (expected.rejection?.message !== actual.rejection?.message) return false
  }
  if (!expected.permission || !actual.permission) return expected.permission === actual.permission
  return samePermissionTarget(expected.permission, actual.permission, cwd)
}

function mergeUpdate(current: ToolCallUpdate, next: ToolCallUpdate): ToolCallUpdate {
  const merged: Record<string, unknown> = { ...current }
  for (const [key, value] of Object.entries(next)) {
    if (value !== undefined && value !== null) merged[key] = value
  }
  if (isRecord(current.rawInput) && isRecord(next.rawInput)) merged.rawInput = { ...current.rawInput, ...next.rawInput }
  return merged as ToolCallUpdate
}

function fillsMissingTarget(current: ToolCallUpdate, next: ToolCallUpdate, cwd: string) {
  const unchanged = (key: string | undefined, before: unknown, after: unknown) =>
    before == null || after == null || sameValue(key, before, after, cwd)
  const incoming = next.rawInput
  const previous = current.rawInput
  const inputMatches =
    isRecord(previous) && isRecord(incoming)
      ? Object.entries(incoming).every(
          ([key, value]) => !Object.hasOwn(previous, key) || sameValue(key, previous[key], value, cwd),
        )
      : unchanged(undefined, previous, incoming)
  const previousDiffs = current.content?.filter((item) => item.type === "diff")
  const diffs = next.content?.filter((item) => item.type === "diff")
  return (
    unchanged(undefined, current.kind, next.kind) &&
    unchanged(undefined, current.name, next.name) &&
    (!current.locations?.length || unchanged("locations", current.locations, next.locations)) &&
    inputMatches &&
    (!previousDiffs?.length || unchanged(undefined, previousDiffs, diffs))
  )
}

function fillMissingDisplayInput(current: Record<string, unknown>, incoming: Record<string, unknown>) {
  let changed = false
  const next: Record<string, unknown> = { ...current }
  for (const [key, value] of Object.entries(incoming)) {
    if (value === undefined || Object.hasOwn(next, key)) continue
    next[key] = value
    changed = true
  }
  return changed ? next : current
}

const permissionKinds = new Set(["read", "edit", "execute", "fetch"])
const permissionNames = new Set(["read", "edit", "write", "shell", "webfetch"])

const UNSUPPORTED_PERMISSION =
  "[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]"

function formatPermissionDenial(denial: PermissionDenial): string {
  switch (denial.kind) {
    case "blocked":
      return `[Denied by OpenCode permission policy: ${denial.message}]`
    case "declined":
      return "[Permission declined by user.]"
    case "corrected":
      return `[Permission rejected by user: ${denial.feedback}]`
    case "unsupported":
      return UNSUPPORTED_PERMISSION
    case "unknown-mcp":
      return `[Rejected by OpenCode: ${denial.message}]`
    case "routed":
      return `[Blocked by OpenCode shell routing: ${denial.message}]`
    case "error":
      return `[OpenCode permission check failed: ${denial.message}]`
  }
}

export function formatPermissionDenialSummary(denials: readonly PermissionDenial[]): string {
  const unique: string[] = []
  for (const denial of denials) {
    const line =
      denial.kind === "blocked"
        ? `OpenCode permission policy blocked a requested tool call (${denial.message}).`
        : denial.kind === "corrected"
          ? `Permission for a requested tool call was rejected by user (${denial.feedback}).`
          : denial.kind === "unsupported"
            ? "An ACP tool call had no matching OpenCode permission and was rejected by default."
            : denial.kind === "unknown-mcp"
              ? denial.message
              : denial.kind === "routed"
                ? `OpenCode intercepted a native ACP shell call: ${denial.message}`
                : denial.kind === "error"
                  ? `OpenCode could not evaluate a permission request: ${denial.message}`
                  : "Permission for a requested tool call was declined by user."
    if (!unique.includes(line)) unique.push(line)
  }
  return unique.join("\n")
}

function failureFor(denial: PermissionDenial | undefined, message: string): ToolFailure {
  if (
    denial?.kind === "blocked" ||
    denial?.kind === "corrected" ||
    denial?.kind === "declined" ||
    denial?.kind === "unsupported" ||
    denial?.kind === "unknown-mcp" ||
    denial?.kind === "routed"
  )
    return { type: "permission.rejected", message }
  return { type: "tool.execution", message }
}

function failureDiagnostic(update: ToolCallUpdate, metadata?: Record<string, unknown>) {
  const raw = update.rawOutput
  if (typeof raw === "string" && raw.trim()) return raw.trim()
  if (isRecord(raw)) {
    const stderr = typeof raw.stderr === "string" ? raw.stderr.trim() : ""
    const error = typeof raw.error === "string" ? raw.error.trim() : ""
    if (stderr || error) return [stderr, error].filter(Boolean).join("\n")
    const exitCode = [raw.exit_code, raw.exitCode, raw.code].find(
      (value): value is number => typeof value === "number" && Number.isFinite(value),
    )
    if (exitCode !== undefined) return `[exit code: ${exitCode}]`
    const diagnosticKeys = ["exit_code", "exitCode", "stderr", "error", "code", "detail"]
    if (diagnosticKeys.some((key) => raw[key] !== undefined && raw[key] !== null && raw[key] !== ""))
      return JSON.stringify(raw)
  }
  if (isRecord(metadata)) {
    if (isRecord(metadata.error)) return JSON.stringify(metadata.error)
    if (typeof metadata.error === "string" && metadata.error.trim()) return metadata.error.trim()
    const diagnosticKeys = ["exit_code", "exitCode", "stderr", "code", "detail"]
    if (diagnosticKeys.some((key) => metadata[key] !== undefined && metadata[key] !== null && metadata[key] !== ""))
      return JSON.stringify(metadata)
  }
  return undefined
}

const MAX_PROGRESS_OUTPUT_CHARS = 8_192

function capProgressOutput(text: string | undefined): string | undefined {
  if (text === undefined) return undefined
  if (text.length <= MAX_PROGRESS_OUTPUT_CHARS) return text
  return `${text.slice(0, MAX_PROGRESS_OUTPUT_CHARS - 1)}…`
}

export function output(
  adapter: ToolAdapter,
  emitEvent: (event: StreamEvent) => void,
  ask: Ask,
  progress: (
    id: string,
    update: ToolCallUpdate,
    input?: Record<string, unknown>,
    bridgeMetadata?: Record<string, unknown>,
    outputText?: string,
  ) => void,
  signal: AbortSignal,
  options?: {
    noticePrefix?: string
    quotaBannerCandidate?: (text: string) => boolean
    cwd?: string
    complete?: Complete
    fail?: Fail
    permissionSignal?: AbortSignal
    onPermissionRejection?: (denial: PermissionRejection) => void
  },
) {
  const permSignal = options?.permissionSignal ?? signal
  const cwd = options?.cwd ?? "."
  let beforeEmitHook: ((event: StreamEvent) => void) | undefined
  const emit = (event: StreamEvent) => {
    const hook = beforeEmitHook
    if (hook) hook(event)
    emitEvent(event)
  }
  type Entry = NormalizedTool & {
    id: string
    settled: boolean
    published: boolean
    conflicting: boolean
    supplemented: boolean
    claimed?: boolean
    bridgeApproved?: boolean
    bridgeProgress?: Record<string, unknown>
    bridgeMetadata?: Record<string, unknown>
    lastProgressOutput?: string
    publishedUpdate?: ToolCallUpdate
    update: ToolCallUpdate
    review?: {
      tool: { name: string; input: Record<string, unknown>; permission: ToolPermission }
      rawInput: unknown
      update: ToolCallUpdate
    }
    pending?: Promise<AskDecision>
  }
  const tools = new Map<string, Entry>()
  const unsupported = new Set<string>()
  const denials = new Map<string, PermissionDenial>()
  // A trailing, short, standalone text block can be a provider quota banner; hold it until we know
  // whether it matched, so an earlier reply or tool call never publishes the banner as assistant text.
  const prefix = options?.noticePrefix
  const bannerCandidate =
    options?.quotaBannerCandidate ??
    (prefix
      ? (text: string) => {
          const trimmed = text.trimStart()
          if (!prefix || !trimmed) return true
          return trimmed.startsWith(prefix[0]!) && text.trim().length <= 1024
        }
      : undefined)
  let pendingBanner: string | undefined
  let streamLineStart = true
  let streamMessageId: string | undefined
  let active: { type: "text" | "reasoning"; id: string } | undefined
  let wrote = false
  let wroteText = false
  let hadTool = false
  let ended = false
  const emitProgress = (entry: Entry, outputText?: string) => {
    const title = adapter.title?.(entry.name, entry.update, entry.input)
    progress(
      entry.id,
      title ? { ...entry.update, title } : entry.update,
      entry.supplemented ? entry.input : undefined,
      entry.bridgeProgress,
      outputText,
    )
  }
  const endActive = () => {
    if (!active) return
    emit(active.type === "text" ? StreamEvent.textEnd({ id: active.id }) : StreamEvent.reasoningEnd({ id: active.id }))
    active = undefined
  }
  const updateLineStart = (text: string) => {
    for (const char of text) {
      if (char === "\n" || char === "\r" || char === "\u2028" || char === "\u2029") streamLineStart = true
      else if (streamLineStart && char !== " " && char !== "\t" && char !== "\uFEFF") streamLineStart = false
    }
  }
  const write = (type: "text" | "reasoning", text: string) => {
    wrote = true
    if (type === "text") updateLineStart(text)
    if (type === "text" && text.trim().length > 0) wroteText = true
    if (active?.type !== type) {
      endActive()
      active = { type, id: crypto.randomUUID() }
      emit(type === "text" ? StreamEvent.textStart({ id: active.id }) : StreamEvent.reasoningStart({ id: active.id }))
    }
    const delta = { id: active.id, text }
    emit(type === "text" ? StreamEvent.textDelta(delta) : StreamEvent.reasoningDelta(delta))
  }
  const flushBanner = () => {
    if (pendingBanner) write("text", pendingBanner)
    pendingBanner = undefined
  }
  const findBannerSuffix = (text: string, lineStart: boolean) => {
    if (!prefix || !bannerCandidate) return undefined
    const marker = prefix[0]!
    let atLineStart = lineStart
    for (let index = 0; index < text.length; index++) {
      const char = text[index]!
      if (char === "\n" || char === "\r" || char === "\u2028" || char === "\u2029") {
        atLineStart = true
        continue
      }
      if (!atLineStart) continue
      if (char === " " || char === "\t" || char === "\uFEFF") continue
      if (char !== marker) {
        atLineStart = false
        continue
      }
      const suffix = text.slice(index)
      if (bannerCandidate(suffix)) return { index, suffix }
      atLineStart = false
    }
    return undefined
  }
  const writeStreamText = (text: string) => {
    if (!prefix || !bannerCandidate) {
      write("text", text)
      return
    }
    const combined = pendingBanner === undefined ? text : pendingBanner + text
    const startsLine = pendingBanner === undefined ? streamLineStart : true
    pendingBanner = undefined
    const split = findBannerSuffix(combined, startsLine)
    if (!split) {
      write("text", combined)
      return
    }
    const leading = combined.slice(0, split.index)
    if (leading.trim() === "") {
      pendingBanner = leading + split.suffix
      return
    }
    write("text", leading)
    pendingBanner = split.suffix
  }
  const tool = (update: ToolCallUpdate, request = false) => {
    wrote = true
    endActive()
    let entry = tools.get(update.toolCallId)
    if (!entry) {
      entry = {
        id: crypto.randomUUID(),
        ...adapter.normalize(update, options?.cwd),
        update,
        settled: false,
        published: false,
        conflicting: false,
        supplemented: false,
      }
      tools.set(update.toolCallId, entry)
    }
    if (entry.settled) return entry
    if (!entry.published && !fillsMissingTarget(entry.update, update, cwd)) entry.conflicting = true
    entry.update = mergeUpdate(entry.update, update)
    const terminal = entry.update.status === "completed" || entry.update.status === "failed"
    let justPublished = false
    if (!entry.published) {
      const translated = adapter.normalize(entry.update, options?.cwd)
      const incomplete =
        !translated.permission &&
        (permissionKinds.has(entry.update.kind ?? "") ||
          permissionNames.has(translated.name) ||
          (entry.update.kind == null &&
            entry.update.name == null &&
            (entry.update.rawInput == null ||
              (isRecord(entry.update.rawInput) && Object.keys(entry.update.rawInput).length === 0))) ||
          adapter.waitForInput?.(translated.name, translated.input) === true)
      if (!terminal && !request && incomplete) return entry
      Object.assign(entry, translated, { published: true, publishedUpdate: entry.update })
      justPublished = true
      hadTool = true
      emit(StreamEvent.toolCall({ id: entry.id, name: entry.name, providerExecuted: true, input: entry.input }))
    } else if (!entry.review && !entry.permission) {
      // Keep approval targets locked once published, while allowing non-permission display fields
      // that arrive in later updates (such as subagent type/prompt) to fill missing keys.
      const translated = adapter.normalize(entry.update, options?.cwd)
      if (translated.name === entry.name && !translated.permission) {
        const nextInput = fillMissingDisplayInput(entry.input, translated.input)
        if (nextInput !== entry.input) {
          entry.input = nextInput
          entry.supplemented = true
        }
      }
    }
    if (!terminal) {
      const candidate = capProgressOutput(extractText(justPublished ? entry.update.content : update.content))
      const outputText =
        candidate !== undefined && candidate !== entry.lastProgressOutput ? candidate : undefined
      if (outputText !== undefined) entry.lastProgressOutput = outputText
      emitProgress(entry, outputText)
      return entry
    }
    entry.settled = true
    const formattedResult = adapter.format(entry.name, entry.update, entry.input, options?.cwd)
    const rawResult = entry.bridgeMetadata
      ? { ...formattedResult, metadata: { ...formattedResult.metadata, ...entry.bridgeMetadata } }
      : formattedResult
    const result = entry.supplemented
      ? {
          ...rawResult,
          metadata: {
            ...rawResult.metadata,
            acpInput: entry.input,
          },
        }
      : rawResult
    const denial = denials.get(entry.id)
    const bridgeErrorValue = entry.bridgeMetadata?.error
    const bridgeErrorText =
      typeof bridgeErrorValue === "string" && bridgeErrorValue.trim() ? bridgeErrorValue.trim() : undefined
    const bridgeError = bridgeErrorValue === true || bridgeErrorText !== undefined
    const failed = entry.update.status === "failed" || denial !== undefined || bridgeError
    const resultWithStatus =
      failed && result.metadata?.status === "completed"
        ? { ...result, metadata: { ...result.metadata, status: "failed" } }
        : result
    const notices = [
      ...(unsupported.has(entry.id) && denial?.kind !== "unsupported" ? [UNSUPPORTED_PERMISSION] : []),
      ...(denial ? [formatPermissionDenial(denial)] : []),
    ].filter((note) => !resultWithStatus.text.includes(note))
    const withNotice =
      notices.length > 0
        ? {
            ...resultWithStatus,
            text: [resultWithStatus.text.trim() ? resultWithStatus.text : "", ...notices].filter(Boolean).join("\n"),
          }
        : resultWithStatus
    const preferred =
      failed &&
      bridgeErrorText !== undefined &&
      entry.update.status !== "failed" &&
      bridgeErrorText !== withNotice.text.trim()
        ? {
            ...withNotice,
            text: [bridgeErrorText, ...notices.filter((note) => !bridgeErrorText.includes(note))].join("\n"),
          }
        : withNotice
    const diagnostic =
      failed && !preferred.text.trim() ? failureDiagnostic(entry.update, resultWithStatus.metadata) : undefined
    const formatted =
      failed && !preferred.text.trim()
        ? {
            ...preferred,
            text:
              diagnostic ??
              (entry.name === "shell"
                ? "Shell command failed without returning output."
                : "Tool execution failed without returning output."),
          }
        : preferred
    if (failed) {
      if (!options?.fail) {
        emit(
          StreamEvent.toolResult({
            id: entry.id,
            name: entry.name,
            providerExecuted: true,
            result: ToolResultValue.make(formatted.text, "error"),
          }),
        )
        return entry
      }
      options.fail(entry.id, entry.name, formatted, failureFor(denial, formatted.text))
      return entry
    }
    if (options?.complete) {
      options.complete(entry.id, entry.name, formatted)
      return entry
    }
    emit(
      StreamEvent.toolResult({
        id: entry.id,
        name: entry.name,
        providerExecuted: true,
        result: ToolResultValue.make(formatted.text, "text"),
      }),
    )
    return entry
  }
  return {
    claimBridge(server: string, name: string, args: Record<string, unknown>) {
      const matches = [...tools.values()].filter((entry) => {
        if (entry.settled || entry.claimed || entry.pending) return false
        if (entry.review) {
          return (
            entry.bridgeApproved &&
            entry.review.tool.permission.action === "bridge" &&
            entry.review.tool.permission.server === server &&
            entry.review.tool.permission.tool === name &&
            (isDeepStrictEqual(entry.review.tool.input, args) ||
              adapter.bridgeArgumentsMatch?.(entry.review.update, entry.review.tool.input, args) === true)
          )
        }
        return (
          entry.published &&
          !entry.conflicting &&
          !unsupported.has(entry.id) &&
          entry.permission?.action === "bridge" &&
          entry.permission.server === server &&
          entry.permission.tool === name &&
          (isDeepStrictEqual(entry.input, args) ||
            adapter.bridgeArgumentsMatch?.(entry.publishedUpdate ?? entry.update, entry.input, args) === true)
        )
      })
      const first = matches[0]
      if (!first) return
      first.claimed = true
      return first.id
    },
    bridgeProgress(id: string, metadata: Record<string, unknown>) {
      if (ended || signal.aborted) return
      const entry = [...tools.values()].find((item) => item.id === id && item.published && item.claimed && !item.settled)
      if (!entry) return
      entry.bridgeProgress = metadata
      emitProgress(entry)
    },
    bridgeResult(id: string, metadata: Record<string, unknown> | undefined) {
      if (!metadata) return
      const entry = [...tools.values()].find((item) => item.id === id && item.claimed && !item.settled)
      if (entry) entry.bridgeMetadata = metadata
    },
    wrote: () => wrote,
    wroteText: () => wroteText,
    permissionDenials: () => [...denials.values()],
    settleDeniedTools() {
      for (const entry of tools.values()) {
        if (entry.settled || !entry.published) continue
        const denial = denials.get(entry.id)
        const notices = [
          ...(unsupported.has(entry.id) && denial?.kind !== "unsupported" ? [UNSUPPORTED_PERMISSION] : []),
          ...(denial ? [formatPermissionDenial(denial)] : []),
        ]
        if (notices.length === 0) continue
        entry.settled = true
        const text = notices.join("\n")
        if (options?.fail) {
          options.fail(entry.id, entry.name, { text, metadata: { status: "failed" } }, failureFor(denial, text))
        } else {
          emit(
            StreamEvent.toolResult({
              id: entry.id,
              name: entry.name,
              providerExecuted: true,
              result: ToolResultValue.make(text, "error"),
            }),
          )
        }
      }
    },
    appendText(text: string) {
      if (!text.trim()) return
      write("text", text)
      endActive()
    },
    update(update: SessionUpdate) {
      if (signal.aborted) return
      if (update.sessionUpdate === "tool_call" || update.sessionUpdate === "tool_call_update") {
        let prepared = false
        beforeEmitHook = (event) => {
          if (prepared || (event.type !== "tool-call" && event.type !== "tool-result")) return
          prepared = true
          flushBanner()
          streamLineStart = true
        }
        try {
          tool(update)
        } finally {
          beforeEmitHook = undefined
        }
        return
      }
      if (update.sessionUpdate === "plan") {
        const todos = parseTodos(update.entries)
        if (!todos) return
        flushBanner()
        streamLineStart = true
        wrote = true
        endActive()
        const id = crypto.randomUUID()
        emit(StreamEvent.toolCall({ id, name: TodoTool.name, providerExecuted: true, input: { todos } }))
        const summary = TodoTool.summarize(todos)
        if (options?.complete) {
          options.complete(id, TodoTool.name, { text: summary, metadata: { todos } })
          return
        }
        emit(
          StreamEvent.toolResult({
            id,
            name: TodoTool.name,
            providerExecuted: true,
            result: ToolResultValue.make(summary, "text"),
          }),
        )
        return
      }
      if (update.sessionUpdate !== "agent_message_chunk" && update.sessionUpdate !== "agent_thought_chunk") return
      if (update.content.type !== "text" || !update.content.text) return
      if (update.sessionUpdate === "agent_message_chunk") {
        const messageId =
          "messageId" in update && typeof update.messageId === "string" && update.messageId ? update.messageId : undefined
        if (messageId !== undefined) {
          if (streamMessageId === undefined) {
            streamMessageId = messageId
          } else if (messageId !== streamMessageId) {
            if (pendingBanner !== undefined) flushBanner()
            streamMessageId = messageId
            streamLineStart = true
          }
        }
        writeStreamText(update.content.text)
      } else {
        flushBanner()
        streamLineStart = true
        write("reasoning", update.content.text)
      }
    },
    async permission(request: RequestPermissionRequest): Promise<RequestPermissionResponse> {
      if (permSignal.aborted) return cancelled()
      const choices = request.options
      // OpenCode owns persistent permission rules; never hand "always" decisions back to the agent.
      const allow = choices.find((option) => option.kind === "allow_once")
      const reject = choices.find((option) => option.kind === "reject_once")
      const denied = () =>
        reject ? { outcome: { outcome: "selected" as const, optionId: reject.optionId } } : cancelled()
      const existing = tools.get(request.toolCall.toolCallId)
      if (existing?.settled) return cancelled()
      const candidate = existing ? mergeUpdate(existing.update, request.toolCall) : request.toolCall
      const translated = adapter.normalize(candidate, options?.cwd)
      const review = existing?.review
      const matches = () => {
        if (!existing) return true
        if (existing.conflicting) return false
        if (review)
          return (
            sameNormalizedTool(translated, review.tool, cwd) &&
            sameValue(undefined, candidate.rawInput, review.rawInput, cwd)
          )
        if (!fillsMissingTarget(existing.update, request.toolCall, cwd)) return false
        if (!existing.published) return true
        return (
          translated.name === existing.name &&
          Object.entries(existing.input).every(([key, value]) =>
            sameValue(key, value, translated.input[key], cwd),
          ) &&
          (!existing.permission || samePermissionTarget(existing.permission, translated.permission, cwd))
        )
      }
      if (!matches() || !translated.permission) {
        const entry = existing?.published ? existing : tool(existing ? existing.update : request.toolCall, true)
        if (translated.rejection) {
          if (!denials.has(entry.id))
            denials.set(entry.id, { kind: "unknown-mcp", message: translated.rejection.message })
          return denied()
        }
        unsupported.add(entry.id)
        if (!denials.has(entry.id)) denials.set(entry.id, { kind: "unsupported" })
        return denied()
      }
      const entry = tool(request.toolCall, true)
      if (entry.settled || !allow) return cancelled()
      const approved = {
        name: translated.name,
        input: translated.input,
        permission: translated.permission,
      }
      const rawInput = entry.update.rawInput
      entry.review = { tool: approved, rawInput, update: entry.update }
      entry.input = approved.input
      entry.permission = approved.permission
      const pending = (entry.pending ??= ask(approved.permission, entry.update, entry.id, permSignal))
      const decision = await pending.finally(() => {
        if (entry.pending === pending) entry.pending = undefined
      })
      if (permSignal.aborted || entry.settled) return cancelled()
      if (typeof decision === "boolean") {
        if (!decision) return denied()
      } else if (!decision.allowed) {
        if (decision.denial) {
          denials.set(entry.id, decision.denial)
          if (decision.denial.kind === "declined" || decision.denial.kind === "corrected")
            options?.onPermissionRejection?.(decision.denial)
        }
        return denied()
      }
      const current = adapter.normalize(entry.update, cwd)
      const currentMatches =
        current.name === approved.name &&
        sameValue(undefined, current.input, approved.input, cwd) &&
        current.permission !== undefined &&
        samePermissionTarget(approved.permission, current.permission, cwd)
      if (!currentMatches || !sameValue(undefined, entry.update.rawInput, rawInput, cwd)) {
        unsupported.add(entry.id)
        if (!denials.has(entry.id)) denials.set(entry.id, { kind: "unsupported" })
        return cancelled()
      }
      if (approved.permission.action === "bridge") entry.bridgeApproved = true
      return { outcome: { outcome: "selected" as const, optionId: allow.optionId } }
    },
    hasTools() {
      return hadTool
    },
    hasUnsettledTools() {
      for (const entry of tools.values()) {
        if (!entry.settled) return true
      }
      return false
    },
    ownsTool(toolCallId: string) {
      return tools.has(toolCallId)
    },
    end<T = string>(detect?: (text: string) => T | undefined): T | undefined {
      ended = true
      const quota = pendingBanner !== undefined ? detect?.(pendingBanner) : undefined
      if (quota) pendingBanner = undefined
      else flushBanner()
      endActive()
      for (const entry of tools.values()) {
        if (entry.published || entry.settled) continue
        const translated = adapter.normalize(entry.update, options?.cwd)
        if (adapter.waitForInput?.(translated.name, translated.input) !== true) continue
        Object.assign(entry, translated, { published: true })
        hadTool = true
        emit(StreamEvent.toolCall({ id: entry.id, name: entry.name, providerExecuted: true, input: entry.input }))
      }
      return quota
    },
  }
}
