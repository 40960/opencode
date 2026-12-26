import type { ToolCallUpdate } from "@agentclientprotocol/sdk"
import type { FileDiff } from "@opencode/schema/file-diff"
import type { Tool } from "@opencode/schema/tool"
import path from "node:path"
import { isDeepStrictEqual } from "node:util"
import { Mime } from "../../mime.js"
import { PathAlias } from "../../path-alias.js"
import { ReadToolFileSystem } from "../../tool/read-filesystem.js"
import { fileDiff } from "../../tool/plugin/file-diff.js"
import { AcpToolBridge } from "./bridge.js"
import type { TodoTool } from "../../tool/plugin/todo.js"

export type ToolPermission =
  | { action: "bridge"; server: string; tool: string }
  | { action: "shell"; command: string; cwd?: string }
  | { action: "webfetch"; url: string }
  | { action: "websearch"; query: string }
  | { action: "read"; paths: string[] }
  | { action: "edit"; paths: string[]; files: FileDiff.Info[] }
  | { action: "grep"; paths: string[]; pattern: string }
  | { action: "glob"; paths: string[]; pattern: string }

export type ToolRejection = { readonly kind: "unknown-mcp"; readonly message: string }

export type NormalizedTool = {
  name: string
  input: Record<string, unknown>
  permission?: ToolPermission
  rejection?: ToolRejection
}

export type ToolResult = {
  text: string
  files?: readonly Tool.FileContent[]
  metadata?: Record<string, unknown>
}

export type ToolAdapter = {
  normalize: (update: ToolCallUpdate, cwd?: string) => NormalizedTool
  bridgeArgumentsMatch?: (update: ToolCallUpdate, approved: Record<string, unknown>, args: Record<string, unknown>) => boolean
  fromSubagent?: (update: ToolCallUpdate) => boolean
  format: (name: string, update: ToolCallUpdate, input: Record<string, unknown>, cwd?: string) => ToolResult
  title?: (name: string, update: ToolCallUpdate, input: Record<string, unknown>) => string | undefined
  waitForInput?: (name: string, input: Record<string, unknown>) => boolean
}

// Unmapped ACP tools avoid colliding with OpenCode's built-in tool renderers.
const builtinToolNames = new Set([
  "read",
  "edit",
  "write",
  "patch",
  "apply_patch",
  "execute",
  "shell",
  "bash",
  "grep",
  "glob",
  "list",
  "webfetch",
  "websearch",
  "subagent",
  "task",
  "question",
  "skill",
  "todowrite",
  "todoread",
])

const kindNames: Record<string, string> = {
  read: "read_file",
  edit: "edit_file",
  delete: "delete_file",
  move: "move_file",
  search: "search_files",
  execute: "run_command",
  fetch: "fetch_url",
  other: "agent_tool",
}

export const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value)

function todoStatus(status: unknown): TodoTool.Info["status"] {
  if (status === "done" || status === "completed") return "completed"
  if (status === "in_progress") return "in_progress"
  if (status === "skipped" || status === "failed" || status === "cancelled") return "cancelled"
  return "pending"
}

export function parseTodos(items: unknown): TodoTool.Info[] | undefined {
  if (!Array.isArray(items)) return undefined
  const todos: TodoTool.Info[] = []
  for (const item of items) {
    if (!isRecord(item)) continue
    const content = firstString(item, "title", "content")
    if (!content) continue
    todos.push({ content, status: todoStatus(item.status) })
  }
  return todos
}

export function firstString(record: Record<string, unknown> | undefined, ...keys: string[]) {
  if (!record) return undefined
  for (const key of keys) {
    const value = record[key]
    if (typeof value === "string" && value.length > 0) return value
  }
  return undefined
}

export function firstDefinedString(record: Record<string, unknown> | undefined, ...keys: string[]) {
  if (!record) return undefined
  for (const key of keys) {
    const value = record[key]
    if (typeof value === "string") return value
  }
  return undefined
}

function fallbackToolName(update: ToolCallUpdate) {
  const raw = (update.name ?? kindNames[update.kind ?? ""] ?? update.kind ?? "agent_tool").replace(
    /[^a-zA-Z0-9_-]/g,
    "_",
  )
  if (!raw) return "agent_tool"
  const lower = raw.toLowerCase()
  if (builtinToolNames.has(lower)) return kindNames[lower] ?? `agent_${raw}`
  return raw
}

export function unmappedTool(update: ToolCallUpdate): NormalizedTool {
  const raw = isRecord(update.rawInput) ? update.rawInput : undefined
  return {
    name: fallbackToolName(update),
    input: {
      ...(raw ?? {}),
      ...(update.title ? { title: update.title } : {}),
      ...(update.locations?.length ? { locations: update.locations } : {}),
      ...(raw === undefined && update.rawInput !== undefined ? { input: update.rawInput } : {}),
    },
  }
}

export function extractText(content: ToolCallUpdate["content"]) {
  if (!Array.isArray(content)) return undefined
  const parts: string[] = []
  for (const item of content) {
    if (!isRecord(item) || item.type !== "content" || !isRecord(item.content)) continue
    if (item.content.type === "text" && typeof item.content.text === "string") parts.push(item.content.text)
  }
  return parts.length ? parts.join("\n") : undefined
}

const MAX_RESOURCE_NAME_LENGTH = 255
const MAX_MEDIA_BYTES = ReadToolFileSystem.MAX_MEDIA_INGEST_BYTES
const IMAGE_MIMES = new Set([...ReadToolFileSystem.MEDIA_MIMES].filter((mime) => mime.startsWith("image/")))

function decodePercent(segment: string) {
  return segment.replace(/(?:%[0-9a-f]{2})+/gi, (encoded) =>
    new TextDecoder().decode(
      Uint8Array.from(encoded.match(/%[0-9a-f]{2}/gi) ?? [], (escape) => Number.parseInt(escape.slice(1), 16)),
    ),
  )
}

function sanitizeResourceName(segment: string) {
  const cleaned = decodePercent(segment)
    .replace(/[\u0000-\u001f\u007f-\u009f\u202a-\u202e\u2066-\u2069]/g, "")
    .replace(/[\\/]/g, "")
    .trim()
  return Array.from(cleaned).slice(0, MAX_RESOURCE_NAME_LENGTH).join("")
}

function resourceName(uri: unknown): string | undefined {
  if (typeof uri !== "string") return undefined
  const trimmed = uri.trim()
  if (!trimmed || /^data:/i.test(trimmed)) return undefined
  const parsed = URL.parse(trimmed)
  if (parsed?.protocol === "data:") return undefined
  const pathname = parsed?.pathname ?? trimmed.split(/[?#]/, 1)[0]
  const segment = pathname.split(/[\\/]/).filter(Boolean).at(-1)
  if (!segment) return undefined
  const name = sanitizeResourceName(segment)
  if (!name || name === "." || name === "..") return undefined
  return name
}

function normalizeBase64(value: unknown): string | undefined {
  if (typeof value !== "string" || !Mime.isValidBase64(value)) return undefined
  const compact = value.replace(/\s+/g, "")
  return compact + "=".repeat((4 - (compact.length % 4)) % 4)
}

function decodedBase64Bytes(base64: string) {
  const padding = base64.endsWith("==") ? 2 : base64.endsWith("=") ? 1 : 0
  return (base64.length / 4) * 3 - padding
}

type MediaKind = "image" | "audio" | "resource"

function supportedMime(value: unknown, kind: MediaKind): string | undefined {
  if (typeof value !== "string" || !value.trim()) return undefined
  const mime = Mime.essence(value)
  if (!mime) return undefined
  if (kind === "image") return IMAGE_MIMES.has(mime) ? mime : undefined
  if (kind === "audio") return Mime.audioVideo.has(mime) && mime.startsWith("audio/") ? mime : undefined
  return ReadToolFileSystem.MEDIA_MIMES.has(mime) || Mime.audioVideo.has(mime) ? mime : undefined
}

function displayMime(value: unknown): string | undefined {
  if (typeof value !== "string" || !value.trim()) return undefined
  return Mime.essence(value)
    .replace(/[\u0000-\u001f\u007f-\u009f]/g, " ")
    .slice(0, 120)
}

function omittedNote(label: MediaKind, reason: string) {
  return `[${label} omitted: ${reason}]`
}

export type ExtractedMedia = {
  readonly files: Tool.FileContent[]
  readonly notes: string[]
}

export function extractMedia(content: ToolCallUpdate["content"]): ExtractedMedia {
  if (!Array.isArray(content)) return { files: [], notes: [] }
  const files: Tool.FileContent[] = []
  const notes: string[] = []
  const addMedia = (label: MediaKind, mimeType: unknown, rawData: unknown, uri: unknown) => {
    const declared = supportedMime(mimeType, label)
    if (!declared) {
      const mime = displayMime(mimeType)
      notes.push(omittedNote(label, mime ? `unsupported media type "${mime}".` : "missing media type."))
      return
    }
    const data = normalizeBase64(rawData)
    if (!data) {
      notes.push(omittedNote(label, "invalid base64 data."))
      return
    }
    if (decodedBase64Bytes(data) > MAX_MEDIA_BYTES) {
      notes.push(omittedNote(label, `exceeds the ${MAX_MEDIA_BYTES / (1024 * 1024)} MiB media limit.`))
      return
    }
    let mime = declared
    if (label === "image" || IMAGE_MIMES.has(declared)) {
      const detected = Mime.detectMediaFromBase64(data)
      if (!detected || !IMAGE_MIMES.has(detected)) {
        notes.push(omittedNote(label, "could not be decoded."))
        return
      }
      mime = detected
    }
    const name = label === "audio" ? undefined : resourceName(uri)
    files.push({
      type: "file",
      uri: `data:${mime};base64,${data}`,
      mime,
      ...(name ? { name } : {}),
    })
  }
  for (const item of content) {
    if (!isRecord(item) || item.type !== "content" || !isRecord(item.content)) continue
    const block = item.content
    if (block.type === "image" || block.type === "audio") {
      addMedia(block.type, block.mimeType, block.data, block.type === "image" ? block.uri : undefined)
      continue
    }
    if (block.type === "resource" && isRecord(block.resource) && "blob" in block.resource) {
      addMedia("resource", block.resource.mimeType, block.resource.blob, block.resource.uri)
    }
  }
  return { files, notes }
}

export function extractFiles(content: ToolCallUpdate["content"]): Tool.FileContent[] {
  return extractMedia(content).files
}

export function withMediaNotes(text: string, notes: readonly string[]) {
  if (notes.length === 0) return text
  return [text.trim() ? text : "", ...notes].filter(Boolean).join("\n")
}

function rawOutputText(update: ToolCallUpdate) {
  if (update.rawOutput === undefined || update.rawOutput === null) return undefined
  return typeof update.rawOutput === "string" ? update.rawOutput : JSON.stringify(update.rawOutput)
}

export function formatUnmappedResult(
  name: string,
  update: ToolCallUpdate,
  input: Record<string, unknown>,
  cwd: string | undefined,
  media: ExtractedMedia,
): ToolResult {
  const text = extractText(update.content)
  const files = media.files
  const fileFields = files.length > 0 ? { files } : {}
  if (update.status === "failed") {
    if (text?.trim()) return { text }
    if (files.length > 0 || media.notes.length > 0) {
      const summary = files.map((file) => file.name ?? file.mime).join(", ")
      if (files.length > 0) return { text: `Tool execution failed (returned media: ${summary}).` }
      return { text: `Tool execution failed. ${media.notes.join(" ")}` }
    }
    if (!hasNonEmptyOutput(update)) return { text: "" }
    return {
      text: JSON.stringify({ title: update.title, output: update.rawOutput, content: update.content }),
    }
  }
  if (text?.trim()) return { text: withMediaNotes(text, media.notes), ...fileFields }
  if (files.length > 0) {
    const rawText = rawOutputText(update)
    if (rawText?.trim()) return { text: withMediaNotes(rawText, media.notes), ...fileFields }
    return { text: media.notes.join("\n"), ...fileFields }
  }
  if (media.notes.length > 0) return { text: withMediaNotes(rawOutputText(update) ?? "", media.notes) }
  if (!hasNonEmptyOutput(update)) {
    const fallback = fileActionFallback(name, input, cwd)
    if (fallback) return { text: fallback }
    if (text !== undefined) return { text }
  }
  return {
    text: JSON.stringify({ title: update.title, output: update.rawOutput, content: update.content }),
  }
}

export function hasNonEmptyOutput(update: ToolCallUpdate) {
  if (Array.isArray(update.content)) {
    const hasContent = update.content.some((item) => {
      if (!isRecord(item)) return true
      if (item.type === "content" && isRecord(item.content) && item.content.type === "text") {
        return typeof item.content.text === "string" && item.content.text.trim().length > 0
      }
      return true
    })
    if (hasContent) return true
  }
  const raw = update.rawOutput
  if (raw === undefined || raw === null) return false
  if (typeof raw === "string") return raw.trim().length > 0
  if (Array.isArray(raw)) return raw.length > 0
  if (isRecord(raw)) return Object.keys(raw).length > 0
  return true
}

export const unmappedTools: ToolAdapter = {
  normalize: unmappedTool,
  format: (name, update, input, cwd) => formatUnmappedResult(name, update, input, cwd, extractMedia(update.content)),
}

const PATH_KEYS = [
  "Path",
  "path",
  "filePath",
  "FilePath",
  "file_path",
  "file",
  "File",
  "AbsolutePath",
  "absolutePath",
  "TargetFile",
  "targetFile",
  "target_file",
] as const

const SOURCE_KEYS = [
  "Source",
  "source",
  "SourcePath",
  "sourcePath",
  "source_path",
  "From",
  "from",
  "oldPath",
  "old_path",
  "OldPath",
  "Path",
  "path",
] as const

const DESTINATION_KEYS = [
  "Destination",
  "destination",
  "DestinationPath",
  "destinationPath",
  "destination_path",
  "To",
  "to",
  "newPath",
  "new_path",
  "NewPath",
  "TargetFile",
  "targetFile",
  "target_file",
] as const

const KNOWN_PATH_KEYS = new Set(PATH_KEYS.map((key) => key.toLowerCase()))

const PATTERN_KEYS = ["pattern", "Pattern", "query", "Query", "regex", "Regex", "q", "term"] as const
const SHELL_COMMAND_KEYS = ["CommandLine", "command", "Command", "cmd", "cmdline", "cmdLine"] as const
const SHELL_WORKDIR_KEYS = ["Cwd", "cwd", "workdir", "workingDirectory"] as const
const URL_KEYS = ["Url", "url", "URI", "uri"] as const
const WEBSEARCH_NAMES = new Set(["search_web", "web_search", "websearch"])
const PATH_LIKE_KEY = /(?:path|paths|dir|dirs|directory|directories|folder|folders|root|roots)$/i
const DIRECT_BRIDGE_NAME = /^mcp_(opencode-[0-9a-f]{8})_(.+)$/

const localCanonical = (file: string, cwd?: string) => PathAlias.normalize(file, cwd ?? ".")

type AliasValue = { readonly ok: true; readonly value?: string } | { readonly ok: false }

function aliasString(
  raw: Record<string, unknown> | undefined,
  keys: readonly string[],
  options?: { readonly path?: boolean; readonly cwd?: string },
): AliasValue {
  if (!raw) return { ok: true }
  let value: string | undefined
  let canonical: string | undefined
  for (const key of keys) {
    if (!Object.hasOwn(raw, key)) continue
    const candidate = raw[key]
    if (candidate === undefined || candidate === null) continue
    if (typeof candidate !== "string") return { ok: false }
    if (candidate.trim().length === 0) continue
    const nextCanonical = options?.path ? localCanonical(candidate, options.cwd) : candidate
    if (value === undefined) {
      value = candidate
      canonical = nextCanonical
      continue
    }
    if (canonical !== nextCanonical) return { ok: false }
  }
  return { ok: true, ...(value === undefined ? {} : { value }) }
}

function isPathLikeKey(key: string) {
  return KNOWN_PATH_KEYS.has(key.toLowerCase()) || PATH_LIKE_KEY.test(key)
}

function searchPathCandidates(
  update: ToolCallUpdate,
  translated: NormalizedTool,
  cwd?: string,
): string[] | undefined {
  const raw = rawRecord(update)
  const collected = [...locationPaths(update)]
  let sawPathField = false
  if (raw) {
    for (const [key, candidate] of Object.entries(raw)) {
      if (!isPathLikeKey(key)) continue
      sawPathField = true
      if (candidate === undefined) continue
      if (typeof candidate === "string") {
        if (candidate.trim().length === 0) return
        collected.push(candidate)
        continue
      }
      if (Array.isArray(candidate)) {
        for (const item of candidate) {
          if (typeof item !== "string" || item.trim().length === 0) return
          collected.push(item)
        }
        continue
      }
      return
    }
  }
  if (translated.input.path !== undefined && typeof translated.input.path !== "string") return
  const translatedPath =
    typeof translated.input.path === "string" && translated.input.path.trim().length > 0
      ? translated.input.path
      : undefined
  if (translatedPath) collected.push(translatedPath)
  if (collected.length === 0 && sawPathField) return
  return uniqueCanonicalPaths(collected, cwd)
}

export function relativeFile(file: string, cwd?: string) {
  if (!cwd || !path.isAbsolute(file)) return file
  const relative = path.relative(cwd, file)
  return relative && !relative.startsWith("..") && !path.isAbsolute(relative) ? relative : file
}

export function extractDiffFiles(content: ToolCallUpdate["content"], cwd?: string) {
  const files: FileDiff.Info[] = []
  if (!Array.isArray(content)) return files
  for (const item of content) {
    if (!isRecord(item) || item.type !== "diff") continue
    if (typeof item.path !== "string" || typeof item.newText !== "string") continue
    const oldText = typeof item.oldText === "string" ? item.oldText : undefined
    files.push(
      fileDiff(
        relativeFile(item.path, cwd),
        oldText ?? "",
        item.newText,
        oldText === undefined ? "added" : "modified",
      ),
    )
  }
  return files
}

function rawRecord(update: ToolCallUpdate) {
  return isRecord(update.rawInput) ? update.rawInput : undefined
}

function uniqueCanonicalPaths(paths: readonly string[], cwd?: string) {
  const seen = new Set<string>()
  const result: string[] = []
  for (const item of paths) {
    const canonical = localCanonical(item, cwd)
    if (seen.has(canonical)) continue
    seen.add(canonical)
    result.push(item)
  }
  return result
}

function locationPaths(update: ToolCallUpdate) {
  if (!Array.isArray(update.locations)) return []
  return update.locations
    .map((location) => location.path)
    .filter((value): value is string => typeof value === "string" && value.length > 0)
}

function singlePathCandidates(
  update: ToolCallUpdate,
  translated: NormalizedTool,
  cwd: string | undefined,
  keys: readonly string[],
) {
  const locations = locationPaths(update)
  const rawPath = aliasString(rawRecord(update), keys, { path: true, cwd })
  if (!rawPath.ok) return
  const translatedPath =
    typeof translated.input.path === "string" && translated.input.path.length > 0
      ? translated.input.path
      : undefined
  const paths = locations.length > 0 ? locations : translatedPath ?? rawPath.value
  if (!paths) return
  const selected = Array.isArray(paths) ? paths : [paths]
  if (selected.length === 0) return
  const targets = new Set(selected.map((item) => localCanonical(item, cwd)))
  if (translatedPath && !targets.has(localCanonical(translatedPath, cwd))) return
  if (rawPath.value && !targets.has(localCanonical(rawPath.value, cwd))) return
  if (
    update.content?.some(
      (item) =>
        isRecord(item) &&
        item.type === "diff" &&
        typeof item.path === "string" &&
        !targets.has(localCanonical(item.path, cwd)),
    )
  )
    return
  return uniqueCanonicalPaths(selected, cwd)
}

function movePathCandidates(update: ToolCallUpdate, translated: NormalizedTool, cwd?: string) {
  const raw = rawRecord(update)
  const locations = locationPaths(update)
  const sourceAlias = aliasString(raw, SOURCE_KEYS, { path: true, cwd })
  if (!sourceAlias.ok) return
  const destinationAlias = aliasString(raw, DESTINATION_KEYS, { path: true, cwd })
  if (!destinationAlias.ok) return
  const translatedSource =
    typeof translated.input.source === "string"
      ? translated.input.source
      : typeof translated.input.from === "string"
        ? translated.input.from
        : undefined
  const translatedDestination =
    typeof translated.input.destination === "string"
      ? translated.input.destination
      : typeof translated.input.target === "string"
        ? translated.input.target
        : typeof translated.input.to === "string"
          ? translated.input.to
          : undefined
  const source = sourceAlias.value ?? translatedSource ?? locations[0]
  const destination = destinationAlias.value ?? translatedDestination ?? locations[1]
  if (!source || !destination) return
  const paths = uniqueCanonicalPaths([...locations, source, destination], cwd)
  if (paths.length === 0) return
  return paths
}

function editFilesFor(
  update: ToolCallUpdate,
  translated: NormalizedTool,
  raw: Record<string, unknown> | undefined,
  targetPath: string | undefined,
  cwd?: string,
) {
  const files = extractDiffFiles(update.content, cwd)
  if (files.length > 0) return files
  const oldString = firstDefinedString(
    raw,
    "oldString",
    "old_string",
    "oldText",
    "old_text",
    "Target",
    "TargetContent",
    "targetContent",
  )
  const newString = firstDefinedString(
    raw,
    "newString",
    "new_string",
    "newText",
    "new_text",
    "Replacement",
    "ReplacementContent",
    "replacementContent",
  )
  const inputOld =
    oldString ?? (typeof translated.input.oldString === "string" ? translated.input.oldString : undefined)
  const inputNew =
    newString ?? (typeof translated.input.newString === "string" ? translated.input.newString : undefined)
  if (!targetPath || inputOld === undefined || inputNew === undefined) return []
  return [fileDiff(relativeFile(targetPath, cwd), inputOld, inputNew, "modified")]
}

type ActionFamily = "shell" | "read" | "edit" | "delete" | "move" | "search" | "fetch"

const NAME_FAMILIES: Readonly<Record<string, ActionFamily>> = {
  run_command: "shell",
  shell: "shell",
  bash: "shell",
  execute: "shell",
  execute_command: "shell",
  read: "read",
  read_file: "read",
  view_file: "read",
  edit: "edit",
  write: "edit",
  edit_file: "edit",
  write_file: "edit",
  create_file: "edit",
  replace_file_content: "edit",
  multi_replace_file_content: "edit",
  patch: "edit",
  apply_patch: "edit",
  delete_file: "delete",
  delete: "delete",
  remove_file: "delete",
  move_file: "move",
  move: "move",
  rename_file: "move",
  grep: "search",
  grep_search: "search",
  search: "search",
  search_files: "search",
  search_file: "search",
  glob: "search",
  find_by_name: "search",
  list: "search",
  list_dir: "search",
  search_web: "search",
  web_search: "search",
  websearch: "search",
  webfetch: "fetch",
  fetch_url: "fetch",
  read_url_content: "fetch",
  fetch: "fetch",
}

function kindFamily(kind: ToolCallUpdate["kind"]): ActionFamily | undefined {
  switch (kind) {
    case "execute":
      return "shell"
    case "read":
      return "read"
    case "edit":
      return "edit"
    case "delete":
      return "delete"
    case "move":
      return "move"
    case "search":
      return "search"
    case "fetch":
      return "fetch"
    default:
      return undefined
  }
}

function nameFamily(name: string | null | undefined) {
  if (!name) return undefined
  return NAME_FAMILIES[name.toLowerCase()]
}

function isWebSearchName(name: string | null | undefined) {
  return name !== undefined && name !== null && WEBSEARCH_NAMES.has(name.toLowerCase())
}

export function fileActionFallback(
  name: string,
  input: Record<string, unknown>,
  cwd?: string,
): string | undefined {
  const lower = name.toLowerCase()
  if (lower === "delete_file" || lower === "delete" || lower === "remove_file") {
    const target = firstString(input, ...PATH_KEYS)
    if (target) return `Deleted ${relativeFile(target, cwd)}`
    return
  }
  if (lower === "move_file" || lower === "move" || lower === "rename_file") {
    const source = firstString(input, ...SOURCE_KEYS)
    const destination = firstString(input, ...DESTINATION_KEYS) ?? firstString(input, "target", "Target")
    if (source && destination)
      return `Moved ${relativeFile(source, cwd)} -> ${relativeFile(destination, cwd)}`
  }
  return
}

function withoutToolSummary(args: Record<string, unknown>) {
  const { toolSummary, ...rest } = args
  void toolSummary
  return rest
}

function bridgeAlias(raw: Record<string, unknown>, keys: readonly string[]) {
  const values = keys.filter((key) => Object.hasOwn(raw, key)).map((key) => raw[key])
  if (values.some((value) => !isDeepStrictEqual(value, values[0]))) return { conflict: true as const }
  return { value: values[0] }
}

export function bridgeTarget(update: ToolCallUpdate) {
  if (!isRecord(update.rawInput)) return
  const raw = update.rawInput
  const direct = DIRECT_BRIDGE_NAME.exec(update.name ?? "")
  if (direct) {
    const [, server, tool] = direct
    if (!AcpToolBridge.isServerName(server) || AcpToolBridge.isExcludedTool(tool)) return
    return { server, tool, args: withoutToolSummary(raw) }
  }
  if (update.name?.toLowerCase() !== "call_mcp_tool") return
  const server = bridgeAlias(raw, ["ServerName", "serverName", "server_name"])
  const tool = bridgeAlias(raw, ["ToolName", "toolName", "tool_name"])
  const args = bridgeAlias(raw, ["Arguments", "arguments"])
  if (server.conflict || tool.conflict || args.conflict) return
  if (typeof server.value !== "string" || !AcpToolBridge.isServerName(server.value)) return
  if (typeof tool.value !== "string" || !tool.value || AcpToolBridge.isExcludedTool(tool.value)) return
  const wrapped = args.value
  if (wrapped !== undefined && !isRecord(wrapped)) return
  return { server: server.value, tool: tool.value, args: wrapped ?? {} }
}

function mcpToolDescription(update: ToolCallUpdate) {
  const name = update.name?.trim()
  if (name && name.toLowerCase() !== "call_mcp_tool") return name
  const raw = rawRecord(update)
  const server = firstString(raw, "ServerName", "serverName", "server_name")
  const tool = firstString(raw, "ToolName", "toolName", "tool_name")
  if (server || tool) return [server, tool].filter((value): value is string => value !== undefined).join("/")
  return name || update.title?.trim() || "MCP tool"
}

export function mcpRejection(update: ToolCallUpdate) {
  const lower = update.name?.toLowerCase()
  if (lower !== "call_mcp_tool" && !lower?.startsWith("mcp_")) return
  return {
    kind: "unknown-mcp" as const,
    message: `Unknown or untrusted MCP tool "${mcpToolDescription(update)}". Only tools from the active OpenCode bridge server are allowed.`,
  }
}

export function bridgePermissionRequest(
  update: ToolCallUpdate,
  translated: NormalizedTool,
): ToolPermission | undefined {
  const lower = update.name?.toLowerCase()
  if (lower !== "call_mcp_tool" && !lower?.startsWith("mcp_")) return
  const target = bridgeTarget(update)
  if (target && translated.name === target.tool) return { action: "bridge", server: target.server, tool: target.tool }
  return
}

export function bridgeArgumentsMatch(
  update: ToolCallUpdate,
  approved: Record<string, unknown>,
  args: Record<string, unknown>,
) {
  if (!DIRECT_BRIDGE_NAME.test(update.name ?? "")) return false
  return isDeepStrictEqual(approved, withoutToolSummary(args))
}

/**
 * Builds the OpenCode permission request for an ACP tool call. Shared by the standard ACP adapter
 * and provider-specific adapters so read/edit/delete/move/shell/search permissions cannot drift.
 */
export function permissionForTool(
  update: ToolCallUpdate,
  translated: NormalizedTool,
  cwd?: string,
): ToolPermission | undefined {
  const raw = rawRecord(update)
  const lowerName = update.name?.toLowerCase()
  const lowerTranslated = translated.name.toLowerCase()
  const kind = update.kind
  const families = new Set<ActionFamily>()
  const byKind = kindFamily(kind)
  if (byKind) families.add(byKind)
  const byName = nameFamily(lowerName)
  if (byName) families.add(byName)
  const byTranslated = nameFamily(lowerTranslated)
  if (byTranslated) families.add(byTranslated)
  if (families.size > 1) return
  const family = byKind ?? byName ?? byTranslated
  if (!family) return

  if (family === "shell") {
    const commandValue = aliasString(raw, SHELL_COMMAND_KEYS)
    if (!commandValue.ok) return
    const command = commandValue.value
    if (!command || !command.trim()) return
    if (lowerTranslated === "shell" && translated.input.command !== command) return
    const workdirValue = aliasString(raw, SHELL_WORKDIR_KEYS, { path: true, cwd })
    if (!workdirValue.ok) return
    const workdir =
      workdirValue.value ??
      (typeof translated.input.workdir === "string" ? translated.input.workdir : undefined)
    return { action: "shell", command, cwd: workdir }
  }

  if (family === "fetch") {
    const urlValue = aliasString(raw, URL_KEYS)
    if (!urlValue.ok) return
    const translatedUrl = typeof translated.input.url === "string" ? translated.input.url : undefined
    if (urlValue.value && translatedUrl && urlValue.value !== translatedUrl) return
    const url = urlValue.value ?? translatedUrl
    if (url) return { action: "webfetch", url }
    return
  }

  if (family === "search") {
    if (isWebSearchName(lowerName) || isWebSearchName(lowerTranslated)) {
      const queryValue = aliasString(raw, ["query", "Query", "q", "term"])
      if (!queryValue.ok) return
      const translatedQuery =
        typeof translated.input.query === "string"
          ? translated.input.query
          : typeof translated.input.pattern === "string"
            ? translated.input.pattern
            : undefined
      if (queryValue.value && translatedQuery && queryValue.value !== translatedQuery) return
      const query = queryValue.value ?? translatedQuery
      if (!query || !query.trim()) return
      return { action: "websearch", query }
    }
    const action: "grep" | "glob" =
      globSearchName(lowerName) || globSearchName(lowerTranslated) ? "glob" : "grep"
    const paths = searchPathCandidates(update, translated, cwd)
    if (!paths) return
    const selected = paths.length > 0 ? paths : ["."]
    const patternValue = aliasString(raw, PATTERN_KEYS)
    if (!patternValue.ok) return
    const pattern =
      patternValue.value ??
      (typeof translated.input.pattern === "string"
        ? translated.input.pattern
        : typeof translated.input.query === "string"
          ? translated.input.query
          : undefined) ??
      "*"
    return { action, paths: selected, pattern }
  }

  if (family === "read") {
    const paths = singlePathCandidates(update, translated, cwd, PATH_KEYS)
    if (!paths) return
    return { action: "read", paths }
  }

  if (family === "delete") {
    const paths = singlePathCandidates(update, translated, cwd, PATH_KEYS)
    if (!paths) return
    return { action: "edit", paths, files: [] }
  }

  if (family === "move") {
    const paths = movePathCandidates(update, translated, cwd)
    if (!paths) return
    return { action: "edit", paths, files: [] }
  }

  if (family === "edit") {
    const paths = singlePathCandidates(update, translated, cwd, PATH_KEYS)
    if (!paths) return
    const targetPath =
      typeof translated.input.path === "string" && translated.input.path.length > 0
        ? translated.input.path
        : paths[0]
    return {
      action: "edit",
      paths,
      files: editFilesFor(update, translated, raw, targetPath, cwd),
    }
  }
}

function globSearchName(name: string | undefined) {
  if (!name) return false
  return ["glob", "find_by_name", "list", "list_dir"].includes(name.toLowerCase())
}

export const standardTools: ToolAdapter = {
  bridgeArgumentsMatch,
  normalize(update, cwd) {
    const target = bridgeTarget(update)
    const translated = target ? { name: target.tool, input: target.args } : unmappedTool(update)
    const permission = target
      ? bridgePermissionRequest(update, translated)
      : permissionForTool(update, translated, cwd)
    const rejection = permission ? undefined : mcpRejection(update)
    return { ...translated, permission, ...(rejection ? { rejection } : {}) }
  },
  format: (name, update, input, cwd) => unmappedTools.format(name, update, input, cwd),
}
