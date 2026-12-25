import type { ToolCallUpdate } from "@agentclientprotocol/sdk"
import type { FileDiff } from "@opencode/schema/file-diff"
import path from "node:path"
import { PathAlias } from "../../path-alias.js"
import { fileDiff } from "../../tool/plugin/file-diff.js"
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

export type ToolResult = { text: string; metadata?: Record<string, unknown> }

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
  format: (_name, update) => {
    const text = extractText(update.content)
    if (text?.trim()) return { text }
    if (!hasNonEmptyOutput(update)) {
      if (update.status === "failed") return { text: "" }
      if (text !== undefined) return { text }
    }
    return {
      text: JSON.stringify({ title: update.title, output: update.rawOutput, content: update.content }),
    }
  },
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

const SEARCH_PATH_KEYS = [
  "SearchPath",
  "searchPath",
  "search_path",
  "SearchDirectory",
  "searchDirectory",
  "search_directory",
  "DirectoryPath",
  "directoryPath",
  "directory_path",
  "directory",
  "Directory",
  ...PATH_KEYS,
] as const

const PATTERN_KEYS = ["pattern", "Pattern", "query", "Query", "regex", "Regex", "q", "term"] as const

const localCanonical = (file: string, cwd?: string) => PathAlias.normalize(file, cwd ?? ".")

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
  const raw = rawRecord(update)
  const rawPath = firstString(raw, ...keys)
  const translatedPath =
    typeof translated.input.path === "string" && translated.input.path.length > 0
      ? translated.input.path
      : undefined
  const paths = locations.length > 0 ? locations : translatedPath ?? rawPath
  if (!paths) return
  const selected = Array.isArray(paths) ? paths : [paths]
  if (selected.length === 0) return
  const targets = new Set(selected.map((item) => localCanonical(item, cwd)))
  if (translatedPath && !targets.has(localCanonical(translatedPath, cwd))) return
  if (rawPath && !targets.has(localCanonical(rawPath, cwd))) return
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
  const source = firstString(raw, ...SOURCE_KEYS) ?? translatedSource ?? locations[0]
  const destination = firstString(raw, ...DESTINATION_KEYS) ?? translatedDestination ?? locations[1]
  if (!source || !destination) return
  const paths = uniqueCanonicalPaths([...locations, source, destination], cwd)
  if (paths.length === 0) return
  return paths
}

function permissionPattern(update: ToolCallUpdate, translated: NormalizedTool) {
  const raw = rawRecord(update)
  return (
    firstString(raw, ...PATTERN_KEYS) ??
    (typeof translated.input.pattern === "string"
      ? translated.input.pattern
      : typeof translated.input.query === "string"
        ? translated.input.query
        : undefined) ??
    "*"
  )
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

function looksLikeWebSearch(name: string | null | undefined, title: string | null | undefined) {
  const values = [name?.toLowerCase(), title?.trim().toLowerCase()]
  return values.some((value) => value !== undefined && /(web.?search|search.?web)/.test(value))
}

function globSearchName(name: string | undefined) {
  if (!name) return false
  return ["glob", "find_by_name", "list", "list_dir"].includes(name.toLowerCase())
}

function searchActionName(name: string | undefined) {
  if (!name) return undefined
  const lower = name.toLowerCase()
  if (["grep", "grep_search", "search", "search_files", "search_file"].includes(lower)) return "grep"
  if (["glob", "find_by_name", "list", "list_dir"].includes(lower)) return "glob"
  return undefined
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
  const writeNames = [
    "edit",
    "write",
    "edit_file",
    "write_file",
    "create_file",
    "replace_file_content",
    "multi_replace_file_content",
    "delete_file",
    "delete",
    "remove_file",
    "move_file",
    "move",
    "rename_file",
  ]
  const readNames = ["read", "read_file", "view_file"]
  const writeKind = kind === "edit" || kind === "delete" || kind === "move"
  const writeName = writeNames.includes(lowerName ?? "") || writeNames.includes(lowerTranslated)
  const readName = readNames.includes(lowerName ?? "") || readNames.includes(lowerTranslated)
  if ((kind === "read" && writeName) || (writeKind && readName)) return
  const mutating = writeKind || writeName

  if (
    !mutating &&
    (kind === "execute" ||
      lowerTranslated === "shell" ||
      ["run_command", "execute", "execute_command", "shell", "bash"].includes(lowerName ?? ""))
  ) {
    const command = firstString(raw, "CommandLine", "command", "Command", "cmd")
    if (!command || !command.trim()) return
    if (lowerTranslated === "shell" && translated.input.command !== command) return
    const workdir =
      firstString(raw, "Cwd", "cwd", "workdir", "workingDirectory") ??
      (typeof translated.input.workdir === "string" ? translated.input.workdir : undefined)
    return { action: "shell", command, cwd: workdir }
  }

  if (
    !mutating &&
    (lowerTranslated === "websearch" ||
      looksLikeWebSearch(update.name, update.title) ||
      looksLikeWebSearch(translated.name, undefined))
  ) {
    return { action: "websearch", query: permissionPattern(update, translated) }
  }

  if (
    !mutating &&
    (kind === "fetch" ||
      lowerTranslated === "webfetch" ||
      ["webfetch", "fetch_url", "read_url_content"].includes(lowerName ?? ""))
  ) {
    const url =
      (typeof translated.input.url === "string" ? translated.input.url : undefined) ??
      firstString(raw, "Url", "url", "URI", "uri")
    if (url) return { action: "webfetch", url }
  }

  const searchName = searchActionName(lowerName) ?? searchActionName(lowerTranslated)
  if (!mutating && (kind === "search" || searchName !== undefined)) {
    const action: "grep" | "glob" =
      globSearchName(lowerName) || globSearchName(lowerTranslated) ? "glob" : (searchName ?? "grep")
    const locations = locationPaths(update)
    const rawPath = firstString(raw, ...SEARCH_PATH_KEYS)
    const translatedPath =
      typeof translated.input.path === "string" && translated.input.path.length > 0
        ? translated.input.path
        : undefined
    const paths = uniqueCanonicalPaths(
      [...locations, ...(translatedPath ? [translatedPath] : []), ...(rawPath ? [rawPath] : [])],
      cwd,
    )
    const selected = paths.length > 0 ? paths : ["."]
    const pattern =
      action === "glob" && (lowerName === "list_dir" || lowerTranslated === "list")
        ? "*"
        : permissionPattern(update, translated)
    return { action, paths: selected, pattern }
  }

  if (
    !mutating &&
    (kind === "read" ||
      lowerTranslated === "read" ||
      ["read", "read_file", "view_file"].includes(lowerName ?? ""))
  ) {
    const paths = singlePathCandidates(update, translated, cwd, PATH_KEYS)
    if (!paths) return
    return { action: "read", paths }
  }

  if (
    kind === "delete" ||
    ["delete_file", "delete", "remove_file"].includes(lowerTranslated) ||
    ["delete_file", "delete", "remove_file"].includes(lowerName ?? "")
  ) {
    const paths = singlePathCandidates(update, translated, cwd, PATH_KEYS)
    if (!paths) return
    return { action: "edit", paths, files: [] }
  }

  if (
    kind === "move" ||
    ["move_file", "move", "rename_file"].includes(lowerTranslated) ||
    ["move_file", "move", "rename_file"].includes(lowerName ?? "")
  ) {
    const paths = movePathCandidates(update, translated, cwd)
    if (!paths) return
    return { action: "edit", paths, files: [] }
  }

  if (
    kind === "edit" ||
    [
      "write",
      "edit",
      "edit_file",
      "write_file",
      "create_file",
      "replace_file_content",
      "multi_replace_file_content",
    ].includes(lowerTranslated) ||
    [
      "edit_file",
      "write_file",
      "edit",
      "write",
      "create_file",
      "replace_file_content",
      "multi_replace_file_content",
    ].includes(lowerName ?? "")
  ) {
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

export const standardTools: ToolAdapter = {
  normalize(update, cwd) {
    const translated = unmappedTool(update)
    return { ...translated, permission: permissionForTool(update, translated, cwd) }
  },
  format: (name, update, input, cwd) => unmappedTools.format(name, update, input, cwd),
}
