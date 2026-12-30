export * as AcpToolBridge from "./bridge.js"

import type { McpServer } from "@agentclientprotocol/sdk"
import { ToolDefinition } from "@opencode/ai/effect"
import { isRecord } from "@opencode/util/record"
import { createHash, randomBytes, timingSafeEqual } from "node:crypto"
import type { IncomingMessage, ServerResponse } from "node:http"
import type { AddressInfo } from "node:net"
import { Effect, JsonSchema, Option, Schema } from "effect"
import { Permission } from "../../permission.js"
import { PermissionPolicy } from "../../permission/policy.js"
import { Tool } from "../../tool.js"
import { CodeModeCatalog } from "../../codemode/catalog.js"
import { CodeModeInstructions } from "../../codemode/instructions.js"

export const SERVER_NAME = "opencode"

const MAX_BODY_BYTES = 16 * 1024 * 1024
const DEFAULT_PROTOCOL_VERSION = "2025-03-26"

// OpenCode built-ins owned by the ACP agent's own harness or native-only execution loop.
const EXCLUDED_TOOL_NAMES = new Set([
  "read",
  "edit",
  "write",
  "patch",
  "apply_patch",
  "bash",
  "cd",
  "grep",
  "glob",
  "list",
  "webfetch",
  "websearch",
  "todo",
  "todowrite",
  "todoread",
  "task",
  "cancel",
  "classify",
  "image_generate",
  "generate_image",
  "video_generate",
  "generate_video",
])

// Safe server-level OpenCode tools allowed through the `opencode_` prefix filter.
const ALLOWED_OPENCODE_TOOLS = new Set([
  "opencode_session_search",
  "opencode_session_read",
  "opencode_session_rename",
  "opencode_models",
])

// Code Mode's shell schema has no `background` or `timeout`, so the bridge always lists the direct shell.
const DIRECT_TOOL_NAMES: ReadonlySet<string> = new Set(["shell"])
const SHELL_NOTE =
  "This is OpenCode's shell. A command run with `background: true` reports back to this session when it ends, and its report starts your next turn. Commands you run with your own tools don't report back to OpenCode."
const SUBAGENT_HANDOFF =
  "In a new handoff, include the goal, files in scope, expected result, constraints and verification. Give each implementation worker one bounded patch and split unrelated work into separate calls. If a worker rejects the scope, for example with NEEDS_SCOPE, narrow the assignment. Use the same sessionID for a follow-up, or give a new worker a complete brief."
const SUBAGENT_NOTE =
  "These are OpenCode's subagents. Each one reports back to this session when it finishes, and its report starts your next turn. Subagents you start with your own tools don't report back to OpenCode."

const EXCLUDED_TOOL_PREFIXES = ["opencode_", "session_", "artifact_", "automation_", "machine_", "browser_"]

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown))

export interface Selection {
  readonly snapshot: Tool.Snapshot
  readonly definitions: ReadonlyArray<ToolDefinition>
  readonly byName: ReadonlyMap<string, ToolDefinition>
  readonly directNames: ReadonlySet<string>
  readonly fingerprint: string
}

export interface ActiveTurn {
  readonly signal: AbortSignal
  readonly execute: (
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
  ) => Promise<Tool.NormalizedResult>
}

export interface Instance {
  readonly mcpServer: McpServer
  readonly name: string
  /** Advertised tool names as seen by the ACP peer (including context-hook aliases). */
  readonly toolNames: ReadonlySet<string>
  /** Original OpenCode tool names reachable through the advertised names. */
  readonly originalToolNames: ReadonlySet<string>
  readonly fingerprint: string
  readonly listed: () => boolean
  readonly bind: (turn: ActiveTurn) => void
  readonly unbind: () => void
  readonly close: () => Promise<void>
}

export function isExcludedTool(name: string) {
  const lower = name.toLowerCase()
  if (ALLOWED_OPENCODE_TOOLS.has(lower)) return false
  if (EXCLUDED_TOOL_NAMES.has(lower)) return true
  return EXCLUDED_TOOL_PREFIXES.some((prefix) => lower.startsWith(prefix))
}

export function isServerName(name: string) {
  return /^opencode-[0-9a-f]{8}$/.test(name)
}

export function routingInstructions(
  toolNames: ReadonlySet<string>,
  options?: { readonly bridgeName?: string },
): string | undefined {
  const shell = toolNames.has("shell")
  const subagent = toolNames.has("subagent")
  if (!shell && !subagent) return
  const ownership = shell && subagent ? "command execution and delegation" : shell ? "command execution" : "delegation"
  const serverLabel = options?.bridgeName
    ? `its active MCP server \`${options.bridgeName}\``
    : "its MCP server, whose name starts with `opencode-`"
  const lines = [`This session runs inside OpenCode, which owns ${ownership} here. OpenCode's tools are on ${serverLabel}.`]
  if (shell)
    lines.push(
      "- Run every shell command with OpenCode's `shell` tool. Pass `background: true` for anything that may take more than a minute; its result comes back to you as a new message, so end your turn instead of waiting for it.",
    )
  if (subagent) lines.push("- Delegate work with OpenCode's `subagent` tool.")
  if (shell && subagent)
    lines.push(
      "- Don't use `run_command` or `invoke_subagent`. OpenCode can't show, stop or recover the work they start, and the user sees a session that looks stuck. If a `run_command` call is rejected, do not retry `run_command`; run the command with OpenCode's `shell` tool instead.",
    )
  else if (shell)
    lines.push(
      "- Don't use `run_command`. OpenCode can't show, stop or recover the work it starts, and the user sees a session that looks stuck. If a `run_command` call is rejected, do not retry `run_command`; run the command with OpenCode's `shell` tool instead.",
    )
  else
    lines.push(
      "- Don't use `invoke_subagent`. OpenCode can't show, stop or recover the work it starts, and the user sees a session that looks stuck.",
    )
  lines.push(
    options?.bridgeName
      ? `- For OpenCode host, plugin, and bridged MCP tools (including \`execute\` and direct tools), use only the active trusted \`${options.bridgeName}\` MCP server. Do not retry rejected native or workspace MCP tool calls, and do not assume another same-named MCP server is OpenCode's bridge.`
      : "- For OpenCode host, plugin, and bridged MCP tools (including `execute` and direct tools), use only the active trusted `opencode-*` MCP server. Do not retry rejected native or workspace MCP tool calls, and do not assume another same-named MCP server is OpenCode's bridge.",
  )
  return lines.join("\n")
}

/**
 * Resolves the OpenCode host tools (configured external MCP servers and plugin tools) eligible to be
 * bridged into an ACP session. Built-in harness tools are excluded.
 */
export const select = Effect.fn("AcpToolBridge.select")(function* (
  tools: Tool.Interface,
  policy: PermissionPolicy.Policy = PermissionPolicy.empty,
  subagents?: string,
  options?: { readonly includeSubagentList?: boolean; readonly side?: boolean },
): Effect.fn.Return<Selection | undefined> {
  const registered = yield* tools.list()
  const hidden = new Set(registered.map((tool) => tool.id).filter(isExcludedTool))
  if (!options?.side) hidden.add("handoff")
  const snapshot = yield* tools.snapshot(policy, { tools: { hidden, direct: DIRECT_TOOL_NAMES }, foreground: true })
  const definitions = snapshot.definitions
    .filter((item) => !isExcludedTool(item.name) && (item.name !== "subagent" || subagents !== undefined))
    .map((item) => {
      if (item.name === "execute" && snapshot.codeModeCatalog)
        return new ToolDefinition({
          ...item,
          description: `${item.description}\n\n${CodeModeInstructions.render(CodeModeCatalog.build(snapshot.codeModeCatalog))}`,
        })
      if (item.name === "shell")
        return new ToolDefinition({ ...item, description: `${item.description}\n\n${SHELL_NOTE}` })
      if (item.name === "subagent")
        return new ToolDefinition({
          ...item,
          description: [
            item.description,
            options?.includeSubagentList === false ? undefined : subagents,
            SUBAGENT_HANDOFF,
            SUBAGENT_NOTE,
          ]
            .filter((part) => part !== undefined)
            .join("\n\n"),
        })
      return item
    })
  if (definitions.length === 0) return undefined
  const byName = new Map(definitions.map((item) => [item.name, item]))
  const registeredById = new Map(registered.map((tool) => [tool.id, tool]))
  const directNames = new Set(
    definitions
      .filter(
        (item) =>
          DIRECT_TOOL_NAMES.has(item.name) ||
          (item.name === "execute" && snapshot.codeModeCatalog !== undefined) ||
          registeredById.get(item.name)?.options?.codemode === false,
      )
      .map((item) => item.name),
  )
  return {
    snapshot,
    definitions,
    byName,
    directNames,
    fingerprint: computeFingerprint(definitions, directNames, byName),
  }
})

export interface HookTool {
  description: string
  input: JsonSchema.JsonSchema
}

/**
 * Builds deep-copied mutable tool descriptors for `session.hook("context")`, keyed by object
 * identity so renames and edits can be reconciled without mutating shared registry schemas.
 */
export function prepareContextTools(selection: Selection | undefined) {
  const given = new Map<HookTool, ToolDefinition>(
    (selection?.definitions ?? []).map(
      (tool) =>
        [
          {
            description: tool.description,
            input: JSON.parse(JSON.stringify(tool.inputSchema)) as JsonSchema.JsonSchema,
          },
          tool,
        ] as const,
    ),
  )
  const tools: Record<string, HookTool> = Object.fromEntries(Array.from(given, ([descriptor, tool]) => [tool.name, descriptor]))
  return { given, tools }
}

/**
 * Applies hook-mutated `event.tools` back onto an ACP bridge selection using the same identity-first
 * reconciliation contract as native `SessionModelRequest.prepare`. Drops invented entries, keeps
 * original tool names in `byName` values so execution maps renames back, and returns `undefined` if
 * no tools remain.
 */
export function applyContextTools(
  selection: Selection | undefined,
  given: ReadonlyMap<HookTool, ToolDefinition>,
  hooked: Record<string, HookTool> | undefined,
  fallbackSubagents?: string,
): Selection | undefined {
  if (!selection) return undefined
  const byName = new Map<string, ToolDefinition>()
  const definitions: ToolDefinition[] = []
  const directNames = new Set<string>()
  for (const [advertisedName, descriptor] of Object.entries(hooked ?? {})) {
    if (!descriptor || typeof descriptor.description !== "string" || !isRecord(descriptor.input)) continue
    const original = given.get(descriptor) ?? selection.byName.get(advertisedName)
    if (!original) continue
    const description =
      original.name === "subagent" && fallbackSubagents !== undefined && descriptor.description === original.description
        ? `${descriptor.description}\n\n${fallbackSubagents}`
        : descriptor.description
    byName.set(
      advertisedName,
      new ToolDefinition({ ...original, description, inputSchema: descriptor.input }),
    )
    definitions.push(
      new ToolDefinition({
        ...original,
        name: advertisedName,
        description,
        inputSchema: descriptor.input,
      }),
    )
    if (selection.directNames.has(original.name)) directNames.add(advertisedName)
  }
  if (definitions.length === 0) return undefined
  return {
    snapshot: selection.snapshot,
    definitions,
    byName,
    directNames,
    fingerprint: computeFingerprint(definitions, directNames, byName),
  }
}

export function allocateServerName(
  avoidNames?: ReadonlySet<string>,
  generateHex: () => string = () => randomBytes(4).toString("hex"),
) {
  for (let attempt = 0; attempt < 64; attempt++) {
    const candidate = `${SERVER_NAME}-${generateHex()}`
    if (!avoidNames?.has(candidate)) return candidate
  }
  throw new Error("Unable to allocate a non-colliding ACP bridge server name")
}

/**
 * Starts a loopback Streamable HTTP MCP server bound to 127.0.0.1 with an ephemeral bearer token.
 * `node:http` is imported lazily so runtimes without a loopback listener (workerd) never evaluate it.
 */
export async function start(
  selection: Selection,
  toolMeta?: (name: string, info?: { readonly direct: boolean }) => Record<string, unknown> | undefined,
  options?: { readonly avoidNames?: ReadonlySet<string> },
): Promise<Instance> {
  const { createServer } = await import("node:http")
  const token = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString("base64url")
  const expectedAuth = Buffer.from(`Bearer ${token}`)
  const name = allocateServerName(options?.avoidNames)
  const originalToolNames = new Set(Array.from(selection.byName.values(), (item) => item.name))
  const mcpTools = selection.definitions.map((item) =>
    toMcpTool(item, selection.directNames.has(item.name), toolMeta),
  )
  let active: { readonly turn: ActiveTurn; readonly ended: AbortController } | undefined
  let listed = false

  const server = createServer((request, response) => {
    void handleRequest(request, response, expectedAuth, mcpTools, selection.byName, () => active, () => {
      listed = true
    })
  })

  const port = await new Promise<number>((resolve, reject) => {
    const onError = (error: Error) => reject(error)
    server.once("error", onError)
    server.listen(0, "127.0.0.1", () => {
      server.off("error", onError)
      resolve((server.address() as AddressInfo).port)
    })
  })

  let closing: Promise<void> | undefined
  return {
    fingerprint: selection.fingerprint,
    name,
    toolNames: new Set(selection.byName.keys()),
    originalToolNames,
    listed: () => listed,
    mcpServer: {
      type: "http",
      name,
      url: `http://127.0.0.1:${port}/mcp`,
      headers: [{ name: "Authorization", value: `Bearer ${token}` }],
    },
    bind: (turn) => {
      active = { turn, ended: new AbortController() }
    },
    unbind: () => {
      active?.ended.abort(new Error("ACP prompt ended"))
      active = undefined
    },
    close: () =>
      (closing ??= new Promise<void>((resolve) => {
        active?.ended.abort(new Error("ACP prompt ended"))
        active = undefined
        server.close(() => resolve())
        server.closeAllConnections()
      })),
  }
}

function computeFingerprint(
  definitions: ReadonlyArray<ToolDefinition>,
  directNames: ReadonlySet<string>,
  byName: ReadonlyMap<string, ToolDefinition>,
) {
  const hash = createHash("sha256")
  for (const item of definitions) {
    hash.update(item.name)
    hash.update("\0")
    hash.update(byName.get(item.name)?.name ?? item.name)
    hash.update("\0")
    hash.update(directNames.has(item.name) ? "1" : "0")
    hash.update("\0")
    hash.update(item.description)
    hash.update("\0")
    hash.update(JSON.stringify(item.inputSchema))
    hash.update("\0")
  }
  return hash.digest("hex")
}

function toMcpTool(
  item: ToolDefinition,
  direct: boolean,
  toolMeta?: (name: string, info?: { readonly direct: boolean }) => Record<string, unknown> | undefined,
) {
  const schema = isRecord(item.inputSchema) ? item.inputSchema : { type: "object", properties: {} }
  const inputSchema = schema.type === "object" ? schema : { type: "object", ...schema }
  const meta = toolMeta?.(item.name, { direct })
  return {
    name: item.name,
    description: item.description,
    inputSchema,
    ...(meta ? { _meta: meta } : {}),
  }
}

function authorized(header: string | undefined, expected: Buffer) {
  if (!header) return false
  const actual = Buffer.from(header)
  if (actual.length !== expected.length) return false
  return timingSafeEqual(actual, expected)
}

function permissionTagMessage(error: Record<string, unknown>) {
  switch (error._tag) {
    case "Permission.DeclinedError":
      return "Permission declined by user."
    case "Permission.CancelledError":
      return typeof error.message === "string" && error.message.trim()
        ? error.message
        : "Permission request cancelled."
    case "Permission.BlockedError": {
      if (typeof error.reason === "string" && error.reason.trim())
        return `Blocked by OpenCode permission policy: ${error.reason}`
      if (typeof error.permission === "string" && error.permission)
        return `Blocked by OpenCode permission policy: Permission denied for ${error.permission}`
      return "Blocked by OpenCode permission policy."
    }
    case "Permission.CorrectedError":
      return typeof error.feedback === "string" && error.feedback.trim()
        ? `Permission rejected by user: ${error.feedback}`
        : "Permission rejected by user."
  }
  return undefined
}

function permissionErrorMessage(error: unknown): string | undefined {
  if (error instanceof Permission.DeclinedError) return "Permission declined by user."
  if (error instanceof Permission.CancelledError)
    return error.message.trim() ? error.message : "Permission request cancelled."
  if (error instanceof Permission.BlockedError)
    return `Blocked by OpenCode permission policy: ${error.reason ?? `Permission denied for ${error.permission}`}`
  if (error instanceof Permission.CorrectedError)
    return error.feedback.trim() ? `Permission rejected by user: ${error.feedback}` : "Permission rejected by user."
  if (isRecord(error)) return permissionTagMessage(error)
  return undefined
}

function toolCallErrorMessage(error: unknown): string {
  const permission = permissionErrorMessage(error)
  if (permission) return permission
  if (isRecord(error)) {
    for (const nestedCause of [error.cause, error.error]) {
      if (nestedCause === undefined || nestedCause === error) continue
      const nested = toolCallErrorMessage(nestedCause)
      if (nested !== "Tool execution failed without returning an error message.") return nested
    }
  }
  if (error instanceof Error && error.message.trim()) return error.message
  return typeof error === "string" && error.trim() ? error : "Tool execution failed without returning an error message."
}

function writeJson(response: ServerResponse, status: number, payload: unknown) {
  if (response.writableEnded) return
  response.writeHead(status, { "Content-Type": "application/json" }).end(JSON.stringify(payload))
}

function readBody(request: IncomingMessage) {
  return new Promise<string>((resolve, reject) => {
    const chunks: Buffer[] = []
    let bytes = 0
    request.on("data", (chunk: Buffer) => {
      bytes += chunk.length
      if (bytes > MAX_BODY_BYTES) {
        reject(new Error("Request body too large"))
        request.destroy()
        return
      }
      chunks.push(chunk)
    })
    request.once("end", () => resolve(Buffer.concat(chunks).toString("utf8")))
    request.once("error", reject)
  })
}

async function handleRequest(
  request: IncomingMessage,
  response: ServerResponse,
  expectedAuth: Buffer,
  mcpTools: ReadonlyArray<ReturnType<typeof toMcpTool>>,
  byName: ReadonlyMap<string, ToolDefinition>,
  getActive: () => { readonly turn: ActiveTurn; readonly ended: AbortController } | undefined,
  onList: () => void,
) {
  const path = request.url?.split("?")[0]
  if (path !== "/mcp") {
    response.writeHead(404).end()
    return
  }
  if (!authorized(request.headers.authorization, expectedAuth)) {
    response.writeHead(401).end()
    return
  }
  if (request.method === "GET") {
    response.writeHead(405).end()
    return
  }
  if (request.method === "DELETE") {
    response.writeHead(200).end()
    return
  }
  if (request.method !== "POST") {
    response.writeHead(405).end()
    return
  }

  let raw: string
  try {
    raw = await readBody(request)
  } catch (error) {
    writeJson(response, 413, {
      jsonrpc: "2.0",
      id: null,
      error: { code: -32600, message: error instanceof Error ? error.message : "Failed to read request body" },
    })
    return
  }

  const parsed = Option.getOrUndefined(decodeJson(raw))
  if (!isRecord(parsed) || parsed.jsonrpc !== "2.0" || typeof parsed.method !== "string") {
    writeJson(response, 400, {
      jsonrpc: "2.0",
      id: null,
      error: { code: -32600, message: "Invalid JSON-RPC request" },
    })
    return
  }

  // Notifications carry no `id` and expect 202 Accepted with no body.
  if (parsed.id === undefined) {
    response.writeHead(202).end()
    return
  }

  const id = parsed.id
  const params = isRecord(parsed.params) ? parsed.params : {}

  if (parsed.method === "initialize") {
    const protocolVersion =
      typeof params.protocolVersion === "string" ? params.protocolVersion : DEFAULT_PROTOCOL_VERSION
    writeJson(response, 200, {
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion,
        capabilities: { tools: {} },
        serverInfo: { name: SERVER_NAME, version: "1.0.0" },
      },
    })
    return
  }

  if (parsed.method === "ping") {
    writeJson(response, 200, { jsonrpc: "2.0", id, result: {} })
    return
  }

  if (parsed.method === "tools/list") {
    writeJson(response, 200, { jsonrpc: "2.0", id, result: { tools: mcpTools } })
    if (
      (typeof id === "string" || (typeof id === "number" && Number.isFinite(id))) &&
      (parsed.params === undefined || isRecord(parsed.params))
    )
      onList()
    return
  }

  if (parsed.method === "tools/call") {
    const toolName = typeof params.name === "string" ? params.name : undefined
    if (!toolName || !byName.has(toolName)) {
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        error: { code: -32602, message: `Unknown tool: ${toolName ?? ""}` },
      })
      return
    }
    const active = getActive()
    if (!active || active.turn.signal.aborted) {
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        result: { content: [{ type: "text", text: "ACP turn is no longer active." }], isError: true },
      })
      return
    }
    const args = isRecord(params.arguments) ? params.arguments : {}
    const disconnect = new AbortController()
    const onClose = () => {
      if (!response.writableEnded) disconnect.abort(new Error("MCP client disconnected"))
    }
    response.once("close", onClose)
    try {
      const callSignal = AbortSignal.any([active.turn.signal, active.ended.signal, disconnect.signal])
      const result = await active.turn.execute(toolName, args, callSignal)
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        result: {
          content: toMcpContent(result.content),
          ...(result.metadata?.error === true ? { isError: true } : {}),
        },
      })
    } catch (error) {
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        result: { content: [{ type: "text", text: toolCallErrorMessage(error) }], isError: true },
      })
    } finally {
      response.off("close", onClose)
    }
    return
  }

  writeJson(response, 200, {
    jsonrpc: "2.0",
    id,
    error: { code: -32601, message: `Method not found: ${parsed.method}` },
  })
}

function toMcpContent(items: ReadonlyArray<Tool.Content>) {
  const blocks = items.map((item) => {
    if (item.type === "text") return { type: "text" as const, text: item.text }
    const base64 = /^data:[^,]*;base64,(.*)$/s.exec(item.uri)?.[1]
    if (base64 !== undefined && item.mime.startsWith("image/")) {
      return { type: "image" as const, data: base64, mimeType: item.mime }
    }
    return {
      type: "text" as const,
      text: item.name ? `[file: ${item.name} (${item.mime})] ${item.uri}` : `[file: ${item.mime}] ${item.uri}`,
    }
  })
  return blocks.length > 0 ? blocks : [{ type: "text" as const, text: "" }]
}
