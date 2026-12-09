export * as AcpToolBridge from "./bridge.js"

import type { McpServer } from "@agentclientprotocol/sdk"
import type { Tool as McpTool } from "@modelcontextprotocol/server"
import { ToolDefinition } from "@opencode/ai/effect"
import { isRecord } from "@opencode/util/record"
import { createHash, randomBytes, timingSafeEqual } from "node:crypto"
import type { IncomingMessage, ServerResponse } from "node:http"
import type { AddressInfo } from "node:net"
import { Effect, Option, Schema } from "effect"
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
  "shell",
  "bash",
  "cd",
  "grep",
  "glob",
  "list",
  "webfetch",
  "websearch",
  "skill",
  "todo",
  "todowrite",
  "todoread",
  "subagent",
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

const EXCLUDED_TOOL_PREFIXES = ["opencode_", "session_", "artifact_", "automation_", "machine_", "browser_"]

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown))

export interface Selection {
  readonly snapshot: Tool.Snapshot
  readonly definitions: ReadonlyArray<ToolDefinition>
  readonly byName: ReadonlyMap<string, ToolDefinition>
  readonly delegation: ReadonlySet<string>
  readonly mcpTools: readonly McpTool[]
  readonly fingerprint: string
}

export interface ActiveTurn {
  readonly signal: AbortSignal
  readonly execute: (
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
  ) => Promise<
    Pick<Tool.NormalizedResult, "content" | "metadata"> & { readonly structuredContent?: Record<string, unknown> }
  >
}

export interface Instance {
  readonly mcpServer: McpServer
  readonly name: string
  readonly toolNames: ReadonlySet<string>
  readonly fingerprint: string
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

/**
 * Resolves the OpenCode host tools (configured external MCP servers and plugin tools) eligible to be
 * bridged into an ACP session. Built-in harness tools are excluded.
 */
export const select: (
  tools: Tool.Interface,
  policy?: PermissionPolicy.Policy,
  delegationTools?: readonly McpTool[],
) => Effect.Effect<Selection | undefined> = Effect.fn("AcpToolBridge.select")(function* (
  tools: Tool.Interface,
  policy: PermissionPolicy.Policy = PermissionPolicy.empty,
  delegationTools: readonly McpTool[] = [],
): Effect.fn.Return<Selection | undefined> {
  const registered = yield* tools.list()
  const delegation = new Set(delegationTools.map((tool) => tool.name))
  const excluded = (name: string) => isExcludedTool(name) || delegation.has(name.toLowerCase())
  const hidden = new Set(registered.map((tool) => tool.id).filter(excluded))
  const snapshot = yield* tools.snapshot(policy, { tools: { hidden }, foreground: true })
  const definitions = snapshot.definitions
    .filter((item) => !excluded(item.name))
    .map((item) =>
      item.name === "execute" && snapshot.codeModeCatalog
        ? new ToolDefinition({
            ...item,
            description: `${item.description}\n\n${CodeModeInstructions.render(CodeModeCatalog.summarize(snapshot.codeModeCatalog))}`,
          })
        : item,
    )
  const mcpTools = [...definitions.map(toMcpTool), ...delegationTools]
  if (mcpTools.length === 0) return undefined
  const byName = new Map(definitions.map((item) => [item.name, item]))
  return {
    snapshot,
    definitions,
    byName,
    delegation,
    mcpTools,
    fingerprint: createHash("sha256")
      .update(JSON.stringify([mcpTools, [...delegation]]))
      .digest("hex"),
  }
})

/**
 * Starts a loopback Streamable HTTP MCP server bound to 127.0.0.1 with an ephemeral bearer token.
 * `node:http` is imported lazily so runtimes without a loopback listener (workerd) never evaluate it.
 */
export async function start(selection: Selection): Promise<Instance> {
  const { createServer } = await import("node:http")
  const token = Buffer.from(crypto.getRandomValues(new Uint8Array(32))).toString("base64url")
  const expectedAuth = Buffer.from(`Bearer ${token}`)
  const name = `${SERVER_NAME}-${randomBytes(4).toString("hex")}`
  const names = new Set(selection.mcpTools.map((tool) => tool.name))
  let active: ActiveTurn | undefined

  const server = createServer((request, response) => {
    void handleRequest(request, response, expectedAuth, name, selection.mcpTools, names, () => active)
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
    toolNames: names,
    mcpServer: {
      type: "http",
      name,
      url: `http://127.0.0.1:${port}/mcp`,
      headers: [{ name: "Authorization", value: `Bearer ${token}` }],
    },
    bind: (turn) => {
      active = turn
    },
    unbind: () => {
      active = undefined
    },
    close: () =>
      (closing ??= new Promise<void>((resolve) => {
        active = undefined
        server.close(() => resolve())
        server.closeAllConnections()
      })),
  }
}

function toMcpTool(item: ToolDefinition): McpTool {
  const schema = isRecord(item.inputSchema) ? item.inputSchema : { type: "object", properties: {} }
  return {
    name: item.name,
    description: item.description,
    inputSchema: { ...schema, type: "object" },
  }
}

function authorized(header: string | undefined, expected: Buffer) {
  if (!header) return false
  const actual = Buffer.from(header)
  if (actual.length !== expected.length) return false
  return timingSafeEqual(actual, expected)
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
  serverName: string,
  mcpTools: readonly McpTool[],
  names: ReadonlySet<string>,
  getActive: () => ActiveTurn | undefined,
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
        serverInfo: { name: serverName, version: "1.0.0" },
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
    return
  }

  if (parsed.method === "tools/call") {
    const toolName = typeof params.name === "string" ? params.name : undefined
    if (!toolName || !names.has(toolName)) {
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        error: { code: -32602, message: `Unknown tool: ${toolName ?? ""}` },
      })
      return
    }
    const turn = getActive()
    if (!turn || turn.signal.aborted) {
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
      const callSignal = AbortSignal.any([turn.signal, disconnect.signal])
      const result = await turn.execute(toolName, args, callSignal)
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        result: {
          content: toMcpContent(result.content),
          structuredContent: result.structuredContent,
          ...(result.metadata?.error === true ? { isError: true } : {}),
        },
      })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      writeJson(response, 200, {
        jsonrpc: "2.0",
        id,
        result: { content: [{ type: "text", text: message || "Tool execution failed" }], isError: true },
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
