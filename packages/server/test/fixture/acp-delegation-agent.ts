import { createInterface } from "node:readline"

type Http = { type: "http"; name: string; url: string; headers: { name: string; value: string }[] }
type Action = {
  name: string
  arguments: Record<string, unknown>
  bridgePermission?: "current" | "foreign" | "unlisted"
}
type McpResult = {
  isError?: boolean
  content: { text: string }[]
  structuredContent?: Record<string, unknown>
}

const backendID = process.argv[2]
if (!backendID) throw new Error("Expected a fixture ACP backend ID")

let sessionId = ""
let setup = ""
let mcp: Http | undefined
const send = (body: object) => console.log(JSON.stringify({ jsonrpc: "2.0", ...body }))
const pendingPermissions = new Map<string, (allowed: boolean) => void>()

function requestBridgePermission(config: Http, action: Action) {
  const id = crypto.randomUUID()
  const pending = Promise.withResolvers<boolean>()
  pendingPermissions.set(id, pending.resolve)
  const foreign = config.name === "opencode-00000000" ? "opencode-ffffffff" : "opencode-00000000"
  send({
    id,
    method: "session/request_permission",
    params: {
      sessionId,
      toolCall: {
        toolCallId: id,
        name: "call_mcp_tool",
        title: `MCP ${action.name}`,
        kind: "execute",
        rawInput: {
          ServerName: action.bridgePermission === "foreign" ? foreign : config.name,
          ToolName: action.bridgePermission === "unlisted" ? "unlisted_tool" : action.name,
          Arguments: action.arguments,
        },
      },
      options: [
        { optionId: "allow", name: "Allow", kind: "allow_once" },
        { optionId: "deny", name: "Deny", kind: "reject_once" },
      ],
    },
  })
  return pending.promise
}

async function callTools(config: Http, calls: Action[]) {
  const headers = new Headers({ "Content-Type": "application/json", Accept: "application/json, text/event-stream" })
  for (const { name, value } of config.headers) headers.set(name, value)
  const post = (body: object) =>
    fetch(config.url, { method: "POST", headers, body: JSON.stringify({ jsonrpc: "2.0", ...body }) })
  let id = 0
  const call = async <T>(method: string, params: object = {}): Promise<T> => {
    const requestID = ++id
    const response = await post({ method, params, id: requestID })
    if (!response.ok) throw new Error(`MCP ${method} returned HTTP ${response.status}`)
    const message = await response.json()
    if (message.jsonrpc !== "2.0" || message.id !== requestID || message.error || !message.result) {
      throw new Error(`MCP ${method} failed: ${JSON.stringify(message)}`)
    }
    return message.result
  }
  const init = await call<{ protocolVersion: string; serverInfo: { name: string } }>("initialize", {
    protocolVersion: "2025-11-25",
    capabilities: {},
    clientInfo: { name: "acp-fixture", version: "1.0.0" },
  })
  if (init.serverInfo.name !== config.name) throw new Error(`Unexpected MCP server: ${init.serverInfo.name}`)
  headers.set("MCP-Protocol-Version", init.protocolVersion)
  const initialized = await post({ method: "notifications/initialized" })
  if (initialized.status !== 202) throw new Error(`MCP initialized notification returned HTTP ${initialized.status}`)

  const listed = await call<{ tools: { name: string }[] }>("tools/list")
  const tools = listed.tools.map((tool) => tool.name)
  const results: McpResult[] = []
  for (const action of calls) {
    if (!tools.includes(action.name)) throw new Error(`Missing ${action.name}`)
    if (action.bridgePermission && !(await requestBridgePermission(config, action))) {
      results.push({ isError: true, content: [{ text: "ACP bridge permission denied" }] })
      continue
    }
    // A fixture request can wait on the round returned by its immediately preceding call.
    const args =
      action.name === "delegation_result" && !action.arguments.sessionID
        ? { ...results.at(-1)?.structuredContent, ...action.arguments }
        : action.arguments
    const { sessionID, roundID, waitSeconds } = args
    results.push(
      await call<McpResult>("tools/call", {
        name: action.name,
        arguments: action.name === "delegation_result" ? { sessionID, roundID, waitSeconds } : args,
      }),
    )
  }
  return { tools, results }
}

for await (const line of createInterface({ input: process.stdin })) {
  const request = JSON.parse(line)
  if (!request.method && pendingPermissions.has(request.id)) {
    pendingPermissions.get(request.id)?.(request.result?.outcome?.optionId === "allow")
    pendingPermissions.delete(request.id)
    continue
  }
  const reply = (result: object) => send({ id: request.id, result })
  const acceptBridge = (servers: Http[]) => {
    if (
      servers.length > 1 ||
      servers.some((server) => server.type !== "http" || !/^opencode-[0-9a-f]{8}$/.test(server.name))
    ) {
      throw new Error("Expected at most one OpenCode Streamable HTTP MCP bridge")
    }
    mcp = servers[0]
  }
  switch (request.method) {
    case "initialize":
      reply({
        protocolVersion: 1,
        agentCapabilities: {
          mcpCapabilities: { http: true },
          ...((await Bun.file(".fixture-load").exists())
            ? { loadSession: true }
            : { sessionCapabilities: { resume: {} } }),
        },
      })
      break
    case "session/new":
      sessionId = crypto.randomUUID()
      await Bun.write(`.fixture-${sessionId}`, backendID)
      setup = request.method
      acceptBridge(request.params.mcpServers)
      reply({ sessionId })
      break
    case "session/resume":
    case "session/load":
      sessionId = request.params.sessionId
      if ((await Bun.file(`.fixture-${sessionId}`).text()) !== backendID) throw new Error("Unknown fixture session")
      setup = request.method
      acceptBridge(request.params.mcpServers)
      reply({})
      break
    case "session/prompt":
      void (async () => {
        const last = request.params.prompt.findLast((part: { text?: string }) =>
          part.text?.startsWith("fixture-tools:"),
        )
        const compacting = request.params.prompt.some((part: { text?: string }) =>
          part.text?.includes("Output only the summary."),
        )
        const actions = compacting
          ? [{ name: "delegation_profiles", arguments: {} }]
          : last && JSON.parse(last.text.slice("fixture-tools:".length))
        const runtime = request.params.prompt.find((part: { text?: string }) =>
          part.text?.includes("<opencode_acp_runtime>"),
        )?.text
        const output = mcp
          ? await callTools(mcp, actions ?? []).catch((error) => ({ error: String(error) }))
          : { tools: [], results: [] }
        send({
          method: "session/update",
          params: {
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              content: {
                type: "text",
                text: compacting
                  ? `ACP compaction probe: ${JSON.stringify(output)}`
                  : JSON.stringify({
                      setup,
                      sessionId,
                      backendID,
                      registered: mcp !== undefined,
                      bridgeName: mcp?.name,
                      runtime,
                      ...output,
                    }),
              },
            },
          },
        })
        reply({ stopReason: "end_turn" })
      })().catch((error) => send({ id: request.id, error: { code: -32603, message: String(error) } }))
      break
    default:
      if (request.id !== undefined) send({ id: request.id, error: { code: -32601, message: "Method not found" } })
  }
}
