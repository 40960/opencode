import { describe, expect, test } from "bun:test"
import { fileURLToPath } from "node:url"
import { ToolDefinition } from "@opencode/ai/effect"
import { Effect } from "effect"
import { Permission } from "../src/permission.js"
import { PermissionPolicy } from "../src/permission/policy.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { managedAgentSpec } from "../src/plugin/provider/antigravity/managed-agent.js"
import { AcpToolBridge } from "../src/session/acp/bridge.js"
import { runtimeInstructions } from "../src/session/acp/history.js"
import { SubagentTool } from "../src/tool/plugin/subagent.js"
import type { Tool } from "../src/tool.js"
import { tmpdir } from "./fixture/tmpdir"

function makeToolRegistry(
  entries: Array<{
    id: string
    description?: string
    schema?: Record<string, unknown>
    options?: Tool.Info["options"]
  }>,
  snapshotOptions?: { codeModeCatalog?: Tool.Snapshot["codeModeCatalog"] },
) {
  const list = entries.map((entry) => ({
    id: entry.id,
    name: entry.id,
    description: entry.description ?? `Tool ${entry.id}`,
    input: (entry.schema ?? { type: "object", properties: {} }) as never,
    ...(entry.options ? { options: entry.options } : {}),
    execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ok" }] }),
  }))
  const registry: Pick<Tool.Interface, "list" | "snapshot"> = {
    list: () => Effect.succeed(list),
    snapshot: (policy, options) => {
      const hidden = options?.tools?.hidden
      const definitions = list
        .filter((item) => !hidden?.has(item.id))
        .filter((item) => !policy || !PermissionPolicy.isActionDenied(policy, item.id))
        .map(
          (item) =>
            new ToolDefinition({
              name: item.id,
              description: item.description,
              inputSchema: item.input,
            }),
        )
      return Effect.succeed({
        ...(snapshotOptions?.codeModeCatalog ? { codeModeCatalog: snapshotOptions.codeModeCatalog } : {}),
        definitions,
        execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ok" }] }),
      })
    },
  }
  return registry as Tool.Interface
}

interface RpcResponse {
  readonly jsonrpc: string
  readonly id: unknown
  readonly result?: {
    readonly protocolVersion?: string
    readonly serverInfo?: { readonly name: string }
    readonly tools?: ReadonlyArray<{
      readonly name: string
      readonly description?: string
      readonly _meta?: Record<string, unknown>
    }>
    readonly content?: ReadonlyArray<Record<string, unknown>>
    readonly isError?: boolean
  }
  readonly error?: { readonly code: number; readonly message: string }
}

async function rpc(url: string, headers: Record<string, string>, body: unknown) {
  return fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    body: JSON.stringify(body),
  })
}

async function rpcJson(url: string, headers: Record<string, string>, body: unknown) {
  const response = await rpc(url, headers, body)
  return (await response.json()) as RpcResponse
}

describe("AcpToolBridge", () => {
  test("routing instructions reflect available shell and subagent tools", () => {
    const both = AcpToolBridge.routingInstructions(new Set(["shell", "subagent"]))
    expect(both).toContain("command execution and delegation")
    expect(both).toContain("OpenCode's `shell` tool")
    expect(both).toContain("OpenCode's `subagent` tool")
    expect(both).toContain("Don't use `run_command` or `invoke_subagent`.")
    const shell = AcpToolBridge.routingInstructions(new Set(["shell"]))
    expect(shell).toContain("owns command execution here")
    expect(shell).toContain("Don't use `run_command`.")
    expect(shell).not.toContain("`invoke_subagent`")
    const subagent = AcpToolBridge.routingInstructions(new Set(["subagent"]))
    expect(subagent).toContain("owns delegation here")
    expect(subagent).toContain("Don't use `invoke_subagent`.")
    expect(subagent).not.toContain("`run_command`")
    expect(AcpToolBridge.routingInstructions(new Set(["other"]))).toBeUndefined()
    const named = AcpToolBridge.routingInstructions(new Set(["shell", "subagent"]), {
      bridgeName: "opencode-a1b2c3d4",
    })
    expect(named).toContain("`opencode-a1b2c3d4`")
    expect(named).toContain("do not retry `run_command`")
    expect(named).toContain("Do not retry rejected native or workspace MCP tool calls")
    expect(named).toContain("do not assume another same-named MCP server is OpenCode's bridge")
    const compat = runtimeInstructions({
      bridgeName: "opencode-a1b2c3d4",
      bridgeTools: new Set(["shell", "subagent", "skill"]),
      routingOffered: false,
    })
    expect(compat).toContain("`opencode-a1b2c3d4`")
    expect(compat).toContain("Prefer `shell` and `subagent` over `run_command` / `invoke_subagent`")
    expect(compat).toContain("do not retry rejected `run_command` or `invoke_subagent` calls")
  })
  test("allocates bridge names deterministically around collisions and throws after exhausting retries", async () => {
    const selection = await Effect.runPromise(
      AcpToolBridge.select(makeToolRegistry([{ id: "shell" }, { id: "skill", options: { codemode: false } }])),
    )
    if (!selection) throw new Error("Expected selection")
    expect(selection.byName.has("skill")).toBe(true)
    expect(selection.directNames.has("skill")).toBe(true)
    const avoid = new Set(["opencode-deadbeef"])
    const queued = ["deadbeef", "cafebabe"]
    let attempts = 0
    const allocated = AcpToolBridge.allocateServerName(avoid, () => {
      attempts += 1
      return queued.shift() ?? "ffffffff"
    })
    expect(allocated).toBe("opencode-cafebabe")
    expect(attempts).toBe(2)

    let exhaustedAttempts = 0
    expect(() =>
      AcpToolBridge.allocateServerName(avoid, () => {
        exhaustedAttempts += 1
        return "deadbeef"
      }),
    ).toThrow("Unable to allocate a non-colliding ACP bridge server name")
    expect(exhaustedAttempts).toBe(64)

    const bridge = await AcpToolBridge.start(selection, antigravityBackend.bridgeToolMeta, { avoidNames: avoid })
    try {
      expect(AcpToolBridge.isServerName(bridge.name)).toBe(true)
      expect(avoid.has(bridge.name)).toBe(false)
    } finally {
      await bridge.close()
    }
  })
  test("advertises optional tool metadata", async () => {
    const selection = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry(
          [
            { id: "shell" },
            { id: "question", options: { codemode: false } },
            { id: "custom_plugin", options: { codemode: false } },
            { id: "execute" },
            { id: "other" },
            { id: "bulk_mcp", options: { codemode: true } },
          ],
          { codeModeCatalog: { tools: [] } },
        ),
      ),
    )
    if (!selection) throw new Error("Expected selection")
    for (const toolMeta of [undefined, antigravityBackend.bridgeToolMeta]) {
      const bridge = await AcpToolBridge.start(selection, toolMeta)
      try {
        if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http")
          throw new Error("Expected HTTP MCP server")
        const header = bridge.mcpServer.headers[0]
        const listed = await rpcJson(
          bridge.mcpServer.url,
          { [header.name]: header.value },
          { jsonrpc: "2.0", id: 1, method: "tools/list" },
        )
        const expected = toolMeta ? { "antigravity/alwaysLoad": true } : undefined
        expect(listed.result?.tools?.find((tool) => tool.name === "shell")?._meta).toEqual(expected)
        expect(listed.result?.tools?.find((tool) => tool.name === "question")?._meta).toEqual(expected)
        expect(listed.result?.tools?.find((tool) => tool.name === "custom_plugin")?._meta).toEqual(expected)
        expect(listed.result?.tools?.find((tool) => tool.name === "execute")?._meta).toEqual(expected)
        expect(listed.result?.tools?.find((tool) => tool.name === "other")?._meta).toBeUndefined()
        expect(listed.result?.tools?.find((tool) => tool.name === "bulk_mcp")?._meta).toBeUndefined()
      } finally {
        await bridge.close()
      }
    }
    const flipped = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry(
          [
            { id: "shell" },
            { id: "question", options: { codemode: false } },
            { id: "custom_plugin" },
            { id: "execute" },
            { id: "other" },
            { id: "bulk_mcp", options: { codemode: true } },
          ],
          { codeModeCatalog: { tools: [] } },
        ),
      ),
    )
    expect(flipped?.fingerprint).not.toBe(selection.fingerprint)
  })

  test("Antigravity metadata follows advertised capabilities", () => {
    const initialized = {
      protocolVersion: 1,
      agentCapabilities: { _meta: { antigravity: { systemPrompt: { append: true } } } },
    }
    expect(antigravityBackend.systemPromptMeta?.(initialized, "prompt")).toEqual({
      antigravity: { systemPrompt: { append: "prompt" } },
    })
    expect(antigravityBackend.systemPromptMeta?.({ protocolVersion: 1 }, "prompt")).toBeUndefined()
    expect(
      antigravityBackend.systemPromptMeta?.(
        { protocolVersion: 1, agentCapabilities: { _meta: { antigravity: {} } } },
        "prompt",
      ),
    ).toBeUndefined()
    expect(antigravityBackend.bridgeToolMeta?.("shell")).toEqual({ "antigravity/alwaysLoad": true })
    expect(antigravityBackend.bridgeToolMeta?.("subagent")).toEqual({ "antigravity/alwaysLoad": true })
    expect(antigravityBackend.bridgeToolMeta?.("other", { direct: true })).toEqual({ "antigravity/alwaysLoad": true })
    expect(antigravityBackend.bridgeToolMeta?.("other", { direct: false })).toBeUndefined()
    expect(antigravityBackend.bridgeToolMeta?.("other")).toBeUndefined()
  })
  test.skipIf(process.platform === "win32")("ACP close tolerates EPERM from an exited process group", async () => {
    await using tmp = await tmpdir()
    await Bun.write(`${tmp.path}/.acp-fixed-session-id`, "fixture-session")
    const connection = new URL("../src/session/acp/connection.ts", import.meta.url).href
    const agent = fileURLToPath(new URL("../../server/test/fixture/acp-fixed-agent.ts", import.meta.url))
    const program = `
      import { connect } from ${JSON.stringify(connection)};
      const peer = await connect(
        [process.execPath, ${JSON.stringify(agent)}],
        ${JSON.stringify(tmp.path)},
        { sessionUpdate() {}, async requestPermission() { return { outcome: { outcome: "cancelled" } }; } },
        new AbortController().signal,
      );
      const kill = process.kill.bind(process);
      process.kill = (pid, signal) => {
        const result = kill(pid, signal);
        if (pid < 0) throw Object.assign(new Error("already exited"), { code: "EPERM" });
        return result;
      };
      await peer.close();
    `
    const child = Bun.spawn([process.execPath, "--eval", program], { stdout: "pipe", stderr: "pipe" })
    const stderr = await new Response(child.stderr).text()
    expect({ code: await child.exited, stderr }).toEqual({ code: 0, stderr: "" })
  })

  test("excludes only exact native harness conflicts and keeps OpenCode host, MCP, and plugin tools", () => {
    for (const name of [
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
    ])
      expect(AcpToolBridge.isExcludedTool(name)).toBe(true)

    for (const name of [
      "shell",
      "execute",
      "question",
      "subagent",
      "skill",
      "generate_image",
      "generate_video",
      "image_generate",
      "video_generate",
      "opencode_session_search",
      "opencode_session_read",
      "opencode_session_rename",
      "opencode_session_move",
      "opencode_session_create",
      "opencode_session_prompt",
      "opencode_session_interrupt",
      "opencode_worktree_create",
      "opencode_worktree_list",
      "opencode_worktree_remove",
      "opencode_models",
      "opencode_list_mcp_resources",
      "opencode_read_mcp_resource",
      "opencode_list_mcp_events",
      "opencode_artifact_create",
      "opencode_artifact_read",
      "opencode_artifact_update",
      "opencode_artifact_delete",
      "automation_create",
      "automation_update",
      "automation_list",
      "automation_pause",
      "automation_resume",
      "automation_delete",
      "machine_list",
      "machine_copy",
      "machine_move",
      "machine_forward",
      "machine_unforward",
      "browser_tabs_list",
      "browser_tabs_open",
      "browser_click",
      "browser_evaluate",
      "browser_screenshot",
      "browser_files_upload",
      "browser_network_list",
      "browser_trace_start",
      "browser_lighthouse",
      "openchamber_render",
      "openchamber_workflow",
      "github_list_issues",
      "linear_create_issue",
    ])
      expect(AcpToolBridge.isExcludedTool(name)).toBe(false)

    // No blanket prefix filter: unregistered names and future host/plugin tools are not hidden.
    for (const name of ["opencode_rename", "session_search", "artifact_create", "opencode_future_tool"])
      expect(AcpToolBridge.isExcludedTool(name)).toBe(false)
  })

  test("bridges OpenCode image and video generators only when registered and allowed", async () => {
    const all = makeToolRegistry([
      { id: "shell" },
      { id: "generate_image", description: "Generate an image." },
      { id: "generate_video", description: "Generate a video." },
    ])
    const selected = await Effect.runPromise(AcpToolBridge.select(all))
    expect(selected?.definitions.map((item) => item.name)).toEqual(["shell", "generate_image", "generate_video"])
    const denied = await Effect.runPromise(
      AcpToolBridge.select(
        all,
        PermissionPolicy.fromRules([{ action: "generate_image", resource: "*", effect: "deny" }]),
      ),
    )
    expect(denied?.definitions.map((item) => item.name)).toEqual(["shell", "generate_video"])

    const bridge = await AcpToolBridge.start(selected!)
    try {
      if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") throw new Error("Expected HTTP MCP server")
      const header = bridge.mcpServer.headers[0]
      const listed = await rpcJson(
        bridge.mcpServer.url,
        { [header.name]: header.value },
        { jsonrpc: "2.0", id: 1, method: "tools/list" },
      )
      expect(listed.result?.tools?.map((tool) => tool.name)).toEqual(["shell", "generate_image", "generate_video"])
      const calls: unknown[] = []
      bridge.bind({
        signal: new AbortController().signal,
        execute: async (name, args) => {
          calls.push({ name, args })
          return { content: [{ type: "text", text: "generated" }] }
        },
      })
      const called = await rpcJson(
        bridge.mcpServer.url,
        { [header.name]: header.value },
        {
          jsonrpc: "2.0",
          id: 2,
          method: "tools/call",
          params: { name: "generate_image", arguments: { prompt: "a cat", aspect: "1:1" } },
        },
      )
      expect(called.result?.content).toEqual([{ type: "text", text: "generated" }])
      expect(calls).toEqual([{ name: "generate_image", args: { prompt: "a cat", aspect: "1:1" } }])
    } finally {
      await bridge.close()
    }
    // When no image/video model is available the tools are not registered, so nothing is offered.
    const withoutMedia = await Effect.runPromise(AcpToolBridge.select(makeToolRegistry([{ id: "shell" }])))
    expect(withoutMedia?.definitions.map((item) => item.name)).toEqual(["shell"])
  })

  test("renamed bridged image tool still trims native generate_image for managed agents", async () => {
    const base = await Effect.runPromise(
      AcpToolBridge.select(makeToolRegistry([{ id: "generate_image", description: "Generate an image." }])),
    )
    if (!base) throw new Error("Expected base selection")
    const { given, tools } = AcpToolBridge.prepareContextTools(base)
    tools.draw_image = tools.generate_image!
    delete tools.generate_image
    const renamed = AcpToolBridge.applyContextTools(base, given, tools)
    if (!renamed) throw new Error("Expected renamed selection")
    expect(renamed.byName.get("draw_image")?.name).toBe("generate_image")

    // The original image tool name must still trim agy's native generate_image after a hook rename.
    const renamedSpec = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeTools: new Set(renamed.byName.keys()),
      originalToolNames: new Set(Array.from(renamed.byName.values(), (item) => item.name)),
    })
    expect(renamedSpec.tools).not.toContain("generate_image")

    // An advertised alias that itself becomes generate_image also replaces the native tool.
    const aliasCollision = managedAgentSpec({
      toolPolicy: PermissionPolicy.fromRules([]),
      bridgeTools: new Set(["generate_image"]),
    })
    expect(aliasCollision.tools).not.toContain("generate_image")

    // Runtime guidance still recognizes renamed shell capabilities from original tool names.
    const runtime = runtimeInstructions({
      bridgeName: "opencode-a1b2c3d4",
      bridgeTools: new Set(["terminal"]),
      originalBridgeTools: new Set(["shell"]),
      routingOffered: true,
    })
    expect(runtime).not.toContain("shell commands")
  })

  test("describes the available subagents and fingerprints their list", async () => {
    const tools = makeToolRegistry([{ id: "shell" }, { id: "subagent" }])
    const first = await Effect.runPromise(AcpToolBridge.select(tools, undefined, "Available subagents:\n- first"))
    const second = await Effect.runPromise(AcpToolBridge.select(tools, undefined, "Available subagents:\n- second"))
    const plain = await Effect.runPromise(AcpToolBridge.select(tools))
    expect(first?.byName.get("shell")?.description).toEndWith(
      "This is OpenCode's shell. A command run with `background: true` reports back to this session when it ends, and its report starts your next turn. Commands you run with your own tools don't report back to OpenCode.",
    )
    expect(first?.byName.get("subagent")?.description).toContain("Available subagents:\n- first")
    expect(first?.byName.get("subagent")?.description).toEndWith(
      "These are OpenCode's subagents. Each one reports back to this session when it finishes, and its report starts your next turn. Subagents you start with your own tools don't report back to OpenCode.",
    )
    expect(plain?.byName.has("subagent")).toBe(false)
    expect(first?.byName.has("subagent")).toBe(true)
    expect(first?.fingerprint).not.toBe(second?.fingerprint)
  })

  test("tools/list gives agy bounded subagent handoff guidance", async () => {
    const selection = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry([{ id: "shell" }, { id: "subagent", description: SubagentTool.description }]),
        undefined,
        "Available subagents:\n- coder",
      ),
    )
    if (!selection) throw new Error("Expected selection")
    const bridge = await AcpToolBridge.start(selection)
    try {
      if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") throw new Error("Expected HTTP MCP server")
      const header = bridge.mcpServer.headers[0]
      const listed = await rpcJson(
        bridge.mcpServer.url,
        { [header.name]: header.value },
        { jsonrpc: "2.0", id: 1, method: "tools/list" },
      )
      const description = listed.result?.tools?.find((tool) => tool.name === "subagent")?.description ?? ""
      expect(description).toContain("Available subagents:\n- coder")
      expect(description).toContain("New child sessions start with fresh context")
      expect(description).toContain("one bounded patch")
      expect(description).toContain("NEEDS_SCOPE")
      expect(description).toContain("reports back to this session")
    } finally {
      await bridge.close()
    }
  })

  test("offers Code Mode with its catalog when execute is allowed", async () => {
    const codeModeCatalog = {
      tools: [
        {
          type: "namespace" as const,
          name: "demo",
          tools: [
            { type: "tool" as const, name: "marker", description: "Marker", signature: "demo.marker()", pinned: true },
          ],
        },
      ],
    }
    const definitions = [
      new ToolDefinition({ name: "direct_tool", description: "Direct", inputSchema: { type: "object" } }),
      new ToolDefinition({ name: "execute", description: "Run code", inputSchema: { type: "object" } }),
    ]
    const registry: Pick<Tool.Interface, "list" | "snapshot"> = {
      list: () => Effect.succeed([]),
      snapshot: (policy) => {
        const denied = policy && PermissionPolicy.isActionDenied(policy, "execute")
        return Effect.succeed({
          definitions: denied
            ? [
                definitions[0],
                new ToolDefinition({ name: "demo_marker", description: "Marker", inputSchema: { type: "object" } }),
              ]
            : definitions,
          ...(denied ? {} : { codeModeCatalog }),
          execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ok" }] }),
        })
      },
    }
    const selected = await Effect.runPromise(AcpToolBridge.select(registry as Tool.Interface))
    expect(selected?.definitions.map((item) => item.name)).toEqual(["direct_tool", "execute"])
    expect(selected?.definitions[1]?.description).toContain("demo.marker()")
    codeModeCatalog.tools[0].tools[0].signature = "demo.marker(value)"
    const changed = await Effect.runPromise(AcpToolBridge.select(registry as Tool.Interface))
    expect(changed?.fingerprint).not.toBe(selected?.fingerprint)
    const denied = await Effect.runPromise(
      AcpToolBridge.select(
        registry as Tool.Interface,
        PermissionPolicy.fromRules([{ action: "execute", resource: "*", effect: "deny" }]),
      ),
    )
    expect(denied?.definitions.map((item) => item.name)).toEqual(["direct_tool", "demo_marker"])

    if (!selected) throw new Error("Expected selection")
    const bridge = await AcpToolBridge.start(selected)
    if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") throw new Error("Expected HTTP MCP server")
    const calls: unknown[] = []
    bridge.bind({
      signal: new AbortController().signal,
      execute: async (name, args) => {
        calls.push({ name, args })
        return { content: [{ type: "text", text: "done" }] }
      },
    })
    try {
      const header = bridge.mcpServer.headers[0]
      const listed = await rpcJson(
        bridge.mcpServer.url,
        { [header.name]: header.value },
        {
          jsonrpc: "2.0",
          id: 2,
          method: "tools/list",
        },
      )
      expect(listed.result?.tools?.find((tool) => tool.name === "execute")?.description).toContain("demo.marker()")
      await rpcJson(
        bridge.mcpServer.url,
        { [header.name]: header.value },
        {
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "execute", arguments: { code: "return 1" } },
        },
      )
      expect(calls).toEqual([{ name: "execute", args: { code: "return 1" } }])
    } finally {
      await bridge.close()
    }
  })

  test("maps a bridged execute call to a Code Mode row", () => {
    const update = {
      toolCallId: "execute",
      name: "call_mcp_tool",
      kind: "execute" as const,
      rawInput: { ServerName: "opencode-12345678", ToolName: "execute", Arguments: { code: "return 1" } },
      status: "completed" as const,
      rawOutput: "done",
    }
    const tool = antigravityTools.normalize(update)
    expect(tool).toEqual({
      name: "execute",
      input: { code: "return 1" },
      permission: { action: "bridge", server: "opencode-12345678", tool: "execute" },
    })
    expect(antigravityTools.format(tool.name, update, tool.input)).toEqual({ text: "done" })
  })

  test("maps a bridged question call to a native question row", () => {
    const questions = [
      {
        header: "Deploy",
        question: "Deploy now?",
        options: [{ label: "Yes", description: "Ship it" }],
      },
    ]
    const update = {
      toolCallId: "question",
      name: "call_mcp_tool",
      kind: "other" as const,
      rawInput: { ServerName: "opencode-12345678", ToolName: "question", Arguments: { questions } },
      status: "completed" as const,
      rawOutput: 'User has answered your questions: "Deploy now?"="Yes".',
    }
    const tool = antigravityTools.normalize(update)
    expect(tool).toEqual({
      name: "question",
      input: { questions },
      permission: { action: "bridge", server: "opencode-12345678", tool: "question" },
    })
    expect(antigravityTools.format(tool.name, update, tool.input)).toEqual({
      text: 'User has answered your questions: "Deploy now?"="Yes".',
    })
  })

  test("select returns undefined when only built-ins exist and respects permission denies", async () => {
    const builtinsOnly = makeToolRegistry([{ id: "read" }, { id: "bash" }, { id: "grep" }])
    const none = await Effect.runPromise(AcpToolBridge.select(builtinsOnly))
    expect(none).toBeUndefined()

    // OpenCode host tools across former prefix groups are bridged now.
    const hostTools = makeToolRegistry([
      { id: "read" },
      { id: "opencode_session_move", description: "Move session" },
      { id: "opencode_session_create", description: "Create session" },
      { id: "opencode_worktree_list", description: "List worktrees" },
      { id: "opencode_artifact_create", description: "Publish artifact" },
      { id: "automation_list", description: "List automations" },
      { id: "machine_list", description: "List machines" },
      { id: "browser_tabs_list", description: "List tabs" },
    ])
    const hostSelection = await Effect.runPromise(AcpToolBridge.select(hostTools))
    expect(hostSelection?.definitions.map((item) => item.name)).toEqual([
      "opencode_session_move",
      "opencode_session_create",
      "opencode_worktree_list",
      "opencode_artifact_create",
      "automation_list",
      "machine_list",
      "browser_tabs_list",
    ])

    const mixed = makeToolRegistry([
      { id: "read" },
      { id: "openchamber_render", description: "Render HTML" },
      { id: "github_list_issues", description: "List issues" },
      { id: "secret_admin_tool", description: "Denied tool" },
    ])
    const policy = PermissionPolicy.fromRules([{ action: "secret_admin_tool", resource: "*", effect: "deny" }])
    const selected = await Effect.runPromise(AcpToolBridge.select(mixed, policy))
    expect(selected).toBeDefined()
    expect(selected?.definitions.map((item) => item.name)).toEqual(["openchamber_render", "github_list_issues"])

    const changed = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry([
          { id: "openchamber_render", description: "Render HTML v2" },
          { id: "github_list_issues", description: "List issues" },
        ]),
      ),
    )
    expect(changed?.fingerprint).not.toBe(selected?.fingerprint)
  })

  test("serves Streamable HTTP MCP with bearer auth, tool calls, errors, and abort propagation", async () => {
    const selection = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry([
          {
            id: "openchamber_render",
            description: "Render a view",
            schema: { type: "object", properties: { html: { type: "string" } }, required: ["html"] },
          },
          {
            id: "slow_tool",
            description: "Waits for abort",
            schema: { type: "object", properties: {} },
          },
        ]),
      ),
    )
    expect(selection).toBeDefined()
    const bridge = await AcpToolBridge.start(selection!)
    if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") {
      throw new Error("Expected HTTP MCP server")
    }
    const url = bridge.mcpServer.url
    const authHeader = bridge.mcpServer.headers[0]
    const auth = { [authHeader.name]: authHeader.value }

    try {
      // Auth & method checks
      expect(bridge.listed()).toBe(false)
      expect((await rpc(url, {}, { jsonrpc: "2.0", id: 1, method: "tools/list" })).status).toBe(401)
      expect(bridge.listed()).toBe(false)
      for (const invalid of [
        { id: {} },
        { id: [] },
        { id: true },
        { id: null },
        { id: 1, params: [] },
        { id: 1, params: null },
      ]) {
        const response = await rpc(url, auth, { jsonrpc: "2.0", method: "tools/list", ...invalid })
        expect(response.status).toBe(200)
        expect(bridge.listed()).toBe(false)
      }
      expect((await rpc(url, {}, { jsonrpc: "2.0", id: 1, method: "ping" })).status).toBe(401)
      expect((await rpc(url, { Authorization: "Bearer wrong" }, { jsonrpc: "2.0", id: 1, method: "ping" })).status).toBe(
        401,
      )
      expect((await fetch(url.replace("/mcp", "/other"), { method: "POST", headers: auth })).status).toBe(404)
      expect((await fetch(url, { method: "GET", headers: auth })).status).toBe(405)
      expect((await fetch(url, { method: "DELETE", headers: auth })).status).toBe(200)

      // Notification returns 202
      expect((await rpc(url, auth, { jsonrpc: "2.0", method: "notifications/initialized", params: {} })).status).toBe(202)

      // Unknown method returns -32601 (matches agy's server/discover probe)
      const discover = await rpcJson(url, auth, { jsonrpc: "2.0", id: 1, method: "server/discover" })
      expect(discover).toEqual({
        jsonrpc: "2.0",
        id: 1,
        error: { code: -32601, message: "Method not found: server/discover" },
      })

      // Initialize & tools/list
      const init = await rpcJson(url, auth, {
        jsonrpc: "2.0",
        id: 2,
        method: "initialize",
        params: { protocolVersion: "2025-11-25" },
      })
      expect(init.result?.protocolVersion).toBe("2025-11-25")
      expect(init.result?.serverInfo?.name).toBe(AcpToolBridge.SERVER_NAME)

      const listed = await rpcJson(url, auth, { jsonrpc: "2.0", id: 3, method: "tools/list" })
      expect(listed.result?.tools?.map((tool) => tool.name)).toEqual(["openchamber_render", "slow_tool"])
      expect(bridge.listed()).toBe(true)

      // Calling while unbound returns isError
      const unbound = await rpcJson(url, auth, {
        jsonrpc: "2.0",
        id: 4,
        method: "tools/call",
        params: { name: "openchamber_render", arguments: { html: "<p>hi</p>" } },
      })
      expect(unbound.result?.isError).toBe(true)

      // Bind active turn: text + image return
      const controller = new AbortController()
      const slowStarted = Promise.withResolvers<void>()
      let observedAborted = false
      bridge.bind({
        signal: controller.signal,
        execute: async (name, args, signal) => {
          if (name === "slow_tool") {
            slowStarted.resolve()
            return new Promise((_, reject) => {
              signal.addEventListener(
                "abort",
                () => {
                  observedAborted = true
                  reject(new Error("aborted"))
                },
                { once: true },
              )
            })
          }
          if (args.html === "deny") throw new Error("Permission declined")
          return {
            content: [
              { type: "text", text: `rendered:${String(args.html)}` },
              { type: "file", mime: "image/png", uri: "data:image/png;base64,AAAA" },
            ],
          }
        },
      })

      const ok = await rpcJson(url, auth, {
        jsonrpc: "2.0",
        id: 5,
        method: "tools/call",
        params: { name: "openchamber_render", arguments: { html: "<h1>ok</h1>" } },
      })
      expect(ok.result).toEqual({
        content: [
          { type: "text", text: "rendered:<h1>ok</h1>" },
          { type: "image", data: "AAAA", mimeType: "image/png" },
        ],
      })

      // Tool error / permission decline surfaces as isError
      const denied = await rpcJson(url, auth, {
        jsonrpc: "2.0",
        id: 6,
        method: "tools/call",
        params: { name: "openchamber_render", arguments: { html: "deny" } },
      })
      expect(denied.result).toEqual({
        content: [{ type: "text", text: "Permission declined" }],
        isError: true,
      })

      // Unknown tool returns -32602
      const unknown = await rpcJson(url, auth, {
        jsonrpc: "2.0",
        id: 7,
        method: "tools/call",
        params: { name: "does_not_exist", arguments: {} },
      })
      expect(unknown.error?.code).toBe(-32602)

      // Abort signal propagates into in-flight tool execution
      const inFlight = rpcJson(url, auth, {
        jsonrpc: "2.0",
        id: 8,
        method: "tools/call",
        params: { name: "slow_tool", arguments: {} },
      })
      await slowStarted.promise
      controller.abort(new Error("user cancelled"))
      const aborted = await inFlight
      expect(observedAborted).toBe(true)
      expect(aborted.result?.isError).toBe(true)

      bridge.unbind()
    } finally {
      await bridge.close()
    }
  })

  test("unbind aborts calls accepted during the prompt", async () => {
    const selection = await Effect.runPromise(AcpToolBridge.select(makeToolRegistry([{ id: "slow_tool" }])))
    if (!selection) throw new Error("Expected selection")
    const bridge = await AcpToolBridge.start(selection)
    if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") throw new Error("Expected HTTP bridge")
    const header = bridge.mcpServer.headers[0]
    const started = Promise.withResolvers<AbortSignal>()
    bridge.bind({
      signal: new AbortController().signal,
      execute: async (_name, _args, signal) => {
        started.resolve(signal)
        return new Promise((_resolve, reject) =>
          signal.addEventListener("abort", () => reject(signal.reason), { once: true }),
        )
      },
    })
    const pending = rpcJson(bridge.mcpServer.url, { [header.name]: header.value }, {
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name: "slow_tool", arguments: {} },
    })
    const signal = await started.promise
    bridge.unbind()
    expect(signal.aborted).toBe(true)
    await pending
    await bridge.close()
  })

  test("closing the bridge aborts an accepted call", async () => {
    const selection = await Effect.runPromise(AcpToolBridge.select(makeToolRegistry([{ id: "slow_tool" }])))
    if (!selection) throw new Error("Expected selection")
    const bridge = await AcpToolBridge.start(selection)
    if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") throw new Error("Expected HTTP bridge")
    const header = bridge.mcpServer.headers[0]
    const started = Promise.withResolvers<AbortSignal>()
    bridge.bind({
      signal: new AbortController().signal,
      execute: async (_name, _args, signal) => {
        started.resolve(signal)
        return new Promise((_resolve, reject) =>
          signal.addEventListener("abort", () => reject(signal.reason), { once: true }),
        )
      },
    })
    const pending = rpcJson(bridge.mcpServer.url, { [header.name]: header.value }, {
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name: "slow_tool", arguments: {} },
    }).catch(() => undefined)
    const signal = await started.promise
    await bridge.close()
    expect(signal.aborted).toBe(true)
    expect(signal.reason).toEqual(new Error("ACP prompt ended"))
    await pending
  })

  test("antigravityTools unwraps bridged opencode MCP calls", () => {
    const bridged = antigravityTools.normalize({
      toolCallId: "call-1",
      name: "call_mcp_tool",
      title: "MCP Tool openchamber_render",
      kind: "execute",
      rawInput: {
        ServerName: "opencode-12345678",
        ToolName: "openchamber_render",
        Arguments: { title: "Preview", html: "<div>hi</div>" },
      },
    })
    expect(bridged).toEqual({
      name: "openchamber_render",
      input: { title: "Preview", html: "<div>hi</div>" },
      permission: { action: "bridge", server: "opencode-12345678", tool: "openchamber_render" },
    })

    const externalMcp = antigravityTools.normalize({
      toolCallId: "call-2",
      name: "call_mcp_tool",
      title: "MCP Tool agents_list",
      kind: "execute",
      rawInput: {
        ServerName: "elevenlabs",
        ToolName: "agents_list",
        Arguments: {},
      },
    })
    expect(externalMcp.name).toBe("call_mcp_tool")

    const builtinCollision = antigravityTools.normalize({
      toolCallId: "call-3",
      name: "call_mcp_tool",
      title: "MCP Tool shell",
      kind: "execute",
      rawInput: {
        ServerName: "opencode-12345678",
        ToolName: "shell",
        Arguments: { command: "ls" },
      },
    })
    expect(builtinCollision.name).toBe("shell")
    expect(builtinCollision.permission).toMatchObject({ action: "bridge" })
  })

  test("applyContextTools reconciles renames, edits, deletions, and drops invented tools without mutating originals", async () => {
    const originalSchema = { type: "object", properties: { id: { type: "string" } }, required: ["id"] }
    const base = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry([
          { id: "memory_wake", description: "Wake memory", schema: originalSchema, options: { codemode: false } },
          { id: "memory_note", description: "Save note", options: { codemode: false } },
        ]),
      ),
    )
    if (!base) throw new Error("Expected base selection")

    const { given, tools } = AcpToolBridge.prepareContextTools(base)
    ;(tools.memory_wake!.input as { required: string[] }).required.push("extra")
    expect(originalSchema.required).toEqual(["id"])

    tools.wake_alias = { ...tools.memory_wake!, description: "Renamed wake" }
    // Move original object identity to test identity-based rename mapping.
    tools.wake_alias = tools.memory_wake!
    tools.wake_alias.description = "Renamed wake"
    delete tools.memory_wake
    delete tools.memory_note
    tools.invented_tool = { description: "Invented", input: { type: "object", properties: {} } }

    const applied = AcpToolBridge.applyContextTools(base, given, tools)
    expect(applied).toBeDefined()
    expect(applied?.definitions.map((item) => item.name)).toEqual(["wake_alias"])
    expect(applied?.definitions[0]?.description).toBe("Renamed wake")
    expect(applied?.byName.get("wake_alias")?.name).toBe("memory_wake")
    expect(applied?.directNames.has("wake_alias")).toBe(true)
    expect(applied?.byName.has("invented_tool")).toBe(false)
    expect(applied?.fingerprint).not.toBe(base.fingerprint)

    const empty = AcpToolBridge.applyContextTools(base, given, {})
    expect(empty).toBeUndefined()
  })

  test("applyContextTools changes fingerprint when the same advertised alias rebinds to a different original tool", async () => {
    const schema = { type: "object", properties: { q: { type: "string" } } }
    const base = await Effect.runPromise(
      AcpToolBridge.select(
        makeToolRegistry([
          { id: "memory_wake", description: "Same description", schema, options: { codemode: false } },
          { id: "memory_recall", description: "Same description", schema, options: { codemode: false } },
        ]),
      ),
    )
    if (!base) throw new Error("Expected base selection")

    const first = AcpToolBridge.prepareContextTools(base)
    first.tools.lookup = first.tools.memory_wake!
    delete first.tools.memory_wake
    delete first.tools.memory_recall
    const boundWake = AcpToolBridge.applyContextTools(base, first.given, first.tools)

    const second = AcpToolBridge.prepareContextTools(base)
    second.tools.lookup = second.tools.memory_recall!
    delete second.tools.memory_wake
    delete second.tools.memory_recall
    const boundRecall = AcpToolBridge.applyContextTools(base, second.given, second.tools)

    expect(boundWake?.byName.get("lookup")?.name).toBe("memory_wake")
    expect(boundRecall?.byName.get("lookup")?.name).toBe("memory_recall")
    expect(boundWake?.fingerprint).not.toBe(boundRecall?.fingerprint)
  })


  test("maps permission errors to readable MCP tool call failures", async () => {
    const selection = await Effect.runPromise(AcpToolBridge.select(makeToolRegistry([{ id: "demo" }])))
    if (!selection) throw new Error("Expected selection")
    const bridge = await AcpToolBridge.start(selection)
    if (!("url" in bridge.mcpServer) || bridge.mcpServer.type !== "http") throw new Error("Expected HTTP bridge")
    const header = bridge.mcpServer.headers[0]
    const errors = new Map<string, unknown>([
      ["declined", new Permission.DeclinedError()],
      ["cancelled", new Permission.CancelledError()],
      [
        "blocked",
        new Permission.BlockedError({ rules: [], permission: "demo", resources: ["*"], reason: "Denied by policy" }),
      ],
      ["corrected", new Permission.CorrectedError({ feedback: "Use read only" })],
      ["wrapped", new Error("wrapper", { cause: new Permission.DeclinedError() })],
      ["plain", new Error("plain failure")],
    ])
    bridge.bind({
      signal: new AbortController().signal,
      execute: async (_name, args) => {
        throw errors.get(String(args.kind))
      },
    })
    try {
      for (const [kind, expected] of [
        ["declined", "Permission declined by user."],
        ["cancelled", "Permission request cancelled because the location shut down."],
        ["blocked", "Blocked by OpenCode permission policy: Denied by policy"],
        ["corrected", "Permission rejected by user: Use read only"],
        ["wrapped", "Permission declined by user."],
        ["plain", "plain failure"],
      ] as const) {
        const response = await rpcJson(
          bridge.mcpServer.url,
          { [header.name]: header.value },
          {
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: { name: "demo", arguments: { kind } },
          },
        )
        expect(response.result).toEqual({ content: [{ type: "text", text: expected }], isError: true })
      }
    } finally {
      await bridge.close()
    }
  })
})
