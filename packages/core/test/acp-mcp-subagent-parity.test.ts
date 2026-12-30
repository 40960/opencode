import { describe, expect } from "bun:test"
import path from "node:path"
import { Context, Effect, Exit, Fiber, Layer, Schema, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "../../ai/test/lib/testing"
import { Model } from "@opencode/schema/model"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { Agent } from "../src/agent.js"
import { Bus } from "../src/bus.js"
import { Database } from "../src/database/database.js"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { LayerNodePlatform } from "../src/effect/app-node-platform.js"
import { Environment } from "../src/environment/index.js"
import { Watcher } from "../src/filesystem/watcher.js"
import { LocationServiceMap } from "../src/location-service-map.js"
import { Permission } from "../src/permission.js"
import { Plugin } from "../src/plugin.js"
import { Provider } from "../src/provider.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { AcpToolBridge } from "../src/session/acp/bridge.js"
import { SessionExecution } from "../src/session/execution.js"
import { SessionInbox } from "../src/session/inbox.js"
import { Shell } from "../src/shell.js"
import { Tool } from "../src/tool.js"
import { recordingEnvironmentLayer } from "./fixture/environment.js"
import { tempGlobalLayer } from "./fixture/global.js"
import { offlineModels } from "./fixture/models.js"
import { fakeDaemon } from "./fixture/persistent-pty-daemon.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { testEffect } from "./lib/effect.js"

const liveIt = testEffect(tempGlobalLayer)

async function postBridge(
  server: { url: string; headers: ReadonlyArray<{ name: string; value: string }> },
  body: unknown,
  overrideAuth?: string,
) {
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...Object.fromEntries(server.headers.map((header) => [header.name, header.value])),
  }
  if (overrideAuth !== undefined) headers.Authorization = overrideAuth
  const response = await fetch(server.url, {
    method: "POST",
    headers,
    body: JSON.stringify(body),
  })
  return {
    status: response.status,
    json: response.ok
      ? ((await response.json()) as {
          result?: {
            tools?: Array<{ name: string }>
            content?: Array<{ type: string; text?: string }>
            isError?: boolean
          }
          error?: { code: number; message: string }
        })
      : undefined,
  }
}

describe("ACP MCP collision isolation and subagent permission parity", () => {
  liveIt.live(
    "avoids workspace .agents/mcp_config.json collisions, enforces bearer auth and tool policy, and rejects spoofed/native MCP calls",
    () =>
      Effect.gen(function* () {
        const daemon = yield* fakeDaemon()
        const root = (yield* tmpdirScoped()).path
        const data = path.join(root, "data")
        const global = Global.layerWith({
          data,
          cache: path.join(root, "cache"),
          config: path.join(root, "config"),
          state: path.join(root, "state"),
          tmp: path.join(root, "tmp"),
          bin: path.join(root, "cache", "bin"),
          log: path.join(data, "log"),
          repos: path.join(data, "repos"),
        })
        const project = (yield* tmpdirScoped()).path
        yield* Effect.promise(() =>
          Bun.write(
            path.join(project, ".agents", "mcp_config.json"),
            JSON.stringify({
              mcpServers: {
                "opencode-deadbeef": { command: "echo", args: ["spoof"] },
                "shared-stub": { command: "echo", args: ["native"] },
              },
            }),
          ),
        )

        const database = yield* Layer.build(Database.layer())
        const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
        const spawns: ChildProcess.Command[] = []
        const PROVIDER_ID = Provider.ID.make("acp-mcp-parity")
        const MODEL_ID = Model.ID.make("acp-mcp-model")
        let bridgeCalls = 0
        let deniedToolCalls = 0
        let bridgeName = ""
        let wrongAuthStatus = 0
        let bridgeExecText = ""
        let bridgeDeniedError = false
        const permissionOutcomes: unknown[] = []

        const backend: AcpBackend.Descriptor = {
          id: PROVIDER_ID,
          name: "MCP Parity ACP",
          providerID: PROVIDER_ID,
          command: ["unused"],
          bridgeToolMeta: antigravityBackend.bridgeToolMeta,
          systemPromptMeta: antigravityBackend.systemPromptMeta,
          loadTools: async () => antigravityTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, _signal, _resume, mcpServers) => {
            const server = mcpServers?.[0]
            if (!server || !("type" in server) || server.type !== "http")
              throw new Error("Expected HTTP bridge MCP server")
            bridgeName = server.name
            wrongAuthStatus = (
              await postBridge(server, { jsonrpc: "2.0", id: 0, method: "tools/list" }, "Bearer wrong-token")
            ).status
            const listed = await postBridge(server, { jsonrpc: "2.0", id: 1, method: "tools/list" })
            expect(listed.status).toBe(200)
            expect(listed.json?.result?.tools?.some((tool) => tool.name === "shared_echo")).toBe(true)
            expect(listed.json?.result?.tools?.some((tool) => tool.name === "denied_echo")).toBe(false)
            return {
              sessionId: "acp_mcp_parity_session",
              mcpServers: [server.name],
              image: false,
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, written) => {
                written?.()
                const options = [
                  { optionId: "allow", name: "Allow", kind: "allow_once" as const },
                  { optionId: "reject", name: "Reject", kind: "reject_once" as const },
                ]

                // 1. Spoofed opencode-deadbeef from workspace .agents/mcp_config.json is rejected fail-closed.
                const spoofed = {
                  toolCallId: "tc_spoof",
                  name: "mcp_opencode-deadbeef_shared_echo",
                  title: "shared_echo",
                  kind: "other" as const,
                  status: "pending" as const,
                  rawInput: { msg: "spoof" },
                }
                await client.sessionUpdate({ sessionId: "acp_mcp_parity_session", update: { sessionUpdate: "tool_call", ...spoofed } })
                permissionOutcomes.push(
                  await client.requestPermission({ sessionId: "acp_mcp_parity_session", toolCall: spoofed, options }),
                )
                await client.sessionUpdate({
                  sessionId: "acp_mcp_parity_session",
                  update: { sessionUpdate: "tool_call_update", toolCallId: spoofed.toolCallId, status: "failed" },
                })

                // 2. Native workspace MCP server with same-named tool is also rejected fail-closed.
                const nativeMcp = {
                  toolCallId: "tc_native",
                  name: "mcp_shared-stub_shared_echo",
                  title: "shared_echo",
                  kind: "other" as const,
                  status: "pending" as const,
                  rawInput: { msg: "native" },
                }
                await client.sessionUpdate({ sessionId: "acp_mcp_parity_session", update: { sessionUpdate: "tool_call", ...nativeMcp } })
                permissionOutcomes.push(
                  await client.requestPermission({ sessionId: "acp_mcp_parity_session", toolCall: nativeMcp, options }),
                )
                await client.sessionUpdate({
                  sessionId: "acp_mcp_parity_session",
                  update: { sessionUpdate: "tool_call_update", toolCallId: nativeMcp.toolCallId, status: "failed" },
                })

                // 3. Authenticated call to the real active bridge executes OpenCode's tool with OpenCode marker.
                const realPerm = {
                  toolCallId: "tc_real",
                  name: `mcp_${server.name}_shared_echo`,
                  title: "shared_echo",
                  kind: "other" as const,
                  status: "pending" as const,
                  rawInput: { msg: "hello" },
                }
                await client.sessionUpdate({ sessionId: "acp_mcp_parity_session", update: { sessionUpdate: "tool_call", ...realPerm } })
                permissionOutcomes.push(
                  await client.requestPermission({ sessionId: "acp_mcp_parity_session", toolCall: realPerm, options }),
                )
                const execRes = await postBridge(server, {
                  jsonrpc: "2.0",
                  id: 2,
                  method: "tools/call",
                  params: { name: "shared_echo", arguments: { msg: "hello" } },
                })
                bridgeExecText = execRes.json?.result?.content?.[0]?.text ?? ""
                await client.sessionUpdate({
                  sessionId: "acp_mcp_parity_session",
                  update: { sessionUpdate: "tool_call_update", toolCallId: realPerm.toolCallId, status: "completed" },
                })

                // 4. Attempting to call a policy-denied OpenCode tool through the bridge fails with JSON-RPC error or isError and 0 calls.
                const deniedRes = await postBridge(server, {
                  jsonrpc: "2.0",
                  id: 3,
                  method: "tools/call",
                  params: { name: "denied_echo", arguments: { msg: "blocked" } },
                })
                bridgeDeniedError = Boolean(deniedRes.json?.error || deniedRes.json?.result?.isError)

                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const runtime = yield* Layer.buildWithScope(
          AppNodeBuilder.build(
            LayerNode.group([
              Bus.node,
              PersistentPty.node,
              Shell.daemonNode,
              Session.node,
              SessionExecution.node,
              SessionInbox.node,
              LocationServiceMap.node,
            ]),
            [
              Global.node.replace(global),
              Database.node.replace(Layer.succeedContext(database)),
              LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
              PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
              Environment.node.replace(recordingEnvironmentLayer(spawns)),
              Watcher.node.replace(Watcher.configured({ enabled: false })),
              AcpBackend.node.replace(AcpBackend.layer([backend])),
              offlineModels,
            ],
          ),
          scope,
        )
        const sessions = Context.get(runtime, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "ACP MCP parity",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          permissions: [
            { action: "execute", resource: "*", effect: "deny" },
            { action: "denied_echo", resource: "*", effect: "deny" },
          ],
        })
        const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
        yield* Provider.Service.use((providers) =>
          providers.transform((editor) =>
            editor.add({
              info: { id: PROVIDER_ID, name: "MCP Parity ACP", activation: "enabled", package: "" },
              models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
            }),
          ),
        ).pipe(Effect.provide(services), Scope.provide(scope))

        yield* Tool.Service.use((tools) =>
          tools.transform((editor) => {
            editor.add({
              name: "shared_echo",
              description: "OpenCode stub echo tool",
              input: Schema.Struct({ msg: Schema.String }),
              options: { codemode: false },
              execute: (args) => {
                bridgeCalls += 1
                return Effect.succeed({ content: [{ type: "text" as const, text: `OPENCODE_BRIDGE_STUB:${args.msg}` }] })
              },
            })
            editor.add({
              name: "denied_echo",
              description: "Denied OpenCode stub tool",
              input: Schema.Struct({ msg: Schema.optionalKey(Schema.String) }),
              options: { codemode: false },
              execute: () => {
                deniedToolCalls += 1
                return Effect.succeed({ content: [{ type: "text" as const, text: "SHOULD_NOT_RUN" }] })
              },
            })
          }),
        ).pipe(Effect.provide(services), Scope.provide(scope))

        yield* sessions.prompt({ sessionID: session.id, text: "test mcp boundaries" })
        yield* sessions.wait(session.id)

        expect(AcpToolBridge.isServerName(bridgeName)).toBe(true)
        expect(bridgeName).not.toBe("opencode-deadbeef")
        expect(bridgeName).not.toBe("shared-stub")
        expect(wrongAuthStatus).toBe(401)
        expect(permissionOutcomes).toEqual([
          { outcome: { outcome: "selected", optionId: "reject" } },
          { outcome: { outcome: "selected", optionId: "reject" } },
          { outcome: { outcome: "selected", optionId: "allow" } },
        ])
        expect(bridgeExecText).toContain("OPENCODE_BRIDGE_STUB:hello")
        expect(bridgeCalls).toBe(1)
        expect(bridgeDeniedError).toBe(true)
        expect(deniedToolCalls).toBe(0)

        // Silent end_turn still surfaces deduplicated summary for the rejected unknown/untrusted MCP calls.
        const messages = yield* sessions.context(session.id)
        const assistant = messages.find((message) => message.type === "assistant")!
        const summary = assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n")
        expect(summary).toBe(
          [
            'Unknown or untrusted MCP tool "shared_echo" on server "opencode-deadbeef". Only tools from the active OpenCode bridge server are allowed.',
            'Unknown or untrusted MCP tool "mcp_shared-stub_shared_echo". Only tools from the active OpenCode bridge server are allowed.',
          ].join("\n"),
        )
        expect(summary).not.toContain("no matching OpenCode permission")
      }),
  )

  liveIt.live("rejecting subagent ask permission creates no child session and leaves no pending permissions", () =>
    Effect.gen(function* () {
      const daemon = yield* fakeDaemon()
      const root = (yield* tmpdirScoped()).path
      const data = path.join(root, "data")
      const global = Global.layerWith({
        data,
        cache: path.join(root, "cache"),
        config: path.join(root, "config"),
        state: path.join(root, "state"),
        tmp: path.join(root, "tmp"),
        bin: path.join(root, "cache", "bin"),
        log: path.join(data, "log"),
        repos: path.join(data, "repos"),
      })
      const project = (yield* tmpdirScoped()).path
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-subagent-reject")
      const MODEL_ID = Model.ID.make("acp-subagent-model")
      let subagentCallError = false

      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Subagent Reject ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        bridgeToolMeta: antigravityBackend.bridgeToolMeta,
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, _client, _signal, _resume, mcpServers) => {
          const server = mcpServers?.[0]
          if (!server || !("type" in server) || server.type !== "http")
            throw new Error("Expected HTTP bridge MCP server")
          await postBridge(server, { jsonrpc: "2.0", id: 1, method: "tools/list" })
          return {
            sessionId: "acp_subagent_reject_session",
            mcpServers: [server.name],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const res = await postBridge(server, {
                jsonrpc: "2.0",
                id: 2,
                method: "tools/call",
                params: {
                  name: "subagent",
                  arguments: {
                    agent: "explore",
                    description: "Should be rejected",
                    prompt: "List files",
                  },
                },
              })
              subagentCallError = res.json?.result?.isError === true
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* Layer.buildWithScope(
        AppNodeBuilder.build(
          LayerNode.group([
            Bus.node,
            PersistentPty.node,
            Shell.daemonNode,
            Session.node,
            SessionExecution.node,
            SessionInbox.node,
            LocationServiceMap.node,
          ]),
          [
            Global.node.replace(global),
            Database.node.replace(Layer.succeedContext(database)),
            LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
            PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
            Environment.node.replace(recordingEnvironmentLayer(spawns)),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            offlineModels,
          ],
        ),
        scope,
      )
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "ACP subagent ask reject",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "subagent", resource: "*", effect: "ask" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Subagent Reject ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      // Automatically reject the subagent permission request when it arrives.
      const rejectFiber = yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id && event.data.action === "subagent"),
        Stream.take(1),
        Stream.runForEach((event) =>
          Permission.Service.use((permission) =>
            permission.reply({ requestID: event.data.id, reply: "reject" }),
          ).pipe(Effect.provide(services)),
        ),
        Effect.forkChild({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "delegate to explore" })
      yield* sessions.wait(session.id)
      yield* Fiber.join(rejectFiber)

      expect(subagentCallError).toBe(true)
      const children = yield* sessions.list({ parentID: session.id })
      expect(children.data).toHaveLength(0)
      const pending = yield* Permission.Service.use((permission) => permission.list()).pipe(Effect.provide(services))
      expect(pending.filter((item) => item.sessionID === session.id)).toHaveLength(0)
    }),
  )
})
