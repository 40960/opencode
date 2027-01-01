import { describe, expect, test } from "bun:test"
import { mkdir, symlink } from "node:fs/promises"
import path from "node:path"
import { Context, Effect, Exit, Fiber, Layer, Scope, Stream } from "effect"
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
import { PluginHooks } from "../src/plugin/hooks.js"
import { Provider } from "../src/provider.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { AcpToolBridge } from "../src/session/acp/bridge.js"
import { SessionAcpPermission } from "../src/session/acp/permission.js"
import { SessionExecution } from "../src/session/execution.js"
import { SessionInbox } from "../src/session/inbox.js"
import { SessionStore } from "../src/session/store.js"
import { Shell } from "../src/shell.js"
import { Skill } from "../src/skill.js"
import { Tool } from "../src/tool.js"
import { recordingEnvironmentLayer } from "./fixture/environment.js"
import { tempGlobalLayer } from "./fixture/global.js"
import { offlineModels } from "./fixture/models.js"
import { fakeDaemon } from "./fixture/persistent-pty-daemon.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { testEffect } from "./lib/effect.js"

const liveIt = testEffect(tempGlobalLayer)

async function bridgeRpc(
  server: { url: string; headers: ReadonlyArray<{ name: string; value: string }> },
  body: unknown,
) {
  const response = await fetch(server.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...Object.fromEntries(server.headers.map((header) => [header.name, header.value])),
    },
    body: JSON.stringify(body),
  })
  return (await response.json()) as {
    result?: {
      tools?: Array<{ name: string; description?: string; inputSchema?: Record<string, unknown>; _meta?: Record<string, unknown> }>
      content?: Array<{ type: string; text?: string }>
      isError?: boolean
    }
    error?: { code: number; message: string }
  }
}

describe("ACP skill tool bridge", () => {
  test("exposes skill tool while keeping native file read/write/edit tools excluded", () => {
    expect(AcpToolBridge.isExcludedTool("skill")).toBe(false)
    for (const nativeTool of ["read", "write", "edit", "patch", "apply_patch", "grep", "glob", "list"]) {
      expect(AcpToolBridge.isExcludedTool(nativeTool)).toBe(true)
    }
  })

  liveIt.live("bridges local and virtual skill:// skills with permission enforcement and rejects direct bridge authorize", () =>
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
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      yield* Effect.promise(() =>
        Bun.write(
          path.join(project, ".opencode", "skills", "disk-demo", "SKILL.md"),
          ["---", "name: disk-demo", "description: Local disk skill for ACP parity", "---", "", "LOCAL_DISK_SKILL_BODY"].join("\n"),
        ),
      )
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-skill-test")
      const MODEL_ID = Model.ID.make("acp-skill-model")
      const prompts: string[] = []
      let skillToolMeta: Record<string, unknown> | undefined
      let listedToolNames: string[] = []
      let diskResult: unknown
      let virtualResult: unknown
      let deniedResult: unknown
      let unknownResult: unknown
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Skill Test ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        bridgeToolMeta: antigravityBackend.bridgeToolMeta,
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, _client, _signal, _resume, mcpServers) => {
          const server = mcpServers?.[0]
          if (!server || !("type" in server) || server.type !== "http")
            throw new Error("Expected HTTP bridge MCP server")
          const listed = await bridgeRpc(server, { jsonrpc: "2.0", id: 1, method: "tools/list" })
          const tools = listed.result?.tools ?? []
          listedToolNames = tools.map((tool) => tool.name)
          skillToolMeta = tools.find((tool) => tool.name === "skill")?._meta
          return {
            sessionId: "acp_skill_session",
            mcpServers: [server.name],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              prompts.push(blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n"))
              if (prompts.length === 1) {
                diskResult = await bridgeRpc(server, {
                  jsonrpc: "2.0",
                  id: 2,
                  method: "tools/call",
                  params: { name: "skill", arguments: { id: "disk-demo" } },
                })
                virtualResult = await bridgeRpc(server, {
                  jsonrpc: "2.0",
                  id: 3,
                  method: "tools/call",
                  params: { name: "skill", arguments: { id: "virtual-guide" } },
                })
                deniedResult = await bridgeRpc(server, {
                  jsonrpc: "2.0",
                  id: 4,
                  method: "tools/call",
                  params: { name: "skill", arguments: { id: "blocked-skill" } },
                })
                unknownResult = await bridgeRpc(server, {
                  jsonrpc: "2.0",
                  id: 5,
                  method: "tools/call",
                  params: { name: "skill", arguments: { id: "nonexistent-skill" } },
                })
              }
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
            SessionStore.node,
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
        title: "ACP skill bridge test",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "skill", resource: "blocked-skill", effect: "deny" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Skill Test ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      // Register a virtual skill:// skill and a denied skill in Skill.Service.
      yield* Skill.Service.use((skills) =>
        skills.transform((editor) => {
          editor.add(
            {
              id: Skill.ID.make("virtual-guide"),
              name: Skill.Name.make("virtual-guide"),
              description: "Virtual URI skill for ACP parity",
              path: AbsolutePath.make("skill://virtual-guide/SKILL.md"),
              content: "VIRTUAL_SKILL_BODY",
            },
            {
              "references/note.md": new TextEncoder().encode("VIRTUAL_NOTE"),
            },
          )
          editor.add({
            id: Skill.ID.make("blocked-skill"),
            name: Skill.Name.make("blocked-skill"),
            description: "Denied skill that must not leak",
            path: AbsolutePath.make("skill://blocked-skill/SKILL.md"),
            content: "SECRET_BLOCKED_SKILL_BODY",
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      // Verify SessionAcpPermission.authorize directly rejects action: "bridge".
      const authorize = yield* SessionAcpPermission.make.pipe(Effect.provide(services), Effect.provide(runtime))
      const bridgeAuthorized = yield* authorize(
        { action: "bridge", server: "opencode-12345678", tool: "skill" },
        { toolCallId: "tc1", name: "mcp_opencode-12345678_skill", rawInput: { id: "disk-demo" } },
        PROVIDER_ID,
        { sessionID: session.id, agent: Agent.ID.make("build"), messageID: session.id as never, id: Tool.CallID.make("c1") },
        project,
      )
      expect(bridgeAuthorized).toBe(false)

      yield* sessions.prompt({ sessionID: session.id, text: "load skills" })
      yield* sessions.wait(session.id)

      // Bridge lists `skill` with alwaysLoad metadata and keeps native file tools excluded.
      expect(listedToolNames).toContain("skill")
      expect(skillToolMeta).toEqual({ "antigravity/alwaysLoad": true })
      expect(listedToolNames).not.toContain("read")
      expect(listedToolNames).not.toContain("write")
      expect(listedToolNames).not.toContain("edit")

      // Initial ACP catalog includes both local and virtual skills by <id>, prioritizes the bridged skill tool,
      // omits raw skill paths, the blocked skill, and skill:// URIs.
      expect(prompts[0]).toContain("<id>disk-demo</id>")
      expect(prompts[0]).toContain("<id>virtual-guide</id>")
      expect(prompts[0]).toContain("bridged skill tool")
      expect(prompts[0]).not.toContain("<path>")
      expect(prompts[0]).not.toContain("read its SKILL.md")
      expect(prompts[0]).not.toContain(path.join(project, ".opencode", "skills", "disk-demo", "SKILL.md"))
      expect(prompts[0]).not.toContain("blocked-skill")
      expect(prompts[0]).not.toContain("skill://")

      // Local disk skill loads via bridged skill tool.
      const disk = diskResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(disk.result?.isError).not.toBe(true)
      expect(disk.result?.content?.[0]?.text).toContain("LOCAL_DISK_SKILL_BODY")

      // Virtual skill:// skill loads via bridged skill tool and returns skill:// references.
      const virtual = virtualResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(virtual.result?.isError).not.toBe(true)
      expect(virtual.result?.content?.[0]?.text).toContain("VIRTUAL_SKILL_BODY")
      expect(virtual.result?.content?.[0]?.text).toContain("skill://virtual-guide")

      // Policy-denied skill is rejected by SkillTool permission.assert and never returns its body.
      const denied = deniedResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(denied.result?.isError).toBe(true)
      expect(denied.result?.content?.[0]?.text ?? "").not.toContain("SECRET_BLOCKED_SKILL_BODY")

      // Unknown skill returns an error.
      const unknown = unknownResult as { result?: { isError?: boolean } }
      expect(unknown.result?.isError).toBe(true)
    }),
  )

  liveIt.live("omits virtual/MCP skills from catalog and uses file-read wording when peer lacks HTTP MCP skill bridge", () =>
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
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      yield* Effect.promise(() =>
        Bun.write(
          path.join(project, ".opencode", "skills", "disk-only", "SKILL.md"),
          ["---", "name: disk-only", "description: File-backed skill for non-HTTP ACP peer", "---", "", "DISK_ONLY_BODY"].join("\n"),
        ),
      )
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-no-http-skill")
      const MODEL_ID = Model.ID.make("acp-no-http-skill-model")
      const prompts: string[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "No HTTP MCP ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "acp_no_http_skill_session",
          mcpServers: [],
          image: false,
          closed: new Promise<void>(() => {}),
          prompt: async (blocks, written) => {
            written?.()
            prompts.push(blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n"))
            return { stopReason: "end_turn" }
          },
          cancel: async () => {},
          close: async () => {},
        }),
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
        title: "ACP no HTTP MCP skill catalog",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "No HTTP MCP ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Skill.Service.use((skills) =>
        skills.transform((editor) => {
          editor.add({
            id: Skill.ID.make("virtual-only"),
            name: Skill.Name.make("virtual-only"),
            description: "Virtual skill unreachable without HTTP MCP bridge",
            path: AbsolutePath.make("skill://virtual-only/SKILL.md"),
            content: "VIRTUAL_ONLY_BODY",
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "check skills" })
      yield* sessions.wait(session.id)

      expect(prompts).toHaveLength(1)
      expect(prompts[0]).toContain("<name>disk-only</name>")
      expect(prompts[0]).toContain("read its SKILL.md file at the listed path before proceeding.")
      expect(prompts[0]).not.toContain("virtual-only")
      expect(prompts[0]).not.toContain("bridged skill tool")
    }),
  )

  liveIt.live("omits the skill catalog entirely when a no-bridge peer only has virtual skills without disk SKILL.md", () =>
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
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-no-http-virtual-only")
      const MODEL_ID = Model.ID.make("acp-no-http-virtual-only-model")
      const prompts: string[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "No HTTP MCP Virtual Only ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "acp_no_http_virtual_only_session",
          mcpServers: [],
          image: false,
          closed: new Promise<void>(() => {}),
          prompt: async (blocks, written) => {
            written?.()
            prompts.push(blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n"))
            return { stopReason: "end_turn" }
          },
          cancel: async () => {},
          close: async () => {},
        }),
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
        title: "ACP no HTTP MCP only virtual skill",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "No HTTP MCP Virtual Only ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Skill.Service.use((skills) =>
        skills.transform((editor) => {
          editor.add({
            id: Skill.ID.make("virtual-only"),
            name: Skill.Name.make("virtual-only"),
            description: "Virtual skill that cannot be loaded without a bridge",
            path: AbsolutePath.make("skill://virtual-only/SKILL.md"),
            content: "VIRTUAL_ONLY_BODY",
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "check virtual skill catalog" })
      yield* sessions.wait(session.id)

      expect(prompts).toHaveLength(1)
      expect(prompts[0]).not.toContain("<available_skills>")
      expect(prompts[0]).not.toContain("<id>virtual-only</id>")
      expect(prompts[0]).not.toContain("<name>virtual-only</name>")
      expect(prompts[0]).not.toContain("Virtual skill that cannot be loaded")
      expect(prompts[0]).not.toContain("VIRTUAL_ONLY_BODY")
      expect(prompts[0]).not.toContain("bridged skill tool")
      expect(prompts[0]).not.toContain("read its SKILL.md file")
    }),
  )

  liveIt.live("recognizes a renamed bridged skill tool alias from its underlying tool mapping", () =>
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
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-skill-renamed")
      const MODEL_ID = Model.ID.make("acp-skill-renamed-model")
      const prompts: string[] = []
      let listedToolNames: string[] = []
      let aliasResult: unknown
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Renamed Skill ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        bridgeToolMeta: antigravityBackend.bridgeToolMeta,
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, _client, _signal, _resume, mcpServers) => {
          const server = mcpServers?.[0]
          if (!server || !("type" in server) || server.type !== "http")
            throw new Error("Expected HTTP bridge MCP server")
          const listed = await bridgeRpc(server, { jsonrpc: "2.0", id: 1, method: "tools/list" })
          listedToolNames = (listed.result?.tools ?? []).map((tool) => tool.name)
          return {
            sessionId: "acp_skill_renamed_session",
            mcpServers: [server.name],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              prompts.push(blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n"))
              aliasResult = await bridgeRpc(server, {
                jsonrpc: "2.0",
                id: 2,
                method: "tools/call",
                params: { name: "load_skill", arguments: { id: "virtual-guide" } },
              })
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
        title: "ACP renamed skill tool",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Renamed Skill ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Skill.Service.use((skills) =>
        skills.transform((editor) => {
          editor.add({
            id: Skill.ID.make("virtual-guide"),
            name: Skill.Name.make("virtual-guide"),
            description: "Virtual skill exposed through a renamed bridge tool",
            path: AbsolutePath.make("skill://virtual-guide/SKILL.md"),
            content: "RENAMED_SKILL_BODY",
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "context", (event) =>
          Effect.sync(() => {
            const skillTool = event.tools.skill
            if (!skillTool) return
            event.tools.load_skill = skillTool
            delete event.tools.skill
          }),
        ),
      ).pipe(Effect.provide(services), Effect.orDie)

      yield* sessions.prompt({ sessionID: session.id, text: "load renamed skill" })
      yield* sessions.wait(session.id)

      expect(listedToolNames).toContain("load_skill")
      expect(listedToolNames).not.toContain("skill")
      expect(prompts).toHaveLength(1)
      expect(prompts[0]).toContain("<id>virtual-guide</id>")
      expect(prompts[0]).toContain("bridged skill tool")
      const result = aliasResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(result.result?.isError).not.toBe(true)
      expect(result.result?.content?.[0]?.text).toContain("RENAMED_SKILL_BODY")
    }),
  )

  liveIt.live("rejects bridged skill call when skill permission is ask and user declines, and resolves MCP-style resolver skills", () =>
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
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-skill-ask")
      const MODEL_ID = Model.ID.make("acp-skill-ask-model")
      let askRejectedResult: unknown
      let correctedResult: unknown
      let resolverResult: unknown
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Skill Ask ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        bridgeToolMeta: antigravityBackend.bridgeToolMeta,
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, _client, _signal, _resume, mcpServers) => {
          const server = mcpServers?.[0]
          if (!server || !("type" in server) || server.type !== "http")
            throw new Error("Expected HTTP bridge MCP server")
          await bridgeRpc(server, { jsonrpc: "2.0", id: 1, method: "tools/list" })
          return {
            sessionId: "acp_skill_ask_session",
            mcpServers: [server.name],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              resolverResult = await bridgeRpc(server, {
                jsonrpc: "2.0",
                id: 2,
                method: "tools/call",
                params: { name: "skill", arguments: { id: "plugin-resolver:demo" } },
              })
              askRejectedResult = await bridgeRpc(server, {
                jsonrpc: "2.0",
                id: 3,
                method: "tools/call",
                params: { name: "skill", arguments: { id: "ask-skill" } },
              })
              correctedResult = await bridgeRpc(server, {
                jsonrpc: "2.0",
                id: 4,
                method: "tools/call",
                params: { name: "skill", arguments: { id: "corrected-skill" } },
              })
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
        title: "ACP skill ask and resolver",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "skill", resource: "ask-skill", effect: "ask" },
          { action: "skill", resource: "corrected-skill", effect: "ask" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Skill Ask ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Skill.Service.use((skills) =>
        skills.transform((editor) => {
          editor.add({
            id: Skill.ID.make("ask-skill"),
            name: Skill.Name.make("ask-skill"),
            description: "Skill gated by ask permission",
            path: AbsolutePath.make("skill://ask-skill/SKILL.md"),
            content: "SECRET_ASK_SKILL_BODY",
          })
          editor.add({
            id: Skill.ID.make("corrected-skill"),
            name: Skill.Name.make("corrected-skill"),
            description: "Skill rejected with correction feedback",
            path: AbsolutePath.make("skill://corrected-skill/SKILL.md"),
            content: "SECRET_CORRECTED_SKILL_BODY",
          })
          editor.add(
            {
              id: Skill.ID.make("mcp-demo"),
              name: Skill.Name.make("mcp-demo"),
              description: "Resolved MCP skill",
              autoinvoke: false,
              path: AbsolutePath.make("skill://mcp-demo/SKILL.md"),
              content: "MCP_RESOLVED_SKILL_BODY",
            },
            undefined,
            { type: "mcp", server: "mcp-srv", version: "v1" },
          )
          editor.resolve((id) =>
            Effect.succeed(id === "plugin-resolver:demo" ? Skill.ID.make("mcp-demo") : undefined),
          )
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      const rejectFiber = yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id && event.data.action === "skill"),
        Stream.take(2),
        Stream.runForEach((event) =>
          Permission.Service.use((permission) =>
            permission.reply({
              requestID: event.data.id,
              reply: "reject",
              ...(event.data.resources.includes("corrected-skill") ? { message: "Use the policy document" } : {}),
            }),
          ).pipe(Effect.provide(services)),
        ),
        Effect.forkChild({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "test ask and resolver" })
      yield* sessions.wait(session.id)
      yield* Fiber.join(rejectFiber)

      const askRes = askRejectedResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(askRes.result?.isError).toBe(true)
      expect(askRes.result?.content?.[0]?.text ?? "").not.toContain("SECRET_ASK_SKILL_BODY")

      // Bridged tools return user correction feedback through the MCP isError result.
      const correctedRes = correctedResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(correctedRes.result?.isError).toBe(true)
      expect(correctedRes.result?.content?.[0]?.text ?? "").toContain("Permission rejected by user: Use the policy document")
      expect(correctedRes.result?.content?.[0]?.text ?? "").not.toContain("SECRET_CORRECTED_SKILL_BODY")

      const resolved = resolverResult as { result?: { content?: Array<{ text?: string }>; isError?: boolean } }
      expect(resolved.result?.content?.[0]?.text).toContain("MCP_RESOLVED_SKILL_BODY")
      expect(resolved.result?.content?.[0]?.text).toContain('This skill comes from MCP server "mcp-srv"')
      expect(resolved.result?.isError).not.toBe(true)
    }),
  )

  liveIt.live("authorizes registered skill file reads with skill permission and blocks traversal outside skill directories", () =>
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
      const database = yield* Layer.build(Database.layer())
      const llm = yield* Layer.build(TestLLM.layer({ fallback: TestLLM.text("Done", "done") }))
      const project = (yield* tmpdirScoped()).path
      const skillRoot = path.join(root, "skills")
      const allowedDir = path.join(skillRoot, "allowed")
      const deniedDir = path.join(skillRoot, "denied")
      const askDir = path.join(skillRoot, "ask")
      const aliasDir = path.join(root, "allowed-link")
      const allowedFile = path.join(allowedDir, "SKILL.md")
      const allowedReference = path.join(allowedDir, "references", "note.md")
      const deniedFile = path.join(deniedDir, "SKILL.md")
      const askFile = path.join(askDir, "SKILL.md")
      const secretFile = path.join(skillRoot, "secret.txt")
      const traversal = `${allowedDir}/../secret.txt`
      const siblingDir = path.join(skillRoot, "allowed-evil")
      const siblingFile = path.join(siblingDir, "secret.txt")
      const escapeFile = path.join(allowedDir, "escape.txt")
      const broadDir = path.join(root, "broad-skill")
      const broadSecret = path.join(broadDir, "secret.txt")
      const secretDir = path.join(skillRoot, "secretdir")
      const secretSub = path.join(secretDir, "sub")
      const dirEscapeLink = path.join(allowedDir, "escape-dir-link")
      const dotdotEscape = `${dirEscapeLink}/../secret.txt`
      const dirSkillParent = path.join(root, "dir-skill")
      const dirSkillManifest = path.join(dirSkillParent, "SKILL.md")
      const dirSkillSecret = path.join(dirSkillParent, "secret.txt")
      const homeDotdotEscape = `~/allowed/escape-dir-link/../secret.txt`
      const previousHome = process.env.OPENCODE_TEST_HOME
      process.env.OPENCODE_TEST_HOME = skillRoot
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          if (previousHome === undefined) delete process.env.OPENCODE_TEST_HOME
          else process.env.OPENCODE_TEST_HOME = previousHome
        }),
      )
      yield* Effect.promise(async () => {
        await mkdir(path.join(allowedDir, "references"), { recursive: true })
        await mkdir(deniedDir, { recursive: true })
        await mkdir(askDir, { recursive: true })
        await mkdir(siblingDir, { recursive: true })
        await mkdir(broadDir, { recursive: true })
        await mkdir(secretSub, { recursive: true })
        await mkdir(dirSkillManifest, { recursive: true })
        await Bun.write(allowedFile, "ALLOWED_SKILL")
        await Bun.write(allowedReference, "ALLOWED_NOTE")
        await Bun.write(deniedFile, "DENIED_SKILL")
        await Bun.write(askFile, "ASK_SKILL")
        await Bun.write(secretFile, "OUTSIDE_SECRET")
        await Bun.write(siblingFile, "SIBLING_SECRET")
        await Bun.write(broadSecret, "BROAD_SECRET")
        await Bun.write(path.join(secretDir, "secret.txt"), "DOTDOT_SECRET")
        await Bun.write(dirSkillSecret, "DIR_SKILL_SECRET")
        await symlink(allowedDir, aliasDir)
        await symlink(secretFile, escapeFile)
        await symlink(secretSub, dirEscapeLink)
      })
      const spawns: ChildProcess.Command[] = []
      const PROVIDER_ID = Provider.ID.make("acp-skill-read-parity")
      const MODEL_ID = Model.ID.make("acp-skill-read-parity-model")
      const outcomes: unknown[] = []
      const asked: Array<{ action: string; resources: readonly string[] }> = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Skill Read Parity ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_skill_read_parity"
          const requestRead = async (id: string, file: string) => {
            const call = {
              toolCallId: id,
              name: "read_file",
              title: "Read file",
              kind: "read" as const,
              status: "pending" as const,
              rawInput: { Path: file },
              locations: [{ path: file }],
            }
            await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
            outcomes.push(
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              }),
            )
            await client.sessionUpdate({
              sessionId,
              update: { sessionUpdate: "tool_call_update", toolCallId: id, status: "completed" },
            })
          }
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await requestRead("skill-file", allowedFile)
              await requestRead("skill-reference", allowedReference)
              await requestRead("skill-alias", path.join(aliasDir, "SKILL.md"))
              await requestRead("traversal", traversal)
              await requestRead("sibling-prefix", siblingFile)
              await requestRead("symlink-escape", escapeFile)
              await requestRead("broad-skill-secret", broadSecret)
              await requestRead("symlink-dotdot-escape", dotdotEscape)
              await requestRead("home-dotdot-escape", homeDotdotEscape)
              await requestRead("dir-skill-secret", dirSkillSecret)
              await requestRead("denied-skill", deniedFile)
              await requestRead("ask-skill", askFile)
              return { stopReason: "end_turn" as const }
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
        title: "ACP skill read parity",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "read", resource: "*", effect: "deny" },
          { action: "external_directory", resource: "*", effect: "deny" },
          { action: "skill", resource: "allowed-skill", effect: "allow" },
          { action: "skill", resource: "denied-skill", effect: "deny" },
          { action: "skill", resource: "ask-skill", effect: "ask" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Skill Read Parity ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* Skill.Service.use((skills) =>
        skills.transform((editor) => {
          editor.add({
            id: Skill.ID.make("allowed-skill"),
            name: Skill.Name.make("allowed-skill"),
            description: "Allowed disk skill",
            path: AbsolutePath.make(allowedFile),
            content: "ALLOWED_SKILL",
          })
          editor.add({
            id: Skill.ID.make("denied-skill"),
            name: Skill.Name.make("denied-skill"),
            description: "Denied disk skill",
            path: AbsolutePath.make(deniedFile),
            content: "DENIED_SKILL",
          })
          editor.add({
            id: Skill.ID.make("ask-skill"),
            name: Skill.Name.make("ask-skill"),
            description: "Asked disk skill",
            path: AbsolutePath.make(askFile),
            content: "ASK_SKILL",
          })
          editor.add({
            id: Skill.ID.make("broad-skill"),
            name: Skill.Name.make("broad-skill"),
            description: "Broad directory registration must not widen skill reads",
            path: AbsolutePath.make(broadDir),
            content: "BROAD_SKILL",
          })
          editor.add({
            id: Skill.ID.make("dir-skill"),
            name: Skill.Name.make("dir-skill"),
            description: "Directory named SKILL.md must not widen skill reads",
            path: AbsolutePath.make(dirSkillManifest),
            content: "DIR_SKILL",
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.runForEach((event) =>
          Effect.gen(function* () {
            asked.push({ action: event.data.action, resources: event.data.resources })
            yield* Permission.Service.use((permissions) =>
              permissions.reply({ requestID: event.data.id, reply: "once" }),
            ).pipe(Effect.provide(services))
          }),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "read skill files" })
      yield* sessions.wait(session.id)

      expect(outcomes).toEqual([
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
      ])
      expect(asked).toEqual([{ action: "skill", resources: ["ask-skill"] }])
      expect(asked.some((item) => item.action === "external_directory" || item.action === "read")).toBe(false)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tools = assistant.content.filter((part) => part.type === "tool")
      expect(tools.map((tool) => tool.state.status)).toEqual([
        "completed",
        "completed",
        "completed",
        "error",
        "error",
        "error",
        "error",
        "error",
        "error",
        "error",
        "error",
        "completed",
      ])
      for (const index of [3, 4, 5, 6, 7, 8, 9]) {
        const denied = tools[index]!
        expect(denied.state.status === "error" ? denied.state.error.message : "").toContain("external_directory")
      }
      const deniedSkill = tools[10]!
      expect(deniedSkill.state.status === "error" ? deniedSkill.state.error.message : "").toContain(
        "Permission denied: skill",
      )
    }),
  )
})

