import { describe, expect } from "bun:test"
import { SystemPart } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Instance } from "@opencode/core/instance/service"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { Location } from "@opencode/core/location"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { antigravityBackend } from "@opencode/core/plugin/provider/antigravity/backend"
import { antigravityTools } from "@opencode/core/plugin/provider/antigravity/tools"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend, type Peer } from "@opencode/core/session/acp/backend"
import { CONTEXT_INSTRUCTIONS_REMOVED } from "@opencode/core/session/acp/history"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionStore } from "@opencode/core/session/store"
import { ShellSelect } from "@opencode/core/shell/select"
import { Snapshot } from "@opencode/core/snapshot"
import { Tool } from "@opencode/core/tool"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Effect, Layer, Schema } from "effect"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"

const providerID = Provider.ID.make("fake-acp")
const modelID = Model.ID.make("fake-model")
const acpModel = Model.Ref.make({ providerID, id: modelID })

const MEMORY_TOOLS = ["memory_wake", "memory_recall", "memory_note", "memory_zoom", "memory_nap"] as const
const MEMORY_GUIDANCE = "Use memory_wake at the start of a fresh main session."

interface RpcResponse {
  readonly jsonrpc: string
  readonly id: unknown
  readonly result?: {
    readonly tools?: ReadonlyArray<{
      readonly name: string
      readonly description?: string
      readonly inputSchema?: Record<string, unknown>
      readonly _meta?: Record<string, unknown>
    }>
    readonly content?: ReadonlyArray<{ readonly type: string; readonly text?: string }>
    readonly isError?: boolean
  }
  readonly error?: { readonly code: number; readonly message: string }
}

async function bridgeRpc(
  server: { readonly url: string; readonly headers: ReadonlyArray<{ readonly name: string; readonly value: string }> },
  body: unknown,
) {
  const header = server.headers[0]
  const response = await fetch(server.url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...(header ? { [header.name]: header.value } : {}),
    },
    body: JSON.stringify(body),
  })
  return (await response.json()) as RpcResponse
}

type FakePeerRecord = {
  readonly sessionId: string
  readonly mcpServers: ReadonlyArray<{
    readonly type?: string
    readonly name: string
    readonly url?: string
    readonly headers?: ReadonlyArray<{ readonly name: string; readonly value: string }>
  }>
  readonly prompts: string[]
  readonly listedPerTurn: Array<
    ReadonlyArray<{
      readonly name: string
      readonly description?: string
      readonly _meta?: Record<string, unknown>
    }>
  >
  readonly callResults: Array<RpcResponse>
}

function makeFakeBackend(options?: { readonly callTool?: string }) {
  const peers: FakePeerRecord[] = []
  let seq = 0
  const descriptor: AcpBackend.Descriptor = {
    id: providerID,
    providerID,
    name: "Fake ACP",
    command: ["fake-acp"],
    bridgeToolMeta: antigravityBackend.bridgeToolMeta,
    resolve: (available, ref) => {
      const found = available.find((item) => item.providerID === ref.providerID && item.id === ref.id)
      if (!found) return undefined
      return { model: ref, modelID: ref.id }
    },
    connect: async (_command, _cwd, client, _signal, resume, mcpServers) => {
      const sessionId = resume?.sessionId ?? `acp_peer_${++seq}`
      const attached = (mcpServers ?? []) as FakePeerRecord["mcpServers"]
      let markClosed!: () => void
      const closed = new Promise<void>((resolve) => {
        markClosed = resolve
      })
      const record: FakePeerRecord = {
        sessionId,
        mcpServers: attached,
        prompts: [],
        listedPerTurn: [],
        callResults: [],
      }
      peers.push(record)
      const peer: Peer = {
        sessionId,
        image: false,
        mcpServers: attached.map((server) => server.name),
        closed,
        select: async () => {},
        prompt: async (blocks, onWrite) => {
          onWrite?.()
          const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
          record.prompts.push(text)
          const httpServer = attached.find(
            (server): server is { type: "http"; name: string; url: string; headers: { name: string; value: string }[] } =>
              server.type === "http" && typeof server.url === "string" && Array.isArray(server.headers),
          )
          if (httpServer) {
            const listed = await bridgeRpc(httpServer, { jsonrpc: "2.0", id: 1, method: "tools/list" })
            record.listedPerTurn.push(listed.result?.tools ?? [])
            if (options?.callTool) {
              const called = await bridgeRpc(httpServer, {
                jsonrpc: "2.0",
                id: 2,
                method: "tools/call",
                params: { name: options.callTool, arguments: {} },
              })
              record.callResults.push(called)
            }
          } else {
            record.listedPerTurn.push([])
          }
          client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              content: { type: "text", text: `ok:${record.prompts.length}` },
            },
          })
          return { stopReason: "end_turn" }
        },
        cancel: async () => {},
        close: async () => {
          markClosed()
        },
      }
      return peer
    },
    loadTools: async () => antigravityTools,
  }
  return { descriptor, peers }
}

const makeRuntime = (directory: string, backend: AcpBackend.Descriptor) => {
  const llm = TestLLM.testLayer({ fallback: TestLLM.text("Native ok", "native-ok") })
  return Layer.merge(
    llm,
    AppNodeBuilder.build(
      LayerNode.group([
        AcpBackend.node,
        Agent.node,
        Bus.node,
        Database.node,
        Environment.node,
        FileAccess.node,
        Instance.node,
        Job.node,
        KV.node,
        Location.node,
        Model.node,
        Permission.node,
        Plugin.node,
        PluginHooks.node,
        Provider.node,
        Session.node,
        SessionExecution.node,
        SessionInbox.node,
        SessionRunnerLLM.node,
        SessionStore.node,
        ShellSelect.node,
        Snapshot.node,
        Tool.node,
      ]),
      [
        Location.node.replace(Location.boundNode({ directory: AbsolutePath.make(directory) })),
        Watcher.node.replace(Watcher.configured({ enabled: false })),
        LayerNodePlatform.aiClient.replace(llm),
        AcpBackend.node.replace(
          Layer.succeed(AcpBackend.Service, {
            get: (id) => Effect.succeed(id === backend.providerID ? backend : undefined),
            has: (id) => Effect.succeed(id === backend.providerID),
            list: () => Effect.succeed([backend]),
            getById: (id) => Effect.succeed(id === backend.id ? backend : undefined),
            account: () => Effect.succeed(undefined),
          }),
        ),
        offlineModels,
      ],
    ),
  )
}

function withHarness<A, E, R>(
  effect: (ctx: {
    readonly dir: string
    readonly fake: ReturnType<typeof makeFakeBackend>
    readonly inLocation: <B, E2, R2>(
      session: Session.Info,
      eff: Effect.Effect<B, E2, R2>,
    ) => Effect.Effect<B, E2 | Instance.Error, Exclude<R2, Instance.Services>>
    readonly sendTurn: (
      session: Session.Info,
      text: string,
      agent?: Agent.ID,
    ) => Effect.Effect<void, unknown, any>
  }) => Effect.Effect<A, E, R>,
  options?: Parameters<typeof makeFakeBackend>[0],
) {
  return Effect.scoped(
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const fake = makeFakeBackend(options)
      const runtime = makeRuntime(dir, fake.descriptor)
      return yield* Effect.gen(function* () {
        const instances = yield* Instance.Service
        const inLocation = <B, E2, R2>(session: Session.Info, eff: Effect.Effect<B, E2, R2>) =>
          instances.provide(session)(eff)
        const sessions = yield* Session.Service
        const seed = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Seed",
        })
        yield* inLocation(
          seed,
          Effect.gen(function* () {
            const providers = yield* Provider.Service
            yield* providers.transform((editor) => {
              editor.add({
                info: {
                  id: providerID,
                  name: "Fake ACP",
                  activation: "enabled",
                  package: "",
                },
                models: [Model.Info.default(providerID, modelID)],
              })
            })
            const agents = yield* Agent.Service
            yield* agents.transform((editor) => {
              editor.update(Agent.ID.make("main"), (agent) => {
                agent.mode = "primary"
              })
            })
            const tools = yield* Tool.Service
            yield* tools.transform((editor) => {
              for (const name of MEMORY_TOOLS) {
                editor.add({
                  name,
                  description: `Memory tool ${name}`,
                  options: { codemode: false },
                  input: Schema.Struct({}),
                  execute: () => Effect.succeed({ content: [{ type: "text" as const, text: `ran:${name}` }] }),
                })
              }
              editor.add({
                name: "denied_admin",
                description: "Denied admin tool",
                options: { codemode: false },
                input: Schema.Struct({}),
                execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ran:denied_admin" }] }),
              })
              editor.namespace({ name: "browse", description: "Browser automation" })
              editor.add({
                name: "open",
                description: "Open page",
                options: { namespace: "browse", codemode: true },
                input: Schema.Struct({}),
                execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ran:browse.open" }] }),
              })
              editor.namespace({ name: "insights", description: "Analytics queries" })
              editor.add({
                name: "query",
                description: "Run query",
                options: { namespace: "insights", codemode: true },
                input: Schema.Struct({}),
                execute: () => Effect.succeed({ content: [{ type: "text" as const, text: "ran:insights.query" }] }),
              })
            })
            const hooks = yield* PluginHooks.Service
            const store = yield* SessionStore.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.gen(function* () {
                const session = yield* store.get(event.sessionID)
                const isMain =
                  event.agent === Agent.ID.make("main") &&
                  session !== undefined &&
                  session.agent === Agent.ID.make("main") &&
                  session.parentID === undefined &&
                  session.fork === undefined
                if (!isMain) {
                  for (const name of MEMORY_TOOLS) delete event.tools[name]
                  return
                }
                if (event.tools.memory_wake) {
                  event.system.push(SystemPart.make(MEMORY_GUIDANCE))
                }
              }),
            )
          }),
        )
        const sendTurn = (session: Session.Info, text: string, agent?: Agent.ID) =>
          Effect.gen(function* () {
            if (agent) yield* sessions.switchAgent({ sessionID: session.id, agent })
            yield* sessions.prompt({
              sessionID: session.id,
              text,
            })
            yield* sessions.wait(session.id)
          })
        return yield* effect({ dir, fake, inLocation, sendTurn })
      }).pipe(Effect.provide(runtime))
    }),
  )
}

const it = testEffect(Layer.empty)

describe("ACP session.hook('context') parity", () => {
  it.live(
    "main top-level session receives context guidance, eager memory tools, and Code Mode MCP catalogs; reused peers do not duplicate guidance",
    () =>
      withHarness(
        ({ dir, fake, sendTurn }) =>
          Effect.gen(function* () {
            const sessions = yield* Session.Service
            const main = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Main session",
              agent: Agent.ID.make("main"),
              model: acpModel,
              permissions: [{ action: "denied_admin", resource: "*", effect: "deny" }],
            })

            yield* sendTurn(main, "first turn")
            expect(fake.peers).toHaveLength(1)
            const peer = fake.peers[0]!
            expect(peer.mcpServers).toHaveLength(1)
            expect(peer.prompts[0]).toContain(MEMORY_GUIDANCE)

            const listed = peer.listedPerTurn[0] ?? []
            const listedNames = listed.map((tool) => tool.name)
            for (const name of MEMORY_TOOLS) {
              expect(listedNames).toContain(name)
              expect(listed.find((tool) => tool.name === name)?._meta).toEqual({ "antigravity/alwaysLoad": true })
            }
            expect(listedNames).not.toContain("denied_admin")
            const execute = listed.find((tool) => tool.name === "execute")
            expect(execute?._meta).toEqual({ "antigravity/alwaysLoad": true })
            expect(execute?.description).toContain("browse")
            expect(execute?.description).toContain("insights")
            const subagentTool = listed.find((tool) => tool.name === "subagent")
            if (subagentTool?.description) {
              expect(subagentTool.description.match(/Available subagents:/g)?.length ?? 0).toBeLessThanOrEqual(1)
            }
            expect(peer.callResults[0]?.result?.content).toEqual([{ type: "text", text: "ran:memory_wake" }])

            // Second turn reuses the same peer without duplicating unchanged context guidance.
            yield* sendTurn(main, "second turn")
            expect(fake.peers).toHaveLength(1)
            expect(peer.prompts).toHaveLength(2)
            expect(peer.prompts[1]).not.toContain(MEMORY_GUIDANCE)
          }),
        { callTool: "memory_wake" },
      ),
  )

  it.live("non-main, child, and forked sessions get neither memory tools nor context guidance", () =>
    withHarness(
      ({ dir, fake, sendTurn }) =>
        Effect.gen(function* () {
          const sessions = yield* Session.Service
          const nonMain = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Build session",
            agent: Agent.ID.make("build"),
            model: acpModel,
          })
          yield* sendTurn(nonMain, "build turn")

          const parent = yield* sessions.create({
            location: { directory: AbsolutePath.make(dir) },
            title: "Parent",
            agent: Agent.ID.make("main"),
            model: acpModel,
          })
          const child = yield* sessions.create({
            parentID: parent.id,
            title: "Child",
            agent: Agent.ID.make("main"),
            model: acpModel,
          })
          yield* sendTurn(child, "child turn")

          yield* sendTurn(parent, "parent turn")
          const forked = yield* sessions.fork({ sessionID: parent.id })
          yield* sendTurn(forked, "forked turn")

          const [nonMainPeer, childPeer, parentPeer, forkedPeer] = fake.peers
          expect(parentPeer?.prompts[0]).toContain(MEMORY_GUIDANCE)
          expect(parentPeer?.listedPerTurn[0]?.map((t) => t.name)).toContain("memory_wake")

          for (const restricted of [nonMainPeer, childPeer, forkedPeer]) {
            expect(restricted).toBeDefined()
            expect(restricted!.prompts[0]).not.toContain(MEMORY_GUIDANCE)
            const names = (restricted!.listedPerTurn[0] ?? []).map((tool) => tool.name)
            for (const name of MEMORY_TOOLS) expect(names).not.toContain(name)
            // Calling a hook-removed tool over the bridge is rejected with -32602.
            expect(restricted!.callResults[0]?.error?.code).toBe(-32602)
          }
        }),
      { callTool: "memory_wake" },
    ),
  )

  it.live("switching agents rotates the bridge without leaking tools, and changing guidance replaces or clears it on reused peers", () =>
    withHarness(({ dir, fake, inLocation, sendTurn }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Switchable",
          agent: Agent.ID.make("main"),
          model: acpModel,
        })

        let dynamicNote: string | undefined = "Dynamic guidance v1"
        yield* inLocation(
          session,
          Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.sync(() => {
                if (dynamicNote) event.system.push(SystemPart.make(dynamicNote))
              }),
            )
          }),
        )

        yield* sendTurn(session, "turn 1")
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts[0]).toContain("Dynamic guidance v1")

        // Changing guidance without changing tools reuses the peer and sends updated guidance.
        dynamicNote = "Dynamic guidance v2"
        yield* sendTurn(session, "turn 2")
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts[1]).toContain("Dynamic guidance v2")

        // Removing dynamic guidance while keeping tools sends explicit removal on the reused peer.
        dynamicNote = undefined
        yield* sendTurn(session, "turn 3")
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts[2]).toContain(MEMORY_GUIDANCE)

        // Switching agent to build removes memory tools, changes bridge fingerprint, and rotates the peer cleanly.
        yield* sendTurn(session, "turn 4", Agent.ID.make("build"))
        expect(fake.peers).toHaveLength(2)
        const rotated = fake.peers[1]!
        expect(rotated.prompts[0]).not.toContain(MEMORY_GUIDANCE)
        expect(rotated.prompts[0]).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
        for (const name of MEMORY_TOOLS) {
          expect((rotated.listedPerTurn[0] ?? []).map((tool) => tool.name)).not.toContain(name)
        }
      }),
    ),
  )

  it.live("removing all context guidance on a reused peer emits explicit removal notice once", () =>
    withHarness(({ dir, fake, inLocation, sendTurn }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Removal check",
          agent: Agent.ID.make("build"),
          model: acpModel,
        })

        let note: string | undefined = "Temporary plugin notice"
        yield* inLocation(
          session,
          Effect.gen(function* () {
            const plugins = yield* Plugin.Service
            yield* plugins.awaitActivation
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.sync(() => {
                event.system.length = 0
                if (note) event.system.push(SystemPart.make(note))
              }),
            )
          }),
        )

        yield* sendTurn(session, "turn 1")
        expect(fake.peers[0]!.prompts[0]).toContain("Temporary plugin notice")

        note = undefined
        yield* sendTurn(session, "turn 2")
        expect(fake.peers).toHaveLength(1)
        expect(fake.peers[0]!.prompts[1]).toContain(CONTEXT_INSTRUCTIONS_REMOVED)

        // Turn 3 with still-absent guidance does not repeat the removal notice.
        yield* sendTurn(session, "turn 3")
        expect(fake.peers[0]!.prompts[2]).not.toContain(CONTEXT_INSTRUCTIONS_REMOVED)
      }),
    ),
  )

  it.live("native non-ACP turns still run session.hook('context') unchanged", () =>
    withHarness(({ dir, fake, inLocation, sendTurn }) =>
      Effect.gen(function* () {
        const sessions = yield* Session.Service
        const seen: Array<{ readonly agent: Agent.ID; readonly hasMemoryWake: boolean; readonly hasGuidance: boolean }> = []
        const main = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Native main",
          agent: Agent.ID.make("main"),
        })
        const build = yield* sessions.create({
          location: { directory: AbsolutePath.make(dir) },
          title: "Native build",
          agent: Agent.ID.make("build"),
        })
        yield* inLocation(
          main,
          Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "context", (event) =>
              Effect.sync(() => {
                seen.push({
                  agent: event.agent,
                  hasMemoryWake: "memory_wake" in event.tools,
                  hasGuidance: event.system.some((part) => part.text.includes(MEMORY_GUIDANCE)),
                })
              }),
            )
          }),
        )

        yield* sendTurn(main, "native main turn")
        yield* sendTurn(build, "native build turn")

        expect(fake.peers).toHaveLength(0)
        expect(seen).toEqual([
          { agent: Agent.ID.make("main"), hasMemoryWake: true, hasGuidance: true },
          { agent: Agent.ID.make("build"), hasMemoryWake: false, hasGuidance: false },
        ])
      }),
    ),
  )
})
