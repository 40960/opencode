import { describe, expect, test } from "bun:test"
import fs from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { Context, Effect, Exit, Layer, Scope } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "../../ai/test/lib/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Credential } from "@opencode/core/credential"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { KV } from "@opencode/core/kv"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend, type Descriptor, type Peer } from "@opencode/core/session/acp/backend"
import { mappingKey } from "@opencode/core/session/acp/mapping"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { connect } from "@opencode/core/session/acp/connection"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { Shell } from "@opencode/core/shell"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { recordingEnvironmentLayer } from "./fixture/environment"
import { tempGlobalLayer } from "./fixture/global"
import { offlineModels } from "./fixture/models"
import { fakeDaemon } from "./fixture/persistent-pty-daemon"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"

const it = testEffect(tempGlobalLayer)

const PROVIDER_ID = Provider.ID.make("test-acp")
const MODEL_ID = Model.ID.make("fake-acp-model")

const registerAcpModel = (
  services: ReturnType<LocationServiceMap.Interface["get"]>,
  scope: Scope.Scope,
  limit?: number,
) =>
  Provider.Service.use((providers) =>
    providers.transform((editor) =>
      editor.add({
        info: { id: PROVIDER_ID, name: "Test ACP", activation: "enabled", package: "" },
        models: [
          {
            ...Model.Info.default(PROVIDER_ID, MODEL_ID),
            limit: { context: limit ?? 200_000, output: 32_000 },
          },
        ],
      }),
    ),
  ).pipe(Effect.provide(services), Scope.provide(scope))

const makeWorld = Effect.gen(function* () {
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
  const server = (scope: Scope.Scope, backend: Descriptor | Descriptor[]) =>
    Layer.buildWithScope(
      AppNodeBuilder.build(
        LayerNode.group([
          Bus.node,
          Credential.node,
          KV.node,
          PersistentPty.node,
          Shell.daemonNode,
          Session.node,
          SessionExecution.node,
          SessionInbox.node,
          LocationServiceMap.node,
          PluginHooks.node,
          SessionRestart.node,
        ]),
        [
          Global.node.replace(global),
          Database.node.replace(Layer.succeedContext(database)),
          LayerNodePlatform.aiClient.replace(Layer.succeedContext(Context.pick(AI.Service)(llm))),
          PersistentPty.node.replace(PersistentPty.configured(daemon.options)),
          Environment.node.replace(recordingEnvironmentLayer(spawns)),
          Permission.node.replace(permissionLayer()),
          Watcher.node.replace(Watcher.configured({ enabled: false })),
          AcpBackend.node.replace(AcpBackend.layer(Array.isArray(backend) ? backend : [backend])),
          offlineModels,
        ],
      ),
      scope,
    )
  return { project, server }
})

type PromptCall = {
  readonly sessionId: string
  readonly text: string
  readonly written: () => void
}

type FakeAcp = {
  backend: Descriptor
  readonly prompts: PromptCall[]
  readonly forks: Array<{ readonly sessionId: string; readonly messageId?: string }>
  readonly connects: Array<{ readonly resumeSessionId?: string; readonly fork?: boolean }>
  readonly sessions: Map<string, string[]>
  readonly cancelled: string[]
  nextSession: number
  nextFork: number
  nextMessage: number
  rejectFork: boolean
  onPrompt?: (input: {
    readonly sessionId: string
    readonly text: string
    readonly written?: () => void
    readonly client: { sessionUpdate: (event: unknown) => Promise<void> | void }
  }) => Promise<{ stopReason: "end_turn" | "cancelled" | "refusal" }>
  onCancel?: (sessionId: string) => void
}

const makeFakeAcp = (options?: {
  readonly rejectFork?: boolean
  readonly perTurnFork?: boolean
  readonly onPrompt?: FakeAcp["onPrompt"]
  readonly onCancel?: FakeAcp["onCancel"]
  readonly onFork?: () => Promise<void>
  readonly detectQuotaBanner?: Descriptor["detectQuotaBanner"]
}): FakeAcp => {
  const fake: FakeAcp = {
    prompts: [],
    forks: [],
    connects: [],
    sessions: new Map(),
    cancelled: [],
    nextSession: 0,
    nextFork: 0,
    nextMessage: 0,
    rejectFork: options?.rejectFork ?? false,
    onPrompt: options?.onPrompt,
    onCancel: options?.onCancel,
    backend: undefined as unknown as Descriptor,
  }
  const makePeer = (
    sessionId: string,
    client: {
      requestPermission: (request: unknown) => Promise<unknown>
      sessionUpdate: (event: unknown) => void
    },
  ): Peer => ({
    sessionId,
    image: false,
    mcpServers: [],
    closed: new Promise<void>(() => {}),
    prompt: async (blocks, written) => {
      const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
      const call: PromptCall = { sessionId, text, written: () => written?.() }
      fake.prompts.push(call)
      if (fake.onPrompt) return fake.onPrompt({ sessionId, text, written, client: client as never })
      written?.()
      const messageId = `step-${++fake.nextMessage}`
      fake.sessions.set(sessionId, [...(fake.sessions.get(sessionId) ?? []), text])
      await client.sessionUpdate({
        sessionId,
        update: {
          sessionUpdate: "agent_message_chunk",
          messageId,
          content: { type: "text", text: `reply:${text}` },
        },
      } as never)
      return { stopReason: "end_turn" as const }
    },
    cancel: async () => {
      fake.cancelled.push(sessionId)
      fake.onCancel?.(sessionId)
    },
    close: async () => {},
  })
  fake.backend = {
    id: PROVIDER_ID,
    name: "Test ACP",
    providerID: PROVIDER_ID,
    command: ["test-acp"],
    perTurnFork: options?.perTurnFork === true,
    loadTools: async () => unmappedTools,
    resolve: () => ({}),
    resolveAccount: () => ({ key: "account-a", env: {} }),
    noticePrefix: "⚠",
    detectQuotaBanner: options?.detectQuotaBanner ?? ((text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined)),
    connect: async (_command, _cwd, client, _signal, resume) => {
      if (resume?.fork) {
        fake.forks.push({ sessionId: resume.sessionId, messageId: resume.fork.messageId })
        if (fake.rejectFork) throw new Error("ACP agent does not support session/fork")
        fake.connects.push({ resumeSessionId: resume.sessionId, fork: true })
        const id = `fork-${++fake.nextFork}`
        if (options?.onFork) await options.onFork()
        return makePeer(id, client as never)
      }
      if (resume?.sessionId) {
        fake.connects.push({ resumeSessionId: resume.sessionId })
        return makePeer(resume.sessionId, client as never)
      }
      const id = `peer-${++fake.nextSession}`
      fake.connects.push({})
      return makePeer(id, client as never)
    },
  }
  return fake
}

const createSession = (sessions: Session.Interface, project: string) =>
  sessions.create({
    location: { directory: AbsolutePath.make(project) },
    title: "ACP preservation",
    agent: Agent.ID.make("build"),
    model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
  })

const setup = Effect.fn("setup")(function* (fake: FakeAcp, limit?: number) {
  const { project, server } = yield* makeWorld
  const scope = yield* Scope.make()
  yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
  const one = yield* server(scope, fake.backend)
  const sessions = Context.get(one, Session.Service)
  const session = yield* createSession(sessions, project)
  const services = Context.get(one, LocationServiceMap.Service).get(session.location)
  yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
  yield* registerAcpModel(services, scope, limit)
  return { project, one, sessions, session, scope }
})

const userMessages = (
  sessions: Session.Interface,
  sessionID: Parameters<Session.Interface["context"]>[0],
) =>
  sessions.context(sessionID).pipe(Effect.map((messages) => messages.filter((message) => message.type === "user")))

describe("ACP context preservation, native fork, and revert", () => {
  it.live("retains the ACP session across a failed first turn and resumes it without truncated history", () =>
    Effect.gen(function* () {
      let failed = false
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          if (!failed) {
            failed = true
            await client.sessionUpdate({
              sessionId,
              update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "⚠ quota reached" } },
            } as never)
            return { stopReason: "end_turn" as const }
          }
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: "step-2",
              content: { type: "text", text: "second answer" },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "first question fails" })
      yield* sessions.wait(session.id)
      const failedAssistant = (yield* sessions.context(session.id)).findLast((m) => m.type === "assistant")
      expect(failedAssistant?.type === "assistant" ? failedAssistant.error : undefined).toMatchObject({
        type: "provider.quota",
      })

      yield* sessions.prompt({ sessionID: session.id, text: "second question succeeds" })
      yield* sessions.wait(session.id)
      expect(fake.connects).toEqual([{}, { resumeSessionId: "peer-1" }])
      const second = fake.prompts.at(-1)!
      expect(second.sessionId).toBe("peer-1")
      expect(second.text).toContain("second question succeeds")
      expect(second.text).not.toContain("first question fails")
      expect(second.text).not.toContain("This JSON is prior OpenCode conversation")
    }),
  )

  it.live("keeps and resumes the same ACP session after user Stop cancels a dispatched turn", () =>
    Effect.gen(function* () {
      let block:
        | {
            readonly sessionId: string
            readonly resolve: (value: { stopReason: "cancelled" }) => void
          }
        | undefined
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, written, client }) => {
          if (fake.prompts.length === 1) {
            written?.()
            await client.sessionUpdate({
              sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: "step-1",
                content: { type: "text", text: "first answer" },
              },
            } as never)
            return { stopReason: "end_turn" as const }
          }
          if (fake.prompts.length === 2) {
            written?.()
            return await new Promise((resolve) => {
              block = { sessionId, resolve }
            })
          }
          written?.()
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: "step-3",
              content: { type: "text", text: "third answer" },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
        onCancel: (sessionId) => {
          if (block?.sessionId === sessionId) block.resolve({ stopReason: "cancelled" })
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "turn one" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "turn two stopped" })
      for (let index = 0; index < 100 && !block; index++) yield* Effect.sleep("5 millis")
      expect(block?.sessionId).toBe("peer-1")
      yield* sessions.interrupt(session.id)
      yield* sessions.wait(session.id)
      expect(fake.cancelled).toContain("peer-1")

      yield* sessions.prompt({ sessionID: session.id, text: "turn three after stop" })
      yield* sessions.wait(session.id)
      const last = fake.prompts.at(-1)!
      expect(last.sessionId).toBe("peer-1")
      expect(last.text).toContain("turn three after stop")
      expect(last.text).not.toContain("This JSON is prior OpenCode conversation")
      const assistant = (yield* sessions.context(session.id)).findLast((m) => m.type === "assistant")
      expect(assistant?.type === "assistant" ? assistant.error : undefined).toBeUndefined()
    }),
  )

  it.live("still resumes the same ACP session when cancellation does not confirm before the timeout", () =>
    Effect.gen(function* () {
      let block: (() => void) | undefined
      let requests = 0
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, written }) => {
          requests += 1
          written?.()
          if (requests === 1) {
            return { stopReason: "end_turn" as const }
          }
          if (requests === 2) return await new Promise(() => {})
          return { stopReason: "end_turn" as const }
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "turn one" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "turn two hangs" })
      for (let index = 0; index < 100 && fake.prompts.length < 2; index++) yield* Effect.sleep("5 millis")
      const started = yield* Effect.promise(() => Promise.resolve(Date.now()))
      yield* sessions.interrupt(session.id)
      yield* sessions.wait(session.id)
      expect(yield* Effect.promise(() => Promise.resolve(Date.now() - started))).toBeLessThan(5_000)
      yield* sessions.prompt({ sessionID: session.id, text: "turn three after timeout" })
      yield* sessions.wait(session.id)
      expect(fake.prompts.at(-1)!.sessionId).toBe("peer-1")
      expect(fake.connects.at(-1)?.resumeSessionId).toBe("peer-1")
      block = undefined
      void block
    }),
  )

  it.live("preserves the ACP mapping and live session when compaction fails", () =>
    Effect.gen(function* () {
      let compactAttempt = 0
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          if (text.includes("Output only the summary.")) {
            compactAttempt += 1
            await client.sessionUpdate({
              sessionId,
              update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "⚠ quota reached" } },
            } as never)
            return { stopReason: "end_turn" as const }
          }
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: `step-${++fake.nextMessage}`,
              content: { type: "text", text: "answer" },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const { one, sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "seed conversation" })
      yield* sessions.wait(session.id)
      const kv = Context.get(one, KV.Service)
      const before = yield* kv.get(mappingKey(session.id, PROVIDER_ID))
      expect(before).toMatchObject({ sessionId: "peer-1" })

      yield* sessions.compact({ sessionID: session.id })
      yield* sessions.wait(session.id)
      expect(compactAttempt).toBe(1)
      const compaction = (yield* sessions.context(session.id)).findLast((m) => m.type === "compaction")
      expect(compaction).toMatchObject({
        type: "compaction",
        error: { type: "provider.quota", message: "⚠ quota reached" },
      })
      expect(yield* kv.get(mappingKey(session.id, PROVIDER_ID))).toEqual(before)

      const connectsBefore = fake.connects.length
      yield* sessions.prompt({ sessionID: session.id, text: "continue after failed compaction" })
      yield* sessions.wait(session.id)
      const last = fake.prompts.at(-1)!
      expect(last.sessionId).toBe("peer-1")
      expect(last.text).toContain("continue after failed compaction")
      expect(last.text).not.toContain("⚠ quota reached")
      expect(fake.connects.length).toBe(connectsBefore)
    }),
  )

  it.live("rebuilds a mid-history fork from retained history without an unverified per-turn native fork", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp()
      const { one, sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn one" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn two" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!

      const child = yield* sessions.fork({ sessionID: session.id, before: secondUser.id })
      yield* sessions.prompt({ sessionID: child.id, text: "child question" })
      yield* sessions.wait(child.id)
      expect(fake.forks).toEqual([])
      expect(fake.connects.some((entry) => entry.fork)).toBe(false)
      const childPrompt = fake.prompts.find((prompt) => prompt.text.includes("child question"))
      expect(childPrompt?.sessionId).not.toBe("fork-1")
      expect(childPrompt?.text).toContain("child question")
      expect(childPrompt?.text).toContain("parent turn one")
      expect(childPrompt?.text).not.toContain("parent turn two")
      const kv = Context.get(one, KV.Service)
      expect(yield* kv.get(mappingKey(child.id, PROVIDER_ID))).toMatchObject({ sessionId: childPrompt!.sessionId })
      expect(yield* kv.get(mappingKey(session.id, PROVIDER_ID))).toMatchObject({ sessionId: "peer-1" })
    }),
  )

  it.live("uses native per-turn fork only when the backend declares verified support", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({ perTurnFork: true })
      const { one, sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn one" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn two" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!

      const child = yield* sessions.fork({ sessionID: session.id, before: secondUser.id })
      yield* sessions.prompt({ sessionID: child.id, text: "child question" })
      yield* sessions.wait(child.id)
      expect(fake.forks).toEqual([{ sessionId: "peer-1", messageId: "step-1" }])
      const childPrompt = fake.prompts.find((prompt) => prompt.sessionId === "fork-1")
      expect(childPrompt?.text).toContain("child question")
      expect(childPrompt?.text).not.toContain("parent turn one")
      const kv = Context.get(one, KV.Service)
      expect(yield* kv.get(mappingKey(child.id, PROVIDER_ID))).toMatchObject({ sessionId: "fork-1" })
    }),
  )

  it.live("discards a native full fork when the parent advances a turn while the fork RPC is running", () =>
    Effect.gen(function* () {
      const forkStarted = Promise.withResolvers<void>()
      const releaseFork = Promise.withResolvers<void>()
      const fake = makeFakeAcp({
        onFork: async () => {
          forkStarted.resolve()
          await releaseFork.promise
        },
      })
      const { one, sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn one" })
      yield* sessions.wait(session.id)
      const child = yield* sessions.fork({ sessionID: session.id })

      yield* sessions.prompt({ sessionID: child.id, text: "child question" })
      yield* Effect.promise(() => forkStarted.promise)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn two" })
      yield* sessions.wait(session.id)
      releaseFork.resolve()
      yield* sessions.wait(child.id)

      expect(fake.forks).toEqual([{ sessionId: "peer-1", messageId: undefined }])
      expect(fake.prompts.some((prompt) => prompt.sessionId === "fork-1")).toBe(false)
      const childPrompt = fake.prompts.findLast((prompt) => prompt.text.includes("child question"))!
      expect(childPrompt.sessionId).not.toBe("fork-1")
      expect(childPrompt.text).toContain("parent turn one")
      expect(childPrompt.text).not.toContain("parent turn two")
      const kv = Context.get(one, KV.Service)
      expect(yield* kv.get(mappingKey(child.id, PROVIDER_ID))).toMatchObject({ sessionId: childPrompt.sessionId })
      expect(yield* kv.get(mappingKey(session.id, PROVIDER_ID))).toMatchObject({ sessionId: "peer-1" })
    }),
  )

  it.live("discards a native full fork when the parent commits a revert while the fork RPC is running", () =>
    Effect.gen(function* () {
      const forkStarted = Promise.withResolvers<void>()
      const releaseFork = Promise.withResolvers<void>()
      const fake = makeFakeAcp({
        onFork: async () => {
          forkStarted.resolve()
          await releaseFork.promise
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn one" })
      yield* sessions.wait(session.id)
      const child = yield* sessions.fork({ sessionID: session.id })

      yield* sessions.prompt({ sessionID: child.id, text: "child question" })
      yield* Effect.promise(() => forkStarted.promise)
      yield* sessions.prompt({ sessionID: session.id, text: "parent turn two" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })
      yield* sessions.revert.commit(session.id)
      releaseFork.resolve()
      yield* sessions.wait(child.id)

      expect(fake.forks).toEqual([{ sessionId: "peer-1", messageId: undefined }])
      expect(fake.prompts.some((prompt) => prompt.sessionId === "fork-1")).toBe(false)
      const childPrompt = fake.prompts.findLast((prompt) => prompt.text.includes("child question"))!
      expect(childPrompt.sessionId).not.toBe("fork-1")
      expect(childPrompt.text).toContain("parent turn one")
      expect(childPrompt.text).not.toContain("parent turn two")
    }),
  )

  it.live("falls back to bounded-history rebuild when native fork is rejected and does not retry fork on later turns", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({ rejectFork: true })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "parent context" })
      yield* sessions.wait(session.id)
      const child = yield* sessions.fork({ sessionID: session.id })
      yield* sessions.prompt({ sessionID: child.id, text: "child after fallback" })
      yield* sessions.wait(child.id)
      expect(fake.forks).toHaveLength(1)
      const childPrompt = fake.prompts.find((prompt) => prompt.sessionId === "peer-2")
      expect(childPrompt?.text).toContain("parent context")
      expect(childPrompt?.text).toContain("child after fallback")

      yield* sessions.prompt({ sessionID: child.id, text: "child second turn" })
      yield* sessions.wait(child.id)
      expect(fake.forks).toHaveLength(1)
      expect(fake.prompts.at(-1)!.sessionId).toBe("peer-2")
    }),
  )

  it.live("resets copied ACP context occupancy so a forked child does not auto-compact immediately", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: `step-${++fake.nextMessage}`,
              content: { type: "text", text: "parent answer" },
            },
          } as never)
          await Effect.runPromise(Effect.sleep("5 millis"))
          await client.sessionUpdate({
            sessionId,
            update: { sessionUpdate: "usage_update", used: 900, size: 1000 },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const { sessions, session } = yield* setup(fake, 1000)
      yield* sessions.prompt({ sessionID: session.id, text: "parent high usage" })
      yield* sessions.wait(session.id)
      const parentAssistant = (yield* sessions.context(session.id)).findLast((m) => m.type === "assistant")
      expect(parentAssistant?.type === "assistant" ? parentAssistant.native?.acp : undefined).toMatchObject({
        contextUsed: 900,
        contextSize: 1000,
      })

      const child = yield* sessions.fork({ sessionID: session.id })
      const copied = (yield* sessions.context(child.id)).find((m) => m.type === "assistant")
      expect(copied?.type === "assistant" ? copied.native?.acp : undefined).not.toHaveProperty("contextUsed")
      expect(copied?.type === "assistant" ? copied.native?.acp : undefined).not.toHaveProperty("contextSize")
      expect(copied?.type === "assistant" ? copied.native?.usageReported : undefined).toBeUndefined()

      yield* sessions.prompt({ sessionID: child.id, text: "child small prompt" })
      yield* sessions.wait(child.id)
      expect(fake.prompts.some((prompt) => prompt.text.includes("Output only the summary."))).toBe(false)
      expect((yield* sessions.context(child.id)).some((m) => m.type === "compaction")).toBe(false)
      expect(fake.prompts.at(-1)!.text).toContain("child small prompt")
    }),
  )

  it.live("revert rebuilds from retained history instead of trusting an unverified per-turn messageId fork", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp()
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "keep this turn" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "revert this turn" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })

      yield* sessions.prompt({ sessionID: session.id, text: "after revert" })
      yield* sessions.wait(session.id)
      expect(fake.forks).toEqual([])
      const last = fake.prompts.at(-1)!
      expect(last.sessionId).toBe("peer-2")
      expect(last.text).toContain("after revert")
      expect(last.text).toContain("keep this turn")
      expect(last.text).not.toContain("revert this turn")
      const assistant = (yield* sessions.context(session.id)).findLast((m) => m.type === "assistant")
      expect(assistant?.type === "assistant" ? assistant.error : undefined).toBeUndefined()
    }),
  )

  it.live("forking a parent immediately after a committed revert rebuilds without the reverted native turn", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          if (text.includes("reverted secret")) throw new Error("provider failed after dispatch")
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: `step-${++fake.nextMessage}`,
              content: { type: "text", text: `reply:${text}` },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "keep this turn" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "reverted secret" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })
      yield* sessions.revert.commit(session.id)

      const child = yield* sessions.fork({ sessionID: session.id })
      yield* sessions.prompt({ sessionID: child.id, text: "child question" })
      yield* sessions.wait(child.id)
      expect(fake.forks).toEqual([])
      const childPrompt = fake.prompts.findLast((prompt) => prompt.text.includes("child question"))!
      expect(childPrompt.sessionId).toBe("peer-2")
      expect(childPrompt.text).toContain("keep this turn")
      expect(childPrompt.text).not.toContain("reverted secret")
    }),
  )

  it.live("revert on a generic fork-capable backend without per-turn fork safely rebuilds from history", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({ perTurnFork: false })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "keep this turn" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "revert this turn" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })

      yield* sessions.prompt({ sessionID: session.id, text: "after revert" })
      yield* sessions.wait(session.id)
      expect(fake.forks).toEqual([])
      expect(fake.connects.some((entry) => entry.fork)).toBe(false)
      const last = fake.prompts.at(-1)!
      expect(last.sessionId).toBe("peer-2")
      expect(last.text).toContain("after revert")
      expect(last.text).toContain("keep this turn")
      expect(last.text).not.toContain("revert this turn")
    }),
  )

  it.live("revert without a saved messageId safely rebuilds without carrying reverted turns", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              content: { type: "text", text: `reply:${text}` },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "keep this turn" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "revert this turn" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })

      yield* sessions.prompt({ sessionID: session.id, text: "after revert" })
      yield* sessions.wait(session.id)
      expect(fake.forks).toEqual([])
      const last = fake.prompts.at(-1)!
      expect(last.sessionId).toBe("peer-2")
      expect(last.text).toContain("after revert")
      expect(last.text).toContain("keep this turn")
      expect(last.text).not.toContain("revert this turn")
    }),
  )

  it.live("compaction after reverting a sent-then-failed turn rebuilds without reusing the reverted native history", () =>
    Effect.gen(function* () {
      const fake = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          if (text.includes("Output only the summary.")) {
            const summary =
              text.includes("remember A") && !text.includes("secret B")
                ? "## Objective\n- summary only A"
                : "## Objective\n- summary leaked secret B"
            await client.sessionUpdate({
              sessionId,
              update: {
                sessionUpdate: "agent_message_chunk",
                messageId: `summary-${++fake.nextMessage}`,
                content: { type: "text", text: summary },
              },
            } as never)
            return { stopReason: "end_turn" as const }
          }
          if (text.includes("secret B")) {
            throw new Error("provider failed after dispatch")
          }
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: `step-${++fake.nextMessage}`,
              content: { type: "text", text: `reply:${text}` },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const { sessions, session } = yield* setup(fake)
      yield* sessions.prompt({ sessionID: session.id, text: "remember A" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "secret B" })
      yield* sessions.wait(session.id)
      const failedAssistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
      expect(failedAssistant?.type === "assistant" ? failedAssistant.error : undefined).toBeDefined()
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })
      yield* sessions.compact({ sessionID: session.id })
      yield* sessions.wait(session.id)

      const compactionPrompt = fake.prompts.findLast((prompt) => prompt.text.includes("Output only the summary."))
      expect(compactionPrompt?.text).toContain("remember A")
      expect(compactionPrompt?.text).not.toContain("secret B")
      const messages = yield* sessions.context(session.id)
      const compaction = messages.findLast((message) => message.type === "compaction")
      expect(compaction).toMatchObject({
        type: "compaction",
        status: "completed",
        summary: "## Objective\n- summary only A",
      })
    }),
  )

  it.live("a revert stays invalid across every ACP backend until each backend resets its native session", () =>
    Effect.gen(function* () {
      const providerB = Provider.ID.make("test-acp-b")
      const modelB = Model.ID.make("fake-acp-b")
      const history = new Map<string, string[]>()
      const promptsA: Array<{ sessionId: string; text: string }> = []
      let step = 0
      const fakeA = makeFakeAcp({
        onPrompt: async ({ sessionId, text, written, client }) => {
          written?.()
          promptsA.push({ sessionId, text })
          const next = [...(history.get(sessionId) ?? []), text]
          history.set(sessionId, next)
          if (text.includes("revert me on A")) throw new Error("A failed after dispatch")
          await client.sessionUpdate({
            sessionId,
            update: {
              sessionUpdate: "agent_message_chunk",
              messageId: `a-step-${++step}`,
              content: { type: "text", text: `A history: ${next.join(" | ")}` },
            },
          } as never)
          return { stopReason: "end_turn" as const }
        },
      })
      const promptsB: string[] = []
      const backendB: Descriptor = {
        id: providerB,
        name: "Test ACP B",
        providerID: providerB,
        command: ["test-acp-b"],
        perTurnFork: true,
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        resolveAccount: () => ({ key: "account-b", env: {} }),
        noticePrefix: "⚠",
        detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
        connect: async (_command, _cwd, _client, _signal, resume) => {
          const sessionId = resume?.sessionId ?? `b-peer-${promptsB.length + 1}`
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              promptsB.push(blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n"))
              throw new Error("B failed after dispatch")
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const { project, server } = yield* makeWorld
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const one = yield* server(scope, [fakeA.backend, backendB])
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Cross-backend revert",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) => {
          editor.add({
            info: { id: PROVIDER_ID, name: "Test ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          })
          editor.add({
            info: { id: providerB, name: "Test ACP B", activation: "enabled", package: "" },
            models: [Model.Info.default(providerB, modelB)],
          })
        }),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "keep this turn" })
      yield* sessions.wait(session.id)
      yield* sessions.prompt({ sessionID: session.id, text: "revert me on A" })
      yield* sessions.wait(session.id)
      const secondUser = (yield* userMessages(sessions, session.id))[1]!
      yield* sessions.revert.stage({ sessionID: session.id, messageID: secondUser.id, files: false })
      yield* sessions
        .switchModel({
          sessionID: session.id,
          model: Model.Ref.make({ providerID: providerB, id: modelB }),
        })
        .pipe(Effect.orDie)
      yield* sessions.prompt({ sessionID: session.id, text: "run on B after revert" })
      yield* sessions.wait(session.id)
      expect(promptsB).toHaveLength(1)
      yield* sessions
        .switchModel({
          sessionID: session.id,
          model: Model.Ref.make({ providerID: PROVIDER_ID, id: MODEL_ID }),
        })
        .pipe(Effect.orDie)
      yield* sessions.prompt({ sessionID: session.id, text: "after revert back on A" })
      yield* sessions.wait(session.id)

      const lastA = promptsA.at(-1)!
      expect(lastA.text).toContain("after revert back on A")
      expect(lastA.text).not.toContain("revert me on A")
      expect(lastA.sessionId).not.toBe(promptsA[0]!.sessionId)
      expect((history.get(promptsA[0]!.sessionId) ?? []).join(" ")).not.toContain("after revert back on A")
      const assistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
      const text =
        assistant?.type === "assistant"
          ? assistant.content
              .filter((part) => part.type === "text")
              .map((part) => part.text)
              .join("")
          : ""
      expect(text).toContain("after revert back on A")
      expect(text).not.toContain("revert me on A")
    }),
  )
})

describe("ACP connection session/fork capability", () => {
  const runConnection = async (supported: boolean, recordPath: string) => {
    const script = `
const fs = require("node:fs");
const readline = require("node:readline");
const supported = process.env.FAKE_FORK_SUPPORTED === "1";
const record = process.env.FAKE_FORK_RECORD;
const send = (message) => console.log(JSON.stringify({ jsonrpc: "2.0", ...message }));
readline.createInterface({ input: process.stdin }).on("line", (line) => {
  const request = JSON.parse(line);
  if (request.method === "initialize") {
    send({ id: request.id, result: { protocolVersion: 1, agentCapabilities: { sessionCapabilities: supported ? { fork: {} } : {} } } });
  } else if (request.method === "session/fork") {
    fs.writeFileSync(record, JSON.stringify(request.params));
    send({ id: request.id, result: { sessionId: "forked-session" } });
  } else if (request.id !== undefined) {
    send({ id: request.id, error: { code: -32601, message: "unsupported" } });
  }
});
`
    const client = {
      requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
      sessionUpdate: async () => {},
    }
    return connect(
      [process.execPath, "-e", script],
      process.cwd(),
      client,
      AbortSignal.timeout(10_000),
      { sessionId: "source-session", fork: { messageId: "step-7", perTurn: true } },
      [],
      { ...process.env, FAKE_FORK_SUPPORTED: supported ? "1" : "0", FAKE_FORK_RECORD: recordPath },
    )
  }

  test("advertised fork capability calls session/fork with per-turn messageId", async () => {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), "acp-fork-"))
    try {
      const record = path.join(dir, "fork.json")
      const peer = await runConnection(true, record)
      try {
        expect(peer.sessionId).toBe("forked-session")
        expect(JSON.parse(await fs.readFile(record, "utf8"))).toMatchObject({
          sessionId: "source-session",
          _meta: { "jetbrains.air.fork": { messageId: "step-7" } },
        })
      } finally {
        await peer.close()
      }
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })

  test("per-turn messageId without an explicit per-turn capability rejects before session/fork", async () => {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), "acp-fork-"))
    try {
      const record = path.join(dir, "fork.json")
      const client = {
        requestPermission: async () => ({ outcome: { outcome: "cancelled" as const } }),
        sessionUpdate: async () => {},
      }
      await expect(
        connect(
          [process.execPath, "-e", `
const fs = require("node:fs");
const readline = require("node:readline");
const send = (message) => console.log(JSON.stringify({ jsonrpc: "2.0", ...message }));
readline.createInterface({ input: process.stdin }).on("line", (line) => {
  const request = JSON.parse(line);
  if (request.method === "initialize") {
    send({ id: request.id, result: { protocolVersion: 1, agentCapabilities: { sessionCapabilities: { fork: {} } } } });
  } else if (request.method === "session/fork") {
    fs.writeFileSync(process.env.FAKE_FORK_RECORD, JSON.stringify(request.params));
    send({ id: request.id, result: { sessionId: "forked-session" } });
  } else if (request.id !== undefined) {
    send({ id: request.id, error: { code: -32601, message: "unsupported" } });
  }
});
`],
          process.cwd(),
          client,
          AbortSignal.timeout(10_000),
          { sessionId: "source-session", fork: { messageId: "step-7" } },
          [],
          { ...process.env, FAKE_FORK_RECORD: record },
        ),
      ).rejects.toThrow(/per-turn/)
      await expect(fs.readFile(record, "utf8")).rejects.toMatchObject({ code: "ENOENT" })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })

  test("missing fork capability rejects before creating a session", async () => {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), "acp-fork-"))
    try {
      await expect(runConnection(false, path.join(dir, "fork.json"))).rejects.toThrow(/session\/fork/)
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })
})
