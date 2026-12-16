import { describe, expect, spyOn } from "bun:test"
import { eq } from "drizzle-orm"
import path from "path"
import { Context, Effect, Exit, Fiber, Layer, Schedule, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { KVTable } from "@opencode/core/kv/sql"
import { Bus } from "@opencode/core/bus"
import { SessionEvent } from "@opencode/core/session/event"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionAcpExternal } from "@opencode/core/session/acp/external"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { canonicalPath, shutdownProcess } from "../src/session/acp/connection"
import {
  externalBindingKey,
  externalTargetKey,
  mappingKey,
  pendingKey,
  unsentSteerKey,
} from "@opencode/core/session/acp/mapping"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { SessionProjector } from "@opencode/core/session/projector"
import { claimKey, SessionStore } from "@opencode/core/session/store"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { SessionInboxTable, SessionTable } from "@opencode/core/session/sql"
import { Shell } from "@opencode/core/shell"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { makeGlobalNode } from "@opencode/util/effect/app-node"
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

const registerAcpModel = (services: ReturnType<LocationServiceMap.Interface["get"]>, scope: Scope.Scope) =>
  Provider.Service.use((providers) =>
    providers.transform((editor) =>
      editor.add({
        info: {
          id: PROVIDER_ID,
          name: "Test ACP",
          activation: "enabled",
          package: "",
        },
        models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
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
  const llm = yield* Layer.build(TestLLM.testLayer({ fallback: TestLLM.text("Done", "done") }))
  const project = (yield* tmpdirScoped()).path
  const spawns: ChildProcess.Command[] = []
  const server = (
    scope: Scope.Scope,
    backend: AcpBackend.Descriptor,
    extraOverrides: LayerNode.Replacements = [],
  ) =>
    Layer.buildWithScope(
      AppNodeBuilder.build(
        LayerNode.group([
          Bus.node,
          Job.node,
          KV.node,
          PersistentPty.node,
          Shell.daemonNode,
          Session.node,
          SessionStore.node,
          SessionExecution.node,
          SessionInbox.node,
          LocationServiceMap.node,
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
          AcpBackend.node.replace(AcpBackend.layer([backend])),
          offlineModels,
          ...extraOverrides,
        ],
      ),
      scope,
    )
  return { database: Context.get(database, Database.Service), project, server }
})

const promptText = (blocks: ReadonlyArray<{ readonly type: string; readonly text?: string }>) =>
  blocks
    .filter((block): block is { type: "text"; text: string } => block.type === "text" && typeof block.text === "string")
    .map((block) => block.text)
    .join("\n")

describe("ACP shutdown and restart recovery", () => {
  const contentionFixture = Effect.gen(function* () {
    const { project, server, database } = yield* makeWorld
    const scope = yield* Scope.make()
    yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
    const prompts: string[] = []
    const attempts: Array<string | undefined> = []
    const reader = `
      import fs from "node:fs"
      import readline from "node:readline"
      const write = (id, result) => console.log(JSON.stringify({jsonrpc: "2.0", id, result}))
      readline.createInterface({input: process.stdin}).on("line", line => {
        const { id, method } = JSON.parse(line)
        if (method === "initialize") return write(id, {protocolVersion: 1, _meta: {sessionRead: {supported: true}}})
        if (method !== "_session/read") throw Error(method)
        fs.writeFileSync("reading", "")
        const timer = setInterval(() => {
          if (!fs.existsSync("release")) return
          clearInterval(timer)
          write(id, {})
        }, 5)
      })`
    const backend: AcpBackend.Descriptor = {
      id: "test-acp",
      name: "Test ACP",
      providerID: PROVIDER_ID,
      command: [process.execPath, "-e", reader],
      loadTools: async () => unmappedTools,
      resolve: () => ({}),
      connect: async (_, _cwd, client, _signal, restore) => {
        attempts.push(restore?.sessionId)
        if (restore?.sessionId !== "native") throw new Error("Expected native resume")
        return {
          sessionId: "native",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          close: async () => {},
          cancel: async () => {},
          prompt: async (blocks, written) => {
            written?.()
            prompts.push(promptText(blocks))
            await client.sessionUpdate({
              sessionId: "native",
              update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "answer" } },
            })
            return { stopReason: "end_turn" }
          },
        }
      },
    }
    const app = yield* server(scope, backend, [
      Flag.node.replace(Flag.testLayer([], { overrides: "acp_external_sessions" })),
    ])
    const sessions = Context.get(app, Session.Service)
    const execution = Context.get(app, SessionExecution.Service)
    const kv = Context.get(app, KV.Service)
    const binding = {
      backendID: backend.id,
      providerID: PROVIDER_ID,
      sessionId: "native",
      cwd: canonicalPath(project),
      listed: true,
    }
    const target = externalTargetKey(binding.backendID, binding.cwd, binding.sessionId)
    const session = yield* sessions.create({
      location: { directory: AbsolutePath.make(project) },
      title: "Contended writer",
      agent: Agent.ID.make("build"),
      model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      metadata: { acpExternal: binding },
    })
    const id = session.id
    yield* kv.set(externalBindingKey(id), binding)
    yield* kv.set(target, id)
    const services = Context.get(app, LocationServiceMap.Service).get(session.location)
    const plugins = yield* Plugin.Service.pipe(Effect.provide(services))
    yield* plugins.awaitActivation
    yield* registerAcpModel(services, scope)
    const db = database.db
    const claim = db
      .select({ time: SessionTable.time_suspended })
      .from(SessionTable)
      .where(eq(SessionTable.id, id))
      .get()
      .pipe(
        Effect.orDie,
        Effect.map((row) => row?.time),
      )
    const sync = SessionAcpExternal.history(id, true).pipe(
      Effect.provide(services),
      Effect.provide(app),
      Effect.provideService(Database.Service, database),
    )
    const pausedRecovery = Effect.gen(function* () {
      const release = yield* plugins.hold()
      yield* Effect.addFinalizer(() => release)
      const entered = Promise.withResolvers<void>()
      const get = kv.get
      const probe = spyOn(kv, "get").mockImplementation((key) =>
        get(key).pipe(
          Effect.tap(() =>
            Effect.sync(() => {
              if (key === externalBindingKey(id)) entered.resolve()
            }),
          ),
        ),
      )
      yield* Effect.addFinalizer(() => Effect.sync(() => probe.mockRestore()))
      const recovery = yield* execution.resume(id).pipe(Effect.flip, Effect.forkChild)
      yield* Effect.promise(() => entered.promise).pipe(Effect.timeout("5 seconds"))
      return { release, recovery }
    })
    const contender = Effect.gen(function* () {
      const other = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(other, Exit.void))
      const second = yield* server(other, backend, [
        Flag.node.replace(Flag.testLayer([], { overrides: "acp_external_sessions" })),
      ])
      const location = Context.get(second, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(location))
      yield* registerAcpModel(location, other)
      const pause = (
        writing: PromiseWithResolvers<void>,
        finish: PromiseWithResolvers<void>,
        next?: { writing: PromiseWithResolvers<void>; finish: PromiseWithResolvers<void> },
      ) =>
        PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", (input) =>
            Effect.gen(function* () {
              const gate = prompts.length && next ? next : { writing, finish }
              gate.writing.resolve()
              yield* Effect.promise(() => gate.finish.promise)
              return input
            }),
          ),
        ).pipe(Effect.provide(location), Scope.provide(other))
      return {
        execution: Context.get(second, SessionExecution.Service),
        bus: Context.get(second, Bus.Service),
        sessions: Context.get(second, Session.Service),
        pause,
        shutdown: Scope.close(other, Exit.void),
      }
    })
    return {
      project,
      execution,
      sessions,
      kv,
      id,
      target,
      db,
      claim,
      pausedRecovery,
      sync,
      attempts,
      binding,
      detach: SessionAcpExternal.unbind(id).pipe(Effect.provide(app), Effect.provideService(Database.Service, database)),
      prompts,
      app,
      contender,
      services,
    }
  })

  it.live("a standalone external drain releases its own lease without creating an execution claim", () =>
    Effect.gen(function* () {
      const { services, kv, id, target, claim } = yield* contentionFixture
      const runner = yield* SessionRunner.Service.pipe(Effect.provide(services))
      yield* runner.drain({ sessionID: id })
      expect(yield* kv.get(`acp-lease:${target}`)).toBeUndefined()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
      expect(yield* claim).toBeNull()
    }),
  )

  it.live("the lease winner adopts the first claimant's suspension before the loser settles", () =>
    Effect.gen(function* () {
      const { kv, id, claim, pausedRecovery, contender, target } = yield* contentionFixture
      const second = yield* contender
      const { release, recovery } = yield* pausedRecovery
      const before = yield* claim
      const original = yield* kv.get(claimKey(id))
      expect(before).toBeNumber()
      expect(original).toBeNumber()
      const writing = Promise.withResolvers<void>()
      const finish = Promise.withResolvers<void>()
      const seq: number[] = []
      const unsubscribe = second.bus.onCommitted((event) => {
        if (event.type === SessionEvent.Execution.Started.type && event.durable) seq.push(event.durable.seq)
      })
      yield* Effect.addFinalizer(() => Effect.sync(unsubscribe))
      yield* second.pause(writing, finish)
      yield* second.sessions.prompt({ sessionID: id, text: "winner", resume: false })
      const winner = yield* second.execution.resume(id).pipe(Effect.forkChild)
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => writing.promise).pipe(Effect.timeout("5 seconds"))
        expect(seq).toHaveLength(1)
        expect(seq[0]).not.toBe(original)
        expect(yield* kv.get(claimKey(id))).toBe(seq[0])
        const pending = yield* kv.get(pendingKey(id))
        expect(pending).toBeDefined()
        yield* release
        expect((yield* Fiber.join(recovery)).message).toContain("busy")
        expect(yield* claim).toBe(before)
        expect(yield* kv.get(claimKey(id))).toBe(seq[0])
        expect(yield* kv.get(pendingKey(id))).toEqual(pending)
        // A coalesced drain must reuse this lease, not contend with itself.
        yield* second.execution.wake(id)
      }).pipe(Effect.ensuring(Effect.sync(() => finish.resolve())))
      yield* Fiber.join(winner)
      expect(yield* claim).toBeNull()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
      expect(yield* kv.get(`acp-lease:${target}`)).toBeUndefined()
    }),
  )

  it.live("a restart sweep skips a live external writer even at the retry limit", () =>
    Effect.gen(function* () {
      const { app, db, kv, id, claim, contender, sessions, prompts, target } = yield* contentionFixture
      const writer = yield* contender
      const writing = Promise.withResolvers<void>()
      const finish = Promise.withResolvers<void>()
      yield* writer.pause(writing, finish)
      yield* writer.sessions.prompt({ sessionID: id, text: "live writer" })
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => writing.promise).pipe(Effect.timeout("5 seconds"))
        const pending = yield* kv.get(pendingKey(id))
        const owner = yield* kv.get(claimKey(id))
        const lease = yield* kv.get(`acp-lease:${target}`)
        const before = yield* claim
        expect(pending).toBeDefined()
        expect(owner).toBeNumber()
        expect(lease).toBeDefined()
        expect(before).toBeNumber()
        const history = sessions.messages({ sessionID: id, order: "asc", limit: 50 })
        const original = yield* history
        for (const attempts of [0, 10, 11]) {
          yield* db
            .update(SessionTable)
            .set({ resume_attempts: attempts })
            .where(eq(SessionTable.id, id))
            .run()
            .pipe(Effect.orDie)
          yield* Context.get(app, SessionRestart.Service).resumeSuspendedSessions
          const row = yield* db
            .select({ attempts: SessionTable.resume_attempts })
            .from(SessionTable)
            .where(eq(SessionTable.id, id))
            .get()
            .pipe(Effect.orDie)
          expect(row?.attempts).toBe(attempts)
          expect(yield* history).toEqual(original)
          expect(yield* claim).toBe(before)
          expect(yield* kv.get(claimKey(id))).toBe(owner)
          expect(yield* kv.get(pendingKey(id))).toEqual(pending)
          expect(yield* kv.get(`acp-lease:${target}`)).toEqual(lease)
        }
      }).pipe(Effect.ensuring(Effect.sync(() => finish.resolve())))
      yield* writer.sessions.wait(id)
      expect(prompts).toHaveLength(1)
      expect(prompts[0]).toContain("live writer")
      expect(yield* claim).toBeNull()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
      expect(yield* kv.get(pendingKey(id))).toBeUndefined()
    }),
  )

  it.live("a restart sweep reclaims a dead external lease and terminalizes an exhausted claim", () =>
    Effect.gen(function* () {
      const { app, db, kv, id, claim, sessions, prompts, target } = yield* contentionFixture
      const key = `acp-lease:${target}`
      yield* kv.set(key, { owner: process.pid, ownerStart: "previous", nonce: "dead" })
      yield* kv.set(claimKey(id), 1)
      yield* kv.set(pendingKey(id), { firstID: SessionMessage.ID.create() })
      yield* db
        .update(SessionTable)
        .set({ time_suspended: Date.now(), resume_attempts: 10 })
        .where(eq(SessionTable.id, id))
        .run()
        .pipe(Effect.orDie)
      yield* Context.get(app, SessionRestart.Service).resumeSuspendedSessions.pipe(
        Effect.provideService(SessionAcpExternal.ProcessStart, async () => "current"),
      )
      expect(yield* claim).toBeNull()
      expect(yield* kv.get(key)).toBeUndefined()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
      expect(yield* kv.get(pendingKey(id))).toBeUndefined()
      expect(prompts).toEqual([])
      expect(yield* sessions.messages({ sessionID: id, order: "asc", limit: 10 })).toMatchObject([
        { type: "idle", outcome: "failed", error: { type: "aborted" } },
      ])
    }),
  )

  it.live("a failed prompt admission rolls back the inbox and releases its reservation", () =>
    Effect.gen(function* () {
      const { sessions, id, kv, target, app, claim } = yield* contentionFixture
      const key = `acp-lease:${target}`
      const failure = new Error("admission rolled back")
      const bus = Context.get(app, Bus.Service)
      yield* bus.project(SessionEvent.InboxEnqueued, () =>
        Effect.gen(function* () {
          expect(yield* kv.get(key)).toBeDefined()
          return yield* Effect.die(failure)
        }),
      )
      expect(yield* sessions.prompt({ sessionID: id, text: "rollback" }).pipe(Effect.catchDefect(Effect.succeed))).toBe(
        failure,
      )
      expect(yield* sessions.inbox(id)).toEqual([])
      expect(yield* kv.get(key)).toBeUndefined()
      expect(yield* claim).toBeNull()
    }),
  )

  it.live("a competing prompt never reaches the live writer's inbox or publishes a terminal event", () =>
    Effect.gen(function* () {
      const { sessions, id, contender, prompts, app, kv } = yield* contentionFixture
      const writer = yield* contender
      const writing = Promise.withResolvers<void>()
      const finish = Promise.withResolvers<void>()
      const next = { writing: Promise.withResolvers<void>(), finish: Promise.withResolvers<void>() }
      const checking = Promise.withResolvers<void>()
      const proceed = Promise.withResolvers<void>()
      yield* writer.pause(writing, finish, next)
      yield* writer.sessions.prompt({ sessionID: id, text: "first" })
      const events: string[] = []
      const unsubscribe = Context.get(app, Bus.Service).onCommitted((event) => events.push(event.type))
      yield* Effect.addFinalizer(() => Effect.sync(unsubscribe))
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => writing.promise).pipe(Effect.timeout("5 seconds"))
        const queued = yield* writer.sessions.prompt({
          sessionID: id,
          text: "owner queued",
          delivery: "queue",
          resume: false,
        })
        const retry = { sessionID: id, id: queued.id, text: "duplicate must not adopt" }
        expect(yield* sessions.prompt(retry).pipe(Effect.flip)).toMatchObject({ reason: "acp_busy" })
        expect((yield* writer.sessions.prompt(retry)).id).toBe(queued.id)
        // Pause the contender at admission while the owner really promotes its
        // queued prompt and starts preparing the next dispatch.
        const get = kv.get
        const probe = spyOn(kv, "get").mockImplementation((key) =>
          get(key).pipe(
            Effect.tap(() => {
              if (key !== externalBindingKey(id)) return Effect.void
              checking.resolve()
              return Effect.promise(() => proceed.promise)
            }),
          ),
        )
        yield* Effect.addFinalizer(() => Effect.sync(() => probe.mockRestore()))
        const request = yield* sessions
          .prompt({ sessionID: id, text: "rejected contender" })
          .pipe(Effect.flip, Effect.forkChild)
        yield* Effect.promise(() => checking.promise).pipe(Effect.timeout("5 seconds"))
        finish.resolve()
        yield* Effect.promise(() => next.writing.promise).pipe(Effect.timeout("5 seconds"))
        expect(yield* sessions.inbox(id)).toEqual([])
        proceed.resolve()
        const rejected = yield* Fiber.join(request)
        expect(rejected).toMatchObject({ _tag: "Session.PromptConflictError", reason: "acp_busy" })
        expect(events).toEqual([])
        expect(yield* sessions.inbox(id)).toEqual([])
        yield* writer.sessions.prompt({ sessionID: id, text: "owner steer" })
        yield* sessions.prompt({ sessionID: id, text: "admit only", delivery: "queue", resume: false })
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            finish.resolve()
            proceed.resolve()
            next.finish.resolve()
          }),
        ),
      )
      yield* writer.sessions.wait(id)
      expect(prompts.join("\n")).toContain("owner queued")
      expect(prompts.join("\n")).toContain("owner steer")
      expect(prompts.join("\n")).toContain("admit only")
      expect(prompts.join("\n")).not.toContain("rejected contender")
      expect(yield* sessions.inbox(id)).toEqual([])
    }),
  )

  it.live("shutdown releases the lease but leaves the claim and promoted input for recovery", () =>
    Effect.gen(function* () {
      const { kv, id, target, claim, contender, app, sessions, prompts } = yield* contentionFixture
      const second = yield* contender
      const writing = Promise.withResolvers<void>()
      const finish = Promise.withResolvers<void>()
      yield* second.pause(writing, finish)
      yield* second.sessions.prompt({ sessionID: id, text: "recover me" })
      yield* Effect.promise(() => writing.promise).pipe(Effect.timeout("5 seconds"))
      const owner = yield* kv.get(claimKey(id))
      const pending = yield* kv.get(pendingKey(id))
      const before = yield* claim
      expect(owner).toBeNumber()
      expect(before).toBeNumber()
      expect(pending).toBeDefined()
      yield* second.shutdown.pipe(Effect.ensuring(Effect.sync(() => finish.resolve())))
      expect(yield* kv.get(`acp-lease:${target}`)).toBeUndefined()
      expect(yield* kv.get(claimKey(id))).toBe(owner)
      expect(yield* kv.get(pendingKey(id))).toEqual(pending)
      expect(yield* claim).toBe(before)
      // Simulate a crash rather than graceful teardown: a stale SQLite token
      // survives even though the recorded process identity is no longer live.
      const key = `acp-lease:${target}`
      yield* kv.set(key, { owner: process.pid, ownerStart: "previous", nonce: "dead" })
      yield* Context.get(app, SessionRestart.Service).resumeSuspendedSessions.pipe(
        Effect.provideService(SessionAcpExternal.ProcessStart, async () => "current"),
      )
      yield* Effect.yieldNow
      yield* sessions.wait(id)
      const history = yield* sessions.messages({ sessionID: id, order: "asc", limit: 50 })
      expect(history.filter((message) => message.type === "synthetic")).toMatchObject([
        { metadata: { notice: "restart" } },
      ])
      expect(yield* kv.get(key)).toBeUndefined()
      expect(prompts).toHaveLength(1)
      expect(prompts[0]).toContain("recover me")
      expect(yield* claim).toBeNull()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
      expect(yield* kv.get(pendingKey(id))).toBeUndefined()
    }),
  )

  it.live("the drain retains its lease until the terminal commit before a successor can promote", () =>
    Effect.gen(function* () {
      const { sessions, kv, id, target, claim, app, contender, prompts } = yield* contentionFixture
      const second = yield* contender
      const jobs = Context.get(app, Job.Service)
      const prepare = jobs.prepareSubagentReport
      const settling = Promise.withResolvers<void>()
      const finish = Promise.withResolvers<void>()
      const probe = spyOn(jobs, "prepareSubagentReport").mockImplementation((...args) =>
        Effect.gen(function* () {
          settling.resolve()
          yield* Effect.promise(() => finish.promise)
          return yield* prepare(...args)
        }),
      )
      yield* Effect.addFinalizer(() => Effect.sync(() => probe.mockRestore()))
      yield* sessions.prompt({ sessionID: id, text: "first" })
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => settling.promise).pipe(Effect.timeout("5 seconds"))
        const owner = yield* kv.get(claimKey(id))
        expect(owner).toBeNumber()
        expect(yield* kv.get(`acp-lease:${target}`)).toBeDefined()
        yield* sessions.prompt({ sessionID: id, text: "successor", resume: false })
        expect((yield* second.execution.resume(id).pipe(Effect.flip)).message).toContain("busy")
        expect(yield* kv.get(claimKey(id))).toBe(owner)
        expect(yield* claim).toBeNumber()
        expect(prompts).toHaveLength(1)
      }).pipe(Effect.ensuring(Effect.sync(() => finish.resolve())))
      yield* sessions.wait(id)
      expect(yield* kv.get(`acp-lease:${target}`)).toBeUndefined()
      yield* second.execution.resume(id)
      expect(prompts).toHaveLength(2)
      expect(prompts[1]).toContain("successor")
      expect(yield* claim).toBeNull()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
    }),
  )

  it.live("a writer acquiring the lease during recovery preparation keeps its claim and handoff intact", () =>
    Effect.gen(function* () {
      const { sessions, kv, id, target, db, claim, pausedRecovery, app } = yield* contentionFixture
      const pending = { firstID: SessionMessage.ID.create() }
      const steers = { pending: [SessionMessage.ID.create()], dispatching: [SessionMessage.ID.create()] }
      const bus = Context.get(app, Bus.Service)
      const store = Context.get(app, SessionStore.Service)
      const started = yield* bus.publish(
        SessionEvent.Execution.Started,
        { sessionID: id },
        {
          commit: (seq) => store.claim(id, seq).pipe(Effect.asVoid),
        },
      )
      const before = yield* claim
      expect(before).toBeNumber()
      expect(yield* kv.get(claimKey(id))).toBe(started.durable.seq)
      const { release, recovery } = yield* pausedRecovery
      yield* SessionAcpExternal.withTargetLease(
        db,
        target,
        (message) => new Error(message),
        () =>
          Effect.gen(function* () {
            yield* kv.set(pendingKey(id), pending)
            yield* kv.set(unsentSteerKey(id), steers)
            yield* release
            const failure = yield* Fiber.join(recovery).pipe(Effect.timeout("5 seconds"))
            expect(failure.message).toContain("busy")
            expect(yield* claim).toBe(before)
            expect(yield* kv.get(claimKey(id))).toBe(started.durable.seq)
            expect(yield* kv.get(pendingKey(id))).toEqual(pending)
            expect(yield* kv.get(unsentSteerKey(id))).toEqual(steers)
            const messages = yield* sessions.messages({ sessionID: id, order: "asc", limit: 10 })
            expect(messages.map((message) => message.type)).toEqual(["idle"])
          }),
      )
    }),
  )

  it.live("a passive reader blocks a retry wake without losing or duplicating the admitted prompt", () =>
    Effect.gen(function* () {
      const { project, sessions, kv, id, claim, sync, prompts } = yield* contentionFixture
      const queued = yield* sessions.prompt({ sessionID: id, text: "original", resume: false })
      const before = yield* sessions.inbox(id)
      expect(before).toHaveLength(1)
      const retry = { sessionID: id, id: queued.id, text: "retry" }
      expect(yield* claim).toBeNull()
      const read = yield* sync.pipe(Effect.forkChild)
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => Bun.file(path.join(project, "reading")).exists()).pipe(
          Effect.repeat({ until: Boolean, schedule: Schedule.spaced("5 millis") }),
          Effect.timeout("5 seconds"),
        )
        const rejected = yield* sessions.prompt({ sessionID: id, text: "blocked" }).pipe(Effect.flip)
        expect(rejected).toMatchObject({ _tag: "Session.PromptConflictError", reason: "acp_busy" })
        expect(yield* sessions.prompt(retry).pipe(Effect.flip)).toMatchObject({
          _tag: "Session.PromptConflictError",
          reason: "acp_busy",
        })
        expect(yield* sessions.messages({ sessionID: id, order: "asc", limit: 10 })).toEqual([])
        expect(yield* claim).toBeNull()
        expect(yield* kv.get(claimKey(id))).toBeUndefined()
        expect(prompts).toEqual([])
        expect(yield* sessions.inbox(id)).toEqual(before)
      }).pipe(Effect.ensuring(Effect.promise(() => Bun.write(path.join(project, "release"), ""))))
      expect((yield* Fiber.join(read)).supported).toBe(true)
      expect((yield* sessions.prompt(retry)).id).toBe(queued.id)
      yield* sessions.wait(id)
      expect(yield* sessions.inbox(id)).toEqual([])
      expect(prompts).toHaveLength(1)
      expect(prompts[0]).toContain("original")
      expect(prompts[0]).not.toContain("blocked")
      const history = yield* sessions.messages({ sessionID: id, order: "asc", limit: 20 })
      expect(history.flatMap((message) => (message.type === "user" ? [message.text] : []))).toEqual(["original"])
      expect(yield* claim).toBeNull()
      expect(yield* kv.get(claimKey(id))).toBeUndefined()
    }),
  )

  it.live("an automatically resumed prompt holds the external lease while committing a staged revert", () =>
    Effect.gen(function* () {
      const { sessions, id, kv, target, app } = yield* contentionFixture
      const boundary = yield* sessions.prompt({ sessionID: id, text: "boundary" })
      yield* sessions.wait(id)
      yield* sessions.revert.stage({ sessionID: id, messageID: boundary.id, files: false })
      const bus = Context.get(app, Bus.Service)
      yield* bus.project(SessionEvent.RevertEvent.Committed, () =>
        Effect.gen(function* () {
          expect(yield* kv.get(`acp-lease:${target}`)).toBeDefined()
          expect(yield* kv.get(target)).toBe(id)
        }),
      )
      const replacement = yield* sessions.prompt({ sessionID: id, text: "replacement" })
      yield* sessions.wait(id)
      expect((yield* sessions.get(id)).revert).toBeUndefined()
      const history = yield* sessions.messages({ sessionID: id, order: "asc", limit: 20 })
      expect(history.flatMap((message) => (message.type === "user" ? [message.id] : []))).toEqual([replacement.id])
      expect(yield* kv.get(`acp-lease:${target}`)).toBeUndefined()
    }),
  )

  it.live("detaching after the admit-only route check preserves the staged revert, transcript and inbox", () =>
    Effect.gen(function* () {
      const { sessions, id, kv, target, detach, app } = yield* contentionFixture
      const boundary = yield* sessions.prompt({ sessionID: id, text: "boundary" })
      yield* sessions.wait(id)
      const queued = yield* sessions.prompt({ sessionID: id, text: "queued", resume: false })
      yield* sessions.revert.stage({ sessionID: id, messageID: boundary.id, files: false })
      const messages = sessions.messages({ sessionID: id, order: "asc", limit: 20 })
      const before = yield* messages
      const inbox = yield* sessions.inbox(id)
      const revert = (yield* sessions.get(id)).revert
      expect(before.map((message) => message.id)).toContain(boundary.id)
      expect(inbox.map((item) => item.id)).toEqual([queued.id])
      expect(revert?.messageID).toBe(boundary.id)

      const checked = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      const get = kv.get
      // The reverse lookup is the last read of the first binding check. Let
      // detach finish after that read, before the prompt can publish anything.
      const probe = spyOn(kv, "get").mockImplementation((key) =>
        get(key).pipe(
          Effect.tap(() => {
            if (key !== target) return Effect.void
            probe.mockRestore()
            checked.resolve()
            return Effect.promise(() => release.promise)
          }),
        ),
      )
      const events: string[] = []
      const unsubscribe = Context.get(app, Bus.Service).onCommitted((event) => events.push(event.type))
      yield* Effect.addFinalizer(() => Effect.sync(unsubscribe))
      const request = yield* sessions
        .prompt({ sessionID: id, text: "rejected", resume: false })
        .pipe(Effect.flip, Effect.forkChild)
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => checked.promise).pipe(Effect.timeout("5 seconds"))
        expect((yield* detach).detached).toBe(true)
      }).pipe(Effect.ensuring(Effect.sync(() => release.resolve())))
      expect(yield* Fiber.join(request)).toMatchObject({ _tag: "Session.PromptConflictError", reason: "acp_changed" })
      expect(yield* messages).toEqual(before)
      expect(yield* sessions.inbox(id)).toEqual(inbox)
      expect((yield* sessions.get(id)).revert).toEqual(revert)
      expect(events).not.toContain(SessionEvent.RevertEvent.Committed.type)
      expect(events).not.toContain(SessionEvent.InboxEnqueued.type)
    }),
  )

  for (const [change, resume] of [["unbind", true], ["unbind", false], ["rebind", true]] as const) {
    it.live(`rejects ${change} during prompt preparation before admission (resume: ${resume})`, () =>
      Effect.gen(function* () {
        const { sessions, id, services, detach, attempts, claim, kv, binding } = yield* contentionFixture
        const preparing = Promise.withResolvers<void>()
        const release = Promise.withResolvers<void>()
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "prompt", (input) =>
            Effect.gen(function* () {
              preparing.resolve()
              yield* Effect.promise(() => release.promise)
              return input
            }),
          ),
        ).pipe(Effect.provide(services))
        const request = yield* sessions
          .prompt({ sessionID: id, text: "bound", resume })
          .pipe(Effect.flip, Effect.forkChild)
        yield* Effect.gen(function* () {
          yield* Effect.promise(() => preparing.promise).pipe(Effect.timeout("5 seconds"))
          if (change === "unbind") expect((yield* detach).detached).toBe(true)
          // Provider changes preserve the target key but invalidate the captured route.
          if (change === "rebind") yield* kv.set(externalBindingKey(id), { ...binding, providerID: "other" })
        }).pipe(Effect.ensuring(Effect.sync(() => release.resolve())))
        expect(yield* Fiber.join(request)).toMatchObject({ _tag: "Session.PromptConflictError", reason: "acp_changed" })
        yield* sessions.wait(id)
        expect(yield* sessions.inbox(id)).toEqual([])
        expect(yield* sessions.messages({ sessionID: id, order: "asc", limit: 10 })).toEqual([])
        expect(yield* claim).toBeNull()
        expect(attempts).toEqual([])
      }),
    )
  }

  it.live("never redirects a promoted external prompt to session/new if detached during model resolution", () =>
    Effect.gen(function* () {
      const { project, server, database } = yield* makeWorld
      const prepared = Promise.withResolvers<void>()
      const resume = Promise.withResolvers<void>()
      const attempts: Array<string | undefined> = []
      const sent: string[] = []
      const backend: AcpBackend.Descriptor = {
        id: "test-acp",
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async (_, _cwd, client, _signal, restore) => {
          attempts.push(restore?.sessionId)
          const sessionId = restore?.sessionId ?? "new"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            close: async () => {},
            cancel: async () => {},
            prompt: async (blocks, written) => {
              written?.()
              sent.push(promptText(blocks))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "answer" } },
              })
              return { stopReason: "end_turn" }
            },
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const app = yield* server(scope, backend)
      const sessions = Context.get(app, Session.Service)
      const kv = Context.get(app, KV.Service)
      const binding = {
        backendID: backend.id,
        providerID: PROVIDER_ID,
        sessionId: "native",
        cwd: canonicalPath(project),
      }
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "External preparation",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        metadata: { acpExternal: binding },
      })
      yield* kv.set(externalBindingKey(session.id), binding)
      yield* kv.set(externalTargetKey(backend.id, binding.cwd, binding.sessionId), session.id)
      const services = Context.get(app, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, scope)
      yield* PluginHooks.Service.use((hooks) =>
        hooks.register("session", "experimental.model.resolve", (input) =>
          Effect.gen(function* () {
            prepared.resolve()
            yield* Effect.promise(() => resume.promise)
            return input
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))
      yield* sessions.prompt({ sessionID: session.id, text: "BOUND_REQUEST" })
      yield* Effect.gen(function* () {
        yield* Effect.promise(() => prepared.promise).pipe(Effect.timeout("5 seconds"))
        expect(yield* kv.get(pendingKey(session.id))).toBeDefined()
        const detach = SessionAcpExternal.unbind(session.id).pipe(
          Effect.provide(app),
          Effect.provideService(Database.Service, database),
        )
        expect((yield* detach.pipe(Effect.flip)).message).toContain("busy")
        // Simulate an older process that did not honor the new drain lease.
        // The validated route must independently reject this forced detachment.
        const bus = Context.get(app, Bus.Service)
        yield* bus.publish(
          SessionEvent.MetadataUpdated,
          { sessionID: session.id, metadata: { acpDetached: true } },
          {
            commit: () => SessionProjector.releaseAcpState(database.db, session.id),
          },
        )
      }).pipe(Effect.ensuring(Effect.sync(() => resume.resolve())))
      yield* sessions.wait(session.id)
      expect(attempts).toEqual([])
      expect(sent).toEqual([])
      const messages = yield* sessions.messages({ sessionID: session.id, order: "asc", limit: 10 })
      expect(messages.find((message) => message.type === "assistant")?.error?.message).toContain("binding changed")
      yield* sessions.prompt({ sessionID: session.id, text: "FRESH_REQUEST" })
      yield* sessions.wait(session.id)
      expect(attempts).toEqual([undefined])
      expect(sent).toHaveLength(1)
      const request = sent[0].split("The new user request follows.").at(-1)
      expect(request).toContain("FRESH_REQUEST")
      expect(request).not.toContain("BOUND_REQUEST")
    }),
  )

  for (const [status, shutdown] of [
    ["completed", "times out"],
    ["failed", "times out"],
    ["completed", "is interrupted"],
    ["failed", "is interrupted"],
  ] as const) {
    it.live(
      `projects one ${status} manual compaction when external shutdown ${shutdown}`,
      () =>
        Effect.gen(function* () {
          const { project, server } = yield* makeWorld
          const reaped = Promise.withResolvers<void>()
          const closing = Promise.withResolvers<void>()
          const restores: Array<string | undefined> = []
          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_, _cwd, client, _signal, resume) => {
              restores.push(resume?.sessionId)
              const compacting = restores.length === 2
              return {
                sessionId: "native",
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                cancel: async () => {},
                close: async () => {
                  if (!compacting) return
                  closing.resolve()
                  if (shutdown === "is interrupted") return reaped.promise
                  await shutdownProcess(reaped.promise, () => {}, 10)
                },
                prompt: async (_, written) => {
                  written?.()
                  if (compacting && status === "failed") throw new Error("summary failed")
                  await client.sessionUpdate({
                    sessionId: "native",
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: compacting ? "summary" : "answer" },
                    },
                  })
                  return { stopReason: "end_turn" }
                },
              }
            },
          }
          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const app = yield* server(scope, backend)
          const sessions = Context.get(app, Session.Service)
          const kv = Context.get(app, KV.Service)
          const bus = Context.get(app, Bus.Service)
          const binding = {
            backendID: backend.id,
            providerID: PROVIDER_ID,
            sessionId: "native",
            cwd: canonicalPath(project),
          }
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "External compaction",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
            metadata: { acpExternal: binding },
          })
          yield* kv.set(externalBindingKey(session.id), binding)
          yield* kv.set(externalTargetKey(backend.id, binding.cwd, binding.sessionId), session.id)
          const services = Context.get(app, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          const prompt = Effect.fnUntraced(function* (text: string) {
            yield* sessions.prompt({ sessionID: session.id, text })
            yield* sessions.wait(session.id)
          })
          const messages = sessions.messages({ sessionID: session.id, order: "asc", limit: 20 })
          yield* prompt("first")
          expect(restores).toEqual(["native"])
          const types: string[] = []
          // A duplicate attempt rolls back in SQLite and never reaches onCommitted.
          // The execution can still report Interrupted even with that defect.
          const publish = spyOn(bus, "publish")
          yield* Effect.addFinalizer(() => Effect.sync(() => publish.mockRestore()))
          const unsubscribe = bus.onCommitted((event) => types.push(event.type))
          yield* Effect.addFinalizer(() => Effect.sync(unsubscribe))
          const id = SessionMessage.ID.create()
          yield* sessions.compact({ sessionID: session.id, id })
          if (shutdown === "is interrupted") {
            try {
              yield* Effect.promise(() => closing.promise).pipe(Effect.timeout("5 seconds"))
              expect(yield* Context.get(app, SessionExecution.Service).interrupt(session.id)).toBe(true)
              yield* Effect.yieldNow
            } finally {
              reaped.resolve()
            }
          }
          yield* sessions.wait(session.id)
          expect(types).not.toContain(SessionEvent.Execution.Failed.type)
          if (shutdown === "is interrupted") expect(types).toContain(SessionEvent.Execution.Interrupted.type)
          const failures = publish.mock.calls.filter(([event]) => event === SessionEvent.Compaction.Failed)
          expect(failures).toHaveLength(status === "failed" ? 1 : 0)
          expect(
            types.filter(
              (type) => type === SessionEvent.Compaction.Ended.type || type === SessionEvent.Compaction.Failed.type,
            ),
          ).toEqual([status === "completed" ? SessionEvent.Compaction.Ended.type : SessionEvent.Compaction.Failed.type])
          const rows = (yield* messages).filter((message) => message.type === "compaction")
          expect(rows).toHaveLength(1)
          expect(rows[0]).toMatchObject(
            status === "completed"
              ? { id, status, summary: "summary" }
              : { id, status, error: { message: expect.stringContaining("summary failed") } },
          )
          if (shutdown === "times out") {
            expect(yield* prompt("blocked").pipe(Effect.flip)).toMatchObject({
              _tag: "Session.PromptConflictError",
              reason: "acp_busy",
            })
            expect(yield* sessions.inbox(session.id)).toEqual([])
            expect(types).not.toContain(SessionEvent.Execution.Failed.type)
            expect(restores).toEqual(["native", "native"])
            reaped.resolve()
          }
          yield* prompt("recovered")
          expect(restores).toEqual(["native", "native", "native"])
          expect((yield* messages).filter((m) => m.type === "assistant").at(-1)).toMatchObject({ finish: "stop" })
        }),
      30_000,
    )
  }

  const shutdownAtFence = (cancel: boolean) =>
    Effect.gen(function* () {
      const { project, server } = yield* makeWorld
      const started = Promise.withResolvers<void>()
      const recovered = Promise.withResolvers<void>()
      const fenced = Promise.withResolvers<void>()
      const stopped = Promise.withResolvers<never>()
      const calls: string[] = []
      let blocked = false
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Test ACP",
        providerID: PROVIDER_ID,
        command: ["test-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "steer-recovery",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          permissionPending: () => {
            if (blocked) fenced.resolve()
            return blocked
          },
          prompt: async (blocks, written) => {
            calls.push(promptText(blocks))
            written?.()
            if (calls.length > 1) {
              recovered.resolve()
              return { stopReason: "end_turn" }
            }
            started.resolve()
            return stopped.promise
          },
          steer: async () => {
            calls.push("unexpected dispatch")
            return { stopReason: "end_turn" }
          },
          cancel: async () => {},
          close: async () => stopped.reject(new Error("peer stopped")),
        }),
      }
      const first = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
      const one = yield* server(first, backend, [
        Flag.node.replace(Flag.testLayer([], { overrides: "acp_mid_turn_steer" })),
      ])
      const sessions = Context.get(one, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Steer recovery",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(one, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* registerAcpModel(services, first)
      yield* sessions.prompt({ sessionID: session.id, text: "first request" })
      yield* Effect.promise(() => started.promise)
      const unlisten = yield* Context.get(one, Bus.Service).listen((event) => {
        if (event.type === SessionEvent.InboxDelivered.type) blocked = true
        return Effect.void
      })
      yield* sessions.prompt({ sessionID: session.id, text: "new direction", delivery: "steer" })
      yield* Effect.promise(() => fenced.promise)
      yield* unlisten
      if (cancel) {
        const execution = Context.get(one, SessionExecution.Service)
        if (!execution.beginShutdown) throw new Error("Missing shutdown hook")
        yield* execution.beginShutdown
        expect(yield* execution.interrupt(session.id)).toBe(true)
        yield* sessions.wait(session.id)
      }
      yield* Scope.close(first, Exit.void)
      expect(calls).toHaveLength(1)

      blocked = false
      const second = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
      const two = yield* server(second, backend)
      const resumed = Context.get(two, Session.Service)
      const next = Context.get(two, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(next))
      yield* registerAcpModel(next, second)
      const kv = Context.get(two, KV.Service)
      const key = unsentSteerKey(session.id)
      expect((yield* kv.get(key)) !== undefined).toBe(!cancel)
      yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
      if (cancel) yield* resumed.prompt({ sessionID: session.id, text: "fresh request" })
      yield* Effect.promise(() => recovered.promise)
      yield* resumed.wait(session.id)
      expect(calls).toHaveLength(2)
      expect(calls[1]).toContain(cancel ? "fresh request" : "new direction")
      expect(yield* kv.get(key)).toBeUndefined()
    })

  it.live("recovers only the unsent steer after shutdown at the permission fence", () => shutdownAtFence(false))
  it.live("honors user cancellation during shutdown at the permission fence", () => shutdownAtFence(true))

  it.live(
    "classifies peer SIGKILL during server shutdown as interrupted and preserves claim without re-running mid-turn prompt",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let promptCalls = 0
        const promptStarted = Promise.withResolvers<void>()
        const killPeer = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, _client, signal) => {
            signal.addEventListener(
              "abort",
              () => {
                killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
              },
              { once: true },
            )
            return {
              sessionId: "acp-midturn-1",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                promptStarted.resolve()
                return await killPeer.promise
              },
              cancel: async () => {},
              close: async () => {
                killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
              },
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Mid-turn shutdown test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const firstServices = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(firstServices))
        yield* registerAcpModel(firstServices, first)

        yield* sessions.prompt({ sessionID: session.id, text: "mid-turn work" })
        yield* Effect.promise(() => promptStarted.promise)

        yield* Scope.close(first, Exit.void)

        const row = yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get()
        expect(row?.suspended).not.toBeNull()

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const resumed = Context.get(two, Session.Service)
        const secondServices = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(secondServices))
        yield* registerAcpModel(secondServices, second)

        const beforeBoot = yield* resumed.context(session.id)
        const midTurnAssistant = beforeBoot.findLast((message) => message.type === "assistant")
        expect(midTurnAssistant?.error).toEqual({ type: "aborted", message: "ACP turn interrupted" })

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* resumed.wait(session.id)

        expect(promptCalls).toBe(1)
        const afterRow = yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get()
        expect(afterRow?.suspended).toBeNull()
      }),
    30_000,
  )

  it.live(
    "preserves checkpoint, recovers an undispatched prompt on boot, and keeps native peer continuity on the next turn",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let connectCalls = 0
        let promptCalls = 0
        let failNextConnect = false
        const resumedFrom: Array<string | undefined> = []
        const receivedPrompts: string[] = []
        const secondConnectStarted = Promise.withResolvers<void>()
        const blockSecondConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal, resume) => {
            connectCalls++
            resumedFrom.push(resume?.sessionId)
            if (failNextConnect) {
              failNextConnect = false
              secondConnectStarted.resolve()
              signal.addEventListener(
                "abort",
                () => {
                  blockSecondConnect.reject(new Error("ACP agent exited (SIGKILL)"))
                },
                { once: true },
              )
              return await blockSecondConnect.promise
            }
            const id = resume?.sessionId ?? `acp-peer-${connectCalls}`
            return {
              sessionId: id,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                const text = promptText(blocks)
                receivedPrompts.push(text)
                await client.sessionUpdate({
                  sessionId: id,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: `REPLY_${promptCalls}:${id}` },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessions = Context.get(one, Session.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Pre-dispatch recovery test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const firstServices = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(firstServices))
        yield* registerAcpModel(firstServices, first)

        yield* sessions.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessions.wait(session.id)
        expect(promptCalls).toBe(1)
        const savedAfterTurnOne = yield* Context.get(one, KV.Service).get(mappingKey(session.id, backend.id))
        expect(savedAfterTurnOne).toBeDefined()

        // Close server 1 so server 2 must reconnect on turn 2, then shut down server 2 during connect.
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const secondServices = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(secondServices))
        yield* registerAcpModel(secondServices, second)

        failNextConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "turn two" })
        yield* Effect.promise(() => secondConnectStarted.promise)

        yield* Scope.close(second, Exit.void)

        const savedAfterShutdown = yield* Context.get(two, KV.Service).get(mappingKey(session.id, backend.id))
        expect(savedAfterShutdown).toEqual(savedAfterTurnOne)
        const row = yield* database.db
          .select({ suspended: SessionTable.time_suspended })
          .from(SessionTable)
          .where(eq(SessionTable.id, session.id))
          .get()
        expect(row?.suspended).not.toBeNull()

        // Server 3 boots, recovers turn 2 by resuming the saved peer, then turn 3 reuses it without rebuilding.
        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const thirdServices = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(thirdServices))
        yield* registerAcpModel(thirdServices, third)

        const beforeBootMessages = yield* sessionsThree.context(session.id)
        expect(beforeBootMessages.filter((message) => message.type === "assistant")).toHaveLength(1)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        expect(promptCalls).toBe(2)
        expect(receivedPrompts[1]).toContain("turn two")
        expect(receivedPrompts[1]).not.toContain("The server restarted while you were working.")

        // Close server 3 and boot server 4 to prove the recovered checkpoint resumes cleanly on turn 3.
        yield* Scope.close(third, Exit.void)

        const fourth = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(fourth, Exit.void))
        const four = yield* server(fourth, backend)
        const sessionsFour = Context.get(four, Session.Service)
        const fourthServices = Context.get(four, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(fourthServices))
        yield* registerAcpModel(fourthServices, fourth)

        yield* sessionsFour.prompt({ sessionID: session.id, text: "turn three" })
        yield* sessionsFour.wait(session.id)

        expect(promptCalls).toBe(3)
        expect(resumedFrom.at(-1)).toBe("acp-peer-1")
        expect(receivedPrompts[2]).toContain("turn three")
        expect(receivedPrompts[2]).not.toContain("turn two")
      }),
    30_000,
  )

  it.live(
    "recovers an undispatched prompt alongside both context-only and eligible steers without losing or demoting it",
    () =>
      Effect.gen(function* () {
        for (const kind of ["context-steer", "eligible-steer"] as const) {
          const { project, server } = yield* makeWorld
          let promptCalls = 0
          let failNextConnect = false
          const receivedPrompts: string[] = []
          const connectStarted = Promise.withResolvers<void>()
          const blockConnect = Promise.withResolvers<never>()

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client, signal) => {
              if (failNextConnect) {
                failNextConnect = false
                connectStarted.resolve()
                signal.addEventListener(
                  "abort",
                  () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")),
                  { once: true },
                )
                return await blockConnect.promise
              }
              return {
                sessionId: `acp-${kind}`,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                prompt: async (blocks, onWritten) => {
                  promptCalls++
                  onWritten?.()
                  receivedPrompts.push(promptText(blocks))
                  await client.sessionUpdate({
                    sessionId: `acp-${kind}`,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: { type: "text", text: `OK_${promptCalls}` },
                    },
                  })
                  return { stopReason: "end_turn" }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }

          const first = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
          const one = yield* server(first, backend)
          const sessionsOne = Context.get(one, Session.Service)
          const session = yield* sessionsOne.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Steer recovery ${kind}`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
          yield* registerAcpModel(servicesOne, first)

          yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
          yield* sessionsOne.wait(session.id)
          yield* Scope.close(first, Exit.void)

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second, backend)
          const sessionsTwo = Context.get(two, Session.Service)
          const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
          yield* registerAcpModel(servicesTwo, second)

          failNextConnect = true
          yield* sessionsTwo.prompt({ sessionID: session.id, text: "ORIGINAL_TURN_TWO" })
          yield* Effect.promise(() => connectStarted.promise)

          // Enqueue a steer while turn two is blocked in connect.
          if (kind === "context-steer") {
            yield* sessionsTwo.synthetic({ sessionID: session.id, text: "CONTEXT_STEER_NOTE", resume: false })
          } else {
            yield* sessionsTwo.prompt({
              sessionID: session.id,
              text: "ELIGIBLE_STEER_NOTE",
              delivery: "steer",
              resume: false,
            })
          }
          yield* Scope.close(second, Exit.void)

          const third = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
          const three = yield* server(third, backend)
          const sessionsThree = Context.get(three, Session.Service)
          const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
          yield* registerAcpModel(servicesThree, third)

          yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
          yield* Effect.yieldNow
          yield* sessionsThree.wait(session.id)

          expect(promptCalls).toBe(2)
          expect(receivedPrompts[1]).toContain("ORIGINAL_TURN_TWO")
          expect(receivedPrompts[1]).toContain(kind === "context-steer" ? "CONTEXT_STEER_NOTE" : "ELIGIBLE_STEER_NOTE")
          expect(receivedPrompts[1]).not.toContain("Do not execute past requests")
        }
      }),
    30_000,
  )

  it.live(
    "recovers an undispatched waking synthetic input without requiring background-job metadata",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        let promptCalls = 0
        let failNextConnect = true
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener(
                "abort",
                () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")),
                { once: true },
              )
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-synthetic-wake",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-synthetic-wake",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "SYNTHETIC_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Waking synthetic recovery",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.synthetic({ sessionID: session.id, text: "HTTP_SYNTHETIC_ANSWER", result: true })
        yield* Effect.promise(() => connectStarted.promise)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(session.id)

        expect(promptCalls).toBe(1)
        expect(receivedPrompts[0]).toContain("HTTP_SYNTHETIC_ANSWER")
      }),
    30_000,
  )

  it.live(
    "preserves the claim on outer server beginShutdown while keeping healthy-server peer SIGKILL fatal",
    () =>
      Effect.gen(function* () {
        // Case 1: Outer server calls beginShutdown before peer dies (Location scope still open).
        {
          const { database, project, server } = yield* makeWorld
          const promptStarted = Promise.withResolvers<void>()
          const killPeer = Promise.withResolvers<never>()
          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async () => ({
              sessionId: "acp-outer-teardown",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                onWritten?.()
                promptStarted.resolve()
                return await killPeer.promise
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const srv = yield* server(scope, backend)
          const sessions = Context.get(srv, Session.Service)
          const execution = Context.get(srv, SessionExecution.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Outer teardown test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(srv, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          yield* sessions.prompt({ sessionID: session.id, text: "outer shutdown work" })
          yield* Effect.promise(() => promptStarted.promise)

          // ServerProcess.beginStopping marks execution shutting down before child resources close.
          yield* execution.beginShutdown ?? Effect.void
          killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
          yield* sessions.wait(session.id)

          const row = yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
          expect(row?.suspended).not.toBeNull()
          const assistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
          expect(assistant?.error).toEqual({ type: "aborted", message: "ACP turn interrupted" })
        }

        // Case 2 (negative): Independent peer SIGKILL while server is healthy stays fatal and releases the claim.
        {
          const { database, project, server } = yield* makeWorld
          const promptStarted = Promise.withResolvers<void>()
          const killPeer = Promise.withResolvers<never>()
          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async () => ({
              sessionId: "acp-healthy-crash",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                onWritten?.()
                promptStarted.resolve()
                return await killPeer.promise
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const srv = yield* server(scope, backend)
          const sessions = Context.get(srv, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Healthy crash test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(srv, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)

          yield* sessions.prompt({ sessionID: session.id, text: "healthy crash work" })
          yield* Effect.promise(() => promptStarted.promise)

          killPeer.reject(new Error("ACP agent exited (SIGKILL)"))
          yield* sessions.wait(session.id)

          const row = yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
          expect(row?.suspended).toBeNull()
          const assistant = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")
          expect(assistant?.error).toEqual({ type: "unknown", message: "Test ACP: ACP agent exited (SIGKILL)" })
        }
      }),
    30_000,
  )

  it.live(
    "commits pending marker atomically with inbox delivery and clears it on user stop before acp.run",
    () =>
      Effect.gen(function* () {
        // Case 1: Shutdown immediately after inbox promotion (during model resolution, before acp.run)
        // recovers a 2-item batch [context steer, waking synthetic] atomically.
        {
          const { project, server } = yield* makeWorld
          let promptCalls = 0
          const receivedPrompts: string[] = []
          const resolveStarted = Promise.withResolvers<void>()
          const releaseResolve = Promise.withResolvers<void>()

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client) => ({
              sessionId: "acp-atomic-commit",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                promptCalls++
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-atomic-commit",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "ATOMIC_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const first = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
          const one = yield* server(first, backend)
          const sessionsOne = Context.get(one, Session.Service)
          const session = yield* sessionsOne.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Atomic inbox commit test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
          yield* registerAcpModel(servicesOne, first)
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "experimental.model.resolve", (input) =>
              Effect.gen(function* () {
                resolveStarted.resolve()
                yield* Effect.promise(() => releaseResolve.promise)
                return input
              }),
            ),
          ).pipe(Effect.provide(servicesOne), Scope.provide(first))

          // Enqueue a context-only steer + waking synthetic together as one steered batch.
          yield* sessionsOne.synthetic({ sessionID: session.id, text: "BATCH_CONTEXT", resume: false })
          yield* sessionsOne.synthetic({ sessionID: session.id, text: "BATCH_WAKING", result: true })
          yield* Effect.promise(() => resolveStarted.promise)

          // Even before acp.run starts, $pending is already durably written by the InboxDelivered commit.
          expect(yield* Context.get(one, KV.Service).get(pendingKey(session.id))).toBeDefined()

          yield* Scope.close(first, Exit.void)

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second, backend)
          const sessionsTwo = Context.get(two, Session.Service)
          const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
          yield* registerAcpModel(servicesTwo, second)

          yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
          yield* Effect.yieldNow
          yield* sessionsTwo.wait(session.id)

          expect(promptCalls).toBe(1)
          // Assert both items appear as current input, not under prior history.
          expect(receivedPrompts[0]).not.toContain("Do not execute past requests")
          expect(receivedPrompts[0]).toContain("BATCH_CONTEXT")
          expect(receivedPrompts[0]).toContain("BATCH_WAKING")
        }

        // Case 1b: Real llm.ts partial mixed-batch crash (item 0 PARTIAL_CONTEXT commits via real
        // recordPending; item 1 PARTIAL_WAKING fails to commit and stays in inbox). Verify both:
        // - surviving waking item recovers BOTH in current input;
        // - cancelled waking item dispatches ZERO prompts and clears $pending.
        for (const outcome of ["survives", "cancelled"] as const) {
          const { database, project, server } = yield* makeWorld
          let promptCalls = 0
          const receivedPrompts: string[] = []

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client) => ({
              sessionId: `acp-partial-${outcome}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                const isCompaction = text.includes("summarize the conversation above")
                if (!isCompaction) {
                  promptCalls++
                  receivedPrompts.push(text)
                }
                await client.sessionUpdate({
                  sessionId: `acp-partial-${outcome}`,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: isCompaction ? "PARTIAL_COMPACT_OK" : "PARTIAL_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const first = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
          const wakingID = SessionMessage.ID.create()
          // Let real llm.ts pass its real recordPending into SessionInbox.promote, commit item 0
          // (PARTIAL_CONTEXT + { firstID, eligibleID }), then interrupt as shutdown before item 1.
          let triggerShutdown: Effect.Effect<void> = Effect.void
          const crashMidBatch = SessionInbox.node.replace(
            makeGlobalNode({
              service: SessionInbox.Service,
              deps: [Database.node, Bus.node],
              layer: Layer.effect(
                SessionInbox.Service,
                Effect.gen(function* () {
                  const real = yield* SessionInbox.Service
                  return {
                    ...real,
                    promote: (id, scope, defer, onCommit, options) =>
                      real.promote(
                        id,
                        scope,
                        defer,
                        onCommit
                          ? (item, batch) =>
                              item.id === wakingID
                                ? triggerShutdown.pipe(Effect.andThen(Effect.interrupt))
                                : onCommit(item, batch)
                          : undefined,
                        options,
                      ),
                  }
                }),
              ).pipe(Layer.provide(SessionInbox.layer)),
            }),
          )
          const one = yield* server(first, backend, [crashMidBatch])
          triggerShutdown = Context.get(one, SessionExecution.Service).beginShutdown ?? Effect.void
          const sessionsOne = Context.get(one, Session.Service)
          const session = yield* sessionsOne.create({
            location: { directory: AbsolutePath.make(project) },
            title: `Partial mixed batch (${outcome})`,
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
          yield* registerAcpModel(servicesOne, first)

          yield* sessionsOne.synthetic({ sessionID: session.id, text: "PARTIAL_CONTEXT", resume: false })
          yield* sessionsOne.synthetic({
            id: wakingID,
            sessionID: session.id,
            text: "PARTIAL_WAKING",
            result: true,
          })
          yield* sessionsOne.wait(session.id)

          // Real llm.ts committed item 0 + { firstID, eligibleID } and preserved the claim on shutdown.
          expect(yield* Context.get(one, KV.Service).get(pendingKey(session.id))).toMatchObject({
            eligibleID: wakingID,
          })
          const rowMidBatch = yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
          expect(rowMidBatch?.suspended).not.toBeNull()
          // Admit a steered manual compaction before server 2 boots so compaction is waiting at restart.
          yield* Context.get(one, SessionInbox.Service).admitCompaction({
            id: SessionMessage.ID.create(),
            sessionID: session.id,
            delivery: "steer",
          })
          if (outcome === "cancelled") {
            yield* Context.get(one, SessionInbox.Service).cancel({ id: wakingID, sessionID: session.id })
          }
          yield* Scope.close(first, Exit.void)

          const second = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
          const two = yield* server(second, backend)
          const sessionsTwo = Context.get(two, Session.Service)
          const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
          yield* registerAcpModel(servicesTwo, second)

          yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
          yield* Effect.yieldNow
          yield* sessionsTwo.wait(session.id)

          const allAfter = yield* sessionsTwo.messages({ sessionID: session.id, order: "asc", limit: 20 })
          expect(allAfter.some((message) => message.type === "compaction")).toBe(true)
          if (outcome === "survives") {
            expect(promptCalls).toBe(1)
            const currentTail = receivedPrompts[0]?.split("The new user request follows.").at(-1) ?? receivedPrompts[0]
            expect(currentTail).not.toContain("Do not execute past requests")
            expect(currentTail).toContain("PARTIAL_CONTEXT")
            expect(currentTail).toContain("PARTIAL_WAKING")
          } else {
            expect(promptCalls).toBe(0)
            expect(yield* Context.get(two, KV.Service).get(pendingKey(session.id))).toBeUndefined()
          }
        }

        // Case 2: User stop during model resolution (after $pending was written, before acp.run)
        // clears $pending so a subsequent turn does not replay the stopped prompt.
        {
          const { project, server } = yield* makeWorld
          let blockResolve = true
          const receivedPrompts: string[] = []
          const resolveStarted = Promise.withResolvers<void>()

          const backend: AcpBackend.Descriptor = {
            id: "test-acp",
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            connect: async (_command, _cwd, client) => ({
              sessionId: "acp-user-stop",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-user-stop",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "NEXT_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }),
          }

          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const srv = yield* server(scope, backend)
          const sessions = Context.get(srv, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "User stop pre-acp test",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(srv, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          yield* PluginHooks.Service.use((hooks) =>
            hooks.register("session", "experimental.model.resolve", (input) =>
              Effect.gen(function* () {
                if (blockResolve) {
                  blockResolve = false
                  resolveStarted.resolve()
                  yield* Effect.never
                }
                return input
              }),
            ),
          ).pipe(Effect.provide(services), Scope.provide(scope))

          yield* sessions.prompt({ sessionID: session.id, text: "STOPPED_PROMPT" })
          yield* Effect.promise(() => resolveStarted.promise)
          expect(yield* Context.get(srv, KV.Service).get(pendingKey(session.id))).toBeDefined()

          yield* sessions.interrupt(session.id)
          yield* sessions.wait(session.id)

          // User stop retired the claim and cleared $pending atomically.
          expect(yield* Context.get(srv, KV.Service).get(pendingKey(session.id))).toBeUndefined()

          yield* sessions.prompt({ sessionID: session.id, text: "NEXT_TURN" })
          yield* sessions.wait(session.id)

          expect(receivedPrompts).toHaveLength(1)
          // NEXT_TURN is the only current prompt; STOPPED_PROMPT is only in prior history if rebuilt.
          const currentTail = receivedPrompts[0]?.split("The new user request follows.").at(-1) ?? receivedPrompts[0]
          expect(currentTail).toContain("NEXT_TURN")
          expect(currentTail).not.toContain("STOPPED_PROMPT")
        }
      }),
    30_000,
  )

  it.live(
    "runs an undispatched ACP turn before a steered manual compaction queued during shutdown",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        let failNextConnect = false
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener(
                "abort",
                () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")),
                { once: true },
              )
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-compact-order",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                receivedPrompts.push(text)
                await client.sessionUpdate({
                  sessionId: "acp-compact-order",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: {
                      type: "text",
                      text: text.includes("summarize the conversation above")
                        ? "COMPACTION_SUMMARY"
                        : `ANSWER_${receivedPrompts.length}`,
                    },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Compaction precedence test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        failNextConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "ORIGINAL_TURN_TWO" })
        yield* Effect.promise(() => connectStarted.promise)

        // Queue a steered manual compaction while turn two is blocked in connect.
        yield* sessionsTwo.compact({ sessionID: session.id })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        // Turn 2 runs first as a real prompt, and manual compaction runs after it on the same peer.
        expect(receivedPrompts).toHaveLength(3)
        expect(receivedPrompts[1]).toContain("ORIGINAL_TURN_TWO")
        expect(receivedPrompts[2]).toContain("summarize the conversation above")
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        const turnTwoIndex = all.findIndex(
          (message) => message.type === "assistant" && JSON.stringify(message.content).includes("ANSWER_2"),
        )
        const compactionIndex = all.findIndex((message) => message.type === "compaction")
        expect(turnTwoIndex).toBeGreaterThan(-1)
        expect(compactionIndex).toBeGreaterThan(turnTwoIndex)
      }),
    30_000,
  )

  it.live(
    "hands off a steered move admitted during recovery so the recovered ACP turn runs in the destination directory",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        const destination = (yield* tmpdirScoped()).path
        let failNextConnect = true
        const connectCwds: string[] = []
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            connectCwds.push(cwd)
            return {
              sessionId: "acp-moved-peer",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-moved-peer",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "MOVED_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Move during recovery test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "MOVE_TURN_PROMPT" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        // Admit the steered move right when inbox.promote runs during recovery preparation
        // (after the outer boundary check saw no control), exercising the exact race window.
        let injectMoveOnPromote = true
        const inboxRace = SessionInbox.node.replace(
          makeGlobalNode({
            service: SessionInbox.Service,
            deps: [Database.node, Bus.node],
            layer: Layer.effect(
              SessionInbox.Service,
              Effect.gen(function* () {
                const real = yield* SessionInbox.Service
                return {
                  ...real,
                  promote: (id, scope, defer, onCommit, options) =>
                    Effect.gen(function* () {
                      if (injectMoveOnPromote && id === session.id) {
                        injectMoveOnPromote = false
                        yield* real
                          .admit({
                            id: SessionMessage.ID.create(),
                            sessionID: session.id,
                            item: SessionInbox.Item.make({
                              type: "move",
                              payload: {
                                location: { directory: AbsolutePath.make(destination) },
                                projectID: session.projectID,
                              },
                              delivery: "steer",
                            }),
                          })
                          .pipe(Effect.orDie)
                      }
                      return yield* real.promote(id, scope, defer, onCommit, options)
                    }),
                }
              }),
            ).pipe(Layer.provide(SessionInbox.layer)),
          }),
        )
        const two = yield* server(second, backend, [inboxRace])
        const sessionsTwo = Context.get(two, Session.Service)
        const sourceServices = Context.get(two, LocationServiceMap.Service).get(session.location)
        const destServices = Context.get(two, LocationServiceMap.Service).get({
          directory: AbsolutePath.make(destination),
        })
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(sourceServices))
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(destServices))
        yield* registerAcpModel(sourceServices, second)
        yield* registerAcpModel(destServices, second)

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(session.id)

        expect(injectMoveOnPromote).toBe(false)
        expect(connectCwds).toEqual([destination])
        expect(receivedPrompts).toHaveLength(1)
        expect(receivedPrompts[0]).toContain("MOVE_TURN_PROMPT")
      }),
    30_000,
  )

  it.live(
    "retires $pending when releaseOrphanedChildClaims clears a suspended orphan child",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let failNextConnect = true
        const receivedPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failNextConnect) {
              failNextConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-orphan-child",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                receivedPrompts.push(promptText(blocks))
                await client.sessionUpdate({
                  sessionId: "acp-orphan-child",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: "FRESH_OK" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const parent = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Orphan parent",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const child = yield* sessionsOne.create({
          parentID: parent.id,
          title: "Orphan child",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(child.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: child.id, text: "ABANDONED_CHILD_PROMPT" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* Scope.close(first, Exit.void)

        // Delete parent row directly and add 105 bulk suspended orphans + 1 unrelated suspended session
        // to prove subquery cleanup never hits SQLite's bound-variable limit and spares non-orphans.
        const unrelated = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Unrelated suspended session",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        yield* database.db
          .update(SessionTable)
          .set({ time_suspended: Date.now() })
          .where(eq(SessionTable.id, unrelated.id))
          .run()
        const now = Date.now()
        for (let index = 0; index < 105; index++) {
          const orphanID = Session.ID.create()
          yield* database.db
            .insert(SessionTable)
            .values({
              id: orphanID,
              parent_id: parent.id,
              project_id: parent.projectID,
              slug: `bulk-orphan-${index}`,
              directory: project,
              title: `Bulk orphan ${index}`,
              version: "1",
              agent: Agent.ID.make("build"),
              time_created: now,
              time_updated: now,
              time_suspended: now,
              resume_attempts: 0,
            })
            .run()
          yield* database.db
            .insert(KVTable)
            .values({ key: pendingKey(orphanID), value: { firstID: `msg_orphan_${index}` } })
            .run()
        }
        yield* database.db.delete(SessionTable).where(eq(SessionTable.id, parent.id)).run()
        expect(yield* Context.get(one, KV.Service).get(pendingKey(child.id))).toBeDefined()

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(child.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(child.id)
        yield* sessionsTwo.wait(unrelated.id)

        // Boot parked all 106 orphaned children and retired every orphan $pending marker.
        expect(yield* Context.get(two, KV.Service).get(pendingKey(child.id))).toBeUndefined()
        const remainingOrphanMarkers = yield* database.db
          .select({ key: KVTable.key })
          .from(KVTable)
          .all()
        expect(remainingOrphanMarkers.filter((entry) => entry.key.endsWith(":$pending"))).toHaveLength(0)
        expect(receivedPrompts).toHaveLength(0)

        // A later explicit prompt must send only FRESH_PROMPT as current input.
        yield* sessionsTwo.prompt({ sessionID: child.id, text: "FRESH_PROMPT" })
        yield* sessionsTwo.wait(child.id)
        expect(receivedPrompts).toHaveLength(1)
        const currentTail = receivedPrompts[0]?.split("The new user request follows.").at(-1) ?? receivedPrompts[0]
        expect(currentTail).toContain("FRESH_PROMPT")
        expect(currentTail).not.toContain("ABANDONED_CHILD_PROMPT")
      }),
    30_000,
  )

  it.live(
    "settles a deferred manual compaction even when the recovered ACP turn fails",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let connectStep = 0
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            connectStep++
            if (connectStep === 2) {
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            if (connectStep === 3 || connectStep === 4) {
              // Fail BOTH the checkpoint restore attempt and the fresh-peer fallback on server 3
              // so recovered turn 2 genuinely fails with StepFailedError before compaction runs.
              throw new Error("reconnect failed for turn two")
            }
            return {
              sessionId: `acp-compact-fail-${connectStep}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (_blocks, onWritten) => {
                onWritten?.()
                await client.sessionUpdate({
                  sessionId: `acp-compact-fail-${connectStep}`,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: connectStep === 1 ? "TURN_1_OK" : "COMPACTED_AFTER_FAIL" },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Compaction after failed recovery",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        yield* sessionsTwo.prompt({ sessionID: session.id, text: "FAILING_TURN_TWO" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* sessionsTwo.compact({ sessionID: session.id })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)
        // Wait for any successor compaction execution kicked off at failure settlement.
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        const inboxLeft = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(inboxLeft).toHaveLength(0)
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        const failedTurnTwoIndex = all.findIndex(
          (message) =>
            message.type === "assistant" &&
            message.error?.type === "unknown" &&
            message.error.message.includes("reconnect failed for turn two"),
        )
        const compactionIndex = all.findIndex((message) => message.type === "compaction")
        expect(failedTurnTwoIndex).toBeGreaterThan(-1)
        expect(compactionIndex).toBeGreaterThan(failedTurnTwoIndex)
      }),
    30_000,
  )

  it.live(
    "does not retry-loop a failing compaction control when the session directory is missing",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async () => {
            throw new Error("should not connect")
          },
        }

        const scope = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
        const srv = yield* server(scope, backend)
        const sessions = Context.get(srv, Session.Service)
        const bus = Context.get(srv, Bus.Service)
        const session = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Missing directory compaction",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })

        // Point the session at a non-existent directory so execution fails before consuming the control.
        yield* database.db
          .update(SessionTable)
          .set({ directory: path.join(project, "does-not-exist") })
          .where(eq(SessionTable.id, session.id))
          .run()

        let failures = 0
        yield* bus.subscribe(SessionEvent.Execution.Failed).pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.runForEach(() =>
            Effect.sync(() => {
              failures++
            }),
          ),
          Effect.forkIn(scope, { startImmediately: true }),
        )

        yield* sessions.compact({ sessionID: session.id })
        yield* sessions.wait(session.id)
        // Brief pause to confirm no background retry loop fires after the single failure.
        yield* Effect.sleep("200 millis")
        yield* sessions.wait(session.id)
        expect(failures).toBe(1)
        const pendingControls = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(pendingControls).toHaveLength(1)
      }),
    30_000,
  )

  it.live(
    "transfers $pending atomically to a new user steer when an older partial eligible item was requeued",
    () =>
      Effect.gen(function* () {
        const { project, server } = yield* makeWorld
        const receivedPrompts: string[] = []
        const resolveStarted = Promise.withResolvers<void>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client) => ({
            sessionId: "acp-requeue-transfer",
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, onWritten) => {
              onWritten?.()
              receivedPrompts.push(promptText(blocks))
              await client.sessionUpdate({
                sessionId: "acp-requeue-transfer",
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `REPLY_${receivedPrompts.length}` },
                },
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }),
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const wakingA = SessionMessage.ID.create()
        let triggerShutdown: Effect.Effect<void> = Effect.void
        const crashMidBatch = SessionInbox.node.replace(
          makeGlobalNode({
            service: SessionInbox.Service,
            deps: [Database.node, Bus.node],
            layer: Layer.effect(
              SessionInbox.Service,
              Effect.gen(function* () {
                const real = yield* SessionInbox.Service
                return {
                  ...real,
                  promote: (id, scope, defer, onCommit, options) =>
                    real.promote(
                      id,
                      scope,
                      defer,
                      onCommit
                        ? (item, batch) =>
                            item.id === wakingA
                              ? triggerShutdown.pipe(Effect.andThen(Effect.interrupt))
                              : onCommit(item, batch)
                        : undefined,
                      options,
                    ),
                }
              }),
            ).pipe(Layer.provide(SessionInbox.layer)),
          }),
        )
        const one = yield* server(first, backend, [crashMidBatch])
        triggerShutdown = Context.get(one, SessionExecution.Service).beginShutdown ?? Effect.void
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Requeue transfer test",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.synthetic({ sessionID: session.id, text: "LEAD_CONTEXT", resume: false })
        yield* sessionsOne.synthetic({ id: wakingA, sessionID: session.id, text: "REQUEUED_A", result: true })
        yield* sessionsOne.wait(session.id)

        // Requeue A and admit user steer B before server 2 boots.
        const inboxOne = Context.get(one, SessionInbox.Service)
        yield* inboxOne.queue({ id: wakingA, sessionID: session.id })
        const steerB = SessionMessage.ID.create()
        yield* inboxOne.admit({
          id: steerB,
          sessionID: session.id,
          item: SessionInbox.Item.make({ type: "user", payload: { text: "STEER_B" }, delivery: "steer" }),
        })
        yield* Scope.close(first, Exit.void)

        // Server 2 promotes B, transfers $pending atomically to B, and shuts down during B's model resolution.
        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", (input) =>
            Effect.gen(function* () {
              resolveStarted.resolve()
              yield* Effect.never
              return input
            }),
          ),
        ).pipe(Effect.provide(servicesTwo), Scope.provide(second))

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.promise(() => resolveStarted.promise)

        // $pending must now point to STEER_B, not the requeued REQUEUED_A.
        expect(yield* Context.get(two, KV.Service).get(pendingKey(session.id))).toEqual({
          firstID: steerB,
          eligibleID: steerB,
        })
        yield* Scope.close(second, Exit.void)

        // Server 3 recovers STEER_B as current input (exactly once) and then processes REQUEUED_A.
        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        const currentOf = (prompt: string) => prompt.split("The new user request follows.").at(-1) ?? prompt
        const steerBRuns = receivedPrompts.filter((prompt) => currentOf(prompt).includes("STEER_B"))
        expect(steerBRuns).toHaveLength(1)
        expect(currentOf(receivedPrompts[0] ?? "")).toContain("STEER_B")
      }),
    30_000,
  )

  it.live(
    "settles a deferred manual compaction when preparation fails before acp.run",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let failConnect = false
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, signal) => {
            if (failConnect) {
              failConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            return {
              sessionId: "acp-prep-fail",
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                await client.sessionUpdate({
                  sessionId: "acp-prep-fail",
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: {
                      type: "text",
                      text: text.includes("summarize the conversation above") ? "COMPACT_OK" : "TURN_1_OK",
                    },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Prep fail deferred compaction",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        failConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "PREP_FAIL_TURN_TWO" })
        yield* Effect.promise(() => connectStarted.promise)
        yield* sessionsTwo.compact({ sessionID: session.id })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const servicesThree = Context.get(three, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesThree))
        yield* registerAcpModel(servicesThree, third)
        // Fail model resolution ONLY for the recovered primary turn; allow compaction to proceed.
        yield* PluginHooks.Service.use((hooks) =>
          hooks.register("session", "experimental.model.resolve", (input) =>
            input.kind === "primary"
              ? Effect.die(new Error("primary model resolve failed"))
              : Effect.succeed(input),
          ),
        ).pipe(Effect.provide(servicesThree), Scope.provide(third))

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        const inboxLeft = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(inboxLeft).toHaveLength(0)
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        expect(all.some((message) => message.type === "compaction")).toBe(true)
      }),
    30_000,
  )

  it.live(
    "consumes a steered move behind a deferred steered compaction, runs the recovered turn in destination, then settles compaction",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        const destination = (yield* tmpdirScoped()).path
        let failConnect = false
        const connectCwds: string[] = []
        const primaryPrompts: string[] = []
        const connectStarted = Promise.withResolvers<void>()
        const blockConnect = Promise.withResolvers<never>()

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, cwd, client, signal) => {
            if (failConnect) {
              failConnect = false
              connectStarted.resolve()
              signal.addEventListener("abort", () => blockConnect.reject(new Error("ACP agent exited (SIGKILL)")), {
                once: true,
              })
              return await blockConnect.promise
            }
            connectCwds.push(cwd)
            return {
              sessionId: `acp-compact-move-${connectCwds.length}`,
              image: false,
              mcpServers: [],
              closed: new Promise<void>(() => {}),
              prompt: async (blocks, onWritten) => {
                onWritten?.()
                const text = promptText(blocks)
                const isCompaction = text.includes("summarize the conversation above")
                if (!isCompaction) primaryPrompts.push(text)
                await client.sessionUpdate({
                  sessionId: `acp-compact-move-${connectCwds.length}`,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: isCompaction ? "COMPACT_AFTER_MOVE" : `PRIMARY_${primaryPrompts.length}` },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {},
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Compaction then move recovery",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn one" })
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        failConnect = true
        yield* sessionsTwo.prompt({ sessionID: session.id, text: "RECOVER_AFTER_COMPACT_MOVE" })
        yield* Effect.promise(() => connectStarted.promise)

        // Queue [steered compaction, steered move] in that order before shutdown.
        const inboxTwo = Context.get(two, SessionInbox.Service)
        yield* inboxTwo.admitCompaction({
          id: SessionMessage.ID.create(),
          sessionID: session.id,
          delivery: "steer",
        })
        yield* inboxTwo.admit({
          id: SessionMessage.ID.create(),
          sessionID: session.id,
          item: SessionInbox.Item.make({
            type: "move",
            payload: {
              location: { directory: AbsolutePath.make(destination) },
              projectID: session.projectID,
            },
            delivery: "steer",
          }),
        })
        yield* Scope.close(second, Exit.void)

        const third = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(third, Exit.void))
        const three = yield* server(third, backend)
        const sessionsThree = Context.get(three, Session.Service)
        const sourceServices = Context.get(three, LocationServiceMap.Service).get(session.location)
        const destServices = Context.get(three, LocationServiceMap.Service).get({
          directory: AbsolutePath.make(destination),
        })
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(sourceServices))
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(destServices))
        yield* registerAcpModel(sourceServices, third)
        yield* registerAcpModel(destServices, third)

        yield* Context.get(three, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsThree.wait(session.id)

        // Move was consumed first, recovered turn ran once in destination, and compaction settled.
        expect(connectCwds).toEqual([project, destination])
        expect(primaryPrompts).toHaveLength(2)
        expect(primaryPrompts[1]).toContain("RECOVER_AFTER_COMPACT_MOVE")
        const inboxLeft = yield* database.db
          .select({ id: SessionInboxTable.id })
          .from(SessionInboxTable)
          .where(eq(SessionInboxTable.session_id, session.id))
          .all()
        expect(inboxLeft).toHaveLength(0)
        const all = yield* sessionsThree.messages({ sessionID: session.id, order: "asc", limit: 20 })
        expect(all.some((message) => message.type === "compaction")).toBe(true)
      }),
    30_000,
  )

  it.live(
    "aborts before durable cutoff when shutdown starts during preparePeer, preserving checkpoint and pending marker",
    () =>
      Effect.gen(function* () {
        const { database, project, server } = yield* makeWorld
        let connectCalls = 0
        let promptCalls = 0
        const resumedFrom: Array<string | undefined> = []
        const turn2ConnectEntered = Promise.withResolvers<void>()
        const allowTurn2Connect = Promise.withResolvers<void>()
        let closeTurn1Peer = () => {}

        const backend: AcpBackend.Descriptor = {
          id: "test-acp",
          name: "Test ACP",
          providerID: PROVIDER_ID,
          command: ["test-acp"],
          loadTools: async () => unmappedTools,
          resolve: () => ({}),
          connect: async (_command, _cwd, client, _signal, resume) => {
            connectCalls++
            resumedFrom.push(resume?.sessionId)
            const id = resume?.sessionId ?? `acp-peer-${connectCalls}`
            if (connectCalls === 2) {
              turn2ConnectEntered.resolve()
              await allowTurn2Connect.promise
            }
            const peerClosed = Promise.withResolvers<void>()
            if (connectCalls === 1) closeTurn1Peer = () => peerClosed.resolve()
            return {
              sessionId: id,
              image: false,
              mcpServers: [],
              closed: peerClosed.promise,
              prompt: async () => {
                promptCalls++
                client.sessionUpdate({
                  sessionId: id,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: `reply-${promptCalls}` },
                  },
                })
                return { stopReason: "end_turn" }
              },
              cancel: async () => {},
              close: async () => {
                peerClosed.resolve()
              },
            }
          },
        }

        const first = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(first, Exit.void))
        const one = yield* server(first, backend)
        const sessionsOne = Context.get(one, Session.Service)
        const executionOne = Context.get(one, SessionExecution.Service)
        const kvOne = Context.get(one, KV.Service)
        const session = yield* sessionsOne.create({
          location: { directory: AbsolutePath.make(project) },
          title: "Shutdown before cutoff",
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        })
        const servicesOne = Context.get(one, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesOne))
        yield* registerAcpModel(servicesOne, first)

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn 1 ok" })
        yield* sessionsOne.wait(session.id)
        expect(promptCalls).toBe(1)
        const checkpointAfterTurn1 = yield* kvOne.get(mappingKey(session.id, "test-acp"))

        closeTurn1Peer()
        yield* Effect.sleep("20 millis")

        yield* sessionsOne.prompt({ sessionID: session.id, text: "turn 2 must not be lost" })
        yield* Effect.promise(() => turn2ConnectEntered.promise)

        yield* executionOne.beginShutdown ?? Effect.void
        allowTurn2Connect.resolve()
        yield* sessionsOne.wait(session.id)
        yield* Scope.close(first, Exit.void)

        expect(promptCalls).toBe(1)

        const second = yield* Scope.make()
        yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
        const two = yield* server(second, backend)
        const sessionsTwo = Context.get(two, Session.Service)
        const kvTwo = Context.get(two, KV.Service)
        const servicesTwo = Context.get(two, LocationServiceMap.Service).get(session.location)
        yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesTwo))
        yield* registerAcpModel(servicesTwo, second)

        expect(yield* kvTwo.get(pendingKey(session.id))).toBeDefined()
        expect(yield* kvTwo.get(mappingKey(session.id, "test-acp"))).toEqual(checkpointAfterTurn1)
        const msgsBeforeRestart = yield* sessionsTwo.context(session.id)
        expect(msgsBeforeRestart.at(-1)?.type).toBe("user")

        yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
        yield* Effect.yieldNow
        yield* sessionsTwo.wait(session.id)

        expect(promptCalls).toBe(2)
        expect(resumedFrom.at(-1)).toBe("acp-peer-1")
        const suspended = (
          yield* database.db
            .select({ suspended: SessionTable.time_suspended })
            .from(SessionTable)
            .where(eq(SessionTable.id, session.id))
            .get()
        )?.suspended
        expect(suspended).toBeNull()
      }),
    30_000,
  )
})
