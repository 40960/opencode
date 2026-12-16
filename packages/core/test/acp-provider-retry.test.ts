import { describe, expect } from "bun:test"
import { eq } from "drizzle-orm"
import path from "path"
import { writeFileSync } from "node:fs"
import { Context, Effect, Exit, Fiber, Layer, Schema, Scope, Stream } from "effect"
import type { ChildProcess } from "effect/process"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { KV } from "@opencode/core/kv"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import { Model } from "@opencode/core/model"
import { Permission } from "@opencode/core/permission"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { Provider } from "@opencode/core/provider"
import { AbsolutePath, RelativePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { SessionTable } from "@opencode/core/session/sql"
import { Shell } from "@opencode/core/shell"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { recordingEnvironmentLayer } from "./fixture/environment"
import { git, initGit } from "./fixture/git"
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
        info: { id: PROVIDER_ID, name: "Test ACP", activation: "enabled", package: "" },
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
  const server = (scope: Scope.Scope, backend: AcpBackend.Descriptor) =>
    Layer.buildWithScope(
      AppNodeBuilder.build(
        LayerNode.group([
          Bus.node,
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
          Flag.node.replace(Flag.testLayer([], { overrides: "acp_mid_turn_steer" })),
          Permission.node.replace(permissionLayer()),
          Watcher.node.replace(Watcher.configured({ enabled: false })),
          AcpBackend.node.replace(AcpBackend.layer([backend])),
          offlineModels,
        ],
      ),
      scope,
    )
  return { database: Context.get(database, Database.Service), project, server }
})

describe("ACP provider retry", () => {
  for (const [scenario, title] of [
    ["dirty", "settles a retryable attempt that edits files, then gives the next attempt its own file boundary"],
    ["clean", "reuses the clean assistant and restores the post-backoff tree"],
    ["cancel", "settles the clean assistant when interrupted during backoff"],
    ["shutdown", "settles the clean assistant on restart without replaying its prompt"],
    ["no-snapshot", "starts a fresh assistant when file ownership could not be checked"],
    ["steer", "steers the switched account while its retry prompt is in flight"],
    ["exhausted", "settles the last quota failure after two retries"],
  ] as const)
    it.live(
      title,
      () =>
        Effect.gen(function* () {
          const { database, project, server } = yield* makeWorld
          let active = "a"
          const file = path.join(project, "first.txt")
          const manual = path.join(project, "manual.txt")
          const last = path.join(project, "last.txt")
          const cancel = scenario === "cancel"
          if (scenario !== "no-snapshot") {
            yield* Effect.promise(async () => {
              await initGit(project)
              for (const entry of [file, manual, last]) await Bun.write(entry, "original")
              await git(project, "add", ".")
              await git(project, "commit", "-m", "initial")
            })
          }
          const connections: string[] = []
          const started = Promise.withResolvers<void>()
          const release = Promise.withResolvers<void>()
          const steered = Promise.withResolvers<{ account: string; text: string }>()
          const calls: Array<{ account: string; text: string }> = []
          const backend: AcpBackend.Descriptor = {
            id: PROVIDER_ID,
            name: "Test ACP",
            providerID: PROVIDER_ID,
            command: ["test-acp"],
            loadTools: async () => unmappedTools,
            resolve: () => ({}),
            resolveAccount: () => ({ key: active, env: { TEST_ACP_ACCOUNT: active } }),
            noticePrefix: "⚠",
            detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
            connect: async (_command, _cwd, client, _signal, _resume, _mcp, env) => {
              const account = env?.TEST_ACP_ACCOUNT ?? "a"
              connections.push(account)
              const sessionId = `peer-${account}`
              return {
                sessionId,
                image: false,
                mcpServers: [],
                closed: new Promise<void>(() => {}),
                steer: async (blocks, written) => {
                  written?.()
                  steered.resolve({ account, text: blocks.map((b) => (b.type === "text" ? b.text : "")).join("") })
                  return { stopReason: "end_turn" as const }
                },
                prompt: async (blocks, written) => {
                  written?.()
                  const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
                  calls.push({ account, text })
                  if (scenario === "dirty" && account === "a") await Bun.write(file, "changed")
                  if ((scenario === "dirty" || scenario === "clean") && account === "b" && calls.length === 2)
                    await Bun.write(last, "retry")
                  if (scenario === "steer" && account === "b") {
                    started.resolve()
                    await release.promise
                  }
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      content: {
                        type: "text",
                        text: scenario === "exhausted" || account === "a" ? "⚠ quota reached" : "answer from b",
                      },
                    },
                  } as never)
                  return { stopReason: "end_turn" as const }
                },
                cancel: async () => {},
                close: async () => {},
              }
            },
          }
          const scope = yield* Scope.make()
          yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
          const one = yield* server(scope, backend)
          const sessions = Context.get(one, Session.Service)
          const session = yield* sessions.create({
            location: { directory: AbsolutePath.make(project) },
            title: "Provider retry",
            agent: Agent.ID.make("build"),
            model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          })
          const services = Context.get(one, LocationServiceMap.Service).get(session.location)
          yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
          yield* registerAcpModel(services, scope)
          const seen: string[] = []
          yield* Effect.gen(function* () {
            const hooks = yield* PluginHooks.Service
            yield* hooks.register("session", "retry", (event) =>
              Effect.sync(() => {
                seen.push(`${event.error.type}:${event.attempt}`)
                if (event.decision.retry) return
                active = event.attempt === 1 ? "b" : "c"
                event.decision = { retry: true, delay: cancel || scenario === "shutdown" ? 60_000 : 0 }
              }),
            )
          }).pipe(Effect.provide(services))
          const bus = Context.get(one, Bus.Service)
          const retryIDs: string[] = []
          // Make a disk edit after the failed attempt captured its end, before the retry can capture its start.
          const isRetry = Schema.is(SessionEvent.RetryScheduled)
          const isFailure = Schema.is(SessionEvent.Step.Failed)
          const unsubscribe = bus.onCommitted((event) => {
            if (event.durable?.aggregateID !== session.id) return
            if (isRetry(event)) {
              retryIDs.push(event.data.assistantMessageID)
              if (scenario === "clean") writeFileSync(last, "user edit")
            }
            if (scenario === "dirty" && isFailure(event) && event.data.error.type === "provider.quota") {
              writeFileSync(last, "user edit")
              writeFileSync(manual, "user edit")
            }
          })
          yield* Effect.addFinalizer(() => Effect.sync(unsubscribe))
          const scheduled =
            cancel || scenario === "shutdown"
              ? yield* bus.subscribe(SessionEvent.RetryScheduled).pipe(
                  Stream.filter((event) => event.data.sessionID === session.id),
                  Stream.runHead,
                  Effect.forkIn(scope, { startImmediately: true }),
                )
              : undefined
          yield* sessions.prompt({ sessionID: session.id, text: "hello" })
          if (scheduled) {
            yield* Fiber.join(scheduled).pipe(Effect.timeout("10 seconds"))
            const waiting = (yield* sessions.context(session.id)).find((message) => message.type === "assistant")!
            expect(waiting.retry?.attempt).toBe(1)
            expect(waiting.time.completed).toBeUndefined()
          }
          if (cancel) yield* sessions.interrupt(session.id)
          if (scenario === "shutdown") {
            const claim = () =>
              database.db
                .select({ suspended: SessionTable.time_suspended })
                .from(SessionTable)
                .where(eq(SessionTable.id, session.id))
                .get()
            yield* Context.get(one, SessionExecution.Service).beginShutdown ?? Effect.void
            yield* Scope.close(scope, Exit.void)
            expect((yield* claim())!.suspended).not.toBeNull()
            yield* Effect.promise(() => Bun.write(file, "offline edit"))
            const second = yield* Scope.make()
            yield* Effect.addFinalizer(() => Scope.close(second, Exit.void))
            const two = yield* server(second, backend)
            const resumed = Context.get(two, Session.Service)
            const location = Context.get(two, LocationServiceMap.Service).get(session.location)
            yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(location))
            yield* registerAcpModel(location, second)
            const before = yield* resumed.context(session.id)
            const pending = before.find((message) => message.type === "assistant")!
            expect(retryIDs).toEqual([pending.id])
            expect(pending.time.completed).toBeUndefined()
            expect(pending.retry).toBeUndefined()
            expect(pending.snapshot?.start).toBeDefined()
            expect(pending.snapshot?.end).toBeUndefined()
            expect(pending.snapshot?.files).toBeUndefined()
            yield* Context.get(two, SessionRestart.Service).resumeSuspendedSessions
            yield* Effect.yieldNow
            yield* resumed.wait(session.id)
            expect((yield* claim())!.suspended).toBeNull()
            expect(calls.map((call) => call.account)).toEqual(["a"])
            const after = yield* resumed.context(session.id)
            expect(after.filter((message) => message.type === "assistant")).toHaveLength(1)
            const completed = after.find((message) => message.type === "assistant")!
            expect(completed.id).toBe(pending.id)
            expect(completed.error?.type).toBe("aborted")
            expect(completed.time.completed).toBeDefined()
            expect(completed.retry).toBeUndefined()
            const messageID = before.find((message) => message.type === "user")!.id
            const result = yield* resumed.revert
              .stage({ sessionID: session.id, messageID, files: true })
              .pipe(Effect.exit)
            expect(Exit.isFailure(result)).toBe(true)
            expect(yield* Effect.promise(() => Bun.file(file).text())).toBe("offline edit")
            yield* resumed.revert.stage({ sessionID: session.id, messageID, files: false })
            expect(yield* Effect.promise(() => Bun.file(file).text())).toBe("offline edit")
            return
          }
          if (scenario === "steer") {
            yield* Effect.gen(function* () {
              yield* Effect.promise(() => started.promise)
              yield* sessions.prompt({ sessionID: session.id, text: "change direction", delivery: "steer" })
              const received = yield* Effect.promise(() => steered.promise)
              expect(received.account).toBe("b")
              expect(received.text).toContain("change direction")
            }).pipe(Effect.timeout("5 seconds"), Effect.ensuring(Effect.sync(() => release.resolve())))
            yield* sessions.wait(session.id)
            return
          }
          yield* sessions.wait(session.id)
          const messages = yield* sessions.context(session.id)
          const assistants = messages.filter((message) => message.type === "assistant")
          const assistant = assistants.at(-1)!
          if (scenario === "exhausted") {
            expect(assistants).toHaveLength(1)
            expect(seen).toEqual(["provider.quota:1", "provider.quota:2"])
            expect(retryIDs).toEqual([assistant.id, assistant.id])
            expect(calls.map((call) => call.account)).toEqual(["a", "b", "c"])
            expect(assistant.error?.type).toBe("provider.quota")
            expect(assistant.time.completed).toBeDefined()
            expect(assistant.retry).toBeUndefined()
            return
          }
          expect(seen).toEqual(["provider.quota:1"])
          const first = messages.find((message) => message.type === "user")!
          if (cancel) {
            expect(calls.map((call) => call.account)).toEqual(["a"])
            expect(assistants).toHaveLength(1)
            expect(retryIDs).toEqual([assistant.id])
            expect(assistant).toMatchObject({ error: { type: "aborted" }, finish: "error" })
            expect(assistant.time.completed).toBeDefined()
            expect(assistant.retry).toBeUndefined()
            return
          }
          expect(assistant.error).toBeUndefined()
          expect(assistant.time.completed).toBeDefined()
          expect(assistant.retry).toBeUndefined()
          expect(calls.map((call) => call.account)).toEqual(["a", "b"])
          expect(calls[1]?.text).toContain("hello")
          expect(JSON.stringify(assistant)).toContain("answer from b")
          if (scenario === "clean") {
            expect(assistants).toHaveLength(1)
            expect(retryIDs).toEqual([assistant.id])
            expect(assistant.snapshot?.files).toEqual([RelativePath.make("last.txt")])
            yield* sessions.revert.stage({ sessionID: session.id, messageID: first.id, files: true })
            expect(yield* Effect.promise(() => Bun.file(last).text())).toBe("user edit")
            return
          }
          expect(assistants).toHaveLength(2)
          expect(retryIDs).toEqual([])
          const failed = assistants[0]!
          expect(failed.id).not.toBe(assistant.id)
          expect(failed).toMatchObject({ error: { type: "provider.quota" }, finish: "error" })
          expect(failed.time.completed).toBeDefined()
          expect(failed.retry).toBeUndefined()
          if (scenario === "no-snapshot") {
            expect(failed.snapshot).toBeUndefined()
            return
          }
          expect(failed.snapshot?.start).toBeDefined()
          expect(failed.snapshot?.end).toBeDefined()
          expect(failed.snapshot?.files).toEqual([RelativePath.make("first.txt")])
          expect(assistant.snapshot?.start).toBeDefined()
          expect(assistant.snapshot?.start).not.toBe(failed.snapshot?.end)
          expect(assistant.snapshot?.end).toBeDefined()
          expect(assistant.snapshot?.files).toEqual([RelativePath.make("last.txt")])

          yield* sessions.prompt({ sessionID: session.id, text: "follow up" })
          yield* sessions.wait(session.id)
          expect(connections).toEqual(["a", "b"])
          expect(calls.map((call) => call.account)).toEqual(["a", "b", "b"])
          expect(calls[2]!.text).toContain("follow up")
          expect(calls[2]!.text).not.toContain("answer from b")

          // Reverting from the failed assistant retains it and undoes only the retry's edits.
          yield* sessions.revert.stage({ sessionID: session.id, messageID: failed.id, files: true })
          expect(yield* Effect.promise(() => Bun.file(file).text())).toBe("changed")
          expect(yield* Effect.promise(() => Bun.file(last).text())).toBe("user edit")
          expect(yield* Effect.promise(() => Bun.file(manual).text())).toBe("user edit")
          yield* sessions.revert.clear(session.id)
          expect(yield* Effect.promise(() => Bun.file(last).text())).toBe("retry")

          // Reverting to the user prompt restores both attempts without undoing the backoff edits.
          yield* sessions.revert.stage({ sessionID: session.id, messageID: first.id, files: true })
          expect(yield* Effect.promise(() => Bun.file(file).text())).toBe("original")
          expect(yield* Effect.promise(() => Bun.file(last).text())).toBe("user edit")
          expect(yield* Effect.promise(() => Bun.file(manual).text())).toBe("user edit")
        }),
      30_000,
    )
})
