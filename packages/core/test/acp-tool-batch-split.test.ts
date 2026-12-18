import { describe, expect } from "bun:test"
import fs from "node:fs/promises"
import path from "path"
import { Context, Deferred, Effect, Exit, Layer, Schema, Scope } from "effect"
import type { ChildProcess } from "effect/process"
import type { Client, ContentBlock, McpServer, SessionUpdate } from "@agentclientprotocol/sdk"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Flag } from "@opencode/core/flag"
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
import { SessionEvent } from "@opencode/core/session/event"
import type { SessionMessage } from "@opencode/core/session/message"
import { AcpBackend, type Peer } from "@opencode/core/session/acp/backend"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { Shell } from "@opencode/core/shell"
import { Snapshot } from "@opencode/core/snapshot"
import { Tool } from "@opencode/core/tool"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { recordingEnvironmentLayer } from "./fixture/environment"
import { initRepo } from "./fixture/git"
import { tempGlobalLayer } from "./fixture/global"
import { offlineModels } from "./fixture/models"
import { fakeDaemon } from "./fixture/persistent-pty-daemon"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"

const it = testEffect(tempGlobalLayer)

const PROVIDER_ID = Provider.ID.make("test-acp-split")
const MODEL_ID = Model.ID.make("fake-acp-split-model")

const registerAcpModel = (services: ReturnType<LocationServiceMap.Interface["get"]>, scope: Scope.Scope) =>
  Provider.Service.use((providers) =>
    providers.transform((editor) =>
      editor.add({
        info: { id: PROVIDER_ID, name: "Test ACP Split", activation: "enabled", package: "" },
        models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
      }),
    ),
  ).pipe(Effect.provide(services), Scope.provide(scope))

type WorldOptions = {
  readonly git?: boolean
  readonly flagOverrides?: string
  readonly wrapCapture?: (capture: Snapshot.Interface["capture"]) => Snapshot.Interface["capture"]
}

const makeWorld = (options?: WorldOptions) =>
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
    const llm = yield* Layer.build(TestLLM.testLayer({ fallback: TestLLM.text("Done", "done") }))
    const project = (yield* tmpdirScoped()).path
    if (options?.git) yield* Effect.promise(() => initRepo(project))
    const spawns: ChildProcess.Command[] = []
    const wrapCapture = options?.wrapCapture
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
            Permission.node.replace(permissionLayer()),
            ...(wrapCapture
              ? [
                  Snapshot.node.replace(
                    Snapshot.node.mapLayer((base) =>
                      Layer.effect(
                        Snapshot.Service,
                        Effect.map(Snapshot.Service, (snapshot) => ({
                          ...snapshot,
                          capture: wrapCapture(snapshot.capture),
                        })),
                      ).pipe(Layer.provide(base)),
                    ),
                  ),
                ]
              : []),
            Watcher.node.replace(Watcher.configured({ enabled: false })),
            AcpBackend.node.replace(AcpBackend.layer([backend])),
            Flag.node.replace(Flag.testLayer([], { app: { channel: "dev" }, overrides: options?.flagOverrides })),
            offlineModels,
          ],
        ),
        scope,
      )
    return { project, server }
  })

type PromptContext = {
  readonly sessionId: string
  readonly blocks: readonly ContentBlock[]
  readonly emit: (update: SessionUpdate) => void
  readonly callIndex: number
  readonly mcpServers: readonly McpServer[]
}

type PromptHandler = (context: PromptContext) => Promise<Awaited<ReturnType<Peer["prompt"]>>>

type SteerHandler = (context: {
  readonly sessionId: string
  readonly blocks: readonly ContentBlock[]
  readonly emit: (update: SessionUpdate) => void
  readonly steerIndex: number
}) => Promise<Awaited<ReturnType<Peer["prompt"]>>>

const runScenario = (
  handler: PromptHandler,
  options?: WorldOptions & {
    readonly noticePrefix?: string
    readonly detectQuotaBanner?: (text: string) => string | undefined
    readonly steer?: SteerHandler
    readonly onConnect?: (resume?: { sessionId: string; legacy?: boolean }) => void
    readonly onCancel?: () => void
  },
) =>
  Effect.gen(function* () {
    const { project, server } = yield* makeWorld(options)
    let connects = 0
    let callIndex = 0
    let steerIndex = 0
    const backend: AcpBackend.Descriptor = {
      id: PROVIDER_ID,
      name: "Test ACP Split",
      providerID: PROVIDER_ID,
      command: ["test-acp-split"],
      loadTools: async () => unmappedTools,
      resolve: () => ({}),
      ...(options?.noticePrefix ? { noticePrefix: options.noticePrefix } : {}),
      ...(options?.detectQuotaBanner ? { detectQuotaBanner: options.detectQuotaBanner } : {}),
      connect: async (_command, _cwd, client: Client, _signal, resume, mcpServers) => {
        connects += 1
        options?.onConnect?.(resume)
        const sessionId = resume?.sessionId ?? `peer-split-${connects}`
        const servers = mcpServers ?? []
        const emit = (update: SessionUpdate) => {
          void client.sessionUpdate({ sessionId, update })
        }
        return {
          sessionId,
          image: false,
          mcpServers: servers.map((item) => item.name),
          closed: new Promise<void>(() => {}),
          prompt: async (blocks, written) => {
            written?.()
            callIndex += 1
            return handler({ sessionId, blocks, emit, callIndex, mcpServers: servers })
          },
          ...(options?.steer
            ? {
                steer: async (blocks: ContentBlock[], written?: () => void) => {
                  written?.()
                  steerIndex += 1
                  return options.steer!({ sessionId, blocks, emit, steerIndex })
                },
              }
            : {}),
          cancel: async () => {
            options?.onCancel?.()
          },
          close: async () => {},
        }
      },
    }
    const scope = yield* Scope.make()
    yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
    const built = yield* server(scope, backend)
    const sessions = Context.get(built, Session.Service)
    const session = yield* sessions.create({
      location: { directory: AbsolutePath.make(project) },
      title: "ACP Tool Batch Split",
      agent: Agent.ID.make("build"),
      model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
    })
    const services = Context.get(built, LocationServiceMap.Service).get(session.location)
    yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
    yield* registerAcpModel(services, scope)
    return {
      project,
      built,
      services,
      sessions,
      session,
      getConnects: () => connects,
    }
  })

const assistantsOf = (messages: readonly SessionMessage.Info[]) =>
  messages.filter((message): message is SessionMessage.Assistant => message.type === "assistant")

const textParts = (message: SessionMessage.Assistant) =>
  message.content.flatMap((part) => (part.type === "text" ? [part.text] : []))

const reasoningParts = (message: SessionMessage.Assistant) =>
  message.content.flatMap((part) => (part.type === "reasoning" ? [part.text] : []))

const toolParts = (message: SessionMessage.Assistant) =>
  message.content.filter((part) => part.type === "tool")

const textChunk = (text: string, messageId?: string): SessionUpdate =>
  ({
    sessionUpdate: "agent_message_chunk",
    content: { type: "text", text },
    ...(messageId ? { messageId } : {}),
  }) as SessionUpdate

const thoughtChunk = (text: string, messageId?: string): SessionUpdate =>
  ({
    sessionUpdate: "agent_thought_chunk",
    content: { type: "text", text },
    ...(messageId ? { messageId } : {}),
  }) as SessionUpdate

const toolStart = (toolCallId: string, title: string): SessionUpdate =>
  ({
    sessionUpdate: "tool_call",
    toolCallId,
    title,
    status: "in_progress",
    rawInput: { cmd: title },
  }) as SessionUpdate

const toolEnd = (toolCallId: string, status: "completed" | "failed", output = "ok"): SessionUpdate =>
  ({
    sessionUpdate: "tool_call_update",
    toolCallId,
    status,
    rawOutput: output,
  }) as SessionUpdate

describe("ACP tool-batch boundary assistant message splitting", () => {
  it.live("splits tool1 -> final text into tool-calls (without zero tokens) and stop assistant messages", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "List files"))
        emit(toolEnd("t1", "completed", "a.ts\nb.ts"))
        emit(textChunk("Found two files."))
        return {
          stopReason: "end_turn",
          usage: {
            totalTokens: 150,
            inputTokens: 100,
            outputTokens: 50,
          },
        }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "list files" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      const [first, second] = assistants
      expect(first!.finish).toBe("tool-calls")
      expect(first!.time.completed).toBeDefined()
      expect(toolParts(first!)).toHaveLength(1)
      expect(textParts(first!)).toEqual([])
      expect(first!.tokens).toBeUndefined()
      expect(first!.cost).toBeUndefined()
      expect(first!.native?.usageReported).toBe(false)

      expect(second!.finish).toBe("stop")
      expect(second!.time.completed).toBeDefined()
      expect(toolParts(second!)).toHaveLength(0)
      expect(textParts(second!)).toEqual(["Found two files."])
      expect(second!.tokens).toEqual({ input: 100, output: 50, reasoning: 0, cache: { read: 0, write: 0 } })
      expect(second!.native?.usageReported).toBe(true)
    }),
  )

  it.live("keeps consecutive tools in one tool-calls message: tool1 -> tool2 -> final text", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Read a.ts"))
        emit(toolEnd("t1", "completed", "const a = 1"))
        emit(toolStart("t2", "Read b.ts"))
        emit(toolEnd("t2", "completed", "const b = 2"))
        emit(textChunk("Both files read."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "read both" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(2)
      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["Both files read."])
    }),
  )

  it.live("splits tool1 -> reasoning -> tool2 -> final text only when visible final text arrives", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Inspect"))
        emit(toolEnd("t1", "completed", "step 1"))
        emit(thoughtChunk("Now check the second file."))
        emit(toolStart("t2", "Inspect second"))
        emit(toolEnd("t2", "completed", "step 2"))
        emit(textChunk("Final summary."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "inspect" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(reasoningParts(assistants[0]!)).toEqual(["Now check the second file."])
      expect(toolParts(assistants[0]!)).toHaveLength(2)

      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["Final summary."])
    }),
  )

  it.live("splits tool1 -> text -> tool2 -> final text into 3 assistant messages", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Step 1"))
        emit(toolEnd("t1", "completed", "ok1"))
        emit(textChunk("Intermediate update."))
        emit(toolStart("t2", "Step 2"))
        emit(toolEnd("t2", "completed", "ok2"))
        emit(textChunk("All complete."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "two steps" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(3)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(1)

      expect(assistants[1]!.finish).toBe("tool-calls")
      expect(textParts(assistants[1]!)).toEqual(["Intermediate update."])
      expect(toolParts(assistants[1]!)).toHaveLength(1)

      expect(assistants[2]!.finish).toBe("stop")
      expect(toolParts(assistants[2]!)).toHaveLength(0)
      expect(textParts(assistants[2]!)).toEqual(["All complete."])
    }),
  )

  it.live("keeps reasoning on the tool segment and starts a clean final text message: tool1 -> reasoning -> final text", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Check"))
        emit(toolEnd("t1", "completed", "ok"))
        emit(thoughtChunk("Synthesizing answer."))
        emit(textChunk("Final response."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "check" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(1)
      expect(reasoningParts(assistants[0]!)).toEqual(["Synthesizing answer."])

      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["Final response."])
    }),
  )

  it.live("does not split on trailing reasoning-only or whitespace-only chunks so subagent conclusion text is preserved", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit, callIndex }) => {
        if (callIndex === 1) {
          emit(textChunk("Conclusion before tool."))
          emit(toolStart("t1", "Record"))
          emit(toolEnd("t1", "completed", "ok"))
          emit(thoughtChunk("Nothing more to say."))
          return { stopReason: "end_turn" }
        }
        emit(toolStart("t2", "Cleanup"))
        emit(toolEnd("t2", "completed", "ok"))
        emit(textChunk("   \n\t  "))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "subagent work" })
      yield* sessions.wait(session.id)
      const afterTurn1 = assistantsOf(yield* sessions.context(session.id))
      expect(afterTurn1).toHaveLength(1)
      expect(afterTurn1[0]!.finish).toBe("stop")
      expect(textParts(afterTurn1[0]!)).toEqual(["Conclusion before tool."])
      expect(reasoningParts(afterTurn1[0]!)).toEqual(["Nothing more to say."])

      yield* sessions.prompt({ sessionID: session.id, text: "whitespace tail" })
      yield* sessions.wait(session.id)
      const afterTurn2 = assistantsOf(yield* sessions.context(session.id))
      expect(afterTurn2).toHaveLength(2)
      expect(afterTurn2[1]!.finish).toBe("stop")
      expect(toolParts(afterTurn2[1]!)).toHaveLength(1)
    }),
  )

  it.live("does not split a pure text turn without tools", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(thoughtChunk("Thinking."))
        emit(textChunk("Plain answer."))
        return {
          stopReason: "end_turn",
          usage: { totalTokens: 60, inputTokens: 40, outputTokens: 20 },
        }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "hello" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(1)
      expect(assistants[0]!.finish).toBe("stop")
      expect(toolParts(assistants[0]!)).toHaveLength(0)
      expect(reasoningParts(assistants[0]!)).toEqual(["Thinking."])
      expect(textParts(assistants[0]!)).toEqual(["Plain answer."])
      expect(assistants[0]!.tokens?.input).toBe(40)
    }),
  )

  it.live("does not emit an empty trailing message for a tool-only turn", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Run check"))
        emit(toolEnd("t1", "completed", "done"))
        return {
          stopReason: "end_turn",
          usage: { totalTokens: 90, inputTokens: 70, outputTokens: 20 },
        }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "run" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(1)
      expect(assistants[0]!.finish).toBe("stop")
      expect(toolParts(assistants[0]!)).toHaveLength(1)
      expect(assistants[0]!.tokens?.input).toBe(70)
    }),
  )

  it.live("splits cleanly when a failed tool is followed by explanatory text", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Failing tool"))
        emit(toolEnd("t1", "failed", "permission denied"))
        emit(textChunk("The tool failed because of permissions."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "try" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(1)
      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["The tool failed because of permissions."])
    }),
  )

  it.live("waits until all parallel tools settle before splitting on subsequent text", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "First"))
        emit(toolStart("t2", "Second"))
        emit(toolEnd("t1", "completed", "one"))
        emit(textChunk("Still waiting on second."))
        emit(toolEnd("t2", "completed", "two"))
        emit(textChunk("Both finished."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "parallel" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(2)
      expect(textParts(assistants[0]!)).toEqual(["Still waiting on second."])

      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["Both finished."])
    }),
  )

  it.live("routes late tool_call_update for a closed segment without polluting the final text segment", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Fetch"))
        emit(toolEnd("t1", "completed", "first result"))
        emit(textChunk("Clean final reply."))
        emit(toolEnd("t1", "completed", "late duplicate update"))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "fetch" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(1)
      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["Clean final reply."])
    }),
  )

  it.live("preserves occupancy fallback usage once on the final segment when response.usage is absent", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Inspect"))
        emit({ sessionUpdate: "usage_update", used: 4200, size: 128000 } as SessionUpdate)
        emit(toolEnd("t1", "completed", "ok"))
        emit(textChunk("Done with occupancy fallback."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "usage" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.tokens).toBeUndefined()
      expect(assistants[0]!.native?.usageReported).toBe(false)
      expect(assistants[1]!.tokens).toEqual({ input: 4200, output: 0, reasoning: 0, cache: { read: 0, write: 0 } })
      expect(assistants[1]!.native?.usageReported).toBe(true)
    }),
  )

  it.live("does not mask previous turn context occupancy with zero tokens when interrupted after a split", () =>
    Effect.gen(function* () {
      const splitStarted = yield* Deferred.make<void>()
      const releasePrompt = yield* Deferred.make<void>()
      const { built, sessions, session } = yield* runScenario(
        async ({ emit, callIndex }) => {
          if (callIndex === 1) {
            emit(textChunk("First turn answer."))
            return {
              stopReason: "end_turn",
              usage: { totalTokens: 5200, inputTokens: 5000, outputTokens: 200 },
            }
          }
          emit(toolStart("t1", "Work"))
          emit(toolEnd("t1", "completed", "done"))
          emit(textChunk("Streaming second turn..."))
          await Effect.runPromise(Deferred.await(releasePrompt))
          return { stopReason: "cancelled" }
        },
        {
          onCancel: () => {
            Effect.runSync(Deferred.succeed(releasePrompt, undefined))
          },
        },
      )

      yield* sessions.prompt({ sessionID: session.id, text: "turn 1" })
      yield* sessions.wait(session.id)

      const bus = Context.get(built, Bus.Service)
      let turn2Started = 0
      const unlisten = yield* bus.listen((event) => {
        if (
          event.type === SessionEvent.Step.Started.type &&
          (event.data as { readonly sessionID?: string }).sessionID === session.id
        ) {
          turn2Started += 1
          if (turn2Started === 2) return Deferred.succeed(splitStarted, undefined).pipe(Effect.asVoid)
        }
        return Effect.void
      })
      yield* Effect.addFinalizer(() => unlisten)

      yield* sessions.prompt({ sessionID: session.id, text: "turn 2" })
      yield* Deferred.await(splitStarted)
      yield* sessions.interrupt(session.id)
      yield* sessions.wait(session.id).pipe(Effect.ignore)

      const assistants = assistantsOf(yield* sessions.context(session.id))
      expect(assistants).toHaveLength(3)
      expect(assistants[0]!.tokens?.input).toBe(5000)
      expect(assistants[1]!.finish).toBe("tool-calls")
      expect(assistants[1]!.tokens).toBeUndefined()
      expect(assistants[2]!.error?.type).toBe("aborted")
      expect(assistants[2]!.tokens).toBeUndefined()
      const lastWithTokens = assistants.findLast((item) => item.tokens !== undefined)
      expect(lastWithTokens?.id).toBe(assistants[0]!.id)
      expect(lastWithTokens?.tokens?.input).toBe(5000)
    }),
  )

  it.live("handles refusal cleanly after a tool-batch split", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(async ({ emit }) => {
        emit(toolStart("t1", "Check"))
        emit(toolEnd("t1", "completed", "ok"))
        emit(textChunk("Partial before refusal."))
        return {
          stopReason: "refusal",
          usage: { totalTokens: 80, inputTokens: 60, outputTokens: 20 },
        }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "refuse" })
      yield* sessions.wait(session.id).pipe(Effect.ignore)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(assistants[0]!.error).toBeUndefined()
      expect(assistants[0]!.tokens).toBeUndefined()

      expect(assistants[1]!.finish).toBe("content-filter")
      expect(assistants[1]!.error).toBeDefined()
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(assistants[1]!.tokens?.input).toBe(60)
    }),
  )

  it.live("preserves A1 file edits when reverting a subsequent mid-turn steer after a tool-batch split", () =>
    Effect.gen(function* () {
      const splitDone = yield* Deferred.make<void>()
      const releaseTurn = yield* Deferred.make<void>()
      let projectDir = ""
      const { project, built, sessions, session } = yield* runScenario(
        async ({ emit }) => {
          emit(toolStart("t1", "Write file A"))
          await fs.writeFile(path.join(projectDir, "file-a.txt"), "from-tool-1\n")
          emit(toolEnd("t1", "completed", "wrote file-a.txt"))
          emit(textChunk("After tool 1.", "m1"))
          await Effect.runPromise(Deferred.await(releaseTurn))
          return { stopReason: "end_turn" }
        },
        {
          git: true,
          flagOverrides: "acp_mid_turn_steer,acp_tool_batch_split",
          steer: async ({ emit }) => {
            await fs.writeFile(path.join(projectDir, "file-b.txt"), "from-steer-u2\n")
            emit(textChunk("Steer reply.", "m2"))
            Effect.runSync(Deferred.succeed(releaseTurn, undefined))
            return { stopReason: "end_turn" }
          },
        },
      )
      projectDir = project

      const bus = Context.get(built, Bus.Service)
      let startedCount = 0
      const unlisten = yield* bus.listen((event) => {
        if (
          event.type === SessionEvent.Step.Started.type &&
          (event.data as { readonly sessionID?: string }).sessionID === session.id
        ) {
          startedCount += 1
          if (startedCount === 2) return Deferred.succeed(splitDone, undefined).pipe(Effect.asVoid)
        }
        return Effect.void
      })
      yield* Effect.addFinalizer(() => unlisten)

      yield* sessions.prompt({ sessionID: session.id, text: "create file a" })
      yield* Deferred.await(splitDone)
      yield* sessions.prompt({ sessionID: session.id, text: "create file b", delivery: "steer" })
      yield* sessions.wait(session.id)

      expect(yield* Effect.promise(() => fs.readFile(path.join(project, "file-a.txt"), "utf8"))).toBe("from-tool-1\n")
      expect(yield* Effect.promise(() => fs.readFile(path.join(project, "file-b.txt"), "utf8"))).toBe("from-steer-u2\n")

      const messages = yield* sessions.context(session.id)
      const u2 = messages.find((message) => message.type === "user" && message.text === "create file b")
      expect(u2).toBeDefined()

      yield* sessions.revert.stage({ sessionID: session.id, messageID: u2!.id, files: true })
      yield* sessions.revert.commit(session.id)

      expect(yield* Effect.promise(() => fs.readFile(path.join(project, "file-a.txt"), "utf8"))).toBe("from-tool-1\n")
      const fileBStat = yield* Effect.promise(() =>
        fs.stat(path.join(project, "file-b.txt")).then(
          () => "exists",
          (error: { code?: string }) => error.code ?? "missing",
        ),
      )
      expect(fileBStat).toBe("ENOENT")
    }),
  )

  it.live("rejects cross-steer late messageId from prior RPC and does not reuse checkpoint", () =>
    Effect.gen(function* () {
      const splitDone = yield* Deferred.make<void>()
      const releaseP1 = yield* Deferred.make<void>()
      const p2Done = yield* Deferred.make<void>()
      const seenPrompts: string[] = []
      const { built, sessions, session, getConnects } = yield* runScenario(
        async ({ emit, blocks, callIndex }) => {
          seenPrompts.push(blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n"))
          if (callIndex === 1) {
            emit(textChunk("Pre-tool.", "m1"))
            emit(toolStart("t1", "Inspect"))
            emit(toolEnd("t1", "completed", "ok"))
            emit(textChunk("Post-tool.", "m2"))
            await Effect.runPromise(Deferred.await(releaseP1))
            await Effect.runPromise(Deferred.await(p2Done))
            return { stopReason: "end_turn" }
          }
          emit(textChunk("Turn 2 reply."))
          return { stopReason: "end_turn" }
        },
        {
          flagOverrides: "acp_mid_turn_steer,acp_tool_batch_split",
          steer: async ({ emit }) => {
            emit(textChunk("Steer reply.", "m3"))
            // Late chunk carrying RPC #1's pre-tool messageId arrives after steer rollover to A3.
            emit(textChunk("late-from-rpc1", "m1"))
            Effect.runSync(Deferred.succeed(releaseP1, undefined))
            Effect.runSync(Deferred.succeed(p2Done, undefined))
            return { stopReason: "end_turn" }
          },
        },
      )

      const bus = Context.get(built, Bus.Service)
      let startedCount = 0
      const unlisten = yield* bus.listen((event) => {
        if (
          event.type === SessionEvent.Step.Started.type &&
          (event.data as { readonly sessionID?: string }).sessionID === session.id
        ) {
          startedCount += 1
          if (startedCount === 2) return Deferred.succeed(splitDone, undefined).pipe(Effect.asVoid)
        }
        return Effect.void
      })
      yield* Effect.addFinalizer(() => unlisten)

      yield* sessions.prompt({ sessionID: session.id, text: "first turn" })
      yield* Deferred.await(splitDone)
      yield* sessions.prompt({ sessionID: session.id, text: "mid-turn steer", delivery: "steer" })
      yield* sessions.wait(session.id)

      const afterTurn1 = assistantsOf(yield* sessions.context(session.id))
      const steerReply = afterTurn1.at(-1)
      expect(textParts(steerReply!)).toEqual(["Steer reply."])
      expect(textParts(steerReply!).join("")).not.toContain("late-from-rpc1")

      yield* sessions.prompt({ sessionID: session.id, text: "next turn" })
      yield* sessions.wait(session.id)
      // orderReconcilable=false prevented checkpoint reuse, so turn 2 rebuilt the peer from history.
      expect(getConnects()).toBe(2)
      expect(seenPrompts[1]).toContain("prior OpenCode conversation")
    }),
  )

  it.live("splits after an unmatched HTTP bridge call before subsequent visible text", () =>
    Effect.gen(function* () {
      let bridgeResponse: { status: number; body: unknown } | undefined
      const { services, sessions, session } = yield* runScenario(async ({ emit, mcpServers }) => {
        const httpServer = mcpServers.find((item) => "type" in item && item.type === "http")
        if (httpServer && "type" in httpServer && httpServer.type === "http") {
          const headers = new Headers({ "Content-Type": "application/json" })
          for (const header of httpServer.headers ?? []) headers.set(header.name, header.value)
          const response = await fetch(httpServer.url, {
            method: "POST",
            headers,
            signal: AbortSignal.timeout(3000),
            body: JSON.stringify({
              jsonrpc: "2.0",
              id: 1,
              method: "tools/call",
              params: { name: "bridge_marker", arguments: {} },
            }),
          })
          bridgeResponse = { status: response.status, body: await response.json() }
        }
        emit(textChunk("After unmatched bridge call."))
        return { stopReason: "end_turn" }
      })
      yield* Tool.Service.use((registry) =>
        registry.transform((editor) => {
          editor.add({
            name: "bridge_marker",
            description: "Return the test marker",
            input: Schema.Struct({}),
            options: { codemode: false },
            execute: () => Effect.succeed({ content: "bridge-unmatched" }),
          })
        }),
      ).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "bridge call" })
      yield* sessions.wait(session.id)
      expect(bridgeResponse).toBeDefined()
      expect(bridgeResponse?.status).toBe(200)
      expect(bridgeResponse?.body).toEqual({
        jsonrpc: "2.0",
        id: 1,
        result: { content: [{ type: "text", text: "bridge-unmatched" }] },
      })
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["After unmatched bridge call."])
    }),
  )

  it.live("does not fragment prose on plan updates and does not retry after a plan card hits a quota banner", () =>
    Effect.gen(function* () {
      let promptCalls = 0
      const { services, sessions, session } = yield* runScenario(
        async ({ emit, callIndex }) => {
          promptCalls += 1
          if (callIndex === 1) {
            emit(textChunk("Intro text."))
            emit({
              sessionUpdate: "plan",
              entries: [{ content: "Step 1", status: "in_progress", priority: "medium" }],
            } as SessionUpdate)
            emit(textChunk("Outro text."))
            return { stopReason: "end_turn" }
          }
          emit({
            sessionUpdate: "plan",
            entries: [{ content: "Step 2", status: "in_progress", priority: "medium" }],
          } as SessionUpdate)
          emit(textChunk("⚠ quota reached"))
          return { stopReason: "end_turn" }
        },
        {
          noticePrefix: "⚠",
          detectQuotaBanner: (text) => (/^⚠ quota/m.test(text.trim()) ? text.trim() : undefined),
        },
      )

      const retries: string[] = []
      yield* Effect.gen(function* () {
        const hooks = yield* PluginHooks.Service
        yield* hooks.register("session", "retry", (event) =>
          Effect.sync(() => {
            retries.push(`${event.error.type}:${event.attempt}`)
            event.decision = { retry: true, delay: 0 }
          }),
        )
      }).pipe(Effect.provide(services))

      yield* sessions.prompt({ sessionID: session.id, text: "plan prose" })
      yield* sessions.wait(session.id)
      const afterTurn1 = assistantsOf(yield* sessions.context(session.id))
      expect(afterTurn1).toHaveLength(1)
      expect(textParts(afterTurn1[0]!)).toEqual(["Intro text.", "Outro text."])

      yield* sessions.prompt({ sessionID: session.id, text: "plan then quota" })
      yield* sessions.wait(session.id).pipe(Effect.ignore)
      const afterTurn2 = assistantsOf(yield* sessions.context(session.id))
      expect(afterTurn2).toHaveLength(2)
      // Once a plan card has been emitted, notice buffering is flushed and wrote() is true,
      // so a trailing quota banner neither splits into a fresh notice buffer nor triggers a retry.
      expect(afterTurn2[1]!.finish).toBe("stop")
      expect(toolParts(afterTurn2[1]!)).toHaveLength(1)
      expect(textParts(afterTurn2[1]!)).toEqual(["⚠ quota reached"])
      expect(promptCalls).toBe(2)
      expect(retries).toEqual([])
    }),
  )

  it.live(
    "aborts tool-batch split if a steer promotes while snapshots.capture() is in flight and keeps P1 files on revert",
    () =>
      Effect.gen(function* () {
        const splitCaptureEntered = yield* Deferred.make<void>()
        const releaseSplitCapture = yield* Deferred.make<void>()
        const steerPromoted = yield* Deferred.make<void>()
        const releaseP1 = yield* Deferred.make<void>()
        let captureCount = 0
        let projectDir = ""
        const { project, sessions, session } = yield* runScenario(
          async ({ emit }) => {
            emit(toolStart("t1", "Write b.txt"))
            await fs.writeFile(path.join(projectDir, "b.txt"), "from-p1\n")
            emit(toolEnd("t1", "completed", "wrote b.txt"))
            // Triggers splitToolBatch() which pauses inside snapshots.capture() #2.
            emit(textChunk("After tool 1.", "m1"))
            await Effect.runPromise(Deferred.await(releaseP1))
            return { stopReason: "end_turn" }
          },
          {
            git: true,
            flagOverrides: "acp_mid_turn_steer,acp_tool_batch_split",
            wrapCapture: (baseCapture) => () =>
              Effect.gen(function* () {
                captureCount += 1
                if (captureCount === 2) {
                  yield* Deferred.succeed(splitCaptureEntered, undefined)
                  yield* Deferred.await(releaseSplitCapture)
                }
                return yield* baseCapture()
              }),
            steer: async ({ emit }) => {
              Effect.runSync(Deferred.succeed(steerPromoted, undefined))
              await fs.writeFile(path.join(projectDir, "c.txt"), "from-u2\n")
              emit(textChunk("Steer reply.", "m2"))
              Effect.runSync(Deferred.succeed(releaseP1, undefined))
              return { stopReason: "end_turn" }
            },
          },
        )
        projectDir = project

        yield* sessions.prompt({ sessionID: session.id, text: "write b" })
        yield* Deferred.await(splitCaptureEntered)
        // Promote U2 while splitToolBatch() is paused inside snapshots.capture().
        yield* sessions.prompt({ sessionID: session.id, text: "write c", delivery: "steer" })
        yield* Deferred.await(steerPromoted)
        const duringCapture = yield* sessions.context(session.id)
        const u2 = duringCapture.find((message) => message.type === "user" && message.text === "write c")
        expect(u2).toBeDefined()
        expect(assistantsOf(duringCapture)).toHaveLength(1)
        yield* Deferred.succeed(releaseSplitCapture, undefined)
        yield* sessions.wait(session.id)

        expect(yield* Effect.promise(() => fs.readFile(path.join(project, "b.txt"), "utf8"))).toBe("from-p1\n")
        expect(yield* Effect.promise(() => fs.readFile(path.join(project, "c.txt"), "utf8"))).toBe("from-u2\n")

        const assistants = assistantsOf(yield* sessions.context(session.id))
        expect(assistants).toHaveLength(2)
        expect(assistants[0]?.finish).toBe("stop")
      expect(assistants[0]?.snapshot?.files).toEqual([RelativePath.make("b.txt")])
        expect(textParts(assistants[0]!)).toEqual(["After tool 1."])
      expect(assistants[1]?.snapshot?.files).toEqual([RelativePath.make("c.txt")])
        expect(textParts(assistants[1]!)).toEqual(["Steer reply."])

        yield* sessions.revert.stage({ sessionID: session.id, messageID: u2!.id, files: true })
        yield* sessions.revert.commit(session.id)
        expect(yield* Effect.promise(() => fs.readFile(path.join(project, "b.txt"), "utf8"))).toBe("from-p1\n")
      yield* Effect.promise(async () => {
        await expect(fs.stat(path.join(project, "c.txt"))).rejects.toMatchObject({ code: "ENOENT" })
      })
      }),
  )

  it.live("aborts tool-batch split when boundary snapshot capture returns undefined after a valid startSnapshot", () =>
    Effect.gen(function* () {
      let captureCount = 0
      const { sessions, session } = yield* runScenario(
        async ({ emit }) => {
          emit(toolStart("t1", "Check"))
          emit(toolEnd("t1", "completed", "ok"))
          emit(textChunk("Should stay on prev when boundary snapshot is unavailable."))
          return { stopReason: "end_turn" }
        },
        {
          git: true,
          wrapCapture: (baseCapture) => () =>
            Effect.gen(function* () {
              captureCount += 1
              if (captureCount === 2) return undefined
              return yield* baseCapture()
            }),
        },
      )

      yield* sessions.prompt({ sessionID: session.id, text: "snapshot fails mid-turn" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(1)
      expect(assistants[0]!.finish).toBe("stop")
      expect(assistants[0]!.snapshot?.start).toBeDefined()
      expect(toolParts(assistants[0]!)).toHaveLength(1)
      expect(textParts(assistants[0]!)).toEqual(["Should stay on prev when boundary snapshot is unavailable."])
    }),
  )

  it.live("respects the acp_tool_batch_split feature flag when disabled", () =>
    Effect.gen(function* () {
      const { sessions, session } = yield* runScenario(
        async ({ emit }) => {
          emit(toolStart("t1", "Check"))
          emit(toolEnd("t1", "completed", "ok"))
          emit(textChunk("Single message when flag is off."))
          return { stopReason: "end_turn" }
        },
        { flagOverrides: "-acp_tool_batch_split" },
      )

      yield* sessions.prompt({ sessionID: session.id, text: "flag off" })
      yield* sessions.wait(session.id)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(1)
      expect(assistants[0]!.finish).toBe("stop")
      expect(toolParts(assistants[0]!)).toHaveLength(1)
      expect(textParts(assistants[0]!)).toEqual(["Single message when flag is off."])
    }),
  )

  it.live("preserves checkpoint continuity across turns after tool-batch split (including reused messageId)", () =>
    Effect.gen(function* () {
      const seenPrompts: string[] = []
      const { sessions, session, getConnects } = yield* runScenario(async ({ emit, blocks, callIndex }) => {
        const promptText = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
        seenPrompts.push(promptText)
        if (callIndex === 1) {
          emit(textChunk("Let me check.", "m1"))
          emit(toolStart("t1", "Check"))
          emit(toolEnd("t1", "completed", "ok"))
          emit(textChunk("Turn 1 final.", "m1"))
          return { stopReason: "end_turn" }
        }
        emit(textChunk("Turn 2 reply."))
        return { stopReason: "end_turn" }
      })

      yield* sessions.prompt({ sessionID: session.id, text: "first question" })
      yield* sessions.wait(session.id)

      yield* sessions.prompt({ sessionID: session.id, text: "second question" })
      yield* sessions.wait(session.id)

      expect(getConnects()).toBe(1)
      expect(seenPrompts).toHaveLength(2)
      expect(seenPrompts[1]).not.toContain("prior OpenCode conversation")

      const assistants = assistantsOf(yield* sessions.context(session.id))
      expect(assistants).toHaveLength(3)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(textParts(assistants[0]!)).toEqual(["Let me check."])
      expect(toolParts(assistants[0]!)).toHaveLength(1)

      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(textParts(assistants[1]!)).toEqual(["Turn 1 final."])

      expect(assistants[2]!.finish).toBe("stop")
      expect(toolParts(assistants[2]!)).toHaveLength(0)
      expect(textParts(assistants[2]!)).toEqual(["Turn 2 reply."])
    }),
  )
})
