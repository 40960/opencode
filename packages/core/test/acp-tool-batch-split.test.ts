import { describe, expect } from "bun:test"
import path from "path"
import { Context, Deferred, Effect, Exit, Layer, Scope } from "effect"
import type { ChildProcess } from "effect/process"
import type { Client, ContentBlock, SessionUpdate } from "@agentclientprotocol/sdk"
import { AI } from "@opencode/ai/effect"
import { TestLLM } from "@opencode/ai/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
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
import { SessionEvent } from "@opencode/core/session/event"
import type { SessionMessage } from "@opencode/core/session/message"
import { AcpBackend, type Peer } from "@opencode/core/session/acp/backend"
import { unmappedTools } from "@opencode/core/session/acp/tool"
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
          Permission.node.replace(permissionLayer()),
          Watcher.node.replace(Watcher.configured({ enabled: false })),
          AcpBackend.node.replace(AcpBackend.layer([backend])),
          offlineModels,
        ],
      ),
      scope,
    )
  return { project, server }
})

type PromptHandler = (context: {
  readonly sessionId: string
  readonly blocks: readonly ContentBlock[]
  readonly emit: (update: SessionUpdate) => void
  readonly callIndex: number
}) => Promise<Awaited<ReturnType<Peer["prompt"]>>>

const runScenario = (
  handler: PromptHandler,
  options?: {
    readonly onConnect?: (resume?: { sessionId: string; legacy?: boolean }) => void
    readonly onCancel?: () => void
  },
) =>
  Effect.gen(function* () {
    const { project, server } = yield* makeWorld
    let connects = 0
    let callIndex = 0
    const backend: AcpBackend.Descriptor = {
      id: PROVIDER_ID,
      name: "Test ACP Split",
      providerID: PROVIDER_ID,
      command: ["test-acp-split"],
      loadTools: async () => unmappedTools,
      resolve: () => ({}),
      connect: async (_command, _cwd, client: Client, _signal, resume) => {
        connects += 1
        options?.onConnect?.(resume)
        const sessionId = resume?.sessionId ?? `peer-split-${connects}`
        const emit = (update: SessionUpdate) => {
          void client.sessionUpdate({ sessionId, update })
        }
        return {
          sessionId,
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          prompt: async (blocks, written) => {
            written?.()
            callIndex += 1
            return handler({ sessionId, blocks, emit, callIndex })
          },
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
      built,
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
  it.live("splits tool1 -> final text into tool-calls and stop assistant messages without double-counting usage", () =>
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
      expect(first!.tokens).toEqual({ input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } })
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

  it.live("splits tool1 -> reasoning -> tool2 -> final text into 3 assistant messages", () =>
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

      expect(assistants).toHaveLength(3)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(toolParts(assistants[0]!)).toHaveLength(1)

      expect(assistants[1]!.finish).toBe("tool-calls")
      expect(reasoningParts(assistants[1]!)).toEqual(["Now check the second file."])
      expect(toolParts(assistants[1]!)).toHaveLength(1)

      expect(assistants[2]!.finish).toBe("stop")
      expect(toolParts(assistants[2]!)).toHaveLength(0)
      expect(textParts(assistants[2]!)).toEqual(["Final summary."])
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

  it.live("keeps reasoning and final text together after tools: tool1 -> reasoning -> final text", () =>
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

      expect(assistants[1]!.finish).toBe("stop")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(reasoningParts(assistants[1]!)).toEqual(["Synthesizing answer."])
      expect(textParts(assistants[1]!)).toEqual(["Final response."])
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
      expect(assistants[0]!.tokens).toEqual({ input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } })
      expect(assistants[0]!.native?.usageReported).toBe(false)
      expect(assistants[1]!.tokens).toEqual({ input: 4200, output: 0, reasoning: 0, cache: { read: 0, write: 0 } })
      expect(assistants[1]!.native?.usageReported).toBe(true)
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
      expect(assistants[0]!.tokens?.input).toBe(0)

      expect(assistants[1]!.finish).toBe("content-filter")
      expect(assistants[1]!.error).toBeDefined()
      expect(toolParts(assistants[1]!)).toHaveLength(0)
      expect(assistants[1]!.tokens?.input).toBe(60)
    }),
  )

  it.live("handles user interruption cleanly after a tool-batch split", () =>
    Effect.gen(function* () {
      const splitStarted = yield* Deferred.make<void>()
      const releasePrompt = yield* Deferred.make<void>()
      const { built, sessions, session } = yield* runScenario(
        async ({ emit }) => {
          emit(toolStart("t1", "Work"))
          emit(toolEnd("t1", "completed", "done"))
          emit(textChunk("Streaming final..."))
          await Effect.runPromise(Deferred.await(releasePrompt))
          return { stopReason: "cancelled" }
        },
        {
          onCancel: () => {
            Effect.runSync(Deferred.succeed(releasePrompt, undefined))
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
          if (startedCount === 2) return Deferred.succeed(splitStarted, undefined).pipe(Effect.asVoid)
        }
        return Effect.void
      })
      yield* Effect.addFinalizer(() => unlisten)

      yield* sessions.prompt({ sessionID: session.id, text: "interrupt me" })
      yield* Deferred.await(splitStarted)
      yield* sessions.interrupt(session.id)
      yield* sessions.wait(session.id).pipe(Effect.ignore)
      const assistants = assistantsOf(yield* sessions.context(session.id))

      expect(assistants).toHaveLength(2)
      expect(assistants[0]!.finish).toBe("tool-calls")
      expect(assistants[0]!.error).toBeUndefined()
      expect(toolParts(assistants[0]!)).toHaveLength(1)

      expect(assistants[1]!.error?.type).toBe("aborted")
      expect(toolParts(assistants[1]!)).toHaveLength(0)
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
