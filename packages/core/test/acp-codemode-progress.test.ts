import { describe, expect } from "bun:test"
import { TestLLM } from "../../ai/test/lib/testing"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Environment } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Flag } from "@opencode/core/flag"
import { Watcher } from "@opencode/core/filesystem/watcher"
import { Instance } from "@opencode/core/instance/service"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { Location } from "@opencode/core/location"
import { McpInstructions } from "@opencode/core/mcp/instructions"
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
import { SessionEvent } from "@opencode/core/session/event"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionStore } from "@opencode/core/session/store"
import { ShellSelect } from "@opencode/core/shell/select"
import { Snapshot } from "@opencode/core/snapshot"
import { Tool } from "@opencode/core/tool"
import { McpTool } from "@opencode/core/tool/mcp"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Effect, Layer, Schema, Stream } from "effect"
import { offlineModels } from "./fixture/models"
import { tmpdirScoped } from "./fixture/tmpdir"
import { testEffect } from "./lib/effect"

const providerID = Provider.ID.make("fake-acp")
const modelID = Model.ID.make("fake-model")
const acpModel = Model.Ref.make({ providerID, id: modelID })
const it = testEffect(Layer.empty)

function withTimeout<T>(promise: Promise<T>, ms: number, label: string): Promise<T> {
  return Promise.race([
    promise,
    new Promise<never>((_, reject) => setTimeout(() => reject(new Error(`Timed out waiting for ${label}`)), ms)),
  ])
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
  return (await response.json()) as {
    readonly result?: {
      readonly tools?: ReadonlyArray<{ readonly name: string; readonly _meta?: Record<string, unknown> }>
      readonly content?: ReadonlyArray<{ readonly type: string; readonly text?: string }>
      readonly isError?: boolean
    }
    readonly error?: { readonly code: number; readonly message: string }
  }
}

const makeRuntime = (directory: string, backend: AcpBackend.Descriptor) => {
  const llm = TestLLM.layer({ fallback: TestLLM.text("Native ok", "native-ok") })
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
        Flag.node,
        Instance.node,
        Job.node,
        KV.node,
        Location.node,
        McpInstructions.node,
        McpTool.node,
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
        Flag.node.replace(Flag.testLayer([], { overrides: "acp_external_sessions,acp_mid_turn_steer" })),
        AcpBackend.node.replace(
          Layer.succeed(AcpBackend.Service, {
            get: (id) => Effect.succeed(id === backend.providerID ? backend : undefined),
            has: (id) => Effect.succeed(id === backend.providerID),
            owns: (id) => Effect.succeed(id === backend.providerID),
            list: () => Effect.succeed([backend]),
            getById: (id) => Effect.succeed(id === backend.id ? backend : undefined),
            account: () => Effect.succeed(undefined),
            persistedAccountKey: () => Effect.succeed(undefined),
            withAccountLock: (_providerID, effect) => effect,
          }),
        ),
        offlineModels,
      ],
    ),
  )
}

describe("ACP Code Mode bridge progress", () => {
  it.live(
    "streams live Code Mode toolCalls progress, preserves it across ACP updates, and forwards changed external tool_call_update content without duplicate re-emission",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dir = (yield* tmpdirScoped()).path
          let releaseStepOne!: () => void
          const stepOneGate = new Promise<void>((resolve) => {
            releaseStepOne = resolve
          })

          let sawRunningToolCalls!: () => void
          const runningToolCallsPromise = new Promise<void>((resolve) => {
            sawRunningToolCalls = resolve
          })
          let sawInProgressWithToolCalls!: (metadata: Record<string, unknown>) => void
          const inProgressWithToolCallsPromise = new Promise<Record<string, unknown>>((resolve) => {
            sawInProgressWithToolCalls = resolve
          })

          const observedProgress: Array<{
            readonly id: string
            readonly metadata: Record<string, unknown>
            readonly beforeExecuteComplete: boolean
          }> = []
          let executeCompleted = false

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
            loadTools: async () => antigravityTools,
            connect: async (_command, _cwd, client, _signal, _resume, mcpServers) => {
              const sessionId = "acp_codemode_1"
              const attached = (mcpServers ?? []) as ReadonlyArray<{
                readonly type?: string
                readonly name: string
                readonly url?: string
                readonly headers?: ReadonlyArray<{ readonly name: string; readonly value: string }>
              }>
              let markClosed!: () => void
              const closed = new Promise<void>((resolve) => {
                markClosed = resolve
              })
              const peer: Peer = {
                sessionId,
                image: false,
                mcpServers: attached.map((server) => server.name),
                closed,
                select: async () => {},
                prompt: async (_blocks, onWrite) => {
                  onWrite?.()
                  const httpServer = attached.find(
                    (
                      server,
                    ): server is {
                      type: "http"
                      name: string
                      url: string
                      headers: { name: string; value: string }[]
                    } => server.type === "http" && typeof server.url === "string" && Array.isArray(server.headers),
                  )
                  if (!httpServer) throw new Error("Expected HTTP bridge server")
                  const listed = await bridgeRpc(httpServer, { jsonrpc: "2.0", id: 1, method: "tools/list" })
                  const executeTool = listed.result?.tools?.find((tool) => tool.name === "execute")
                  expect(executeTool?._meta).toEqual({ "antigravity/alwaysLoad": true })

                  const script = `const first = await tools.demo.step_one({ value: "a" }); return await tools.demo.step_two({ value: first });`
                  const toolCallId = "acp-exec-1"
                  const rawInput = { code: script, toolSummary: "Chain two tools" }
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call",
                      toolCallId,
                      name: `mcp_${httpServer.name}_execute`,
                      title: "Execute",
                      kind: "other",
                      status: "pending",
                      rawInput,
                    },
                  })
                  await client.requestPermission({
                    sessionId,
                    toolCall: {
                      toolCallId,
                      name: `mcp_${httpServer.name}_execute`,
                      title: "Execute",
                      kind: "other",
                      status: "pending",
                      rawInput,
                    },
                    options: [{ optionId: "allow", name: "Allow", kind: "allow_once" }],
                  })

                  const callPromise = bridgeRpc(httpServer, {
                    jsonrpc: "2.0",
                    id: 2,
                    method: "tools/call",
                    params: { name: "execute", arguments: { code: script } },
                  })

                  try {
                    await withTimeout(runningToolCallsPromise, 2_000, "live Code Mode progress")

                    client.sessionUpdate({
                      sessionId,
                      update: {
                        sessionUpdate: "tool_call_update",
                        toolCallId,
                        status: "in_progress",
                      },
                    })
                    const preserved = await withTimeout(
                      inProgressWithToolCallsPromise,
                      2_000,
                      "in_progress update preserving toolCalls",
                    )
                    const runningCall = (preserved.toolCalls as ReadonlyArray<{ tool?: string; status?: string }>)[0]
                    expect(runningCall?.tool).toContain("step_one")
                    expect(runningCall?.status).toBe("running")
                  } finally {
                    releaseStepOne()
                  }

                  const response = await callPromise
                  executeCompleted = true
                  expect(response.result?.isError).not.toBe(true)

                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call_update",
                      toolCallId,
                      status: "completed",
                      content: [
                        {
                          type: "content",
                          content: { type: "text", text: response.result?.content?.[0]?.text ?? "" },
                        },
                      ],
                    },
                  })

                  // Exercise an external MCP tool starting with no content, streaming changed text, then a status-only update.
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call",
                      toolCallId: "ext-mcp-1",
                      name: "call_mcp_tool",
                      title: "External MCP",
                      kind: "other",
                      status: "pending",
                      rawInput: { ServerName: "external", ToolName: "run", Arguments: {} },
                    },
                  })
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call_update",
                      toolCallId: "ext-mcp-1",
                      status: "in_progress",
                      content: [{ type: "content", content: { type: "text", text: "step 1/2" } }],
                    },
                  })
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call_update",
                      toolCallId: "ext-mcp-1",
                      status: "in_progress",
                      content: [{ type: "content", content: { type: "text", text: "step 2/2" } }],
                    },
                  })
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call_update",
                      toolCallId: "ext-mcp-1",
                      status: "in_progress",
                    },
                  })
                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "tool_call_update",
                      toolCallId: "ext-mcp-1",
                      status: "completed",
                      content: [{ type: "content", content: { type: "text", text: "done" } }],
                    },
                  })

                  client.sessionUpdate({
                    sessionId,
                    update: {
                      sessionUpdate: "agent_message_chunk",
                      messageId: "msg_1",
                      content: { type: "text", text: "finished" },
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
          }

          const runtime = makeRuntime(dir, descriptor)
          yield* Effect.gen(function* () {
            const instances = yield* Instance.Service
            const sessions = yield* Session.Service
            const session = yield* sessions.create({
              location: { directory: AbsolutePath.make(dir) },
              title: "Code Mode Progress",
              agent: Agent.ID.make("build"),
              model: acpModel,
            })

            yield* instances.provide(session)(
              Effect.gen(function* () {
                const plugins = yield* Plugin.Service
                yield* plugins.awaitActivation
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

                const tools = yield* Tool.Service
                yield* tools.transform((editor) => {
                  editor.namespace({ name: "demo", description: "Demo tools" })
                  editor.add({
                    name: "step_one",
                    description: "Step one",
                    options: { namespace: "demo", codemode: true },
                    input: Schema.Struct({ value: Schema.String }),
                    output: Schema.String,
                    execute: ({ value }) =>
                      Effect.promise(async () => {
                        await stepOneGate
                        return { output: `${value}->b` }
                      }),
                  })
                  editor.add({
                    name: "step_two",
                    description: "Step two",
                    options: { namespace: "demo", codemode: true },
                    input: Schema.Struct({ value: Schema.String }),
                    output: Schema.String,
                    execute: ({ value }) => Effect.succeed({ output: `${value}->c` }),
                  })
                })

                const bus = yield* Bus.Service
                yield* bus.subscribe([SessionEvent.Tool.Progress]).pipe(
                  Stream.runForEach((event) =>
                    Effect.sync(() => {
                      const metadata = event.data.metadata as Record<string, unknown>
                      observedProgress.push({
                        id: event.data.id,
                        metadata,
                        beforeExecuteComplete: !executeCompleted,
                      })
                      if (!executeCompleted && Array.isArray(metadata.toolCalls) && metadata.toolCalls.length > 0) {
                        sawRunningToolCalls()
                        if (metadata.acpStatus === "in_progress") sawInProgressWithToolCalls(metadata)
                      }
                    }),
                  ),
                  Effect.forkScoped({ startImmediately: true }),
                )
              }),
            )

            yield* sessions.prompt({ sessionID: session.id, text: "run codemode" })
            yield* sessions.wait(session.id)
          }).pipe(Effect.provide(runtime))

          const externalOutputs = observedProgress
            .filter((entry) => entry.metadata.title === "External MCP")
            .map((entry) => entry.metadata.output)
          expect(externalOutputs).toEqual([undefined, "step 1/2", "step 2/2", undefined])
        }),
      ),
  )
})
