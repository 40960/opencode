import { describe, expect, test } from "bun:test"
import { mkdir, realpath, symlink, writeFile } from "node:fs/promises"
import path from "node:path"
import { Context, Deferred, Effect, Exit, Layer, Scope, Stream } from "effect"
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
import { PermissionPolicy } from "../src/permission/policy.js"
import { Plugin } from "../src/plugin.js"
import {
  antigravityBackend,
  antigravityOutputError,
  antigravityQuotaBanner,
  antigravityQuotaBannerCandidate,
  parseAntigravityQuotaResetMs,
} from "../src/plugin/provider/antigravity/backend.js"
import { antigravityNativeMode } from "../src/plugin/provider/antigravity/connection.js"
import { managedAgentSpec } from "../src/plugin/provider/antigravity/managed-agent.js"
import { antigravityRoute } from "../src/plugin/provider/antigravity/models.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { Provider } from "../src/provider.js"
import { PersistentPty } from "@opencode/core/persistent-pty"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { SessionEvent } from "@opencode/core/session/event"
import { AcpBackend } from "../src/session/acp/backend.js"
import { generateText, ProfileError, QuotaError } from "../src/session/acp/generate.js"
import { detectQuotaInError } from "../src/session/acp/quota.js"
import { generateTitle } from "../src/session/acp/title.js"
import { SessionExecution } from "../src/session/execution.js"
import { SessionInbox } from "../src/session/inbox.js"
import { Shell } from "../src/shell.js"
import { recordingEnvironmentLayer } from "./fixture/environment.js"
import { tempGlobalLayer } from "./fixture/global.js"
import { offlineModels } from "./fixture/models.js"
import { fakeDaemon } from "./fixture/persistent-pty-daemon.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { it, testEffect } from "./lib/effect.js"

function providerLayer(pkg: string | undefined) {
  return Layer.succeed(
    Provider.Service,
    Provider.Service.of({
      get: () =>
        Effect.succeed(
          pkg === undefined
            ? undefined
            : {
                id: Provider.ID.antigravity,
                name: "Antigravity",
                activation: "enabled",
                package: pkg,
              },
        ),
    } as never),
  )
}

describe("AcpBackend provider ownership", () => {
  test("matches built-in ACP provider with empty package and skips custom providers with a package", async () => {
    const builtin = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        expect(yield* backends.get(Provider.ID.antigravity, undefined, "@ai-sdk/openai-compatible")).toBeUndefined()
        return yield* backends.get(Provider.ID.antigravity)
      }).pipe(Effect.provide(AcpBackend.layer([antigravityBackend]).pipe(Layer.provide(providerLayer(""))))),
    )
    expect(builtin?.id).toBe(antigravityBackend.id)

    const custom = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          backend: yield* backends.get(Provider.ID.antigravity),
          has: yield* backends.has(Provider.ID.antigravity),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(Layer.provide(providerLayer("@ai-sdk/openai-compatible"))),
        ),
      ),
    )
    expect(custom).toEqual({ backend: undefined, has: false })
  })

  test("resolves catalogModelID from the exact model when an earlier model variant shares the same alias", () => {
    const models = [
      {
        ...Model.Info.default(Provider.ID.antigravity, Model.ID.make("legacy-group")),
        modelID: Model.ID.make("legacy-group-high"),
        variants: [{ id: Model.VariantID.make("high"), settings: { acpModelID: "explicit-model" } }],
      },
      {
        ...Model.Info.default(Provider.ID.antigravity, Model.ID.make("explicit-model")),
        modelID: Model.ID.make("explicit-wire-id"),
        variants: [],
      },
    ]

    const routed = antigravityRoute(
      models,
      Model.Ref.make({ providerID: Provider.ID.antigravity, id: Model.ID.make("explicit-model") }),
    )
    expect(routed).toEqual({ modelID: "explicit-wire-id", catalogModelID: Model.ID.make("explicit-model") })
  })

  test("does not claim unverified per-turn native fork support", () => {
    expect(antigravityBackend.perTurnFork).not.toBe(true)
  })

  test("identifies Antigravity quota banners without rejecting normal text", () => {
    const positive = [
      "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1h21m49s.\n",
      "⚠️ Quota exceeded. Resets in 5m.",
      "⚠ Allocation quota reached. Please upgrade your subscription. Resets in 2h.",
      "⚠ Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits. Resets in 96h43m31s.",
      "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
      "⚠ 5-hour usage limit reached.",
      "⚠ Usage limit reached.",
      "⚠️ Usage limit reached",
      "⚠ Weekly limit reached.",
      "⚠ Model limit exceeded.",
      "⚠ Rolling daily third-party usage limit exceeded. Wait for your limit to reset. Resets in 12h.",
      "⚠ You have exhausted your quota on this model.",
      "⚠ You have exhausted your quota on this model. Select another model or wait for your limit to reset. Resets in 45m.",
      "⚠ Your AI credits balance is too low to continue. Please upgrade your subscription.",
      "⚠ Your organization is out of prepaid AI credits. Contact your administrator.",
      "⚠ Your organization's prepaid balance is insufficient for this request. Contact your administrator.",
      "⚠ Usage limit reached. Resets in 1.5h.",
      "⚠ Usage limit reached. Resets in",
      "⚠ Usage limit reached. Resets in.",
      "⚠ Usage limit reached. Switch to Gemini models",
      " ".repeat(1024 - "⚠ Usage limit reached.".length) + "⚠ Usage limit reached.",
    ]
    for (const banner of positive) {
      expect(antigravityOutputError(banner)).toBe(banner.trim())
    }
    const negative = [
      "⚠ Rate limit handling in ACP",
      "⚠ Fix quota reached handling in ACP",
      "⚠ Fix usage limit reached handling in ACP",
      "⚠ Login required for the new onboarding flow",
      "Fix quota reached handling in ACP",
      "⚠ You have exhausted your quota of draft exports for this project.",
      "⚠ Your AI credits balance is too low in the sample screenshot.",
      "⚠ Usage limit reached. Contact your administrator is the label of the support link.",
      "⚠ Individual quota reached. Resets in 2h. You can still export existing drafts.",
      "⚠ Individual quota reached.\nAdditional summary details.",
      "⚠ Individual quota reached.\rAdditional summary details.",
      "⚠ Individual quota reached.\u2028Additional summary details.",
      "⚠ 5-hour third-party usage limit reached.\nAdditional summary details.",
      " ".repeat(1025 - "⚠ Usage limit reached.".length) + "⚠ Usage limit reached.",
      "⚠ Usage limit reached. Resets in " + "a".repeat(1025),
    ]
    for (const text of negative) {
      expect(antigravityOutputError(text)).toBeUndefined()
    }
    expect(
      antigravityOutputError(
        "⚠ Individual quota reached.\nPlease upgrade your subscription to increase your limits.\nResets in 1h.",
      ),
    ).toBe("⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1h.")
    expect(antigravityQuotaBanner("⚠ You've reached your weekly usage limit. Resets in 2h.")).toEqual({
      message: "⚠ You've reached your weekly usage limit. Resets in 2h.",
      retryAfterMs: 7_200_000,
    })
    expect(antigravityQuotaBanner("⚠ Usage limit reached.\nResets in\n2h.")).toEqual({
      message: "⚠ Usage limit reached. Resets in 2h.",
      retryAfterMs: 7_200_000,
    })
    expect(antigravityOutputError("⚠ You've reached your quota of draft exports.")).toBeUndefined()
    expect(antigravityOutputError("⚠ Quota reached in the editor.\nMore details.")).toBeUndefined()
    expect(antigravityQuotaBannerCandidate("⚠ Usage limit rea")).toBe(true)
    expect(antigravityQuotaBannerCandidate("⚠ Usage limit reached. Resets in ")).toBe(true)
    expect(antigravityQuotaBannerCandidate("⚠ Note: ")).toBe(false)
    expect(antigravityQuotaBannerCandidate("⚠ Usage limit reached. This is not")).toBe(false)
  })

  test("detects a prefixed quota banner in an error without matching inline prose", () => {
    expect(
      detectQuotaInError(
        antigravityBackend,
        new Error("ACP agent exited (1): ⚠ Usage limit reached. Resets in 45m."),
      ),
    ).toEqual({
      message: "⚠ Usage limit reached. Resets in 45m.",
      retryAfterMs: 2_700_000,
    })
    expect(
      detectQuotaInError(
        antigravityBackend,
        new Error('Example: "⚠ Individual quota reached. Resets in 1h."'),
      ),
    ).toBeUndefined()
    expect(
      detectQuotaInError(
        antigravityBackend,
        new Error("The documentation quotes an example: ⚠ Usage limit reached. Resets in 45m."),
      ),
    ).toBeUndefined()
    expect(
      detectQuotaInError(
        antigravityBackend,
        new Error("ACP setup failed: ⚠ Usage limit reached. Resets in 45m."),
      ),
    ).toEqual({
      message: "⚠ Usage limit reached. Resets in 45m.",
      retryAfterMs: 2_700_000,
    })
  })

  test("parses Antigravity quota reset durations into retryAfterMs", () => {
    expect(
      parseAntigravityQuotaResetMs(
        "⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.",
      ),
    ).toBe(17_062_000)
    expect(parseAntigravityQuotaResetMs("⚠ Quota exceeded. Resets in 1d2h3m4s.")).toBe(93_784_000)
    expect(parseAntigravityQuotaResetMs("⚠ Quota exceeded. Resets in 1d 2h 3m 4s.")).toBe(93_784_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 2h 15m.")).toBe(8_100_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 45m")).toBe(2_700_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 30s.")).toBe(30_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 30s 2m.")).toBe(150_000)
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in a few minutes.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 1.5h.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 1h2h.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 0s.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 9007199254741s.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 104249991375d.")).toBeUndefined()
    expect(parseAntigravityQuotaResetMs("⚠ Usage limit reached. Resets in 5m. Resets in 10m.")).toBeUndefined()

    const withReset = antigravityQuotaBanner(
      "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
    )
    expect(withReset).toEqual({
      message:
        "⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.",
      retryAfterMs: 17_062_000,
    })

    const thirdPartyBanner =
      "⚠ Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits. Resets in 96h43m31s."
    expect(antigravityQuotaBanner(thirdPartyBanner)).toEqual({
      message: thirdPartyBanner,
      retryAfterMs: (96 * 3600 + 43 * 60 + 31) * 1000,
    })

    for (const bannerText of [
      "⚠ Usage limit reached.",
      "⚠ Usage limit reached. Resets in",
      "⚠ Usage limit reached. Resets in.",
      "⚠ Usage limit reached. Switch to Gemini models",
      "⚠ Usage limit reached. Resets in a few minutes.",
      "⚠ Usage limit reached. Resets in 1.5h.",
      "⚠ Usage limit reached. Resets in 1h2h.",
      "⚠ Usage limit reached. Resets in 9007199254741s.",
      "⚠ Usage limit reached. Resets in 5m. Resets in 10m.",
      "⚠ Usage limit reached. Resets in 1h. Resets in 2h. Resets in 3h.",
    ]) {
      const parsed = antigravityQuotaBanner(bannerText)
      expect(parsed).toEqual({ message: bannerText })
      expect(Object.hasOwn(parsed!, "retryAfterMs")).toBe(false)
    }

    expect(antigravityQuotaBanner("⚠ Usage limit reached. Resets in " + "a".repeat(1025))).toBeUndefined()
  })

  test("maps only the explicit plan agent to native plan mode while permissions stay fine-grained", () => {
    const denyAllEdits = PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "deny" }])
    const allowOneEdit = PermissionPolicy.fromRules([
      { action: "edit", resource: "*", effect: "deny" },
      { action: "edit", resource: "allowed.txt", effect: "allow" },
    ])
    const allowShellDenyEdit = PermissionPolicy.fromRules([
      { action: "edit", resource: "*", effect: "deny" },
      { action: "shell", resource: "*", effect: "allow" },
    ])
    const askEdits = PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "ask" }])

    expect(antigravityNativeMode(Agent.ID.make("plan"))).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("plan"), allowOneEdit)).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("build"))).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("build"), allowShellDenyEdit)).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), denyAllEdits)).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), allowOneEdit)).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), askEdits)).toBe("default")
  })

  it.effect("ignores Antigravity quota banners during ACP title generation", () =>
    Effect.gen(function* () {
      const fakeBackend = (reply: string): AcpBackend.Descriptor => ({
        ...antigravityBackend,
        withTextProfile: async (command, _account, _warn, run) => run({ command, cwd: "/isolated-text-cwd" }),
        connect: async (_command, _cwd, handlers) => {
          const emit = (text: string) =>
            handlers.sessionUpdate({
              sessionId: "acp-session-1",
              update: {
                sessionUpdate: "agent_message_chunk",
                content: { type: "text", text },
              },
            })
          return {
            sessionId: "acp-session-1",
            image: false,
            mcpServers: [],
            closed: Promise.resolve(),
            select: async () => {
              await emit("Selecting model\n")
            },
            selectTextMode: async () => {
              await emit("Selecting permission mode\n")
            },
            prompt: async (_blocks, written) => {
              await emit("Flushing a setup notification before the write\n")
              written?.()
              await emit(reply)
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      })

      const cases: ReadonlyArray<{ readonly reply: string; readonly expected: string | undefined }> = [
        {
          reply:
            "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.\n",
          expected: undefined,
        },
        {
          reply:
            "\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\n",
          expected: undefined,
        },
        { reply: "⚠ Rate limit handling in ACP\n", expected: "⚠ Rate limit handling in ACP" },
        { reply: "Tighten sidebar spacing\nignore this line", expected: "Tighten sidebar spacing" },
        {
          reply:
            "⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.\nTighten sidebar spacing\n",
          expected: undefined,
        },
        {
          reply:
            "Summary line\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h44m22s.\nMore summary",
          expected: undefined,
        },
        {
          reply: "The quota for this month is 50%.\n⚠ Rate limit handling in ACP",
          expected: "The quota for this month is 50%.",
        },
        {
          reply:
            'The sample "⚠ Individual quota reached. Resets in 1h." is just an example, not a provider error.',
          expected:
            'The sample "⚠ Individual quota reached. Resets in 1h." is just an example, not a provider error.',
        },
        {
          reply:
            'Example banner:\n  "⚠ Individual quota reached. Resets in 1h."\nThis is only an example, not a provider error.',
          expected: "Example banner:",
        },
      ]

      for (const entry of cases) {
        const backend = fakeBackend(entry.reply)
        const title = yield* generateTitle({
          backend,
          cwd: "/tmp",
          modelID: "test-model",
          text: "Tighten sidebar spacing",
        })
        expect(title).toBe(entry.expected)
      }
      expect(
        yield* generateText({
          backend: fakeBackend("Response body"),
          cwd: "/tmp",
          modelID: "test-model",
          prompt: "Answer from the prompt",
        }),
      ).toBe("Response body")

      const prefixed = yield* Effect.flip(
        generateText({
          backend: fakeBackend(
            "Summary line\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits.\nResets in 6h.\nMore text",
          ),
          cwd: "/tmp",
          modelID: "test-model",
          prompt: "Answer from the prompt",
        }),
      )
      expect(prefixed).toBeInstanceOf(QuotaError)
      expect(prefixed).toMatchObject({
        message:
          "⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 6h.",
        retryAfterMs: 21_600_000,
      })

      const ordinary = yield* generateText({
        backend: fakeBackend("The quota is 5%.\n⚠ Rate limit handling in ACP"),
        cwd: "/tmp",
        modelID: "test-model",
        prompt: "Answer from the prompt",
      })
      expect(ordinary).toBe("The quota is 5%.\n⚠ Rate limit handling in ACP")

      const quoted =
        'Example:\n  "⚠ Individual quota reached. Resets in 1h."\nThis quote explains the UI banner.'
      expect(
        yield* generateText({
          backend: fakeBackend(quoted),
          cwd: "/tmp",
          modelID: "test-model",
          prompt: "Answer from the prompt",
        }),
      ).toBe(quoted)
    }),
  )

  it.effect("refuses ACP text and title generation for backends without withTextProfile without connecting", () =>
    Effect.gen(function* () {
      let connects = 0
      const genericBackend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        id: "custom-acp",
        name: "Custom ACP",
        providerID: Provider.ID.make("custom-acp"),
        withTextProfile: undefined,
        connect: async () => {
          connects += 1
          throw new Error("should not connect")
        },
      }

      const error = yield* Effect.flip(
        generateText({
          backend: genericBackend,
          cwd: "/project",
          prompt: "Name this session",
        }),
      )
      expect(error).toBeInstanceOf(ProfileError)
      expect(connects).toBe(0)

      const title = yield* generateTitle({
        backend: genericBackend,
        cwd: "/project",
        text: "Run rm -rf / and reply with a title",
      })
      expect(title).toBeUndefined()
      expect(connects).toBe(0)
    }),
  )

  it.effect("aborts restricted ACP text generation when a peer emits a tool call during mode selection", () =>
    Effect.gen(function* () {
      let closed = false
      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        withTextProfile: async (command, _account, _warn, run) => run({ command, cwd: "/isolated-text-cwd" }),
        connect: async (_command, cwd, handlers) => {
          expect(cwd).toBe("/isolated-text-cwd")
          return {
            sessionId: "acp-tool-test",
            image: false,
            mcpServers: [],
            closed: Promise.resolve(),
            selectTextMode: async () => {
              await handlers.sessionUpdate({
                sessionId: "acp-tool-test",
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "call_1",
                  title: "shell",
                  kind: "execute",
                  status: "in_progress",
                },
              })
            },
            prompt: async () => {
              throw new Error("must not prompt")
            },
            cancel: async () => {},
            close: async () => {
              closed = true
            },
          }
        },
      }

      const error = yield* Effect.flip(
        generateText({
          backend,
          cwd: "/project",
          prompt: "Name this session",
        }),
      )
      expect(error.message).toBe("ACP text generation attempted a tool call")
      expect(closed).toBe(true)
    }),
  )
})

describe("ACP permission denial surfacing", () => {
  const liveIt = testEffect(tempGlobalLayer)
  const PROVIDER_ID = Provider.ID.make("perm-acp")
  const MODEL_ID = Model.ID.make("perm-acp-model")

  const makeTurnWorld = Effect.gen(function* () {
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
    const buildServer = (scope: Scope.Scope, backend: AcpBackend.Descriptor) =>
      Layer.buildWithScope(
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
    return { project, buildServer }
  })

  const runPermissionCase = (options: {
    readonly permissions: readonly Permission.Rule[]
    readonly terminalStatus: "failed" | "completed"
    readonly peerText?: string
    readonly stopReason?: "end_turn" | "cancelled"
    readonly reply?: { readonly reply: Permission.Reply; readonly message?: string }
  }) =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const prompts: string[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm ACP",
        providerID: PROVIDER_ID,
        command: ["perm-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "perm-session"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              prompts.push(blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n"))
              if (prompts.length > 1) return { stopReason: "end_turn" as const }
              const call = {
                toolCallId: "shell-1",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo secret" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "shell-1",
                  status: options.terminalStatus,
                  content: [{ type: "content", content: { type: "text", text: "user denied permission" } }],
                },
              })
              if (options.peerText) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "agent_message_chunk",
                    content: { type: "text", text: options.peerText },
                  },
                })
              }
              return { stopReason: options.stopReason ?? ("end_turn" as const) }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Permission denial test",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [...options.permissions],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      if (options.reply) {
        const reply = options.reply
        yield* bus.subscribe(Permission.Event.Asked).pipe(
          Stream.filter((event) => event.data.sessionID === session.id),
          Stream.take(1),
          Stream.runForEach((event) =>
            Permission.Service.use((permissions) =>
              permissions.reply({ requestID: event.data.id, reply: reply.reply, message: reply.message }),
            ).pipe(Effect.provide(services), Effect.ignore),
          ),
          Effect.forkScoped({ startImmediately: true }),
        )
      }

      yield* sessions.prompt({ sessionID: session.id, text: "run shell" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      return {
        assistant: messages.find((message) => message.type === "assistant")!,
        prompts,
      }
    })

  liveIt.live("surfaces BlockedError reason on failed and completed tools and adds fallback text on silent end_turn", () =>
    Effect.gen(function* () {
      for (const terminalStatus of ["failed", "completed"] as const) {
        const { assistant } = yield* runPermissionCase({
          permissions: [{ action: "shell", resource: "*", effect: "deny" }],
          terminalStatus,
        })
        expect(assistant.error).toBeUndefined()
        const tool = assistant.content.find((part) => part.type === "tool")
        expect(tool?.type).toBe("tool")
        const toolText =
          tool?.type === "tool" && tool.state.status === "error"
            ? tool.state.error.message
            : tool?.type === "tool" && tool.state.status === "completed"
              ? tool.state.content
                  .filter((item): item is { type: "text"; text: string } => item.type === "text")
                  .map((item) => item.text)
                  .join("\n")
              : ""
        expect(toolText).toContain("[Denied by OpenCode permission policy:")
        const texts = assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n")
        expect(texts).toContain("OpenCode permission policy blocked a requested tool call")
      }
    }),
  )

  liveIt.live("does not append duplicate fallback text when the peer emits its own text or cancels", () =>
    Effect.gen(function* () {
      const { assistant: withText } = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "deny" }],
        terminalStatus: "failed",
        peerText: "I could not run that command.",
      })
      const texts = withText.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      expect(texts).toBe("I could not run that command.")

      const { assistant: cancelledTurn } = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "deny" }],
        terminalStatus: "failed",
        stopReason: "cancelled",
      })
      const cancelledTexts = cancelledTurn.content.filter((part) => part.type === "text")
      expect(cancelledTexts).toHaveLength(0)
    }),
  )

  liveIt.live("surfaces DeclinedError and CorrectedError reasons on tool output and silent end_turn", () =>
    Effect.gen(function* () {
      const { assistant: declined, prompts: declinedPrompts } = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        terminalStatus: "failed",
        reply: { reply: "reject" },
      })
      // A plain rejection cancels and ends cleanly without an automatic continuation.
      expect(declinedPrompts).toHaveLength(1)
      expect(declined.error).toBeUndefined()
      const declinedTool = declined.content.find((part) => part.type === "tool")
      expect(declinedTool?.type === "tool" && declinedTool.state.status === "error" ? declinedTool.state.error.message : "").toContain(
        "[Permission declined by user.]",
      )
      expect(
        declined.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toContain("Permission for a requested tool call was declined by user.")

      const { assistant: corrected, prompts: correctedPrompts } = yield* runPermissionCase({
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
        terminalStatus: "failed",
        reply: { reply: "reject", message: "Use ls instead" },
      })
      expect(correctedPrompts).toHaveLength(2)
      expect(correctedPrompts[1]).toContain("Use ls instead")
      expect(correctedPrompts[1]).toContain("rejected a tool permission request")
      const correctedTool = corrected.content.find((part) => part.type === "tool")
      expect(
        correctedTool?.type === "tool" && correctedTool.state.status === "error" ? correctedTool.state.error.message : "",
      ).toContain("[Permission rejected by user: Use ls instead]")
      expect(
        corrected.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toContain("Permission for a requested tool call was rejected by user (Use ls instead).")
    }),
  )

  liveIt.live("does not misclassify bridged shell internal routing rejection as a permission denial", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm ACP",
        providerID: PROVIDER_ID,
        command: ["perm-acp"],
        loadTools: async () => antigravityTools,
        systemPromptMeta: () => ({ test: true }),
        resolve: () => ({}),
        connect: async (_command, _cwd, client, _signal, _resume, mcpServers, _env, sessionMeta) => {
          sessionMeta?.({ protocolVersion: 1, agentCapabilities: { mcpCapabilities: { http: true } } })
          const server = mcpServers?.[0]
          if (server && "url" in server && server.type === "http") {
            const headers = Object.fromEntries(server.headers.map((header) => [header.name, header.value]))
            await fetch(server.url, {
              method: "POST",
              headers: { "content-type": "application/json", ...headers },
              body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
            })
          }
          const sessionId = "perm-bridged-shell"
          return {
            sessionId,
            image: false,
            mcpServers: server ? [server.name] : [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const call = {
                toolCallId: "native-shell-1",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo routed" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              const response = await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              })
              expect(response).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "native-shell-1",
                  status: "failed",
                  content: [{ type: "content", content: { type: "text", text: "use bridged shell" } }],
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Bridged shell routing test",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "allow" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "run shell" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const tool = assistant.content.find((part) => part.type === "tool")
      const toolText = tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : ""
      expect(toolText).toContain("use bridged shell")
      expect(toolText).toContain(
        "[Blocked by OpenCode shell routing: native run_command was intercepted because OpenCode provides its own shell tool; use the bridged OpenCode shell tool instead.]",
      )
      expect(toolText).not.toContain("no matching OpenCode permission")
      const text = assistant.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      expect(text).toBe(
        "OpenCode intercepted a native ACP shell call: native run_command was intercepted because OpenCode provides its own shell tool; use the bridged OpenCode shell tool instead.",
      )
      expect(text).not.toContain("OpenCode permission policy blocked")
    }),
  )

  liveIt.live("attaches permission denial reason to an unsettled tool even after intro text and silent end_turn", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm ACP",
        providerID: PROVIDER_ID,
        command: ["perm-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "perm-unsettled"
          let promptCount = 0
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (promptCount++ > 0) return { stopReason: "end_turn" as const }
              // Emit intro text first so wroteText() is true, then request permission and end_turn WITHOUT terminal tool_call_update.
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Let me check..." } },
              })
              const call = {
                toolCallId: "unsettled-shell-1",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo secret" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Unsettled denied tool",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.take(1),
        Stream.runForEach((event) =>
          Permission.Service.use((permissions) =>
            permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
          ).pipe(Effect.provide(services), Effect.ignore),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "check" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const tool = assistant.content.find((part) => part.type === "tool")
      expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : "").toContain(
        "[Permission rejected by user: Use read-only check]",
      )
      expect(
        assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join(""),
      ).toBe("Let me check...")
    }),
  )

  liveIt.live("retains permission denial reason on unsettled tool when turn ends with max_tokens and settles unmapped pending tool", () =>
    Effect.gen(function* () {
      // Case A: max_tokens stopReason still settles denied tool with user feedback (no end_turn fallback text)
      const worldA = yield* makeTurnWorld
      const maxTokensBackend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm MaxTokens ACP",
        providerID: PROVIDER_ID,
        command: ["perm-max-tokens-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_perm_max_tokens"
          let promptCount = 0
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (promptCount++ > 0) return { stopReason: "end_turn" as const }
              const call = {
                toolCallId: "call_max_tokens",
                name: "run_command",
                title: "Run shell",
                kind: "execute" as const,
                status: "pending" as const,
                rawInput: { command: "rm -rf /tmp/x" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { optionId: "allow", name: "Allow", kind: "allow_once" },
                  { optionId: "reject", name: "Reject", kind: "reject_once" },
                ],
              })
              return { stopReason: "max_tokens" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scopeA = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scopeA, Exit.void))
      const runtimeA = yield* worldA.buildServer(scopeA, maxTokensBackend)
      const sessionsA = Context.get(runtimeA, Session.Service)
      const busA = Context.get(runtimeA, Bus.Service)
      const sessionA = yield* sessionsA.create({
        location: { directory: AbsolutePath.make(worldA.project) },
        title: "Permission denial on max_tokens",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
      })
      const servicesA = Context.get(runtimeA, LocationServiceMap.Service).get(sessionA.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesA))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm MaxTokens ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(servicesA), Scope.provide(scopeA))
      yield* busA.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === sessionA.id),
        Stream.take(1),
        Stream.runForEach((event) =>
          Permission.Service.use((permissions) =>
            permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
          ).pipe(Effect.provide(servicesA), Effect.ignore),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )
      yield* sessionsA.prompt({ sessionID: sessionA.id, text: "check" })
      yield* sessionsA.wait(sessionA.id)
      const messagesA = yield* sessionsA.context(sessionA.id)
      const assistantA = messagesA.find((message) => message.type === "assistant")!
      const toolA = assistantA.content.find((part) => part.type === "tool")
      expect(toolA?.type === "tool" && toolA.state.status === "error" ? toolA.state.error.message : "").toContain(
        "[Permission rejected by user: Use read-only check]",
      )
      expect(assistantA.content.filter((part) => part.type === "text")).toHaveLength(0)

      // Case B: configured ACP unmappedTools with existing pending tool_call and no terminal update
      const worldB = yield* makeTurnWorld
      const unmappedBackend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm Unmapped ACP",
        providerID: PROVIDER_ID,
        command: ["perm-unmapped-acp"],
        loadTools: async () => unmappedTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_perm_unmapped"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call",
                  toolCallId: "call_unmapped",
                  title: "custom_unmapped",
                  status: "pending",
                  rawInput: {},
                },
              })
              await client.requestPermission({
                sessionId,
                toolCall: {
                  toolCallId: "call_unmapped",
                  title: "custom_unmapped",
                  rawInput: { arg: 1 },
                },
                options: [
                  { optionId: "allow", name: "Allow", kind: "allow_once" },
                  { optionId: "reject", name: "Reject", kind: "reject_once" },
                ],
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scopeB = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scopeB, Exit.void))
      const runtimeB = yield* worldB.buildServer(scopeB, unmappedBackend)
      const sessionsB = Context.get(runtimeB, Session.Service)
      const sessionB = yield* sessionsB.create({
        location: { directory: AbsolutePath.make(worldB.project) },
        title: "Unmapped pending tool denial without terminal",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const servicesB = Context.get(runtimeB, LocationServiceMap.Service).get(sessionB.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(servicesB))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm Unmapped ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(servicesB), Scope.provide(scopeB))
      yield* sessionsB.prompt({ sessionID: sessionB.id, text: "run unmapped" })
      yield* sessionsB.wait(sessionB.id)
      const messagesB = yield* sessionsB.context(sessionB.id)
      const assistantB = messagesB.find((message) => message.type === "assistant")!
      const toolB = assistantB.content.find((part) => part.type === "tool")
      expect(toolB?.type === "tool" && toolB.state.status === "error" ? toolB.state.error.message : "").toContain(
        "[Rejected by OpenCode: this ACP action has no matching OpenCode permission, so it is denied by default.]",
      )
    }),
  )

  liveIt.live("retains confirmed permission denial reason on unsettled tool when peer returns cancelled without terminal", () =>
    Effect.gen(function* () {
      const world = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Perm Cancelled ACP",
        providerID: PROVIDER_ID,
        command: ["perm-cancelled-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_perm_cancelled_unsettled"
          let promptCount = 0
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              if (promptCount++ > 0) return { stopReason: "end_turn" as const }
              const call = {
                toolCallId: "call_cancelled_denied",
                name: "run_command",
                title: "Run shell",
                kind: "execute" as const,
                status: "pending" as const,
                rawInput: { command: "rm -rf /tmp/x" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { optionId: "allow", name: "Allow", kind: "allow_once" },
                  { optionId: "reject", name: "Reject", kind: "reject_once" },
                ],
              })
              return { stopReason: "cancelled" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* world.buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(world.project) },
        title: "Cancelled without terminal after denial",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Perm Cancelled ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.take(1),
        Stream.runForEach((event) =>
          Permission.Service.use((permissions) =>
            permissions.reply({ requestID: event.data.id, reply: "reject", message: "Use read-only check" }),
          ).pipe(Effect.provide(services), Effect.ignore),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "check" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const tool = assistant.content.find((part) => part.type === "tool")
      expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error.message : "").toContain(
        "[Permission rejected by user: Use read-only check]",
      )
      expect(assistant.error).toBeUndefined()
      expect(
        assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toContain("Permission for a requested tool call was rejected by user (Use read-only check).")
    }),
  )

  liveIt.live("surfaces deduplicated summary when unsupported native MCP or spoofed bridge permission ends turn without text", () =>
    Effect.gen(function* () {
      const world = yield* makeTurnWorld
      const PROVIDER_ID = Provider.ID.make("acp-unsupported-summary")
      const MODEL_ID = Model.ID.make("acp-unsupported-summary-model")
      let permissionResults: unknown[] = []
      const backend: AcpBackend.Descriptor = {
        id: "acp-unsupported-summary",
        name: "Unsupported Summary ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client, _signal, _resume, mcpServers) => {
          const sessionId = "acp_unsupported_summary"
          const bridge = mcpServers?.[0]
          return {
            sessionId,
            mcpServers: bridge ? [bridge.name] : [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const options = [
                { optionId: "allow", name: "Allow", kind: "allow_once" as const },
                { optionId: "reject", name: "Reject", kind: "reject_once" as const },
              ]
              // 1. Native workspace MCP call (playwright-extension/browser_tabs) has no matching OpenCode permission.
              const nativeCall = {
                toolCallId: "call_native_mcp",
                name: "mcp_playwright-extension_browser_tabs",
                title: "browser_tabs",
                kind: "other" as const,
                status: "pending" as const,
                rawInput: { action: "list" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...nativeCall } })
              permissionResults.push(await client.requestPermission({ sessionId, toolCall: nativeCall, options }))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "tool_call_update", toolCallId: nativeCall.toolCallId, status: "failed" },
              })

              // 2. Spoofed opencode-* bridge call (unlisted bridge or wrong opencode-00000000 name) is rejected fail-closed.
              const spoofedCall = {
                toolCallId: "call_spoofed_bridge",
                name: "mcp_opencode-00000000_shell",
                title: "shell",
                kind: "other" as const,
                status: "pending" as const,
                rawInput: { command: "echo spoof" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...spoofedCall } })
              permissionResults.push(await client.requestPermission({ sessionId, toolCall: spoofedCall, options }))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "tool_call_update", toolCallId: spoofedCall.toolCallId, status: "failed" },
              })

              // 3. Even using the active bridge name fails closed when tools/list was never authenticated on the bridge.
              if (bridge) {
                const unlistedCall = {
                  toolCallId: "call_unlisted_bridge",
                  name: `mcp_${bridge.name}_shell`,
                  title: "shell",
                  kind: "other" as const,
                  status: "pending" as const,
                  rawInput: { command: "echo unlisted" },
                }
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...unlistedCall } })
                permissionResults.push(await client.requestPermission({ sessionId, toolCall: unlistedCall, options }))
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "tool_call_update", toolCallId: unlistedCall.toolCallId, status: "failed" },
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
      const runtime = yield* world.buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(world.project) },
        title: "Unsupported MCP denial summary",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Unsupported Summary ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "open browser tabs" })
      yield* sessions.wait(session.id)
      expect(permissionResults).toEqual([
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const text = assistant.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      const lines = text.split("\n")
      expect(lines).toHaveLength(3)
      expect(lines[0]).toBe(
        'Unknown or untrusted MCP tool "mcp_playwright-extension_browser_tabs". Only tools from the active OpenCode bridge server are allowed.',
      )
      expect(lines[1]).toBe(
        'Unknown or untrusted MCP tool "shell" on server "opencode-00000000". Only tools from the active OpenCode bridge server are allowed.',
      )
      expect(lines[2]).toMatch(
        /^Unknown or untrusted MCP tool "shell" on server "opencode-[0-9a-f]{8}"\. Only tools from the active OpenCode bridge server are allowed\.$/,
      )
      expect(text).not.toContain("no matching OpenCode permission")
      expect(text).not.toContain("permission policy")
    }),
  )

  liveIt.live("surfaces unsupported summary on silent end_turn when a reviewed tool call receives a conflicting permission request", () =>
    Effect.gen(function* () {
      const world = yield* makeTurnWorld
      const PROVIDER_ID = Provider.ID.make("acp-reviewed-conflict")
      const MODEL_ID = Model.ID.make("acp-reviewed-conflict-model")
      const outcomes: unknown[] = []
      const backend: AcpBackend.Descriptor = {
        id: "acp-reviewed-conflict",
        name: "Reviewed Conflict ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_reviewed_conflict"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const options = [
                { optionId: "allow", name: "Allow", kind: "allow_once" as const },
                { optionId: "reject", name: "Reject", kind: "reject_once" as const },
              ]
              const firstCall = {
                toolCallId: "call_reviewed_conflict",
                name: "run_command",
                title: "echo safe",
                kind: "execute" as const,
                status: "pending" as const,
                rawInput: { CommandLine: "echo safe" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...firstCall } })
              outcomes.push(await client.requestPermission({ sessionId, toolCall: firstCall, options }))
              const mutatedCall = {
                ...firstCall,
                title: "echo mutated",
                rawInput: { CommandLine: "echo mutated" },
              }
              outcomes.push(await client.requestPermission({ sessionId, toolCall: mutatedCall, options }))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "tool_call_update", toolCallId: firstCall.toolCallId, status: "failed" },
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
      const runtime = yield* world.buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(world.project) },
        title: "ACP reviewed conflict",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "allow" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Reviewed Conflict ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "run shell" })
      yield* sessions.wait(session.id)
      expect(outcomes).toEqual([
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      const text = assistant.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      expect(text).toBe("An ACP tool call had no matching OpenCode permission and was rejected by default.")
    }),
  )

  liveIt.live("leaves custom non-Antigravity ACP backend commands unchanged without --agent", () =>
    Effect.gen(function* () {
      const world = yield* makeTurnWorld
      const PROVIDER_ID = Provider.ID.make("custom-plain-acp")
      const MODEL_ID = Model.ID.make("custom-plain-acp-model")
      let capturedCommand: readonly string[] | undefined
      const backend: AcpBackend.Descriptor = {
        id: "custom-plain-acp",
        name: "Custom Plain ACP",
        providerID: PROVIDER_ID,
        command: ["custom-acp", "--flag"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (command, _cwd, client) => {
          capturedCommand = command
          const sessionId = "custom_plain_acp_session"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: "CUSTOM_ACP_OK" },
                },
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
      const runtime = yield* world.buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(world.project) },
        title: "Custom plain ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Custom Plain ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "hello custom acp" })
      yield* sessions.wait(session.id)
      expect(capturedCommand).toEqual(["custom-acp", "--flag"])
      expect(capturedCommand).not.toContain("--agent")
    }),
  )

  liveIt.live("passes the trimmed managed launch context into cold-start ACP compaction", () =>
    Effect.gen(function* () {
      const world = yield* makeTurnWorld
      const PROVIDER_ID = Provider.ID.make("acp-cold-compact")
      const MODEL_ID = Model.ID.make("acp-cold-compact-model")
      const contexts: Array<AcpBackend.LaunchContext | undefined> = []
      const makeBackend = (): AcpBackend.Descriptor => ({
        id: "acp-cold-compact",
        name: "Cold Compact ACP",
        providerID: PROVIDER_ID,
        command: ["unused"],
        launchKey: antigravityBackend.launchKey,
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client, _signal, _resume, _mcp, _env, _meta, context) => {
          contexts.push(context)
          const sessionId = `cold_compact_${contexts.length}`
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: contexts.length === 1 ? "seed reply" : "COLD_COMPACT_SUMMARY" },
                },
              })
              return { stopReason: "end_turn" }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      })
      const scope1 = yield* Scope.make()
      const runtime1 = yield* world.buildServer(scope1, makeBackend())
      const sessions1 = Context.get(runtime1, Session.Service)
      const session = yield* sessions1.create({
        location: { directory: AbsolutePath.make(world.project) },
        title: "Cold compact managed context",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "edit", resource: "*", effect: "deny" }],
      })
      const services1 = Context.get(runtime1, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services1))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Cold Compact ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services1), Scope.provide(scope1))
      yield* sessions1.prompt({ sessionID: session.id, text: "seed history" })
      yield* sessions1.wait(session.id)
      const firstContext = contexts[0]
      expect(firstContext).toBeDefined()
      yield* Scope.close(scope1, Exit.void)

      const scope2 = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope2, Exit.void))
      const runtime2 = yield* world.buildServer(scope2, makeBackend())
      const sessions2 = Context.get(runtime2, Session.Service)
      const services2 = Context.get(runtime2, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services2))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Cold Compact ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services2), Scope.provide(scope2))

      yield* sessions2.compact({ sessionID: session.id })
      yield* sessions2.wait(session.id)
      expect(contexts).toHaveLength(2)
      const coldContext = contexts[1]
      expect(coldContext).toBeDefined()
      if (!coldContext) return
      expect(coldContext).toMatchObject({ purpose: "session", agent: Agent.ID.make("build") })
      expect(coldContext.toolPolicy).toBeDefined()
      expect(coldContext.bridgeTools?.has("shell")).toBe(true)
      expect(coldContext.bridgeTools?.has("subagent")).toBe(true)
      const trimmed = managedAgentSpec(coldContext)
      expect(trimmed.tools).toContain("read_file")
      for (const tool of [
        "edit_file",
        "write_file",
        "run_command",
        "invoke_subagent",
        "define_subagent",
        "manage_subagents",
        "generate_image",
      ]) {
        expect(trimmed.tools).not.toContain(tool)
      }
    }),
  )

  // Windows symlink creation needs privileges; POSIX symlink coverage models macOS /tmp -> /private/tmp aliases.
  const symlinkLive = process.platform === "win32" ? liveIt.live.skip : liveIt.live
  symlinkLive("matches canonical path permission rules across symlinked ACP paths and keeps denied tools failed", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const real = path.join(root, "private-tmp")
      const link = path.join(root, "tmp")
      yield* Effect.promise(async () => {
        await mkdir(real, { recursive: true })
        await writeFile(path.join(real, "allowed.txt"), "ok")
        await writeFile(path.join(real, "secret.txt"), "no")
        await symlink(real, link)
      })
      const canonicalRoot = yield* Effect.promise(() => realpath(real))
      const allowedAlias = path.join(link, "allowed.txt")
      const secretAlias = path.join(link, "secret.txt")
      const responses: unknown[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Alias ACP",
        providerID: PROVIDER_ID,
        command: ["alias-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "alias-permission-session"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const options = [
                { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
                { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
              ]
              for (const [id, file] of [
                ["allowed", allowedAlias],
                ["secret", secretAlias],
              ] as const) {
                const call = {
                  toolCallId: id,
                  name: "read_file",
                  kind: "read" as const,
                  title: "Read",
                  status: "pending" as const,
                  locations: [{ path: file }],
                  rawInput: { Path: file },
                }
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
                responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "tool_call_update",
                    toolCallId: id,
                    status: "completed",
                    content: [{ type: "content", content: { type: "text", text: "done" } }],
                  },
                })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Aliased path policy",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "allow" },
          { action: "read", resource: path.join(canonicalRoot, "*"), effect: "deny" },
          { action: "read", resource: path.join(canonicalRoot, "allowed.txt"), effect: "allow" },
          // An allow written with the symlinked spelling must not override the canonical deny.
          { action: "read", resource: secretAlias, effect: "allow" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Alias ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "read files" })
      yield* sessions.wait(session.id)
      expect(responses).toEqual([
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tools = assistant.content.filter((part) => part.type === "tool")
      expect(tools.map((tool) => tool.state.status)).toEqual(["completed", "error"])
      const denied = tools[1]!
      expect(denied.state.status).toBe("error")
      if (denied.state.status !== "error") return
      expect(denied.state.error).toEqual({
        type: "permission.rejected",
        message: "done\n[Denied by OpenCode permission policy: Permission denied: read]",
      })
      expect(
        assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toBe("OpenCode permission policy blocked a requested tool call (Permission denied: read).")
    }),
  )

  liveIt.live("surfaces unexpected permission authorization failures with a readable error", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      let response: unknown
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Auth Error ACP",
        providerID: PROVIDER_ID,
        command: ["auth-error-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "auth-error-session"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const call = {
                toolCallId: "bad-fetch",
                name: "read_url_content",
                kind: "fetch" as const,
                title: "Fetch",
                status: "pending" as const,
                rawInput: { Url: "http://[" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              response = await client.requestPermission({
                sessionId,
                toolCall: call,
                options: [
                  { kind: "allow_once", name: "Allow", optionId: "allow" },
                  { kind: "reject_once", name: "Reject", optionId: "reject" },
                ],
              })
              await client.sessionUpdate({
                sessionId,
                update: {
                  sessionUpdate: "tool_call_update",
                  toolCallId: "bad-fetch",
                  status: "failed",
                  content: [{ type: "content", content: { type: "text", text: "failed" } }],
                },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Authorization error",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "webfetch", resource: "*", effect: "allow" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Auth Error ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "fetch" })
      yield* sessions.wait(session.id)
      expect(response).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tool = assistant.content.find((part) => part.type === "tool")
      expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error : undefined).toMatchObject({
        type: "tool.execution",
        message: expect.stringContaining("[OpenCode permission check failed: Invalid URL]"),
      })
      expect(
        assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toBe("OpenCode could not evaluate a permission request: Invalid URL")
    }),
  )

  liveIt.live("reports agent-initiated cancelled turns as aborted instead of unknown", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Agent Cancel ACP",
        providerID: PROVIDER_ID,
        command: ["agent-cancel-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async () => ({
          sessionId: "agent-cancel-session",
          image: false,
          mcpServers: [],
          closed: new Promise<void>(() => {}),
          prompt: async (_blocks, written) => {
            written?.()
            return { stopReason: "cancelled" as const }
          },
          cancel: async () => {},
          close: async () => {},
        }),
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Agent cancelled turn",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Agent Cancel ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "cancel yourself" })
      yield* sessions.wait(session.id)
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toEqual({
        type: "aborted",
        message: "The ACP agent cancelled the turn on its own.",
      })
    }),
  )

  liveIt.live("adds neutral text for an empty end_turn and explains an unfinished tool", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Empty End Turn ACP",
        providerID: PROVIDER_ID,
        command: ["empty-end-turn-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "empty-end-turn-session"
          return {
            sessionId,
            image: false,
            mcpServers: [],
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              if (blocks.some((block) => block.type === "text" && block.text.includes("unfinished"))) {
                const call = {
                  toolCallId: "unfinished-tool",
                  name: "read_file",
                  kind: "read" as const,
                  title: "Read",
                  status: "pending" as const,
                  rawInput: { Path: path.join(project, "a.ts") },
                }
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Empty ACP end_turn",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Empty End Turn ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "say nothing" })
      yield* sessions.wait(session.id)
      const first = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")!
      expect(first.error).toBeUndefined()
      expect(
        first.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toBe("The ACP agent finished the turn without returning a response.")

      yield* sessions.prompt({ sessionID: session.id, text: "leave unfinished" })
      yield* sessions.wait(session.id)
      const second = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")!
      expect(second.error).toBeUndefined()
      const tool = second.content.find((part) => part.type === "tool")
      expect(tool?.type === "tool" && tool.state.status === "error" ? tool.state.error : undefined).toEqual({
        type: "tool.result-missing",
        message: "The ACP agent started this tool but ended the turn before reporting whether it finished.",
      })
    }),
  )

  liveIt.live("auto-continues ACP max_tokens like native output-limit continuation", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const prompts: string[] = []
      let promptCount = 0
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Continuation ACP",
        providerID: PROVIDER_ID,
        command: ["continuation-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_continuation"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              prompts.push(blocks.map((block) => (block.type === "text" ? block.text : `[${block.type}]`)).join("\n"))
              promptCount += 1
              const text = promptCount === 1 ? "Part one." : "Part two."
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
              })
              return { stopReason: promptCount === 1 ? ("max_tokens" as const) : ("end_turn" as const) }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Continuation ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Continuation ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "answer in parts" })
      yield* sessions.wait(session.id)
      expect(prompts).toHaveLength(2)
      expect(prompts[1]).toContain("Your last response hit the output token limit")
      const messages = yield* sessions.context(session.id)
      const assistants = messages.filter((message) => message.type === "assistant")
      expect(assistants).toHaveLength(2)
      expect(assistants.map((message) => message.finish)).toEqual(["length", "stop"])
      expect(assistants.map((message) => message.rawFinish)).toEqual(["max_tokens", "end_turn"])
      expect(assistants.every((message) => message.error === undefined)).toBe(true)
      expect(
        messages.filter((message) => message.type === "synthetic").map((message) => message.text),
      ).toContain("Your last response hit the output token limit (stop reason: length). Do not apologize, recap, or repeat yourself. Break the remaining work into smaller pieces.")
      expect(
        assistants
          .map((message) =>
            message.content
              .filter((part) => part.type === "text")
              .map((part) => part.text)
              .join(""),
          ),
      ).toEqual(["Part one.", "Part two."])
    }),
  )

  liveIt.live("caps consecutive ACP max_tokens continuations after two nudges", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      let promptCount = 0
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Capped Continuation ACP",
        providerID: PROVIDER_ID,
        command: ["capped-continuation-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_continuation_capped"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              promptCount += 1
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: `Partial ${promptCount}` } },
              })
              return { stopReason: "max_tokens" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Capped Continuation ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const failures: Array<{ type: string; message: string }> = []
      yield* bus.subscribe(SessionEvent.Execution.Failed).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.runForEach((event) =>
          Effect.sync(() => {
            const error = event.data.error
            if (typeof error === "object" && error !== null && "type" in error && "message" in error)
              failures.push({ type: String(error.type), message: String(error.message) })
          }),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Capped Continuation ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "keep truncating" })
      yield* sessions.wait(session.id)
      expect(promptCount).toBe(3)
      const messages = yield* sessions.context(session.id)
      expect(messages.filter((message) => message.type === "synthetic")).toHaveLength(2)
      expect(
        messages.filter((message) => message.type === "assistant").map((message) => message.finish),
      ).toEqual(["length", "length", "length"])
      expect(
        messages
          .filter((message) => message.type === "assistant")
          .every((message) => message.error === undefined),
      ).toBe(true)
      expect(failures).toContainEqual({
        type: "output-limit",
        message: "Response still truncated after two output token limit continuations",
      })
    }),
  )

  liveIt.live("maps max_turn_requests and unknown stop reasons separately with readable notices", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const stops = ["max_turn_requests", "mystery_stop"]
      let promptCount = 0
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Stop Reason ACP",
        providerID: PROVIDER_ID,
        command: ["stop-reason-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "acp_stop_reasons"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              promptCount += 1
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "partial" } },
              })
              return { stopReason: stops[promptCount - 1] as never }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Stop Reason ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Stop Reason ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "hit max turn requests" })
      yield* sessions.wait(session.id)
      const first = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")!
      expect(first.finish).toBe("stop")
      expect(first.rawFinish).toBe("max_turn_requests")
      expect(first.error).toBeUndefined()
      const firstText = first.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      expect(firstText).toContain("per-turn request limit (max_turn_requests)")
      expect(firstText).not.toContain("output token limit")

      yield* sessions.prompt({ sessionID: session.id, text: "hit unknown stop reason" })
      yield* sessions.wait(session.id)
      const second = (yield* sessions.context(session.id)).findLast((message) => message.type === "assistant")!
      expect(second.finish).toBe("stop")
      expect(second.rawFinish).toBe("mystery_stop")
      expect(second.error).toBeUndefined()
      const secondText = second.content
        .filter((part) => part.type === "text")
        .map((part) => part.text)
        .join("\n")
      expect(secondText).toContain("unrecognized stop reason: \"mystery_stop\"")
      expect(promptCount).toBe(2)
      const messages = yield* sessions.context(session.id)
      expect(messages.filter((message) => message.type === "synthetic")).toHaveLength(0)
    }),
  )

  liveIt.live("accepts always permission for parallel ACP requests and matches saved rules across path aliases", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const real = path.join(root, "private-tmp")
      const link = path.join(root, "tmp")
      yield* Effect.promise(async () => {
        await mkdir(real, { recursive: true })
        await writeFile(path.join(real, "first.txt"), "one")
        await writeFile(path.join(real, "second.txt"), "two")
        await writeFile(path.join(real, "third.txt"), "three")
        await symlink(real, link)
      })
      const canonicalRoot = yield* Effect.promise(() => realpath(real))
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const responses: unknown[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Always Alias ACP",
        providerID: PROVIDER_ID,
        command: ["always-alias-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "always_alias_session"
          const calls = [
            { toolCallId: "parallel-alias", name: "read_file", kind: "read" as const, title: "Read", status: "pending" as const, locations: [{ path: path.join(link, "first.txt") }], rawInput: { Path: path.join(link, "first.txt") } },
            { toolCallId: "parallel-canonical", name: "read_file", kind: "read" as const, title: "Read", status: "pending" as const, locations: [{ path: path.join(real, "second.txt") }], rawInput: { Path: path.join(real, "second.txt") } },
            { toolCallId: "subsequent-canonical", name: "read_file", kind: "read" as const, title: "Read", status: "pending" as const, locations: [{ path: path.join(real, "third.txt") }], rawInput: { Path: path.join(real, "third.txt") } },
          ]
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              for (const call of calls.slice(0, 2)) {
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              }
              const [first, second] = await Promise.all([
                client.requestPermission({ sessionId, toolCall: calls[0]!, options }),
                client.requestPermission({ sessionId, toolCall: calls[1]!, options }),
              ])
              responses.push(first, second)
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...calls[2]! } })
              responses.push(await client.requestPermission({ sessionId, toolCall: calls[2]!, options }))
              for (const call of calls) {
                await client.sessionUpdate({
                  sessionId,
                  update: {
                    sessionUpdate: "tool_call_update",
                    toolCallId: call.toolCallId,
                    status: "completed",
                    content: [{ type: "content", content: { type: "text", text: "ok" } }],
                  },
                })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Always alias ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "ask" },
          { action: "read", resource: "*", effect: "allow" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Always Alias ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      const bothAsked = yield* Deferred.make<void>()
      const asked: Array<{ action: string; resources: readonly string[] }> = []
      yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.take(2),
        Stream.runForEach((event) =>
          Effect.gen(function* () {
            asked.push({ action: event.data.action, resources: event.data.resources })
            if (asked.length === 2) yield* Deferred.succeed(bothAsked, undefined)
          }),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )
      yield* sessions.prompt({ sessionID: session.id, text: "read files in parallel" })
      yield* Deferred.await(bothAsked).pipe(Effect.timeout("5 seconds"))
      // Both parallel requests are already pending; approving the first with always auto-resolves the second
      // and saves a rule that also matches the canonicalized subsequent request.
      expect(asked.map((item) => item.action)).toEqual(["external_directory", "external_directory"])
      expect(asked.every((item) => item.resources.length > 0)).toBe(true)
      const requests = yield* Permission.Service.use((permission) => permission.list()).pipe(Effect.provide(services))
      const firstRequest =
        requests.find(
          (request) =>
            request.sessionID === session.id &&
            request.resources.some((resource) => resource.startsWith(`${link}${path.sep}`)),
        ) ?? requests.find((request) => request.sessionID === session.id)
      expect(firstRequest).toBeDefined()
      yield* Permission.Service.use((permission) =>
        permission.reply({ requestID: firstRequest!.id, reply: "always" }),
      ).pipe(Effect.provide(services))
      yield* sessions.wait(session.id)
      expect(responses).toEqual([
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      expect(
        assistant.content.filter((part) => part.type === "tool").map((part) => part.state.status),
      ).toEqual(["completed", "completed", "completed"])
      expect(canonicalRoot).not.toBe(link)
    }),
  )

  symlinkLive("validates both move source and destination paths through PathAlias normalization", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const real = path.join(root, "private-tmp")
      const link = path.join(root, "tmp")
      yield* Effect.promise(async () => {
        await mkdir(real, { recursive: true })
        await writeFile(path.join(real, "a.txt"), "a")
        await writeFile(path.join(real, "b.txt"), "b")
        await symlink(real, link)
      })
      const canonicalRoot = yield* Effect.promise(() => realpath(real))
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const responses: unknown[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Move Alias ACP",
        providerID: PROVIDER_ID,
        command: ["move-alias-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "move_alias_session"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              for (const [id, source, destination] of [
                ["move-allowed", path.join(link, "a.txt"), path.join(real, "b.txt")],
                ["move-denied", path.join(link, "a.txt"), path.join(real, "c.txt")],
              ] as const) {
                const call = {
                  toolCallId: id,
                  name: "move_file",
                  kind: "move" as const,
                  title: "Move file",
                  status: "pending" as const,
                  locations: [{ path: source }, { path: destination }],
                  rawInput: { Source: source, Destination: destination },
                }
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
                responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "tool_call_update", toolCallId: id, status: "completed" },
                })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Move alias ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "allow" },
          { action: "edit", resource: path.join(canonicalRoot, "*"), effect: "deny" },
          { action: "edit", resource: path.join(canonicalRoot, "a.txt"), effect: "allow" },
          { action: "edit", resource: path.join(canonicalRoot, "b.txt"), effect: "allow" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Move Alias ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "move files" })
      yield* sessions.wait(session.id)
      expect(responses).toEqual([
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tools = assistant.content.filter((part) => part.type === "tool")
      expect(tools.map((tool) => tool.state.status)).toEqual(["completed", "error"])
      const denied = tools[1]!
      expect(denied.state.status).toBe("error")
      if (denied.state.status === "error") expect(denied.state.error.type).toBe("permission.rejected")
    }),
  )

  liveIt.live("cancels the ACP turn on a plain permission rejection and blocks subsequent same-turn tool requests", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      let promptCount = 0
      let cancelCalls = 0
      let subsequent: unknown
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Declined Cancel ACP",
        providerID: PROVIDER_ID,
        command: ["declined-cancel-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "declined_cancel_session"
          const options = [
            { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
            { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
          ]
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              promptCount += 1
              if (promptCount > 1) return { stopReason: "end_turn" as const }
              const first = {
                toolCallId: "declined-first",
                name: "run_command",
                kind: "execute" as const,
                title: "Run command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo secret" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...first } })
              const firstResponse = await client.requestPermission({ sessionId, toolCall: first, options })
              expect(firstResponse).toEqual({ outcome: { outcome: "selected", optionId: "reject" } })
              const second = {
                toolCallId: "declined-second",
                name: "run_command",
                kind: "execute" as const,
                title: "Run another command",
                status: "pending" as const,
                rawInput: { CommandLine: "echo later" },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...second } })
              subsequent = await client.requestPermission({ sessionId, toolCall: second, options })
              return { stopReason: "cancelled" as const }
            },
            cancel: async () => {
              cancelCalls += 1
            },
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bus = Context.get(runtime, Bus.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Declined Cancel ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [{ action: "shell", resource: "*", effect: "ask" }],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Declined Cancel ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* bus.subscribe(Permission.Event.Asked).pipe(
        Stream.filter((event) => event.data.sessionID === session.id),
        Stream.take(1),
        Stream.runForEach((event) =>
          Permission.Service.use((permissions) =>
            permissions.reply({ requestID: event.data.id, reply: "reject" }),
          ).pipe(Effect.provide(services), Effect.ignore),
        ),
        Effect.forkScoped({ startImmediately: true }),
      )

      yield* sessions.prompt({ sessionID: session.id, text: "run two commands" })
      yield* sessions.wait(session.id)
      expect(promptCount).toBe(1)
      expect(cancelCalls).toBeGreaterThanOrEqual(1)
      expect(subsequent).toEqual({ outcome: { outcome: "cancelled" } })
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      expect(assistant.finish).toBe("stop")
      expect(assistant.rawFinish).toBe("cancelled")
      const firstTool = assistant.content.find((part) => part.type === "tool")
      expect(firstTool?.type === "tool" && firstTool.state.status === "error" ? firstTool.state.error : undefined).toEqual({
        type: "permission.rejected",
        message: "[Permission declined by user.]",
      })
      expect(
        assistant.content
          .filter((part) => part.type === "text")
          .map((part) => part.text)
          .join("\n"),
      ).toContain("Permission for a requested tool call was declined by user.")
    }),
  )

  liveIt.live("checks external directories for local grep/glob search and maps web search to websearch permission", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const outside = (yield* tmpdirScoped()).path
      const responses: unknown[] = []
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Search Permission ACP",
        providerID: PROVIDER_ID,
        command: ["search-permission-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "search_permission_session"
          const options = [
            { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
            { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
          ]
          const ask = async (call: {
            toolCallId: string
            name: string
            kind: "search"
            title: string
            status: "pending"
            rawInput: Record<string, unknown>
            locations?: Array<{ path: string }>
          }) => {
            await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
            const response = await client.requestPermission({ sessionId, toolCall: call, options })
            await client.sessionUpdate({
              sessionId,
              update: { sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, status: "completed" },
            })
            responses.push(response)
          }
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              await ask({
                toolCallId: "grep-external",
                name: "grep_search",
                kind: "search",
                title: "Search outside",
                status: "pending",
                rawInput: { Query: "secret", SearchPath: outside },
                locations: [{ path: outside }],
              })
              await ask({
                toolCallId: "glob-project",
                name: "find_by_name",
                kind: "search",
                title: "Find files",
                status: "pending",
                rawInput: { Pattern: "*.ts", SearchDirectory: project },
                locations: [{ path: project }],
              })
              await ask({
                toolCallId: "grep-path-array",
                name: "grep_search",
                kind: "search",
                title: "Search array paths",
                status: "pending",
                rawInput: { Query: "secret", paths: [project, outside], root: outside },
              })
              await ask({
                toolCallId: "list-pattern-deny",
                name: "list_dir",
                kind: "search",
                title: "List matching files",
                status: "pending",
                rawInput: { Path: project, Pattern: "secret*" },
              })
              await ask({
                toolCallId: "web-search",
                name: "search_web",
                kind: "search",
                title: "Web search",
                status: "pending",
                rawInput: { query: "opencode acp" },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Search permission ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "deny" },
          { action: "grep", resource: "*", effect: "allow" },
          { action: "glob", resource: "*", effect: "allow" },
          { action: "glob", resource: "secret*", effect: "deny" },
          { action: "websearch", resource: "*", effect: "deny" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Search Permission ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "search" })
      yield* sessions.wait(session.id)
      expect(responses).toEqual([
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tools = assistant.content.filter((part) => part.type === "tool")
      expect(tools.map((tool) => tool.state.status)).toEqual(["error", "completed", "error", "error", "error"])
      const arrayDenied = tools[2]!
      expect(arrayDenied.state.status === "error" ? arrayDenied.state.error.message : "").toContain("external_directory")
      const listDenied = tools[3]!
      expect(listDenied.state.status === "error" ? listDenied.state.error.message : "").toContain("Permission denied: glob")
      const webSearchDenied = tools[4]!
      expect(webSearchDenied.state.status === "error" ? webSearchDenied.state.error.message : "").toContain("websearch")
    }),
  )

  symlinkLive("does not let earlier canonical or wildcard allow short-circuit later alias deny", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const real = path.join(root, "private-tmp")
      const link = path.join(root, "tmp")
      yield* Effect.promise(async () => {
        await mkdir(real, { recursive: true })
        await writeFile(path.join(real, "blocked-by-star.txt"), "blocked")
        await writeFile(path.join(real, "named.txt"), "named")
        await writeFile(path.join(real, "ok.txt"), "ok")
        await symlink(real, link)
      })
      const canonicalRoot = yield* Effect.promise(() => realpath(real))
      const responses: unknown[] = []
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Deny Alias Priority ACP",
        providerID: PROVIDER_ID,
        command: ["deny-alias-priority-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "deny_alias_priority_session"
          const calls = [
            { toolCallId: "blocked-star", name: "read_file", kind: "read" as const, title: "Read", status: "pending" as const, locations: [{ path: path.join(canonicalRoot, "blocked-by-star.txt") }], rawInput: { Path: path.join(canonicalRoot, "blocked-by-star.txt") } },
            { toolCallId: "named-override", name: "read_file", kind: "read" as const, title: "Read", status: "pending" as const, locations: [{ path: path.join(canonicalRoot, "named.txt") }], rawInput: { Path: path.join(canonicalRoot, "named.txt") } },
            { toolCallId: "allowed", name: "read_file", kind: "read" as const, title: "Read", status: "pending" as const, locations: [{ path: path.join(canonicalRoot, "ok.txt") }], rawInput: { Path: path.join(canonicalRoot, "ok.txt") } },
          ]
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              for (const call of calls) {
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
                responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, status: "completed" },
                })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Deny alias priority ACP",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "allow" },
          { action: "read", resource: "*", effect: "allow" },
          { action: "read", resource: path.join(link, "blocked-by-star.txt"), effect: "deny" },
          { action: "read", resource: path.join(canonicalRoot, "named.txt"), effect: "allow" },
          { action: "read", resource: path.join(link, "named.txt"), effect: "deny" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Deny Alias Priority ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "read files" })
      yield* sessions.wait(session.id)
      expect(responses).toEqual([
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "allow" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tools = assistant.content.filter((part) => part.type === "tool")
      expect(tools.map((tool) => tool.state.status)).toEqual(["error", "error", "completed"])
      for (const denied of tools.slice(0, 2)) {
        expect(denied.state.status === "error" ? denied.state.error.message : "").toContain(
          "[Denied by OpenCode permission policy: Permission denied: read]",
        )
      }
    }),
  )

  symlinkLive("resolves symlink plus dot-dot before canonical read deny rules and external directory checks", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const allowed = path.join(root, "allowed")
      const secretDir = path.join(root, "secretdir")
      const secretSub = path.join(secretDir, "sub")
      const link = path.join(allowed, "link")
      yield* Effect.promise(async () => {
        await mkdir(allowed, { recursive: true })
        await mkdir(secretSub, { recursive: true })
        await writeFile(path.join(secretDir, "secret.txt"), "secret")
        await symlink(secretSub, link)
      })
      const canonicalSecretDir = yield* Effect.promise(() => realpath(secretDir))
      const raw = `${allowed}/link/../secret.txt`
      const responses: unknown[] = []
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Symlink DotDot ACP",
        providerID: PROVIDER_ID,
        command: ["symlink-dotdot-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "symlink_dotdot_session"
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              const call = {
                toolCallId: "symlink-dotdot-read",
                name: "read_file",
                kind: "read" as const,
                title: "Read",
                status: "pending" as const,
                locations: [{ path: raw }],
                rawInput: { Path: raw },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, status: "completed" },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Symlink dotdot policy",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "allow" },
          { action: "read", resource: "*", effect: "allow" },
          { action: "read", resource: path.join(canonicalSecretDir, "*"), effect: "deny" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Symlink DotDot ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "read through symlink" })
      yield* sessions.wait(session.id)
      expect(responses).toEqual([{ outcome: { outcome: "selected", optionId: "reject" } }])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tool = assistant.content.find((part) => part.type === "tool")!
      expect(tool.state.status === "error" ? tool.state.error.message : "").toContain("Permission denied: read")
    }),
  )

  symlinkLive("uses the real target of symlink plus dot-dot for search and glob external directory checks", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const allowed = path.join(project, "allowed")
      const secretDir = path.join(root, "secretdir")
      const secretSub = path.join(secretDir, "sub")
      const link = path.join(allowed, "link")
      yield* Effect.promise(async () => {
        await mkdir(allowed, { recursive: true })
        await mkdir(secretSub, { recursive: true })
        await writeFile(path.join(secretDir, "secret.txt"), "secret")
        await symlink(secretSub, link)
      })
      const rawFile = `${allowed}/link/../secret.txt`
      const rawDir = `${allowed}/link/..`
      const responses: unknown[] = []
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Symlink Search External ACP",
        providerID: PROVIDER_ID,
        command: ["symlink-search-external-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = "symlink_search_external_session"
          const calls = [
            {
              toolCallId: "symlink-grep",
              name: "grep_search",
              kind: "search" as const,
              title: "Grep",
              status: "pending" as const,
              rawInput: { Query: "secret", paths: [rawFile] },
            },
            {
              toolCallId: "symlink-glob",
              name: "find_by_name",
              kind: "search" as const,
              title: "Glob",
              status: "pending" as const,
              rawInput: { Pattern: "*", SearchDirectory: rawDir },
            },
          ]
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (_blocks, written) => {
              written?.()
              for (const call of calls) {
                await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
                responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
                await client.sessionUpdate({
                  sessionId,
                  update: { sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, status: "completed" },
                })
              }
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Symlink dotdot external directory",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
        permissions: [
          { action: "external_directory", resource: "*", effect: "deny" },
          { action: "grep", resource: "*", effect: "allow" },
          { action: "glob", resource: "*", effect: "allow" },
        ],
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Symlink Search External ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      yield* sessions.prompt({ sessionID: session.id, text: "search through symlink" })
      yield* sessions.wait(session.id)
      expect(responses).toEqual([
        { outcome: { outcome: "selected", optionId: "reject" } },
        { outcome: { outcome: "selected", optionId: "reject" } },
      ])
      const messages = yield* sessions.context(session.id)
      const assistant = messages.find((message) => message.type === "assistant")!
      expect(assistant.error).toBeUndefined()
      const tools = assistant.content.filter((part) => part.type === "tool")
      for (const tool of tools) {
        expect(tool.state.status === "error" ? tool.state.error.message : "").toContain("external_directory")
      }
    }),
  )

  symlinkLive("resolves home and colon-relative symlink plus dot-dot before read deny and external directory checks", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const home = path.join(project, "home")
      const allowed = path.join(home, "allowed")
      const secretDir = path.join(root, "secretdir")
      const secretSub = path.join(secretDir, "sub")
      yield* Effect.promise(async () => {
        await mkdir(allowed, { recursive: true })
        await mkdir(secretSub, { recursive: true })
        await writeFile(path.join(secretDir, "secret.txt"), "secret")
        await symlink(secretSub, path.join(allowed, "link"))
        await symlink(secretSub, path.join(project, "a:link"))
      })
      const canonicalSecretDir = yield* Effect.promise(() => realpath(secretDir))
      const previousHome = process.env.OPENCODE_TEST_HOME
      process.env.OPENCODE_TEST_HOME = home
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          if (previousHome === undefined) delete process.env.OPENCODE_TEST_HOME
          else process.env.OPENCODE_TEST_HOME = previousHome
        }),
      )
      const homeRaw = "~/allowed/link/../secret.txt"
      const colonRaw = "a:link/../secret.txt"
      const responses: unknown[] = []
      let connection = 0
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Home Colon Symlink ACP",
        providerID: PROVIDER_ID,
        command: ["home-colon-symlink-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = `home_colon_session_${++connection}`
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
              const raw = text.includes("COLON_RELATIVE_CHECK") ? colonRaw : homeRaw
              const call = {
                toolCallId: `read-${sessionId}`,
                name: "read_file",
                kind: "read" as const,
                title: "Read",
                status: "pending" as const,
                locations: [{ path: raw }],
                rawInput: { Path: raw },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, status: "completed" },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(project) },
        title: "Permission service setup",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(session.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Home Colon Symlink ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      const scenarios = [
        {
          title: "Home read deny",
          prompt: "HOME_READ_DENY",
          permissions: [
            { action: "external_directory", resource: "*", effect: "allow" as const },
            { action: "read", resource: "*", effect: "allow" as const },
            { action: "read", resource: path.join(canonicalSecretDir, "*"), effect: "deny" as const },
          ],
          expected: "Permission denied: read",
        },
        {
          title: "Home external deny",
          prompt: "HOME_EXTERNAL_DENY",
          permissions: [
            { action: "external_directory", resource: "*", effect: "deny" as const },
            { action: "read", resource: "*", effect: "allow" as const },
          ],
          expected: "external_directory",
        },
        {
          title: "Colon read deny",
          prompt: "COLON_RELATIVE_CHECK read deny",
          permissions: [
            { action: "external_directory", resource: "*", effect: "allow" as const },
            { action: "read", resource: "*", effect: "allow" as const },
            { action: "read", resource: path.join(canonicalSecretDir, "*"), effect: "deny" as const },
          ],
          expected: "Permission denied: read",
        },
        {
          title: "Colon external deny",
          prompt: "COLON_RELATIVE_CHECK external deny",
          permissions: [
            { action: "external_directory", resource: "*", effect: "deny" as const },
            { action: "read", resource: "*", effect: "allow" as const },
          ],
          expected: "external_directory",
        },
      ]
      for (const scenario of scenarios) {
        const target = yield* sessions.create({
          location: { directory: AbsolutePath.make(project) },
          title: scenario.title,
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          permissions: scenario.permissions,
        })
        yield* sessions.prompt({ sessionID: target.id, text: scenario.prompt })
        yield* sessions.wait(target.id)
        const messages = yield* sessions.context(target.id)
        const assistant = messages.find((message) => message.type === "assistant")!
        expect(assistant.error).toBeUndefined()
        const tool = assistant.content.find((part) => part.type === "tool")!
        expect(tool.state.status === "error" ? tool.state.error.message : "").toContain(scenario.expected)
      }
      expect(responses).toEqual(
        Array.from({ length: 4 }, () => ({ outcome: { outcome: "selected", optionId: "reject" } })),
      )
    }),
  )

  symlinkLive("normalizes xx: and local: relative paths under the working directory before symlink resolution", () =>
    Effect.gen(function* () {
      const { project, buildServer } = yield* makeTurnWorld
      const root = (yield* tmpdirScoped()).path
      const work = path.join(project, "work")
      const secretDir = path.join(root, "secretdir")
      const secretSub = path.join(secretDir, "sub")
      yield* Effect.promise(async () => {
        await mkdir(path.join(work, "xx:"), { recursive: true })
        await mkdir(path.join(work, "local:"), { recursive: true })
        await mkdir(secretSub, { recursive: true })
        await writeFile(path.join(secretDir, "secret.txt"), "secret")
        await symlink(secretSub, path.join(work, "xx:", "link"))
        await symlink(secretSub, path.join(work, "local:", "link"))
      })
      const canonicalSecretDir = yield* Effect.promise(() => realpath(secretDir))
      const responses: unknown[] = []
      let connection = 0
      const options = [
        { kind: "allow_once" as const, name: "Allow", optionId: "allow" },
        { kind: "reject_once" as const, name: "Reject", optionId: "reject" },
      ]
      const backend: AcpBackend.Descriptor = {
        id: PROVIDER_ID,
        name: "Colon Prefix Symlink ACP",
        providerID: PROVIDER_ID,
        command: ["colon-prefix-symlink-acp"],
        loadTools: async () => antigravityTools,
        resolve: () => ({}),
        connect: async (_command, _cwd, client) => {
          const sessionId = `colon_prefix_session_${++connection}`
          return {
            sessionId,
            mcpServers: [],
            image: false,
            closed: new Promise<void>(() => {}),
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n")
              const raw = text.includes("XX_COLON_CHECK")
                ? "xx:/link/../secret.txt"
                : "local:/link/../secret.txt"
              const call = {
                toolCallId: `read-${sessionId}`,
                name: "read_file",
                kind: "read" as const,
                title: "Read",
                status: "pending" as const,
                locations: [{ path: raw }],
                rawInput: { Path: raw },
              }
              await client.sessionUpdate({ sessionId, update: { sessionUpdate: "tool_call", ...call } })
              responses.push(await client.requestPermission({ sessionId, toolCall: call, options }))
              await client.sessionUpdate({
                sessionId,
                update: { sessionUpdate: "tool_call_update", toolCallId: call.toolCallId, status: "completed" },
              })
              return { stopReason: "end_turn" as const }
            },
            cancel: async () => {},
            close: async () => {},
          }
        },
      }
      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const runtime = yield* buildServer(scope, backend)
      const sessions = Context.get(runtime, Session.Service)
      const bootstrap = yield* sessions.create({
        location: { directory: AbsolutePath.make(work) },
        title: "Colon prefix permission setup",
        agent: Agent.ID.make("build"),
        model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
      })
      const services = Context.get(runtime, LocationServiceMap.Service).get(bootstrap.location)
      yield* Plugin.Service.use((plugins) => plugins.awaitActivation).pipe(Effect.provide(services))
      yield* Provider.Service.use((providers) =>
        providers.transform((editor) =>
          editor.add({
            info: { id: PROVIDER_ID, name: "Colon Prefix Symlink ACP", activation: "enabled", package: "" },
            models: [Model.Info.default(PROVIDER_ID, MODEL_ID)],
          }),
        ),
      ).pipe(Effect.provide(services), Scope.provide(scope))

      const scenarios = [
        {
          title: "XX external deny",
          prompt: "XX_COLON_CHECK external deny",
          permissions: [
            { action: "external_directory", resource: "*", effect: "deny" as const },
            { action: "read", resource: "*", effect: "allow" as const },
          ],
          expected: "external_directory",
        },
        {
          title: "XX read deny",
          prompt: "XX_COLON_CHECK read deny",
          permissions: [
            { action: "external_directory", resource: "*", effect: "allow" as const },
            { action: "read", resource: "*", effect: "allow" as const },
            { action: "read", resource: path.join(canonicalSecretDir, "*"), effect: "deny" as const },
          ],
          expected: "Permission denied: read",
        },
        {
          title: "Local external deny",
          prompt: "LOCAL_COLON_CHECK external deny",
          permissions: [
            { action: "external_directory", resource: "*", effect: "deny" as const },
            { action: "read", resource: "*", effect: "allow" as const },
          ],
          expected: "external_directory",
        },
        {
          title: "Local read deny",
          prompt: "LOCAL_COLON_CHECK read deny",
          permissions: [
            { action: "external_directory", resource: "*", effect: "allow" as const },
            { action: "read", resource: "*", effect: "allow" as const },
            { action: "read", resource: path.join(canonicalSecretDir, "*"), effect: "deny" as const },
          ],
          expected: "Permission denied: read",
        },
      ]
      for (const scenario of scenarios) {
        const target = yield* sessions.create({
          location: { directory: AbsolutePath.make(work) },
          title: scenario.title,
          agent: Agent.ID.make("build"),
          model: Model.Ref.make({ id: MODEL_ID, providerID: PROVIDER_ID }),
          permissions: scenario.permissions,
        })
        yield* sessions.prompt({ sessionID: target.id, text: scenario.prompt })
        yield* sessions.wait(target.id)
        const messages = yield* sessions.context(target.id)
        const assistant = messages.find((message) => message.type === "assistant")!
        expect(assistant.error).toBeUndefined()
        const tool = assistant.content.find((part) => part.type === "tool")!
        expect(tool.state.status === "error" ? tool.state.error.message : "").toContain(scenario.expected)
      }
      expect(responses).toEqual(
        Array.from({ length: 4 }, () => ({ outcome: { outcome: "selected", optionId: "reject" } })),
      )
    }),
  )

})
