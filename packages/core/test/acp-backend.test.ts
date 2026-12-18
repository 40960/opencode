import { describe, expect, test } from "bun:test"
import { Effect, Layer } from "effect"
import { Agent } from "../src/agent.js"
import { PermissionPolicy } from "../src/permission/policy.js"
import { Provider } from "../src/provider.js"
import { Model } from "@opencode/schema/model"
import { AcpBackend } from "../src/session/acp/backend.js"
import { generateText, ProfileError } from "../src/session/acp/generate.js"
import { generateTitle } from "../src/session/acp/title.js"
import { antigravityBackend, antigravityOutputError } from "../src/plugin/provider/antigravity/backend.js"
import { antigravityNativeMode } from "../src/plugin/provider/antigravity/connection.js"
import { antigravityRoute } from "../src/plugin/provider/antigravity/models.js"
import { it } from "./lib/effect.js"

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

  test("identifies Antigravity quota banners without rejecting normal text", () => {
    const quota =
      "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1h21m49s.\n"
    expect(antigravityOutputError(quota)).toBe(quota.trim())
    expect(antigravityOutputError("⚠️ Quota exceeded. Resets in 5m.")).toBe("⚠️ Quota exceeded. Resets in 5m.")
    expect(antigravityOutputError("⚠ Rate limit handling in ACP")).toBeUndefined()
    expect(antigravityOutputError("⚠ Fix quota reached handling in ACP")).toBeUndefined()
    expect(antigravityOutputError("⚠ Login required for the new onboarding flow")).toBeUndefined()
    expect(antigravityOutputError("Fix quota reached handling in ACP")).toBeUndefined()
    expect(antigravityOutputError("⚠ Individual quota reached.\nAdditional summary details.")).toBeUndefined()
  })

  test("maps plan and edit-denied agents to native plan mode and writable policies to default", () => {
    const denyAllEdits = PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "deny" }])
    const allowOneEdit = PermissionPolicy.fromRules([
      { action: "edit", resource: "*", effect: "deny" },
      { action: "edit", resource: "allowed.txt", effect: "allow" },
    ])
    const askEdits = PermissionPolicy.fromRules([{ action: "edit", resource: "*", effect: "ask" }])

    expect(antigravityNativeMode(Agent.ID.make("plan"))).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("plan"), allowOneEdit)).toBe("plan")
    expect(antigravityNativeMode(Agent.ID.make("build"))).toBe("default")
    expect(antigravityNativeMode(Agent.ID.make("reviewer"), denyAllEdits)).toBe("plan")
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
        { reply: "⚠ Rate limit handling in ACP\n", expected: "⚠ Rate limit handling in ACP" },
        { reply: "Tighten sidebar spacing\nignore this line", expected: "Tighten sidebar spacing" },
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
