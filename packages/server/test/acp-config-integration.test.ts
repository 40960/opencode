import { expect } from "bun:test"
import path from "node:path"
import { Effect, Schedule } from "effect"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { withEnv } from "../../core/test/fixture/env"
import { serveRoutes } from "./fixture/routes"
import type { Model } from "@opencode/schema/model"
import type { SessionMessage } from "@opencode/schema/session-message"

const test = process.platform === "win32" ? it.live.skip : it.live

test("routes and prompts a config-driven local ACP provider through real Instance and Server", () =>
  Effect.gen(function* () {
    const tmp = yield* tmpdirScoped()
    const isoHome = path.join(tmp.path, "home")
    const dbPath = path.join(tmp.path, "isolated.db")
    const fixtureScript = path.join(import.meta.dir, "fixture", "acp-config-agent.ts")

    yield* withEnv(
      {
        HOME: isoHome,
        XDG_CONFIG_HOME: path.join(isoHome, ".config"),
        XDG_DATA_HOME: path.join(isoHome, ".local", "share"),
        XDG_CACHE_HOME: path.join(isoHome, ".cache"),
        XDG_STATE_HOME: path.join(isoHome, ".local", "state"),
        OPENCODE_CONFIG: undefined,
        OPENCODE_CONFIG_CONTENT: undefined,
        OPENCODE_CONFIG_DIR: undefined,
        OPENCODE_ACP_TRACE: undefined,
      },
      () =>
        Effect.gen(function* () {
          yield* Effect.promise(() =>
            Bun.write(
              path.join(tmp.path, "opencode.json"),
              JSON.stringify(
                {
                  providers: {
                    "my-local-acp": {
                      name: "My Local ACP",
                      acp: {
                        command: [process.execPath, fixtureScript],
                        env: { CUSTOM_ACP_SENTINEL: "from-local-config" },
                      },
                    },
                    "my-multi-acp": {
                      name: "My Multi ACP",
                      acp: {
                        command: [process.execPath, fixtureScript],
                        env: { CUSTOM_ACP_SENTINEL: "multi-env" },
                      },
                      models: {
                        beta: { name: "Beta Model" },
                        native: { package: "aisdk:@ai-sdk/openai-compatible" },
                      },
                    },
                    ordinary: { package: "", models: { plain: {} } },
                    antigravity: { package: "aisdk:@ai-sdk/openai-compatible", models: { api: {} } },
                  },
                },
                null,
                2,
              ),
            ),
          )

          const server = yield* serveRoutes({
            database: { path: dbPath },
            config: { directory: tmp.path, claude: false },
            fs: { filewatcher: false },
            models: { fetch: false },
          })

          const call = <T = unknown>(route: string, payload?: object, method = "POST") =>
            Effect.promise(async () => {
              const url = new URL(route, "http://opencode.local")
              url.searchParams.set("location[directory]", tmp.path)
              const response = await server.fetch(
                url,
                payload === undefined
                  ? undefined
                  : {
                      method,
                      headers: { "content-type": "application/json" },
                      body: JSON.stringify(payload),
                    },
              )
              if (!response.ok) throw new Error(`${route} returned ${response.status}: ${await response.text()}`)
              return response.status === 204 ? (undefined as T) : ((await response.json()).data as T)
            })

          yield* server.pluginsLoaded(tmp.path)

          const providers = yield* call<Record<string, unknown>[]>("/api/provider")
          const localProvider = providers.find((p) => p.id === "my-local-acp")
          const multiProvider = providers.find((p) => p.id === "my-multi-acp")
          expect(localProvider).toBeDefined()
          expect(multiProvider).toBeDefined()
          expect(localProvider?.package).toBe("")
          expect(JSON.stringify(providers)).not.toContain("CUSTOM_ACP_SENTINEL")
          expect(JSON.stringify(providers)).not.toContain("acp-config-agent.ts")

          const models = yield* call<Model.Info[]>("/api/model").pipe(
            Effect.flatMap((data) =>
              data.some((m) => m.providerID === "my-local-acp" && m.id === "default")
                ? Effect.succeed(data)
                : Effect.fail("waiting for models"),
            ),
            Effect.retry({ schedule: Schedule.spaced("25 millis"), times: 40 }),
          )
          expect(models.find((m) => m.providerID === "my-local-acp" && m.id === "default")?.acp).toBe(true)
          expect(models.find((m) => m.providerID === "my-multi-acp" && m.id === "beta")?.acp).toBe(true)
          const native = models.find((m) => m.providerID === "my-multi-acp" && m.id === "native")
          expect(native?.package).toBeTruthy()
          expect(native?.acp).toBeUndefined()
          const ordinary = models.find((m) => m.providerID === "ordinary" && m.id === "plain")
          expect(ordinary?.package).toBe("")
          expect(ordinary?.acp).toBe(false)
          const api = models.find((m) => m.providerID === "antigravity" && m.id === "api")
          expect(api?.package).toBeTruthy()
          expect(api?.acp).toBeUndefined()
          expect(JSON.stringify(models)).not.toContain("CUSTOM_ACP_SENTINEL")
          expect(JSON.stringify(models)).not.toContain("acp-config-agent.ts")

          const session = yield* call<{ id: string }>("/api/session", {
            location: { directory: tmp.path },
            title: "Config ACP integration",
            agent: "build",
            model: { providerID: "my-local-acp", id: "default" },
          })
          yield* call(`/api/session/${session.id}/prompt`, { text: "hello first" })
          yield* call(`/api/experimental/session/${session.id}/wait`, {})

          const msgs1 = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
          const text1 = msgs1
            .filter((m) => m.type === "assistant")
            .flatMap((m) => m.content)
            .filter((p) => p.type === "text")
            .map((p) => p.text)
            .join("")
          expect(text1).toContain("CONFIG_ACP_REPLY:1:model=alpha:env=from-local-config")

          yield* call(`/api/session/${session.id}/prompt`, { text: "hello second" })
          yield* call(`/api/experimental/session/${session.id}/wait`, {})
          const msgs2 = yield* call<SessionMessage.Info[]>(`/api/session/${session.id}/message?order=asc&limit=20`)
          const text2 = msgs2
            .filter((m) => m.type === "assistant")
            .at(-1)
            ?.content.filter((p) => p.type === "text")
            .map((p) => p.text)
            .join("")
          expect(text2).toContain("CONFIG_ACP_REPLY:2:model=alpha:env=from-local-config")

          const multiSession = yield* call<{ id: string }>("/api/session", {
            location: { directory: tmp.path },
            title: "Config ACP multi model",
            agent: "build",
            model: { providerID: "my-multi-acp", id: "beta" },
          })
          yield* call(`/api/session/${multiSession.id}/prompt`, { text: "hello beta" })
          yield* call(`/api/experimental/session/${multiSession.id}/wait`, {})
          const multiMsgs = yield* call<SessionMessage.Info[]>(
            `/api/session/${multiSession.id}/message?order=asc&limit=20`,
          )
          const multiText = multiMsgs
            .filter((m) => m.type === "assistant")
            .flatMap((m) => m.content)
            .filter((p) => p.type === "text")
            .map((p) => p.text)
            .join("")
          expect(multiText).toContain("CONFIG_ACP_REPLY:1:model=beta:env=multi-env")
        }),
    )
  }),
)
