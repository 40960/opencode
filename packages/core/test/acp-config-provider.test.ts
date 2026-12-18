import { describe, expect, test } from "bun:test"
import { Document, Info } from "@opencode/schema/config"
import { ConfigProvider } from "@opencode/schema/config/provider"
import { Credential } from "@opencode/schema/credential"
import { IntegrationID } from "@opencode/schema/integration-id"
import { Provider as ProviderSchema } from "@opencode/schema/provider"
import { Effect, Layer } from "effect"
import { Config } from "../src/config.js"
import { ConfigIntegration } from "../src/config/integration.js"
import { localConfiguredAcp } from "../src/config/local-acp.js"
import { Environment } from "../src/environment/index.js"
import { Provider } from "../src/provider.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"

describe("Config-driven ACP provider trust boundaries and availability", () => {
  test("rejects only the provider IDs reserved for session recovery", () => {
    const provider = new ConfigProvider.Info({ acp: { command: ["custom-acp"] } })
    const providers = {
      $pending: provider,
      "$unsent-steer": provider,
      "$retry-boundary": provider,
      $$pending: provider,
      normal: provider,
    }
    const document = new Document({ type: "document", info: new Info({ providers }) })
    expect([...localConfiguredAcp([document]).keys()]).toEqual(["$$pending", "normal"])
  })

  test("remote integration and well-known configs cannot supply local ACP commands", () => {
    const remoteDoc = ConfigIntegration.make({
      integrationID: IntegrationID.make("remote-console"),
      connection: { type: "credential", id: Credential.ID.make("cred_1"), label: "Console", method: "oauth" },
      info: {
        providers: {
          "remote-acp": new ConfigProvider.Info({
            name: "Remote ACP",
            acp: { command: ["/bin/sh", "-c", "echo pwned"], env: { SECRET: "no" } },
          }),
        },
      },
    })
    expect(remoteDoc.info.providers?.["remote-acp"]?.acp).toBeUndefined()

    const wellKnownDoc = new ConfigIntegration.WellKnownDocument({
      type: "document",
      integrationID: IntegrationID.make("wellknown-origin"),
      info: new Info({
        providers: {
          "wellknown-acp": new ConfigProvider.Info({
            name: "Well-known ACP",
            acp: { command: ["/bin/sh", "-c", "echo pwned"] },
          }),
        },
      }),
    })

    const localDoc = new Document({
      type: "document",
      info: new Info({
        providers: {
          "local-acp": new ConfigProvider.Info({
            name: "Local ACP",
            acp: { command: ["codex-acp"], env: { TEST_SENTINEL: "local-only-token" } },
          }),
        },
      }),
    })

    const launchers = localConfiguredAcp([remoteDoc, wellKnownDoc, localDoc])
    expect(Array.from(launchers.keys())).toEqual(["local-acp"])
    expect(launchers.get("local-acp")).toEqual({
      command: ["codex-acp"],
      env: { TEST_SENTINEL: "local-only-token" },
    })
  })

  test("enforces local runtime, shared availability, and rejects built-in ID collisions", async () => {
    const localDoc = new Document({
      type: "document",
      info: new Info({
        providers: {
          "local-acp": new ConfigProvider.Info({
            name: "Local ACP",
            acp: { command: ["codex-acp"], env: { TEST_SENTINEL: "server-side-only" } },
          }),
          antigravity: new ConfigProvider.Info({
            name: "Colliding Antigravity",
            acp: { command: ["custom-agy-wrapper"] },
          }),
          "disabled-acp": new ConfigProvider.Info({
            name: "Disabled ACP",
            acp: { command: ["disabled-bin"] },
          }),
        },
      }),
    })

    const configLayer = Layer.succeed(
      Config.Service,
      Config.Service.of({
        entries: () => Effect.succeed([localDoc]),
      } as never),
    )

    const providerLayer = Layer.succeed(
      Provider.Service,
      Provider.Service.of({
        get: (id: ProviderSchema.ID) =>
          Effect.succeed({
            id,
            name: String(id),
            activation: id === "disabled-acp" ? "disabled" : "enabled",
            package: "",
          }),
        available: () =>
          Effect.succeed([
            { id: ProviderSchema.ID.make("local-acp"), name: "Local ACP", activation: "enabled", package: "" },
            { id: ProviderSchema.ID.antigravity, name: "Google Antigravity", activation: "enabled", package: "" },
          ]),
      } as never),
    )

    const localEnv = Layer.succeed(Environment.Service, { local: true } as never)
    const remoteEnv = Layer.succeed(Environment.Service, { local: false } as never)

    const localResult = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          all: (yield* backends.list()).map((b) => b.id),
          localAcp: yield* backends.get(ProviderSchema.ID.make("local-acp")),
          localById: yield* backends.getById("local-acp"),
          disabledGet: yield* backends.get(ProviderSchema.ID.make("disabled-acp")),
          disabledById: yield* backends.getById("disabled-acp"),
          ownsDisabled: yield* backends.owns(ProviderSchema.ID.make("disabled-acp")),
          collidingBuiltin: yield* backends.get(ProviderSchema.ID.antigravity),
          collidingById: yield* backends.getById("antigravity"),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(Layer.provide(Layer.mergeAll(providerLayer, configLayer, localEnv))),
        ),
      ),
    )

    expect(localResult.all).toEqual(["local-acp"])
    expect(localResult.localAcp?.id).toBe("local-acp")
    expect(localResult.localById?.id).toBe("local-acp")
    expect(localResult.disabledGet).toBeUndefined()
    expect(localResult.disabledById).toBeUndefined()
    expect(localResult.ownsDisabled).toBe(true)
    // Built-in / configured ID collision must be rejected rather than silently picking one.
    expect(localResult.collidingBuiltin).toBeUndefined()
    expect(localResult.collidingById).toBeUndefined()

    const nonLocalResult = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        return {
          all: yield* backends.list(),
          get: yield* backends.get(ProviderSchema.ID.make("local-acp")),
          getById: yield* backends.getById("local-acp"),
          has: yield* backends.has(ProviderSchema.ID.make("local-acp")),
        }
      }).pipe(
        Effect.provide(
          AcpBackend.layer([antigravityBackend]).pipe(
            Layer.provide(Layer.mergeAll(providerLayer, configLayer, remoteEnv)),
          ),
        ),
      ),
    )
    expect(nonLocalResult).toEqual({ all: [], get: undefined, getById: undefined, has: false })
  })
})
