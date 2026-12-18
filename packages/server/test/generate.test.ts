import fs from "node:fs/promises"
import path from "node:path"
import { expect } from "bun:test"
import { Config } from "@opencode/core/config"
import { Generate } from "@opencode/core/generate"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { Provider } from "@opencode/schema/provider"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { Effect, Layer, Predicate } from "effect"
import { antigravityBackend } from "../../core/src/plugin/provider/antigravity/backend"
import { profileEnv } from "../../core/src/plugin/provider/antigravity/profile"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { ServerFetch } from "../src/fetch"

const generate = makeLocationNode({
  service: Generate.Service,
  layer: Layer.effect(
    Generate.Service,
    Effect.gen(function* () {
      const config = yield* Config.Service
      return Generate.Service.of({
        text: () =>
          config.entries().pipe(
            Effect.map((entries) =>
              JSON.stringify({
                model: Config.latest(entries, "model"),
              }),
            ),
          ),
        image: () => Effect.die("unused"),
        decisions: () => Effect.die("unused"),
        video: {
          start: () => Effect.die("unused"),
          status: () => Effect.die("unused"),
          result: () => Effect.die("unused"),
          cancel: () => Effect.die("unused"),
        },
      })
    }),
  ),
  deps: [Config.node],
})

it.live("uses base configuration without depending on process.cwd()", () =>
  Effect.gen(function* () {
    const tmp = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("opencode-generate-endpoint-")))
    const global = path.join(tmp.path, "global")
    const project = path.join(tmp.path, "project")
    yield* Effect.promise(() => Promise.all([fs.mkdir(global), fs.mkdir(project)]))
    yield* Effect.promise(() =>
      Promise.all([
        fs.writeFile(path.join(global, "opencode.json"), JSON.stringify({ model: "base/default" })),
        fs.writeFile(path.join(project, "opencode.json"), JSON.stringify({ model: "project/default" })),
      ]),
    )
    const handler = yield* ServerFetch.make(
      {
        database: { path: ":memory:" },
        config: { directory: global },
        fs: { filewatcher: false },
        models: { fetch: false },
      },
      { overrides: [Generate.node.replace(generate)] },
    )

    expect(global).not.toBe(process.cwd())
    expect(yield* request(handler, new URL("http://opencode.local/api/experimental/generate/text"))).toEqual({
      model: { providerID: "base", model: "default" },
    })

    const legacy = new URL("http://opencode.local/api/experimental/generate/text")
    legacy.searchParams.set("location[directory]", project)
    expect(yield* request(handler, legacy)).toEqual({
      model: { providerID: "base", model: "default" },
    })

    const deprecatedPath = new URL("http://opencode.local/api/experimental/generate")
    expect(yield* request(handler, deprecatedPath)).toEqual({
      model: { providerID: "base", model: "default" },
    })
  }),
)

it.live("rejects unknown image and decision models and duplicate question names", () =>
  Effect.gen(function* () {
    const tmp = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("opencode-generate-media-")))
    const handler = yield* ServerFetch.make({
      database: { path: ":memory:" },
      config: { directory: tmp.path },
      fs: { filewatcher: false },
      models: { fetch: false },
    })
    const model = { providerID: "nowhere", id: "nothing" }
    const question = { type: "predicate", name: "refund", instructions: "Is this a refund request?" }
    const post = (path: string, body: unknown) =>
      Effect.promise(() =>
        handler(
          new Request(`http://opencode.local/api/experimental/generate/${path}`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
          }),
        ),
      )
    for (const [path, body] of [
      ["image", { model, prompt: "a red square" }],
      ["decisions", { model, input: [{ type: "text", text: "I was charged twice." }], questions: [question] }],
    ] as const) {
      const response = yield* post(path, body)
      expect(response.status).toBe(404)
      expect(yield* Effect.promise(() => response.json())).toMatchObject({ _tag: "ModelNotFoundError" })
    }
    const duplicate = yield* post("decisions", { model, input: [], questions: [question, question] })
    expect(duplicate.status).toBe(400)
  }),
)

it.live("returns HTTP 503 without launching agy when an isolated Antigravity profile has conflicting storage markers", () =>
  Effect.gen(function* () {
    const tmp = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("opencode-generate-acp-503-")))
    const profileHome = path.join(tmp.path, "profile")
    const gemini = path.join(profileHome, ".gemini")
    const app = path.join(gemini, "antigravity-cli")
    yield* Effect.promise(() => fs.mkdir(app, { recursive: true }))
    yield* Effect.promise(() =>
      Promise.all([
        fs.writeFile(
          path.join(tmp.path, "opencode.json"),
          JSON.stringify({
            experimental: { acp_generate_text: true },
            providers: {
              antigravity: {
                package: "",
                models: {
                  "gemini-4-neon": {},
                },
              },
            },
          }),
        ),
        fs.writeFile(path.join(gemini, "antigravity-unified-session"), ""),
        fs.writeFile(path.join(app, "antigravity-oauth-token"), "stale-plain"),
      ]),
    )
    let launched = false
    const descriptor: AcpBackend.Descriptor = {
      ...antigravityBackend,
      resolve: () => ({ modelID: "gemini-4-neon" }),
      connect: async () => {
        launched = true
        throw new Error("unexpected agy launch")
      },
    }
    const backends = Layer.succeed(
      AcpBackend.Service,
      AcpBackend.Service.of({
        get: (providerID) => Effect.succeed(providerID === Provider.ID.antigravity ? descriptor : undefined),
        getById: (id) => Effect.succeed(id === descriptor.id ? descriptor : undefined),
        list: () => Effect.succeed([descriptor]),
        has: (providerID) => Effect.succeed(providerID === Provider.ID.antigravity),
        owns: (providerID) => Effect.succeed(providerID === Provider.ID.antigravity),
        account: () => Effect.succeed({ key: "ambiguous", env: profileEnv(profileHome) }),
        persistedAccountKey: () => Effect.succeed("ambiguous"),
        withAccountLock: (_providerID, effect) => effect,
      }),
    )
    const handler = yield* ServerFetch.make(
      {
        database: { path: ":memory:" },
        config: { directory: tmp.path },
        fs: { filewatcher: false },
        models: { fetch: false },
      },
      { overrides: [AcpBackend.node.replace(backends)] },
    )
    const response = yield* Effect.promise(() =>
      handler(
        new Request("http://opencode.local/api/experimental/generate/text", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            model: { providerID: "antigravity", id: "gemini-4-neon" },
            prompt: "rename this session",
          }),
        }),
      ),
    )
    expect(launched).toBe(false)
    expect(response.status).toBe(503)
    expect(yield* Effect.promise(() => response.json())).toMatchObject({
      _tag: "ServiceUnavailableError",
      message: "Cannot safely select Antigravity login with conflicting storage markers",
    })
  }),
)

function request(handler: (request: Request) => Promise<Response>, url: URL) {
  return Effect.promise(() =>
    handler(
      new Request(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ prompt: "hello" }),
      }),
    ).then(async (response) => {
      expect(response.status).toBe(200)
      const body: unknown = await response.json()
      if (!Predicate.isObject(body) || !Predicate.isObject(body.data) || typeof body.data.text !== "string")
        throw new Error("Expected a generate response")
      const result: unknown = JSON.parse(body.data.text)
      return result
    }),
  )
}
