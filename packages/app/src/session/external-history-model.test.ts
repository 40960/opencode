import { expect, test } from "bun:test"
import { createRequire } from "node:module"
import { OpenCode, type AcpHistory, type OpenCodeEvent, type SessionInfo } from "@opencode/client/promise"
import { createData } from "@opencode/client/solid"
import { createGlobalEmitter } from "@solid-primitives/event-bus"
import { createComponent, createRoot, createSignal } from "solid-js"
import { render } from "solid-js/web"
import { createExternalHistoryModel } from "./external-history-model"

// Like the model picker, this isolated test needs the production Solid transforms for reactive JSX.
const solid = createRequire(createRequire(import.meta.url).resolve("vite-plugin-solid"))

const { transformSync } = solid("@babel/core")

Bun.plugin.clearAll()

Bun.plugin({
  name: "external-history-solid",
  setup(build) {
    build.onLoad({ filter: /\.tsx$/ }, async (args) => ({
      contents: transformSync(await Bun.file(args.path).text(), {
        filename: args.path,
        presets: [solid.resolve("babel-preset-solid"), solid.resolve("@babel/preset-typescript")],
      }).code,
      loader: "js",
    }))
    build.onLoad({ filter: /\.css$/ }, () => ({ contents: "", loader: "js" }))
  },
})

const { LanguageProvider } = await import("@/runtime/i18n/language")

const { PlatformProvider } = await import("@/runtime/platform/platform")

const { ExternalHistoryPanel } = await import("./external-history")

const bound = (id: string) => ({
  id,
  metadata: {
    acpExternal: { backendID: "codex", providerID: "openai", backendName: "Codex CLI", sessionId: `remote:${id}` },
  },
})

function cached(text: string): AcpHistory {
  return { supported: true, syncedAt: 1700000000000, snapshot: { version: 1, entries: [{ type: "user", text }] } }
}

const detached = { detached: true, sessionID: "ses_a" }

const flush = () => new Promise<void>((resolve) => setImmediate(resolve))

function setup(respond: (request: Request) => Response | Promise<Response>, refreshSession = false) {
  const calls: string[] = []
  const refresh: string[] = []
  const errors: unknown[] = []

  const api = OpenCode.make({
    baseUrl: "http://opencode.local",
    fetch: Object.assign(
      async (input: RequestInfo | URL, init?: RequestInit) => {
        const request = new Request(input, init)
        calls.push(`${request.method} ${new URL(request.url).pathname}`)

        return respond(request)
      },
      { preconnect() {} },
    ),
  })

  return createRoot((dispose) => {
    const event = createGlobalEmitter<{ [K in OpenCodeEvent["type"]]: Extract<OpenCodeEvent, { type: K }> }>()
    const data = createData({ api: () => api, event, directory: "/project" })
    const [id, setID] = createSignal<string>()

    function select(info: Pick<SessionInfo, "id" | "metadata">) {
      if (!data.session.get(info.id)) {
        data.session.remember({
          ...info,
          location: { directory: "/project" },
          projectID: "project",
          cost: 0,
          tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
          time: { created: 0, updated: 0 },
        })
      }

      setID(info.id)
    }

    const model = createExternalHistoryModel({
      session: () => data.session.get(id() ?? ""),
      on: data.on,
      api: () => api.experimental.acp,
      sessions: {
        ...data.session,
        invalidate: (id) => {
          refresh.push(`invalidate ${id}`)
          data.session.invalidate(id)
        },
        sync: async (id) => {
          refresh.push(`sync ${id}`)

          if (refreshSession) await data.session.sync(id)
        },
      },
      onError: (error) => errors.push(error),
    })

    return { model, select, calls, refresh, errors, event, data, [Symbol.dispose]: dispose }
  })
}

test("only a bound selection reads the cache, once; rendered disclosure and controls use the session endpoints", async () => {
  let supported = false

  using ctx = setup((request) => {
    if (request.method === "GET") return Response.json({ supported: null, snapshot: null })

    if (request.url.endsWith("/unbind")) return Response.json(detached)

    if (!supported) return Response.json({ supported: false, snapshot: null })

    return Response.json({
      ...cached(""),
      snapshot: {
        version: 1,
        entries: [
          { type: "user", text: "Please review" },
          { type: "thought", text: "Check types" },
          { type: "tool_call", title: "Read source", toolCallId: "tool1", status: "completed" },
          { type: "assistant", text: "<b>Looks good</b>" },
        ],
      },
    })
  })

  const root = document.createElement("div")
  document.body.append(root)

  const dispose = render(
    () =>
      createComponent(PlatformProvider, {
        value: { platform: "web", openExternal() {}, restart: async () => {}, notify: async () => {} },
        get children() {
          return createComponent(LanguageProvider, {
            locale: "en",
            get children() {
              return createComponent(ExternalHistoryPanel, { model: ctx.model })
            },
          })
        },
      }),
    root,
  )

  try {
    ctx.select({ id: "local" })
    expect(ctx.model.commands()).toEqual([])
    expect(root.querySelector("details")).toBeNull()
    ctx.select(bound("ses_a"))
    await flush()
    ctx.select(bound("ses_a"))
    await flush()
    expect(ctx.calls).toEqual(["GET /api/experimental/acp/sessions/ses_a/history"])
    expect(ctx.model.commands().map((item) => item.id)).toEqual(["session.external.sync", "session.external.unbind"])
    const panel = root.querySelector("details")!
    expect(panel.hasAttribute("open")).toBe(false)
    expect(panel.querySelector("summary")?.textContent).toContain("External history")
    panel.open = true
    panel.dispatchEvent(new Event("toggle"))
    expect(panel.textContent).toContain("Codex CLI · Read-only")
    expect(panel.textContent).toContain("remote:ses_a")
    expect(panel.textContent).toContain("Sync history to read")
    expect(panel.textContent).toContain("external CLI session stays intact")

    const button = (label: string) =>
      Array.from(panel.querySelectorAll("button")).find((node) => node.textContent === label)!

    button("Sync history").click()
    expect(button("Unbind").disabled).toBe(true)
    await flush()
    expect(panel.textContent).toContain("Passive history sync is not supported by this harness")
    expect(panel.textContent).not.toContain("Sync history to read")
    supported = true
    button("Sync history").click()
    await flush()
    expect(panel.textContent).not.toContain("not supported")
    expect(panel.open).toBe(true)
    expect(panel.textContent).toContain("Synced ")
    expect(panel.textContent).toContain("UserPlease review")
    expect(panel.textContent).toContain("ThoughtCheck types")
    expect(panel.textContent).toContain("ToolCompletedRead source")
    expect(panel.textContent).toContain("Assistant<b>Looks good</b>")
    expect(panel.querySelector("b")).toBeNull()
    panel.open = false
    panel.dispatchEvent(new Event("toggle"))
    expect(panel.textContent).not.toContain("Please review")
    panel.open = true
    panel.dispatchEvent(new Event("toggle"))
    expect(panel.textContent).toContain("Please review")
    button("Unbind").click()
    await flush()
    expect(ctx.calls.slice(1)).toEqual([
      "POST /api/experimental/acp/sessions/ses_a/history/sync",
      "POST /api/experimental/acp/sessions/ses_a/history/sync",
      "POST /api/experimental/acp/sessions/ses_a/unbind",
    ])
    expect(ctx.refresh).toEqual(["invalidate ses_a", "sync ses_a"])
    expect(root.querySelector("details")).toBeNull()
    expect(ctx.model.commands()).toEqual([])
    expect(ctx.errors).toEqual([])
  } finally {
    dispose()
    root.remove()
  }
})

test.each(["history", "sync", "unbind", "failure"])(
  "ignores a stale %s even after switching A → B → A",
  async (operation) => {
    const pending = Promise.withResolvers<Response>()
    let first = true

    using ctx = setup((request) => {
      if (first && (operation === "history" || request.method === "POST")) {
        first = false

        return pending.promise
      }

      return Response.json(cached(request.url.includes("ses_b") ? "B" : "new A"))
    })

    ctx.select(bound("ses_a"))
    await flush()
    const stale = ctx.model.view()
    const task = operation === "unbind" ? stale?.unbind() : stale?.sync()
    ctx.select(bound("ses_b"))
    expect(ctx.model.view()).toBeUndefined()
    await flush()
    expect(ctx.model.view()?.history).toEqual(cached("B"))
    await stale?.unbind()
    ctx.select(bound("ses_a"))
    await flush()

    if (operation === "failure") pending.reject(new Error("stale failure"))
    else pending.resolve(Response.json(operation === "unbind" ? detached : cached("stale A")))
    await task
    await flush()
    expect(ctx.calls.filter((path) => path.startsWith("POST"))).toHaveLength(operation === "history" ? 0 : 1)
    expect(ctx.model.view()?.history).toEqual(cached("new A"))
    expect(ctx.refresh).toEqual([])
    expect(ctx.errors).toEqual([])
  },
)

test.each([
  [
    "forbidden",
    new Response('{"_tag":"ForbiddenError","message":"Disabled"}', {
      status: 403,
      headers: { "content-type": "application/json" },
    }),
  ],
  ["text 404", new Response("Not found", { status: 404 })],
  ["JSON 404", Response.json({ message: "Not found" }, { status: 404 })],
  ["empty JSON 404", Response.json({}, { status: 404 })],
  [
    "missing binding",
    new Response(
      '{"_tag":"InvalidRequestError","field":"sessionID","message":"Session is not bound to an external ACP session"}',
      {
        status: 400,
        headers: { "content-type": "application/json" },
      },
    ),
  ],
] as const)("cache %s quietly hides history and commands; a later selection recovers", async (_, response) => {
  using ctx = setup((request) => {
    if (request.url.includes("ses_b")) return Response.json(cached("recovered"))

    return response
  })

  ctx.select(bound("ses_a"))
  await flush()
  expect(ctx.calls).toHaveLength(1)
  expect(ctx.errors).toEqual([])
  expect(ctx.model.view()).toBeUndefined()
  expect(ctx.model.commands()).toEqual([])
  ctx.select(bound("ses_b"))
  await flush()
  expect(ctx.model.view()?.history).toEqual(cached("recovered"))
})

test.each(["directory", "workspace", "leave workspace", "credential"])(
  "%s change drops cached data and pending sync before reading the new scope",
  async (scope) => {
    const pending = Promise.withResolvers<Response>()
    let answer = "old"

    using ctx = setup((request) => (request.method === "POST" ? pending.promise : Response.json(cached(answer))))
    ctx.select(bound("ses_a"))
    await flush()

    const move = (directory: string, workspaceID?: string) =>
      ctx.event.emit("session.moved", {
        id: `evt_${ctx.calls.length}`,
        type: "session.moved",
        created: 1,
        durable: { aggregateID: "ses_a", seq: ctx.calls.length, version: 1 },
        data: {
          sessionID: "ses_a",
          projectID: "project",
          location: workspaceID ? { directory, workspaceID } : { directory },
        },
      })

    if (scope === "leave workspace") {
      move("/project", "ws_old")
      await flush()
    }

    const old = ctx.model.view()!
    expect(old.history).toEqual(cached("old"))
    const task = old.sync()
    answer = "fresh"

    if (scope === "credential") {
      ctx.event.emit("credential.switched", {
        id: "evt_account",
        created: 2,
        type: "credential.switched",
        data: { credentialID: "cred_next", integrationID: "openai" },
      })
    } else move(scope === "directory" ? "/other" : "/project", scope === "workspace" ? "ws_new" : undefined)

    expect(ctx.model.view()).toBeUndefined()
    expect(ctx.model.commands()).toEqual([])
    await flush()
    pending.resolve(Response.json(cached("late")))
    await task
    await old.unbind()
    expect(ctx.calls.at(-1)).toBe("GET /api/experimental/acp/sessions/ses_a/history")
    expect(ctx.model.view()?.history).toEqual(cached("fresh"))
    expect(ctx.errors).toEqual([])
  },
)

test.each([
  [400, "InvalidRequestError"],
  [401, "UnauthorizedError"],
  [403, "ForbiddenError"],
  [404, "ProviderNotFoundError"],
  [404, "LocationNotFoundError"],
] as const)("sync HTTP %i %s removes the old account's answer", async (status, tag) => {
  using ctx = setup((request) =>
    request.method === "GET"
      ? Response.json(cached("private"))
      : Response.json({ _tag: tag, message: "Account changed", field: "accountContext" }, { status }),
  )

  ctx.select(bound("ses_a"))
  await flush()
  await ctx.model.view()!.sync()
  expect(ctx.model.view()?.history).toBeUndefined()
})

test.each(["JSON", "text", "network"])("transient %s failure stays visible and retryable", async (kind) => {
  using ctx = setup(() => {
    if (kind === "network") throw new TypeError("offline")

    if (kind === "text") return new Response("Unavailable", { status: 503 })

    return Response.json({ message: "Not found" }, { status: 503 })
  })

  ctx.select(bound("ses_a"))
  await flush()
  expect(ctx.errors).toHaveLength(1)
  expect(ctx.model.view()?.error).toBeDefined()
  expect(ctx.model.commands()).toHaveLength(2)
})

test("a network failure during sync retains the cached answer until retry succeeds", async () => {
  let offline = true

  using ctx = setup((request) => {
    if (request.method === "GET") return Response.json(cached("original"))

    if (offline) throw new TypeError("offline")

    return Response.json(cached("updated"))
  })

  ctx.select(bound("ses_a"))
  await flush()
  await ctx.model.view()!.sync()
  expect(ctx.model.view()?.history).toEqual(cached("original"))
  expect(ctx.model.view()?.error).toBeDefined()
  offline = false
  await ctx.model.view()!.sync()
  expect(ctx.model.view()?.history).toEqual(cached("updated"))
  expect(ctx.model.view()?.error).toBeUndefined()
})

test("detachment survives A → B → A when the session refresh fails", async () => {
  const pending = Promise.withResolvers<Response>()

  using ctx = setup((request) => {
    if (request.url.endsWith("/unbind")) return Response.json(detached)

    if (request.url.endsWith("/api/session/ses_a")) return pending.promise

    return Response.json(cached("old"))
  }, true)

  ctx.select(bound("ses_a"))
  await flush()
  const task = ctx.model.view()!.unbind()
  await flush()
  expect(ctx.calls.at(-1)).toBe("GET /api/session/ses_a")
  expect(ctx.data.session.get("ses_a")?.metadata).toEqual({ acpDetached: true })
  pending.resolve(Response.json({}, { status: 503 }))
  await task
  ctx.select(bound("ses_b"))
  await flush()
  ctx.select(bound("ses_a"))
  await flush()
  expect(ctx.model.view()).toBeUndefined()
  expect(ctx.model.commands()).toEqual([])
  expect(ctx.calls.filter((call) => call.endsWith("/ses_a/history"))).toHaveLength(1)
})

test("failed sync and unbind keep good history, reject overlapping commands and allow retry", async () => {
  const responses = [
    Response.json(cached("original")),
    Response.json({ message: "Harness busy" }, { status: 503 }),
    Response.json({ message: "Retry unbind" }, { status: 400 }),
    Response.json({ supported: false, snapshot: null }),
    Response.json(cached("fresh")),
    Response.json(detached),
  ]

  using ctx = setup(() => responses.shift()!)
  ctx.select(bound("ses_a"))
  await flush()
  const commands = ctx.model.commands()
  const sync = commands[0]!.onSelect()
  await commands[1]!.onSelect()
  expect(ctx.calls).toHaveLength(2)
  await sync
  expect(ctx.model.view()?.history).toEqual(cached("original"))
  await commands[1]!.onSelect()
  expect(ctx.refresh).toEqual([])
  expect(ctx.errors.map((error) => error instanceof Error && error.message)).toEqual(["Harness busy", "Retry unbind"])
  expect(ctx.model.view()?.history).toEqual(cached("original"))
  await commands[0]!.onSelect()
  expect(ctx.model.view()?.history).toEqual({ ...cached("original"), supported: false })
  await commands[0]!.onSelect()
  expect(ctx.model.view()?.history).toEqual(cached("fresh"))
  await commands[1]!.onSelect()
  expect(ctx.model.view()).toBeUndefined()
  expect(ctx.model.commands()).toEqual([])
})
