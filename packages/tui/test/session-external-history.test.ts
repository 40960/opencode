import { expect, test } from "bun:test"
import { InputRenderable, type Renderable, ScrollBoxRenderable } from "@opentui/core"
import { createExternalHistory } from "@opencode/client/solid"
import { createRoot, createSignal } from "solid-js"
import { createAppFixture } from "./fixture/app"
import { createApi, createFetch, directory, json } from "./fixture/tui-client"
import { turn, until } from "./fixture/turn"

const session = {
  id: "ses_bound",
  title: "Bound wrapper",
  projectID: "project",
  location: { directory },
  cost: 0,
  tokens: { input: 0, output: 0, reasoning: 0, cache: { read: 0, write: 0 } },
  time: { created: 0, updated: 0 },
  metadata: { acpExternal: { backendName: "Codex CLI", sessionId: "opaque" } },
}

const snapshot = {
  supported: true,
  syncedAt: 1700000000000,
  snapshot: {
    version: 1,
    entries: [
      { type: "user", text: "Remote prompt" },
      { type: "thought", text: "Checking files" },
      { type: "tool_call", toolCallId: "tool-1", title: "Read file", status: "completed" },
      { type: "assistant", text: "Remote answer" },
    ],
  },
}

const prefix = `/api/experimental/acp/sessions/${session.id}`

async function mount(enabled: boolean, history: () => Response | Promise<Response>, count = 1) {
  const calls: string[] = []
  const sync = [
    json({ message: "Harness offline" }, { status: 503 }),
    json({ supported: false, snapshot: null }),
    json({ ...snapshot, snapshot: { version: 1, entries: [{ type: "assistant", text: "Updated answer" }] } }),
  ]
  let refreshed = false
  const app = await createAppFixture({
    height: 36,
    config: { animations: false, tabs: { mode: "off" }, experimental: { acp_external_sessions: enabled } },
    args: { sessionID: session.id },
    fetch: (url, request) => {
      const path = url.pathname
      if (path === "/api/session") return json({ data: [session], cursor: {} })
      if (path === `/api/session/${session.id}`) {
        refreshed = calls.includes("POST /unbind")
        return json({ data: refreshed ? { ...session, metadata: { acpDetached: true } } : session })
      }
      if (path === `/api/session/${session.id}/message`)
        return json({
          data: Array.from({ length: count }, (_, index) => ({
            id: `message-${index}`,
            type: "user",
            text: `Local prompt ${index}`,
            time: { created: index + 1 },
          })).reverse(),
          cursor: {},
        })
      if (path.startsWith(`/api/session/${session.id}/`)) return json({ data: [], cursor: {} })
      if (!path.startsWith(prefix)) return
      calls.push(`${request.method} ${path.slice(prefix.length)}`)
      if (path === `${prefix}/history`) return history()
      if (path === `${prefix}/history/sync`) return sync.shift()
      if (path === `${prefix}/unbind`) return json({ detached: true, sessionID: session.id })
    },
  })
  return {
    app,
    calls,
    sync,
    refreshed: () => refreshed,
    async search(query: string) {
      app.mockInput.pressKey("p", { ctrl: true })
      await app.waitForFrame(
        (frame) => frame.includes("Commands") && app.renderer.currentFocusedRenderable instanceof InputRenderable,
      )
      await app.mockInput.typeText(query)
      await app.renderOnce()
    },
    [Symbol.asyncDispose]: app[Symbol.asyncDispose],
  }
}

test("real session transcript keeps local messages separate across failed, unsupported and successful sync, then detaches", async () => {
  await using ctx = await mount(true, () => json(snapshot))
  const app = ctx.app
  await app.ready
  await app.waitForFrame((frame) => frame.includes("Local prompt") && frame.includes("Remote answer"))
  const frame = app.captureCharFrame()
  expect(frame).toContain("External history · Codex CLI · Read-only")
  expect(frame).toContain("Synced ")
  expect(frame).toContain("User · Remote prompt")
  expect(frame).toContain("Thought · Checking files")
  expect(frame).toContain("Tool · Read file (completed)")
  expect(frame).toContain("Assistant · Remote answer")
  expect(frame.indexOf("Remote answer")).toBeLessThan(frame.indexOf("Local prompt"))
  expect(ctx.calls).toEqual(["GET /history"])
  for (const outcome of ["Harness offline", "Passive history sync is not supported", "Updated answer"]) {
    await ctx.search("sync external history")
    await app.waitForFrame((text) => text.includes("Sync external history"))
    app.mockInput.pressEnter()
    await app.waitForFrame((text) => text.includes(outcome) && text.includes("Local prompt"))
    expect(app.captureCharFrame().includes("Remote answer")).toBe(outcome !== "Updated answer")
  }
  await ctx.search("unbind external session")
  await app.waitForFrame((text) => text.includes("Unbind external session"))
  app.mockInput.pressEnter()
  await until(ctx.refreshed)
  await app.waitForFrame((text) => text.includes("Local prompt") && !text.includes("External history ·"))
  expect(app.captureCharFrame()).not.toContain("Updated answer")
  expect(ctx.calls).toEqual([
    "GET /history",
    "POST /history/sync",
    "POST /history/sync",
    "POST /history/sync",
    "POST /unbind",
  ])
  await ctx.search("external")
  expect(app.captureCharFrame()).not.toContain("Unbind external session")
  expect(app.captureCharFrame()).not.toContain("Sync external history")
})

test.each(["reading", "bottom"])(
  "local viewport follows %s across delayed cache, sync growth/shrink and unbind",
  async (mode) => {
    const pending = Promise.withResolvers<Response>()
    await using ctx = await mount(true, () => pending.promise, 16)
    const { app } = ctx
    ctx.sync.unshift(
      json({ ...snapshot, snapshot: { version: 1, entries: Array(4).fill(snapshot.snapshot.entries).flat() } }),
      json(snapshot),
    )
    await app.waitForFrame((frame) => frame.includes("Local prompt 15"))
    const find = (node: Renderable): ScrollBoxRenderable | undefined =>
      node instanceof ScrollBoxRenderable && node.getRenderable("message-15")
        ? node
        : node.getChildren().map(find).find(Boolean)
    const scroll = find(app.renderer.root)!
    scroll.scrollTo(0)
    await app.waitForFrame((frame) => frame.includes("Local prompt 0"))
    scroll.scrollTo(mode === "bottom" ? scroll.scrollHeight : 14)
    await app.waitForVisualIdle()
    const visible = () =>
      app
        .captureCharFrame()
        .split("\n")
        .flatMap((line, y) => {
          const row = line.match(/Local prompt \d+/)
          return row ? [[row[0], y]] : []
        })
    const before = visible()
    const height = scroll.scrollHeight
    pending.resolve(json(snapshot))
    await until(() => scroll.scrollHeight > height)
    await app.waitForVisualIdle()
    const inserted = visible()
    const cacheHeight = scroll.scrollHeight
    const command = async (query: string) => {
      const count = ctx.calls.length
      await ctx.search(query)
      app.mockInput.pressEnter()
      await until(() => ctx.calls.length > count)
      await app.waitForVisualIdle()
    }
    await command("sync external history")
    const expanded = visible()
    expect(scroll.scrollHeight).toBeGreaterThan(cacheHeight)
    await command("sync external history")
    const shrunk = visible()
    expect(scroll.scrollHeight).toBe(cacheHeight)
    await command("unbind external session")
    expect(scroll.scrollHeight).toBe(height)
    expect(before.length).toBeGreaterThan(2)
    expect([inserted, expanded, shrunk, visible()]).toEqual([before, before, before, before])
  },
)

test("a newly attached wrapper with no local messages offers explicit sync without starting one", async () => {
  await using ctx = await mount(true, () => json({ supported: null, snapshot: null }), 0)
  await ctx.app.ready
  await ctx.app.waitForFrame((frame) => frame.includes("Use “Sync external history”"))
  expect(ctx.app.captureCharFrame()).toContain("External history · Codex CLI · Read-only")
  expect(ctx.app.captureCharFrame()).not.toContain("Synced ")
  expect(ctx.calls).toEqual(["GET /history"])
})

test.each([403, 404, "disabled"] as const)("local messages remain usable without history: %s", async (status) => {
  await using ctx = await mount(status !== "disabled", () =>
    json(
      { _tag: status === 403 ? "ForbiddenError" : "SessionNotFoundError", message: "Cannot read snapshot" },
      { status: status === "disabled" ? 403 : status },
    ),
  )
  await ctx.app.ready
  await ctx.app.waitForFrame((frame) => frame.includes("Local prompt"))
  expect(ctx.calls).toEqual(status === "disabled" ? [] : ["GET /history"])
  expect(ctx.app.captureCharFrame()).not.toContain("Cannot read snapshot")
  expect(ctx.app.captureCharFrame()).not.toContain("External history")
  await ctx.search("external")
  const frame = ctx.app.captureCharFrame()
  expect(frame).not.toContain("Sync external history")
  expect(frame).not.toContain("Unbind external session")
})

test.each(["history", "history/sync", "unbind"])(
  "discard late %s results and callbacks on session switch",
  async (path) => {
    const pending = Promise.withResolvers<Response>()
    const events: string[] = []
    const calls: string[] = []
    const api = createApi(
      createFetch((url) => {
        calls.push(url.pathname)
        if (url.pathname === `${prefix}/${path}`) return pending.promise
        return json({ supported: null, snapshot: null })
      }).fetch,
    )
    using ctx = createRoot((dispose) => {
      const [id, select] = createSignal(session.id)
      const view = createExternalHistory({
        api: () => api.experimental.acp,
        session: () => ({ ...session, id: id() }),
        on: () => () => {},
        sessions: {
          detachExternal: (id) => events.push(id),
          invalidate: (id) => events.push(id),
          sync: async (id) => {
            events.push(id)
          },
        },
        onSync: () => events.push("synced"),
        onError: () => events.push("failed"),
      })
      return { select, view, [Symbol.dispose]: dispose }
    })
    await turn()
    const old = ctx.view()
    const action = path === "unbind" ? old?.unbind() : old?.sync()
    expect(calls).toContain(`${prefix}/${path}`)
    ctx.select("ses_next")
    await turn()
    expect(ctx.view()?.sessionID).toBe("ses_next")
    pending.resolve(json(path === "unbind" ? { detached: true, sessionID: session.id } : snapshot))
    await action
    await turn()
    expect(ctx.view()?.history).toEqual({ supported: null, snapshot: null })
    expect(events).toEqual([])
  },
)
