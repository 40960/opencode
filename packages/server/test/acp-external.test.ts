import { expect } from "bun:test"
import fs from "node:fs/promises"
import path from "node:path"
import { Context, Effect } from "effect"
import { Database } from "@opencode/core/database/database"
import { SessionAcpExternal } from "@opencode/core/session/acp/external"
import { externalTargetKey } from "@opencode/core/session/acp/mapping"
import { Session } from "@opencode/core/session"
import { AbsolutePath } from "@opencode/core/schema"
import { SessionSchema } from "@opencode/core/session/schema"
import { AcpBackend } from "@opencode/core/session/acp/backend"
import { canonicalPath, connect } from "@opencode/core/session/acp/connection"
import { unmappedTools } from "@opencode/core/session/acp/tool"
import { Provider } from "@opencode/schema/provider"
import { tmpdirScoped } from "../../core/test/fixture/tmpdir"
import { withEnv } from "../../core/test/fixture/env"
import { it } from "../../core/test/lib/effect"
import { serveRoutes } from "./fixture/routes"

const test = process.platform === "win32" ? it.live.skip : it.live

it.live("history and unbind use the wrapper's feature flag even if a different directory is supplied", () =>
  Effect.gen(function* () {
    const tmp = yield* tmpdirScoped()
    const other = yield* tmpdirScoped()
    for (const [directory, enabled] of [
      [tmp.path, false],
      [other.path, true],
    ] as const) {
      yield* Effect.promise(() =>
        Bun.write(
          path.join(directory, "opencode.json"),
          JSON.stringify({ experimental: { acp_external_sessions: enabled } }),
        ),
      )
    }
    const server = yield* serveRoutes({
      database: { path: ":memory:" },
      config: { directory: tmp.path, claude: false },
      fs: { filewatcher: false },
      models: { fetch: false },
    })
    const sessions = Context.get(server.context, Session.Service)
    const session = yield* sessions.create({ location: { directory: AbsolutePath.make(tmp.path) } })
    for (const action of ["history", "history/sync", "unbind"]) {
      const url = new URL(`/api/experimental/acp/sessions/${session.id}/${action}`, "http://opencode.local")
      url.searchParams.set("location[directory]", other.path)
      const res = yield* Effect.promise(() => server.fetch(url, { method: action === "history" ? "GET" : "POST" }))
      expect(res.status).toBe(403)
      expect(yield* Effect.promise(() => res.text())).toContain("acp_external_sessions")
    }
  }),
)

async function writeRecordingAcpAgent(dir: string, logPath: string, otherDir: string, loadOnly = false) {
  const script = path.join(dir, "recording-acp-agent.mjs")
  await fs.writeFile(
    script,
    `
import fs from "node:fs";
import readline from "node:readline";

const logPath = ${JSON.stringify(logPath)};
const targetDir = ${JSON.stringify(dir)};
const otherDir = ${JSON.stringify(otherDir)};
const record = (entry) => fs.appendFileSync(logPath, JSON.stringify(entry) + "\\n");

const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  record({ pid: process.pid, method: msg.method, params: msg.params });

  if (msg.method === "initialize") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: 1,
        _meta: { sessionRead: { supported: fs.existsSync(logPath + ".invalid")
          ? "true" : process.env.TEST_ACP_SECRET_SENTINEL === "do-not-expose-in-provider-api" } },
        agentCapabilities: {
          sessionCapabilities: { list: {}, ...(${loadOnly} ? {} : { resume: {} }) },
          loadSession: ${loadOnly},
        },
      },
    }) + "\\n");
    return;
  }

  if (msg.method === "_session/read") {
    const sessionId = msg.params.sessionId
    if (sessionId !== "ext-target-1" || msg.params.cwd !== fs.realpathSync(targetDir)) throw Error("wrong binding")
    const update = update => process.stdout.write(JSON.stringify({
      jsonrpc: "2.0", method: "session/update", params: { sessionId, update },
    }) + "\\n")
    update({sessionUpdate: "user_message_chunk", content: {type: "text", text: "prior"}})
    update({sessionUpdate: "agent_message_chunk", content: {type: "text", text: "reply"}})
    process.stdout.write(JSON.stringify({jsonrpc: "2.0", id: msg.id, result: {}}) + "\\n")
    return
  }

  if (msg.method === "session/list") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        sessions: [
          { sessionId: "ext-other-project", cwd: otherDir, title: "Other project" },
          { sessionId: "ext-target-1", cwd: targetDir, title: "Saved external thread", updatedAt: "2026-12-12T00:00:00Z" },
        ],
      },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/resume" || msg.method === "session/load") {
    const id = msg.params?.sessionId;
    if (id === "ext-busy" || fs.existsSync(logPath + ".busy")) {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32600, message: "thread_active_writer" },
      }) + "\\n");
      return;
    }
    if (id !== "ext-target-1") {
      process.stdout.write(JSON.stringify({
        jsonrpc: "2.0",
        id: msg.id,
        error: { code: -32602, message: "session not found" },
      }) + "\\n");
      return;
    }
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        sessionId: id,
      },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/new") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: { sessionId: "unexpected-replacement" },
    }) + "\\n");
    return;
  }

  if (msg.method === "session/prompt") {
    const id = msg.params?.sessionId;
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: id,
        update: {
          sessionUpdate: "usage_update",
          used: 195000,
          size: 200000,
        },
      },
    }) + "\\n");
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      method: "session/update",
      params: {
        sessionId: id,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "Resumed reply for " + id },
        },
      },
    }) + "\\n");
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: { stopReason: "end_turn" },
    }) + "\\n");
  }
});
`,
    { mode: 0o755 },
  )
  return script
}

test(
  "lists, lazily attaches, and strictly resumes an external ACP session over HTTP",
  () =>
  Effect.gen(function* () {
    const isolatedHome = yield* tmpdirScoped("opencode-acp-external-home-")
    yield* withEnv(
      {
        HOME: isolatedHome.path,
        XDG_CONFIG_HOME: path.join(isolatedHome.path, ".config"),
        XDG_DATA_HOME: path.join(isolatedHome.path, ".local/share"),
        XDG_CACHE_HOME: path.join(isolatedHome.path, ".cache"),
        XDG_STATE_HOME: path.join(isolatedHome.path, ".local/state"),
        OPENROUTER_API_KEY: undefined,
      },
      () =>
        Effect.gen(function* () {
    const tmp = yield* tmpdirScoped("opencode-acp-external-server-")
    const other = yield* tmpdirScoped("opencode-acp-external-other-")
    const logPath = path.join(tmp.path, "acp-rpc.jsonl")
    const script = yield* Effect.promise(() => writeRecordingAcpAgent(tmp.path, logPath, other.path))

    let accountKey = "primary"
    const recordingBackend: AcpBackend.Descriptor = {
      id: "recording-acp",
      name: "Recording ACP",
      providerID: Provider.ID.make("recording-acp"),
      command: [process.execPath, script],
      resolveAccount: () => ({ key: accountKey }),
      connect,
      loadTools: async () => unmappedTools,
      resolve: (catalog, model) =>
        catalog.some((entry) => entry.providerID === model.providerID && entry.id === model.id) ? {} : undefined,
    }

    yield* Effect.promise(() =>
      Bun.write(
        path.join(tmp.path, "opencode.json"),
        JSON.stringify({
          experimental: { acp_external_sessions: true },
          providers: {
            "recording-acp": {
              package: "",
              models: { default: {} },
            },
          },
        }),
      ),
    )

    const server = yield* serveRoutes(
      {
        database: { path: ":memory:" },
        config: { directory: tmp.path, claude: false },
        fs: { filewatcher: false },
        models: { fetch: false },
      },
      [AcpBackend.node.replace(AcpBackend.layer([recordingBackend]))],
    )

    const request = <T = any>(route: string, options?: { method?: string; body?: object; query?: Record<string, string> }) =>
      Effect.promise(async () => {
        const url = new URL(route, "http://opencode.local")
        url.searchParams.set("location[directory]", tmp.path)
        for (const [k, v] of Object.entries(options?.query ?? {})) url.searchParams.set(k, v)
        const res = await server.fetch(
          url,
          options?.body === undefined
            ? { method: options?.method ?? "GET" }
            : {
                method: options.method ?? "POST",
                headers: { "content-type": "application/json" },
                body: JSON.stringify(options.body),
              },
        )
        const text = await res.text()
        return { status: res.status, body: text ? (JSON.parse(text) as T) : (undefined as T) }
      })

    const readLog = () =>
      Effect.promise(async () => {
        const exists = await Bun.file(logPath).exists()
        if (!exists) return [] as Array<{ pid: number; method: string; params?: Record<string, unknown> }>
        const content = await Bun.file(logPath).text()
        return content
          .trim()
          .split("\n")
          .filter(Boolean)
          .map((line) => JSON.parse(line) as { pid: number; method: string; params?: Record<string, unknown> })
      })

    // 1. Backends endpoint is passive and lists enabled ACP backends generically (clients wait for cold Location providers to load).
    let backendsRes = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
      "/api/experimental/acp/backends",
    )
    for (let attempt = 0; attempt < 50 && backendsRes.body.data.length === 0; attempt++) {
      yield* Effect.sleep("25 millis")
      backendsRes = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
        "/api/experimental/acp/backends",
      )
    }
    expect(backendsRes.status).toBe(200)
    expect(backendsRes.body.data).toEqual([
      { id: "recording-acp", name: "Recording ACP", providerID: "recording-acp" },
    ])
    expect(yield* readLog()).toEqual([])

    // 2. Sessions endpoint uses standard ACP session/list and filters out other projects client-side.
    const listRes = yield* request<{ data: { supportsList: boolean; sessions: Array<{ sessionId: string; title?: string }> } }>(
      "/api/experimental/acp/backends/recording-acp/sessions",
    )
    expect(listRes.status).toBe(200)
    expect(listRes.body.data.supportsList).toBe(true)
    expect(listRes.body.data.sessions.map((s) => s.sessionId)).toEqual(["ext-target-1"])

    const logAfterList = yield* readLog()
    expect(logAfterList.map((e) => e.method)).toEqual(["initialize", "session/list"])

    // 3. Open binds lazily (no new ACP process spawned!) and reopens idempotently.
    const open1 = yield* request<{ session: { id: string; title?: string; model?: { providerID: string; id: string } }; created: boolean }>(
      "/api/experimental/acp/backends/recording-acp/sessions/open",
      { body: { sessionId: "ext-target-1", title: "Saved external thread" } },
    )
    expect(open1.status).toBe(200)
    expect(open1.body.created).toBe(true)
    expect(open1.body.session.title).toBe("Saved external thread")
    expect(open1.body.session.model).toMatchObject({ providerID: "recording-acp", id: "default" })
    expect((yield* readLog()).length).toBe(logAfterList.length)

    const open2 = yield* request<{ session: { id: string }; created: boolean }>(
      "/api/experimental/acp/backends/recording-acp/sessions/open",
      { body: { sessionId: "ext-target-1" } },
    )
    expect(open2.status).toBe(200)
    expect(open2.body.created).toBe(false)
    expect(open2.body.session.id).toBe(open1.body.session.id)

    const history = "/api/experimental/acp/sessions/" + open1.body.session.id + "/history"
    const unsupported = yield* request(history + "/sync", { method: "POST" })
    expect(unsupported.status).toBe(200)
    expect(unsupported.body).toEqual({ supported: false, snapshot: null })
    expect((yield* request(history)).body).toEqual(unsupported.body)
    accountKey = "secondary"
    expect((yield* request(history)).status).toBe(400)
    expect((yield* request(history + "/sync", { method: "POST" })).status).toBe(400)
    accountKey = "primary"
    expect((yield* request(history)).body).toEqual({ supported: null, snapshot: null })
    expect((yield* readLog()).slice(logAfterList.length).map((entry) => entry.method)).toEqual(["initialize"])

    // 4. First real OpenCode prompt resumes ext-target-1 natively (zero session/new).
    const sessions = Context.get(server.context, Session.Service)
    const conflict = yield* SessionAcpExternal.withTargetLease(
      Context.get(server.context, Database.Service).db,
      externalTargetKey(recordingBackend.id, canonicalPath(tmp.path), "ext-target-1", accountKey),
      (message) => new Error(message),
      () => request(`/api/session/${open1.body.session.id}/prompt`, { body: { text: "must not run" } }),
    )
    expect(conflict.status).toBe(409)
    expect(JSON.stringify(conflict.body)).toContain("External ACP target is busy")
    expect(yield* sessions.inbox(SessionSchema.ID.make(open1.body.session.id))).toEqual([])
    const promptRes = yield* request(`/api/session/${open1.body.session.id}/prompt`, {
      body: { text: "continue this thread" },
    })
    expect(promptRes.status).toBe(200)
    yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))

    const msgsRes = yield* request<{ data: Array<{ type: string; content?: Array<{ type: string; text?: string }> }> }>(
      `/api/session/${open1.body.session.id}/message`,
    )
    expect(msgsRes.status).toBe(200)
    const assistant = msgsRes.body.data.find((m) => m.type === "assistant")
    expect(assistant?.content?.some((p) => p.text?.includes("Resumed reply for ext-target-1"))).toBe(true)

    const logAfterPrompt = yield* readLog()
    expect(logAfterPrompt.some((e) => e.method === "session/resume" && e.params?.sessionId === "ext-target-1")).toBe(true)
    expect(logAfterPrompt.some((e) => e.method === "session/new")).toBe(false)
    const promptsAfterFirst = logAfterPrompt.filter((e) => e.method === "session/prompt")
    expect(promptsAfterFirst.length).toBe(1)
    expect(() => process.kill(promptsAfterFirst[0]!.pid, 0)).toThrow(/ESRCH|No such process/i)

    // A native writer takes over between prompts. The same server must restore again,
    // retain the submitted text locally, and never try a replacement session.
    yield* Effect.promise(() => Bun.write(logPath + ".busy", "busy"))
    const draft = "second turn above compaction threshold"
    const blocked = yield* request(`/api/session/${open1.body.session.id}/prompt`, { body: { text: draft } })
    expect(blocked.status).toBe(200)
    yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))
    const blockedLog = (yield* readLog()).slice(logAfterPrompt.length)
    expect(blockedLog.map((entry) => entry.method)).toEqual(["initialize", "session/resume"])
    expect(blockedLog[1]!.params?.sessionId).toBe("ext-target-1")
    expect(() => process.kill(blockedLog[1]!.pid, 0)).toThrow(/ESRCH|No such process/i)
    const messages = yield* request<{ data: Array<{ type: string; text?: string; error?: { message?: string } }> }>(
      `/api/session/${open1.body.session.id}/message`,
    )
    expect(messages.body.data.some((m) => m.type === "user" && m.text === draft)).toBe(true)
    expect(messages.body.data.some((m) => m.error?.message?.includes("thread_active_writer"))).toBe(true)
    yield* Effect.promise(() => fs.unlink(logPath + ".busy"))

    // Despite the above-threshold usage, no automatic compaction or history replay.
    const secondPromptRes = yield* request(`/api/session/${open1.body.session.id}/prompt`, {
      body: { text: draft },
    })
    expect(secondPromptRes.status).toBe(200)
    yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))

    const logAfterSecond = yield* readLog()
    const promptsAfterSecond = logAfterSecond.filter((e) => e.method === "session/prompt")
    expect(promptsAfterSecond.length).toBe(2)
    expect(logAfterSecond.filter((e) => e.method === "session/resume").map((e) => e.params?.sessionId)).toEqual(
      Array(3).fill("ext-target-1"),
    )
    expect(promptsAfterSecond[1]!.params?.sessionId).toBe("ext-target-1")
    expect(JSON.stringify(promptsAfterSecond[1]!.params?.prompt).split(draft)).toHaveLength(2)
    expect(() => process.kill(promptsAfterSecond[1]!.pid, 0)).toThrow(/ESRCH|No such process/i)
    expect(logAfterSecond.some((e) => e.method === "session/new")).toBe(false)

    yield* sessions.compact({ sessionID: SessionSchema.ID.make(open1.body.session.id) })
    yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))
    const compactLog = (yield* readLog()).slice(logAfterSecond.length)
    expect(compactLog.map((e) => e.method)).toEqual(["initialize", "session/resume", "session/prompt"])
    expect(compactLog[1]!.params?.sessionId).toBe("ext-target-1")
    expect(() => process.kill(compactLog[2]!.pid, 0)).toThrow(/ESRCH|No such process/i)

    // 5. Busy writer / bad ID on open + prompt fails cleanly without ever calling session/new.
    const openBusy = yield* request<{ session: { id: string } }>(
      "/api/experimental/acp/backends/recording-acp/sessions/open",
      { body: { sessionId: "ext-busy" } },
    )
    expect(openBusy.status).toBe(200)
    const busyPrompt = yield* request(`/api/session/${openBusy.body.session.id}/prompt`, {
      body: { text: "try while busy" },
    })
    expect(busyPrompt.status).toBe(200)
    yield* sessions.wait(SessionSchema.ID.make(openBusy.body.session.id))

    const busyMsgs = yield* request<{ data: Array<{ type: string; error?: { message?: string } }> }>(
      `/api/session/${openBusy.body.session.id}/message`,
    )
    const busyAssistant = busyMsgs.body.data.find((m) => m.type === "assistant")
    expect(busyAssistant?.error?.message).toContain("thread_active_writer")

    const finalLog = yield* readLog()
    expect(finalLog.some((e) => e.method === "session/new")).toBe(false)

    // 6. Switching an external session to an unrelated non-ACP model fails closed (never falls back to LLM or session/new).
    const switched = yield* request(`/api/session/${open1.body.session.id}/model`, {
      method: "POST",
      body: { model: { providerID: "other-provider", id: "other-model" } },
    })
    expect(switched.status).toBe(204)
    const logBeforeSwitchPrompt = (yield* readLog()).length
    const badModelPrompt = yield* request(`/api/session/${open1.body.session.id}/prompt`, {
      body: { text: "must not route elsewhere" },
    })
    expect(badModelPrompt.status).toBe(200)
    yield* sessions.wait(SessionSchema.ID.make(open1.body.session.id))
    expect((yield* readLog()).length).toBe(logBeforeSwitchPrompt)
        }),
    )
  }),
  15_000,
)

test(
  "discovers, lists, and strictly resumes a config-driven providers.<id>.acp backend with no AcpBackend override",
  () =>
    Effect.gen(function* () {
      const isolatedHome = yield* tmpdirScoped("opencode-acp-config-home-")
      yield* withEnv(
        {
          HOME: isolatedHome.path,
          XDG_CONFIG_HOME: path.join(isolatedHome.path, ".config"),
          XDG_DATA_HOME: path.join(isolatedHome.path, ".local/share"),
          XDG_CACHE_HOME: path.join(isolatedHome.path, ".cache"),
          XDG_STATE_HOME: path.join(isolatedHome.path, ".local/state"),
          OPENROUTER_API_KEY: undefined,
        },
        () =>
          Effect.gen(function* () {
            const tmp = yield* tmpdirScoped("opencode-acp-config-server-")
            const other = yield* tmpdirScoped("opencode-acp-config-other-")
            const logPath = path.join(tmp.path, "acp-config-rpc.jsonl")
            const script = yield* Effect.promise(() => writeRecordingAcpAgent(tmp.path, logPath, other.path, true))

            yield* Effect.promise(() =>
              Bun.write(
                path.join(tmp.path, "opencode.json"),
                JSON.stringify({
                  experimental: { acp_external_sessions: true },
                  providers: {
                    "custom-acp": {
                      name: "Custom ACP",
                      acp: {
                        command: [process.execPath, script],
                        env: {
                          TEST_ACP_SECRET_SENTINEL: "do-not-expose-in-provider-api",
                        },
                      },
                    },
                  },
                }),
              ),
            )

            // Zero AcpBackend overrides: discovered purely from opencode.json!
            const server = yield* serveRoutes({
              database: { path: ":memory:" },
              config: { directory: tmp.path, claude: false },
              fs: { filewatcher: false },
              models: { fetch: false },
            })

            const request = <T = any>(route: string, body?: object) =>
              Effect.promise(async () => {
                const url = new URL(route, "http://opencode.local")
                url.searchParams.set("location[directory]", tmp.path)
                const res = await server.fetch(
                  url,
                  body === undefined
                    ? { method: "GET" }
                    : {
                        method: "POST",
                        headers: { "content-type": "application/json" },
                        body: JSON.stringify(body),
                      },
                )
                const text = await res.text()
                return { status: res.status, body: text ? (JSON.parse(text) as T) : (undefined as T) }
              })

            let backends = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
              "/api/experimental/acp/backends",
            )
            for (let attempt = 0; attempt < 50 && !backends.body.data.some((b) => b.id === "custom-acp"); attempt++) {
              yield* Effect.sleep("25 millis")
              backends = yield* request<{ data: Array<{ id: string; name: string; providerID: string }> }>(
                "/api/experimental/acp/backends",
              )
            }
            expect(backends.status).toBe(200)
            expect(backends.body.data).toContainEqual({
              id: "custom-acp",
              name: "Custom ACP",
              providerID: "custom-acp",
            })

            // Public /api/provider must NEVER expose server-side ACP command or env values.
            const providersRes = yield* request<{ data: Array<Record<string, unknown>> }>("/api/provider")
            expect(providersRes.status).toBe(200)
            const serializedProviders = JSON.stringify(providersRes.body)
            expect(serializedProviders).not.toContain("do-not-expose-in-provider-api")
            expect(serializedProviders).not.toContain(script)
            const customProvider = providersRes.body.data.find((p) => p.id === "custom-acp")
            expect(customProvider).toBeDefined()
            expect(customProvider?.acp).toBeUndefined()

            const listed = yield* request<{ data: { supportsList: boolean; sessions: Array<{ sessionId: string }> } }>(
              "/api/experimental/acp/backends/custom-acp/sessions",
            )
            expect(listed.status).toBe(200)
            expect(listed.body.data.sessions.map((s) => s.sessionId)).toEqual(["ext-target-1"])

            const opened = yield* request<{
              session: { id: string; model?: { providerID: string; id: string } }
              created: boolean
            }>("/api/experimental/acp/backends/custom-acp/sessions/open", {
              sessionId: "ext-target-1",
              title: "Config thread",
            })
            expect(opened.status).toBe(200)
            expect(opened.body.created).toBe(true)
            expect(opened.body.session.model).toMatchObject({ providerID: "custom-acp", id: "default" })

            const sessions = Context.get(server.context, Session.Service)
            const route = "/api/experimental/acp/sessions/" + opened.body.session.id
            const before = yield* request(route + "/history")
            expect(before.status).toBe(200)
            expect(before.body).toEqual({ supported: null, snapshot: null })
            const synced = yield* request(route + "/history/sync", {
              sessionId: "not-the-target",
              cwd: other.path,
              backendID: "other",
              command: ["ignored"],
            })
            expect(synced.status).toBe(200)
            expect(synced.body).toEqual({
              supported: true,
              snapshot: {
                version: 1,
                entries: [
                  { type: "user", text: "prior" },
                  { type: "assistant", text: "reply" },
                ],
              },
              syncedAt: expect.any(Number),
            })
            expect((yield* request(route + "/history")).body).toEqual(synced.body)
            yield* Effect.promise(() => Bun.write(logPath + ".invalid", "invalid capability"))
            const malformed = yield* request(route + "/history/sync", {})
            expect(malformed.status).toBe(503)
            expect(malformed.body.message).toContain("capability")
            expect((yield* request(route + "/history")).body).toEqual(synced.body)
            yield* Effect.promise(() => fs.unlink(logPath + ".invalid"))
            const empty = yield* request(`/api/session/${opened.body.session.id}/message`)
            expect(empty.body.data).toEqual([])
            const promptRes = yield* request(`/api/session/${opened.body.session.id}/prompt`, {
              text: "hello config acp",
            })
            expect(promptRes.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(opened.body.session.id))

            const msgs = yield* request<{ data: Array<{ type: string; content?: Array<{ type: string; text?: string }> }> }>(
              `/api/session/${opened.body.session.id}/message`,
            )
            const assistant = msgs.body.data.find((m) => m.type === "assistant")
            expect(assistant?.content?.some((p) => p.text?.includes("Resumed reply for ext-target-1"))).toBe(true)

            const followUp = yield* request(`/api/session/${opened.body.session.id}/prompt`, { text: "continue" })
            expect(followUp.status).toBe(200)
            yield* sessions.wait(SessionSchema.ID.make(opened.body.session.id))
            const logContent = yield* Effect.promise(() => Bun.file(logPath).text())
            const methods = logContent
              .trim()
              .split("\n")
              .filter(Boolean)
              .map((line) => (JSON.parse(line) as { method: string }).method)
            expect(methods).toEqual([
              "initialize", "session/list",
              "initialize", "_session/read",
              "initialize",
              "initialize", "session/load", "session/prompt",
              "initialize", "session/load", "session/prompt",
            ])
            const reader = JSON.parse(logContent.trim().split("\n")[3])
            expect(() => process.kill(reader.pid, 0)).toThrow(/ESRCH|No such process/i)
            const detached = yield* request(route + "/unbind", {})
            expect(detached.status).toBe(200)
            expect(detached.body).toEqual({ sessionID: opened.body.session.id, detached: true })
            const id = SessionSchema.ID.make(opened.body.session.id)
            expect((yield* sessions.get(id)).metadata).toEqual({ acpDetached: true })
            expect((yield* request(route + "/history")).status).toBe(400)
            expect((yield* request(route + "/history/sync", {})).status).toBe(400)
            expect((yield* request(route + "/unbind", {})).status).toBe(400)
            expect(yield* Effect.promise(() => Bun.file(logPath).text())).toBe(logContent)
            const local = yield* request(`/api/session/${id}/prompt`, { text: "ordinary ACP" })
            expect(local.status).toBe(200)
            yield* sessions.wait(id)
            const after = yield* Effect.promise(() => Bun.file(logPath).text())
            const calls = after
              .slice(logContent.length)
              .trim()
              .split("\n")
              .map((line) => JSON.parse(line))
            expect(calls.map((call) => call.method)).toEqual(["initialize", "session/new", "session/prompt"])
            expect(calls[2].params.sessionId).not.toBe("ext-target-1")
            yield* sessions.remove(id)
            expect((yield* request(route + "/history")).status).toBe(404)
            expect((yield* request(route + "/history/sync", {})).status).toBe(404)
            expect((yield* request(route + "/unbind", {})).status).toBe(404)
            const reopened = yield* request("/api/experimental/acp/backends/custom-acp/sessions/open", {
              sessionId: "ext-target-1",
            })
            expect(reopened.body.created).toBe(true)
            expect(reopened.body.session.id).not.toBe(opened.body.session.id)
            const unlisted = yield* request("/api/experimental/acp/backends/custom-acp/sessions/open", {
              sessionId: "ext-other-project",
            })
            const rejected = yield* request(
              "/api/experimental/acp/sessions/" + unlisted.body.session.id + "/history/sync",
              {},
            )
            expect(rejected.status).toBe(503)
            expect(rejected.body.message).toContain("scope unconfirmed")
            const end = yield* Effect.promise(() => Bun.file(logPath).text())
            expect(JSON.parse(end.slice(after.length)).method).toBe("initialize")
          }),
      )
    }),
  15_000,
)
