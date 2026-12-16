import { expect } from "bun:test"
import path from "node:path"
import { eq, sql } from "drizzle-orm"
import { Effect, Exit, Fiber, Layer, Schedule } from "effect"
import { TestClock } from "effect/testing"
import { Provider } from "@opencode/schema/provider"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Bus } from "../src/bus.js"
import { Database } from "../src/database/database.js"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { KV } from "../src/kv.js"
import { Location } from "../src/location.js"
import { AbsolutePath } from "../src/schema.js"
import { Session } from "../src/session.js"
import { AcpBackend } from "../src/session/acp/backend.js"
import { canonicalPath } from "../src/session/acp/connection.js"
import { SessionAcpExternal } from "../src/session/acp/external.js"
import {
  externalBindingKey,
  externalTargetKey,
  mappingKey,
  pendingKey,
  unsentSteerKey,
} from "../src/session/acp/mapping.js"
import { snapshotKey } from "../src/session/acp/snapshot.js"
import { SessionMessageTable } from "../src/session/sql.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { testEffect } from "./lib/effect.js"

const app = (file?: string) =>
  AppNodeBuilder.build(LayerNode.group([Session.node, KV.node, Database.node, Bus.node, Location.node]), [
    Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") })),
    Database.node.replace(Database.configured({ path: file })),
  ])
const it = testEffect(app())

const agent = `
import fs from "node:fs"
import readline from "node:readline"
const encode = frame => JSON.stringify({ jsonrpc: "2.0", ...frame }) + "\\n"
const write = frame => process.stdout.write(encode(frame))
const mode = process.env.MODE
const status = {method: "auth/status_update", params: {status: "ready"}}
const fragment = encode(mode === "early-update" ? {method: "session/update", params: {
  sessionId: " thread-1 ", update: {sessionUpdate: "agent_message_chunk", content: {type: "text", text: "early"}}
}} : status)
readline.createInterface({ input: process.stdin }).on("line", line => {
  const {id, method, params} = JSON.parse(line)
  fs.appendFileSync("rpc", JSON.stringify({pid: process.pid, method, params}) + "\\n")
  if (mode === "notifications") {
    write({...status, method: "_auth/status_update"})
    write(status)
    write({method: "adapter/status", params: ["ready"]})
    write({method: "adapter/ready"})
  }
  if (method === "initialize") {
    const sessionRead = mode === "bad-capability" ? "yes" :
      mode === "bad-supported" ? {supported: "true"} : {supported: mode !== "unsupported"}
    const _meta = mode === "no-meta" ? undefined : mode === "no-capability" ? {} : {sessionRead}
    const response = {id, result: {protocolVersion: 1, agentCapabilities: {loadSession: true}, _meta}}
    if (mode === "init-tail") process.stdout.write(encode(response) + encode(status))
    else if (mode === "init-request") process.stdout.write(encode(response) + encode({...status, id: 43}))
    else if (mode === "fragmented" || mode === "early-update") process.stdout.write(encode(response) + fragment.slice(0, 12))
    else write(response)
    return
  }
  if (method !== "_session/read") throw Error("unexpected " + method)
  if (mode === "fragmented" || mode === "early-update") process.stdout.write(fragment.slice(12))
  const update = (update, sessionId = params.sessionId) => write({method: "session/update", params: {sessionId, update}})
  const text = (sessionUpdate, text) => update({sessionUpdate, content: {type: "text", text}})
  const valid = ["ok", "notifications", "joined-status", "split-status", "init-tail", "fragmented"]
  text("user_message_chunk", valid.includes(mode) ? "hello" : "partial")
  if (mode === "request") write({...status, id: 44})
  if (mode === "invalid-method") write({method: 123})
  if (mode === "invalid-params") write({...status, params: "ready"})
  if (mode === "invalid-result") write({...status, result: {}})
  if (mode === "invalid-session") write({method: "session/update", params: {sessionId: params.sessionId}})
  if (mode === "non-object") process.stdout.write("null\\n")
  if (mode === "invalid") process.stdout.write("{broken\\n")
  if (mode === "error") write({id, error: {code: -32000, message: "failed"}})
  if (mode === "bad-id") write({id: 20, result: {}})
  if (mode === "bad-chunk") text("agent_message_chunk", 1)
  if (mode === "foreign") update({sessionUpdate: "agent_message_chunk", content: {type: "text", text: "bad"}}, "foreign")
  if (mode === "bytes") process.stdout.write("x".repeat(9 * 1024 * 1024))
  if (mode === "entries") for (let i = 0; i < 10001; i++) text("agent_message_chunk", "x")
  if (mode === "hang") return
  text("agent_message_chunk", "answer")
  text("agent_thought_chunk", "thinking")
  update({sessionUpdate: "tool_call", toolCallId: "t1", title: "Check", status: "pending"})
  update({sessionUpdate: "tool_call_update", toolCallId: "t1", status: "completed"})
  if (mode === "pause") {
    const timer = setInterval(() => {
      if (!fs.existsSync("release")) return
      clearInterval(timer)
      write({id, result: {}})
    }, 5)
    return
  }
  const response = {id, result: mode === "cwd" ? {cwd: "/other"} : {}}
  if (mode === "fragmented") {
    process.stdin.once("end", () => process.stdout.write(encode(status).slice(12)))
    process.stdout.write(encode(response) + encode(status).slice(0, 12))
    return
  }
  if (mode.startsWith("joined-") || mode.startsWith("split-")) {
    const tail = {
      status: encode(status),
      request: encode({...status, id: 44}),
      invalid: "{broken\\n",
      incomplete: "{broken",
      update: encode({method: "session/update", params: {sessionId: params.sessionId,
        update: {sessionUpdate: "agent_message_chunk", content: {type: "text", text: "late"}}}}),
    }[mode.split("-")[1]]
    if (mode.startsWith("joined-")) process.stdout.write(encode(response) + tail)
    else {
      // EOF on stdin proves the reader already received the response in a separate chunk.
      process.stdin.once("end", () => process.stdout.write(tail))
      write(response)
    }
    return
  }
  write(response)
})
`

const fixture = Effect.gen(function* () {
  const dir = (yield* tmpdirScoped()).path
  const cwd = canonicalPath(dir)
  const script = path.join(dir, "agent.mjs")
  yield* Effect.promise(() => Bun.write(script, agent))
  const state = { account: "alpha", mode: "ok" }
  const sessionId = " thread-1 "
  const backend: AcpBackend.Descriptor = {
    id: "recording",
    name: "Recording",
    providerID: Provider.ID.make("recording"),
    command: [process.execPath, script],
    connect: async () => {
      throw new Error("unexpected writer")
    },
    loadTools: async () => {
      throw new Error("unexpected tools")
    },
    resolve: () => ({}),
    resolveAccount: () => ({ key: state.account, env: { ...process.env, MODE: state.mode } }),
    listSessions: async (_command, _cwd, _signal, options) =>
      options?.cursor === "page-2"
        ? { supportsList: true, sessions: [{ sessionId: "later", cwd }] }
        : { supportsList: true, sessions: [{ sessionId, cwd }], nextCursor: "page-2" },
  }
  const location = yield* Location.Service
  const layer = Layer.merge(
    Layer.succeed(Location.Service, { ...location, directory: AbsolutePath.make(dir) }),
    AcpBackend.layer([backend]),
  )
  const kv = yield* KV.Service
  const sessions = yield* Session.Service
  const { db } = yield* Database.Service
  yield* SessionAcpExternal.listExternalSessions({ backendID: backend.id }).pipe(Effect.provide(layer))
  const open = SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId }).pipe(Effect.provide(layer))
  const id = (yield* open).session.id
  const log = Effect.promise(async () => {
    const file = Bun.file(path.join(dir, "rpc"))
    if (!(await file.exists())) return []
    return (await file.text())
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line) as { pid: number; method: string; params: unknown })
  })
  const messages = db
    .select()
    .from(SessionMessageTable)
    .where(eq(SessionMessageTable.session_id, id))
    .all()
    .pipe(Effect.orDie)
  const sync = SessionAcpExternal.history(id, true).pipe(Effect.provide(layer))
  const wrongDirectory = SessionAcpExternal.history(id, true).pipe(
    Effect.provideService(Location.Service, location),
    Effect.provide(layer),
  )
  const get = SessionAcpExternal.history(id).pipe(Effect.provide(layer))
  const key = mappingKey(id, backend.id)
  const target = externalTargetKey(backend.id, cwd, sessionId, state.account)
  const started = log.pipe(
    Effect.repeat({ until: (calls) => calls.length === 4, schedule: Schedule.spaced("5 millis") }),
    Effect.timeout("3 seconds"),
  )
  return {
    id,
    layer,
    kv,
    db,
    sessions,
    log,
    sync,
    get,
    messages,
    state,
    open,
    key,
    target,
    cwd,
    sessionId,
    started,
    wrongDirectory,
  }
})

it.live("three full passive reads replace immutable display data without writing messages or checkpoints", () =>
  Effect.gen(function* () {
    const { id, kv, sync, get, messages, log, key, sessionId, cwd, sessions } = yield* fixture
    const checkpoint = { sessionId, cursor: "existing", accountKey: "alpha" }
    yield* kv.set(key, checkpoint)
    expect(yield* get).toEqual({ supported: null, snapshot: null })
    expect(yield* log).toEqual([])
    for (let i = 0; i < 3; i++) {
      const result = yield* sync
      expect(result.supported).toBe(true)
      expect(result.syncedAt).toBeNumber()
      expect(result.snapshot).toEqual({
        version: 1,
        entries: [
          { type: "user", text: "hello" },
          { type: "assistant", text: "answer" },
          { type: "thought", text: "thinking" },
          { type: "tool_call", toolCallId: "t1", title: "Check", status: "completed" },
        ],
      })
      expect(Object.isFrozen(result.snapshot?.entries[0])).toBe(true)
      expect(yield* get).toEqual(result)
      expect(yield* messages).toEqual([])
      expect(yield* kv.get(key)).toEqual(checkpoint)
      const calls = (yield* log).slice(i * 2)
      expect(calls.map((c) => c.method)).toEqual(["initialize", "_session/read"])
      expect(calls[1].params).toEqual({ sessionId, cwd })
      expect(calls[0].pid).toBe(calls[1].pid)
      expect(() => process.kill(calls[0].pid, 0)).toThrow()
    }
    expect(yield* kv.get(snapshotKey(id))).toBeDefined()
    yield* sessions.remove(id)
    expect(yield* kv.get(snapshotKey(id))).toBeUndefined()
  }),
)

it.live("connection notifications during both RPCs never enter history; requests and invalid frames still fail", () =>
  Effect.gen(function* () {
    const { state, sync, get, log } = yield* fixture
    const baseline = yield* sync
    state.mode = "notifications"
    const replay = yield* sync
    expect(replay.snapshot).toEqual(baseline.snapshot)
    expect((yield* log).slice(2).map((c) => c.method)).toEqual(["initialize", "_session/read"])
    state.mode = "init-request"
    expect((yield* sync.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.BackendUnavailableError")
    expect((yield* log).slice(4).map((c) => c.method)).toEqual(["initialize"])
    for (const mode of [
      "request",
      "invalid-method",
      "invalid-params",
      "invalid-result",
      "invalid-session",
      "early-update",
      "non-object",
    ]) {
      state.mode = mode
      expect((yield* sync.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.BackendUnavailableError")
      expect(yield* get).toEqual(replay)
    }
  }),
)

it.live("trailing connection notifications are harmless across response and stdout boundaries", () =>
  Effect.gen(function* () {
    const { state, sync } = yield* fixture
    const baseline = yield* sync
    for (const mode of ["joined-status", "split-status", "init-tail", "fragmented"]) {
      state.mode = mode
      expect((yield* sync).snapshot).toEqual(baseline.snapshot)
    }
  }),
)

it.live("trailing requests, malformed frames and session updates fail in the same or a later write", () =>
  Effect.gen(function* () {
    const { state, sync, get } = yield* fixture
    const baseline = yield* sync
    for (const tail of ["request", "invalid", "incomplete", "update"]) {
      for (const delivery of ["joined", "split"]) {
        state.mode = `${delivery}-${tail}`
        expect((yield* sync.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.BackendUnavailableError")
        expect(yield* get).toEqual(baseline)
      }
    }
  }),
)

it.live("malformed capability negotiation cannot replace a successful snapshot", () =>
  Effect.gen(function* () {
    const { state, sync, get, log } = yield* fixture
    const baseline = yield* sync
    for (const mode of ["bad-supported", "bad-capability"]) {
      state.mode = mode
      expect((yield* sync.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.BackendUnavailableError")
      expect(yield* get).toEqual(baseline)
    }
    for (const mode of ["unsupported", "no-meta", "no-capability"]) {
      state.mode = mode
      expect(yield* sync).toEqual({ supported: false, snapshot: null })
    }
    expect((yield* log).slice(2).map((c) => c.method)).toEqual(Array(5).fill("initialize"))
  }),
)

it.live("open before page two persists exact account and ownership evidence for a fresh KV service", () =>
  Effect.gen(function* () {
    const { kv, db, layer, state, cwd, log } = yield* fixture
    const backendID = "recording"
    const opened = yield* SessionAcpExternal.openExternalSession({ backendID, sessionId: "later" }).pipe(
      Effect.provide(layer),
    )
    const id = opened.session.id
    const key = externalBindingKey(id)
    const target = externalTargetKey(backendID, cwd, "later", "alpha")
    const original = yield* kv.get(key)
    const list = SessionAcpExternal.listExternalSessions({ backendID, cursor: "page-2" }).pipe(Effect.provide(layer))
    state.account = "beta"
    yield* list
    expect(yield* kv.get(key)).toEqual(original)
    state.account = "alpha"
    yield* kv.set(target, "another-owner")
    yield* list
    expect(yield* kv.get(key)).toEqual(original)
    yield* kv.set(target, id)
    yield* list
    const fresh = yield* KV.Service.pipe(
      Effect.provide(
        Layer.fresh(AppNodeBuilder.build(KV.node, [Database.node.replace(Layer.succeed(Database.Service, { db }))])),
      ),
    )
    expect(fresh).not.toBe(kv)
    expect(yield* fresh.get(key)).toMatchObject({ listed: true, sessionId: "later", accountKey: "alpha" })
    const result = yield* SessionAcpExternal.history(id, true).pipe(
      Effect.provide(layer),
      Effect.provideService(KV.Service, fresh),
    )
    expect(result.supported).toBe(true)
    expect((yield* log).map((c) => c.method)).toEqual(["initialize", "_session/read"])
  }),
)

it.live("unsupported passive read is cached without load, resume, or any other RPC", () =>
  Effect.gen(function* () {
    const { state, sync, get, log } = yield* fixture
    state.mode = "unsupported"
    expect(yield* sync).toEqual({ supported: false, snapshot: null })
    expect(yield* get).toEqual({ supported: false, snapshot: null })
    expect((yield* log).map((c) => c.method)).toEqual(["initialize"])
  }),
)

it.live("malformed frames, handler failures, RPC errors, foreign data and oversized replays discard staging", () =>
  Effect.gen(function* () {
    const { sync, state, get, log } = yield* fixture
    const previous = yield* sync
    for (const mode of ["invalid", "error", "bad-id", "bad-chunk", "foreign", "cwd", "entries", "bytes"]) {
      state.mode = mode
      const failure = yield* sync.pipe(Effect.flip)
      expect(failure._tag).toBe("SessionAcpExternal.BackendUnavailableError")
      if (mode === "entries") expect(failure.message).toContain("update limit")
      if (mode === "bytes") expect(failure.message).toContain("byte limit")
      expect(yield* get).toEqual(previous)
      const last = (yield* log).at(-1)!
      expect(() => process.kill(last.pid, 0)).toThrow()
    }
  }),
)

it.live("interrupt joins the owned reader; an account change invalidates rather than serving stale history", () =>
  Effect.gen(function* () {
    const { id, kv, sync, get, log, state, started } = yield* fixture
    const previous = yield* sync
    state.mode = "hang"
    const running = yield* sync.pipe(Effect.forkChild)
    const calls = yield* started
    yield* Fiber.interrupt(running)
    expect(() => process.kill(calls[3].pid, 0)).toThrow()
    expect(yield* get).toEqual(previous)
    state.account = "beta"
    expect((yield* sync.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.AccountContextMismatchError")
    expect((yield* get.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.AccountContextMismatchError")
    expect(yield* kv.get(snapshotKey(id))).toBeUndefined()
    expect(yield* log).toEqual(calls)
    state.account = "alpha"
    expect((yield* get).snapshot).toBeNull()
  }),
)

it.effect("timeout joins teardown and retains the last complete snapshot", () =>
  Effect.gen(function* () {
    const { sync, get, state, started } = yield* fixture
    const previous = yield* sync
    state.mode = "hang"
    const running = yield* sync.pipe(Effect.flip, Effect.forkChild)
    const calls = yield* TestClock.withLive(started)
    yield* TestClock.adjust("31 seconds")
    expect((yield* Fiber.join(running)).message).toContain("timed out")
    expect(() => process.kill(calls[3].pid, 0)).toThrow()
    expect(yield* get).toEqual(previous)
  }),
)

it.live("an account change during replay invalidates the old snapshot and discards the new one", () =>
  Effect.gen(function* () {
    const { id, kv, sync, cwd, state, started } = yield* fixture
    yield* sync
    state.mode = "pause"
    const running = yield* sync.pipe(Effect.flip, Effect.forkChild)
    yield* started
    state.account = "beta"
    yield* Effect.promise(() => Bun.write(path.join(cwd, "release"), ""))
    expect((yield* Fiber.join(running))._tag).toBe("SessionAcpExternal.AccountContextMismatchError")
    expect(yield* kv.get(snapshotKey(id))).toBeUndefined()
  }),
)

it.live("a displaced wrapper cannot read or delete another owner's claim", () =>
  Effect.gen(function* () {
    const { id, kv, sync, get, target, log } = yield* fixture
    yield* sync
    const calls = yield* log
    yield* kv.set(target, "new-owner")
    expect((yield* get.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.InvalidSessionIdError")
    expect((yield* sync.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.InvalidSessionIdError")
    expect(yield* kv.get(snapshotKey(id))).toBeUndefined()
    yield* SessionAcpExternal.unbind(id)
    expect(yield* kv.get(target)).toBe("new-owner")
    expect(yield* log).toEqual(calls)
  }),
)

it.live("wrong project fails before spawn and an in-flight sync cannot recreate history after deletion", () =>
  Effect.gen(function* () {
    const { id, kv, sync, sessions, log, wrongDirectory, state, started, cwd } = yield* fixture
    expect((yield* wrongDirectory.pipe(Effect.flip))._tag).toBe("SessionAcpExternal.InvalidSessionIdError")
    expect(yield* log).toEqual([])
    yield* sync
    state.mode = "pause"
    const running = yield* sync.pipe(Effect.flip, Effect.forkChild)
    yield* started
    yield* sessions.remove(id)
    yield* Effect.promise(() => Bun.write(path.join(cwd, "release"), ""))
    expect((yield* Fiber.join(running))._tag).toBe("Session.NotFoundError")
    expect(yield* kv.get(snapshotKey(id))).toBeUndefined()
  }),
)

it.live("detachment preserves pending input and pending or dispatching steers across database reopen", () =>
  Effect.gen(function* () {
    const file = path.join((yield* tmpdirScoped()).path, "recovery.db")
    const records = yield* Effect.gen(function* () {
      const records = []
      for (const state of ["input", "pending", "dispatching"]) {
        const { id, kv, target, log } = yield* fixture
        const key = state === "input" ? pendingKey(id) : unsentSteerKey(id)
        const value: KV.Value =
          state === "input"
            ? { firstID: "msg_input" }
            : {
                pending: state === "pending" ? ["msg_pending"] : [],
                dispatching: state === "dispatching" ? ["msg_uncertain"] : [],
              }
        yield* kv.set(key, value)
        records.push({ id, target, key, value, log })
      }
      return records
    }).pipe(Effect.provide(Layer.fresh(app(file))))
    yield* Effect.gen(function* () {
      const kv = yield* KV.Service
      const sessions = yield* Session.Service
      for (const { id, target, key, value, log } of records) {
        const rejected = yield* SessionAcpExternal.unbind(id).pipe(Effect.flip)
        expect(rejected.message).toContain("input recovery is unresolved")
        expect(yield* kv.get(key)).toEqual(value)
        expect(yield* kv.get(target)).toBe(id)
        expect(yield* kv.get(externalBindingKey(id))).toBeDefined()
        expect((yield* sessions.get(id)).metadata?.acpExternal).toBeDefined()
        expect(yield* sessions.messages({ sessionID: id, order: "asc", limit: 10 })).toEqual([])
        expect(yield* log).toEqual([])
      }
    }).pipe(Effect.provide(Layer.fresh(app(file))))
  }),
)

it.live("detachment rolls back on storage failure, then releases only local state and permits fresh open", () =>
  Effect.gen(function* () {
    const { id, sessions, kv, db, log, sync, open, target, key, sessionId } = yield* fixture
    const session = yield* sessions.get(id)
    yield* sessions.setMetadata({ sessionID: id, metadata: { ...session.metadata, keep: "policy" } })
    yield* sync
    yield* kv.set(key, { sessionId, cursor: "saved" })
    const keys = [key, target, externalBindingKey(id), snapshotKey(id)]
    const calls = yield* log
    yield* db
      .run(sql`CREATE TRIGGER refuse_detach BEFORE DELETE ON kv BEGIN SELECT RAISE(ABORT, 'test rollback'); END`)
      .pipe(Effect.orDie)
    const failed = yield* SessionAcpExternal.unbind(id).pipe(Effect.exit)
    expect(Exit.isFailure(failed)).toBe(true)
    yield* db.run(sql`DROP TRIGGER refuse_detach`).pipe(Effect.orDie)
    for (const key of keys) expect(yield* kv.get(key)).toBeDefined()
    expect((yield* sessions.get(id)).metadata?.acpExternal).toBeDefined()
    yield* SessionAcpExternal.unbind(id)
    expect((yield* sessions.get(id)).metadata).toEqual({ keep: "policy", acpDetached: true })
    for (const key of keys) expect(yield* kv.get(key)).toBeUndefined()
    expect((yield* SessionAcpExternal.unbind(id).pipe(Effect.flip))._tag).toBe(
      "SessionAcpExternal.InvalidSessionIdError",
    )
    const reopened = yield* open
    expect(reopened.created).toBe(true)
    expect(reopened.session.id).not.toBe(id)
    yield* sessions.remove(id)
    expect(yield* kv.get(target)).toBe(reopened.session.id)
    expect(yield* log).toEqual(calls)
  }),
)
