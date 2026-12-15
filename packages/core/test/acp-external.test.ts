import { describe, expect, test } from "bun:test"
import { sql } from "drizzle-orm"
import { AbsolutePath } from "@opencode/core/schema"
import { Model as ModelSchema } from "@opencode/schema/model"
import { Provider as ProviderSchema } from "@opencode/schema/provider"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { DateTime, Effect, Exit, Fiber, Layer, Option, Schema } from "effect"
import fs from "node:fs/promises"
import { existsSync, readFileSync } from "node:fs"
import path from "node:path"
import { Agent } from "../src/agent.js"
import { Bus } from "../src/bus.js"
import { Config } from "../src/config.js"
import { Database } from "../src/database/database.js"
import { Document, Info as ConfigInfo } from "@opencode/schema/config"
import { ConfigProvider } from "@opencode/schema/config/provider"
import { AppNodeBuilder } from "../src/effect/app-node-builder.js"
import { Environment } from "../src/environment/index.js"
import { FileAccess } from "../src/file-access.js"
import { Flag } from "../src/flag.js"
import { KV } from "../src/kv.js"
import { Location } from "../src/location.js"
import { Model } from "../src/model.js"
import { Permission } from "../src/permission.js"
import { Plugin } from "../src/plugin/service.js"
import { antigravityBackend } from "../src/plugin/provider/antigravity/backend.js"
import { antigravityTools } from "../src/plugin/provider/antigravity/tools.js"
import { Provider } from "../src/provider.js"
import { Session } from "../src/session.js"
import { AcpBackend, type Peer } from "../src/session/acp/backend.js"
import { canonicalPath, connect, listSessions, shutdownProcess } from "../src/session/acp/connection.js"
import { SessionAcpExternal } from "../src/session/acp/external.js"
import { checkpoint } from "../src/session/acp/history.js"
import {
  externalBindingKey,
  externalTargetKey,
  Mapping,
  mappingKey,
  pendingKey,
  unsentSteerKey,
} from "../src/session/acp/mapping.js"
import { SessionAcpTurn } from "../src/session/acp/turn.js"
import { SessionEvent } from "../src/session/event.js"
import { SessionMessage } from "../src/session/message.js"
import { SessionStore } from "../src/session/store.js"
import { ShellSelect } from "../src/shell/select.js"
import { Snapshot } from "../src/snapshot.js"
import { Workspace } from "../src/workspace.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"
import { testEffect } from "./lib/effect.js"

const model = ModelSchema.Ref.make({ providerID: ProviderSchema.ID.antigravity, id: ModelSchema.ID.make("gemini-4-neon") })

function userMessage(text: string): SessionMessage.Info {
  return {
    type: "user",
    id: SessionMessage.ID.create(),
    time: { created: DateTime.makeUnsafe(1) },
    text,
  }
}

async function writeFakeAcpListAgent(dir: string, options: { supportsList: boolean; pages?: unknown[] }) {
  const script = path.join(dir, "fake-acp-list.mjs")
  await fs.writeFile(
    script,
    `
import readline from "node:readline";
const supportsList = ${JSON.stringify(options.supportsList)};
const pages = ${JSON.stringify(options.pages ?? [])};
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === "initialize") {
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: {
        protocolVersion: 1,
        agentCapabilities: supportsList ? { sessionCapabilities: { list: {} } } : {},
      },
    }) + "\\n");
    return;
  }
  if (msg.method === "session/list") {
    const cursor = msg.params?.cursor;
    const index = cursor ? Number(cursor) : 0;
    const page = pages[index] ?? { sessions: [] };
    process.stdout.write(JSON.stringify({
      jsonrpc: "2.0",
      id: msg.id,
      result: page,
    }) + "\\n");
  }
});
`,
    { mode: 0o755 },
  )
  return script
}

describe("ACP native listSessions stdio transport", () => {
  test("returns supportsList=false when agent does not advertise sessionCapabilities.list", async () => {
    const dir = await fs.mkdtemp(path.join("/tmp", "acp-list-nolist-"))
    try {
      const script = await writeFakeAcpListAgent(dir, { supportsList: false })
      const result = await listSessions([process.execPath, script], dir, AbortSignal.timeout(10_000))
      expect(result).toEqual({ supportsList: false, sessions: [] })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })

  test("filters sessions client-side by canonical cwd and skips empty filtered pages", async () => {
    const dir = await fs.mkdtemp(path.join("/tmp", "acp-list-cwd-"))
    const other = await fs.mkdtemp(path.join("/tmp", "acp-list-other-"))
    try {
      const script = await writeFakeAcpListAgent(dir, {
        supportsList: true,
        pages: [
          {
            sessions: [{ sessionId: "other-1", cwd: other, title: "Other project" }],
            nextCursor: "1",
          },
          {
            sessions: [
              { sessionId: "other-2", cwd: other, title: "Still other" },
              { sessionId: "match-1", cwd: dir, title: "Target session", updatedAt: "2026-12-12T00:00:00Z" },
            ],
            nextCursor: "2",
          },
        ],
      })
      const result = await listSessions([process.execPath, script], dir, AbortSignal.timeout(10_000))
      expect(result).toEqual({
        supportsList: true,
        sessions: [
          {
            sessionId: "match-1",
            cwd: dir,
            title: "Target session",
            updatedAt: "2026-12-12T00:00:00Z",
          },
        ],
        nextCursor: "2",
      })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
      await fs.rm(other, { recursive: true, force: true })
    }
  })

  test("clears nextCursor when an agent repeats the supplied cursor on a populated page", async () => {
    const dir = await fs.mkdtemp(path.join("/tmp", "acp-list-cycle-"))
    try {
      const script = await writeFakeAcpListAgent(dir, {
        supportsList: true,
        pages: [
          {
            sessions: [{ sessionId: "match-0", cwd: dir, title: "Page 0" }],
            nextCursor: "1",
          },
          {
            sessions: [{ sessionId: "match-1", cwd: dir, title: "Page 1" }],
            // Buggy agent repeats the cursor that was just requested ("1").
            nextCursor: "1",
          },
        ],
      })
      const result = await listSessions([process.execPath, script], dir, AbortSignal.timeout(10_000), { cursor: "1" })
      expect(result).toEqual({
        supportsList: true,
        sessions: [{ sessionId: "match-1", cwd: dir, title: "Page 1" }],
      })
    } finally {
      await fs.rm(dir, { recursive: true, force: true })
    }
  })
})

describe("AcpBackend generic listing", () => {
  test("lists enabled backends generically and respects flags", async () => {
    const customBackend: AcpBackend.Descriptor = {
      ...antigravityBackend,
      id: "codex-acp",
      name: "Codex ACP",
      providerID: ProviderSchema.ID.make("codex-acp"),
      flag: undefined,
    }
    const disabledFlags = Layer.succeed(
      Flag.Service,
      Flag.Service.of({
        enabled: (key: string) => Effect.succeed(key !== "antigravity"),
      } as never),
    )
    const providerLayer = Layer.succeed(
      Provider.Service,
      Provider.Service.of({
        get: (id: ProviderSchema.ID) =>
          Effect.succeed({
            id,
            name: String(id),
            activation: "enabled",
            package: "",
          }),
        available: () =>
          Effect.succeed([
            {
              id: ProviderSchema.ID.make("codex-acp"),
              name: "Codex ACP",
              activation: "enabled",
              package: "",
            },
            {
              id: ProviderSchema.ID.make("config-acp"),
              name: "Config ACP",
              activation: "enabled",
              package: "",
            },
          ]),
      } as never),
    )
    const configLayer = Layer.succeed(
      Config.Service,
      Config.Service.of({
        entries: () =>
          Effect.succeed([
            new Document({
              type: "document",
              info: new ConfigInfo({
                providers: {
                  "config-acp": new ConfigProvider.Info({
                    name: "Config ACP",
                    acp: { command: ["codex-acp"] },
                  }),
                },
              }),
            }),
          ]),
      } as never),
    )
    const enabled = await Effect.runPromise(
      Effect.gen(function* () {
        const backends = yield* AcpBackend.Service
        const flags = yield* Effect.serviceOption(Flag.Service)
        return {
          all: (yield* backends.list(flags)).map((b) => b.id),
          antigravity: yield* backends.getById(antigravityBackend.id, flags),
          codex: yield* backends.getById("codex-acp", flags),
        }
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            AcpBackend.layer([antigravityBackend, customBackend]).pipe(
              Layer.provide(Layer.mergeAll(providerLayer, configLayer)),
            ),
            disabledFlags,
          ),
        ),
      ),
    )
    expect(enabled.all).toEqual(["codex-acp", "config-acp"])
    expect(enabled.antigravity).toBeUndefined()
    expect(enabled.codex?.id).toBe("codex-acp")
  })
})

describe("SessionAcpExternal + strict SessionAcpTurn resume", () => {
  const app = (file?: string) =>
    AppNodeBuilder.build(
      LayerNode.group([
        AcpBackend.node,
        Agent.node,
        Bus.node,
        KV.node,
        Database.node,
        Session.node,
        SessionStore.node,
        Snapshot.node,
        Permission.node,
        Environment.node,
        FileAccess.node,
        ShellSelect.node,
        Location.node,
      ]),
      [
        Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") })),
        Database.node.replace(Database.configured({ path: file })),
      ],
    )
  const it = testEffect(app())

  const writerFixture = Effect.gen(function* () {
    const cwd = (yield* tmpdirScoped()).path
    const kv = yield* KV.Service
    const sessions = yield* Session.Service
    const store = yield* SessionStore.Service
    const turn = yield* SessionAcpTurn.make
    const attempts: Array<string | undefined> = []
    const events: string[] = []
    const controls = {
      busy: false,
      reply: "answer",
      refusal: false,
      close: async () => {},
      setup: (_peer: Peer) => {},
    }
    const backend: AcpBackend.Descriptor = {
      ...antigravityBackend,
      connect: async (_command, _cwd, client, _signal, resume) => {
        attempts.push(resume?.sessionId)
        if (controls.busy) throw new Error("-32600 thread_active_writer")
        const sessionId = resume?.sessionId ?? "ordinary"
        const id = attempts.length
        const closed = Promise.withResolvers<void>()
        const peer: Peer = {
          sessionId,
          image: false,
          mcpServers: [],
          closed: closed.promise,
          close: async () => {
            events.push(`closing ${id}`)
            await controls.close()
            closed.resolve()
            events.push(`closed ${id}`)
          },
          cancel: async () => {},
          prompt: async (_blocks, written) => {
            events.push(`prompt ${id}`)
            written?.()
            await client.sessionUpdate({
              sessionId,
              update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: controls.reply } },
            })
            return { stopReason: controls.refusal ? "refusal" : "end_turn" }
          },
        }
        controls.setup(peer)
        return peer
      },
    }
    const bind = Effect.fnUntraced(function* (descriptor = backend, accountKey?: string) {
      const binding = {
        backendID: descriptor.id,
        providerID: descriptor.providerID,
        sessionId: "native-thread",
        cwd: canonicalPath(cwd),
        ...(accountKey ? { accountKey } : {}),
      }
      const session = yield* sessions.create({
        location: { directory: AbsolutePath.make(cwd) },
        metadata: { acpExternal: binding },
      })
      const target = externalTargetKey(binding.backendID, binding.cwd, binding.sessionId, accountKey)
      yield* kv.set(externalBindingKey(session.id), binding)
      yield* kv.set(target, session.id)
      return {
        sessionID: session.id,
        backend: descriptor,
        model: ModelSchema.Ref.make({ providerID: descriptor.providerID, id: model.id }),
        account: accountKey ? { key: accountKey } : undefined,
        cwd,
        agent: Agent.ID.make("build"),
        prior: [],
        current: [userMessage("first")],
        target,
      }
    })
    const input = yield* bind()
    const mapping = kv.get(mappingKey(input.sessionID, backend.id))
    const reply = store.context(input.sessionID, "local").pipe(Effect.map((messages) => messages.at(-1)!))
    return { turn, sessions, kv, attempts, events, controls, bind, input, mapping, reply }
  })

  it.live("hands off each external writer after checkpointing, but keeps an ordinary root warm on the same runner", () =>
    Effect.gen(function* () {
      const { turn, sessions, attempts, events, input, mapping, reply } = yield* writerFixture
      yield* turn.run(input)
      const prior = [...input.current, yield* reply]
      const saved = Schema.decodeUnknownSync(Mapping)(yield* mapping)
      expect(checkpoint(prior, input.backend.id, input.cwd, input.sessionID, saved)?.offset).toBe(2)
      expect(saved.sessionId).toBe("native-thread")
      expect(events).toEqual(["prompt 1", "closing 1", "closed 1"])
      expect(turn.hasPeer(input.sessionID)).toBe(false)
      yield* turn.run({ ...input, prior, current: [userMessage("second")] })
      expect(attempts).toEqual(["native-thread", "native-thread"])
      expect(events.slice(3)).toEqual(["prompt 2", "closing 2", "closed 2"])
      expect(yield* mapping).toEqual({ sessionId: "native-thread", cursor: (yield* reply).id })

      const ordinary = yield* sessions.create({ location: { directory: AbsolutePath.make(input.cwd) } })
      const root = { ...input, sessionID: ordinary.id }
      yield* turn.run(root)
      const store = yield* SessionStore.Service
      const first = (yield* store.context(ordinary.id, "local")).at(-1)!
      yield* turn.run({ ...root, prior: [...root.current, first], current: [userMessage("follow-up")] })
      expect(attempts).toEqual(["native-thread", "native-thread", undefined])
      expect(events.slice(6)).toEqual(["prompt 3", "prompt 3"])
      expect(turn.hasPeer(ordinary.id)).toBe(true)
    }),
  )

  it.live("another process cannot detach, replace or write through a live external writer", () =>
    Effect.gen(function* () {
      const file = path.join((yield* tmpdirScoped()).path, "shared.db")
      yield* Effect.gen(function* () {
        const { turn, input, controls, kv, attempts, mapping } = yield* writerFixture
        const closing = Promise.withResolvers<void>()
        const release = Promise.withResolvers<void>()
        controls.close = () => {
          closing.resolve()
          return release.promise
        }
        const first = yield* turn.run(input).pipe(Effect.forkChild)
        const exited = yield* Effect.gen(function* () {
          yield* Effect.promise(() => closing.promise).pipe(Effect.timeout("5 seconds"))
          const pending = { firstID: "msg_active", eligibleID: "msg_active" }
          const steers = { pending: ["msg_pending"], dispatching: ["msg_uncertain"] }
          yield* kv.set(pendingKey(input.sessionID), pending)
          yield* kv.set(unsentSteerKey(input.sessionID), steers)
          const contender = yield* Effect.promise(async (signal) => {
            const child = Bun.spawn(
              [
                process.execPath,
                path.join(import.meta.dir, "fixture/acp-contender.ts"),
                file,
                canonicalPath(input.cwd),
                input.sessionID,
              ],
              { stdout: "pipe", stderr: "pipe", signal },
            )
            const [code, out, err] = await Promise.all([child.exited, child.stdout.text(), child.stderr.text()])
            expect(code, err).toBe(0)
            return { pid: child.pid, result: JSON.parse(out.trim()) }
          }).pipe(Effect.timeout("20 seconds"))
          expect(contender.result).toEqual({
            error: "External ACP target is busy",
            created: false,
            owner: input.sessionID,
            blocked: true,
            connects: 0,
          })
          expect(yield* kv.get(input.target)).toBe(input.sessionID)
          expect(attempts).toEqual(["native-thread"])
          expect(yield* kv.get(pendingKey(input.sessionID))).toEqual(pending)
          expect(yield* kv.get(unsentSteerKey(input.sessionID))).toEqual(steers)
          yield* kv.remove(pendingKey(input.sessionID))
          yield* kv.remove(unsentSteerKey(input.sessionID))
          return contender.pid
        }).pipe(Effect.ensuring(Effect.sync(() => release.resolve())))
        yield* Fiber.join(first)
        // A crashed owner is recoverable only once the agent is gone too.
        const lease = `acp-lease:${input.target}`
        expect(yield* kv.get(lease)).toBeUndefined()
        yield* kv.set(lease, { owner: exited, nonce: "orphan", child: process.pid })
        expect((yield* SessionAcpExternal.unbind(input.sessionID).pipe(Effect.flip)).message).toContain("busy")
        yield* kv.set(lease, { owner: exited, nonce: "orphan", child: exited })
        yield* SessionAcpExternal.unbind(input.sessionID)
        expect(yield* kv.get(lease)).toBeUndefined()
        expect(yield* kv.get(input.target)).toBeUndefined()
        expect(yield* mapping).toBeUndefined()
      }).pipe(Effect.provide(Layer.fresh(app(file))))
    }),
  )

  it.live("reclaims reused PIDs only when neither recorded process identity remains live", () =>
    Effect.gen(function* () {
      const { turn, input, kv, attempts } = yield* writerFixture
      const key = `acp-lease:${input.target}`
      const pid = process.pid
      const run = turn.run(input).pipe(Effect.provideService(SessionAcpExternal.ProcessStart, async () => "current"))
      for (const [ownerStart, childStart] of [
        ["current", "old"],
        ["old", "current"],
      ]) {
        const token = { owner: pid, ownerStart, child: pid, childStart, nonce: "busy" }
        yield* kv.set(key, token)
        expect((yield* run.pipe(Effect.flip)).message).toContain("busy")
        expect(yield* kv.get(key)).toEqual(token)
      }
      expect(attempts).toEqual([])
      yield* kv.set(key, { owner: pid, ownerStart: "old", child: pid, childStart: "old", nonce: "stale" })
      yield* run
      expect(attempts).toEqual(["native-thread"])
      expect(yield* kv.get(key)).toBeUndefined()
    }),
  )

  it.live("retries failed deferred lease removal after the original writer is reaped", () =>
    Effect.gen(function* () {
      const { db } = yield* Database.Service
      const { turn, input, controls, kv, attempts } = yield* writerFixture
      const key = `acp-lease:${input.target}`
      const reaped = Promise.withResolvers<void>()
      controls.setup = (peer) => Object.assign(peer, { reaped: reaped.promise })
      controls.close = async () => {
        throw new Error("not reaped yet")
      }
      const failure = yield* turn.run(input).pipe(Effect.flip)
      expect(failure.message).toContain("writer handoff failed")
      const token = yield* kv.get(key)
      if (token === undefined) throw new Error("Missing deferred lease")
      // FAIL preserves the trigger's marker so we know the asynchronous DELETE
      // actually ran and failed before allowing the next acquisition.
      yield* db
        .run(
          sql`CREATE TEMP TRIGGER fail_deferred BEFORE DELETE ON kv
        WHEN OLD.key LIKE 'acp-lease:%' BEGIN
          INSERT INTO kv (key, value, time_created, time_updated) VALUES ('failed-delete', 'true', 1, 1);
          SELECT RAISE(FAIL, 'transient delete failure');
        END`,
        )
        .pipe(Effect.orDie)
      reaped.resolve()
      yield* kv.get("failed-delete").pipe(Effect.repeat({ until: Boolean }), Effect.timeout("3 seconds"))
      expect(yield* kv.get(key)).toEqual(token)
      yield* db.run(sql`DROP TRIGGER fail_deferred`).pipe(Effect.orDie)
      const replacement = { owner: process.pid, nonce: "different-runner" }
      yield* kv.set(key, replacement)
      expect((yield* turn.run(input).pipe(Effect.flip)).message).toContain("busy")
      expect(yield* kv.get(key)).toEqual(replacement)
      yield* kv.set(key, token)
      controls.setup = () => {}
      controls.close = async () => {}
      yield* turn.run({ ...input, current: [userMessage("recovered")] })
      expect(attempts).toEqual(["native-thread", "native-thread"])
      expect(yield* kv.get(key)).toBeUndefined()
    }),
  )

  it.live("does not commit a checkpoint after losing the binding or the reverse claim", () =>
    Effect.gen(function* () {
      for (const forward of [true, false]) {
        const { turn, input, controls, kv, mapping } = yield* writerFixture
        const started = Promise.withResolvers<void>()
        const release = Promise.withResolvers<void>()
        controls.setup = (peer) => {
          const prompt = peer.prompt
          Object.assign(peer, {
            prompt: async (...args: Parameters<Peer["prompt"]>) => {
              const response = await prompt(...args)
              started.resolve()
              await release.promise
              return response
            },
          })
        }
        const running = yield* turn.run(input).pipe(Effect.forkChild)
        yield* Effect.gen(function* () {
          yield* Effect.promise(() => started.promise).pipe(Effect.timeout("5 seconds"))
          if (forward) yield* kv.remove(externalBindingKey(input.sessionID))
          else yield* kv.set(input.target, "replacement")
          yield* kv.remove(mappingKey(input.sessionID, input.backend.id))
        }).pipe(Effect.ensuring(Effect.sync(() => release.resolve())))
        yield* Fiber.join(running)
        expect(yield* mapping).toBeUndefined()
      }
    }),
  )

  it.live("holds the external target through the committed terminal and blocked writer exit", () =>
    Effect.gen(function* () {
      const { turn, attempts, events, controls, input, mapping, reply } = yield* writerFixture
      const closing = Promise.withResolvers<void>()
      const exit = Promise.withResolvers<void>()
      controls.close = async () => {
        closing.resolve()
        await exit.promise
      }
      const first = yield* turn.run(input).pipe(Effect.forkChild)
      yield* Effect.promise(() => closing.promise)
      const assistant = yield* reply
      const saved = yield* mapping
      let entered = false
      const probe = yield* SessionAcpExternal.withTargetLock(
        input.target,
        Effect.sync(() => {
          entered = true
        }),
      ).pipe(Effect.forkChild({ startImmediately: true }))
      const next = yield* turn
        .run({
          ...input,
          prior: [...input.current, assistant],
          current: [userMessage("arrived during exit")],
        })
        .pipe(Effect.forkChild({ startImmediately: true }))
      try {
        expect(assistant).toMatchObject({ type: "assistant", finish: "stop" })
        expect(saved).toEqual({ sessionId: "native-thread", cursor: assistant.id })
        expect(first.pollUnsafe()).toBeUndefined()
        expect(entered).toBe(false)
        expect(attempts).toEqual(["native-thread"])
      } finally {
        exit.resolve()
      }
      yield* Fiber.join(first)
      yield* Fiber.join(probe)
      yield* Fiber.join(next)
      expect(entered).toBe(true)
      expect(attempts).toEqual(["native-thread", "native-thread"])
      expect(events).toEqual(["prompt 1", "closing 1", "closed 1", "prompt 2", "closing 2", "closed 2"])
    }),
  )

  it.live("unbind joins the active writer's teardown and a later prompt cannot resume its checkpoint", () =>
    Effect.gen(function* () {
      const { turn, controls, input, sessions, kv, mapping, reply, attempts, events } = yield* writerFixture
      const closing = Promise.withResolvers<void>()
      const release = Promise.withResolvers<void>()
      controls.close = async () => {
        closing.resolve()
        await release.promise
      }
      const writer = yield* turn.run(input).pipe(Effect.forkChild)
      yield* Effect.promise(() => closing.promise)
      const assistant = yield* reply
      const unbind = yield* SessionAcpExternal.unbind(input.sessionID).pipe(Effect.forkChild({ startImmediately: true }))
      try {
        expect(yield* mapping).toEqual({ sessionId: "native-thread", cursor: assistant.id })
        expect(yield* kv.get(input.target)).toBe(input.sessionID)
        expect(unbind.pollUnsafe()).toBeUndefined()
        expect(events).toEqual(["prompt 1", "closing 1"])
      } finally {
        release.resolve()
      }
      yield* Fiber.join(writer)
      yield* Fiber.join(unbind)
      expect(events).toEqual(["prompt 1", "closing 1", "closed 1"])
      expect(yield* mapping).toBeUndefined()
      expect(yield* kv.get(input.target)).toBeUndefined()
      expect((yield* sessions.get(input.sessionID)).metadata).toEqual({ acpDetached: true })
      yield* turn.run({ ...input, prior: [...input.current, assistant], current: [userMessage("local")] })
      expect(attempts).toEqual(["native-thread", undefined])
    }),
  )

  it.live("rejects a busy second restore without dispatch and accepts the explicit resend after release", () =>
    Effect.gen(function* () {
      const { turn, kv, attempts, events, controls, input, mapping, reply } = yield* writerFixture
      yield* turn.run(input)
      const prior = [...input.current, yield* reply]
      const draft = userMessage("keep this draft")
      const saved = yield* mapping
      const binding = yield* kv.get(externalBindingKey(input.sessionID))
      controls.busy = true
      const failure = yield* turn.run({ ...input, prior, current: [draft] }).pipe(Effect.flip)
      expect(failure.message).toContain("thread_active_writer")
      expect(attempts).toEqual(["native-thread", "native-thread"])
      expect(events).toEqual(["prompt 1", "closing 1", "closed 1"])
      expect(yield* mapping).toEqual(saved)
      expect(yield* kv.get(externalBindingKey(input.sessionID))).toEqual(binding)
      expect(yield* kv.get(input.target)).toBe(input.sessionID)
      controls.busy = false
      yield* turn.run({ ...input, prior: [...prior, draft, yield* reply], current: [userMessage("keep this draft")] })
      expect(attempts).toEqual(["native-thread", "native-thread", "native-thread"])
      expect(events.slice(3)).toEqual(["prompt 3", "closing 3", "closed 3"])
    }),
  )

  it.live("never requests provider retry for a dispatched external quota failure", () =>
    Effect.gen(function* () {
      const { turn, controls, input, events } = yield* writerFixture
      controls.reply = "⚠ quota reached."
      const failure = yield* turn
        .run({
          ...input,
          retryAttempt: 1,
          retryProviderFailure: () => Effect.die("external input must not be retried"),
        })
        .pipe(Effect.flip)
      expect(failure.message).toContain("quota reached")
      expect(events).toEqual(["prompt 1", "closing 1", "closed 1"])
    }),
  )

  for (const throws of [false, true]) {
    it.live(
      `fences a still-live child across runners until actual reap when signals ${throws ? "throw" : "are ignored"}`,
      () =>
        Effect.gen(function* () {
          const { turn, controls, input, attempts, events, mapping, reply } = yield* writerFixture
          const other = yield* SessionAcpTurn.make
          const child = Bun.spawn([process.execPath, "-e", "setInterval(() => {}, 1000)"], { cwd: input.cwd })
          const reaped = child.exited.then(() => {})
          const reap = Effect.promise(async () => {
            if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL")
            await reaped
          })
          yield* Effect.addFinalizer(() => reap)
          const signals: string[] = []
          // Simulate a process group that the parent cannot signal. Only the test can reap it.
          controls.close = () =>
            shutdownProcess(
              reaped,
              (signal) => {
                signals.push(signal)
                if (throws) throw new Error("signal failed")
              },
              10,
            )
          const failure = yield* turn.run(input).pipe(Effect.flip)
          expect(failure.message).toContain("writer handoff failed")
          expect(failure.message).toContain("shutdown timed out")
          expect(signals).toEqual(["SIGTERM", "SIGKILL"])
          expect(events).toEqual(["prompt 1", "closing 1"])
          expect(turn.hasPeer(input.sessionID)).toBe(false)
          const assistant = yield* reply
          expect(assistant).toMatchObject({ finish: "stop" })
          expect(yield* mapping).toEqual({ sessionId: "native-thread", cursor: assistant.id })

          controls.close = async () => {}
          const next = { ...input, prior: [...input.current, assistant], current: [userMessage("continue")] }
          expect(child.exitCode).toBeNull()
          expect(child.signalCode).toBeNull()
          const detach = yield* SessionAcpExternal.unbind(input.sessionID).pipe(Effect.flip)
          expect(detach.message).toContain("unconfirmed")
          for (const runner of [turn, other]) {
            const blocked = yield* runner.run(next).pipe(Effect.flip, Effect.timeout("1 second"))
            expect(blocked.message).toContain("unconfirmed")
          }
          expect(attempts).toEqual(["native-thread"])
          expect(events).toEqual(["prompt 1", "closing 1"])
          expect(yield* mapping).toEqual({ sessionId: "native-thread", cursor: assistant.id })
          yield* reap
          yield* turn.run(next)
          expect(attempts).toEqual(["native-thread", "native-thread"])
          expect(events.slice(2)).toEqual(["prompt 2", "closing 2", "closed 2"])
        }),
    )
  }

  it.live("interrupts stuck compaction without waiting for prompt or cancel and fences the unreaped writer", () =>
    Effect.gen(function* () {
      const { turn, controls, input, attempts, events } = yield* writerFixture
      const sent = Promise.withResolvers<void>()
      const stuck = Promise.withResolvers<{ stopReason: "cancelled" }>()
      const reaped = Promise.withResolvers<void>()
      controls.setup = (peer) => {
        Object.assign(peer, {
          prompt: () => {
            sent.resolve()
            return stuck.promise
          },
          cancel: () => {
            events.push("cancel")
            return stuck.promise.then(() => {})
          },
        } satisfies Partial<Peer>)
      }
      controls.close = () => shutdownProcess(reaped.promise, () => {}, 10)
      const fiber = yield* turn.compact({ ...input, reason: "auto", history: input.current }).pipe(Effect.forkChild)
      yield* Effect.promise(() => sent.promise)
      fiber.interruptUnsafe()
      try {
        const exit = yield* Fiber.await(fiber).pipe(Effect.timeoutOption("1 second"))
        expect(Option.isSome(exit) && Exit.hasInterrupts(exit.value)).toBe(true)
        expect(events).toEqual(["cancel", "closing 1"])
        controls.setup = () => {}
        controls.close = async () => {}
        const failure = yield* turn.run(input).pipe(Effect.flip, Effect.timeout("1 second"))
        expect(failure.message).toContain("unconfirmed")
        expect(attempts).toEqual(["native-thread"])
        reaped.resolve()
        yield* turn.run(input)
        expect(attempts).toEqual(["native-thread", "native-thread"])
        expect(events.slice(2)).toEqual(["prompt 2", "closing 2", "closed 2"])
      } finally {
        reaped.resolve()
        stuck.resolve({ stopReason: "cancelled" })
      }
    }),
  )

  it.live("fences failed restore cleanup before a peer is returned without blocking a different account", () =>
    Effect.gen(function* () {
      const { turn, bind, input, attempts, events } = yield* writerFixture
      const reaped = Promise.withResolvers<void>()
      const backend: AcpBackend.Descriptor = {
        ...input.backend,
        connect: async () => {
          await shutdownProcess(reaped.promise, () => {}, 10)
          throw new Error("unexpected clean shutdown")
        },
      }
      try {
        const failed = yield* turn.run({ ...input, backend }).pipe(Effect.flip)
        expect(failed.message).toContain("shutdown timed out")
        const blocked = yield* turn.run(input).pipe(Effect.flip)
        expect(blocked.message).toContain("unconfirmed")
        expect(attempts).toHaveLength(0)
        yield* turn.run(yield* bind(input.backend, "separate-account"))
        expect(events).toEqual(["prompt 1", "closing 1", "closed 1"])
      } finally {
        reaped.resolve()
      }
      yield* turn.run(input)
      expect(events.slice(3)).toEqual(["prompt 2", "closing 2", "closed 2"])
    }),
  )

  const posix = process.platform === "win32" ? it.live.skip : it.live
  for (const method of ["initialize", "session/load", "session/resume"]) {
    posix(
      `bounds stalled ${method} and fences the writer until reap despite EPERM`,
      () =>
        Effect.gen(function* () {
          const { turn, input, attempts, kv } = yield* writerFixture
          const marker = path.join(input.cwd, "stalled")
          const script = `
          import { writeFileSync } from "node:fs"
          import { createInterface } from "node:readline"
          setTimeout(() => process.exit(1), 7000)
          for await (const line of createInterface({ input: process.stdin })) {
            const { method, id } = JSON.parse(line)
            if (method === ${JSON.stringify(method)}) {
              writeFileSync("stalled", String(process.pid))
              break
            }
            const agentCapabilities = { loadSession: true, sessionCapabilities: ${method === "session/resume" ? "{ resume: {} }" : "{}"} }
            console.log(JSON.stringify({ jsonrpc: "2.0", id, result: { protocolVersion: 1, agentCapabilities } }))
          }`
          const kill = process.kill
          const signals: string[] = []
          let stalled: number | undefined
          let reaped: Promise<void> | undefined
          const backend: AcpBackend.Descriptor = {
            ...input.backend,
            connect: async (_, cwd, client, signal, resume) => {
              try {
                return await connect(
                  [process.execPath, "-e", script],
                  cwd,
                  client,
                  AbortSignal.any([signal, AbortSignal.timeout(1000)]),
                  resume,
                )
              } catch (error) {
                if (error instanceof Error && "reaped" in error && error.reaped instanceof Promise)
                  reaped = error.reaped
                throw error
              }
            },
          }
          process.kill = (pid, signal) => {
            if (pid < 0 && existsSync(marker) && -pid === Number(readFileSync(marker))) {
              stalled = -pid
              signals.push(String(signal))
              throw Object.assign(new Error("denied"), { code: "EPERM" })
            }
            return kill(pid, signal)
          }
          try {
            const failed = yield* turn.run({ ...input, backend }).pipe(Effect.flip, Effect.timeout("5 seconds"))
            expect(failed.message).toContain("shutdown timed out")
            expect(signals).toEqual(["SIGTERM", "SIGKILL"])
            expect(reaped).toBeDefined()
            expect(yield* kv.get(`acp-lease:${input.target}`)).toMatchObject({
              owner: process.pid,
              ownerStart: expect.any(String),
              child: stalled,
              childStart: expect.any(String),
            })
            const blocked = yield* turn.run(input).pipe(Effect.flip, Effect.timeout("1 second"))
            expect(blocked.message).toContain("unconfirmed")
            expect(attempts).toHaveLength(0)
          } finally {
            process.kill = kill
            if (stalled) kill(stalled, "SIGKILL")
          }
          yield* Effect.promise(() => reaped!).pipe(Effect.timeout("1 second"))
          yield* turn.run(input)
          expect(attempts).toEqual(["native-thread"])
        }),
      10_000,
    )
  }

  it.live("fences a synchronous peer.close failure until actual reap even after transport EOF", () =>
    Effect.gen(function* () {
      const { turn, input, controls, attempts, events } = yield* writerFixture
      const reaped = Promise.withResolvers<void>()
      controls.setup = (peer) => {
        const eof = Promise.withResolvers<void>()
        Object.assign(peer, { reaped: reaped.promise, closed: eof.promise })
        peer.close = () => {
          eof.resolve()
          events.push("throw")
          throw new Error("synchronous close failure")
        }
      }
      const failure = yield* turn.run(input).pipe(Effect.flip)
      controls.setup = () => {}
      const blocked = yield* turn.run(input).pipe(Effect.flip, Effect.timeout("1 second"))
      expect(blocked.message).toContain("unconfirmed")
      expect(attempts).toHaveLength(1)
      reaped.resolve()
      yield* turn.run({ ...input, current: [userMessage("try again")] })
      expect(failure.message).toContain("writer handoff failed")
      expect(failure.message).toContain("synchronous close failure")
      expect(attempts).toEqual(["native-thread", "native-thread"])
      expect(events).toEqual(["prompt 1", "throw", "prompt 2", "closing 2", "closed 2"])
    }),
  )

  for (const boundary of ["workspace", "directory"] as const) {
    it.live(`isolates refusal invalidation by ${boundary} for identical peer IDs on one runner`, () =>
      Effect.gen(function* () {
        const { turn, input, sessions, attempts, controls, kv } = yield* writerFixture
        const store = yield* SessionStore.Service
        const cwd = boundary === "directory" ? (yield* tmpdirScoped()).path : input.cwd
        const a = yield* sessions.create({
          location: { directory: AbsolutePath.make(input.cwd), workspaceID: Workspace.ID.make("wrk_a") },
        })
        const b = yield* sessions.create({
          location: {
            directory: AbsolutePath.make(cwd),
            workspaceID: Workspace.ID.make(boundary === "workspace" ? "wrk_b" : "wrk_a"),
          },
        })
        const healthy = { ...input, sessionID: b.id, cwd }
        yield* turn.run(healthy)
        const prior = [...input.current, (yield* store.context(b.id, "local")).at(-1)!]
        const key = mappingKey(b.id, input.backend.id)
        const saved = Schema.decodeUnknownSync(Mapping)(yield* kv.get(key))
        expect(checkpoint(prior, input.backend.id, cwd, b.id, saved)?.offset).toBe(2)
        controls.refusal = true
        const failure = yield* turn.run({ ...input, sessionID: a.id }).pipe(Effect.flip)
        expect(failure.message).toContain("refused")
        controls.refusal = false
        yield* turn.run({ ...healthy, prior, current: [userMessage("continue healthy session")] })
        expect(attempts).toHaveLength(2)
        expect(yield* kv.get(key)).toMatchObject({ sessionId: "ordinary" })
      }),
    )
  }

  for (const timing of ["Step.Ended", "after close"] as const) {
    it.live(`holds the target until a delayed P1 refusal projection finishes (${timing})`, () =>
      Effect.gen(function* () {
        const { turn, input, controls, attempts, events, reply } = yield* writerFixture
        const bus = yield* Bus.Service
        const first = Promise.withResolvers<{ stopReason: "refusal" }>()
        const closing = Promise.withResolvers<void>()
        const projecting = Promise.withResolvers<void>()
        const release = Promise.withResolvers<void>()
        const unlisten = yield* bus.listen((event) => {
          if (timing === "Step.Ended" && event.type === SessionEvent.Step.Ended.type)
            first.resolve({ stopReason: "refusal" })
          return Effect.void
        })
        yield* Effect.addFinalizer(() => unlisten)
        const unproject = yield* bus.project(SessionEvent.Step.Failed, (event) => {
          if (event.data.sessionID !== input.sessionID || !event.data.native?.acpLateRefusal) return Effect.void
          projecting.resolve()
          return Effect.promise(() => release.promise)
        })
        yield* Effect.addFinalizer(() => unproject)
        controls.setup = (peer) => {
          Object.assign(peer, {
            prompt: (_blocks, written) => {
              events.push("P1")
              written?.()
              return first.promise
            },
            steer: async (_blocks, written) => {
              events.push("P2")
              written?.()
              return { stopReason: "end_turn" }
            },
          } satisfies Partial<Peer>)
        }
        controls.close = async () => {
          closing.resolve()
        }
        const original = yield* turn
          .run({ ...input, steer: () => Effect.succeed([userMessage("steer")]) })
          .pipe(Effect.forkChild)
        yield* Effect.promise(() => closing.promise)
        if (timing === "after close") {
          yield* Effect.promise(() => new Promise<void>((resolve) => setImmediate(resolve)))
          first.resolve({ stopReason: "refusal" })
        }
        yield* Effect.promise(() => projecting.promise)
        controls.setup = () => {}
        // Probe the semaphore directly too: the stalled SQLite transaction alone could block a second run.
        let admitted = false
        const probe = yield* SessionAcpExternal.withTargetLock(
          input.target,
          Effect.sync(() => {
            admitted = true
          }),
        ).pipe(Effect.forkChild({ startImmediately: true }))
        const next = yield* turn
          .run({ ...input, current: [userMessage("next turn")] })
          .pipe(Effect.forkChild({ startImmediately: true }))
        try {
          yield* Effect.promise(() => new Promise<void>((resolve) => setImmediate(resolve)))
          expect(events).toEqual(["P1", "P2", "closing 1", "closed 1"])
          expect(admitted).toBe(false)
          expect(original.pollUnsafe()).toBeUndefined()
          expect(attempts).toEqual(["native-thread"])
        } finally {
          release.resolve()
        }
        yield* Fiber.join(original)
        yield* Fiber.join(probe)
        yield* Fiber.join(next)
        expect(admitted).toBe(true)
        expect(attempts).toEqual(["native-thread", "native-thread"])
        const store = yield* SessionStore.Service
        const assistants = (yield* store.context(input.sessionID, "local")).filter((m) => m.type === "assistant")
        expect(assistants[0]?.finish).toBe("content-filter")
        expect(yield* reply).toMatchObject({ finish: "stop" })
      }),
    )
  }

  it.live("confirms a delayed exit after escalation rather than treating a kill request as exit", () =>
    Effect.gen(function* () {
      const { turn, controls, input, events } = yield* writerFixture
      const reaped = Promise.withResolvers<void>()
      const killed = Promise.withResolvers<void>()
      controls.close = () =>
        shutdownProcess(reaped.promise, (signal) => {
          if (signal === "SIGKILL") killed.resolve()
        })
      const first = yield* turn.run(input).pipe(Effect.forkChild)
      yield* Effect.promise(() => killed.promise)
      try {
        expect(first.pollUnsafe()).toBeUndefined()
        expect(events).toEqual(["prompt 1", "closing 1"])
      } finally {
        reaped.resolve()
      }
      yield* Fiber.join(first)
      expect(events).toEqual(["prompt 1", "closing 1", "closed 1"])
    }),
  )

  it.live("keeps the external writer through permission drain and mid-turn steering", () =>
    Effect.gen(function* () {
      const { turn, controls, input, attempts, events } = yield* writerFixture
      const started = Promise.withResolvers<void>()
      const first = Promise.withResolvers<{ stopReason: "end_turn" }>()
      let pending = true
      let drain: (() => void) | undefined
      controls.setup = (peer) => {
        Object.assign(peer, {
          permissionPending: () => pending,
          onPermissionDrained: (listener: () => void) => {
            drain = listener
            return () => {
              drain = undefined
            }
          },
          prompt: (_blocks, written) => {
            events.push("prompt")
            written?.()
            started.resolve()
            return first.promise
          },
          steer: async (_blocks, written) => {
            events.push("steer")
            written?.()
            first.resolve({ stopReason: "end_turn" })
            return { stopReason: "end_turn" }
          },
        } satisfies Partial<Peer>)
      }
      const fiber = yield* turn
        .run({ ...input, steer: () => Effect.succeed([userMessage("redirect")]) })
        .pipe(Effect.forkChild)
      yield* Effect.promise(() => started.promise)
      expect(events).toEqual(["prompt"])
      expect(turn.hasPeer(input.sessionID)).toBe(true)
      pending = false
      drain!()
      yield* Fiber.join(fiber)
      expect(attempts).toEqual(["native-thread"])
      expect(events).toEqual(["prompt", "steer", "closing 1", "closed 1"])
    }),
  )

  it.live("hands off after cancellation without replaying an uncertain dispatch", () =>
    Effect.gen(function* () {
      const { turn, input, controls, attempts, events, reply } = yield* writerFixture
      const sent = Promise.withResolvers<void>()
      const response = Promise.withResolvers<{ stopReason: "cancelled" }>()
      controls.setup = (peer) => {
        Object.assign(peer, {
          prompt: (_blocks, written) => {
            events.push("sent")
            written?.()
            sent.resolve()
            return response.promise
          },
          cancel: async () => {
            events.push("cancel")
            response.resolve({ stopReason: "cancelled" })
          },
        } satisfies Partial<Peer>)
      }
      const fiber = yield* turn.run({ ...input, interruption: () => "user" }).pipe(Effect.forkChild)
      yield* Effect.promise(() => sent.promise)
      yield* Fiber.interrupt(fiber)
      expect(events).toEqual(["sent", "cancel", "closing 1", "closed 1"])
      expect(yield* reply).toMatchObject({ error: { type: "aborted" } })
      controls.setup = () => {}
      yield* turn.run({ ...input, current: [userMessage("new request")] })
      expect(attempts).toEqual(["native-thread", "native-thread"])
      expect(events.slice(4)).toEqual(["prompt 2", "closing 2", "closed 2"])
    }),
  )

  it.live("a refusal retires the writer without blacklisting an external ID across providers or accounts", () =>
    Effect.gen(function* () {
      const { turn, controls, input, bind, attempts, mapping } = yield* writerFixture
      controls.refusal = true
      const failure = yield* turn.run(input).pipe(Effect.flip)
      expect(failure.message).toContain("refused")
      expect(turn.hasPeer(input.sessionID)).toBe(false)
      expect(yield* mapping).toEqual({ sessionId: "", cursor: "" })
      controls.refusal = false
      yield* turn.run(yield* bind(input.backend, "another-account"))
      yield* turn.run(yield* bind({ ...input.backend, id: "other", providerID: ProviderSchema.ID.make("other") }))
      yield* turn.run({ ...input, current: [userMessage("new explicit request")] })
      expect(attempts).toEqual(Array(4).fill("native-thread"))
      expect(yield* mapping).toMatchObject({ sessionId: "native-thread" })
    }),
  )

  it.live("lazily binds without spawning ACP, reopens idempotently, and strictly resumes without session/new fallback", () =>
    Effect.gen(function* () {
      const dir = (yield* tmpdirScoped()).path
      const kv = yield* KV.Service
      const bus = yield* Bus.Service
      const sessions = yield* Session.Service
      const store = yield* SessionStore.Service

      const connects: Array<{
        sessionId: string
        resume?: string
        prompts: string[]
        closed: boolean
      }> = []
      let failResumeWith: string | undefined = "thread_active_writer"

      const backend: AcpBackend.Descriptor = {
        ...antigravityBackend,
        flag: undefined,
        loadTools: async () => antigravityTools,
        listSessions: async (_command, cwd) => ({
          supportsList: true,
          sessions: [{ sessionId: "ext-thread-42", cwd, title: "Existing external chat" }],
        }),
        connect: async (_command, _cwd, client, _signal, resume) => {
          if (resume && failResumeWith) {
            throw new Error(failResumeWith)
          }
          const record = {
            sessionId: resume?.sessionId ?? "unexpected-new-session",
            resume: resume?.sessionId,
            prompts: [] as string[],
            closed: false,
          }
          connects.push(record)
          const closed = Promise.withResolvers<void>()
          const peer: Peer = {
            sessionId: record.sessionId,
            mcpServers: [],
            image: false,
            legacy: false,
            closed: closed.promise,
            close: async () => {
              record.closed = true
              closed.resolve()
            },
            cancel: async () => {},
            select: async () => {},
            prompt: async (blocks, written) => {
              written?.()
              const text = blocks.map((block) => (block.type === "text" ? block.text : "")).join("\n")
              record.prompts.push(text)
              await client.sessionUpdate({
                sessionId: record.sessionId,
                update: {
                  sessionUpdate: "agent_message_chunk",
                  content: { type: "text", text: `continued ${record.sessionId}` },
                },
              })
              return { stopReason: "end_turn" }
            },
          }
          return peer
        },
      }

      const locationLayer = Layer.mergeAll(
        Layer.succeed(Location.Service, {
          directory: AbsolutePath.make(dir),
          project: { id: "global", directory: AbsolutePath.make(dir) },
        } as unknown as Location.Interface),
        AcpBackend.layer([backend]),
        Layer.succeed(
          Model.Service,
          Model.Service.of({
            available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
          } as never),
        ),
      )

      const turn = yield* SessionAcpTurn.make.pipe(Effect.provide(locationLayer))

      // 1. Listing uses the generic backend registry.
      const listedBackends = yield* SessionAcpExternal.listBackends().pipe(Effect.provide(locationLayer))
      expect(listedBackends).toEqual([
        { id: backend.id, name: backend.name, providerID: backend.providerID },
      ])
      const listedSessions = yield* SessionAcpExternal.listExternalSessions({ backendID: backend.id }).pipe(
        Effect.provide(locationLayer),
      )
      expect(listedSessions.supportsList).toBe(true)
      expect(listedSessions.sessions.map((s) => s.sessionId)).toEqual(["ext-thread-42"])

      // 2. Open binds lazily: zero connect() calls, default model set, metadata annotated.
      const opened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-thread-42",
        title: "Existing external chat",
      }).pipe(Effect.provide(locationLayer))
      expect(opened.created).toBe(true)
      expect(opened.session.title).toBe("Existing external chat")
      expect(opened.session.model).toMatchObject({ providerID: model.providerID, id: model.id })
      expect(opened.session.metadata).toEqual({
        acpExternal: {
          backendID: backend.id,
          backendName: backend.name,
          providerID: backend.providerID,
          sessionId: "ext-thread-42",
          cwd: canonicalPath(dir),
        },
      })
      expect(connects).toHaveLength(0)

      // 3. Reopening the same target concurrently and sequentially reuses the exact OpenCode session.
      const concurrent = yield* Effect.all(
        [
          SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "ext-thread-concurrent" }),
          SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "ext-thread-concurrent" }),
          SessionAcpExternal.openExternalSession({ backendID: backend.id, sessionId: "ext-thread-concurrent" }),
        ],
        { concurrency: "unbounded" },
      ).pipe(Effect.provide(locationLayer))
      expect(concurrent.filter((r) => r.created)).toHaveLength(1)
      expect(new Set(concurrent.map((r) => r.session.id)).size).toBe(1)

      const reopened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-thread-42",
      }).pipe(Effect.provide(locationLayer))
      expect(reopened.created).toBe(false)
      expect(reopened.session.id).toBe(opened.session.id)

      // 4. First turn while original writer holds the session: fails loudly and NEVER calls session/new.
      const u1 = userMessage("hello while busy")
      const busyResult = yield* turn
        .run({
          backend,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [],
          current: [u1],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(busyResult)).toBe(true)
      expect(connects).toHaveLength(0)

      // 5. After writer releases, retrying resumes ext-thread-42 cleanly.
      failResumeWith = undefined
      const u2 = userMessage("hello after release")
      yield* turn.run({
        backend,
        cwd: dir,
        sessionID: opened.session.id,
        agent: Agent.ID.make("build"),
        model,
        modelID: "gemini-4-neon",
        prior: [],
        current: [u2],
      })
      expect(connects).toHaveLength(1)
      expect(connects[0]!.resume).toBe("ext-thread-42")
      expect(connects[0]!.sessionId).toBe("ext-thread-42")
      expect(yield* kv.get(mappingKey(opened.session.id, backend.id))).toMatchObject({
        sessionId: "ext-thread-42",
      })
      const a2 = (yield* store.context(opened.session.id, "local")).at(-1)!

      // 6. Fresh turn runner (simulated peer drop / restart) + busy writer: STILL never falls back to session/new.
      const freshTurn = yield* SessionAcpTurn.make.pipe(Effect.provide(locationLayer))
      failResumeWith = "thread_active_writer_again"
      const u3 = userMessage("turn 2 while busy again")
      const turn2Busy = yield* freshTurn
        .run({
          backend,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [u2, a2],
          current: [u3],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(turn2Busy)).toBe(true)
      expect(connects).toHaveLength(1)

      // 6b. After that failed turn (checkpoint retired), the next turn resumes ext-thread-42 WITHOUT replaying prior local history.
      failResumeWith = undefined
      const u4 = userMessage("turn 3 after failure")
      yield* freshTurn.run({
        backend,
        cwd: dir,
        sessionID: opened.session.id,
        agent: Agent.ID.make("build"),
        model,
        modelID: "gemini-4-neon",
        prior: [u2, a2],
        current: [u4],
      })
      expect(connects).toHaveLength(2)
      expect(connects[1]!.resume).toBe("ext-thread-42")
      expect(connects[1]!.prompts[0]).toContain("turn 3 after failure")
      expect(connects[1]!.prompts[0]).not.toContain("hello after release")

      // 7. Fails closed if cwd, account, or backend changes since attaching (never falls back to session/new).
      const wrongCwd = yield* freshTurn
        .run({
          backend,
          cwd: path.join(dir, "other"),
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [u2, a2],
          current: [userMessage("wrong cwd")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(wrongCwd)).toBe(true)
      expect(connects).toHaveLength(2)

      const wrongAccount = yield* freshTurn
        .run({
          backend,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          account: { key: "other-account" },
          prior: [u2, a2],
          current: [userMessage("wrong account")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(wrongAccount)).toBe(true)
      expect(connects).toHaveLength(2)

      const wrongBackend = yield* freshTurn
        .run({
          backend: { ...backend, id: "other-backend" },
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [u2, a2],
          current: [userMessage("wrong backend")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(wrongBackend)).toBe(true)
      expect(connects).toHaveLength(2)

      // 7b. Missing/corrupted KV binding on an externally marked session fails closed (never falls back to session/new).
      const savedBinding = yield* kv.get(externalBindingKey(opened.session.id))
      yield* kv.remove(externalBindingKey(opened.session.id))
      const missingBinding = yield* freshTurn
        .run({
          backend,
          cwd: dir,
          sessionID: opened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [],
          current: [userMessage("missing binding")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(missingBinding)).toBe(true)
      expect(connects).toHaveLength(2)
      yield* kv.set(externalBindingKey(opened.session.id), savedBinding!)

      // 7c. Moving the session clears the reverse target index while keeping the forward binding fail-closed.
      const targetKey = externalTargetKey(backend.id, canonicalPath(dir), "ext-thread-42")
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: opened.session.id,
        projectID: opened.session.projectID,
        location: { directory: AbsolutePath.make(path.join(dir, "moved-elsewhere")) },
      })
      for (let attempt = 0; attempt < 50; attempt++) {
        if ((yield* kv.get(targetKey)) === undefined) break
        yield* Effect.sleep("5 millis")
      }
      expect(yield* kv.get(targetKey)).toBeUndefined()
      expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeDefined()
      yield* kv.set(targetKey, opened.session.id)

      // 8a. A failed SQLite DELETE on session_v2 must roll back atomically without prematurely deleting KV entries.
      const database = yield* Database.Service
      yield* database.db
        .run(
          sql`CREATE TRIGGER fail_external_session_delete BEFORE DELETE ON session_v2 BEGIN SELECT RAISE(ABORT, 'simulated delete failure'); END`,
        )
        .pipe(Effect.orDie)
      const failedRemove = yield* sessions.remove(opened.session.id).pipe(Effect.exit)
      expect(Exit.isFailure(failedRemove)).toBe(true)
      expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeDefined()
      expect(yield* kv.get(targetKey)).toBe(opened.session.id)
      yield* database.db.run(sql`DROP TRIGGER fail_external_session_delete`).pipe(Effect.orDie)

      // 8b. Deleting the session removes BOTH kv entries atomically via the projector before reopening creates a new OpenCode session.
      expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeDefined()
      expect(yield* kv.get(targetKey)).toBe(opened.session.id)
      yield* sessions.remove(opened.session.id)
      for (let attempt = 0; attempt < 50; attempt++) {
        const b = yield* kv.get(externalBindingKey(opened.session.id))
        const t = yield* kv.get(targetKey)
        if (b === undefined && t === undefined) break
        yield* Effect.sleep("5 millis")
      }
      expect(yield* kv.get(externalBindingKey(opened.session.id))).toBeUndefined()
      expect(yield* kv.get(targetKey)).toBeUndefined()
      const afterDelete = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-thread-42",
      }).pipe(Effect.provide(locationLayer))
      expect(afterDelete.created).toBe(true)
      expect(afterDelete.session.id).not.toBe(opened.session.id)

      // 9. Opening when backend has no ACP-routable model fails with BackendUnavailableError,
      // AND releases the target lock so retrying the SAME target once models recover succeeds immediately.
      const noModelsLayer = Layer.mergeAll(
        Layer.succeed(Location.Service, {
          directory: AbsolutePath.make(dir),
          project: { id: "global", directory: AbsolutePath.make(dir) },
        } as unknown as Location.Interface),
        AcpBackend.layer([backend]),
        Layer.succeed(
          Model.Service,
          Model.Service.of({
            available: () => Effect.succeed([]),
          } as never),
        ),
      )
      const noModelResult = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-no-model",
      }).pipe(Effect.provide(noModelsLayer), Effect.exit)
      expect(Exit.isFailure(noModelResult)).toBe(true)

      const recoveredSameTarget = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-no-model",
      }).pipe(
        Effect.provide(locationLayer),
        Effect.timeout("2 seconds"),
      )
      expect(recoveredSameTarget.created).toBe(true)
      expect(recoveredSameTarget.externalSessionId).toBe("ext-no-model")

      // 10. Direct withTargetLock releases cleanly on typed failure, defect, and interrupted queued waiter.
      const failExit = yield* SessionAcpExternal.withTargetLock("lock-test-key", Effect.fail("boom")).pipe(Effect.exit)
      expect(Exit.isFailure(failExit)).toBe(true)
      const defectExit = yield* SessionAcpExternal.withTargetLock("lock-test-key", Effect.die("crash")).pipe(Effect.exit)
      expect(Exit.isFailure(defectExit)).toBe(true)
      const afterFailures = yield* SessionAcpExternal.withTargetLock("lock-test-key", Effect.succeed("ok")).pipe(
        Effect.timeout("1 second"),
      )
      expect(afterFailures).toBe("ok")

      const gate = Promise.withResolvers<void>()
      const holder = yield* SessionAcpExternal.withTargetLock(
        "lock-queue-key",
        Effect.promise(() => gate.promise),
      ).pipe(Effect.forkChild)
      yield* Effect.sleep("10 millis")
      const cancelledWaiter = yield* SessionAcpExternal.withTargetLock("lock-queue-key", Effect.succeed("cancelled")).pipe(
        Effect.forkChild,
      )
      yield* Effect.sleep("10 millis")
      yield* Fiber.interrupt(cancelledWaiter)
      gate.resolve()
      yield* Fiber.join(holder)
      const afterQueue = yield* SessionAcpExternal.withTargetLock("lock-queue-key", Effect.succeed("next")).pipe(
        Effect.timeout("1 second"),
      )
      expect(afterQueue).toBe("next")

      // 11. Independent children (subagents) and forks strip session-owned acpExternal metadata while keeping other metadata.
      yield* sessions.setMetadata({
        sessionID: afterDelete.session.id,
        metadata: { ...(afterDelete.session.metadata ?? {}), policyTag: "keep-me" },
      })
      const child = yield* sessions.create({
        parentID: afterDelete.session.id,
        title: "Independent subagent child",
      })
      expect(child.metadata).toEqual({ policyTag: "keep-me" })

      const codeModeChild = yield* sessions.create({
        parentID: afterDelete.session.id,
        title: "Code mode worker",
        metadata: { ...(afterDelete.session.metadata ?? {}), policyTag: "keep-me", workerKind: "codemode" },
      })
      expect(codeModeChild.metadata).toEqual({ policyTag: "keep-me", workerKind: "codemode" })

      // 12. Same-directory different-workspace binding is enforced at execution time (fails closed).
      const wsLayer = Layer.mergeAll(
        Layer.succeed(Location.Service, {
          directory: AbsolutePath.make(dir),
          workspaceID: "wrk_alpha" as never,
          project: { id: "global", directory: AbsolutePath.make(dir) },
        } as unknown as Location.Interface),
        AcpBackend.layer([backend]),
        Layer.succeed(
          Model.Service,
          Model.Service.of({
            available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
          } as never),
        ),
      )
      const wsOpened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-ws-thread",
      }).pipe(Effect.provide(wsLayer))
      expect(wsOpened.created).toBe(true)
      // Simulate moving to another workspace sharing the exact same canonical directory.
      const wsTurnOther = yield* SessionAcpTurn.make.pipe(
        Effect.provide(
          Layer.mergeAll(
            Layer.succeed(Location.Service, {
              directory: AbsolutePath.make(dir),
              workspaceID: "wrk_beta" as never,
              project: { id: "global", directory: AbsolutePath.make(dir) },
            } as unknown as Location.Interface),
            AcpBackend.layer([backend]),
          ),
        ),
      )
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: wsOpened.session.id,
        projectID: wsOpened.session.projectID,
        location: { directory: AbsolutePath.make(dir), workspaceID: "wrk_beta" as never },
      })
      for (let attempt = 0; attempt < 50; attempt++) {
        const s = yield* sessions.get(wsOpened.session.id)
        if (s.location.workspaceID === ("wrk_beta" as never)) break
        yield* Effect.sleep("5 millis")
      }
      const wsMismatch = yield* wsTurnOther
        .run({
          backend,
          cwd: dir,
          sessionID: wsOpened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [],
          current: [userMessage("wrong workspace same dir")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(wsMismatch)).toBe(true)

      // 13. Move round-trip (A -> B -> A -> reopen) preserves idempotency, AND cannot steal from a newer wrapper.
      const dirB = path.join(dir, "dir-b")
      yield* Effect.promise(() => fs.mkdir(dirB, { recursive: true }))
      const rtOpened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-roundtrip-1",
      }).pipe(Effect.provide(locationLayer))
      expect(rtOpened.created).toBe(true)
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: rtOpened.session.id,
        projectID: rtOpened.session.projectID,
        location: { directory: AbsolutePath.make(dirB) },
      })
      for (let attempt = 0; attempt < 50; attempt++) {
        const s = yield* sessions.get(rtOpened.session.id)
        if (s.location.directory === AbsolutePath.make(dirB)) break
        yield* Effect.sleep("5 millis")
      }
      // Move back to A with no competing wrapper -> reclaims target, reopen returns original session!
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: rtOpened.session.id,
        projectID: rtOpened.session.projectID,
        location: { directory: AbsolutePath.make(dir) },
      })
      for (let attempt = 0; attempt < 50; attempt++) {
        const s = yield* sessions.get(rtOpened.session.id)
        if (s.location.directory === AbsolutePath.make(dir)) break
        yield* Effect.sleep("5 millis")
      }
      const rtReopened = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-roundtrip-1",
      }).pipe(Effect.provide(locationLayer))
      expect(rtReopened.created).toBe(false)
      expect(rtReopened.session.id).toBe(rtOpened.session.id)

      // Now move away again, let a SECOND wrapper claim ext-roundtrip-1 at A, then move original back to A.
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: rtOpened.session.id,
        projectID: rtOpened.session.projectID,
        location: { directory: AbsolutePath.make(dirB) },
      })
      for (let attempt = 0; attempt < 50; attempt++) {
        const s = yield* sessions.get(rtOpened.session.id)
        if (s.location.directory === AbsolutePath.make(dirB)) break
        yield* Effect.sleep("5 millis")
      }
      const rtReplacement = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-roundtrip-1",
      }).pipe(Effect.provide(locationLayer))
      expect(rtReplacement.created).toBe(true)
      expect(rtReplacement.session.id).not.toBe(rtOpened.session.id)
      yield* bus.publish(SessionEvent.Moved, {
        sessionID: rtOpened.session.id,
        projectID: rtOpened.session.projectID,
        location: { directory: AbsolutePath.make(dir) },
      })
      for (let attempt = 0; attempt < 50; attempt++) {
        const s = yield* sessions.get(rtOpened.session.id)
        if (s.location.directory === AbsolutePath.make(dir)) break
        yield* Effect.sleep("5 millis")
      }
      // Reopen still returns the replacement owner, and prompting the displaced wrapper fails closed.
      const rtOwner = yield* SessionAcpExternal.openExternalSession({
        backendID: backend.id,
        sessionId: "ext-roundtrip-1",
      }).pipe(Effect.provide(locationLayer))
      expect(rtOwner.created).toBe(false)
      expect(rtOwner.session.id).toBe(rtReplacement.session.id)
      const displacedRun = yield* turn
        .run({
          backend,
          cwd: dir,
          sessionID: rtOpened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [],
          current: [userMessage("displaced writer")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(displacedRun)).toBe(true)

      // Deleting the replacement leaves reverse ownership absent; the displaced original MUST still fail closed!
      yield* sessions.remove(rtReplacement.session.id)
      const displacedAfterDeleteRun = yield* turn
        .run({
          backend,
          cwd: dir,
          sessionID: rtOpened.session.id,
          agent: Agent.ID.make("build"),
          model,
          modelID: "gemini-4-neon",
          prior: [],
          current: [userMessage("displaced writer after replacement deleted")],
        })
        .pipe(Effect.exit)
      expect(Exit.isFailure(displacedAfterDeleteRun)).toBe(true)

      // 14. Account context from listExternalSessions rejects stale opens after account switch,
      // AND preserves leading/trailing whitespace in opaque listed session IDs.
      let activeAccountKey = "acct-alpha"
      const multiAcctBackend: AcpBackend.Descriptor = {
        ...backend,
        id: "multi-acct",
        name: "Multi Account ACP",
        resolveAccount: () => ({ key: activeAccountKey, env: { ACCOUNT: activeAccountKey } }),
        listSessions: async () => ({
          supportsList: true,
          sessions: [{ sessionId: " thread-verbatim ", cwd: dir, title: "Alpha thread" }],
        }),
      }
      const multiAcctLayer = Layer.mergeAll(
        Layer.succeed(Location.Service, {
          directory: AbsolutePath.make(dir),
          project: { id: "global", directory: AbsolutePath.make(dir) },
        } as unknown as Location.Interface),
        AcpBackend.layer([multiAcctBackend]),
        Layer.succeed(
          Model.Service,
          Model.Service.of({
            available: () => Effect.succeed([ModelSchema.Info.default(ProviderSchema.ID.antigravity, model.id)]),
          } as never),
        ),
      )
      const listedAlpha = yield* SessionAcpExternal.listExternalSessions({ backendID: "multi-acct" }).pipe(
        Effect.provide(multiAcctLayer),
      )
      expect(listedAlpha.accountContext).toBeDefined()
      expect(listedAlpha.sessions[0]?.sessionId).toBe(" thread-verbatim ")
      // Opening under the same account preserves the exact verbatim sessionId.
      const openedVerbatim = yield* SessionAcpExternal.openExternalSession({
        backendID: "multi-acct",
        sessionId: listedAlpha.sessions[0]!.sessionId,
        accountContext: listedAlpha.accountContext,
      }).pipe(Effect.provide(multiAcctLayer))
      expect(openedVerbatim.externalSessionId).toBe(" thread-verbatim ")
      // Switch active account to beta -> opening with alpha's accountContext fails closed!
      activeAccountKey = "acct-beta"
      const staleAccountOpen = yield* SessionAcpExternal.openExternalSession({
        backendID: "multi-acct",
        sessionId: listedAlpha.sessions[0]!.sessionId,
        accountContext: listedAlpha.accountContext,
      }).pipe(Effect.provide(multiAcctLayer), Effect.exit)
      expect(Exit.isFailure(staleAccountOpen)).toBe(true)

      // 15. Discovery never blocks behind an unrelated pending plugin activation.
      const pendingPluginLayer = Layer.mergeAll(
        locationLayer,
        Layer.succeed(
          Plugin.Service,
          Plugin.Service.of({
            awaitActivation: Effect.never,
          } as never),
        ),
      )
      const discovered = yield* SessionAcpExternal.listBackends().pipe(
        Effect.provide(pendingPluginLayer),
        Effect.timeout("1 second"),
      )
      expect(discovered.map((b) => b.id)).toEqual([backend.id])

      // 16. Configured providers.<id>.acp profile changes (e.g., acp.env.CODEX_HOME A -> B) change accountContext and binding identity.
      const fakeProfileAgent = yield* Effect.promise(() =>
        writeFakeAcpListAgent(dir, {
          supportsList: true,
          pages: [{ sessions: [{ sessionId: "shared-profile-id", cwd: dir, title: "Shared ID" }] }],
        }),
      )
      const makeProfileLayer = (codexHome: string) => {
        const providerID = ProviderSchema.ID.make("codex-profile")
        const providerInfo = {
          id: providerID,
          name: "Codex Profile",
          package: "",
          activation: "enabled",
          source: "config",
          env: [],
          options: {},
        }
        const configLayer = Layer.succeed(
          Config.Service,
          Config.Service.of({
            entries: () =>
              Effect.succeed([
                Document.make({
                  type: "document",
                  path: AbsolutePath.make(path.join(dir, "opencode.json")),
                  info: ConfigInfo.make({
                    providers: {
                      [providerID]: ConfigProvider.Info.make({
                        name: "Codex Profile",
                        acp: {
                          command: ["node", fakeProfileAgent],
                          env: { CODEX_HOME: codexHome },
                        },
                      }),
                    },
                  }),
                }),
              ]),
          } as never),
        )
        const providerLayer = Layer.succeed(
          Provider.Service,
          Provider.Service.of({
            available: () => Effect.succeed([providerInfo]),
            get: (id: string) => Effect.succeed(id === providerID ? providerInfo : undefined),
          } as never),
        )
        const modelLayer = Layer.succeed(
          Model.Service,
          Model.Service.of({
            available: () => Effect.succeed([ModelSchema.Info.default(providerID, ModelSchema.ID.make("default"))]),
          } as never),
        )
        const envLayer = Layer.succeed(Environment.Service, Environment.Service.of({ local: true } as never))
        return AcpBackend.layer([]).pipe(
          Layer.provideMerge(Layer.mergeAll(configLayer, providerLayer, envLayer)),
          Layer.merge(modelLayer),
          Layer.merge(
            Layer.succeed(Location.Service, {
              directory: AbsolutePath.make(dir),
              project: { id: "global", directory: AbsolutePath.make(dir) },
            } as unknown as Location.Interface),
          ),
        )
      }

      const profileALayer = makeProfileLayer(path.join(dir, "profile-a"))
      const profileBLayer = makeProfileLayer(path.join(dir, "profile-b"))
      const listA = yield* SessionAcpExternal.listExternalSessions({ backendID: "codex-profile" }).pipe(
        Effect.provide(profileALayer),
      )
      const listB = yield* SessionAcpExternal.listExternalSessions({ backendID: "codex-profile" }).pipe(
        Effect.provide(profileBLayer),
      )
      expect(listA.accountContext).toBeDefined()
      expect(listB.accountContext).toBeDefined()
      expect(listA.accountContext).not.toBe(listB.accountContext)

      const openedProfileA = yield* SessionAcpExternal.openExternalSession({
        backendID: "codex-profile",
        sessionId: "shared-profile-id",
        accountContext: listA.accountContext,
      }).pipe(Effect.provide(profileALayer))
      // Stale listA.accountContext must be rejected after switching CODEX_HOME to profile B!
      const staleProfileOpen = yield* SessionAcpExternal.openExternalSession({
        backendID: "codex-profile",
        sessionId: "shared-profile-id",
        accountContext: listA.accountContext,
      }).pipe(Effect.provide(profileBLayer), Effect.exit)
      expect(Exit.isFailure(staleProfileOpen)).toBe(true)
      // Opening with profile B's fresh accountContext binds a distinct wrapper rather than colliding with profile A.
      const openedProfileB = yield* SessionAcpExternal.openExternalSession({
        backendID: "codex-profile",
        sessionId: "shared-profile-id",
        accountContext: listB.accountContext,
      }).pipe(Effect.provide(profileBLayer))
      expect(openedProfileB.created).toBe(true)
      expect(openedProfileB.session.id).not.toBe(openedProfileA.session.id)

      // Disabling the acp_external_sessions feature flag blocks discovery and attachment.
      const disabledFlagLayer = Flag.testLayer([], { overrides: "-acp_external_sessions" })
      const disabledBackends = yield* SessionAcpExternal.listBackends().pipe(
        Effect.provide(Layer.merge(profileALayer, disabledFlagLayer)),
        Effect.exit,
      )
      expect(Exit.isFailure(disabledBackends)).toBe(true)
      const disabledList = yield* SessionAcpExternal.listExternalSessions({ backendID: "codex-profile" }).pipe(
        Effect.provide(Layer.merge(profileALayer, disabledFlagLayer)),
        Effect.exit,
      )
      expect(Exit.isFailure(disabledList)).toBe(true)
      const disabledOpen = yield* SessionAcpExternal.openExternalSession({
        backendID: "codex-profile",
        sessionId: "shared-profile-id",
      }).pipe(Effect.provide(Layer.merge(profileALayer, disabledFlagLayer)), Effect.exit)
      expect(Exit.isFailure(disabledOpen)).toBe(true)
    }),
  )
})
