import { describe, expect, test } from "bun:test"
import { watch, writeFileSync } from "node:fs"
import fs from "node:fs/promises"
import path from "node:path"
import { Deferred, Effect, Fiber, Layer, Stream } from "effect"
import { AntigravityUsage } from "../src/plugin/provider/antigravity/usage.js"
import {
  parseAntigravityUsageOutput,
  recordAntigravityQuotaCooldown,
  readAntigravityQuotaCooldown,
  clearAntigravityQuotaCooldown,
} from "../src/plugin/provider/antigravity/usage.js"
import { LOGIN_METHOD_ID, METHOD_ID } from "../src/plugin/provider/antigravity/profile.js"
import { Credential } from "../src/credential.js"
import { Bus } from "../src/bus.js"
import { Integration } from "../src/integration.js"
import { KV } from "../src/kv.js"
import { Provider } from "@opencode/schema/provider"
import { testEffect } from "./lib/effect.js"
import { tmpdirScoped } from "./fixture/tmpdir.js"

const it = testEffect(Layer.empty)

const integrationID = Integration.ID.make(Provider.ID.antigravity)

const waitForFile = async (file: string) => {
  const exists = () => fs.stat(file).then(() => true, () => false)
  if (await exists()) return
  await new Promise<void>((resolve, reject) => {
    let settled = false
    const watcher = watch(path.dirname(file), async (_event, name) => {
      if (settled || name !== path.basename(file)) return
      if (!(await exists())) return
      settled = true
      watcher.close()
      resolve()
    })
    watcher.on("error", (error) => {
      if (settled) return
      settled = true
      watcher.close()
      reject(error)
    })
    void exists().then((present) => {
      if (!present || settled) return
      settled = true
      watcher.close()
      resolve()
    })
  })
}

const parsedUsage = {
  response: "ignored summary with alice@example.com",
  command: {
    name: "usage",
    data: {
      groups: [
        {
          name: "Gemini Models",
          description: "Models within this group: Gemini Neon",
          buckets: [
            {
              id: "gemini-weekly",
              name: "Weekly Limit Remaining",
              window: "weekly",
              remaining_fraction: 0.731,
              reset_time: "2027-01-05T05:11:56Z",
            },
            {
              id: "gemini-5h",
              name: "Five Hour Limit Remaining",
              window: "5h",
              remaining_fraction: 0,
              reset_time: "2026-12-30T10:37:31Z",
              description: "Contact alice@example.com at /home/alice/secret",
            },
          ],
        },
        {
          name: "Claude and GPT models",
          buckets: [{ id: "3p-weekly", name: "Weekly Limit Remaining", window: "weekly", remaining: 1 }],
        },
      ],
    },
  },
}

describe("Antigravity usage parsing", () => {
  test("parses groups, windows, percentages, reset times, and redacts account text", () => {
    const now = Date.parse("2026-12-30T09:00:00Z")
    const groups = parseAntigravityUsageOutput(JSON.stringify(parsedUsage), now)
    expect(groups).toHaveLength(2)
    expect(groups[0]?.buckets[0]).toMatchObject({
      id: "gemini-weekly",
      name: "Weekly Limit Remaining",
      window: "weekly",
      remainingPercent: 73.1,
      usedPercent: 26.9,
      resetAt: Date.parse("2027-01-05T05:11:56Z"),
    })
    expect(groups[0]?.buckets[1]).toMatchObject({
      id: "gemini-5h",
      window: "5h",
      remainingPercent: 0,
      usedPercent: 100,
    })
    expect(JSON.stringify(groups)).not.toContain("alice@example.com")
    expect(JSON.stringify(groups)).not.toContain("/home/alice")
    expect(groups[1]?.buckets[0]).toMatchObject({ remainingPercent: 100, usedPercent: 0 })
  })

  test("parses the tabular response fallback when structured groups are missing", () => {
    const raw = JSON.stringify({
      response:
        "Gemini Models\tWeekly Limit Remaining\t73%\t2027-01-05T05:11:56Z\n" +
        "Gemini Models\tFive Hour Limit Remaining\t0%\t2026-12-30T10:37:31Z\n" +
        "Claude and GPT models\tWeekly Limit Remaining\t100%\t\n",
    })
    const groups = parseAntigravityUsageOutput(raw, Date.parse("2026-12-30T09:00:00Z"))
    expect(groups).toHaveLength(2)
    expect(groups[0]?.name).toBe("Gemini Models")
    expect(groups[0]?.buckets).toHaveLength(2)
    expect(groups[0]?.buckets[0]).toMatchObject({
      name: "Weekly Limit Remaining",
      window: "weekly",
      remainingPercent: 73,
      resetAt: Date.parse("2027-01-05T05:11:56Z"),
    })
    expect(groups[1]?.buckets[0]).toMatchObject({ remainingPercent: 100, usedPercent: 0 })
  })

  test("tolerates missing fields and rejects invalid JSON", () => {
    expect(parseAntigravityUsageOutput(JSON.stringify({ command: { data: {} } }))).toEqual([])
    expect(
      parseAntigravityUsageOutput(
        JSON.stringify({ groups: [{ name: "Only name" }, { buckets: [{ id: "missing-percent" }, { remaining_percent: 120 }] }] }),
      ),
    ).toEqual([
      { name: "Only name", buckets: [] },
      { buckets: [{ remainingPercent: 100, usedPercent: 0 }] },
    ])
    expect(() => parseAntigravityUsageOutput("not json")).toThrow("Antigravity usage output was not valid JSON")
  })
})

const fakeAgyScript = `#!/bin/sh
dir="$HOME"
count_file="$dir/count"
count=$(cat "$count_file" 2>/dev/null || echo 0)
count=$((count + 1))
printf '%s' "$count" > "$count_file"
if [ -f "$dir/hang" ]; then
  exec sleep 30
fi
if [ -f "$dir/fail" ]; then
  echo "stderr alice@example.com /home/alice/secret" >&2
  exit 2
fi
response=$(cat "$dir/response.json")
if [ -f "$dir/sleep" ]; then
  sleep "$(cat "$dir/sleep")"
fi
printf '%s' "$response"
`

const writeAccount = async (root: string, response: unknown) => {
  const dir = path.join(root, "profile")
  await fs.mkdir(dir, { recursive: true })
  await fs.writeFile(path.join(dir, "response.json"), typeof response === "string" ? response : JSON.stringify(response))
  return dir
}

const withUsage = <A, E>(
  input: {
    readonly root: string
    readonly accounts: ReadonlyArray<{
      readonly id: string
      readonly label?: string
      readonly value: Credential.Value
    }>
    readonly activeID?: string
    readonly options?: Partial<AntigravityUsage.Options>
    readonly now?: () => number
    readonly wrapKV?: (kv: KV.Interface) => KV.Interface
  },
  body: (usage: AntigravityUsage.Interface, kv: KV.Interface) => Effect.Effect<A, E>,
) => {
  const credentials = input.accounts.map((account) => ({
    id: account.id,
    integrationID,
    label: account.label ?? account.id,
    value: account.value,
  }))
  const store = new Map<string, KV.Value>()
  const baseKV = KV.Service.of({
    get: (key) => Effect.sync(() => store.get(key)),
    set: (key, value) =>
      Effect.sync(() => {
        store.set(key, value)
      }),
    remove: (key) =>
      Effect.sync(() => {
        store.delete(key)
      }),
    scan: () => Effect.succeed({ entries: [] }),
  })
  const kv = input.wrapKV ? input.wrapKV(baseKV) : baseKV
  const layers = Layer.mergeAll(
    Layer.mock(Credential.Service, {
      list: (id) =>
        Effect.succeed((id === integrationID ? credentials : []) as unknown as Credential.Info[]),
    }),
    Layer.succeed(Integration.Service, {
      connection: {
        active: () =>
          Effect.succeed(
            input.activeID === undefined
              ? undefined
              : ({ type: "credential", id: input.activeID } as unknown as Awaited<
                  ReturnType<Integration.Interface["connection"]["active"]>
                >),
          ),
      },
    } as unknown as Integration.Interface),
    Layer.succeed(KV.Service, kv),
    Layer.succeed(Bus.Service, {
      subscribe: () => Stream.never,
    } as unknown as Bus.Interface),
  )
  const script = path.join(input.root, "fake-agy")
  writeFileSync(script, fakeAgyScript, { mode: 0o755 })
  const layer = AntigravityUsage.layer({
    command: [script, "usage", "--json"],
    ...input.options,
    ...(input.now === undefined ? {} : { now: input.now }),
  }).pipe(Layer.provideMerge(layers))
  return AntigravityUsage.Service.use((usage) => body(usage, kv)).pipe(Effect.provide(layer))
}

const external = (home: string) =>
  Credential.External.make({ type: "external", methodID: METHOD_ID, metadata: { home } })

describe("Antigravity usage service", () => {
  it.live("queries every account with cache, concurrency coalescing, refresh, and per-account errors", () =>
    Effect.gen(function* () {
      const root = (yield* tmpdirScoped()).path
      const dirA = yield* Effect.promise(() =>
        writeAccount(path.join(root, "a"), {
          command: { data: { groups: parsedUsage.command.data.groups } },
        }),
      )
      const dirB = yield* Effect.promise(() =>
        writeAccount(path.join(root, "b"), {
          command: {
            data: {
              groups: [
                {
                  name: "Gemini Models",
                  buckets: [{ id: "weekly", window: "weekly", remaining_fraction: 1 }],
                },
              ],
            },
          },
        }),
      )
      yield* Effect.promise(() => fs.writeFile(path.join(dirA, "sleep"), "0.15"))
      const accounts = [
        { id: "cred_a", label: "Work", value: external(dirA) },
        { id: "cred_b", label: "Other alice@example.com", value: external(dirB) },
        {
          id: "cred_missing",
          value: Credential.OAuth.make({
            type: "oauth",
            methodID: LOGIN_METHOD_ID,
            access: "",
            refresh: "",
            expires: 0,
            metadata: { managed: true },
          }),
        },
      ]
      yield* withUsage({ root, accounts, activeID: "cred_a" }, (usage, kv) =>
          Effect.gen(function* () {
            const first = yield* Effect.all([usage.get(), usage.get(), usage.get()], { concurrency: 3 })
            const result = first[0]!
            expect(result.accounts).toHaveLength(3)
            const a = result.accounts.find((account) => account.credentialID === "cred_a")!
            expect(a).toMatchObject({ active: true, label: "Work", status: "available" })
            expect(a.groups[0]?.buckets[0]).toMatchObject({ remainingPercent: 73.1, window: "weekly" })
            const b = result.accounts.find((account) => account.credentialID === "cred_b")!
            expect(b).toMatchObject({ active: false, status: "available" })
            expect(b.label).not.toContain("alice@example.com")
            const missing = result.accounts.find((account) => account.credentialID === "cred_missing")!
            expect(missing).toMatchObject({ status: "error", groups: [] })
            expect(missing.error).toBe("Antigravity account profile is unavailable")
            expect(yield* Effect.promise(() => fs.readFile(path.join(dirA, "count"), "utf8"))).toBe("1")
            expect(yield* Effect.promise(() => fs.readFile(path.join(dirB, "count"), "utf8"))).toBe("1")

            const cached = yield* usage.get()
            expect(cached.accounts[0]?.fetchedAt).toBe(result.accounts[0]?.fetchedAt)
            expect(yield* Effect.promise(() => fs.readFile(path.join(dirA, "count"), "utf8"))).toBe("1")

            const refreshed = yield* usage.get({ refresh: true })
            expect(refreshed.accounts[0]?.groups[0]?.buckets[0]?.remainingPercent).toBe(73.1)
            expect(yield* Effect.promise(() => fs.readFile(path.join(dirA, "count"), "utf8"))).toBe("2")

            yield* Effect.promise(() => fs.writeFile(path.join(dirB, "fail"), "1"))
            const failed = yield* usage.get({ refresh: true })
            const failedB = failed.accounts.find((account) => account.credentialID === "cred_b")!
            expect(failedB).toMatchObject({ status: "error", groups: [] })
            expect(failedB.error).toContain("Antigravity usage command failed")
            expect(JSON.stringify(failed)).not.toContain("alice@example.com")
            expect(JSON.stringify(failed)).not.toContain("/home/alice")
            expect(failed.accounts.find((account) => account.credentialID === "cred_a")?.status).toBe("available")

            yield* Effect.promise(() => fs.rm(path.join(dirB, "fail")))
            yield* Effect.promise(() => fs.writeFile(path.join(dirB, "response.json"), "not json"))
            const invalid = yield* usage.get({ refresh: true })
            expect(invalid.accounts.find((account) => account.credentialID === "cred_b")).toMatchObject({
              status: "error",
              error: "Antigravity usage output was not valid JSON",
            })
            expect(kv).toBeDefined()
          }),
      )
    }),
  )

  it.live("records cooling state, clears it when usage reports capacity, and expires stale records", () =>
    Effect.gen(function* () {
      const root = (yield* tmpdirScoped()).path
      const dir = yield* Effect.promise(() =>
        writeAccount(path.join(root, "a"), {
          command: {
            data: { groups: [{ name: "Gemini Models", buckets: [{ id: "w", remaining_fraction: 0 }] }] },
          },
        }),
      )
      let now = 1_000_000
      yield* withUsage(
          {
            root,
            now: () => now,
            accounts: [{ id: "cred_a", value: external(dir) }],
            activeID: "cred_a",
          },
          (usage, kv) =>
            Effect.gen(function* () {
              yield* usage.recordQuota({ credentialID: "cred_a", retryAfterMs: 60_000 })
              const cooling = yield* usage.get()
              expect(cooling.accounts[0]).toMatchObject({
                status: "cooling",
                cooldown: { since: 1_000_000, until: 1_060_000, reason: "provider.quota", scope: "account" },
                resetAt: 1_060_000,
              })
              expect(yield* readAntigravityQuotaCooldown(kv, "cred_a", now)).toMatchObject({ until: 1_060_000 })

              yield* Effect.promise(() =>
                fs.writeFile(
                  path.join(dir, "response.json"),
                  JSON.stringify({
                    command: {
                      data: { groups: [{ name: "Gemini Models", buckets: [{ id: "w", remaining_fraction: 0.5 }] }] },
                    },
                  }),
                ),
              )
              const available = yield* usage.get({ refresh: true })
              expect(available.accounts[0]).toMatchObject({ status: "available" })
              expect(available.accounts[0]?.cooldown).toBeUndefined()
              expect(yield* readAntigravityQuotaCooldown(kv, "cred_a", now)).toBeUndefined()

              yield* usage.recordQuota({ credentialID: "cred_a", retryAfterMs: 5_000 })
              now += 6_000
              expect(yield* readAntigravityQuotaCooldown(kv, "cred_a", now)).toBeUndefined()
              yield* usage.recordQuota({ credentialID: "cred_a", retryAfterMs: 7_000 })
              yield* usage.clearCooldown("cred_a")
              expect(yield* readAntigravityQuotaCooldown(kv, "cred_a", now)).toBeUndefined()
            }),
        )
    }),
  )

  it.live("applies a bounded command timeout and still returns a per-account error", () =>
    Effect.gen(function* () {
      const root = (yield* tmpdirScoped()).path
      const dir = yield* Effect.promise(() =>
        writeAccount(path.join(root, "a"), {
          command: { data: { groups: [] } },
        }),
      )
      yield* Effect.promise(() => fs.writeFile(path.join(dir, "hang"), "1"))
      const started = Date.now()
      yield* withUsage(
          {
            root,
            options: { timeoutMs: 150 },
            accounts: [{ id: "cred_a", value: external(dir) }],
          },
          (usage) =>
            Effect.gen(function* () {
              const result = yield* usage.get()
              expect(result.accounts[0]).toMatchObject({ status: "error", groups: [] })
              expect(result.accounts[0]?.error).toBe("Antigravity usage query timed out")
            }),
        )
      expect(Date.now() - started).toBeLessThan(5_000)
    }),
  )

  it.live("marks valid JSON with no parseable usage as an error instead of available", () =>
    Effect.gen(function* () {
      const root = (yield* tmpdirScoped()).path
      const dir = yield* Effect.promise(() =>
        writeAccount(path.join(root, "a"), { command: { data: {} } }),
      )
      yield* withUsage(
        {
          root,
          accounts: [{ id: "cred_a", value: external(dir) }],
          activeID: "cred_a",
        },
        (usage) =>
          Effect.gen(function* () {
            const result = yield* usage.get()
            expect(result.accounts[0]).toMatchObject({
              status: "error",
              groups: [],
              error: "Antigravity usage output contained no usage limits",
            })
          }),
      )
    }),
  )

  it.live("stale in-flight usage results never overwrite the refreshed cache or clear a newer cooldown", () =>
    Effect.gen(function* () {
      const root = (yield* tmpdirScoped()).path
      const dir = yield* Effect.promise(() =>
        writeAccount(path.join(root, "a"), {
          command: { data: { groups: [{ name: "Gemini Models", buckets: [{ id: "w", remaining_fraction: 0.7 }] }] } },
        }),
      )
      yield* withUsage(
        {
          root,
          accounts: [{ id: "cred_a", value: external(dir) }],
          activeID: "cred_a",
        },
        (usage, kv) =>
          Effect.gen(function* () {
            const started = path.join(dir, "started")
            const release = path.join(dir, "release")
            const oldResponse = JSON.stringify({
              command: { data: { groups: [{ name: "Gemini Models", buckets: [{ id: "w", remaining_fraction: 0.7 }] }] } },
            })
            const newResponse = JSON.stringify({
              command: { data: { groups: [{ name: "Gemini Models", buckets: [{ id: "w", remaining_fraction: 0 }] }] } },
            })
            yield* Effect.promise(async () => {
              await fs.writeFile(path.join(dir, "old.json"), oldResponse)
              await fs.writeFile(path.join(dir, "new.json"), newResponse)
              await fs.writeFile(
                path.join(root, "fake-agy"),
                `#!/bin/sh
dir="$HOME"
if [ -f "$dir/new-mode" ]; then
  cat "$dir/new.json"
  exit 0
fi
: > "$dir/started"
while [ ! -f "$dir/release" ]; do
  sleep 0.01
done
cat "$dir/old.json"
`,
                { mode: 0o755 },
              )
            })
            const releaseFirst = () => Effect.promise(() => fs.writeFile(release, "1").catch(() => {}))
            yield* Effect.gen(function* () {
              const first = yield* Effect.forkChild(usage.get())
              yield* Effect.promise(() => waitForFile(started))
              yield* recordAntigravityQuotaCooldown(kv, {
                credentialID: "cred_a",
                retryAfterMs: 60_000,
                now: Date.now(),
              })
              yield* Effect.promise(() => fs.writeFile(path.join(dir, "new-mode"), "1"))
              const refreshed = yield* usage.get()
              expect(refreshed.accounts[0]).toMatchObject({ status: "cooling" })
              expect(refreshed.accounts[0]?.groups[0]?.buckets[0]?.remainingPercent).toBe(0)
              yield* releaseFirst()
              const firstResult = yield* Fiber.join(first)
              expect(firstResult.accounts[0]?.groups[0]?.buckets[0]?.remainingPercent).toBe(70)
              expect(firstResult.accounts[0]?.status).toBe("cooling")
              expect(firstResult.accounts[0]?.cooldown).toMatchObject({ reason: "provider.quota" })
              expect(yield* readAntigravityQuotaCooldown(kv, "cred_a", Date.now())).toBeDefined()
              const cached = yield* usage.get()
              expect(cached.accounts[0]?.groups[0]?.buckets[0]?.remainingPercent).toBe(0)
              expect(cached.accounts[0]?.status).toBe("cooling")
            }).pipe(Effect.ensuring(releaseFirst()))
          }),
      )
    }),
  )

  it.live("keeps a concurrently extended cooldown when an old capacity query resumes its clear", () =>
    Effect.gen(function* () {
      const root = (yield* tmpdirScoped()).path
      const dir = yield* Effect.promise(() =>
        writeAccount(path.join(root, "a"), {
          command: { data: { groups: [{ name: "Gemini Models", buckets: [{ id: "w", remaining_fraction: 0.7 }] }] } },
        }),
      )
      const removeStarted = yield* Deferred.make<void>()
      const releaseRemove = yield* Deferred.make<void>()
      const key = "antigravity:quota:cooldown:cred_a"
      const paused = { done: false }
      let extendedWritten = false
      yield* withUsage(
        {
          root,
          now: () => 1_000_000,
          accounts: [{ id: "cred_a", value: external(dir) }],
          activeID: "cred_a",
          wrapKV: (base) =>
            KV.Service.of({
              ...base,
              set: (target, value) => {
                if (
                  target === key &&
                  typeof value === "object" &&
                  value !== null &&
                  !Array.isArray(value) &&
                  (value as Record<string, unknown>).until === 1_600_000
                )
                  extendedWritten = true
                return base.set(target, value)
              },
              remove: (target) =>
                target === key && !paused.done
                  ? Effect.uninterruptible(
                      Effect.gen(function* () {
                        paused.done = true
                        yield* Deferred.succeed(removeStarted, undefined)
                        yield* Deferred.await(releaseRemove)
                        yield* base.remove(target)
                      }),
                    )
                  : base.remove(target),
            }),
        },
        (usage, kv) =>
          Effect.gen(function* () {
            yield* recordAntigravityQuotaCooldown(kv, {
              credentialID: "cred_a",
              retryAfterMs: 60_000,
              now: 1_000_000,
            })
            const oldQuery = yield* Effect.forkChild(usage.get())
            yield* Deferred.await(removeStarted)
            const extend = yield* Effect.forkChild(
              recordAntigravityQuotaCooldown(kv, {
                credentialID: "cred_a",
                retryAfterMs: 600_000,
                now: 1_000_000,
              }),
            )
            yield* Effect.sleep("25 millis")
            expect(extendedWritten).toBe(false)
            yield* Deferred.succeed(releaseRemove, undefined)
            const result = yield* Fiber.join(oldQuery)
            yield* Fiber.join(extend)
            expect(extendedWritten).toBe(true)
            expect(result.accounts[0]).toMatchObject({
              status: "cooling",
              cooldown: { since: 1_000_000, until: 1_600_000, reason: "provider.quota", scope: "account" },
              resetAt: 1_600_000,
            })
            expect(yield* readAntigravityQuotaCooldown(kv, "cred_a", 1_000_000)).toMatchObject({
              since: 1_000_000,
              until: 1_600_000,
            })
          }),
      )
    }),
  )

  it.effect("records, reads, and clears cooldown records through the shared KV helpers", () =>
    Effect.gen(function* () {
      const store = new Map<string, KV.Value>()
      const kv = KV.Service.of({
        get: (key) => Effect.sync(() => store.get(key)),
        set: (key, value) =>
          Effect.sync(() => {
            store.set(key, value)
          }),
        remove: (key) =>
          Effect.sync(() => {
            store.delete(key)
          }),
        scan: () => Effect.succeed({ entries: [] }),
      })
      yield* recordAntigravityQuotaCooldown(kv, { credentialID: "cred_x", retryAfterMs: 10_000, now: 100 })
      expect(yield* readAntigravityQuotaCooldown(kv, "cred_x", 200)).toMatchObject({
        since: 100,
        until: 10_100,
        reason: "provider.quota",
        scope: "account",
      })
      yield* recordAntigravityQuotaCooldown(kv, { credentialID: "cred_x", retryAfterMs: 20_000, now: 500 })
      expect(yield* readAntigravityQuotaCooldown(kv, "cred_x", 600)).toMatchObject({ since: 100, until: 20_500 })
      yield* clearAntigravityQuotaCooldown(kv, "cred_x")
      expect(yield* readAntigravityQuotaCooldown(kv, "cred_x", 700)).toBeUndefined()
    }),
  )
})
