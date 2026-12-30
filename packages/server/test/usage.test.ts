import fs from "node:fs/promises"
import path from "node:path"
import { expect } from "bun:test"
import { AntigravityUsage } from "@opencode/core/plugin/provider/antigravity/usage"
import { UsageLimits } from "@opencode/core/usage-limits"
import { UsageLimits as UsageLimitsSchema } from "@opencode/schema/usage-limits"
import { Money } from "@opencode/schema/money"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { Effect, Layer } from "effect"
import { tmpdir } from "../../core/test/fixture/tmpdir"
import { it } from "../../core/test/lib/effect"
import { ServerFetch } from "../src/fetch"

/** Requests a location's usage limits from a server whose UsageLimits answers with `get`. */
const request = (get: UsageLimits.Interface["get"]) =>
  Effect.gen(function* () {
    const tmp = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("opencode-usage-endpoint-")))
    const global = path.join(tmp.path, "global")
    yield* Effect.promise(() => fs.mkdir(global))
    const handler = yield* ServerFetch.make(
      {
        database: { path: ":memory:" },
        config: { directory: global },
        fs: { filewatcher: false },
        models: { fetch: false },
      },
      {
        overrides: [
          UsageLimits.node.replace(
            makeLocationNode({
              service: UsageLimits.Service,
              layer: Layer.succeed(UsageLimits.Service, UsageLimits.Service.of({ get })),
              deps: [],
            }),
          ),
        ],
      },
    )
    const url = new URL("/api/experimental/usage/limits", "http://opencode.local")
    url.searchParams.set("location[directory]", tmp.path)
    const response = yield* Effect.promise(() => handler(new Request(url)))
    return { status: response.status, body: yield* Effect.promise(() => response.json()) }
  })

it.live("returns the usage limits of the OpenCode Console workspace a location is signed in to", () =>
  Effect.gen(function* () {
    const limits: UsageLimits.Info = {
      workspace: { id: "wrk_anomaly", usageURL: "https://opencode.ai/console/wrk_anomaly/activity/overview" },
      budgets: [
        {
          id: "rule_monthly",
          limit: Money.USD.make(50),
          spent: Money.USD.make(12.5),
          scope: "each",
          per: "set",
          coverage: "all",
          models: [],
          vendors: [],
          picked: false,
          shared: false,
          resetsAt: 1793491200000,
        },
      ],
    }
    const result = yield* request(() => Effect.succeed(limits))

    expect(result.status).toBe(200)
    expect(result.body).toMatchObject({ data: limits })
  }),
)

it.live("returns null for a location that isn't signed in to OpenCode Console", () =>
  Effect.gen(function* () {
    const result = yield* request(() => Effect.succeed(undefined))

    expect(result.status).toBe(200)
    expect(result.body).toMatchObject({ data: null })
  }),
)

it.live("reports usage limits Console can't provide as unavailable", () =>
  Effect.gen(function* () {
    const result = yield* request(() =>
      Effect.fail(new UsageLimits.UnavailableError({ message: "OpenCode Console budgets are unavailable" })),
    )

    expect(result.status).toBe(503)
    expect(result.body).toMatchObject({ message: "OpenCode Console budgets are unavailable", service: "opencode" })
  }),
)

/** Requests a location's Antigravity account usage from a server whose service answers with `get`. */
const requestAntigravity = (
  get: AntigravityUsage.Interface["get"],
  search?: Record<string, string>,
) =>
  Effect.gen(function* () {
    const tmp = yield* Effect.acquireDisposable(Effect.promise(() => tmpdir("opencode-antigravity-usage-endpoint-")))
    const global = path.join(tmp.path, "global")
    yield* Effect.promise(() => fs.mkdir(global))
    const handler = yield* ServerFetch.make(
      {
        database: { path: ":memory:" },
        config: { directory: global },
        fs: { filewatcher: false },
        models: { fetch: false },
      },
      {
        overrides: [
          AntigravityUsage.node.replace(
            makeLocationNode({
              service: AntigravityUsage.Service,
              layer: Layer.succeed(
                AntigravityUsage.Service,
                AntigravityUsage.Service.of({
                  get,
                  recordQuota: () => Effect.void,
                  clearCooldown: () => Effect.void,
                  invalidate: () => Effect.void,
                }),
              ),
              deps: [],
            }),
          ),
        ],
      },
    )
    const url = new URL("/api/experimental/usage/antigravity", "http://opencode.local")
    url.searchParams.set("location[directory]", tmp.path)
    for (const [key, value] of Object.entries(search ?? {})) url.searchParams.set(key, value)
    const response = yield* Effect.promise(() => handler(new Request(url)))
    return { status: response.status, body: yield* Effect.promise(() => response.json()) }
  })

it.live("returns per-account Antigravity quota and forwards refresh", () =>
  Effect.gen(function* () {
    const calls: Array<AntigravityUsage.AccountQueryOptions | undefined> = []
    const usage: UsageLimitsSchema.AntigravityUsage = {
      fetchedAt: 1_800_000,
      accounts: [
        {
          credentialID: "cred_work",
          label: "Work",
          active: true,
          status: "cooling",
          fetchedAt: 1_799_000,
          resetAt: 2_000_000,
          cooldown: { since: 1_700_000, until: 2_000_000, reason: "provider.quota", scope: "account" },
          groups: [
            {
              name: "Gemini Models",
              buckets: [
                {
                  id: "gemini-5h",
                  name: "Five Hour Limit Remaining",
                  window: "5h",
                  remainingPercent: 0,
                  usedPercent: 100,
                  resetAt: 2_000_000,
                },
              ],
            },
          ],
        },
        {
          credentialID: "cred_other",
          active: false,
          status: "error",
          fetchedAt: 1_799_500,
          groups: [],
          error: "Antigravity usage command failed (exit 2)",
        },
      ],
    }
    const result = yield* requestAntigravity(
      (options) =>
        Effect.sync(() => {
          calls.push(options)
          return usage
        }),
      { refresh: "true" },
    )
    expect(result.status).toBe(200)
    expect(result.body).toMatchObject({ data: usage })
    expect(calls).toEqual([{ refresh: true }])
  }),
)

it.live("defaults Antigravity usage refresh to false", () =>
  Effect.gen(function* () {
    const calls: Array<AntigravityUsage.AccountQueryOptions | undefined> = []
    const result = yield* requestAntigravity((options) =>
      Effect.sync(() => {
        calls.push(options)
        return { accounts: [], fetchedAt: 1 }
      }),
    )
    expect(result.status).toBe(200)
    expect(result.body).toMatchObject({ data: { accounts: [], fetchedAt: 1 } })
    expect(calls).toEqual([{ refresh: false }])
  }),
)
