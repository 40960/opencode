export * as AntigravityUsage from "./usage.js"

import { Provider } from "@opencode/schema/provider"
import { UsageLimits } from "@opencode/schema/usage-limits"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { Context, Effect, Layer, Option, Schema, Stream } from "effect"
import { spawn } from "node:child_process"
import { Bus } from "../../../bus.js"
import { Credential } from "../../../credential.js"
import { Integration } from "../../../integration.js"
import { KV } from "../../../kv.js"
import { KeyedMutex } from "../../../effect/keyed-mutex.js"
import { ensureForcedFileStorageMarkerForEnv, isAntigravityCredential, resolveAntigravityAccount } from "./profile.js"

const INTEGRATION_ID = Integration.ID.make(Provider.ID.antigravity)
const COOLDOWN_PREFIX = "antigravity:quota:cooldown:"
const DEFAULT_CACHE_TTL_MS = 60_000
const DEFAULT_USAGE_TIMEOUT_MS = 12_000
const MAX_USAGE_OUTPUT_BYTES = 64 * 1024
const MAX_USAGE_TEXT_LIMIT = 240
const EMAIL = /[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}/gi
const ABSOLUTE_PATH = /(?:\/(?:home|Users|root|tmp|var|private|opt)\/[^\s"'<>]+|[A-Za-z]:\\[^\s"'<>]+)/g

const StoredCooldown = Schema.Struct({
  since: Schema.Number,
  until: Schema.Number,
  reason: Schema.String,
  scope: Schema.Literal("account"),
})
type StoredCooldown = typeof StoredCooldown.Type

const cooldownKey = (credentialID: string) => `${COOLDOWN_PREFIX}${credentialID}`

function sanitizeText(value: unknown, max = MAX_USAGE_TEXT_LIMIT): string | undefined {
  if (typeof value !== "string") return undefined
  const trimmed = value.trim()
  if (!trimmed) return undefined
  const clean = trimmed
    .replace(EMAIL, "[redacted]")
    .replace(ABSOLUTE_PATH, "[path]")
    .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, " ")
  return clean.length > max ? clean.slice(0, max) : clean
}

const clampPercent = (value: number) => Math.min(100, Math.max(0, Math.round(value * 100) / 100))

function numberValue(value: unknown): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value
  if (typeof value === "string" && value.trim() !== "") {
    const parsed = Number(value.trim().replace(/%$/, ""))
    return Number.isFinite(parsed) ? parsed : undefined
  }
  return undefined
}

function remainingPercentOf(record: Record<string, unknown>): number | undefined {
  const percent = [
    record.remaining_percent,
    record.remainingPercent,
    record.remaining_percentage,
    record.percent_remaining,
    record.remaining_pct,
  ]
    .map(numberValue)
    .find((value) => value !== undefined)
  if (percent !== undefined) return clampPercent(percent)
  const fraction = [record.remaining_fraction, record.remainingFraction, record.remaining]
    .map((value) => {
      const raw = numberValue(value)
      if (raw === undefined) return undefined
      if (typeof value === "string" && value.trim().endsWith("%")) return raw
      return raw >= 0 && raw <= 1 ? raw * 100 : raw
    })
    .find((value) => value !== undefined)
  return fraction === undefined ? undefined : clampPercent(fraction)
}

function usedPercentOf(record: Record<string, unknown>, remaining: number): number {
  const percent = [record.used_percent, record.usedPercent, record.used_percentage].map(numberValue).find((v) => v !== undefined)
  if (percent !== undefined) return clampPercent(percent)
  const fraction = [record.used_fraction, record.usedFraction, record.used]
    .map((value) => {
      const raw = numberValue(value)
      if (raw === undefined) return undefined
      if (typeof value === "string" && value.trim().endsWith("%")) return raw
      return raw >= 0 && raw <= 1 ? raw * 100 : raw
    })
    .find((v) => v !== undefined)
  return fraction === undefined ? clampPercent(100 - remaining) : clampPercent(fraction)
}

function timestampOf(value: unknown, now: number): number | undefined {
  if (typeof value === "number" && Number.isFinite(value)) return value < 1e10 ? value * 1000 : value
  if (typeof value === "string") {
    const trimmed = value.trim()
    if (!trimmed) return undefined
    if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
      const numeric = Number(trimmed)
      return numeric < 1e10 ? numeric * 1000 : numeric
    }
    const parsed = Date.parse(trimmed)
    return Number.isFinite(parsed) ? parsed : undefined
  }
  return undefined
}

function resetAtOf(record: Record<string, unknown>, now: number): number | undefined {
  const direct = [
    record.reset_time,
    record.resetTime,
    record.reset_at,
    record.resetAt,
    record.resets_at,
    record.resetsAt,
    record.resetDate,
  ]
    .map((value) => timestampOf(value, now))
    .find((value) => value !== undefined)
  if (direct !== undefined) return direct
  const relative = [
    record.resets_in_seconds,
    record.reset_in_seconds,
    record.retry_after,
    record.retryAfter,
    record.retry_after_seconds,
  ]
    .map(numberValue)
    .find((value) => value !== undefined)
  return relative === undefined ? undefined : now + Math.max(0, relative) * 1000
}

function windowFromName(name: string | undefined): string | undefined {
  if (!name) return undefined
  if (/^weekly/i.test(name)) return "weekly"
  if (/^(?:five[- ]hour|5[- ]?h)/i.test(name)) return "5h"
  if (/^daily/i.test(name)) return "daily"
  if (/^monthly/i.test(name)) return "monthly"
  return undefined
}

function parseBuckets(raw: unknown, now: number): UsageLimits.AntigravityBucket[] {
  if (!Array.isArray(raw)) return []
  const buckets: UsageLimits.AntigravityBucket[] = []
  for (const item of raw) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue
    const record = item as Record<string, unknown>
    const remainingPercent = remainingPercentOf(record)
    if (remainingPercent === undefined) continue
    const id = sanitizeText(record.id, 120)
    const name = sanitizeText(record.name, 160)
    const window = sanitizeText(record.window, 60) ?? windowFromName(name)
    const description = sanitizeText(record.description, 600)
    const resetAt = resetAtOf(record, now)
    const usedPercent = usedPercentOf(record, remainingPercent)
    buckets.push({
      ...(id === undefined ? {} : { id }),
      ...(name === undefined ? {} : { name }),
      ...(window === undefined ? {} : { window }),
      ...(description === undefined ? {} : { description }),
      remainingPercent,
      usedPercent,
      ...(resetAt === undefined ? {} : { resetAt }),
    })
  }
  return buckets
}

function parseGroups(rawGroups: unknown, now: number): UsageLimits.AntigravityGroup[] {
  if (!Array.isArray(rawGroups)) return []
  const groups: UsageLimits.AntigravityGroup[] = []
  for (const raw of rawGroups) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) continue
    const record = raw as Record<string, unknown>
    const name = sanitizeText(record.name, 160)
    const description = sanitizeText(record.description, 600)
    const buckets = parseBuckets(record.buckets ?? record.windows, now)
    if (buckets.length === 0 && name === undefined && description === undefined) continue
    groups.push({
      ...(name === undefined ? {} : { name }),
      ...(description === undefined ? {} : { description }),
      buckets,
    })
  }
  return groups
}

function parseResponseText(text: string, now: number): UsageLimits.AntigravityGroup[] {
  const groups = new Map<string, UsageLimits.AntigravityGroup>()
  for (const line of text.split(/[\r\n]+/)) {
    const trimmed = line.trim()
    if (!trimmed) continue
    const columns = trimmed.includes("\t") ? trimmed.split("\t") : trimmed.split(/\s{2,}|\s*\|\s*/)
    if (columns.length < 2) continue
    const percentIndex = columns.findIndex((column) => /-?\d+(?:\.\d+)?\s*%/.test(column))
    if (percentIndex < 0) continue
    const rawPercent = /-?\d+(?:\.\d+)?/.exec(columns[percentIndex]!)
    if (!rawPercent) continue
    const remaining = Number(rawPercent[0])
    if (!Number.isFinite(remaining)) continue
    const groupName = sanitizeText(columns[0], 160) ?? "Antigravity"
    const bucketName = sanitizeText(columns[percentIndex === 0 ? 1 : percentIndex - 1], 160)
    const resetRaw = columns.slice(percentIndex + 1).join(" ").trim()
    const resetAt = resetRaw ? timestampOf(resetRaw, now) : undefined
    const window = windowFromName(bucketName ?? columns.find((c) => /remaining/i.test(c)))
    const bucket: UsageLimits.AntigravityBucket = {
      ...(bucketName === undefined ? {} : { name: bucketName }),
      ...(window === undefined ? {} : { window }),
      remainingPercent: clampPercent(remaining),
      usedPercent: clampPercent(100 - remaining),
      ...(resetAt === undefined ? {} : { resetAt }),
    }
    const key = groupName
    const existing = groups.get(key)
    groups.set(key, existing ? { ...existing, buckets: [...existing.buckets, bucket] } : { name: groupName, buckets: [bucket] })
  }
  return [...groups.values()]
}

function findGroups(raw: unknown, depth = 0): unknown[] | undefined {
  if (!raw || typeof raw !== "object" || depth > 6) return undefined
  if (Array.isArray(raw)) return undefined
  const record = raw as Record<string, unknown>
  if (Array.isArray(record.groups)) return record.groups
  for (const value of Object.values(record)) {
    if (!value || typeof value !== "object") continue
    const found = findGroups(value, depth + 1)
    if (found) return found
  }
  return undefined
}

/** Parses one `agy usage --json` output without exposing raw account text. */
export function parseAntigravityUsageOutput(raw: string, now = Date.now()): UsageLimits.AntigravityGroup[] {
  const trimmed = raw.trim()
  if (!trimmed) throw new Error("Antigravity usage returned no output")
  let parsed: unknown
  try {
    parsed = JSON.parse(trimmed)
  } catch {
    throw new Error("Antigravity usage output was not valid JSON")
  }
  const response =
    parsed && typeof parsed === "object" && !Array.isArray(parsed) && typeof (parsed as Record<string, unknown>).response === "string"
      ? ((parsed as Record<string, unknown>).response as string)
      : undefined
  const groups = parseGroups(findGroups(parsed), now)
  if (groups.length > 0) return groups
  if (response) {
    const responseTrimmed = response.trim()
    if (responseTrimmed.startsWith("{") || responseTrimmed.startsWith("[")) {
      try {
        const nested = parseGroups(findGroups(JSON.parse(responseTrimmed)), now)
        if (nested.length > 0) return nested
      } catch {
        // Fall back to the tabular response text below.
      }
    }
    return parseResponseText(response, now)
  }
  return []
}

export interface RunUsageOptions {
  readonly command: readonly string[]
  readonly env?: NodeJS.ProcessEnv
  readonly timeoutMs?: number
  readonly signal?: AbortSignal
}

/** Runs the read-only usage query in a bounded process group and reaps it on every exit path. */
export function runAntigravityUsageCommand(options: RunUsageOptions): Promise<string> {
  const [bin, ...args] = options.command
  if (!bin) return Promise.reject(new Error("Antigravity usage command is unavailable"))
  const timeoutMs = options.timeoutMs ?? DEFAULT_USAGE_TIMEOUT_MS
  return ensureForcedFileStorageMarkerForEnv(options.env)
    .then(
      () =>
        new Promise<string>((resolve, reject) => {
          if (options.signal?.aborted) {
            reject(new Error("Antigravity usage query was cancelled"))
            return
          }
          const child = spawn(bin, args, {
            env: options.env ?? process.env,
            stdio: ["ignore", "pipe", "pipe"],
            detached: process.platform !== "win32",
            windowsHide: true,
          })
          let stdout = ""
          let stderr = ""
          let settled = false
          let timedOut = false
          const killGroup = () => {
            if (!child.pid) return
            if (process.platform === "win32") {
              if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL")
              return
            }
            try {
              process.kill(-child.pid, "SIGKILL")
            } catch (error) {
              const code = error instanceof Error && "code" in error ? (error as NodeJS.ErrnoException).code : undefined
              if (code !== "ESRCH" && code !== "EPERM") {
                try {
                  child.kill("SIGKILL")
                } catch {
                  // The process already exited.
                }
              }
            }
          }
          const cleanup = () => {
            clearTimeout(timer)
            options.signal?.removeEventListener("abort", onAbort)
          }
          const finish = (error?: Error) => {
            if (settled) return
            settled = true
            cleanup()
            if (error) {
              killGroup()
              reject(error)
              return
            }
            resolve(stdout)
          }
          const onAbort = () => finish(new Error("Antigravity usage query was cancelled"))
          const timer = setTimeout(() => {
            timedOut = true
            if (!settled) {
              settled = true
              cleanup()
              killGroup()
              reject(new Error("Antigravity usage query timed out"))
            }
          }, timeoutMs)
          timer.unref?.()
          options.signal?.addEventListener("abort", onAbort, { once: true })
          child.once("error", () => finish(new Error("Antigravity CLI is unavailable")))
          child.stdout.on("data", (chunk: Buffer) => {
            if (stdout.length < MAX_USAGE_OUTPUT_BYTES) stdout += chunk.toString("utf8")
            if (stdout.length > MAX_USAGE_OUTPUT_BYTES) stdout = stdout.slice(0, MAX_USAGE_OUTPUT_BYTES)
          })
          child.stderr.on("data", (chunk: Buffer) => {
            if (stderr.length < 1024) stderr += chunk.toString("utf8")
          })
          child.once("close", (code, signal) => {
            if (settled) return
            if (timedOut) return
            if (code !== 0) {
              finish(new Error(`Antigravity usage command failed (exit ${code ?? signal ?? "unknown"})`))
              return
            }
            finish()
          })
        }),
    )
    .catch((error) => {
      if (error instanceof Error && error.message.startsWith("Antigravity ")) throw error
      throw new Error("Antigravity profile storage is unavailable")
    })
}

const COOLDOWN_SCOPE = "account" as const
const COOLDOWN_REASON = "provider.quota"
const cooldownEpochs = new Map<string, number>()
// Fallback for KV implementations without atomic removeIf: serialize all cooldown
// mutations per credential so a conditional clear cannot delete a concurrent record.
const cooldownMutex = KeyedMutex.makeUnsafe<string>()
const cooldownEpoch = (credentialID: string) => cooldownEpochs.get(credentialID) ?? 0
const bumpCooldownEpoch = (credentialID: string) => {
  cooldownEpochs.set(credentialID, cooldownEpoch(credentialID) + 1)
}
const sameCooldown = (a: StoredCooldown, b: StoredCooldown) =>
  a.since === b.since && a.until === b.until && a.reason === b.reason && a.scope === b.scope

export function recordAntigravityQuotaCooldown(
  kv: KV.Interface,
  input: {
    readonly credentialID?: string
    readonly retryAfterMs?: number
    readonly reason?: string
    readonly now?: number
  },
) {
  const retryAfterMs = input.retryAfterMs
  const credentialID = input.credentialID
  if (!credentialID || retryAfterMs === undefined || !Number.isFinite(retryAfterMs) || retryAfterMs <= 0)
    return Effect.void
  const now = input.now ?? Date.now()
  const key = cooldownKey(credentialID)
  return cooldownMutex.withLock(credentialID)(
    Effect.gen(function* () {
      const raw = yield* kv.get(key)
      const decoded = Schema.decodeUnknownOption(StoredCooldown)(raw)
      const until = now + retryAfterMs
      const next: StoredCooldown = {
        since: Option.isSome(decoded) ? Math.min(decoded.value.since, now) : now,
        until: Option.isSome(decoded) ? Math.max(decoded.value.until, until) : until,
        reason: input.reason ?? COOLDOWN_REASON,
        scope: COOLDOWN_SCOPE,
      }
      yield* kv.set(key, next)
      bumpCooldownEpoch(credentialID)
    }),
  )
}

export function clearAntigravityQuotaCooldown(kv: KV.Interface, credentialID: string) {
  return cooldownMutex.withLock(credentialID)(
    kv.remove(cooldownKey(credentialID)).pipe(Effect.tap(() => Effect.sync(() => bumpCooldownEpoch(credentialID)))),
  )
}

function removeAntigravityQuotaCooldownIfUnlocked(
  kv: KV.Interface,
  credentialID: string,
  expected: StoredCooldown,
): Effect.Effect<boolean> {
  const key = cooldownKey(credentialID)
  return Effect.gen(function* () {
    if (kv.removeIf) {
      const removed = yield* kv.removeIf(key, expected)
      if (!removed) return false
      bumpCooldownEpoch(credentialID)
      return true
    }
    const raw = yield* kv.get(key)
    const current = Option.getOrUndefined(Schema.decodeUnknownOption(StoredCooldown)(raw))
    if (!current || !sameCooldown(current, expected)) return false
    yield* kv.remove(key)
    bumpCooldownEpoch(credentialID)
    return true
  })
}

function removeAntigravityQuotaCooldownIf(
  kv: KV.Interface,
  credentialID: string,
  expected: StoredCooldown,
): Effect.Effect<boolean> {
  return cooldownMutex.withLock(credentialID)(removeAntigravityQuotaCooldownIfUnlocked(kv, credentialID, expected))
}

function readAntigravityQuotaCooldownUnlocked(
  kv: KV.Interface,
  credentialID: string,
  now: number,
): Effect.Effect<StoredCooldown | undefined> {
  const key = cooldownKey(credentialID)
  return Effect.gen(function* () {
    const raw = yield* kv.get(key)
    const decoded = Schema.decodeUnknownOption(StoredCooldown)(raw)
    if (Option.isNone(decoded)) return undefined
    if (decoded.value.until <= now) {
      const removed = yield* removeAntigravityQuotaCooldownIfUnlocked(kv, credentialID, decoded.value)
      if (removed) return undefined
      const latestRaw = yield* kv.get(key)
      const latest = Option.getOrUndefined(Schema.decodeUnknownOption(StoredCooldown)(latestRaw))
      return latest && latest.until > now ? latest : undefined
    }
    return decoded.value
  })
}

export function readAntigravityQuotaCooldown(
  kv: KV.Interface,
  credentialID: string,
  now: number,
): Effect.Effect<StoredCooldown | undefined> {
  return cooldownMutex.withLock(credentialID)(readAntigravityQuotaCooldownUnlocked(kv, credentialID, now))
}

export interface Options {
  readonly command?: readonly string[]
  readonly cacheTtlMs?: number
  readonly timeoutMs?: number
  readonly now?: () => number
  readonly baseEnv?: NodeJS.ProcessEnv
}

export interface AccountQueryOptions {
  readonly refresh?: boolean
  readonly credentialID?: string
}

export interface RecordQuotaInput {
  readonly credentialID?: string
  readonly retryAfterMs?: number
  readonly reason?: string
  readonly now?: number
}

export interface Interface {
  readonly get: (options?: AccountQueryOptions) => Effect.Effect<UsageLimits.AntigravityUsage>
  readonly recordQuota: (input: RecordQuotaInput) => Effect.Effect<void>
  readonly clearCooldown: (credentialID: string) => Effect.Effect<void>
  readonly invalidate: (credentialID?: string) => Effect.Effect<void>
}

export class Service extends Context.Service<Service, Interface>()("@opencode/AntigravityUsage") {}

interface CachedAccount {
  readonly at: number
  readonly generation: string
  readonly groups: UsageLimits.AntigravityGroup[]
  readonly error?: string
}

interface ParsedAccount {
  readonly groups: UsageLimits.AntigravityGroup[]
  readonly fetchedAt: number
  readonly error?: string
  readonly stale?: boolean
}

export const layer = (options?: Options) =>
  Layer.effect(
    Service,
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const integrations = yield* Integration.Service
      const kv = yield* KV.Service
      const bus = yield* Bus.Service
      const command = options?.command ?? ["agy", "usage", "--json"]
      const cacheTtlMs = options?.cacheTtlMs ?? DEFAULT_CACHE_TTL_MS
      const timeoutMs = options?.timeoutMs ?? DEFAULT_USAGE_TIMEOUT_MS
      const baseEnv = options?.baseEnv ?? process.env
      const now = options?.now ?? Date.now
      const cache = new Map<string, CachedAccount>()
      const inflight = new Map<string, { readonly generation: string; readonly promise: Promise<ParsedAccount> }>()
      const generations = new Map<string, number>()
      let globalGeneration = 0
      const generationOf = (credentialID: string) =>
        `${globalGeneration}:${generations.get(credentialID) ?? 0}:${cooldownEpoch(credentialID)}`
      const invalidateAccount = (credentialID?: string) => {
        if (credentialID === undefined) {
          globalGeneration += 1
          cache.clear()
          inflight.clear()
          return
        }
        generations.set(credentialID, (generations.get(credentialID) ?? 0) + 1)
        cache.delete(credentialID)
        inflight.delete(credentialID)
      }

      yield* bus.subscribe([Credential.Event.Updated, Credential.Event.Switched]).pipe(
        Stream.filter((event) => event.data.integrationID === INTEGRATION_ID),
        Stream.runForEach(() =>
          Effect.sync(() => {
            invalidateAccount()
          }),
        ),
        Effect.forkScoped,
      )

      const query = (
        credentialID: string,
        env: NodeJS.ProcessEnv | undefined,
        refresh: boolean,
        minFetchedAt?: number,
      ) =>
        Effect.gen(function* () {
          const current = now()
          const generation = generationOf(credentialID)
          if (!refresh) {
            const cached = cache.get(credentialID)
            if (
              cached &&
              cached.generation === generation &&
              current - cached.at < cacheTtlMs &&
              (minFetchedAt === undefined || cached.at >= minFetchedAt)
            ) {
              return {
                groups: cached.groups,
                fetchedAt: cached.at,
                ...(cached.error === undefined ? {} : { error: cached.error }),
              } satisfies ParsedAccount
            }
          }
          const existing = inflight.get(credentialID)
          if (existing && existing.generation === generation) {
            const result = yield* Effect.promise(() => existing.promise)
            return generationOf(credentialID) === generation ? result : { ...result, stale: true }
          }
          const promise = (async (): Promise<ParsedAccount> => {
            try {
              const raw = await runAntigravityUsageCommand({
                command,
                env,
                timeoutMs,
              })
              const fetchedAt = now()
              return { groups: parseAntigravityUsageOutput(raw, fetchedAt), fetchedAt }
            } catch (error) {
              const message =
                error instanceof Error && error.message.startsWith("Antigravity ")
                  ? error.message
                  : "Antigravity usage query failed"
              return { groups: [], fetchedAt: now(), error: message }
            }
          })()
          inflight.set(credentialID, { generation, promise })
          try {
            const result = yield* Effect.promise(() => promise)
            const stale = generationOf(credentialID) !== generation
            if (!stale) {
              cache.set(credentialID, {
                at: result.fetchedAt,
                generation,
                groups: result.groups,
                ...(result.error === undefined ? {} : { error: result.error }),
              })
            }
            return stale ? { ...result, stale: true } : result
          } finally {
            if (inflight.get(credentialID)?.promise === promise) inflight.delete(credentialID)
          }
        })

      const get = Effect.fn("AntigravityUsage.get")(function* (queryOptions?: AccountQueryOptions) {
        const refresh = queryOptions?.refresh === true
        const filter = queryOptions?.credentialID
        const all = yield* credentials.list(INTEGRATION_ID)
        const activeConnection = yield* integrations.connection.active(INTEGRATION_ID)
        const activeID = activeConnection?.type === "credential" ? activeConnection.id : undefined
        const requestedAt = now()
        const eligible = all.filter(
          (credential) =>
            isAntigravityCredential(credential.value) && (filter === undefined || credential.id === filter),
        )
        const accounts = yield* Effect.forEach(
          eligible,
          (credential) =>
            Effect.gen(function* () {
              const label = sanitizeText(credential.label, 160)
              const cooldown = yield* readAntigravityQuotaCooldown(kv, credential.id, requestedAt)
              const account = resolveAntigravityAccount({ id: credential.id, value: credential.value })
              if (!account || (credential.value.type === "oauth" && !account.env)) {
                return {
                  credentialID: credential.id,
                  ...(label === undefined ? {} : { label }),
                  active: activeID === credential.id,
                  status: "error" as const,
                  groups: [],
                  fetchedAt: requestedAt,
                  error: "Antigravity account profile is unavailable",
                  ...(cooldown
                    ? {
                        cooldown: {
                          since: cooldown.since,
                          until: cooldown.until,
                          reason: cooldown.reason,
                          scope: cooldown.scope,
                        },
                        resetAt: cooldown.until,
                      }
                    : {}),
                }
              }
              const env = account.env ? { ...baseEnv, ...account.env } : baseEnv
              const result = yield* query(credential.id, env, refresh, cooldown?.since)
              if (result.stale) {
                const currentCooldown = yield* readAntigravityQuotaCooldown(kv, credential.id, now())
                return {
                  credentialID: credential.id,
                  ...(label === undefined ? {} : { label }),
                  active: activeID === credential.id,
                  status: currentCooldown ? ("cooling" as const) : ("error" as const),
                  groups: result.groups,
                  fetchedAt: result.fetchedAt,
                  ...(currentCooldown
                    ? {
                        cooldown: {
                          since: currentCooldown.since,
                          until: currentCooldown.until,
                          reason: currentCooldown.reason,
                          scope: currentCooldown.scope,
                        },
                        resetAt: currentCooldown.until,
                      }
                    : { error: "Antigravity usage query was invalidated by a quota update" }),
                }
              }
              const queryError = result.error
              if (queryError) {
                return {
                  credentialID: credential.id,
                  ...(label === undefined ? {} : { label }),
                  active: activeID === credential.id,
                  status: "error" as const,
                  groups: [],
                  fetchedAt: result.fetchedAt,
                  error: queryError,
                  ...(cooldown
                    ? {
                        cooldown: {
                          since: cooldown.since,
                          until: cooldown.until,
                          reason: cooldown.reason,
                          scope: cooldown.scope,
                        },
                        resetAt: cooldown.until,
                      }
                    : {}),
                }
              }
              const buckets = result.groups.flatMap((group) => group.buckets)
              if (buckets.length === 0) {
                return {
                  credentialID: credential.id,
                  ...(label === undefined ? {} : { label }),
                  active: activeID === credential.id,
                  status: "error" as const,
                  groups: [],
                  fetchedAt: result.fetchedAt,
                  error: "Antigravity usage output contained no usage limits",
                  ...(cooldown
                    ? {
                        cooldown: {
                          since: cooldown.since,
                          until: cooldown.until,
                          reason: cooldown.reason,
                          scope: cooldown.scope,
                        },
                        resetAt: cooldown.until,
                      }
                    : {}),
                }
              }
              const hasAvailable = buckets.some((bucket) => bucket.remainingPercent > 0)
              let remainingCooldown = hasAvailable ? undefined : cooldown
              if (hasAvailable) {
                const latest = yield* readAntigravityQuotaCooldown(kv, credential.id, now())
                if (latest && cooldown && sameCooldown(latest, cooldown)) {
                  yield* removeAntigravityQuotaCooldownIf(kv, credential.id, latest)
                }
                remainingCooldown = yield* readAntigravityQuotaCooldown(kv, credential.id, now())
              }
              const exhausted = buckets.length > 0 && !hasAvailable
              const resetAt =
                remainingCooldown?.until ??
                (exhausted
                  ? buckets
                      .map((bucket) => bucket.resetAt)
                      .filter((value): value is number => value !== undefined && value > requestedAt)
                      .sort((a, b) => a - b)[0]
                  : undefined)
              return {
                credentialID: credential.id,
                ...(label === undefined ? {} : { label }),
                active: activeID === credential.id,
                status: remainingCooldown || exhausted ? ("cooling" as const) : ("available" as const),
                groups: result.groups,
                fetchedAt: result.fetchedAt,
                ...(resetAt === undefined ? {} : { resetAt }),
                ...(remainingCooldown
                  ? {
                      cooldown: {
                        since: remainingCooldown.since,
                        until: remainingCooldown.until,
                        reason: remainingCooldown.reason,
                        scope: remainingCooldown.scope,
                      },
                    }
                  : {}),
              }
            }),
          { concurrency: 2 },
        )
        return { accounts, fetchedAt: now() }
      })

      return Service.of({
        get,
        recordQuota: (input) =>
          Effect.gen(function* () {
            yield* recordAntigravityQuotaCooldown(kv, {
              ...(input.credentialID === undefined ? {} : { credentialID: input.credentialID }),
              ...(input.retryAfterMs === undefined ? {} : { retryAfterMs: input.retryAfterMs }),
              ...(input.reason === undefined ? {} : { reason: input.reason }),
              now: input.now ?? now(),
            })
            if (input.credentialID !== undefined) invalidateAccount(input.credentialID)
          }),
        clearCooldown: (credentialID) => clearAntigravityQuotaCooldown(kv, credentialID),
        invalidate: (credentialID) => Effect.sync(() => invalidateAccount(credentialID)),
      })
    }),
  )

export const node = makeLocationNode({
  service: Service,
  layer: layer(),
  deps: [Credential.node, Integration.node, KV.node, Bus.node],
})
