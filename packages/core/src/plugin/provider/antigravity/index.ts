import { define } from "@opencode/plugin/effect/plugin"
import type { Credential } from "@opencode/schema/credential"
import { Effect, FiberHandle, Option, Schedule, Schema } from "effect"
import { isDeepStrictEqual } from "node:util"
import { Environment } from "../../../environment/index.js"
import { Flag } from "../../../flag.js"
import { IntegrationConnection } from "../../../integration/connection.js"
import { Model } from "../../../model.js"
import { Provider } from "../../../provider.js"
import type { PluginInternal } from "../../internal.js"
import { ProviderRefresh } from "../refresh.js"
import { connectAntigravity } from "./connection.js"
import { which } from "../../../util/which.js"
import { antigravityCommand } from "./command.js"
import {
  catalogFromSource,
  effectiveContextLimit,
  hydrateContextLimit,
  officialCatalogCost,
  registerContextLimitReloader,
} from "./models.js"
import {
  antigravityCredentialLabel,
  authorizeAntigravityLogin,
  checkAuthStatus,
  LOGIN_METHOD_ID,
  loginCommand,
  METHOD_ID,
  resolveAntigravityAccount,
  resolveCredentialHome,
  revokeAntigravityLogin,
} from "./profile.js"

const ID = Provider.ID.antigravity
const CONTEXT_LIMITS_KEY = "antigravity:context-limits"
const contextLimitKey = (modelID: string) => `antigravity:context-limit:${modelID}`
const PROBED_LIMITS_KEY = "antigravity:probed-limits"
const CATALOG_KEY = "antigravity:catalog"
const StoredLimits = Schema.Record(Schema.String, Schema.Number)
const StoredCatalog = Schema.Struct({
  image: Schema.optionalKey(Schema.Boolean),
  audio: Schema.optionalKey(Schema.Boolean),
  embeddedContext: Schema.optionalKey(Schema.Boolean),
  models: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      modelID: Schema.String,
      name: Schema.String,
      variants: Schema.Array(
        Schema.Struct({
          id: Schema.String,
          settings: Schema.optionalKey(Schema.Record(Schema.String, Schema.Unknown)),
        }),
      ),
    }),
  ),
})

const INITIAL_USAGE_MS = 150
const MODEL_USAGE_MS = 100
const PROBE_TIMEOUT_MS = 5_000
// agy exposes no model output-token ceiling, so publish OpenCode's conventional default instead of a misleading 0.
const DEFAULT_OUTPUT_LIMIT = 32_000

export type UsageProbe = {
  readonly current: () => number | undefined
  readonly seq: () => number
  /** Resolves true only when a usage update arrives after `afterSeq`; false on timeout or abort. */
  readonly wait: (afterSeq: number, ms: number, signal: AbortSignal) => Promise<boolean>
}

export async function probeContextLimits(
  agent: {
    readonly select: (id: string, effort?: string) => Promise<void>
    readonly close: () => Promise<void>
  },
  models: readonly { readonly id: string; readonly modelID: string }[],
  usage: UsageProbe,
  signal: AbortSignal,
  options?: {
    readonly initialMs?: number
    readonly modelMs?: number
    readonly timeoutMs?: number
    readonly onSelectError?: (model: { readonly id: string; readonly modelID: string }) => void
  },
) {
  const limits: Record<string, number> = {}
  const modelMs = options?.modelMs ?? MODEL_USAGE_MS
  const deadline = AbortSignal.timeout(options?.timeoutMs ?? PROBE_TIMEOUT_MS)
  const probeSignal = AbortSignal.any([signal, deadline])
  const stop = () => {
    void agent.close().catch(() => {})
  }
  probeSignal.addEventListener("abort", stop, { once: true })
  try {
    const initial = await usage.wait(0, options?.initialMs ?? INITIAL_USAGE_MS, probeSignal)
    if (signal.aborted) throw signal.reason
    if (!initial || deadline.aborted) return limits
    // Best-effort: agy acp emits usage_update whenever a model switch changes the context window.
    // usage_update carries no model identity, so attribution requires exactly one notification
    // for the select and no other notification in its quiet window. Any extra, delayed, or
    // ambiguous notification drops accumulated guesses instead of assigning them to a model;
    // real turns still report authoritative limits later.
    const drainQuiet = async (afterSeq: number) => {
      let seq = afterSeq
      let observed = false
      while (!probeSignal.aborted && !deadline.aborted) {
        if (!(await usage.wait(seq, modelMs, probeSignal))) return observed
        seq = usage.seq()
        observed = true
      }
      return observed
    }
    const clearLimits = () => {
      for (const key of Object.keys(limits)) delete limits[key]
    }
    for (const model of models) {
      if (signal.aborted) throw signal.reason
      if (deadline.aborted) break
      const before = usage.seq()
      let onAbort: (() => void) | undefined
      try {
        await Promise.race([
          agent.select(model.modelID),
          new Promise<never>((_, reject) => {
            onAbort = () => reject(probeSignal.reason)
            probeSignal.addEventListener("abort", onAbort, { once: true })
          }),
        ])
      } catch {
        if (signal.aborted) throw signal.reason
        if (deadline.aborted) break
        // A failed select may still emit a delayed notification. Stop this connection
        // instead of attributing that notification to the next model.
        options?.onSelectError?.(model)
        break
      } finally {
        if (onAbort) probeSignal.removeEventListener("abort", onAbort)
      }
      const updated = await usage.wait(before, modelMs, probeSignal)
      if (signal.aborted) throw signal.reason
      if (!updated) {
        const observed = await drainQuiet(usage.seq())
        if (signal.aborted) throw signal.reason
        if (deadline.aborted) break
        const count = usage.seq() - before
        if (!observed || count === 0) break
        if (count !== 1) {
          clearLimits()
          break
        }
        continue
      }
      await drainQuiet(usage.seq())
      if (signal.aborted) throw signal.reason
      if (usage.seq() - before !== 1) {
        clearLimits()
        break
      }
      const limit = usage.current()
      if (limit !== undefined) limits[model.id] = limit
      if (deadline.aborted) break
    }
    return limits
  } finally {
    probeSignal.removeEventListener("abort", stop)
  }
}

async function discover(directory: string, signal: AbortSignal, env?: NodeJS.ProcessEnv) {
  const probeConnection = async (inputModels?: readonly ReturnType<typeof catalogFromSource>[number][]) => {
    let observedLimit: number | undefined
    let usageSeq = 0
    let notifyUsage: (() => void) | undefined
    const usage: UsageProbe = {
      current: () => observedLimit,
      seq: () => usageSeq,
      wait: (afterSeq, ms, waitSignal) => {
        if (usageSeq > afterSeq) return Promise.resolve(true)
        if (waitSignal.aborted) return Promise.resolve(false)
        return new Promise<boolean>((resolve) => {
          let seen = false
          const notify = () => finish(true)
          const finish = (updated: boolean) => {
            if (seen) return
            seen = true
            clearTimeout(timer)
            waitSignal.removeEventListener("abort", onAbort)
            if (notifyUsage === notify) notifyUsage = undefined
            resolve(updated)
          }
          const onAbort = () => finish(false)
          notifyUsage = notify
          waitSignal.addEventListener("abort", onAbort, { once: true })
          const timer = setTimeout(() => finish(false), ms)
        })
      },
    }
    const agent = await connectAntigravity(
      antigravityCommand,
      directory,
      {
        requestPermission: () => ({ outcome: { outcome: "cancelled" } }),
        createElicitation: async () => ({ action: "cancel" }),
        sessionUpdate: ({ update }) => {
          if (update.sessionUpdate !== "usage_update") return
          if (!Number.isFinite(update.size) || update.size <= 0) return
          observedLimit = Math.floor(update.size)
          usageSeq++
          notifyUsage?.()
        },
      },
      AbortSignal.any([signal, AbortSignal.timeout(15_000)]),
      undefined,
      undefined,
      env,
    )
    try {
      const models = inputModels ?? catalogFromSource(agent.catalog)
      let failedID: string | undefined
      const limits = await probeContextLimits(
        {
          select: (id) => agent.select(id, undefined, { probe: true }),
          close: () => agent.close(),
        },
        models,
        usage,
        signal,
        {
          onSelectError: (model) => {
            failedID = model.id
          },
        },
      )
      return {
        models,
        limits,
        failedID,
        image: agent.image === true,
        audio: agent.audio === true,
        embeddedContext: agent.embeddedContext === true,
      }
    } finally {
      await agent.close()
    }
  }

  const first = await probeConnection()
  const limits = { ...first.limits }
  const failedIndex = first.failedID
    ? first.models.findIndex((model) => model.id === first.failedID)
    : first.models.length
  let cursor = failedIndex + 1
  while (first.failedID && cursor > 0 && cursor < first.models.length) {
    const batch = first.models.slice(cursor)
    const next = await probeConnection(batch)
    Object.assign(limits, next.limits)
    if (!next.failedID) break
    const nextFailed = batch.findIndex((model) => model.id === next.failedID)
    if (nextFailed < 0) break
    cursor += nextFailed + 1
  }
  return {
    models: first.models,
    image: first.image,
    audio: first.audio,
    embeddedContext: first.embeddedContext,
    limits,
  }
}

export const AntigravityPlugin = define({
  id: "opencode.provider.antigravity",
  effect: Effect.fn("Antigravity.Plugin")(function* (ctx) {
    if (!(yield* Flag.enabled("antigravity"))) return
    const environment = yield* Effect.serviceOption(Environment.Service)
    if (Option.isSome(environment) && !environment.value.local) return
    const hasBinary = Boolean(which(antigravityCommand[0]))
    const storedCatalog = hasBinary
      ? Schema.decodeUnknownOption(StoredCatalog)(yield* ctx.storage.get(CATALOG_KEY))
      : Option.none()
    let discovered: Omit<Awaited<ReturnType<typeof discover>>, "limits"> | undefined = Option.isSome(storedCatalog)
      ? {
          image: storedCatalog.value.image === true,
          audio: storedCatalog.value.audio === true,
          embeddedContext: storedCatalog.value.embeddedContext === true,
          models: storedCatalog.value.models.map((model) => ({
            ...model,
            variants: model.variants.map((variant) => ({
              id: Model.VariantID.make(variant.id),
              ...(variant.settings ? { settings: variant.settings } : {}),
            })),
          })),
        }
      : undefined
    const decodeLimits = (raw: unknown) => {
      const parsed = Schema.decodeUnknownOption(StoredLimits)(raw)
      return new Map<string, number>(
        Option.isSome(parsed)
          ? Object.entries(parsed.value).filter(([, size]) => Number.isFinite(size) && size > 0)
          : [],
      )
    }
    // Verified limits come from real turn usage_update events and always take precedence over
    // best-effort discovery probing. Each model is persisted under its own key so concurrent
    // Locations never overwrite each other's verified limits; legacy combined map stays readable.
    const verifiedLimits = new Map(
      Array.from(decodeLimits(yield* ctx.storage.get(CONTEXT_LIMITS_KEY)), ([id, size]) => [id, { size }]),
    )
    const hydrateVerifiedLimits = (modelIDs: readonly string[]) =>
      Effect.forEach(
        modelIDs,
        (modelID) =>
          hydrateContextLimit(verifiedLimits, modelID, ctx.storage.get(contextLimitKey(modelID))).pipe(
            Effect.orElseSucceed(() => false),
          ),
        { concurrency: "unbounded" },
      ).pipe(Effect.map((changes) => changes.some(Boolean)))
    if (discovered?.models.length) yield* hydrateVerifiedLimits(discovered.models.map((model) => model.id))
    let probedLimits = decodeLimits(yield* ctx.storage.get(PROBED_LIMITS_KEY))
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        registerContextLimitReloader(ctx.location.directory, verifiedLimits, (modelID, size) =>
          ctx.storage.set(contextLimitKey(modelID), size).pipe(Effect.ignore, Effect.andThen(ctx.provider.reload())),
        ),
      ),
      (unregister) => Effect.sync(unregister),
    )
    yield* ctx.integration.transform((editor) => {
      editor.update(ID, (integration) => {
        integration.name = "Google Antigravity"
      })
      editor.method.update({
        integrationID: ID,
        method: {
          id: LOGIN_METHOD_ID,
          type: "oauth",
          label: "Sign in with Google Antigravity (agy login)",
        },
        authorize: () => authorizeAntigravityLogin(),
        label: antigravityCredentialLabel,
        revoke: (value) => revokeAntigravityLogin(value),
      })
      editor.method.update({
        integrationID: ID,
        method: {
          id: METHOD_ID,
          type: "external",
          label: "Existing Antigravity profile directory",
          form: [
            {
              key: "home",
              type: "string",
              title: "Profile home directory",
              description: "Isolated HOME directory for an existing agy login. Leave empty to use your default HOME.",
              required: false,
              placeholder: "~/.antigravity-profiles/work",
            },
          ],
        },
      })
    })
    yield* ctx.provider.transform((editor) => {
      editor.add({
        info: { id: ID, name: "Google Antigravity", activation: "enabled", package: "" },
        models: (discovered?.models ?? []).map((model) => ({
          ...Model.Info.default(ID, Model.ID.make(model.id)),
          modelID: Model.ID.make(model.modelID),
          name: model.name,
          variants: model.variants,
          limit: {
            context: effectiveContextLimit(
              model.id,
              verifiedLimits.get(model.id)?.size ?? probedLimits.get(model.id) ?? 0,
            ),
            output: DEFAULT_OUTPUT_LIMIT,
          },
          capabilities: {
            tools: true,
            input: [
              "text",
              ...(discovered?.image ? ["image"] : []),
              ...(discovered?.audio ? ["audio"] : []),
              ...(discovered?.embeddedContext ? ["pdf", "video"] : []),
            ],
            output: ["text"],
          },
          cost: officialCatalogCost(model.id, (providerID, id) => editor.get(providerID)?.models.get(id)?.cost),
        })),
      })
    })
    const discovery = yield* FiberHandle.make<void, never>()
    const runDiscovery = (retryCold: boolean) =>
      Effect.gen(function* () {
        const connection = yield* ctx.integration.connection.active(ID)
        const value = connection
          ? yield* ctx.integration.connection.resolve(connection).pipe(Effect.orElseSucceed(() => undefined))
          : undefined
        const stillActive = () =>
          ctx.integration.connection
            .active(ID)
            .pipe(Effect.map((current) => IntegrationConnection.key(current) === IntegrationConnection.key(connection)))
        const setStatus = (status: IntegrationConnection.Status | undefined) => {
          if (!connection) return Effect.void
          return stillActive().pipe(
            Effect.flatMap((same) =>
              same ? ctx.integration.connection.status({ integrationID: ID, connection, status }) : Effect.void,
            ),
          )
        }
        const target = resolveDiscoveryTarget(connection, value)
        if (target.unavailable) {
          yield* setStatus({
            status: "needs_auth",
            message: "Selected Antigravity account is unavailable.",
          })
          yield* Effect.logWarning("Antigravity models unavailable; selected account cannot be resolved")
          return
        }
        const home = target.home
        const env = target.env
        yield* Effect.suspend(() => {
          if (!which(antigravityCommand[0])) return Effect.fail(`${antigravityCommand[0]} not found on PATH`)
          return Effect.tryPromise({
            try: (signal) => discover(ctx.location.directory, signal, env),
            catch: (error) => (error instanceof Error ? error.message : String(error)),
          })
        }).pipe(
          // `agy` may be installed or signed in after OpenCode starts, so keep trying briefly on cold cache.
          retryCold && !discovered
            ? Effect.retry({ schedule: Schedule.spaced("15 seconds"), times: 7 })
            : Effect.tapError(() => Effect.void),
          Effect.flatMap((result) =>
            Effect.gen(function* () {
              if (!(yield* stillActive())) return
              const nextCatalog = {
                models: result.models,
                image: result.image,
                audio: result.audio,
                embeddedContext: result.embeddedContext,
              }
              const catalogChanged = !isDeepStrictEqual(discovered, nextCatalog)
              discovered = nextCatalog
              const verifiedChanged = yield* hydrateVerifiedLimits(result.models.map((model) => model.id))
              const nextProbed = new Map<string, number>(
                result.models.flatMap(({ id }) => {
                  const observed = result.limits[id]
                  const size = Number.isFinite(observed) && observed > 0 ? observed : probedLimits.get(id)
                  return size === undefined ? [] : [[id, size]]
                }),
              )
              const probedChanged =
                nextProbed.size !== probedLimits.size ||
                [...nextProbed.entries()].some(([modelID, size]) => probedLimits.get(modelID) !== size)
              probedLimits = nextProbed
              yield* Effect.all([
                ctx.storage.set(CATALOG_KEY, nextCatalog).pipe(Effect.ignore),
                probedChanged
                  ? ctx.storage.set(PROBED_LIMITS_KEY, Object.fromEntries(probedLimits)).pipe(Effect.ignore)
                  : Effect.void,
                setStatus(undefined),
              ])
              if (catalogChanged || probedChanged || verifiedChanged) yield* ctx.provider.reload()
            }),
          ),
          Effect.catch((error) =>
            Effect.gen(function* () {
              if (connection) {
                const status = !which(antigravityCommand[0])
                  ? {
                      status: "needs_auth" as const,
                      message: `Antigravity CLI (${antigravityCommand[0]}) is not installed on PATH.`,
                    }
                  : yield* Effect.promise((signal) => checkAuthStatus(antigravityCommand, env, signal)).pipe(
                      Effect.map((auth) => discoveryAuthStatus(auth, error, home)),
                    )
                yield* setStatus(status)
              }
              yield* Effect.logWarning("Antigravity models unavailable; check agy and agy login", { error })
            }),
          ),
        )
      })
    yield* ProviderRefresh.onSwitch(ID, FiberHandle.run(discovery, runDiscovery(false)))
    yield* FiberHandle.run(discovery, runDiscovery(true)).pipe(Effect.asVoid)
  }),
} satisfies PluginInternal.InternalPlugin)

export function resolveDiscoveryTarget(
  connection:
    | { readonly type: "credential"; readonly id: string }
    | { readonly type: "env"; readonly name: string }
    | undefined,
  value: Credential.Value | undefined,
):
  | { readonly unavailable: true }
  | {
      readonly unavailable: false
      readonly home: string | undefined
      readonly env: NodeJS.ProcessEnv | undefined
    } {
  if (connection?.type === "credential") {
    const account = value ? resolveAntigravityAccount({ id: connection.id, value }) : undefined
    if (!account) return { unavailable: true }
    return { unavailable: false, home: resolveCredentialHome(value), env: account.env }
  }
  return { unavailable: false, home: undefined, env: undefined }
}

export function discoveryAuthStatus(
  auth: Awaited<ReturnType<typeof checkAuthStatus>>,
  discoveryError: string,
  home: string | undefined,
): IntegrationConnection.Status {
  if (auth.signedIn) return { status: "needs_auth", message: discoveryError }
  return {
    status: "needs_auth",
    message: auth.migrationError ?? `Not signed in to Antigravity. Run \`${loginCommand(home)}\` to sign in.`,
  }
}
