export * as SessionAcpExternal from "./external.js"

import { Model as ModelSchema } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { and, eq } from "drizzle-orm"
import { Effect, Exit, Option, Schema, Semaphore } from "effect"
import { canonicalPath, listSessions, type ExternalSessionSummary } from "#acp-connection"
import { Bus } from "../../bus.js"
import { Database } from "../../database/database.js"
import { Flag } from "../../flag.js"
import { KV } from "../../kv.js"
import { KVTable } from "../../kv/sql.js"
import { Location } from "../../location.js"
import { LocationServiceMap } from "../../location-service-map.js"
import { Model } from "../../model.js"
import { Session } from "../../session.js"
import { SessionEvent } from "../event.js"
import { SessionProjector } from "../projector.js"
import { SessionSchema } from "../schema.js"
import { AcpBackend, type Peer } from "./backend.js"
import {
  accountContextToken,
  ExternalBinding,
  externalBindingKey,
  externalTargetKey,
  withoutExternalMetadata,
} from "./mapping.js"
import { readHistory } from "./reader.js"
import { cachedHistory, replaceHistory, snapshotKey, snapshotScope } from "./snapshot.js"

const LIST_TIMEOUT_MS = 15_000

const targetLocks = new Map<string, { readonly semaphore: Semaphore.Semaphore; waiters: number }>()

// A timed-out close releases the semaphore, not permission to start another
// process or detach its owner. The fence outlives the individual runner.
const unconfirmedExits = new Map<string, Promise<void> | undefined>()

export function fenceExit(target: string, error: unknown, peer?: Peer) {
  const reaped =
    peer?.reaped ??
    (error instanceof Error && "reaped" in error && error.reaped instanceof Promise ? error.reaped : undefined)
  // Setup can fail before spawning. A failed close, however, always needs
  // positive exit confirmation; peer.closed may only mean transport EOF.
  if (!peer && !reaped) return
  unconfirmedExits.set(target, reaped)
  void reaped
    ?.then(() => {
      if (unconfirmedExits.get(target) === reaped) unconfirmedExits.delete(target)
    })
    .catch(() => {})
}

export const exitUnconfirmed = Effect.fnUntraced(function* (target: string) {
  if (unconfirmedExits.has(target)) yield* Effect.promise(() => Promise.resolve())
  return unconfirmedExits.has(target)
})

// A lazy open accepts arbitrary IDs. A successful _session/read returning {}
// alone does not attest to the thread's directory. Keep recent observations
// for list-before-open; an existing owner gets durable evidence immediately.
const listed = new WeakMap<KV.Interface, Set<string>>()

/**
 * Serializes in-process reads/writes for a single external ACP target key.
 * Uses Effect-managed acquisition/release and Semaphore so typed failures, defects,
 * and interruptions always release the lock and clean up idle entries.
 */
export function withTargetLock<A, E, R>(targetKey: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
  return Effect.acquireUseRelease(
    Effect.sync(() => {
      let entry = targetLocks.get(targetKey)
      if (!entry) {
        entry = { semaphore: Semaphore.makeUnsafe(1), waiters: 0 }
        targetLocks.set(targetKey, entry)
      }
      entry.waiters++
      return entry
    }),
    (entry) => entry.semaphore.withPermits(1)(effect),
    (entry) =>
      Effect.sync(() => {
        entry.waiters--
        if (entry.waiters === 0 && targetLocks.get(targetKey) === entry) {
          targetLocks.delete(targetKey)
        }
      }),
  )
}

/** Atomically claims `targetKey -> sessionID` if absent; returns false if another owner already holds it. */
export const claimTargetIfAbsent = Effect.fnUntraced(function* (targetKey: string, sessionID: string) {
  const database = yield* Effect.serviceOption(Database.Service)
  if (Option.isSome(database)) {
    const inserted = yield* database.value.db
      .insert(KVTable)
      .values({ key: targetKey, value: sessionID })
      .onConflictDoNothing()
      .returning({ key: KVTable.key })
      .all()
      .pipe(Effect.orDie)
    return inserted.length > 0
  }
  const kv = yield* KV.Service
  const existing = yield* kv.get(targetKey)
  if (existing !== undefined) return false
  yield* kv.set(targetKey, sessionID)
  return true
})

/** Atomically removes `targetKey` only when it still points to `expectedSessionID`. */
export const removeTargetIfOwned = Effect.fnUntraced(function* (targetKey: string, expectedSessionID: string) {
  return yield* withTargetLock(
    targetKey,
    Effect.gen(function* () {
      const database = yield* Effect.serviceOption(Database.Service)
      if (Option.isSome(database)) {
        yield* database.value.db
          .delete(KVTable)
          .where(and(eq(KVTable.key, targetKey), eq(KVTable.value, expectedSessionID)))
          .run()
          .pipe(Effect.orDie)
        return
      }
      const kv = yield* KV.Service
      if ((yield* kv.get(targetKey)) === expectedSessionID) {
        yield* kv.remove(targetKey)
      }
    }),
  )
})

export interface BackendInfo {
  readonly id: string
  readonly name: string
  readonly providerID: Provider.ID
}

export class BackendNotFoundError extends Schema.TaggedError<BackendNotFoundError>()(
  "SessionAcpExternal.BackendNotFoundError",
  { backendID: Schema.String },
) {
  override get message() {
    return `ACP backend not found or unavailable: ${this.backendID}`
  }
}

export class BackendUnavailableError extends Schema.TaggedError<BackendUnavailableError>()(
  "SessionAcpExternal.BackendUnavailableError",
  { backendID: Schema.String, message: Schema.String },
) {}

export class InvalidSessionIdError extends Schema.TaggedError<InvalidSessionIdError>()(
  "SessionAcpExternal.InvalidSessionIdError",
  { message: Schema.String },
) {}

export class AccountContextMismatchError extends Schema.TaggedError<AccountContextMismatchError>()(
  "SessionAcpExternal.AccountContextMismatchError",
  { backendID: Schema.String, message: Schema.String },
) {}

export class ListFailedError extends Schema.TaggedError<ListFailedError>()(
  "SessionAcpExternal.ListFailedError",
  { backendID: Schema.String, message: Schema.String },
) {}

export class FeatureDisabledError extends Schema.TaggedError<FeatureDisabledError>()(
  "SessionAcpExternal.FeatureDisabledError",
  { message: Schema.String },
) {}

const requireEnabled = (flags: Option.Option<Flag.Interface>) =>
  Effect.gen(function* () {
    if (Option.isNone(flags)) return
    if (yield* flags.value.enabled("acp_external_sessions")) return
    return yield* new FeatureDisabledError({
      message: "External ACP session discovery is disabled; enable experimental.acp_external_sessions.",
    })
  })

function shortSessionId(sessionId: string) {
  return sessionId.length <= 12 ? sessionId : sessionId.slice(0, 8)
}

export const listBackends = Effect.fn("SessionAcpExternal.listBackends")(function* () {
  const backends = yield* AcpBackend.Service
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const enabled = yield* backends.list(flags)
  return enabled.map(
    (backend): BackendInfo => ({
      id: backend.id,
      name: backend.name,
      providerID: backend.providerID,
    }),
  )
})

export const listExternalSessions = Effect.fn("SessionAcpExternal.listExternalSessions")(function* (input: {
  readonly backendID: string
  readonly cursor?: string
}) {
  const backends = yield* AcpBackend.Service
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const location = yield* Location.Service
  const backend = yield* backends.getById(input.backendID, flags)
  if (!backend) return yield* new BackendNotFoundError({ backendID: input.backendID })
  const account = yield* backends.account(backend)
  const list = backend.listSessions ?? listSessions
  const result = yield* Effect.tryPromise({
    try: (signal) =>
      list(backend.command, location.directory, AbortSignal.any([signal, AbortSignal.timeout(LIST_TIMEOUT_MS)]), {
        ...(input.cursor ? { cursor: input.cursor } : {}),
        ...(account?.env ? { env: account.env } : {}),
      }),
    catch: (cause) =>
      new ListFailedError({
        backendID: backend.id,
        message: cause instanceof Error ? cause.message : String(cause),
      }),
  })
  const kv = yield* KV.Service
  const targets = listed.get(kv) ?? new Set<string>()
  listed.set(kv, targets)
  const cwd = canonicalPath(location.directory)
  const page = new Map<string, string>()
  for (const item of result.sessions) {
    if (!item.cwd || canonicalPath(item.cwd) !== cwd) continue
    const target = externalTargetKey(backend.id, cwd, item.sessionId, account?.key, location.workspaceID)
    page.set(target, item.sessionId)
    targets.delete(target)
    targets.add(target)
    if (targets.size > 4096) targets.delete(targets.values().next().value!)
  }
  if (page.size > 0) {
    const { db } = yield* Database.Service
    // Check the reverse claim and forward binding in the same transaction as
    // the write. A concurrent move, delete or unbind must not resurrect a row.
    const confirm = Effect.gen(function* () {
      for (const [target, sessionId] of page) {
        const owner = yield* kv.get(target)
        if (typeof owner !== "string") continue
        const key = externalBindingKey(owner)
        const decoded = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(key))
        if (Option.isNone(decoded)) continue
        const binding = decoded.value
        if (
          !binding.listed &&
          binding.backendID === backend.id &&
          binding.providerID === backend.providerID &&
          binding.cwd === cwd &&
          binding.workspaceID === location.workspaceID &&
          binding.accountKey === account?.key &&
          binding.sessionId === sessionId
        ) {
          yield* kv.set(key, { ...binding, listed: true })
        }
      }
    })
    yield* db.transaction(() => confirm, { behavior: "immediate" }).pipe(Effect.orDie)
  }
  return {
    ...result,
    accountContext: accountContextToken(backend.id, account?.key),
  }
})

export const openExternalSession = Effect.fn("SessionAcpExternal.openExternalSession")(function* (input: {
  readonly backendID: string
  readonly sessionId: string
  readonly title?: string
  readonly accountContext?: string
}) {
  const sessionId = input.sessionId
  if (!sessionId.trim()) {
    return yield* new InvalidSessionIdError({ message: "External session ID cannot be empty" })
  }
  const backends = yield* AcpBackend.Service
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const kv = yield* KV.Service
  const location = yield* Location.Service
  const models = yield* Effect.serviceOption(Model.Service)
  const sessions = yield* Session.Service
  const backend = yield* backends.getById(input.backendID, flags)
  if (!backend) return yield* new BackendNotFoundError({ backendID: input.backendID })
  const account = yield* backends.account(backend)
  const currentAccountContext = accountContextToken(backend.id, account?.key)
  if (input.accountContext !== undefined && input.accountContext !== currentAccountContext) {
    return yield* new AccountContextMismatchError({
      backendID: backend.id,
      message: `Active ${backend.name} account changed since sessions were listed; refresh and try again`,
    })
  }
  const cwd = canonicalPath(location.directory)
  const workspaceID = location.workspaceID
  const targetKey = externalTargetKey(backend.id, cwd, sessionId, account?.key, workspaceID)

  const resolveEligibleModel = Effect.fnUntraced(function* () {
    if (Option.isNone(models)) return undefined
    const availableModels = yield* models.value.available()
    const eligible = availableModels.filter((item) => item.providerID === backend.providerID && !item.package)
    const found = eligible.find(
      (item) =>
        backend.resolve(
          eligible,
          ModelSchema.Ref.make({ providerID: item.providerID, id: item.id }),
          location.directory,
        ) !== undefined,
    )
    if (!found) {
      return yield* new BackendUnavailableError({
        backendID: backend.id,
        message: `ACP backend ${backend.name} has no available ACP-routable model`,
      })
    }
    return ModelSchema.Ref.make({ providerID: found.providerID, id: found.id })
  })

  const lookupExisting = Effect.fnUntraced(function* () {
    const existingRaw = yield* kv.get(targetKey)
    if (typeof existingRaw !== "string") return { stale: undefined as string | undefined, found: undefined }
    const existingID = SessionSchema.ID.make(existingRaw)
    const existing = yield* sessions.get(existingID).pipe(Effect.orElseSucceed(() => undefined))
    const binding = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(externalBindingKey(existingID)))
    if (
      existing &&
      canonicalPath(existing.location.directory) === cwd &&
      (existing.location.workspaceID ?? undefined) === (workspaceID ?? undefined) &&
      Option.isSome(binding) &&
      binding.value.backendID === backend.id &&
      canonicalPath(binding.value.cwd) === cwd &&
      (binding.value.workspaceID ?? undefined) === (workspaceID ?? undefined) &&
      binding.value.sessionId === sessionId &&
      (binding.value.accountKey ?? undefined) === account?.key
    ) {
      return {
        stale: undefined as string | undefined,
        found: {
          session: existing,
          created: false,
          backendID: backend.id,
          externalSessionId: sessionId,
        },
      }
    }
    return { stale: existingRaw, found: undefined }
  })

  return yield* withTargetLock(
    targetKey,
    Effect.gen(function* () {
      const initial = yield* lookupExisting()
      if (initial.found) return initial.found
      if (initial.stale !== undefined) {
        const database = yield* Effect.serviceOption(Database.Service)
        if (Option.isSome(database)) {
          yield* database.value.db
            .delete(KVTable)
            .where(and(eq(KVTable.key, targetKey), eq(KVTable.value, initial.stale)))
            .run()
            .pipe(Effect.orDie)
        } else if ((yield* kv.get(targetKey)) === initial.stale) {
          yield* kv.remove(targetKey)
        }
      }
      const model = yield* resolveEligibleModel()
      const title = input.title?.trim() || `${backend.name} (${shortSessionId(sessionId)})`
      const ref = LocationServiceMap.canonical(
        Location.Ref.make({ directory: location.directory, workspaceID }),
      )
      // Protect creation -> binding -> target claim as an atomic unit with compensation
      // so interruption or failure between writes never leaves an orphaned external wrapper.
      return yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const created = yield* sessions.create({
            location: ref,
            title,
            ...(model ? { model } : {}),
            metadata: {
              acpExternal: {
                backendID: backend.id,
                backendName: backend.name,
                providerID: backend.providerID,
                sessionId,
                cwd,
                ...(workspaceID ? { workspaceID } : {}),
                ...(account?.key ? { accountKey: account.key } : {}),
              },
            },
          })
          const binding: ExternalBinding = {
            backendID: backend.id,
            providerID: backend.providerID,
            sessionId,
            cwd,
            ...(listed.get(kv)?.has(targetKey) ? { listed: true } : {}),
            ...(workspaceID ? { workspaceID } : {}),
            ...(account?.key ? { accountKey: account.key } : {}),
            ...(input.title?.trim() ? { title: input.title.trim() } : {}),
          }
          const rollback = kv.remove(externalBindingKey(created.id)).pipe(
            Effect.ignore,
            Effect.andThen(sessions.remove(created.id).pipe(Effect.ignore)),
          )
          const claimed = yield* kv.set(externalBindingKey(created.id), binding).pipe(
            Effect.andThen(claimTargetIfAbsent(targetKey, created.id)),
            Effect.onExit((exit) => (Exit.isFailure(exit) ? rollback : Effect.void)),
          )
          if (!claimed) {
            yield* rollback
            const winner = yield* lookupExisting()
            if (winner.found) return winner.found
            return yield* new BackendUnavailableError({
              backendID: backend.id,
              message: `Concurrent external session open conflicted for ${sessionId}; retry`,
            })
          }
          return {
            session: created,
            created: true,
            backendID: backend.id,
            externalSessionId: sessionId,
          }
        }),
      )
    }),
  )
})

const boundSession = Effect.fnUntraced(function* (sessionID: SessionSchema.ID) {
  const flags = yield* Effect.serviceOption(Flag.Service)
  yield* requireEnabled(flags)
  const sessions = yield* Session.Service
  const kv = yield* KV.Service
  const session = yield* sessions.get(sessionID)
  const decoded = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(externalBindingKey(sessionID)))
  if (Option.isNone(decoded) || !decoded.value.sessionId.trim() || !decoded.value.cwd)
    return yield* new InvalidSessionIdError({ message: "Session is not bound to an external ACP session" })
  const binding = decoded.value
  const target = externalTargetKey(
    binding.backendID,
    canonicalPath(binding.cwd),
    binding.sessionId,
    binding.accountKey,
    binding.workspaceID,
  )
  return { session, binding, target, flags, kv }
})

const requireExit = Effect.fnUntraced(function* (target: string, backendID: string) {
  if (yield* exitUnconfirmed(target))
    return yield* new BackendUnavailableError({
      backendID,
      message: "Previous external ACP process exit is unconfirmed",
    })
})

export const history = Effect.fn("SessionAcpExternal.history")(function* (sessionID: SessionSchema.ID, sync = false) {
  const { binding, target, kv, flags } = yield* boundSession(sessionID)
  const scope = snapshotScope(binding)
  const location = yield* Location.Service
  const backends = yield* AcpBackend.Service
  const mismatch = new InvalidSessionIdError({ message: "External ACP session scope or ownership changed" })

  const authorize = Effect.fnUntraced(function* () {
    const current = yield* boundSession(sessionID)
    if (
      snapshotScope(current.binding) !== scope ||
      canonicalPath(current.session.location.directory) !== binding.cwd ||
      canonicalPath(location.directory) !== binding.cwd ||
      current.session.location.workspaceID !== binding.workspaceID ||
      location.workspaceID !== binding.workspaceID ||
      (yield* kv.get(target)) !== sessionID
    )
      return yield* mismatch
    const backend = yield* backends.getById(binding.backendID, flags)
    if (!backend) return yield* new BackendNotFoundError({ backendID: binding.backendID })
    if (backend.providerID !== binding.providerID) return yield* mismatch
    const account = yield* backends.account(backend)
    if (account?.unavailable || account?.key !== binding.accountKey)
      return yield* new AccountContextMismatchError({
        backendID: backend.id,
        message: `Active ${backend.name} account changed since the session was attached`,
      })
    return { backend, account, listed: current.binding.listed }
  })
  const checked = authorize().pipe(
    Effect.tapError((error) =>
      error instanceof AccountContextMismatchError || error instanceof InvalidSessionIdError
        ? kv.remove(snapshotKey(sessionID))
        : Effect.void,
    ),
  )
  if (!sync) {
    yield* checked
    return yield* cachedHistory(kv, sessionID, scope)
  }
  return yield* withTargetLock(
    target,
    Effect.gen(function* () {
      yield* requireExit(target, binding.backendID)
      const { backend, account } = yield* checked
      const accountContext = accountContextToken(backend.id, account?.key)
      const context = yield* Effect.context<Session.Service | KV.Service>()
      const run = Effect.runPromiseWith(context)
      // Cancellation must join teardown before releasing the target semaphore.
      let task: ReturnType<typeof readHistory> | undefined
      const replay = yield* Effect.tryPromise({
        try: (signal) => {
          task = readHistory({
            backend,
            binding,
            account,
            accountContext,
            signal,
            verify: async () => {
              const current = await run(checked, { signal })
              if (!current.listed)
                throw new Error("ACP history scope unconfirmed; list sessions in this project first")
            },
          })
          void task.catch((cause) => fenceExit(target, cause))
          return task
        },
        catch: (cause) =>
          new BackendUnavailableError({
            backendID: backend.id,
            message:
              cause instanceof SyntaxError
                ? "Malformed ACP history frame"
                : cause instanceof Error
                  ? cause.message
                  : "ACP history read failed",
          }),
      }).pipe(
        Effect.onInterrupt(() =>
          Effect.gen(function* () {
            yield* Effect.promise(async () => {
              await task?.catch(() => {})
            })
            yield* checked.pipe(Effect.ignore)
          }),
        ),
        Effect.timeoutOrElse({
          duration: "30 seconds",
          orElse: () =>
            Effect.fail(new BackendUnavailableError({ backendID: backend.id, message: "ACP history read timed out" })),
        }),
        Effect.result,
      )
      yield* checked
      const snapshot = yield* Effect.fromResult(replay)
      const updated = yield* replaceHistory(kv, sessionID, scope, target, snapshot)
      if (!updated) return yield* mismatch
      return updated
    }),
  )
})

export const unbind = Effect.fn("SessionAcpExternal.unbind")(function* (sessionID: SessionSchema.ID) {
  const { target, binding } = yield* boundSession(sessionID)
  const bus = yield* Bus.Service
  const { db } = yield* Database.Service
  return yield* withTargetLock(
    target,
    Effect.gen(function* () {
      yield* requireExit(target, binding.backendID)
      const expected = (yield* Bus.latestSequence(db, sessionID)) + 1
      const current = yield* boundSession(sessionID)
      const conflict = new InvalidSessionIdError({ message: "External ACP session changed during detachment; retry" })
      if (current.target !== target) return yield* conflict
      const metadata = { ...withoutExternalMetadata(current.session.metadata), acpDetached: true }
      yield* bus.publish(
        SessionEvent.MetadataUpdated,
        { sessionID, metadata },
        {
          commit: (sequence) =>
            Effect.gen(function* () {
              if (sequence !== expected) return yield* conflict
              const row = Schema.decodeUnknownOption(ExternalBinding)(
                yield* current.kv.get(externalBindingKey(sessionID)),
              )
              if (Option.isNone(row) || snapshotScope(row.value) !== snapshotScope(binding)) return yield* conflict
              yield* SessionProjector.releaseAcpState(db, sessionID)
            }),
        },
      )
      return { sessionID, detached: true as const }
    }),
  )
})

export type { ExternalSessionSummary }
