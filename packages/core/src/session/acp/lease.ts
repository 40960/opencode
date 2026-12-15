import { and, eq } from "drizzle-orm"
import { Context, Effect, Option, Schema, Semaphore } from "effect"
import { canonicalPath, processStart } from "#acp-connection"
import { Database } from "../../database/database.js"
import { KV } from "../../kv.js"
import { KVTable } from "../../kv/sql.js"
import type { SessionSchema } from "../schema.js"
import type { Peer } from "./backend.js"
import { ExternalBinding, externalBindingKey, externalTargetKey } from "./mapping.js"
import { snapshotScope } from "./snapshot.js"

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

// Separate from session-owned keys: deletion must not free a live process's lease.
export const leaseKey = (target: string) => `acp-lease:${target}`

// A suspended writer or a long permission prompt must never lose ownership.
// The ACP agent can outlive its parent, so record both local PIDs before resume.
const Lease = Schema.Struct({
  owner: Schema.Int,
  ownerStart: Schema.optionalKey(Schema.String),
  nonce: Schema.String,
  child: Schema.optionalKey(Schema.Int),
  childStart: Schema.optionalKey(Schema.String),
})

export const ProcessStart = Context.Reference<typeof processStart>("@opencode/SessionAcpExternal/ProcessStart", {
  defaultValue: () => processStart,
})

const alive = Effect.fnUntraced(function* (pid: number, expected?: string) {
  if (pid <= 0) return true
  try {
    process.kill(pid, 0)
  } catch (error) {
    return !(error instanceof Error && "code" in error && error.code === "ESRCH")
  }
  // A missing identity (including a legacy lease) is not proof of exit.
  if (!expected) return true
  const start = yield* ProcessStart
  const current = yield* Effect.promise(() => start(pid))
  return current === undefined || current === expected
})

// Only confirmed exits enter this map. A failed DELETE is retried on the
// next access, even if the server itself remains alive or reopened its DB.
const released = new Map<string, string>()

export const leaseActive = Effect.fnUntraced(function* (db: Database.Interface["db"], target: string) {
  const key = leaseKey(target)
  const row = yield* db.select().from(KVTable).where(eq(KVTable.key, key)).get().pipe(Effect.orDie)
  if (!row) return false
  const lease = row.value
  if (!Schema.is(Lease)(lease)) return true
  if (released.get(lease.nonce) !== target) {
    if (yield* alive(lease.owner, lease.ownerStart)) return true
    if (lease.child !== undefined && (yield* alive(lease.child, lease.childStart))) return true
  }
  yield* db
    .delete(KVTable)
    .where(and(eq(KVTable.key, key), eq(KVTable.value, lease)))
    .run()
    .pipe(Effect.orDie)
  released.delete(lease.nonce)
  // A deferred removal may have won the race. Never assume a replacement token is ours.
  return !!(yield* db.select().from(KVTable).where(eq(KVTable.key, key)).get().pipe(Effect.orDie))
})

/** Recheck both directions of the binding inside the lease INSERT transaction. */
export function writerTarget(kv: KV.Interface, sessionID: SessionSchema.ID, binding: ExternalBinding) {
  const target = externalTargetKey(
    binding.backendID,
    canonicalPath(binding.cwd),
    binding.sessionId,
    binding.accountKey,
    binding.workspaceID,
  )
  const validate = Effect.gen(function* () {
    const current = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(externalBindingKey(sessionID)))
    return (
      Option.isSome(current) &&
      snapshotScope(current.value) === snapshotScope(binding) &&
      (yield* kv.get(target)) === sessionID
    )
  })
  return { target, validate }
}

export const acquireTargetLease = <Busy>(
  db: Database.Interface["db"],
  target: string,
  busy: (message: string) => Busy,
  writer?: { validate: Effect.Effect<boolean>; adopt: Effect.Effect<unknown> },
) =>
  Effect.gen(function* () {
    const key = leaseKey(target)
    if (yield* exitUnconfirmed(target))
      return yield* Effect.fail(busy("Previous external ACP process exit is unconfirmed"))
    if (yield* leaseActive(db, target)) return yield* Effect.fail(busy("External ACP target is busy"))
    const start = yield* ProcessStart
    const ownerStart = yield* Effect.promise(() => start(process.pid))
    const value = { owner: process.pid, nonce: crypto.randomUUID(), ...(ownerStart ? { ownerStart } : {}) }
    const insert = db
      .insert(KVTable)
      .values({ key, value })
      .onConflictDoNothing()
      .returning({ key: KVTable.key })
      .get()
      .pipe(Effect.orDie)
    // No observer may see a writer lease with the losing execution's claim.
    // PID lookups above stay outside the SQLite write transaction.
    const inserted = writer
      ? yield* db
          .transaction(
            () =>
              Effect.gen(function* () {
                if (!(yield* writer.validate) || !(yield* insert)) return false
                yield* writer.adopt
                return true
              }),
            { behavior: "immediate" },
          )
          .pipe(Effect.orDie)
      : yield* insert
    if (!inserted) return yield* Effect.fail(busy("External ACP target is busy or binding changed"))
    const run = Effect.runPromiseWith(yield* Effect.context<never>())
    let token: typeof Lease.Type = value
    const owned = () => and(eq(KVTable.key, key), eq(KVTable.value, token))
    const onSpawn = async (child: number) => {
      const childStart = await start(child)
      const next = { ...value, child, ...(childStart ? { childStart } : {}) }
      const updated = await run(
        db.update(KVTable).set({ value: next }).where(owned()).returning({ key: KVTable.key }).all(),
      )
      if (!updated.length) throw new Error("External ACP target lease lost before setup")
      token = next
    }
    const remove = Effect.gen(function* () {
      released.set(value.nonce, target)
      yield* db.delete(KVTable).where(owned()).run().pipe(Effect.orDie)
      released.delete(value.nonce)
    })
    const release = Effect.gen(function* () {
      if (!unconfirmedExits.has(target)) return yield* remove
      // A throwing close can return before the child exits. Keep the SQLite
      // fence visible to other processes until the same reap signal arrives.
      void unconfirmedExits.get(target)?.then(
        () => run(remove.pipe(Effect.catchCause(() => Effect.logWarning("Deferred ACP lease cleanup pending retry")))),
        () => {},
      )
    })
    return {
      target,
      onSpawn,
      release,
      owned: Effect.suspend(() =>
        db.select({ key: KVTable.key }).from(KVTable).where(owned()).get().pipe(Effect.orDie, Effect.map(Boolean)),
      ),
    }
  })

export type TargetLease = Effect.Success<ReturnType<typeof acquireTargetLease>>

export function withTargetLease<A, E, R, Busy>(
  db: Database.Interface["db"],
  target: string,
  busy: (message: string) => Busy,
  use: (onSpawn: (pid: number) => Promise<void>) => Effect.Effect<A, E, R>,
) {
  const acquire = acquireTargetLease(db, target, busy)
  return withTargetLock(
    target,
    Effect.acquireUseRelease(
      acquire,
      (lease) => use(lease.onSpawn),
      (lease) => lease.release,
    ),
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
