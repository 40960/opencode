import { AcpHistory, type AcpHistorySnapshot } from "@opencode/schema/acp-history"
import { Clock, Effect, Option, Schema } from "effect"
import { Database } from "../../database/database.js"
import type { KV } from "../../kv.js"
import { accountContextToken, ExternalBinding, externalBindingKey } from "./mapping.js"

export const snapshotKey = (sessionID: string) => `acp-external-snapshot:${sessionID}`

const Stored = Schema.Struct({ scope: Schema.String, history: AcpHistory })

export function snapshotScope(binding: ExternalBinding) {
  return JSON.stringify([
    1,
    binding.backendID,
    binding.providerID,
    binding.cwd,
    binding.workspaceID ?? null,
    accountContextToken(binding.backendID, binding.accountKey),
    binding.sessionId,
  ])
}

function immutable(history: AcpHistory): AcpHistory {
  if (history.snapshot) {
    history.snapshot.entries.forEach(Object.freeze)
    Object.freeze(history.snapshot.entries)
    Object.freeze(history.snapshot)
  }
  return Object.freeze(history)
}

export const cachedHistory = Effect.fnUntraced(function* (kv: KV.Interface, sessionID: string, scope: string) {
  const key = snapshotKey(sessionID)
  const raw = yield* kv.get(key)
  const stored = Schema.decodeUnknownOption(Stored)(raw)
  if (Option.isSome(stored) && stored.value.scope === scope) return immutable(stored.value.history)
  if (raw !== undefined) yield* kv.remove(key)
  return immutable({ supported: null, snapshot: null })
})

export const replaceHistory = Effect.fnUntraced(function* (
  kv: KV.Interface,
  sessionID: string,
  scope: string,
  target: string,
  snapshot: AcpHistorySnapshot | null,
) {
  const { db } = yield* Database.Service
  const syncedAt = yield* Clock.currentTimeMillis
  const history = immutable(snapshot ? { supported: true, snapshot, syncedAt } : { supported: false, snapshot: null })
  // Deletion and moves don't take the target lock. Check both sides of the
  // binding inside the write transaction so a late replay cannot resurrect it.
  const commit = Effect.gen(function* () {
    const current = Schema.decodeUnknownOption(ExternalBinding)(yield* kv.get(externalBindingKey(sessionID)))
    if (Option.isNone(current) || snapshotScope(current.value) !== scope || (yield* kv.get(target)) !== sessionID)
      return
    yield* kv.set(snapshotKey(sessionID), { scope, history })
    return history
  })
  return yield* db.transaction(() => commit, { behavior: "immediate" }).pipe(Effect.orDie)
})
