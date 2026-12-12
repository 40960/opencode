import { Agent } from "@opencode/schema/agent"
import { Model } from "@opencode/schema/model"
import { Provider } from "@opencode/schema/provider"
import { Effect, Option, Schema } from "effect"
import type { KV } from "../../kv.js"
import { SessionMessage } from "../message.js"

export const Mapping = Schema.Struct({
  sessionId: Schema.String,
  cursor: Schema.String,
  accountKey: Schema.optionalKey(Schema.String),
})
export type Mapping = typeof Mapping.Type

export const Checkpoint = Schema.Struct({
  sessionId: Schema.String,
  openCodeSessionID: Schema.String,
  cwd: Schema.String,
  legacy: Schema.Boolean,
  prefix: Schema.String,
  reply: Schema.String,
  cursor: Schema.String,
  mcpInstructions: Schema.optionalKey(Schema.String),
  runtimeInstructions: Schema.optionalKey(Schema.String),
  accountKey: Schema.optionalKey(Schema.String),
  // Absent on checkpoints written before peers could mirror OpenCode's agent mode.
  agentMode: Schema.optionalKey(Schema.Boolean),
})

export const backendOf = (message: SessionMessage.Assistant) => {
  const backend = message.native?.acpBackend ?? message.metadata?.acpBackend
  if (typeof backend === "string") return backend
  if (message.model.providerID === Provider.ID.antigravity && Schema.is(Checkpoint)(message.native?.acp))
    return Provider.ID.antigravity
}

export const mappingPrefix = (sessionID: string) => `acp:${JSON.stringify(sessionID)}:`
export const legacyMappingKey = (sessionID: string) => `${Provider.ID.antigravity}:${sessionID}`

// Kept outside the transcript so rewinding cannot make an older checkpoint current.
export const mappingKey = (sessionID: string, backend: string) =>
  backend === Provider.ID.antigravity ? legacyMappingKey(sessionID) : `${mappingPrefix(sessionID)}${backend}`

export const SteerDispatchMeta = Schema.Struct({
  agent: Agent.ID,
  model: Model.Ref,
  backendID: Schema.String,
})
export type SteerDispatchMeta = typeof SteerDispatchMeta.Type

export const SteerHandoff = Schema.Struct({
  pending: Schema.Array(SessionMessage.ID),
  dispatching: Schema.Array(SessionMessage.ID),
  meta: Schema.optionalKey(SteerDispatchMeta),
})
export type SteerHandoff = typeof SteerHandoff.Type

export const unsentSteerKey = (sessionID: string) => `${mappingPrefix(sessionID)}$unsent-steer`

const emptyHandoff: SteerHandoff = { pending: [], dispatching: [] }

export const decodeSteerHandoff = (raw: unknown): SteerHandoff => {
  const decoded = Schema.decodeUnknownOption(SteerHandoff)(raw)
  if (Option.isSome(decoded)) return decoded.value
  const legacy = Schema.decodeUnknownOption(Schema.Array(SessionMessage.ID))(raw)
  if (Option.isSome(legacy)) return { pending: legacy.value, dispatching: [] }
  return emptyHandoff
}

export const loadSteerHandoff = (kv: KV.Interface, key: string) =>
  kv.get(key).pipe(Effect.map((raw) => decodeSteerHandoff(raw)))

export const writeSteerHandoff = (kv: KV.Interface, key: string, state: SteerHandoff) =>
  state.pending.length === 0 && state.dispatching.length === 0
    ? kv.remove(key)
    : kv.set(key, {
        pending: [...state.pending],
        dispatching: [...state.dispatching],
        ...(state.dispatching.length > 0 && state.meta ? { meta: state.meta } : {}),
      })

const dedupeIDs = (ids: readonly SessionMessage.ID[]) => Array.from(new Set(ids))

export const addPendingSteer = (kv: KV.Interface, key: string, ids: readonly SessionMessage.ID[]) =>
  Effect.gen(function* () {
    if (ids.length === 0) return
    const current = yield* loadSteerHandoff(kv, key)
    const pending = dedupeIDs([...current.pending, ...ids])
    yield* writeSteerHandoff(kv, key, { ...current, pending })
  })

export const clearPendingSteer = (kv: KV.Interface, key: string, ids?: readonly SessionMessage.ID[]) =>
  Effect.gen(function* () {
    const current = yield* loadSteerHandoff(kv, key)
    const remove = ids ? new Set(ids) : undefined
    const pending = remove ? current.pending.filter((id) => !remove.has(id)) : []
    yield* writeSteerHandoff(kv, key, { ...current, pending })
  })

export const markDispatchingSteer = (
  kv: KV.Interface,
  key: string,
  ids: readonly SessionMessage.ID[],
  meta: SteerDispatchMeta,
) =>
  Effect.gen(function* () {
    if (ids.length === 0) return
    const current = yield* loadSteerHandoff(kv, key)
    const moving = new Set(ids)
    const pending = current.pending.filter((id) => !moving.has(id))
    const dispatching = dedupeIDs([...current.dispatching, ...ids])
    yield* writeSteerHandoff(kv, key, { pending, dispatching, meta })
  })

export const restorePendingSteer = (kv: KV.Interface, key: string, ids: readonly SessionMessage.ID[]) =>
  Effect.gen(function* () {
    if (ids.length === 0) return
    const current = yield* loadSteerHandoff(kv, key)
    const restoring = new Set(ids)
    const actuallyDispatching = ids.filter((id) => current.dispatching.includes(id))
    if (actuallyDispatching.length === 0) return
    const dispatching = current.dispatching.filter((id) => !restoring.has(id))
    const pending = dedupeIDs([...actuallyDispatching, ...current.pending])
    yield* writeSteerHandoff(kv, key, {
      pending,
      dispatching,
      ...(dispatching.length > 0 && current.meta ? { meta: current.meta } : {}),
    })
  })

export const clearDispatchingSteer = (kv: KV.Interface, key: string, ids?: readonly SessionMessage.ID[]) =>
  Effect.gen(function* () {
    const current = yield* loadSteerHandoff(kv, key)
    if (current.dispatching.length === 0) return
    const remove = ids ? new Set(ids) : undefined
    const dispatching = remove ? current.dispatching.filter((id) => !remove.has(id)) : []
    yield* writeSteerHandoff(kv, key, {
      pending: current.pending,
      dispatching,
      ...(dispatching.length > 0 && current.meta ? { meta: current.meta } : {}),
    })
  })
