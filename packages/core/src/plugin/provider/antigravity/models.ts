import { Model } from "@opencode/schema/model"
import { Effect } from "effect"

type ContextLimit = { readonly size: number; readonly observed?: true }

type LimitListener = {
  readonly limits: Map<string, ContextLimit>
  readonly reload: (modelID: string, size: number) => Effect.Effect<void>
}
const registries = new Map<string, Set<LimitListener>>()

export function registerContextLimitReloader(
  directory: string,
  limits: Map<string, ContextLimit>,
  reload: (modelID: string, size: number) => Effect.Effect<void>,
) {
  const listener: LimitListener = { limits, reload }
  const group = registries.get(directory) ?? new Set<LimitListener>()
  group.add(listener)
  registries.set(directory, group)
  return () => {
    group.delete(listener)
    if (group.size === 0) registries.delete(directory)
  }
}

export const hydrateContextLimit = Effect.fnUntraced(function* <E>(
  limits: Map<string, ContextLimit>,
  modelID: string,
  read: Effect.Effect<unknown, E>,
) {
  const stored = yield* read
  const current = limits.get(modelID)
  // A live observation takes precedence even if its write has not reached storage yet.
  if (current?.observed) return false
  if (typeof stored !== "number" || !Number.isFinite(stored) || stored <= 0) return false
  const size = Math.floor(stored)
  if (current?.size === size) return false
  limits.set(modelID, { size })
  return true
})

export function recordContextLimit(directory: string, modelID: string, size: number): Effect.Effect<void> {
  if (!Number.isFinite(size) || size <= 0) return Effect.void
  const normalized = Math.floor(size)
  const group = registries.get(directory)
  if (!group) return Effect.void
  const reloads: Effect.Effect<void>[] = []
  for (const listener of group) {
    const previous = listener.limits.get(modelID)
    if (!previous?.observed || previous.size !== normalized)
      listener.limits.set(modelID, { size: normalized, observed: true })
    if (previous?.size !== normalized) reloads.push(listener.reload(modelID, normalized))
  }
  return reloads.length ? Effect.forEach(reloads, (effect) => effect, { discard: true }) : Effect.void
}

const GEMINI_4_CONTEXT_CAP = 512_000
const CLAUDE_5_5_CONTEXT_CAP = 840_000

function contextCap(modelID: string) {
  if (
    modelID.startsWith("gemini-4-") ||
    modelID === "gemini-pro-orchestrator" ||
    modelID.startsWith("gemini-pro-orchestrator-")
  )
    return GEMINI_4_CONTEXT_CAP
  if (modelID.startsWith("claude-") && /(?:^|-)5-5(?:$|-)/.test(modelID)) return CLAUDE_5_5_CONTEXT_CAP
  return undefined
}

// agy acp reports the underlying model's physical window in usage_update.size (e.g. 1M),
// whereas Antigravity compacts active context earlier (512K for Gemini 4 / Orchestrator,
// 840K for Claude 5.5). Cap the published limit while keeping raw observations in storage
// so opencode.json overrides still win and future ceiling changes stay easy to adjust.
export function effectiveContextLimit(modelID: string, reported: number) {
  if (!Number.isFinite(reported) || reported <= 0) return 0
  const cap = contextCap(modelID)
  return cap ? Math.min(Math.floor(reported), cap) : Math.floor(reported)
}

/** Official models.dev provider for an Antigravity model ID, or undefined when it is not an exact Google/Anthropic family. */
export function officialPricingProvider(modelID: string): "google" | "anthropic" | undefined {
  if (modelID.startsWith("claude-")) return "anthropic"
  if (modelID.startsWith("gemini-") || modelID.startsWith("gemma-")) return "google"
  return undefined
}

/** Copy the exact official catalog price for a model, leaving unknown or unpriced models unpriced instead of guessing. */
export function officialCatalogCost(
  modelID: string,
  lookup: (providerID: "google" | "anthropic", modelID: string) => Model.Info["cost"] | undefined,
): Model.Info["cost"] {
  const providerID = officialPricingProvider(modelID)
  if (!providerID) return []
  const cost = lookup(providerID, modelID)
  return cost ? structuredClone(cost) : []
}

export const EFFORTS = ["none", "low", "medium", "high", "xhigh", "max"] as const
export type Effort = (typeof EFFORTS)[number]

const effortLabels: Readonly<Record<Effort, readonly string[]>> = {
  none: ["None"],
  low: ["Low"],
  medium: ["Medium"],
  high: ["High"],
  xhigh: ["XHigh", "Extra"],
  max: ["Max"],
}

const wireID = (model: string, effort: string) => `${model}-${effort}`

export type Choice = { readonly id: string; readonly name: string }

export type CatalogSource = {
  readonly native?: {
    readonly models: readonly Choice[]
    readonly currentModelId?: string
    readonly thoughtLevels: readonly Choice[]
  }
  readonly legacy?: {
    readonly currentModelId?: string
    readonly models: readonly Choice[]
  }
}

export type CatalogModel = Choice & {
  readonly modelID: string
  readonly variants: readonly Model.Variant[]
}

export function parseEffortChoice(choice: Choice): { baseID: string; baseName: string; effort: Effort } | undefined {
  for (const effort of EFFORTS) {
    const idSuffix = `-${effort}`
    if (!choice.id.endsWith(idSuffix)) continue
    if (!effortLabels[effort].some((label) => choice.name.endsWith(` (${label})`))) continue
    const baseID = choice.id.slice(0, -idSuffix.length)
    const baseName = choice.name.slice(0, -(` (${effortLabels[effort][0]})`).length)
    if (!baseID || !baseName) continue
    if (!choice.name.endsWith(` (${effortLabels[effort][0]})`)) {
      // Tolerate alternate labels by removing the actual matched suffix.
      const matched = effortLabels[effort].find((label) => choice.name.endsWith(` (${label})`))!
      const trimmed = choice.name.slice(0, -(matched.length + 3))
      if (!trimmed) continue
      return { baseID, baseName: trimmed, effort }
    }
    return { baseID, baseName, effort }
  }
  return undefined
}

function sortedEfforts(efforts: Iterable<Effort>) {
  const set = new Set(efforts)
  return EFFORTS.filter((effort) => set.has(effort))
}

function variant(effort: Effort, settings: Record<string, unknown>): Model.Variant {
  return { id: Model.VariantID.make(effort), settings }
}

// Legacy-only peers publish exact model/effort combinations and no modern config selector.
export function catalog(choices: readonly Choice[], legacy: boolean): CatalogModel[] {
  const models = new Map<string, CatalogModel>(
    choices.map((choice) => [
      choice.id,
      { ...choice, modelID: choice.id, variants: [] },
    ]),
  )
  if (!legacy) return [...models.values()]
  const grouped = new Map<string, { name: string; efforts: Set<Effort> }>()
  for (const choice of choices) {
    const parsed = parseEffortChoice(choice)
    if (!parsed || models.has(parsed.baseID)) continue
    const entry = grouped.get(parsed.baseID)
    if (entry && entry.name !== parsed.baseName) continue
    const next = entry ?? { name: parsed.baseName, efforts: new Set<Effort>() }
    next.efforts.add(parsed.effort)
    grouped.set(parsed.baseID, next)
  }
  for (const [baseID, entry] of grouped) {
    const variants = sortedEfforts(entry.efforts)
    if (variants.length < 2) continue
    for (const effort of variants) models.delete(wireID(baseID, effort))
    models.set(baseID, {
      id: baseID,
      // Omit an explicit effort by default so agy's own family default or saved effort wins.
      modelID: baseID,
      name: entry.name,
      variants: variants.map((effort) => variant(effort, { acpModelID: wireID(baseID, effort) })),
    })
  }
  return [...models.values()]
}

export function catalogFromSource(source: CatalogSource): CatalogModel[] {
  const native = source.native
  if (!native) return catalog(source.legacy?.models ?? [], true)
  const models = new Map<string, Choice>()
  for (const choice of native.models) {
    if (!models.has(choice.id)) models.set(choice.id, choice)
  }
  const effortsByModel = new Map<string, Set<Effort>>()
  const add = (modelID: string, effort: Effort) => {
    if (!models.has(modelID)) return
    const set = effortsByModel.get(modelID) ?? new Set<Effort>()
    set.add(effort)
    effortsByModel.set(modelID, set)
  }
  for (const choice of source.legacy?.models ?? []) {
    const parsed = parseEffortChoice(choice)
    if (parsed) add(parsed.baseID, parsed.effort)
  }
  const current = native.currentModelId
  if (current && models.has(current)) {
    for (const level of native.thoughtLevels) {
      if ((EFFORTS as readonly string[]).includes(level.id)) add(current, level.id as Effort)
    }
  }
  return [...models.values()].map((model): CatalogModel => ({
    ...model,
    modelID: model.id,
    variants: sortedEfforts(effortsByModel.get(model.id) ?? []).map((effort) =>
      variant(effort, { acpModelID: model.id, acpEffort: effort }),
    ),
  }))
}

function routeVariant(model: CatalogModel, variantID: string) {
  const match = model.variants.find((entry) => entry.id === variantID)
  if (!match) return
  const target = match.settings?.acpModelID
  const effort = match.settings?.acpEffort
  return {
    modelID: typeof target === "string" ? target : model.modelID,
    catalogModelID: model.id,
    ...(typeof effort === "string" ? { effort } : {}),
  }
}

export function antigravityRoute(models: readonly Model.Info[], ref: Model.Ref) {
  const offered = models.filter((model) => model.providerID === ref.providerID)
  const exact = offered.find((model) => model.id === ref.id)
  if (exact) {
    if (!ref.variant || ref.variant === "default")
      return { modelID: exact.modelID, catalogModelID: exact.id }
    const routed = routeVariant(exact, ref.variant)
    if (routed) return routed
    return
  }
  // Old IDs name an exact legacy choice, independently of any stale variant in saved clients.
  for (const model of offered) {
    for (const entry of model.variants) {
      const target = entry.settings?.acpModelID
      const matchesOld =
        (typeof target === "string" && target === ref.id) || `${model.id}-${entry.id}` === ref.id
      if (!matchesOld) continue
      const effort = entry.settings?.acpEffort
      return {
        modelID: typeof target === "string" ? target : model.modelID,
        catalogModelID: model.id,
        ...(typeof effort === "string" ? { effort } : {}),
      }
    }
  }
}
