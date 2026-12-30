import type { Client, InitializeResponse, McpServer, SessionConfigOption } from "@agentclientprotocol/sdk"
import { Option, Schema } from "effect"
import type { Agent } from "../../../agent.js"
import { PermissionPolicy } from "../../../permission/policy.js"
import type { LaunchContext } from "../../../session/acp/backend.js"
import { connect, listSessions } from "#acp-connection"
import { prepareManagedAcpLaunch } from "./managed-agent.js"
import { EFFORTS, type CatalogSource, type Choice } from "./models.js"
import { ensureForcedFileStorageMarkerForEnv } from "./profile.js"

const LegacyModels = Schema.Struct({
  currentModelId: Schema.String,
  availableModels: Schema.Array(Schema.Struct({ modelId: Schema.String, name: Schema.String })),
})
const decodeModels = Schema.decodeUnknownSync(LegacyModels)
const LegacyModes = Schema.Struct({
  currentModeId: Schema.String,
  availableModes: Schema.Array(Schema.Struct({ id: Schema.String, name: Schema.String })),
})
const decodeModes = Schema.decodeUnknownOption(LegacyModes)

// Only OpenCode's explicit plan agent maps to agy's native `plan` mode; fine-grained permissions
// for other agents stay in OpenCode's policy and permission bridge instead of disabling the whole session.
const PLAN_MODE = "plan"
const DEFAULT_MODE = "default"
export const antigravityNativeMode = (agent: Agent.ID, _policy?: PermissionPolicy.Policy) =>
  agent === "plan" ? PLAN_MODE : DEFAULT_MODE
const MIN_STEER_VERSION = [1, 5, 29] as const
const MIN_DEFAULT_EFFORT_VERSION = [1, 5, 31] as const
const LEGACY_DEFAULT_EFFORT_ORDER = ["medium", "low", "none", "xhigh", "max", "high"] as const
// Defaults observed from agy acp 1.6.6 fresh sessions and reset through a thoughtless model.
const KNOWN_DEFAULT_THOUGHTS: Readonly<Record<string, string>> = {
  "gemini-4-neon": "high",
  "gemini-4-carbon": "medium",
  "gemini-helium": "medium",
  "gemini-4-hydrogen": "medium",
  "claude-opus-5-5": "medium",
  "claude-sonnet-5-5": "medium",
}
function knownDefaultThought(modelID: string) {
  if (modelID in KNOWN_DEFAULT_THOUGHTS) return KNOWN_DEFAULT_THOUGHTS[modelID]
  if (modelID.startsWith("claude-")) return "medium"
  return undefined
}

function versionAtLeast(version: string | undefined, min: readonly [number, number, number]) {
  if (!version) return false
  const match = /^v?(\d+)\.(\d+)\.(\d+)(?:\+[0-9A-Za-z.-]+)?$/.exec(version.trim())
  if (!match) return false
  const parsed = [Number(match[1]), Number(match[2]), Number(match[3])] as const
  for (let i = 0; i < 3; i++) {
    if (parsed[i] !== min[i]) return parsed[i] > min[i]
  }
  return true
}

function supportsMidTurnSteer(
  agentInfo: { readonly name?: string | null; readonly version?: string | null } | null | undefined,
  agentCapabilities: { readonly _meta?: Record<string, unknown> | null } | null | undefined,
) {
  const antigravityMeta = agentCapabilities?._meta?.antigravity
  if (
    antigravityMeta &&
    typeof antigravityMeta === "object" &&
    "midTurnSteer" in antigravityMeta &&
    typeof antigravityMeta.midTurnSteer === "boolean"
  ) {
    return antigravityMeta.midTurnSteer
  }
  return (
    agentInfo?.name === "Antigravity ACP Server" && versionAtLeast(agentInfo.version ?? undefined, MIN_STEER_VERSION)
  )
}

function choices(option: SessionConfigOption | undefined) {
  if (option?.type !== "select") return []
  return option.options.flatMap((item) => ("options" in item ? item.options : [item]))
}

function legacyFallbackID(
  id: string,
  published: { readonly currentModelId: string; readonly availableModels: readonly { readonly modelId: string }[] },
) {
  const candidates = published.availableModels
    .map((model) => model.modelId)
    .filter((modelId) => EFFORTS.some((effort) => modelId === `${id}-${effort}`))
  if (candidates.length === 0) return undefined
  const preferred = LEGACY_DEFAULT_EFFORT_ORDER.find((effort) => candidates.includes(`${id}-${effort}`))
  return preferred ? `${id}-${preferred}` : candidates[0]
}

function managedSupportRequired(detail: string) {
  return (
    /unknown(?:\s+\w+)*\s+flag[^\n]*--?agent|--?agent[^\n]*(?:unknown|unsupported|not (?:defined|recognized))|flag provided but not defined[^\n]*agent/i.test(
      detail,
    ) ||
    /inherit_?mcp|unknown component|not found in registry|failed to construct executor/i.test(detail)
  )
}

export async function listAntigravitySessions(...args: Parameters<typeof listSessions>) {
  const [command, cwd, signal, options] = args
  await ensureForcedFileStorageMarkerForEnv(options?.env)
  const prepared = await prepareManagedAcpLaunch({ command, env: options?.env }).catch((cause) => {
    const detail = cause instanceof Error ? cause.message : String(cause)
    throw new Error(`Antigravity managed agent profile setup failed: ${detail}`, { cause })
  })
  return listSessions(prepared.command, cwd, signal, {
    ...(options?.cursor ? { cursor: options.cursor } : {}),
    env: prepared.env,
  })
}

export async function connectAntigravity(
  command: readonly [string, ...string[]],
  cwd: string,
  client: Client,
  signal: AbortSignal,
  resume?: { sessionId: string; legacy?: boolean; fork?: { readonly messageId?: string } },
  mcpServers?: readonly McpServer[],
  env?: NodeJS.ProcessEnv,
  sessionMeta?: (initialized: InitializeResponse) => Record<string, unknown> | undefined,
  context?: LaunchContext,
) {
  await ensureForcedFileStorageMarkerForEnv(env)
  const prepared = await prepareManagedAcpLaunch({ command, env, options: context }).catch((cause) => {
    const detail = cause instanceof Error ? cause.message : String(cause)
    throw new Error(`Antigravity managed agent profile setup failed: ${detail}`, { cause })
  })
  let peer: Awaited<ReturnType<typeof connect>>
  try {
    peer = await connect(prepared.command, cwd, client, signal, resume, mcpServers, prepared.env, sessionMeta)
  } catch (cause) {
    const detail = cause instanceof Error ? cause.message : String(cause)
    const rootCause = cause instanceof Error && cause.cause !== undefined ? cause.cause : cause
    const reason = managedSupportRequired(detail)
      ? `Antigravity managed agent "${prepared.metadata.agent}" failed to start (requires agy with --agent and inheritMcp: false support)`
      : `Antigravity ACP failed to start with managed agent "${prepared.metadata.agent}"`
    throw new Error(`${reason}: ${detail}`, { cause: rootCause })
  }
  try {
    const option = peer.session.configOptions?.find((entry) => entry.category === "model")
    const thoughtOption = peer.session.configOptions?.find((entry) => entry.category === "thought_level")
    // agy can publish modern configOptions and a legacy exact model/effort list together.
    const published =
      "models" in peer.session && peer.session.models != null ? decodeModels(peer.session.models) : undefined
    const hasNative = option?.type === "select"
    const forking = resume?.fork !== undefined
    // Prefer the modern configOptions selector; legacy selection remains for older agents.
    const legacy = hasNative ? false : published !== undefined ? true : forking ? false : resume?.legacy === true
    const nativeChoices: Choice[] = choices(option).map((model) => ({ id: model.value, name: model.name }))
    const legacyChoices: Choice[] = published?.availableModels.map((model) => ({ id: model.modelId, name: model.name })) ?? []
    const thoughtLevels: Choice[] =
      thoughtOption?.type === "select" ? choices(thoughtOption).map((level) => ({ id: level.value, name: level.name })) : []
    const catalogSource: CatalogSource = {
      ...(hasNative && option?.type === "select"
        ? {
            native: {
              models: nativeChoices,
              currentModelId: option.currentValue,
              thoughtLevels,
            },
          }
        : {}),
      ...(published ? { legacy: { currentModelId: published.currentModelId, models: legacyChoices } } : {}),
    }
    const models = hasNative ? nativeChoices : legacyChoices
    const defaultThoughts = new Map<string, string>()
    const thoughtlessModels = new Set<string>()
    let explicitThought = resume !== undefined
    if (!legacy && option?.type === "select") {
      if (thoughtOption?.type === "select") {
        const offered = choices(thoughtOption).map((level) => level.value)
        // A new session's protocol value is this account's own saved/default selection;
        // a resumed session's value may still be a lingering explicit choice to reset.
        if (!resume && !forking && offered.includes(thoughtOption.currentValue)) {
          defaultThoughts.set(option.currentValue, thoughtOption.currentValue)
        }
      } else {
        thoughtlessModels.add(option.currentValue)
      }
    }
    const findThought = (response: Awaited<ReturnType<typeof peer.setConfig>>) =>
      response.configOptions.find(
        (entry) => entry.category === "thought_level" || entry.id === thoughtOption?.id,
      )
    if (!resume && !models.length) throw new Error("ACP agent returned no selectable models")
    if (resume && !legacy && !hasNative && !forking)
      throw new Error("ACP restored session did not advertise a model selector")
    // Every Antigravity session must explicitly select default or plan; never inherit agy's Auto default.
    const modeOption = peer.session.configOptions?.find((entry) => entry.category === "mode")
    const declaredModes = Option.getOrUndefined(
      decodeModes("modes" in peer.session ? (peer.session.modes ?? undefined) : undefined),
    )
    const configMode =
      modeOption === undefined ? undefined : modeOption.type === "select" ? modeOption : null
    const legacyModeIds = declaredModes?.availableModes.map((mode) => mode.id) ?? []
    const requiredModes = context?.purpose === "text" ? [DEFAULT_MODE] : [DEFAULT_MODE, PLAN_MODE]
    const offersRequiredModes = (modes: readonly string[]) => requiredModes.every((mode) => modes.includes(mode))
    if (configMode === null) throw new Error("agy acp advertised an unsupported mode selector")
    if (configMode) {
      if (!offersRequiredModes(choices(configMode).map((mode) => mode.value)))
        throw new Error("agy acp mode selector does not offer the required default and plan modes")
    } else if (declaredModes) {
      if (!offersRequiredModes(legacyModeIds))
        throw new Error("agy acp declared modes do not offer the required default and plan modes")
    } else {
      throw new Error("agy acp did not advertise a mode selector")
    }
    const setMode = async (mode: string) => {
      try {
        if (configMode) {
          const selected = await peer.setConfig(configMode.id, mode)
          const current = selected.configOptions.find((entry) => entry.id === configMode.id)
          if (current?.type !== "select" || current.currentValue !== mode)
            throw new Error(`agy acp did not select mode ${mode}`)
          return
        }
        await peer.extension("session/set_mode", { modeId: mode })
      } catch (error) {
        await peer.close().catch(() => {})
        throw error
      }
    }
    return {
      ...peer,
      launch: {
        key: prepared.key,
        metadata: { ...prepared.metadata, sessionAction: forking ? "fork" : resume ? "resume" : "new" },
      },
      models,
      legacy,
      catalog: catalogSource,
      selectTextMode: async () => setMode(DEFAULT_MODE),
      // Verified agy acp builds (>= 1.5.29, or explicit capability) accept a concurrent session/prompt to steer.
      ...(supportsMidTurnSteer(peer.agentInfo, peer.agentCapabilities) ? { steer: peer.prompt } : {}),
      selectAgent: async (agent: Agent.ID, policy?: PermissionPolicy.Policy) =>
        setMode(antigravityNativeMode(agent, policy)),
      select: async (id: string, effort?: string, options?: { readonly probe?: boolean }) => {
        if (legacy) {
          const target = effort && !id.endsWith(`-${effort}`) ? `${id}-${effort}` : id
          if (published && !published.availableModels.some((model) => model.modelId === target)) {
            const family = published.availableModels.some((model) =>
              EFFORTS.some((entry) => model.modelId === `${id}-${entry}`),
            )
            if (!family) throw new Error(`ACP agent does not offer model ${id}`)
            const fallback = legacyFallbackID(id, published)
            const version = peer.agentInfo?.version ?? undefined
            const supportsBase = !version || versionAtLeast(version, MIN_DEFAULT_EFFORT_VERSION)
            if (!supportsBase) {
              if (!fallback) throw new Error(`ACP agent does not offer default model ${id}`)
              await peer.extension("session/set_model", { modelId: fallback })
              return
            }
            try {
              await peer.extension("session/set_model", { modelId: id })
              return
            } catch (error) {
              if (!fallback) throw error
              await peer.extension("session/set_model", { modelId: fallback })
              return
            }
          }
          if (!published && (!resume || forking) && !legacyChoices.some((model) => model.id === target))
            throw new Error(`ACP agent does not offer model ${id}`)
          await peer.extension("session/set_model", { modelId: target })
          return
        }
        if (option?.type !== "select") throw new Error("agy acp did not advertise a model selector")
        let modelID = id
        let selectedEffort = effort
        if (!nativeChoices.some((model) => model.id === modelID)) {
          const alias = nativeChoices.find((model) =>
            EFFORTS.some((entry) => `${model.id}-${entry}` === modelID),
          )
          if (!alias) throw new Error(`ACP agent does not offer model ${id}`)
          selectedEffort ??= EFFORTS.find((entry) => `${alias.id}-${entry}` === modelID)
          modelID = alias.id
        }
        const chooseModel = async (id: string) => {
          const response = await peer.setConfig(option.id, id)
          const selectedModel = response.configOptions.find((entry) => entry.id === option.id)
          if (selectedModel?.type !== "select" || selectedModel.currentValue !== id)
            throw new Error(`agy acp did not select model ${id}`)
          return response
        }
        const selected = await chooseModel(modelID)
        let selectedModelID = modelID
        let thought = findThought(selected)
        // Discovery only needs a single model switch; avoid the default-effort reset sequence
        // that emits intermediate usage updates for models with an unknown default.
        if (options?.probe === true) return
        if (selectedEffort === undefined) {
          const wasExplicit = explicitThought
          explicitThought = false
          if (thought?.type !== "select") {
            thoughtlessModels.add(modelID)
            return
          }
          const priorThoughtValue = thought.currentValue
          let offered = choices(thought).map((level) => level.value)
          let wanted: string | undefined
          const defaultChoice = choices(thought).find(
            (level) => level.value.toLowerCase() === "default" || level.name.toLowerCase() === "default",
          )
          if (defaultChoice) wanted = defaultChoice.value
          else {
            const known = defaultThoughts.get(modelID)
            if (known && offered.includes(known)) wanted = known
          }
          if (wanted === undefined) {
            let clearModel = [...thoughtlessModels].find(
              (candidate) => candidate !== modelID && nativeChoices.some((choice) => choice.id === candidate),
            )
            if (clearModel === undefined) {
              for (const candidate of nativeChoices) {
                if (candidate.id === modelID) continue
                try {
                  const trial = await chooseModel(candidate.id)
                  selectedModelID = candidate.id
                  if (findThought(trial)?.type !== "select") {
                    thoughtlessModels.add(candidate.id)
                    clearModel = candidate.id
                    break
                  }
                } catch {
                  // Unselectable candidates cannot provide the thought reset.
                }
              }
            }
            if (clearModel !== undefined) {
              const cleared = await chooseModel(clearModel)
              selectedModelID = clearModel
              if (findThought(cleared)?.type === "select") {
                thoughtlessModels.delete(clearModel)
              } else {
                const reselected = await chooseModel(modelID)
                selectedModelID = modelID
                const resetThought = findThought(reselected)
                if (resetThought?.type === "select") {
                  thought = resetThought
                  if (!wasExplicit || resetThought.currentValue !== priorThoughtValue) {
                    wanted = resetThought.currentValue
                    defaultThoughts.set(modelID, wanted)
                  }
                }
              }
            }
            if (selectedModelID !== modelID) {
              const reselected = await chooseModel(modelID)
              selectedModelID = modelID
              const resetThought = findThought(reselected)
              if (resetThought?.type === "select") thought = resetThought
            }
          }
          offered = choices(thought).map((level) => level.value)
          if (wanted === undefined || !offered.includes(wanted)) {
            // A resumed session or a previous explicit selection can leave the old level in the
            // protocol current value. Only treat that value as a negotiated default when the
            // user has not already pinned an explicit level.
            if (!wasExplicit && offered.includes(thought.currentValue)) wanted = thought.currentValue
          }
          if (wanted === undefined || !offered.includes(wanted)) {
            const known = knownDefaultThought(modelID)
            if (known && offered.includes(known)) wanted = known
          }
          if (wanted === undefined || !offered.includes(wanted)) {
            wanted =
              LEGACY_DEFAULT_EFFORT_ORDER.find((level) => offered.includes(level) && level !== priorThoughtValue) ??
              LEGACY_DEFAULT_EFFORT_ORDER.find((level) => offered.includes(level))
          }
          if (wanted === undefined || !offered.includes(wanted)) {
            if (offered.length === 1) wanted = offered[0]
            else throw new Error(`agy acp does not advertise a default thinking level for model ${modelID}`)
          }
          explicitThought = false
          if (!thought || thought.type !== "select") return
          if (thought.currentValue === wanted) return
          const thoughtID = thought.id
          const selectedLevel = await peer.setConfig(thoughtID, wanted)
          const current = selectedLevel.configOptions.find((entry) => entry.id === thoughtID)
          if (current?.type !== "select" || current.currentValue !== wanted)
            throw new Error(`agy acp did not reset thinking level ${wanted} for model ${modelID}`)
          return
        }
        if (thought?.type !== "select")
          throw new Error(`agy acp does not offer a thinking level selector for model ${modelID}`)
        if (!choices(thought).some((level) => level.value === selectedEffort))
          throw new Error(`agy acp does not offer thinking level ${selectedEffort} for model ${modelID}`)
        const selectedLevel = await peer.setConfig(thought.id, selectedEffort)
        const current = selectedLevel.configOptions.find((entry) => entry.id === thought.id)
        if (current?.type !== "select" || current.currentValue !== selectedEffort)
          throw new Error(`agy acp did not select thinking level ${selectedEffort} for model ${modelID}`)
        explicitThought = true
      },
    }
  } catch (cause) {
    await peer.close()
    const detail = cause instanceof Error ? cause.message : String(cause)
    const rootCause = cause instanceof Error && cause.cause !== undefined ? cause.cause : cause
    const reason = managedSupportRequired(detail)
      ? `Antigravity managed agent "${prepared.metadata.agent}" setup failed (requires agy with --agent and inheritMcp: false support)`
      : `Antigravity ACP setup failed with managed agent "${prepared.metadata.agent}"`
    throw new Error(`${reason}: ${detail}`, { cause: rootCause })
  }
}
